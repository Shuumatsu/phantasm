//! 用户态定时器堆。
//!
//! `BLPOP` 的超时不走 `IORING_OP_TIMEOUT`：内核侧定时器每个都要占一个 SQE，
//! 取消还要再发一个 `TIMEOUT_REMOVE`。这里的堆插入 O(log n)、取消 O(1)、零 SQE，
//! 事件循环只需要把最早的到期时间当作 `io_uring_enter` 的等待上限。

use std::cell::{Cell, RefCell};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

thread_local! {
    static TIMERS: RefCell<TimerQueue> = RefCell::new(TimerQueue::new());
}

/// 等待到 `deadline`。
///
/// 返回的 [`Sleep`] 在 drop 时取消定时器。
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        state: None,
    }
}

/// 最早的到期时间，事件循环据此决定阻塞多久。
pub fn next_deadline() -> Option<Instant> {
    TIMERS.with_borrow_mut(|timers| timers.next_deadline())
}

/// 唤醒所有已到期的定时器，返回唤醒数量。
pub fn wake_expired(now: Instant) -> usize {
    let expired = TIMERS.with_borrow_mut(|timers| timers.take_expired(now));
    let woken = expired.len();
    // 在借用之外唤醒：waker 会推动运行队列，不该在持有定时器借用时发生。
    for waker in expired {
        waker.wake();
    }
    woken
}

/// 等待一个时刻的 future。
pub struct Sleep {
    deadline: Instant,
    /// 首次 poll 时才登记，因此没被 await 的 `Sleep` 不占定时器槽位。
    state: Option<Rc<TimerState>>,
}

impl Sleep {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        match &self.state {
            Some(state) if state.fired.get() => Poll::Ready(()),
            Some(state) => {
                state.waker.replace(Some(context.waker().clone()));
                Poll::Pending
            }
            None => {
                if self.deadline <= Instant::now() {
                    return Poll::Ready(());
                }
                let state = Rc::new(TimerState {
                    fired: Cell::new(false),
                    waker: RefCell::new(Some(context.waker().clone())),
                });
                TIMERS.with_borrow_mut(|timers| timers.register(self.deadline, &state));
                self.state = Some(state);
                Poll::Pending
            }
        }
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        // 堆里持有的是 `Weak`，所以丢掉 `Rc` 就等于取消。只需要告诉队列死条目
        // 多了一个，好让它在死条目占多数时整理一次。
        if self.state.take().is_some() {
            let _ = TIMERS.try_with(|timers| {
                if let Ok(mut timers) = timers.try_borrow_mut() {
                    timers.note_cancellation();
                }
            });
        }
    }
}

/// 定时器与它的等待者之间的共享状态。
struct TimerState {
    fired: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

struct TimerQueue {
    /// 小顶堆（靠 [`Reverse`]）。持有 `Weak`，因此 [`Sleep`] 一 drop 条目就失效。
    pending: BinaryHeap<Reverse<PendingTimer>>,
    /// 已取消但仍留在堆里的条目数。
    cancelled: usize,
    next_sequence: u64,
}

/// 堆里的一个条目。
struct PendingTimer {
    deadline: Instant,
    /// 到期时间相同时的确定性次序。
    sequence: u64,
    state: Weak<TimerState>,
}

impl TimerQueue {
    fn new() -> Self {
        Self {
            pending: BinaryHeap::new(),
            cancelled: 0,
            next_sequence: 0,
        }
    }

    fn register(&mut self, deadline: Instant, state: &Rc<TimerState>) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.pending.push(Reverse(PendingTimer {
            deadline,
            sequence,
            state: Rc::downgrade(state),
        }));
    }

    fn note_cancellation(&mut self) {
        self.cancelled += 1;
        // 死条目会一直占着堆直到它原本的到期时间。客户端要求长超时又很快被满足
        // 时（`BLPOP key 3600` 立刻拿到元素），这些条目会堆积，所以在它们占多数
        // 时整理一次，摊销成 O(1)。
        if self.cancelled > self.pending.len() / 2 {
            self.drop_cancelled();
        }
    }

    fn drop_cancelled(&mut self) {
        self.pending
            .retain(|entry| entry.0.state.strong_count() > 0);
        self.cancelled = 0;
    }

    /// 丢弃堆顶所有已取消的条目，返回最早的有效到期时间。
    fn next_deadline(&mut self) -> Option<Instant> {
        loop {
            let top = self.pending.peek()?;
            if top.0.state.strong_count() > 0 {
                return Some(top.0.deadline);
            }
            self.pending.pop();
            self.cancelled = self.cancelled.saturating_sub(1);
        }
    }

    /// 摘下所有到期的定时器，标记为已触发，返回它们的 waker。
    fn take_expired(&mut self, now: Instant) -> Vec<Waker> {
        let mut woken = Vec::new();

        while let Some(top) = self.pending.peek() {
            if top.0.deadline > now {
                break;
            }
            let Reverse(expired) = self.pending.pop().expect("刚刚 peek 到");
            let Some(state) = expired.state.upgrade() else {
                self.cancelled = self.cancelled.saturating_sub(1);
                continue;
            };
            state.fired.set(true);
            if let Some(waker) = state.waker.take() {
                woken.push(waker);
            }
        }
        woken
    }
}

impl Ord for PendingTimer {
    fn cmp(&self, other: &Self) -> Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

impl PartialOrd for PendingTimer {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for PendingTimer {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for PendingTimer {}

#[cfg(test)]
fn pending_entry_count() -> usize {
    TIMERS.with_borrow(|timers| timers.pending.len())
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use super::{next_deadline, pending_entry_count, sleep_until, wake_expired};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    /// 轮询一次 future，用于不需要执行器的定时器登记/取消测试。
    fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_deadline_already_in_the_past_resolves_without_registering() {
        let mut sleep = Box::pin(sleep_until(Instant::now() - Duration::from_secs(1)));
        assert!(poll_once(&mut sleep).is_ready());
        assert_eq!(pending_entry_count(), 0, "过期的 deadline 不该占用槽位");
    }

    #[test]
    fn a_sleep_resolves_once_its_deadline_is_reached() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let deadline = Instant::now() + Duration::from_secs(10);

        let woken = log.clone();
        spawn(async move {
            sleep_until(deadline).await;
            woken.borrow_mut().push("woke");
        })
        .detach();

        run_ready_tasks();
        assert_eq!(next_deadline(), Some(deadline));

        assert_eq!(wake_expired(deadline - Duration::from_secs(1)), 0);
        assert!(log.borrow().is_empty());

        assert_eq!(wake_expired(deadline), 1);
        run_ready_tasks();
        assert_eq!(*log.borrow(), ["woke"]);
        assert_eq!(next_deadline(), None);
    }

    #[test]
    fn next_deadline_reports_the_earliest_pending_timer() {
        let now = Instant::now();
        let mut later = Box::pin(sleep_until(now + Duration::from_secs(30)));
        let mut sooner = Box::pin(sleep_until(now + Duration::from_secs(10)));
        assert!(poll_once(&mut later).is_pending());
        assert!(poll_once(&mut sooner).is_pending());

        assert_eq!(next_deadline(), Some(now + Duration::from_secs(10)));
    }

    #[test]
    fn expiry_wakes_only_the_timers_that_are_due() {
        let now = Instant::now();
        let mut due = Box::pin(sleep_until(now + Duration::from_secs(10)));
        let mut not_due = Box::pin(sleep_until(now + Duration::from_secs(30)));
        assert!(poll_once(&mut due).is_pending());
        assert!(poll_once(&mut not_due).is_pending());

        assert_eq!(wake_expired(now + Duration::from_secs(20)), 1);
        assert!(poll_once(&mut due).is_ready());
        assert!(poll_once(&mut not_due).is_pending());
    }

    #[test]
    fn dropping_a_sleep_cancels_its_timer() {
        let deadline = Instant::now() + Duration::from_secs(10);
        {
            let mut sleep = Box::pin(sleep_until(deadline));
            assert!(poll_once(&mut sleep).is_pending());
            assert_eq!(next_deadline(), Some(deadline));
        }

        assert_eq!(next_deadline(), None, "取消后不该再有到期时间");
        assert_eq!(wake_expired(deadline), 0);
    }

    #[test]
    fn cancelled_timers_are_compacted_instead_of_accumulating() {
        // 一个更早到期的活定时器挡在堆顶，死条目因此无法从顶部被顺带清掉——
        // 这正是需要整理的场景（客户端要求长超时却很快被满足）。
        let mut live = Box::pin(sleep_until(Instant::now() + Duration::from_secs(1)));
        assert!(poll_once(&mut live).is_pending());

        let far_away = Instant::now() + Duration::from_secs(3600);
        for _ in 0..64 {
            let mut doomed = Box::pin(sleep_until(far_away));
            assert!(poll_once(&mut doomed).is_pending());
        }

        let entries = pending_entry_count();
        assert!(entries <= 4, "死条目必须被整理，实际残留 {entries} 个");
        assert_eq!(next_deadline(), Some(live.deadline()));
    }

    #[test]
    fn timers_sharing_a_deadline_wake_in_registration_order() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let deadline = Instant::now() + Duration::from_secs(10);

        for name in ["first", "second", "third"] {
            let log = log.clone();
            spawn(async move {
                sleep_until(deadline).await;
                log.borrow_mut().push(name);
            })
            .detach();
        }
        run_ready_tasks();

        assert_eq!(wake_expired(deadline), 3);
        run_ready_tasks();
        assert_eq!(
            *log.borrow(),
            ["first", "second", "third"],
            "同一时刻到期的定时器按登记顺序唤醒，保证公平且可复现"
        );
    }
}
