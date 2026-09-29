//! 定时器在用户态维护而不用 `IORING_OP_TIMEOUT`：零 SQE，取消 O(1)。事件循环把最早
//! 到期时间作为 `io_uring_enter` 的等待上限。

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

pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        state: None,
    }
}

pub fn next_deadline() -> Option<Instant> {
    TIMERS.with_borrow_mut(|timers| timers.next_deadline())
}

pub fn wake_expired(now: Instant) -> usize {
    let expired = TIMERS.with_borrow_mut(|timers| timers.take_expired(now));
    let woken = expired.len();
    // 在借用之外唤醒：waker 可能重入定时器队列。
    for waker in expired {
        waker.wake();
    }
    woken
}

pub struct Sleep {
    deadline: Instant,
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
        // 堆里持有 `Weak`，释放 `Rc` 即取消。已触发的定时器已经出堆，不计为取消。
        if self.state.take().is_some_and(|state| !state.fired.get()) {
            let _ = TIMERS.try_with(|timers| {
                if let Ok(mut timers) = timers.try_borrow_mut() {
                    timers.note_cancellation();
                }
            });
        }
    }
}

struct TimerState {
    fired: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

struct TimerQueue {
    entries: BinaryHeap<Reverse<TimerEntry>>,
    /// 尚未触发也未取消的定时器数。死条目数由 `entries.len() - live` 推出，弹出死条目
    /// 不用记账。
    live: usize,
    next_sequence: u64,
}

struct TimerEntry {
    deadline: Instant,
    sequence: u64,
    state: Weak<TimerState>,
}

impl TimerQueue {
    fn new() -> Self {
        Self {
            entries: BinaryHeap::new(),
            live: 0,
            next_sequence: 0,
        }
    }

    fn register(&mut self, deadline: Instant, state: &Rc<TimerState>) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.entries.push(Reverse(TimerEntry {
            deadline,
            sequence,
            state: Rc::downgrade(state),
        }));
        self.live += 1;
    }

    fn note_cancellation(&mut self) {
        self.live -= 1;
        // 死条目要到原定到期时间才从堆顶弹出，长超时被提前取消时会堆积；过半时整理，
        // 摊销 O(1)。`Rc` 释放之后、记账之前，waker 的析构可能重入队列弹掉死条目，
        // 所以 `live` 可能暂时多于堆长。
        let dead = self.entries.len().saturating_sub(self.live);
        if dead > self.entries.len() / 2 {
            self.drop_cancelled();
        }
    }

    fn drop_cancelled(&mut self) {
        self.entries
            .retain(|entry| entry.0.state.strong_count() > 0);
    }

    fn next_deadline(&mut self) -> Option<Instant> {
        loop {
            let top = self.entries.peek()?;
            if top.0.state.strong_count() > 0 {
                return Some(top.0.deadline);
            }
            self.entries.pop();
        }
    }

    fn take_expired(&mut self, now: Instant) -> Vec<Waker> {
        let mut wakers = Vec::new();

        while let Some(top) = self.entries.peek() {
            if top.0.deadline > now {
                break;
            }
            let Reverse(expired) = self.entries.pop().expect("刚刚 peek 到");
            let Some(state) = expired.state.upgrade() else {
                continue;
            };
            state.fired.set(true);
            self.live -= 1;
            if let Some(waker) = state.waker.take() {
                wakers.push(waker);
            }
        }
        wakers
    }
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for TimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for TimerEntry {}

#[cfg(test)]
fn entry_count() -> usize {
    TIMERS.with_borrow(|timers| timers.entries.len())
}

#[cfg(test)]
fn live_count() -> usize {
    TIMERS.with_borrow(|timers| timers.live)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::{Duration, Instant};

    use super::{entry_count, live_count, next_deadline, sleep_until, wake_expired};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_deadline_already_in_the_past_resolves_without_registering() {
        let mut sleep = Box::pin(sleep_until(Instant::now() - Duration::from_secs(1)));
        assert!(poll_once(&mut sleep).is_ready());
        assert_eq!(entry_count(), 0, "过期的 deadline 不该占用槽位");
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
        // 更早到期的活定时器挡在堆顶，死条目无法从顶部顺带弹出。
        let mut live = Box::pin(sleep_until(Instant::now() + Duration::from_secs(1)));
        assert!(poll_once(&mut live).is_pending());

        let far_away = Instant::now() + Duration::from_secs(3600);
        for _ in 0..64 {
            let mut doomed = Box::pin(sleep_until(far_away));
            assert!(poll_once(&mut doomed).is_pending());
        }

        let entries = entry_count();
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

    #[test]
    fn timers_dropped_after_firing_are_not_counted_as_cancelled() {
        let now = Instant::now();
        let mut waiting = Box::pin(sleep_until(now + Duration::from_secs(60)));
        assert!(poll_once(&mut waiting).is_pending());

        for _ in 0..3 {
            let mut fired = Box::pin(sleep_until(now + Duration::from_secs(1)));
            assert!(poll_once(&mut fired).is_pending());
            assert_eq!(wake_expired(now + Duration::from_secs(1)), 1);
            assert!(poll_once(&mut fired).is_ready());
        }

        assert_eq!(entry_count(), 1);
        assert_eq!(live_count(), 1, "已触发的定时器出堆时就不再计入");
    }

    struct ReenteringWaker;

    impl Wake for ReenteringWaker {
        fn wake(self: Arc<Self>) {
            next_deadline();
        }
    }

    impl Drop for ReenteringWaker {
        fn drop(&mut self) {
            next_deadline();
        }
    }

    #[test]
    fn a_waker_reentering_the_queue_during_cancellation_keeps_the_count_exact() {
        let now = Instant::now();
        let mut earliest = Box::pin(sleep_until(now + Duration::from_secs(10)));
        let waker = Waker::from(Arc::new(ReenteringWaker));
        assert!(
            earliest
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        let mut later: Vec<_> = (0..2)
            .map(|_| Box::pin(sleep_until(now + Duration::from_secs(20))))
            .collect();
        for sleep in &mut later {
            assert!(poll_once(sleep).is_pending());
        }

        // waker 随 `Rc` 释放，析构时重入 `next_deadline`，在记账之前弹掉刚失效的堆顶。
        drop(earliest);

        assert_eq!(entry_count(), 2);
        assert_eq!(live_count(), 2, "活定时器数与堆里的活条目一致");
    }
}
