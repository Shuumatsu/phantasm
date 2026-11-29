//! 定时器在用户态维护而不用 `IORING_OP_TIMEOUT`：零 SQE，放弃 O(1)。事件循环把最早
//! 到期时间作为 `io_uring_enter` 的等待上限。

use std::cell::{Cell, RefCell};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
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

pub(super) fn next_deadline() -> Option<Instant> {
    TIMERS.with_borrow_mut(|timers| timers.next_deadline())
}

pub(super) fn wake_expired(now: Instant) -> usize {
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

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        match &self.state {
            Some(state) if state.phase.get() == Phase::Fired => Poll::Ready(()),
            Some(state) => {
                state.waker.replace(Some(context.waker().clone()));
                Poll::Pending
            }
            None => {
                if self.deadline <= Instant::now() {
                    return Poll::Ready(());
                }
                let state = Rc::new(TimerState {
                    phase: Cell::new(Phase::Armed),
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
        let Some(state) = self.state.take() else {
            return;
        };
        let released_waker = TIMERS.try_with(|timers| timers.borrow_mut().abandon(&state));
        drop(released_waker);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Armed,
    Fired,
    Abandoned,
}

struct TimerState {
    phase: Cell<Phase>,
    waker: RefCell<Option<Waker>>,
}

struct TimerQueue {
    entries: BinaryHeap<Reverse<TimerEntry>>,
    abandoned_entries: usize,
    next_sequence: u64,
}

struct TimerEntry {
    deadline: Instant,
    sequence: u64,
    state: Rc<TimerState>,
}

impl TimerQueue {
    fn new() -> Self {
        Self {
            entries: BinaryHeap::new(),
            abandoned_entries: 0,
            next_sequence: 0,
        }
    }

    fn register(&mut self, deadline: Instant, state: &Rc<TimerState>) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.entries.push(Reverse(TimerEntry {
            deadline,
            sequence,
            state: Rc::clone(state),
        }));
    }

    fn abandon(&mut self, state: &TimerState) -> Option<Waker> {
        if state.phase.get() != Phase::Armed {
            return None;
        }
        state.phase.set(Phase::Abandoned);
        self.abandoned_entries += 1;
        if self.abandoned_entries > self.entries.len() / 2 {
            self.remove_abandoned();
        }
        state.waker.take()
    }

    fn remove_abandoned(&mut self) {
        self.entries
            .retain(|entry| entry.0.state.phase.get() == Phase::Armed);
        self.abandoned_entries = 0;
    }

    fn next_deadline(&mut self) -> Option<Instant> {
        loop {
            let top = self.entries.peek()?;
            if top.0.state.phase.get() == Phase::Armed {
                return Some(top.0.deadline);
            }
            self.entries.pop();
            self.abandoned_entries -= 1;
        }
    }

    fn take_expired(&mut self, now: Instant) -> Vec<Waker> {
        let mut wakers = Vec::new();

        while let Some(top) = self.entries.peek() {
            if top.0.deadline > now {
                break;
            }
            let Reverse(expired) = self.entries.pop().expect("刚刚 peek 到");
            match expired.state.phase.get() {
                Phase::Armed => {
                    expired.state.phase.set(Phase::Fired);
                    wakers.extend(expired.state.waker.take());
                }
                Phase::Abandoned => self.abandoned_entries -= 1,
                Phase::Fired => unreachable!("已触发的定时器不在堆里"),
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
fn abandoned_entry_count() -> usize {
    TIMERS.with_borrow(|timers| timers.abandoned_entries)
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

    use super::{abandoned_entry_count, entry_count, next_deadline, sleep_until, wake_expired};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn abandoned_timers_are_removed_instead_of_accumulating() {
        // 更早到期的活定时器挡在堆顶，死条目无法从顶部顺带弹出。
        let mut live = Box::pin(sleep_until(Instant::now() + Duration::from_secs(1)));
        assert!(poll_once(&mut live).is_pending());

        let far_away = Instant::now() + Duration::from_secs(3600);
        for _ in 0..64 {
            let mut doomed = Box::pin(sleep_until(far_away));
            assert!(poll_once(&mut doomed).is_pending());
        }

        let entries = entry_count();
        assert!(entries <= 4, "死条目必须被移除，实际残留 {entries} 个");
        assert_eq!(next_deadline(), Some(live.deadline));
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
    fn timers_dropped_after_firing_are_not_counted_as_abandoned() {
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
        assert_eq!(abandoned_entry_count(), 0, "已触发的定时器不计为放弃");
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
    fn a_waker_reentering_the_queue_during_abandonment_keeps_the_count_exact() {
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

        drop(earliest);

        assert_eq!(entry_count(), 2);
        assert_eq!(abandoned_entry_count(), 0, "重入弹掉的放弃条目不再计数");
    }
}
