//! 事后记账的共享水位闸门，按 FIFO 逐个唤醒等待者复查。

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::config::Watermarks;

/// 占用达到高水位后关闭，降到低水位才重开。
///
/// 放行只控制开始工作的时机；已经开始的工作仍可记账并超过高水位。
pub struct WatermarkGate {
    watermarks: Watermarks,
    used: Cell<usize>,
    open: Cell<bool>,
    waiters: RefCell<VecDeque<Rc<Waiter>>>,
}

struct Waiter {
    waker: Cell<Option<Waker>>,
    /// 已通过或已取消，到达队首时剔除。
    departed: Cell<bool>,
}

impl WatermarkGate {
    pub fn new(watermarks: Watermarks) -> Self {
        Self {
            watermarks,
            used: Cell::new(0),
            open: Cell::new(true),
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    pub fn used(&self) -> usize {
        self.used.get()
    }

    pub fn is_open(&self) -> bool {
        self.open.get()
    }

    pub fn charge(&self, amount: usize) {
        let used = self.used.get().checked_add(amount).expect("占用计数溢出");
        self.used.set(used);
        self.update_gate();
    }

    pub fn release(&self, amount: usize) {
        let used = self
            .used
            .get()
            .checked_sub(amount)
            .expect("归还多于占用，记账已经错位");
        self.used.set(used);
        self.update_gate();
    }

    /// 等待闸门打开且排在自己之前的等待者离开。
    pub fn wait_open(&self) -> impl Future<Output = ()> + '_ {
        OpenWait {
            gate: self,
            waiter: None,
        }
    }

    fn update_gate(&self) {
        let was_open = self.open.get();
        let open = self.watermarks.next_open(was_open, self.used.get());
        self.open.set(open);
        if open && !was_open {
            self.wake_front();
        }
    }

    fn wake_front(&self) {
        let waker = {
            let mut waiters = self.waiters.borrow_mut();
            discard_departed(&mut waiters);
            waiters.front().and_then(|waiter| waiter.waker.take())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn discard_departed(waiters: &mut VecDeque<Rc<Waiter>>) {
    while waiters.front().is_some_and(|waiter| waiter.departed.get()) {
        waiters.pop_front();
    }
}

struct OpenWait<'gate> {
    gate: &'gate WatermarkGate,
    waiter: Option<Rc<Waiter>>,
}

impl Future for OpenWait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let gate = self.gate;
        let mut waiters = gate.waiters.borrow_mut();
        discard_departed(&mut waiters);
        let turn = match &self.waiter {
            Some(waiter) => waiters
                .front()
                .is_some_and(|front| Rc::ptr_eq(front, waiter)),
            None => waiters.is_empty(),
        };
        if gate.is_open() && turn {
            if let Some(waiter) = self.waiter.take() {
                waiter.departed.set(true);
                drop(waiters);
                gate.wake_front();
            }
            return Poll::Ready(());
        }

        if let Some(waiter) = &self.waiter {
            waiter.waker.set(Some(context.waker().clone()));
        } else {
            let waiter = Rc::new(Waiter {
                waker: Cell::new(Some(context.waker().clone())),
                departed: Cell::new(false),
            });
            waiters.push_back(Rc::clone(&waiter));
            self.waiter = Some(waiter);
        }
        Poll::Pending
    }
}

impl Drop for OpenWait<'_> {
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        waiter.departed.set(true);
        waiter.waker.take();
        if self.gate.is_open() {
            self.gate.wake_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::{Future, pending};
    use std::pin::Pin;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::WatermarkGate;
    use crate::config::Watermarks;
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn gate() -> WatermarkGate {
        WatermarkGate::new(Watermarks::new(100, 50).unwrap())
    }

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl WakeCount {
        fn get(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    fn poll(wait: Pin<&mut impl Future<Output = ()>>, waker: &Waker) -> Poll<()> {
        wait.poll(&mut Context::from_waker(waker))
    }

    #[test]
    fn hysteresis_applies_even_without_waiters() {
        let gate = gate();
        assert!(poll(Box::pin(gate.wait_open()).as_mut(), Waker::noop()).is_ready());
        gate.charge(100);
        assert!(!gate.is_open());
        gate.release(30);
        assert_eq!(gate.used(), 70);
        assert!(!gate.is_open());
        let mut wait = Box::pin(gate.wait_open());
        assert!(poll(wait.as_mut(), Waker::noop()).is_pending());
        gate.release(20);
        assert!(gate.is_open());
        assert!(poll(wait.as_mut(), Waker::noop()).is_ready());
        gate.charge(49);
        assert!(gate.is_open());
        gate.charge(1000);
        assert_eq!(gate.used(), 1099);
        assert!(!gate.is_open());
    }

    #[test]
    fn every_waiter_rechecks_after_the_previous_one_charges() {
        let gate = Rc::new(gate());
        gate.charge(100);
        let log = Rc::new(RefCell::new(Vec::new()));
        for index in 0..4 {
            let gate = Rc::clone(&gate);
            let log = Rc::clone(&log);
            spawn(async move {
                gate.wait_open().await;
                gate.charge(60);
                log.borrow_mut().push(index);
            })
            .detach();
        }
        run_ready_tasks();
        for count in 1..=4 {
            gate.release(60);
            let polls = run_ready_tasks();
            assert_eq!(*log.borrow(), (0..count).collect::<Vec<_>>());
            assert_eq!(gate.used(), 100);
            assert_eq!(polls, if count < 4 { 2 } else { 1 });
        }
    }

    #[test]
    fn charging_after_an_external_wait_does_not_reserve_headroom() {
        let gate = Rc::new(gate());
        gate.charge(100);
        let log = Rc::new(RefCell::new(Vec::new()));
        let mut tasks = Vec::new();
        for index in 0..4 {
            let gate = Rc::clone(&gate);
            let log = Rc::clone(&log);
            tasks.push(spawn(async move {
                gate.wait_open().await;
                log.borrow_mut().push(index);
                pending::<()>().await;
                gate.charge(60);
            }));
        }
        run_ready_tasks();
        gate.release(60);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0, 1, 2, 3]);
        assert_eq!(gate.used(), 40);
        drop(tasks);
        run_ready_tasks();
    }

    #[test]
    fn a_ready_newcomer_cannot_overtake_the_notified_head() {
        let gate = Rc::new(gate());
        gate.charge(100);
        let log = Rc::new(RefCell::new(Vec::new()));
        for index in 0..2 {
            let gate = Rc::clone(&gate);
            let log = Rc::clone(&log);
            spawn(async move {
                gate.wait_open().await;
                log.borrow_mut().push(index);
                gate.charge(60);
            })
            .detach();
            if index == 0 {
                run_ready_tasks();
            }
        }
        gate.release(60);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0]);
        gate.release(60);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0, 1]);
    }

    #[test]
    fn extra_polls_preserve_fifo_and_refresh_the_waker() {
        let gate = gate();
        gate.charge(100);
        let first_count = Arc::new(WakeCount::default());
        let old_count = Arc::new(WakeCount::default());
        let new_count = Arc::new(WakeCount::default());
        let mut first = Box::pin(gate.wait_open());
        let mut second = Box::pin(gate.wait_open());
        assert!(poll(first.as_mut(), &Waker::from(first_count.clone())).is_pending());
        assert!(poll(second.as_mut(), &Waker::from(old_count.clone())).is_pending());
        gate.release(60);
        assert!(poll(second.as_mut(), &Waker::from(new_count.clone())).is_pending());
        assert!(poll(first.as_mut(), Waker::noop()).is_ready());
        assert_eq!(first_count.get(), 1);
        assert_eq!(old_count.get(), 0);
        assert_eq!(new_count.get(), 1);
        assert!(poll(second.as_mut(), Waker::noop()).is_ready());
    }

    #[test]
    fn a_reclosed_gate_keeps_the_notified_head_in_place() {
        let gate = gate();
        gate.charge(100);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut first = Box::pin(gate.wait_open());
        assert!(poll(first.as_mut(), &waker).is_pending());
        gate.release(60);
        gate.charge(60);
        assert!(poll(first.as_mut(), &waker).is_pending());
        let mut second = Box::pin(gate.wait_open());
        assert!(poll(second.as_mut(), &waker).is_pending());
        gate.release(60);
        assert!(poll(second.as_mut(), &waker).is_pending());
        assert!(poll(first.as_mut(), &waker).is_ready());
        assert!(poll(second.as_mut(), &waker).is_ready());
        assert_eq!(count.get(), 3);
    }

    #[test]
    fn reopening_does_not_repeat_an_outstanding_notification() {
        let gate = gate();
        gate.charge(100);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut wait = Box::pin(gate.wait_open());
        assert!(poll(wait.as_mut(), &waker).is_pending());
        gate.release(60);
        gate.charge(60);
        gate.release(60);
        gate.release(1);
        assert_eq!(count.get(), 1);
        assert!(poll(wait.as_mut(), &waker).is_ready());
    }

    #[test]
    fn successive_cancellations_relay_to_the_first_survivor() {
        let gate = gate();
        gate.charge(100);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut waits: Vec<_> = (0..4).map(|_| Box::pin(gate.wait_open())).collect();
        for wait in &mut waits {
            assert!(poll(wait.as_mut(), &waker).is_pending());
        }
        gate.release(60);
        for cancellations in 1..=3 {
            drop(waits.remove(0));
            assert_eq!(count.get(), cancellations + 1);
        }
        assert!(poll(waits[0].as_mut(), &waker).is_ready());
        assert_eq!(count.get(), 4);
        assert_eq!(gate.used(), 40);
    }

    #[test]
    fn cancelled_entries_are_skipped_without_waking_them() {
        let gate = gate();
        gate.charge(100);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut first = Box::pin(gate.wait_open());
        let mut second = Box::pin(gate.wait_open());
        let mut third = Box::pin(gate.wait_open());
        assert!(poll(first.as_mut(), &waker).is_pending());
        assert!(poll(second.as_mut(), &waker).is_pending());
        assert!(poll(third.as_mut(), &waker).is_pending());
        drop(second);
        gate.release(60);
        assert!(poll(first.as_mut(), &waker).is_ready());
        assert!(poll(third.as_mut(), &waker).is_ready());
        assert_eq!(count.get(), 2);
    }

    #[test]
    fn an_empty_cancelled_queue_still_obeys_hysteresis() {
        let gate = gate();
        gate.charge(100);
        let mut wait = Box::pin(gate.wait_open());
        assert!(poll(wait.as_mut(), Waker::noop()).is_pending());
        drop(wait);
        gate.release(30);
        let mut newcomer = Box::pin(gate.wait_open());
        assert!(poll(newcomer.as_mut(), Waker::noop()).is_pending());
        gate.release(20);
        assert!(poll(newcomer.as_mut(), Waker::noop()).is_ready());
    }

    #[test]
    fn cancelling_the_head_while_closed_notifies_its_successor_on_reopening() {
        let gate = gate();
        gate.charge(100);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut first = Box::pin(gate.wait_open());
        let mut second = Box::pin(gate.wait_open());
        assert!(poll(first.as_mut(), &waker).is_pending());
        assert!(poll(second.as_mut(), &waker).is_pending());
        drop(first);
        assert_eq!(count.get(), 0);
        gate.release(60);
        assert_eq!(count.get(), 1);
        assert!(poll(second.as_mut(), &waker).is_ready());
        assert_eq!(count.get(), 1);
    }

    #[test]
    #[should_panic(expected = "归还多于占用")]
    fn over_release_is_a_programming_error() {
        let gate = gate();
        gate.charge(10);
        gate.release(11);
    }

    #[test]
    #[should_panic(expected = "占用计数溢出")]
    fn overflowing_usage_is_a_programming_error() {
        let gate = gate();
        gate.charge(usize::MAX);
        gate.charge(1);
    }
}
