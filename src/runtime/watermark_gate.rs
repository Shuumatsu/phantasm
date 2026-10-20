use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// 带滞回的上限：占用到达 `high` 即停止放行，降到 `low` 才恢复。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermarks {
    high: usize,
    low: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("低水位 {low} 必须低于高水位 {high}")]
pub struct InvertedWatermarks {
    pub high: usize,
    pub low: usize,
}

impl Watermarks {
    pub const fn new(high: usize, low: usize) -> Result<Self, InvertedWatermarks> {
        if low < high {
            Ok(Self { high, low })
        } else {
            Err(InvertedWatermarks { high, low })
        }
    }

    pub fn next_open(self, was_open: bool, used: usize) -> bool {
        if was_open {
            used < self.high
        } else {
            used <= self.low
        }
    }

    /// 均分成 `parts` 份之后每份的水位；`parts` 至少为 1。
    pub(crate) const fn divided(self, parts: usize) -> Result<Self, InvertedWatermarks> {
        Self::new(self.high / parts, self.low / parts)
    }
}

/// 放行只控制开始工作的时机，已经开始的工作仍可记账并超过高水位。等待者按 FIFO
/// 接力：重开时只唤醒队首，队首通过或放弃后再唤醒下一个，每个等待者都在前一个记账
/// 之后复查。
pub struct WatermarkGate {
    watermarks: Watermarks,
    used: Cell<usize>,
    open: Cell<bool>,
    waiters: RefCell<VecDeque<Rc<Waiter>>>,
}

struct Waiter {
    waker: Cell<Option<Waker>>,
    /// 已放弃的等待者到达队首时才移除。
    abandoned: Cell<bool>,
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

    pub fn wait_for_admission(&self) -> impl Future<Output = ()> + '_ {
        AdmissionWait {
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
            remove_abandoned(&mut waiters);
            waiters.front().and_then(|waiter| waiter.waker.take())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn remove_abandoned(waiters: &mut VecDeque<Rc<Waiter>>) {
    while waiters.front().is_some_and(|waiter| waiter.abandoned.get()) {
        waiters.pop_front();
    }
}

struct AdmissionWait<'gate> {
    gate: &'gate WatermarkGate,
    waiter: Option<Rc<Waiter>>,
}

impl Future for AdmissionWait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let gate = self.gate;
        let mut waiters = gate.waiters.borrow_mut();
        remove_abandoned(&mut waiters);
        let turn = match &self.waiter {
            Some(waiter) => waiters
                .front()
                .is_some_and(|front| Rc::ptr_eq(front, waiter)),
            None => waiters.is_empty(),
        };
        if gate.is_open() && turn {
            if let Some(waiter) = self.waiter.take() {
                // 轮到它即是队首。`waiter` 可能仍持有 waker，借用结束之后才析构。
                waiters.pop_front();
                drop(waiters);
                drop(waiter);
                gate.wake_front();
            }
            return Poll::Ready(());
        }

        if let Some(waiter) = &self.waiter {
            waiter.waker.set(Some(context.waker().clone()));
        } else {
            let waiter = Rc::new(Waiter {
                waker: Cell::new(Some(context.waker().clone())),
                abandoned: Cell::new(false),
            });
            waiters.push_back(Rc::clone(&waiter));
            self.waiter = Some(waiter);
        }
        Poll::Pending
    }
}

impl Drop for AdmissionWait<'_> {
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        waiter.abandoned.set(true);
        waiter.waker.take();
        if self.gate.is_open() {
            self.gate.wake_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::{WatermarkGate, Watermarks};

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
    fn extra_polls_preserve_fifo_and_refresh_the_waker() {
        let gate = gate();
        gate.charge(100);
        let first_count = Arc::new(WakeCount::default());
        let old_count = Arc::new(WakeCount::default());
        let new_count = Arc::new(WakeCount::default());
        let mut first = Box::pin(gate.wait_for_admission());
        let mut second = Box::pin(gate.wait_for_admission());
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
}
