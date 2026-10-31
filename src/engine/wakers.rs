//! 延后的 waker：状态转移只收集 waker，放回借用之后再析构与唤醒。waker 的析构与唤醒都可能
//! 运行任意代码，包括重新进入 engine。
//!
//! 任务留下的 waker 放在 [`WakerSlot`] 里，换下与取走的收进 [`DeferredWakers`] 交回，放回借用之后
//! 再处理：经 [`transition`]，或者由已经持有借用的一方调用
//! [`DeferredWakers::apply_after_releasing`]。

use std::cell::{RefCell, RefMut};
use std::task::Waker;

use smallvec::SmallVec;

/// 状态转移交回的 waker：借用放回之后先析构 `to_drop`，再唤醒 `to_wake`。
#[must_use = "waker 要在借用之外析构与唤醒"]
#[derive(Default)]
pub(in crate::engine) struct DeferredWakers {
    to_drop: SmallVec<[Waker; 1]>,
    to_wake: SmallVec<[Waker; 2]>,
}

impl DeferredWakers {
    fn drop_later(&mut self, waker: Option<Waker>) {
        self.to_drop.extend(waker);
    }

    fn wake_later(&mut self, waker: Option<Waker>) {
        self.to_wake.extend(waker);
    }

    pub(in crate::engine) fn extend(&mut self, other: DeferredWakers) {
        self.to_drop.extend(other.to_drop);
        self.to_wake.extend(other.to_wake);
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_empty(&self) -> bool {
        self.to_drop.is_empty() && self.to_wake.is_empty()
    }

    /// 放回状态转移所在的借用，再析构、唤醒。
    pub(in crate::engine) fn apply_after_releasing<T>(self, guard: RefMut<'_, T>) {
        drop(guard);
        let Self { to_drop, to_wake } = self;
        drop(to_drop);
        for waker in to_wake {
            waker.wake();
        }
    }
}

/// 一个任务留下的 waker，至多一个：待定单元的句柄，或者扫描任务。
#[derive(Default)]
pub(in crate::engine) struct WakerSlot(Option<Waker>);

impl WakerSlot {
    /// 留下 `waker`；留着的 waker 会唤醒同一个任务时不换。换下的交给 `wakers` 析构。
    pub(in crate::engine) fn register(&mut self, waker: &Waker, wakers: &mut DeferredWakers) {
        if !self
            .0
            .as_ref()
            .is_some_and(|registered| registered.will_wake(waker))
        {
            wakers.drop_later(self.0.replace(waker.clone()));
        }
    }

    /// 取走留着的 waker，交给 `wakers` 唤醒。
    pub(in crate::engine) fn wake(&mut self, wakers: &mut DeferredWakers) {
        wakers.wake_later(self.0.take());
    }

    /// 取走留着的 waker，交给 `wakers` 析构，不唤醒。
    pub(in crate::engine) fn discard(&mut self, wakers: &mut DeferredWakers) {
        wakers.drop_later(self.0.take());
    }
}

/// 在一次借用之内完成状态转移，放回借用之后再处理它交回的 waker。
pub(in crate::engine) fn transition<S, R>(
    cell: &RefCell<S>,
    step: impl FnOnce(&mut S) -> (R, DeferredWakers),
) -> R {
    let mut state = cell.borrow_mut();
    let (result, wakers) = step(&mut state);
    wakers.apply_after_releasing(state);
    result
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::task::Waker;

    use super::{DeferredWakers, WakerSlot};
    use crate::runtime::testing::Flag;

    fn apply(wakers: DeferredWakers) {
        let cell = RefCell::new(());
        wakers.apply_after_releasing(cell.borrow_mut());
    }

    /// 槽里留着以 `flag` 唤醒的 waker。
    fn registered(flag: &Arc<Flag>) -> WakerSlot {
        let mut slot = WakerSlot::default();
        let mut wakers = DeferredWakers::default();
        slot.register(&Waker::from(Arc::clone(flag)), &mut wakers);
        assert!(wakers.is_empty(), "空槽留下 waker，没有换下的");
        slot
    }

    #[test]
    fn a_slot_keeps_a_waker_that_will_wake_and_hands_back_a_replaced_one_to_drop() {
        let first = Arc::new(Flag::default());
        let waker = Waker::from(Arc::clone(&first));
        let mut slot = WakerSlot::default();
        let mut wakers = DeferredWakers::default();
        slot.register(&waker, &mut wakers);
        slot.register(&waker, &mut wakers);
        assert!(wakers.is_empty(), "会唤醒同一个任务的 waker 不换");
        drop(waker);

        let second = Arc::new(Flag::default());
        slot.register(&Waker::from(Arc::clone(&second)), &mut wakers);
        assert_eq!(
            (wakers.to_drop.len(), wakers.to_wake.len()),
            (1, 0),
            "换下的 waker 交回析构"
        );
        apply(wakers);
        assert_eq!(Arc::strong_count(&first), 1, "换下的 waker 已析构");
        assert!(!first.is_set(), "换下的 waker 不唤醒");

        let mut wakers = DeferredWakers::default();
        slot.wake(&mut wakers);
        apply(wakers);
        assert!(second.is_set(), "留着的是新的 waker");
    }

    #[test]
    fn waking_takes_the_waker_and_wakes_it_once() {
        let flag = Arc::new(Flag::default());
        let mut slot = registered(&flag);
        let mut wakers = DeferredWakers::default();
        slot.wake(&mut wakers);
        assert_eq!((wakers.to_drop.len(), wakers.to_wake.len()), (0, 1));
        apply(wakers);
        assert!(flag.take(), "取走的 waker 唤醒");
        assert_eq!(Arc::strong_count(&flag), 1, "唤醒之后不再留着");

        let mut wakers = DeferredWakers::default();
        slot.wake(&mut wakers);
        assert!(wakers.is_empty(), "空槽没有可唤醒的 waker");
    }

    #[test]
    fn discarding_drops_the_waker_without_waking_it() {
        let flag = Arc::new(Flag::default());
        let mut slot = registered(&flag);
        let mut wakers = DeferredWakers::default();
        slot.discard(&mut wakers);
        assert_eq!((wakers.to_drop.len(), wakers.to_wake.len()), (1, 0));
        apply(wakers);
        assert!(!flag.is_set(), "取走的 waker 不唤醒");
        assert_eq!(Arc::strong_count(&flag), 1, "取走的 waker 已析构");

        let mut wakers = DeferredWakers::default();
        slot.wake(&mut wakers);
        assert!(wakers.is_empty(), "丢弃之后槽是空的");
    }
}
