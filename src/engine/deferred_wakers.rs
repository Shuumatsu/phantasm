//! 延后的 waker：状态转移只收集 waker，放回借用之后再析构与唤醒。waker 的析构与唤醒都可能
//! 运行任意代码，包括重新进入 engine。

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
    pub(in crate::engine) fn drop_later(&mut self, waker: Option<Waker>) {
        self.to_drop.extend(waker);
    }

    pub(in crate::engine) fn wake_later(&mut self, waker: Option<Waker>) {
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
