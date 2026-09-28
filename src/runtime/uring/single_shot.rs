//! 单发操作：一次提交，恰好产出一个完成事件；提交期间调用方的缓冲由内核持有。
//!
//! readiness 式 runtime 里 future 一 drop 就等于取消；完成式不行——drop 时 SQE 可能
//! 已经交给内核，而内核随时会读写我们的缓冲，提前释放就是 use-after-free。
//!
//! 因此 [`SingleShot`] 的 `Drop` 不取消操作，而是把资源**寄存**到共享状态里，
//! 等完成事件到达才真正释放。

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use super::completion::Completion;

/// 提交期间由内核持有的资源。
///
/// # Safety
///
/// 内核保存的是指向缓冲内容的裸指针，而等待中的 future 可以被移动。实现者必须
/// 保证移动 `Self` 不会移动内核所指向的那块内存：堆上的缓冲（`Bytes`、`Vec`、
/// `Box<[T]>`）满足，内联数组不满足。
pub unsafe trait StableResources: Unpin + 'static {}

// SAFETY: 内容在堆上，移动句柄不移动内容。
unsafe impl StableResources for bytes::Bytes {}
// SAFETY: 同上。
unsafe impl<T: Unpin + 'static> StableResources for Vec<T> {}
// SAFETY: 同上。
unsafe impl<T: 'static + ?Sized> StableResources for Box<T> {}
// SAFETY: 没有缓冲，内核不持有任何指针。
unsafe impl StableResources for () {}
// SAFETY: 两个分量各自满足，元组只是把它们放在一起。
unsafe impl<A: StableResources, B: StableResources> StableResources for (A, B) {}

/// 一个单发操作的共享状态：future 与 reactor 各持一个 `Rc`。
///
/// 状态由双方共享，future 的 `poll` 与 `drop` 因此无需访问 reactor，取消安全
/// 收敛成对这一个 `RefCell` 的读写。
pub(crate) struct SingleShotShared {
    state: RefCell<State>,
}

enum State {
    /// SQE 已提交，还没有 future 登记 waker。
    Submitted,
    /// 有 future 在等。
    Awaited(Waker),
    /// 完成事件已到，future 还没来取。
    Ready(Completion),
    /// future 已 drop，内核可能仍在读写这些资源；等完成事件到达才释放。
    Abandoned(Box<dyn Any>),
}

impl SingleShotShared {
    pub(crate) fn submitted() -> Rc<Self> {
        Rc::new(Self {
            state: RefCell::new(State::Submitted),
        })
    }

    /// reactor 收到完成事件。返回需要唤醒的 waker。
    ///
    /// 资源若寄存在此，会在返回前释放——此刻内核已经交还所有权。
    pub(crate) fn complete(&self, completion: Completion) -> Option<Waker> {
        let previous = self.state.replace(State::Ready(completion));
        match previous {
            State::Submitted => None,
            State::Awaited(waker) => Some(waker),
            State::Abandoned(resources) => {
                drop(resources);
                None
            }
            State::Ready(_) => {
                debug_assert!(false, "单发操作收到了两次完成事件");
                None
            }
        }
    }

    /// future 轮询：取走完成事件，或登记 waker。
    fn poll(&self, waker: &Waker) -> Option<Completion> {
        let mut state = self.state.borrow_mut();
        match &*state {
            State::Ready(completion) => Some(*completion),
            _ => {
                *state = State::Awaited(waker.clone());
                None
            }
        }
    }

    /// future 被 drop 而操作还没完成：把资源寄存起来。
    fn abandon(&self, resources: Box<dyn Any>) {
        let mut state = self.state.borrow_mut();
        if matches!(&*state, State::Ready(_)) {
            // 完成事件已到，内核不再碰这块内存。借用之外释放，避免 Drop 里的
            // 任意代码重入这个 RefCell。
            drop(state);
            drop(resources);
            return;
        }
        debug_assert!(
            !matches!(&*state, State::Abandoned(_)),
            "同一个操作的资源被寄存了两次"
        );
        *state = State::Abandoned(resources);
    }
}

/// 一个单发操作。
///
/// 完成时把资源交还给调用方，这样调用方可以复用缓冲。drop 不取消操作——见模块
/// 文档。
pub struct SingleShot<R: StableResources> {
    shared: Rc<SingleShotShared>,
    /// 随操作保留的资源。`None` 表示已经交还给调用方。
    resources: Option<R>,
}

impl<R: StableResources> SingleShot<R> {
    pub(crate) fn new(shared: Rc<SingleShotShared>, resources: R) -> Self {
        Self {
            shared,
            resources: Some(resources),
        }
    }
}

impl<R: StableResources> Future for SingleShot<R> {
    type Output = (Completion, R);

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match self.shared.poll(context.waker()) {
            Some(completion) => {
                let resources = self.resources.take().expect("同一个操作被轮询到完成两次");
                Poll::Ready((completion, resources))
            }
            None => Poll::Pending,
        }
    }
}

impl<R: StableResources> Drop for SingleShot<R> {
    fn drop(&mut self) {
        if let Some(resources) = self.resources.take() {
            self.shared.abandon(Box::new(resources));
        }
    }
}
