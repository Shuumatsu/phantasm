//! 单发操作：一次提交，恰好产出一个完成事件；提交期间调用方的资源由内核使用。
//!
//! 资源放在 future 与 reactor 共享的状态里。reactor 那一份引用直到完成事件到达才释放，
//! 它在不在就是“内核可能仍在使用资源”的唯一凭证：资源随最后一份引用释放，不会早于
//! 内核放手。
//!
//! drop 即取消：尚未发布的撤回，已经发布的请求内核取消，资源留到完成事件。

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use super::completion::Completion;
use super::operation_table::OperationId;

/// 提交期间由内核使用的资源。
///
/// # Safety
///
/// SQE 在资源移入共享状态之前构造，内核保存的是那时取得的裸指针。实现者必须保证
/// 移动 `Self` 不会移动内核所指向的那块内存：堆上的缓冲（`Bytes`、`Vec`、`Box<[T]>`）
/// 满足，内联数组不满足。
pub unsafe trait StableResources: 'static {}

// SAFETY: 内容在堆上，移动句柄不移动内容。
unsafe impl StableResources for bytes::Bytes {}
// SAFETY: 同上。
unsafe impl<T: 'static> StableResources for Vec<T> {}
// SAFETY: 同上。
unsafe impl<T: 'static + ?Sized> StableResources for Box<T> {}
// SAFETY: 同上。
unsafe impl<T: 'static + ?Sized> StableResources for Rc<T> {}
// SAFETY: 没有缓冲，内核不持有任何指针。
unsafe impl StableResources for () {}
// SAFETY: 两个分量各自满足，元组只是把它们放在一起。
unsafe impl<A: StableResources, B: StableResources> StableResources for (A, B) {}

/// 一个单发操作的共享状态：future 与 reactor 各持一个 `Rc`。
pub(crate) struct SingleShotShared<R: ?Sized> {
    state: RefCell<State>,
    resources: R,
}

enum State {
    /// 完成事件未到。`Some` 是最近一次轮询留下的 waker。
    Waiting(Option<Waker>),
    /// 完成事件已到，future 还没来取。
    Ready(Completion),
}

impl<R: StableResources> SingleShotShared<R> {
    pub(crate) fn new(resources: R) -> Rc<Self> {
        Rc::new(Self {
            state: RefCell::new(State::Waiting(None)),
            resources,
        })
    }
}

impl<R: ?Sized> SingleShotShared<R> {
    /// reactor 收到完成事件。返回需要唤醒的 waker。
    pub(crate) fn complete(&self, completion: Completion) -> Option<Waker> {
        match self.state.replace(State::Ready(completion)) {
            State::Waiting(waker) => waker,
            State::Ready(_) => {
                debug_assert!(false, "单发操作收到了两次完成事件");
                None
            }
        }
    }

    /// future 轮询：取走完成事件，或登记 waker。
    fn poll(&self, waker: &Waker) -> Option<Completion> {
        match &mut *self.state.borrow_mut() {
            State::Ready(completion) => Some(*completion),
            State::Waiting(registered) => {
                *registered = Some(waker.clone());
                None
            }
        }
    }

    /// 消费者离开：完成事件到达时不再唤醒它的任务，登记表也不再经 waker 延长那个
    /// 任务的寿命。
    fn clear_waker(&self) {
        // 借用之外析构 waker，避免析构里的任意代码重入这个 `RefCell`。
        let _waker = match &mut *self.state.borrow_mut() {
            State::Waiting(waker) => waker.take(),
            State::Ready(_) => None,
        };
    }
}

/// 一个单发操作。完成时把资源交还给调用方；drop 即取消。
pub struct SingleShot<R: StableResources> {
    /// 取消请求靠它指认操作。
    id: OperationId,
    /// `None` 表示结果连同资源已经交还调用方。
    shared: Option<Rc<SingleShotShared<R>>>,
}

impl<R: StableResources> SingleShot<R> {
    pub(crate) fn new(id: OperationId, shared: Rc<SingleShotShared<R>>) -> Self {
        Self {
            id,
            shared: Some(shared),
        }
    }
}

impl<R: StableResources> Future for SingleShot<R> {
    type Output = (Completion, R);

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let shared = self.shared.as_ref().expect("同一个操作被轮询到完成两次");
        let Some(completion) = shared.poll(context.waker()) else {
            return Poll::Pending;
        };
        // 收割在投递完成事件的同一步里注销登记，完成事件一到，这就是唯一的引用。
        let SingleShotShared { resources, .. } = self
            .shared
            .take()
            .and_then(Rc::into_inner)
            .expect("完成事件到达时登记已经注销");
        Poll::Ready((completion, resources))
    }
}

impl<R: StableResources> Drop for SingleShot<R> {
    fn drop(&mut self) {
        let Some(shared) = &self.shared else { return };
        // 登记表仍持有另一份引用：内核可能仍在使用资源，交给 reactor 按阶段处理。
        if Rc::strong_count(shared) > 1 {
            shared.clear_waker();
            super::reactor::cancel(self.id);
        }
    }
}
