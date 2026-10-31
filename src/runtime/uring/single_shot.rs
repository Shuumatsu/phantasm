use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use super::completion::Completion;
use super::operation_table::OperationId;

/// # Safety
///
/// SQE 在资源移入共享状态之前构造，内核保存的是那时取得的裸指针。移动 `Self` 不得
/// 移动内核所指向的内存：堆上的缓冲满足，内联数组不满足。
pub(crate) unsafe trait StableResources: 'static {}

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
// SAFETY: 两个分量各自满足。
unsafe impl<A: StableResources, B: StableResources> StableResources for (A, B) {}

pub(super) struct SingleShotShared<R: ?Sized> {
    state: RefCell<State>,
    resources: R,
}

enum State {
    Waiting(Option<Waker>),
    Ready(Completion),
}

impl<R: StableResources> SingleShotShared<R> {
    pub(super) fn new(resources: R) -> Rc<Self> {
        Rc::new(Self {
            state: RefCell::new(State::Waiting(None)),
            resources,
        })
    }
}

impl<R: ?Sized> SingleShotShared<R> {
    pub(super) fn complete(&self, completion: Completion) -> Option<Waker> {
        match self.state.replace(State::Ready(completion)) {
            State::Waiting(waker) => waker,
            State::Ready(_) => {
                debug_assert!(false, "单发操作收到了两次完成事件");
                None
            }
        }
    }

    fn poll_completion(&self, waker: &Waker) -> Poll<Completion> {
        match &mut *self.state.borrow_mut() {
            State::Ready(completion) => Poll::Ready(*completion),
            State::Waiting(registered) => {
                *registered = Some(waker.clone());
                Poll::Pending
            }
        }
    }

    fn clear_waker(&self) {
        // 借用之外析构 waker：析构可能运行任意代码，重入这个 `RefCell`。
        let _waker = match &mut *self.state.borrow_mut() {
            State::Waiting(waker) => waker.take(),
            State::Ready(_) => None,
        };
    }
}

pub(crate) struct SingleShot<R: StableResources> {
    id: OperationId,
    shared: Option<Rc<SingleShotShared<R>>>,
}

impl<R: StableResources> SingleShot<R> {
    pub(super) fn new(id: OperationId, shared: Rc<SingleShotShared<R>>) -> Self {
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
        let Poll::Ready(completion) = shared.poll_completion(context.waker()) else {
            return Poll::Pending;
        };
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
        // 登记表仍持有引用：内核可能仍在使用资源。
        if Rc::strong_count(shared) > 1 {
            shared.clear_waker();
            super::reactor::request_cancel(self.id);
        }
    }
}
