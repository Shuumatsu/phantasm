use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use super::Engine;
use super::coordination::EntryAddress;
use super::outcomes::Outcomes;

/// 没有当场完成的单元。完成时给出结果；析构即放弃结果：阻塞弹出随之撤销等待，其余单元的
/// 结果丢弃。
#[must_use = "析构句柄即放弃单元的结果"]
pub struct Handle<'e> {
    engine: &'e Engine,
    address: EntryAddress,
    completed: bool,
}

impl<'e> Handle<'e> {
    pub(super) fn new(engine: &'e Engine, address: EntryAddress) -> Self {
        Self {
            engine,
            address,
            completed: false,
        }
    }

    /// 单元在等别的连接：阻塞弹出加入了等待者，可能一直等下去。其余单元的结果总会到达。远端
    /// 的阻塞弹出在 `Granted` 带回等待者编号时才开始等，那时句柄被唤醒。
    pub fn waits_for_other_connections(&self) -> bool {
        !self.completed
            && self
                .engine
                .state
                .borrow()
                .waits_for_other_connections(self.address)
    }

    /// 撤销阻塞弹出的等待。撤销先生效时结果为空；授予时的弹出或交接先于撤销时，结果是弹出的
    /// 元素，授予时键不是列表则是类型错误。结果由之后的轮询取得，撤销本身不唤醒。作用域单元
    /// 没有等待可撤销。完成之后调用无效果。
    pub fn revoke(&mut self) {
        if !self.completed {
            self.engine.state.borrow_mut().revoke(self.address);
        }
    }
}

impl<'e> Future for Handle<'e> {
    type Output = Outcomes<'e, 'static>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(!self.completed, "句柄完成之后不能再轮询");
        let Self {
            engine, address, ..
        } = *self;
        let polled = engine.transition(|state| state.poll(address, context.waker()));
        let outcomes = ready!(polled);
        self.completed = true;
        Poll::Ready(Outcomes::owned(outcomes))
    }
}

impl Drop for Handle<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let address = self.address;
            self.engine.transition(|state| ((), state.release(address)));
        }
    }
}
