//! 句柄：等待没有当场完成的单元给出结果。轮询、取消与析构各在站点的一次借用之内完成，waker
//! 在借用放回之后处理。

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use super::outcomes::Outcomes;
use super::site::Site;
use super::vocabulary::deferred_wakers;
use super::vocabulary::unit_address::UnitAddress;
#[cfg(test)]
use super::vocabulary::unit_address::UnitTag;

/// 没有当场完成的单元。完成时给出结果；析构即放弃结果：阻塞弹出随之取消等待，其余单元的
/// 结果丢弃。
#[must_use = "析构句柄即放弃单元的结果"]
pub struct Handle<'e> {
    site: &'e RefCell<Site>,
    unit: UnitAddress,
    completed: bool,
}

impl<'e> Handle<'e> {
    pub(super) fn new(site: &'e RefCell<Site>, unit: UnitAddress) -> Self {
        Self {
            site,
            unit,
            completed: false,
        }
    }

    /// 单元是 shard 上的等待者：阻塞弹出入队了等待者，可能一直等下去。其余单元的结果总会到达。
    /// 阻塞弹出没有当场定下时（键在远端，或者要等准入），本核处理入队等待者的 `Pop` 之后单元才
    /// 成为等待者，那时唤醒句柄。
    pub fn is_waiter(&self) -> bool {
        !self.completed && self.site.borrow().is_waiter(self.unit)
    }

    /// 取消阻塞弹出的等待。取消先生效时结果为空；shard 上的弹出或交接先于取消时，结果是弹出的
    /// 元素，弹出时键不是列表则是类型错误。结果定下时唤醒句柄，包括本核的等待者当场取消时；结果
    /// 由之后的轮询取得。其余单元，或者句柄完成之后，调用什么也不做。
    pub fn cancel_wait(&mut self) {
        if !self.completed {
            let unit = self.unit;
            deferred_wakers::transition(self.site, |site| ((), site.cancel_wait(unit)));
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn unit_tag(&self) -> UnitTag {
        self.unit.tag()
    }
}

impl<'e> Future for Handle<'e> {
    type Output = Outcomes<'e, 'static>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(!self.completed, "句柄完成之后不能再轮询");
        let Self { site, unit, .. } = *self;
        let polled = deferred_wakers::transition(site, |site| site.poll(unit, context.waker()));
        let outcomes = ready!(polled);
        self.completed = true;
        Poll::Ready(Outcomes::owned(outcomes))
    }
}

impl Drop for Handle<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let unit = self.unit;
            deferred_wakers::transition(self.site, |site| ((), site.abandon(unit)));
        }
    }
}
