//! 本核的 engine：执行单元与阻塞弹出。
//!
//! # 结构
//!
//! - 门面：[`Engine`] 提交单元，返回 [`Submitted`]。键都在本核的单元给出 [`Outcomes`]，其余
//!   单元给出 [`Handle`]。阻塞弹出能当场定下结果时给出结果，否则给出句柄。
//! - 单元：调用方经 [`OperationSink`] 先在 [`AccessSet`] 上按操作声明访问集，再在 [`Unit`] 上
//!   按调用顺序记下单键操作。单元拒绝访问集之外的操作。
//! - 站点（`Site`）：本核的协调者与参与者。协调者与参与者之间直接调用还是经邮箱发消息，只由
//!   站点决定。
//! - shard：键值存储与阻塞弹出的等待者。等待者的类型是泛型参数，对 shard 不透明。
//! - 路由：[`shard_of`] 给出键所属的 shard。`Split` 把单元拆分成各 shard 上的部分，结果到齐
//!   之后排回调用顺序。
//! - 延后的 waker：状态转移把 waker 收进 `DeferredWakers` 交回，放回借用之后再处理：经
//!   `deferred_wakers::transition`，或者由已经持有借用的一方调用 `apply_after_releasing`。
//!
//! # 执行
//!
//! 键都在本核的单元同步执行，读到的值借自存储。其余单元拆分成部分，各部分在所属的 shard 上
//! 执行，结果按调用顺序交给句柄。每个部分在一次借用之内执行完毕，其间不穿插别的单元。
//! 每个部分执行完毕即收尾：新建的列表交接给等待者。所以单元先追加、再弹出同一列表时，自己先
//! 拿到元素。
//!
//! # 借用
//!
//! 每次状态转移都在站点的一次借用之内完成。本核单元的借用随 [`Outcomes`] 交给调用方：取结果
//! 时逐个执行操作，析构时执行余下的操作并收尾。所以 [`Submitted`] 与 [`Outcomes`] 都不能跨越
//! await 持有。waker 的析构与唤醒可能重新进入 engine，所以都在借用放回之后进行。
//!
//! # 协议
//!
//! 从一个核发往另一个核的消息按发出的次序到达，消息只含拥有的数据。请求与报告的种类及其次序
//! 见站点的 `message` 模块。
//!
//! # 边界
//!
//! engine 只认识键、值与其上的操作，不读取时钟：期限由上层判断，到期时经句柄取消等待。

mod deferred_wakers;
mod handle;
mod operation;
mod outcomes;
mod routing;
mod shard;
mod site;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
mod two_field_vec;
mod unit;

use std::cell::{RefCell, RefMut};
use std::hint;
use std::rc::Rc;

pub use handle::Handle;
use operation::Operation;
pub use operation::{Elements, OperationSink, WrongType};
pub use outcomes::Outcomes;
pub use routing::shard_of;
pub use site::Message;
use site::{PopOrPending, Site, UnitAddress};
use two_field_vec::TwoFieldVec;
pub use unit::{AccessError, AccessSet, Unit};

use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;

/// 本核的 engine 门面。
pub struct Engine {
    site: RefCell<Site>,
}

impl Engine {
    /// 单核部署：路由恒为本核。
    pub fn new() -> Self {
        Self {
            site: RefCell::new(Site::new()),
        }
    }

    /// 多核部署中的一个核：键按 [`shard_of`] 路由，远端 shard 的操作经邮箱往返；核号与核数
    /// 取自邮箱。
    pub fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>) -> Self {
        Self {
            site: RefCell::new(Site::with_mailbox(mailbox)),
        }
    }

    /// 提交单元：键都在本核时结果当场可取；否则发出各部分，返回等各部分结果的句柄。
    // 内联进调用方，有操作落在别的 shard 上的一支标为冷路径：本核单元的结果才能就地构造在
    // 调用方的栈帧里，不因另一支而整体经内存搬动。
    #[inline(always)]
    pub fn submit<'k>(&self, unit: Unit<'k>) -> Submitted<'_, 'k> {
        let operations = unit.into_operations();
        let site = self.site.borrow_mut();
        if !site.is_local(&operations) {
            hint::cold_path();
            return Submitted::Pending(Handle::new(&self.site, submit_across(site, operations)));
        }
        Submitted::Ready(Outcomes::executing(site, operations))
    }

    /// 阻塞弹出。键在本核时，列表有元素就当场弹出，键不是列表就当场给出类型错误，否则在同一步
    /// 入队等待者并给出句柄。键在远端时总是给出句柄，由所属的 shard 弹出或入队等待者。判空与
    /// 入队在同一步，所以此后新建的列表交接时，这个等待者已在队列里，按入队先后得到元素。
    // 不内联进调用方：阻塞弹出连同键在远端时发出的 `PopOrWait` 不在热路径上，内联进去会打乱
    // 调用方提交单元那一支的寄存器分配与栈帧布局。
    #[inline(never)]
    pub fn pop_front_or_wait(&self, key: &[u8]) -> Submitted<'_, 'static> {
        let popped_or_pending = self.site.borrow_mut().pop_front_or_wait(key);
        match popped_or_pending {
            PopOrPending::Popped(outcomes) => Submitted::Ready(Outcomes::owned(outcomes)),
            PopOrPending::Pending(unit) => Submitted::Pending(Handle::new(&self.site, unit)),
        }
    }

    /// 处理别的核经邮箱发来的一条消息；每个发送核的消息按它发出的次序逐条交来。waker 在借用
    /// 之外唤醒。
    pub fn receive(&self, from: CoreId, message: Message) {
        deferred_wakers::transition(&self.site, |site| ((), site.receive(from, message)));
    }

    /// 协调者没有待定单元，shard 上没有等待者。
    #[cfg(test)]
    pub(crate) fn is_quiescent(&self) -> bool {
        self.site.borrow().is_quiescent()
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

/// 提交之后的单元：结果可取，或者要等句柄。
#[must_use = "没有当场完成的单元要等句柄给出结果"]
pub enum Submitted<'e, 'k> {
    /// 结果可以取了；本核的单元在取结果的同时执行。
    Ready(Outcomes<'e, 'k>),
    /// 没有当场完成：等句柄给出结果。
    Pending(Handle<'e>),
}

/// 发出各部分、执行本核的部分，放回借用之后再唤醒。
// 只交回单元地址：经返回槽交回整个句柄会把调用方的另一支也拖进内存。
#[inline(never)]
fn submit_across(
    mut site: RefMut<'_, Site>,
    operations: TwoFieldVec<Operation<'_>>,
) -> UnitAddress {
    let (unit, wakers) = site.submit_across(operations);
    wakers.apply_after_releasing(site);
    unit
}
