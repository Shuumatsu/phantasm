//! 本核的 engine：单元提交之后执行，没有当场完成的单元与阻塞弹出以句柄等待。
//!
//! 单元先给出访问集，再按调用顺序记下操作，访问集之外的操作被拒绝；记下操作不触及 engine。
//! 提交时取得 engine 的一次借用，本核单元的操作都在这次借用之内执行：取结果时逐个执行，尚未
//! 取结果的在结果析构时执行，随后单元收尾，新建的列表交给等待者，借用放回。提交之前析构单元，
//! 记下的操作随之丢弃。
//!
//! 内部是站点：本核的 shard 拥有键值存储与等待者；协调者为没有当场完成的单元各保留一个待定
//! 单元，结果经由它交给句柄并以 waker 通知。门面的每个方法都在一次借用之内完成状态转移；本核
//! 单元的这次借用随 [`Outcomes`] 交给调用方，所以 [`Submitted`] 与 [`Outcomes`] 都不能跨越
//! await 持有。轮询换下的与句柄取走结果或析构时取下的 waker 在借用之外析构，完成的句柄在借用
//! 之外唤醒。
//!
//! 站点按操作的键路由：键都在本核的单元同步完成；其余单元提交时拆分成各 shard 上的部分，每个
//! 远端部分合成一条 `Execute` 请求，本核的部分当场执行，各部分结果随 `Executed` 报告回来后按
//! 调用顺序交给句柄。键在远端的阻塞弹出经 `PopOrWait` 请求在所属的 shard 上入队等待者；取消经
//! `Cancel` 请求送去，生效时回以 `Cancelled` 报告，交接的元素随 `HandedOff` 报告送回协调者。
//! 句柄取走结果或析构之后待定单元脱离句柄，待回复到齐后回收。
//!
//! 期限、对端关闭与断开的检测属于上层，这里不读取时钟。只认识键、值与其上的操作，不认识命令名
//! 与 RESP。

mod effects;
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

use smallvec::smallvec;

pub use handle::Handle;
pub use operation::{Elements, OperationSink, WrongType};
use operation::{Operation, Outcome};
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

    /// 提交单元：键都在本核时结果当场可取；否则发出各部分，返回等各部分结果的句柄。单元的操作
    /// 执行完毕之后单元收尾，新建的列表在收尾时交给等待者，单元先追加、再弹出同一列表时自己先
    /// 拿到元素。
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

    /// 按单 shard 单元执行：弹出，或者在同一步入队等待者，随即收尾；此后新建的列表一定交接
    /// 给它。
    // 不内联进调用方：阻塞弹出连同键在远端时发出的 `PopOrWait` 不在热路径上，内联进去会打乱
    // 调用方提交单元那一支的寄存器分配与栈帧布局。
    #[inline(never)]
    pub fn pop_front_or_wait(&self, key: &[u8]) -> Submitted<'_, 'static> {
        let reply = self.site.borrow_mut().pop_front_or_wait(key);
        match reply {
            PopOrPending::Popped(popped) => {
                let outcome = Outcome::PopFront(popped.map(Some));
                Submitted::Ready(Outcomes::owned(smallvec![outcome]))
            }
            PopOrPending::Pending(unit) => Submitted::Pending(Handle::new(&self.site, unit)),
        }
    }

    /// 处理别的核经邮箱发来的一条消息；每个发送核的消息按它发出的次序逐条交来。完成的句柄在
    /// 借用之外唤醒。
    pub fn receive(&self, from: CoreId, message: Message) {
        effects::transition(&self.site, |site| ((), site.receive(from, message)));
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

/// 提交的结果。
#[must_use = "挂起的单元要等句柄给出结果"]
pub enum Submitted<'e, 'k> {
    /// 结果可以取了；本核的单元在取结果的同时执行。
    Ready(Outcomes<'e, 'k>),
    Pending(Handle<'e>),
}

/// 单元有操作落在别的 shard 上：发出各部分，本核的部分当场执行；返回等各部分结果的待定单元。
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
