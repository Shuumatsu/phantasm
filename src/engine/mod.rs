//! 本核的 engine：执行单元与阻塞弹出。
//!
//! # 结构
//!
//! - 门面：[`Engine`] 提交单元，返回 [`Submitted`]。当场准入的单元给出 [`Outcomes`]，其余单元
//!   给出 [`Handle`]。阻塞弹出能当场定下结果时给出结果，否则给出句柄。
//! - 单元：调用方在 [`Unit`] 上按调用顺序记下单键操作，提交之前不触及 engine。
//! - 站点（`Site`）：本核的协调者与参与者。两者之间只经站点收发消息：发往本核的排进本核的
//!   队列，发往别的核的经邮箱。多核部署时站点还持有本 shard 的 VLL 与本核的排序键时钟。
//! - shard：键值存储与阻塞弹出的等待者。等待者的类型是泛型参数，对 shard 不透明。
//! - 路由：[`shard_of`] 给出键所属的 shard。`Split` 把单元拆分成各 shard 上的部分，结果到齐
//!   之后排回调用顺序。
//! - 延后的 waker：状态转移把 waker 收进 `DeferredWakers` 交回，放回借用之后再处理：经
//!   `deferred_wakers::transition`，或者由已经持有借用的一方调用 `apply_after_releasing`。
//! - 观察：站点在状态转移的关键位置调用 `observe::Observer`，测试构建把事件写进记录器，生产构建
//!   是空操作。事件只经观察者记下：新增事件在 `observe` 的两个 impl 块里各加一个方法，并加一个
//!   `EventKind` 变体。
//!
//! # 执行
//!
//! 单元当场准入时同步执行，读到的值借自存储：键都在本核，并且本 shard 的 VLL 为空或与在途的
//! 登记都不冲突。其余单元交给协调者。只有一个部分的单元以一条 `Execute` 交给所属的 shard：shard
//! 当场准入时执行，否则以本核的排序键排队，获得授予的那一步执行。有多个部分的单元先在各部分上
//! 准入，各部分都获得授予即到达锁点：只读的部分在授予时读，含写的部分在锁点之后执行。登记从授予
//! 持有到离开，所以多 shard 单元原子并且可串行化。
//!
//! 每个部分在一次借用之内执行完毕，其间不穿插别的单元。部分执行完毕即收尾：新建的列表交接给
//! 等待者，之后它的登记才离开。所以单元先追加、再弹出同一列表时，自己先拿到元素。离开可能授予
//! 排队的新队首；多核部署的扫描任务在 [`Engine::sweep_needed`] 就绪时调用 [`Engine::sweep`]，
//! 授予其余变得可授予的登记。
//!
//! # 借用
//!
//! 每次状态转移都在站点的一次借用之内完成。本核单元的借用随 [`Outcomes`] 交给调用方：取结果
//! 时逐个执行操作，析构时执行余下的操作并收尾。所以 [`Submitted`] 与 [`Outcomes`] 都不能跨越
//! await 持有。waker 的析构与唤醒可能重新进入 engine，所以都在借用放回之后进行。
//!
//! # 协议
//!
//! 一个核发往同一个核的消息按发出的次序处理，目的地是它自己还是别的核都一样；消息只含拥有
//! 的数据。发往本核的消息在发出它的那次借用之内处理完。请求与报告的种类及其次序见站点的
//! `message` 模块。
//!
//! # 边界
//!
//! engine 只认识键、值与其上的操作。期限由上层判断，到期时经句柄取消等待。engine 自己不读取
//! 时钟：只读注入的物理时钟（[`PhysicalClock`]），并且只用于排序键。

mod deferred_wakers;
mod handle;
mod observe;
mod operation;
mod outcomes;
mod routing;
mod shard;
mod site;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
mod unit;
mod unit_address;

use std::cell::{RefCell, RefMut};
use std::future::{Future, poll_fn};
use std::hint;
use std::rc::Rc;

pub use handle::Handle;
pub use operation::{Elements, WrongType};
pub use outcomes::Outcomes;
pub use routing::shard_of;
pub use site::{Message, MonotonicClock, PhysicalClock};
use site::{PopOrPending, Site};
use unit::Operations;
pub use unit::Unit;
use unit_address::UnitAddress;

use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;

/// 本核的 engine 门面。
pub struct Engine {
    site: RefCell<Site>,
}

impl Engine {
    /// 单核部署：路由恒为本核，单元都当场准入。
    #[expect(
        clippy::new_without_default,
        reason = "核数为 1 的部署是 `with_mailbox` 的特例，不是缺省值"
    )]
    pub fn new() -> Self {
        Self {
            site: RefCell::new(Site::new()),
        }
    }

    /// 多核部署中的一个核：键按 [`shard_of`] 路由，远端 shard 的操作经邮箱往返；核号与核数
    /// 取自邮箱。排序键的物理时间取自 `clock`，各核的 `clock` 共用一个起点。
    pub fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>, clock: Rc<dyn PhysicalClock>) -> Self {
        Self {
            site: RefCell::new(Site::with_mailbox(mailbox, clock)),
        }
    }

    /// 提交单元：当场准入时结果当场可取；否则交给协调者，返回等结果的句柄。
    // 内联进调用方，不能当场准入的一支标为冷路径：当场准入的单元的结果才能就地构造在调用方的
    // 栈帧里，不因另一支而整体经内存搬动。
    #[inline(always)]
    pub fn submit<'k>(&self, unit: Unit<'k>) -> Submitted<'_, 'k> {
        let operations = unit.into_operations();
        let site = self.site.borrow_mut();
        if !site.admits_locally(&operations) {
            hint::cold_path();
            return Submitted::Pending(Handle::new(&self.site, coordinate(site, operations)));
        }
        // 操作在取结果时才执行，但借用一直持有到结果析构，其间不穿插别的事件。
        site.observer().executed(None);
        Submitted::Ready(Outcomes::executing(site, operations))
    }

    /// 阻塞弹出。键在本核并且当场准入时，列表有元素就当场弹出，键不是列表就当场给出类型错误，
    /// 否则在同一步入队等待者并给出句柄。其余情况给出句柄，由所属的 shard 准入之后弹出或入队
    /// 等待者。判空与入队在同一步，所以此后新建的列表交接时，这个等待者已在队列里，按入队先后
    /// 得到元素。
    // 不内联进调用方：阻塞弹出连同交给协调者的一支不在热路径上，内联进去会打乱调用方提交单元
    // 那一支的寄存器分配与栈帧布局。
    #[inline(never)]
    pub fn pop_front_or_wait(&self, key: &[u8]) -> Submitted<'_, 'static> {
        let popped_or_pending =
            deferred_wakers::transition(&self.site, |site| site.pop_front_or_wait(key));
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

    /// 扫描本 shard 的 VLL：授予离开之后变得可授予、却不是队首的排队登记，执行其中的单 shard
    /// 单元。单核部署什么也不做。
    pub fn sweep(&self) {
        deferred_wakers::transition(&self.site, |site| ((), site.sweep()));
    }

    /// 本 shard 需要扫描时就绪：最近一次离开之后仍有排队的登记，并且此后没有扫描过。单核部署
    /// 从不就绪。每次轮询各借用一次 engine，不跨越 await 持有借用。
    pub fn sweep_needed(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|context| {
            deferred_wakers::transition(&self.site, |site| site.poll_sweep_needed(context.waker()))
        })
    }

    /// 本核的队列为空，协调者没有待定单元，shard 上没有等待者，VLL 里没有登记。
    #[cfg(test)]
    pub(crate) fn is_quiescent(&self) -> bool {
        self.site.borrow().is_quiescent()
    }

    /// VLL 的不变量成立。
    #[cfg(test)]
    pub(crate) fn check_invariants(&self) {
        self.site.borrow().check_invariants();
    }

    #[cfg(test)]
    pub(crate) fn needs_sweep(&self) -> bool {
        self.site.borrow().needs_sweep()
    }

    /// 本 shard 的 VLL 改用 `2^bucket_bits` 个桶：桶少时不同的键常常落进同一个桶，准入因假冲突
    /// 更保守。只在还没有登记时调用。
    #[cfg(test)]
    pub(crate) fn use_bucket_bits(&self, bucket_bits: u32) {
        self.site.borrow_mut().use_bucket_bits(bucket_bits);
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

/// 交给协调者，放回借用之后再唤醒。
// 只交回单元地址：经返回槽交回整个句柄会把调用方的另一支也拖进内存。
#[inline(never)]
fn coordinate(mut site: RefMut<'_, Site>, operations: Operations<'_>) -> UnitAddress {
    let (unit, wakers) = site.coordinate(operations);
    wakers.apply_after_releasing(site);
    unit
}
