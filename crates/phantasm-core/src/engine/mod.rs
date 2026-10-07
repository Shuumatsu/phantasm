//! 本核的 engine：执行单元与阻塞弹出。
//!
//! # 结构
//!
//! - 门面：`Engine` 提交 `Unit`，返回 `Submitted`。当场准入的单元给出 `Outcomes`，其余
//!   单元给出 `Handle`。阻塞弹出能当场定下结果时给出结果，否则给出句柄。
//! - 句柄与结果（`handle`、`outcomes`）：没有当场完成的单元经 `Handle` 给出结果；本核单元的
//!   `Outcomes` 持有站点的借用，取结果时逐个执行操作。
//! - 词汇（`vocabulary`）：engine 各层共用的单元与操作、单元地址与路由（[`shard_of`]；[`key_on`]
//!   反过来给出落在指定 shard 上的键），不依赖 engine 的其他模块。
//! - 延后的 waker（`wakers`）：状态转移把要析构与唤醒的 waker 交回，放回借用之后再处理；句柄与
//!   扫描任务留下的 waker 各放在一个槽里。不依赖 engine 的其他模块。
//! - 站点（`Site`）：本核的协调者（`coordinator`）与参与者（`participant`），以及两者共用的排序键
//!   时钟（`clock`）与观察者。参与者拥有本 shard 与它的 VLL；协调者为没有当场完成的单元保留待定
//!   单元。两者之间只经站点收发消息：发往本核的排进本核的队列，发往别的核的经邮箱；请求、报告、
//!   裁决与授予见 `message`。单核是核数为 1 的部署，经同一结构运行，VLL 恒空。
//! - shard：键值存储与阻塞弹出的等待者。等待者的类型是泛型参数，对 shard 不透明。
//! - 观察：站点在状态转移的关键位置调用 `observe::Observer`。开启 `observe` 特性或在测试构建里
//!   事件写进记录器，否则是空操作。事件只经观察者记下：新增事件在 `observe` 的两个 impl 块里各加
//!   一个方法，并加一个 `EventKind` 变体。
//! - 模拟部署（`simulated`）：同一线程上的多核部署，各核有手动的物理时钟，消息由驱动方逐条投递；
//!   消息的种类由 `Message::observe` 给出。
//! - 测试支持（`testing`，只在测试构建里）：标志 waker、重入 waker 与提交单元的手段。
//!
//! # 执行
//!
//! 单元当场准入时同步执行，读到的值借自存储：键都在本核，并且本 shard 的 VLL 为空或与在途的
//! 登记都不冲突。其余单元交给协调者。只有一个部分的单元以一条 `Execute` 交给所属的 shard：shard
//! 当场准入时执行，否则以 shard 所在核的排序键排队。有多个部分的单元先在各部分上准入，各部分都
//! 获得授予即到达锁点：只读的部分在授予时读，含写的部分在锁点之后执行。登记从授予持有到离开，
//! 所以多 shard 单元原子并且可串行化。
//!
//! 每个部分的执行与收尾在一次借用之内完成，其间不穿插别的单元：新建的列表交接给等待者，所以
//! 单元先追加、再弹出同一列表时，自己先拿到元素。多 shard 单元的部分收尾之后登记才离开；单 shard
//! 单元与阻塞弹出在获得授予的那一步内执行、收尾并离开，这一步内的先后不可观察。离开可能授予
//! 排队的新队首；扫描任务在 `Engine::until_sweep_needed` 就绪时调用 `Engine::sweep`，授予
//! 其余变得可授予的登记。
//!
//! # 借用
//!
//! 每次状态转移都在站点的一次借用之内完成。本核单元的借用随 `Outcomes` 交给调用方：取结果
//! 时逐个执行操作，析构时执行余下的操作并收尾。所以 `Submitted` 与 `Outcomes` 都不能跨越
//! await 持有。waker 的析构与唤醒可能重新进入 engine，所以都在借用放回之后进行。
//!
//! # 内联
//!
//! 热路径是本核单元的提交与取结果。承重的内联注解有三组：
//!
//! 1. `Engine::submit` 的 `inline(always)` 与 `cold_path`，`Engine::pop_front_or_wait` 与
//!    `coordinate` 的 `inline(never)`：当场准入的一支就地构造结果，交给协调者的一支与阻塞弹出
//!    不拖进调用方的栈帧。
//! 2. `Unit` 与 `Operations`（含它的 `IntoIter`）在生产构建里的全部方法，`Outcomes` 取结果的
//!    `next` 与 `execute`，逐层转发到 shard 的 `Site::execute`、`Participant::execute` 与
//!    `Shard::execute`，判定当场准入的 `Site::admits_locally` 与 `Participant::admits` 的
//!    `inline(always)`：操作留在寄存器里，原因见 `Operations` 的文档。
//! 3. protocol 层 `translate::plan`、`translate::issue`、`dispatch::reply_or_pend` 与 serving 层
//!    `Outbox::reply` 的 `inline(always)`：单元与它的结果在命令的处理里就地取用。
//!
//! 它们守住的数字：`crates/phantasm/benches/kv_load.rs`，单核，随机键，一条连接，三轮取中位数。
//!
//! | 负载 | 流水线深度 | ops/s | 批次往返 p50 |
//! |---|---|---|---|
//! | SET | 1 | 381,290 | 2.5 µs |
//! | SET | 32 | 3,594,880 | 8.3 µs |
//! | GET | 1 | 376,650 | 2.5 µs |
//! | GET | 32 | 3,984,117 | 7.6 µs |
//!
//! 其余 `#[inline]` 只是提示。单次运行的波动可达数成，对照时交错运行、取中位数。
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
//! 时钟：只读注入的物理时钟（`PhysicalClock`），并且只用于排序键。serving 层以各核共用的起点
//! 构造单调时钟注入，测试注入手动时钟。

mod handle;
mod observe;
mod outcomes;
mod shard;
pub mod simulated;
mod site;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
mod vocabulary;
mod wakers;

use std::cell::{RefCell, RefMut};
use std::future::{Future, poll_fn};
use std::hint;
use std::rc::Rc;

use phantasm_cores::{CoreId, Mailbox};

pub(crate) use handle::Handle;
#[cfg(any(test, feature = "observe"))]
pub use observe::{Event, EventKind, Recorder};
pub(crate) use outcomes::Outcomes;
pub use site::{ManualClock, Message, MessageKind, Observed, PhysicalClock};
use site::{PopOrPending, Site};
pub(crate) use vocabulary::operation::{Elements, WrongType};
pub use vocabulary::routing::{key_on, shard_of};
use vocabulary::unit::Operations;
pub(crate) use vocabulary::unit::Unit;
use vocabulary::unit_address::UnitAddress;
pub use vocabulary::unit_address::UnitTag;

use crate::vll::{SortKey, VllSnapshot};

/// 本核 engine 的瞬时状态与累计执行计数快照。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EngineSnapshot {
    pub keys: usize,
    pub blocked_waiters: usize,
    pub pending_units: usize,
    pub units_local_fast: u64,
    pub units_local_contended: u64,
    pub units_remote_single_shard: u64,
    pub units_multi_shard: u64,
    pub vll_realignments: u64,
    pub vll: VllSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegisteredUnit {
    pub unit: UnitTag,
    pub key: SortKey,
    pub is_granted: bool,
}

/// 本核的 engine 门面。
pub struct Engine {
    site: RefCell<Site>,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    /// 单核：核数为 1 的部署，键都在本核，单元都当场准入。
    pub fn new() -> Self {
        Self {
            site: RefCell::new(Site::new()),
        }
    }

    /// `mailbox` 所属的核：键按 [`shard_of`] 路由，远端 shard 的操作经邮箱往返；核号与核数
    /// 取自邮箱。排序键的物理时间取自 `clock`，各核的 `clock` 共用一个起点。本 shard 的 VLL 有
    /// `2^bucket_bits` 个桶，桶数由部署决定，上限与取舍见 [`Vll::new`](crate::vll::Vll::new)。
    pub fn with_mailbox(
        mailbox: Rc<dyn Mailbox<Message>>,
        clock: Rc<dyn PhysicalClock>,
        bucket_bits: u32,
    ) -> Self {
        Self {
            site: RefCell::new(Site::with_mailbox(mailbox, clock, bucket_bits)),
        }
    }

    /// 提交单元：当场准入时结果当场可取；否则交给协调者，返回等结果的句柄。
    // 内联进调用方，不能当场准入的一支标为冷路径：当场准入的单元的结果才能就地构造在调用方的
    // 栈帧里，不因另一支而整体经内存搬动。
    #[inline(always)]
    pub(crate) fn submit<'k>(&self, unit: Unit<'k>) -> Submitted<'_, 'k> {
        let operations = unit.into_operations();
        let mut site = self.site.borrow_mut();
        if !site.admits_locally(&operations) {
            hint::cold_path();
            return Submitted::Pending(Handle::new(&self.site, coordinate(site, operations)));
        }
        // 操作在取结果时才执行，但借用一直持有到结果析构，其间不穿插别的事件。
        site.executing_locally();
        Submitted::Ready(Outcomes::executing(site, operations))
    }

    /// 阻塞弹出。键在本核并且当场准入时，列表有元素就当场弹出，键不是列表就当场给出类型错误，
    /// 否则在同一步入队等待者并给出句柄。其余情况给出句柄，由所属的 shard 准入之后弹出或入队
    /// 等待者。判空与入队在同一步，所以此后新建的列表交接时，这个等待者已在队列里，按入队先后
    /// 得到元素。
    // 不内联进调用方：阻塞弹出连同交给协调者的一支不在热路径上，内联进去会打乱调用方提交单元
    // 那一支的寄存器分配与栈帧布局。
    #[inline(never)]
    pub(crate) fn pop_front_or_wait(&self, key: &[u8]) -> Submitted<'_, 'static> {
        let popped_or_pending = wakers::transition(&self.site, |site| site.pop_front_or_wait(key));
        match popped_or_pending {
            PopOrPending::Popped(outcomes) => Submitted::Ready(Outcomes::owned(outcomes)),
            PopOrPending::Pending(unit) => Submitted::Pending(Handle::new(&self.site, unit)),
        }
    }

    /// 处理别的核经邮箱发来的一条消息；每个发送核的消息按它发出的次序逐条交来。waker 在借用
    /// 之外唤醒。
    pub fn receive(&self, from: CoreId, message: Message) {
        wakers::transition(&self.site, |site| ((), site.receive(from, message)));
    }

    /// 扫描本 shard 的 VLL：授予离开之后变得可授予、却不是队首的排队登记，并在同一步级联处理完：
    /// 单 shard 单元执行，阻塞弹出弹出或入队等待者，多 shard 单元的部分向协调者报告授予。单核
    /// 部署的 VLL 恒空，扫描什么也不做。
    pub fn sweep(&self) {
        wakers::transition(&self.site, |site| ((), site.sweep()));
    }

    /// 本 shard 需要扫描时就绪：最近一次离开之后仍有排队的登记，并且此后没有扫描过。每次轮询
    /// 各借用一次 engine，不跨越 await 持有借用。
    pub fn until_sweep_needed(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|context| {
            wakers::transition(&self.site, |site| {
                site.poll_until_sweep_needed(context.waker())
            })
        })
    }

    pub fn snapshot(&self) -> EngineSnapshot {
        self.site.borrow().snapshot()
    }

    pub fn registrations(&self) -> Vec<RegisteredUnit> {
        self.site.borrow().registrations()
    }

    /// 本核的队列为空，协调者没有待定单元，shard 上没有等待者，VLL 里没有登记。
    pub fn is_quiescent(&self) -> bool {
        self.site.borrow().is_quiescent()
    }

    /// VLL 的不变量成立。
    #[cfg(test)]
    fn check_invariants(&self) {
        self.site.borrow().check_invariants();
    }

    pub fn needs_sweep(&self) -> bool {
        self.site.borrow().needs_sweep()
    }
}

/// 提交之后的单元：结果可取，或者要等句柄。
#[must_use = "没有当场完成的单元要等句柄给出结果"]
pub(crate) enum Submitted<'e, 'k> {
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
