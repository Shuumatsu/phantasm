//! 参与者：本 shard 上的请求经 VLL 准入，获得授予时执行。
//!
//! - 单 shard 单元与阻塞弹出：VLL 为空或者与在途的登记都不冲突时当场执行；否则以本核的排序键
//!   排队，获得授予的那一步执行、收尾并离开。
//! - 多 shard 单元的部分：以协调者的排序键登记，裁决报告给协调者；只读的部分在授予时执行它的读。
//!   含写的部分在 `Proceed` 时执行、收尾、离开，只读的部分在 `Depart` 时离开。
//! - 不经 VLL：取消等待者；本核当场准入的单元执行余下的操作并收尾；本核当场准入的阻塞弹出当场
//!   弹出或入队等待者，入队时与远端一样以 `Pop` 报告交回站点，经本核的队列送达协调者。
//!
//! 每次离开可能授予排队的新队首，扫描授予离开之后变得可授予的其余登记：授予的登记按次序在同一步
//! 处理完（级联）。参与者不发消息，报告按发出的次序以值交回站点。

use std::hash::BuildHasher;

use bytes::Bytes;
use foldhash::fast::FixedState;
use smallvec::SmallVec;

use super::PopOrPending;
use super::clock::Clock;
use super::message::{OwnedOperations, PopReply, Report, Verdict};
use crate::engine::observe::Observer;
use crate::engine::operation::{
    AccessMode, BorrowedOperation, OwnedOutcomes, blocking_pop_outcomes,
};
use crate::engine::shard::{BlockingPopKey, Handoff, PopOutcome, Shard, WaiterId};
use crate::engine::unit_address::UnitAddress;
use crate::vll::{AccessIndices, Admitted, Departed, Mode, RegistrationId, Rejected, SortKey, Vll};

/// VLL 的桶哈希散列整个键，种子与路由不同：路由只散列 hash tag，同一个 tag 下的键仍落进各自的桶。
const BUCKETS: FixedState = FixedState::with_seed(0x766c_6c5f_6275_636b);

/// 一次扫描至多检查的登记数：限定每轮扫描的代价。
const SWEEP_BUDGET: usize = 128;

const GRANTED_IS_OUTSTANDING: &str = "授予的登记在途，直到它离开";
const PARTS_DEPART_ONCE: &str = "只有协调者让部分离开，每个登记恰好一次";

/// 登记的载荷：单元与授予时要做的事。
pub(super) struct Registration {
    unit: UnitAddress,
    work: Work,
}

enum Work {
    /// 单 shard 单元：授予时执行、收尾、离开。
    Execute(OwnedOperations),
    /// 阻塞弹出：授予时弹出或入队等待者，随即离开。
    Pop(Bytes),
    /// 多 shard 单元的部分：授予时报告协调者，留到 `Proceed` 或 `Depart` 才离开。
    Part(OwnedOperations),
}

/// 参与者交回的报告及其单元，按发出的次序；报告发往单元的协调者，交接的 `HandedOff` 因此发往
/// 等待者的协调者。
pub(super) type Reports = SmallVec<[(UnitAddress, Report); 2]>;

/// 级联处理的授予登记，按授予的次序。
type Granted = SmallVec<[RegistrationId; 4]>;

/// 本核的参与者：借用 shard、VLL、时钟与观察者，处理一个请求、一次扫描或本核单元的一步，报告
/// 以值交回。
pub(super) struct Participant<'s> {
    shard: &'s mut Shard<UnitAddress>,
    vll: &'s mut Vll<Registration>,
    clock: &'s mut Clock,
    observer: &'s Observer,
    reports: Reports,
}

/// 操作在 VLL 里的访问：键的桶哈希与访问模式，`Get` 共享，其余独占。准入以单元的操作为输入：
/// 操作在提交时都已给出。
pub(super) fn accessing(operation: BorrowedOperation<'_>) -> (u64, Mode) {
    let mode = match operation.mode() {
        AccessMode::Read => Mode::Shared,
        AccessMode::Write => Mode::Exclusive,
    };
    (BUCKETS.hash_one(operation.key()), mode)
}

/// 阻塞弹出独占它的键。
pub(super) fn popping(key: &[u8]) -> (u64, Mode) {
    (BUCKETS.hash_one(key), Mode::Exclusive)
}

/// 单 shard 单元当场准入：VLL 为空，或者与在途的登记都不冲突，排队的登记也算在内。不能当场准入
/// 时交回访问集，单元以它排队。`accesses` 只在 VLL 非空时调用：VLL 为空时既不散列键，也不构造
/// 访问的迭代器。
#[inline(always)]
pub(super) fn conflict<I: IntoIterator<Item = (u64, Mode)>>(
    vll: &Vll<Registration>,
    accesses: impl FnOnce() -> I,
) -> Option<AccessIndices> {
    if vll.is_empty() {
        return None;
    }
    conflicting_access(vll, accesses())
}

// 不内联：VLL 非空时冲突判定才在热路径上，访问集的计算不必展开进提交单元的调用方。
#[inline(never)]
fn conflicting_access(
    vll: &Vll<Registration>,
    accesses: impl IntoIterator<Item = (u64, Mode)>,
) -> Option<AccessIndices> {
    let access = vll.access(accesses);
    (!vll.grants_at_tail(&access)).then_some(access)
}

impl<'s> Participant<'s> {
    pub(super) fn new(
        shard: &'s mut Shard<UnitAddress>,
        vll: &'s mut Vll<Registration>,
        clock: &'s mut Clock,
        observer: &'s Observer,
    ) -> Self {
        Self {
            shard,
            vll,
            clock,
            observer,
            reports: Reports::new(),
        }
    }

    /// 单 shard 单元：当场准入时执行，否则排队。
    pub(super) fn execute(mut self, unit: UnitAddress, operations: OwnedOperations) -> Reports {
        let accesses = || {
            operations
                .iter()
                .map(|operation| accessing(operation.lend()))
        };
        match conflict(self.vll, accesses) {
            None => self.run(unit, &operations),
            Some(access) => self.queue(
                access,
                Registration {
                    unit,
                    work: Work::Execute(operations),
                },
            ),
        }
        self.reports
    }

    /// 阻塞弹出：当场准入时弹出或入队等待者，否则排队。
    pub(super) fn pop_or_wait(mut self, unit: UnitAddress, key: Bytes) -> Reports {
        match conflict(self.vll, || [popping(&key)]) {
            None => self.pop(unit, key),
            Some(access) => self.queue(
                access,
                Registration {
                    unit,
                    work: Work::Pop(key),
                },
            ),
        }
        self.reports
    }

    /// 多 shard 单元的部分以协调者的排序键准入。
    pub(super) fn admit(
        mut self,
        unit: UnitAddress,
        key: SortKey,
        operations: OwnedOperations,
    ) -> Reports {
        self.clock.observe(key);
        let access = self.vll.access(
            operations
                .iter()
                .map(|operation| accessing(operation.lend())),
        );
        self.admit_part(key, access, unit, operations);
        self.reports
    }

    /// 新一轮：登记离开，级联处理完它授予的登记，再以 `key` 重新准入同一个部分。先级联，重新准入
    /// 的登记就不必排在随即离开的单 shard 单元后面。
    pub(super) fn readmit(mut self, registration: RegistrationId, key: SortKey) -> Reports {
        self.clock.observe(key);
        let Departed {
            payload,
            access,
            granted,
            ..
        } = self.depart_part(registration);
        self.cascade(granted.into_iter().collect());
        let Registration {
            unit,
            work: Work::Part(operations),
        } = payload
        else {
            unreachable!("只有部分会重新准入")
        };
        self.admit_part(key, access, unit, operations);
        self.reports
    }

    /// 锁点之后含写的部分：执行，收尾，离开，报告 `Executed`，再级联。先交接、再离开：先离开会让
    /// 级联里的弹出拿走欠等待者的元素。
    pub(super) fn proceed(mut self, registration: RegistrationId) -> Reports {
        let Some(Registration {
            unit,
            work: Work::Part(operations),
        }) = self.vll.payload(registration)
        else {
            panic!("{PARTS_DEPART_ONCE}")
        };
        let unit = *unit;
        let outcomes = execute_all(self.shard, operations);
        self.observer.executed(Some(unit));
        self.finish();
        let departed = self.depart_part(registration);
        self.reports.push((unit, Report::Executed(outcomes)));
        self.cascade(departed.granted.into_iter().collect());
        self.reports
    }

    /// 锁点之后只读的部分离开，再级联。
    pub(super) fn depart(mut self, registration: RegistrationId) -> Reports {
        let departed = self.depart_part(registration);
        self.cascade(departed.granted.into_iter().collect());
        self.reports
    }

    /// 扫描：授予离开之后变得可授予、却不是队首的排队登记，再级联。
    pub(super) fn sweep(mut self) -> Reports {
        let mut granted = Granted::new();
        self.vll.sweep(SWEEP_BUDGET, &mut granted);
        self.cascade(granted);
        self.reports
    }

    /// 取消等待者，只动等待者，不经 VLL。落空时不回复：交接的 `HandedOff` 已经先发出。
    pub(super) fn cancel(mut self, unit: UnitAddress, id: WaiterId) -> Reports {
        match self.shard.cancel(id) {
            Some(cancelled) => {
                debug_assert_eq!(cancelled, unit, "等待者编号指向发出取消的单元");
                self.observer.cancelled(unit);
                self.reports.push((unit, Report::Cancelled));
            }
            None => self.observer.cancel_missed(unit),
        }
        self.reports
    }

    /// 本核当场准入的单元执行余下的操作，再收尾。
    pub(super) fn run_remaining<'k>(
        mut self,
        remaining: impl IntoIterator<Item = BorrowedOperation<'k>>,
    ) -> Reports {
        for operation in remaining {
            self.shard.execute(operation);
        }
        self.finish();
        self.reports
    }

    /// 本核当场准入的阻塞弹出：当场弹出，或者在同一步入队等待者。`insert` 只在入队时调用，给出
    /// 等待者的待定单元。入队的 `Pop` 与远端的报告一样交回站点送达协调者。
    pub(super) fn pop_locally(
        mut self,
        key: &[u8],
        insert: impl FnOnce() -> UnitAddress,
    ) -> (PopOrPending, Reports) {
        match self
            .shard
            .pop_front_or_wait(BlockingPopKey::Borrowed(key), insert)
        {
            PopOutcome::Popped(popped) => {
                self.observer.popped(None);
                (
                    PopOrPending::Popped(blocking_pop_outcomes(popped.map(Some))),
                    self.reports,
                )
            }
            PopOutcome::Enqueued(id, unit) => {
                self.observer.enqueued(unit);
                self.reports
                    .push((unit, Report::Pop(PopReply::Enqueued(id))));
                (PopOrPending::Pending(unit), self.reports)
            }
        }
    }

    /// 不能当场准入的单 shard 单元以本核的新排序键排队：排序键大于本 shard 见过的一切排序键，
    /// 所以不会遭到拒绝；与它冲突的登记都在它之前，所以排队。授予由级联处理。
    fn queue(&mut self, access: AccessIndices, registration: Registration) {
        let key = self.clock.next();
        match self.vll.admit(key, access, registration) {
            Ok(Admitted { granted: false, .. }) => {}
            Ok(Admitted { granted: true, .. }) | Err(_) => {
                unreachable!("单 shard 单元以最大的排序键排队，不会遭到拒绝，也不会随即授予")
            }
        }
    }

    /// 部分以 `key` 准入，裁决报告给协调者；遭到拒绝时交还部分的操作。
    fn admit_part(
        &mut self,
        key: SortKey,
        access: AccessIndices,
        unit: UnitAddress,
        operations: OwnedOperations,
    ) {
        let registration = Registration {
            unit,
            work: Work::Part(operations),
        };
        let verdict = match self.vll.admit(key, access, registration) {
            Ok(Admitted { id, granted: true }) => Verdict::Granted {
                registration: id,
                reads: self.grant_part(id),
            },
            Ok(Admitted { id, granted: false }) => Verdict::Waiting(id),
            Err(Rejected { payload, conflict }) => {
                let Work::Part(operations) = payload.work else {
                    unreachable!("交还的载荷就是刚交出的部分")
                };
                Verdict::Rejected {
                    conflict,
                    operations,
                }
            }
        };
        self.reports.push((unit, Report::Admission(verdict)));
    }

    /// 部分获得授予：只读的部分随即执行它的读，结果随授予交给协调者；含写的部分等 `Proceed`。
    fn grant_part(&mut self, id: RegistrationId) -> Option<OwnedOutcomes> {
        let registration = self.vll.payload(id).expect(GRANTED_IS_OUTSTANDING);
        let Work::Part(operations) = &registration.work else {
            unreachable!("只有部分报告授予")
        };
        let unit = registration.unit;
        self.observer
            .granted(unit, self.vll.key(id).expect(GRANTED_IS_OUTSTANDING));
        let read_only = operations
            .iter()
            .all(|operation| operation.mode() == AccessMode::Read);
        if !read_only {
            return None;
        }
        let reads = execute_all(self.shard, operations);
        self.observer.executed(Some(unit));
        Some(reads)
    }

    /// 部分离开，记下 `Departed`。
    fn depart_part(&mut self, registration: RegistrationId) -> Departed<Registration> {
        let departed = self.vll.depart(registration).expect(PARTS_DEPART_ONCE);
        self.observer.departed(departed.payload.unit, departed.key);
        departed
    }

    /// 授予的登记按次序处理。单 shard 单元与阻塞弹出在授予的这一步执行完毕并离开，离开授予的新队首
    /// 排到最后；部分报告授予，留在 VLL 里。
    fn cascade(&mut self, mut granted: Granted) {
        let mut next = 0;
        while let Some(&id) = granted.get(next) {
            next += 1;
            let registration = self.vll.payload(id).expect(GRANTED_IS_OUTSTANDING);
            let unit = registration.unit;
            if let Work::Part(_) = registration.work {
                let reads = self.grant_part(id);
                let report = Report::Granted {
                    registration: id,
                    reads,
                };
                self.reports.push((unit, report));
                continue;
            }
            // 先离开、再执行，与先执行、再离开等价：执行、弹出与收尾都不读 VLL，离开授予的新队首
            // 排在当前登记之后处理。
            let departed = self.vll.depart(id).expect(GRANTED_IS_OUTSTANDING);
            granted.extend(departed.granted);
            match departed.payload.work {
                Work::Execute(operations) => self.run(unit, &operations),
                Work::Pop(key) => self.pop(unit, key),
                Work::Part(_) => unreachable!("部分不在级联里离开"),
            }
        }
    }

    /// 单 shard 单元：执行全部操作，收尾，再报告 `Executed`，交接先于它发出。
    fn run(&mut self, unit: UnitAddress, operations: &OwnedOperations) {
        let outcomes = execute_all(self.shard, operations);
        self.observer.executed(Some(unit));
        self.finish();
        self.reports.push((unit, Report::Executed(outcomes)));
    }

    /// 阻塞弹出：判空与入队在同一步。弹出不会新建列表，所以没有交接。
    fn pop(&mut self, unit: UnitAddress, key: Bytes) {
        let outcome = self
            .shard
            .pop_front_or_wait(BlockingPopKey::Owned(key), || unit);
        let reply = match outcome {
            PopOutcome::Popped(popped) => {
                self.observer.popped(Some(unit));
                PopReply::Popped(popped)
            }
            PopOutcome::Enqueued(id, _) => {
                self.observer.enqueued(unit);
                PopReply::Enqueued(id)
            }
        };
        self.reports.push((unit, Report::Pop(reply)));
    }

    /// 收尾：shard 把新建的列表交接给等待者，每个交接以 `HandedOff` 报告给等待者的协调者，按
    /// 交接先后排在报告末尾，先于部分自己的报告发出。
    fn finish(&mut self) {
        for Handoff { waiter, element } in self.shard.finish() {
            self.observer.handed_off(waiter, &element);
            self.reports.push((waiter, Report::HandedOff(element)));
        }
    }
}

/// 按调用顺序执行一个部分的操作。部分的写与收尾在同一步，收尾又先于离开，所以部分开始执行时
/// 没有别的单元新建、还没交接的列表。
fn execute_all(shard: &mut Shard<UnitAddress>, operations: &OwnedOperations) -> OwnedOutcomes {
    debug_assert!(
        !shard.has_created_lists(),
        "部分开始执行时没有待交接的新建列表"
    );
    operations
        .iter()
        .map(|operation| shard.execute(operation.lend()).into_owned())
        .collect()
}
