//! 参与者：拥有本 shard 与它的 VLL。本 shard 上的请求经 VLL 准入，获得授予时执行；本核的单元与
//! 阻塞弹出能否当场准入也由它判定。
//!
//! - 单 shard 单元与阻塞弹出：VLL 为空或者与在途的登记都不冲突时当场执行；否则以本核（shard
//!   所在核）的排序键排队，在获得授予的那一步内执行、收尾并离开。
//! - 多 shard 单元的部分：以协调者的排序键登记，裁决报告给协调者；只读的部分在授予时执行它的读。
//!   含写的部分在 `Proceed` 时执行、收尾、离开，只读的部分在 `Depart` 时离开。
//! - 本核提交、键在本 shard 的单元与阻塞弹出：判定与单 shard 单元相同，当场准入时不经协调者，也
//!   不登记。单元的操作随取结果逐个执行，余下的在结果析构时执行并收尾；阻塞弹出当场弹出或在同一步
//!   入队等待者，入队时与远端一样以 `Pop` 报告交回站点，经本核的队列送达协调者。
//! - 取消只动等待者，不经 VLL。
//!
//! 每次离开可能授予排队的新队首，扫描授予离开之后变得可授予的其余登记：授予的登记按次序在同一步
//! 处理完（级联）。参与者不发消息，报告按发出的次序以值交回站点。排序键时钟与观察者归站点，需要
//! 时借来。

use std::hash::BuildHasher;

use bytes::Bytes;
use foldhash::fast::FixedState;
use smallvec::SmallVec;

use super::clock::Clock;
use super::message::{Grant, OwnedOperations, Report, Request, Verdict};
use crate::engine::observe::Observer;
use crate::engine::shard::{BlockingPopKey, Handoff, PopOutcome, Shard, WaiterId};
use crate::engine::vocabulary::operation::{AccessMode, BorrowedOperation, Outcome, OwnedOutcomes};
use crate::engine::vocabulary::unit::Operations;
use crate::engine::vocabulary::unit_address::UnitAddress;
use crate::vll::{
    AccessIndices, Admitted, Departed, Mode, RegistrationId, Rejected, SortKey, Vll, VllSnapshot,
};

/// VLL 的桶哈希散列整个键，种子与路由不同：路由只散列 hash tag，同一个 tag 下的键仍落进各自的桶。
const BUCKETS: FixedState = FixedState::with_seed(0x766c_6c5f_6275_636b);

/// 一次扫描至多检查的登记数：限定每轮扫描的代价。
const SWEEP_BUDGET: usize = 128;

const GRANTED_IS_OUTSTANDING: &str = "授予的登记在途，直到它离开";
const PARTS_DEPART_ONCE: &str = "只有协调者让部分离开，每个登记恰好一次";

/// 本核的参与者：本 shard 与它的 VLL。shard 上的等待者是单元地址。
pub(super) struct Participant {
    shard: Shard<UnitAddress>,
    /// 本 shard 在途的登记。
    vll: Vll<Registrant>,
}

/// 登记者：登记的载荷，单元与授予时要做的事。
struct Registrant {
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

/// 操作在 VLL 里的访问：键的桶哈希与访问模式，`Get` 共享，其余独占。准入以单元的操作为输入：
/// 操作在提交时都已给出。
fn accessing(operation: BorrowedOperation<'_>) -> (u64, Mode) {
    let mode = match operation.mode() {
        AccessMode::Read => Mode::Shared,
        AccessMode::Write => Mode::Exclusive,
    };
    (BUCKETS.hash_one(operation.key()), mode)
}

/// 阻塞弹出独占它的键。
fn popping(key: &[u8]) -> (u64, Mode) {
    (BUCKETS.hash_one(key), Mode::Exclusive)
}

/// 当场准入：VLL 为空，或者与在途的登记都不冲突，排队的登记也算在内。不能当场准入时交回访问集，
/// 以它排队。`accesses` 只在 VLL 非空时调用：VLL 为空时既不散列键，也不构造访问的迭代器。
#[inline(always)]
fn conflict<I: IntoIterator<Item = (u64, Mode)>>(
    vll: &Vll<Registrant>,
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
    vll: &Vll<Registrant>,
    accesses: impl IntoIterator<Item = (u64, Mode)>,
) -> Option<AccessIndices> {
    let access = vll.access(accesses);
    (!vll.grants_at_tail(&access)).then_some(access)
}

impl Participant {
    /// 本 shard 的 VLL 有 `2^bucket_bits` 个桶。
    pub(super) fn new(bucket_bits: u32) -> Self {
        Self {
            shard: Shard::new(),
            vll: Vll::new(bucket_bits),
        }
    }

    /// 本核的单元当场准入：VLL 为空，或者与在途的登记都不冲突，排队的登记也算在内。
    // 冲突判定只拿到各操作的副本，拿不到 `Operations` 的地址：它才能留在寄存器里。
    #[inline(always)]
    pub(super) fn admits(&self, operations: &Operations<'_>) -> bool {
        conflict(&self.vll, || operations.iter().map(accessing)).is_none()
    }

    /// 本核的阻塞弹出当场准入，判定同 [`Self::admits`]。
    pub(super) fn admits_pop(&self, key: &[u8]) -> bool {
        conflict(&self.vll, || [popping(key)]).is_none()
    }

    /// 本核当场准入的单元的一个操作。[`Self::run_remaining`] 执行余下的操作并收尾。
    #[inline(always)]
    pub(super) fn execute(&mut self, operation: BorrowedOperation<'_>) -> Outcome<&[u8]> {
        self.shard.execute(operation)
    }

    pub(super) fn has_created_lists(&self) -> bool {
        self.shard.has_created_lists()
    }

    /// 本核当场准入的单元执行余下的操作，再收尾。
    pub(super) fn run_remaining<'k>(
        &mut self,
        remaining: impl IntoIterator<Item = BorrowedOperation<'k>>,
        observer: &Observer,
    ) -> Reports {
        for operation in remaining {
            self.execute(operation);
        }
        let mut reports = Reports::new();
        self.finish(observer, &mut reports);
        reports
    }

    /// 本核当场准入（[`Self::admits_pop`]）的阻塞弹出：当场弹出，或者在同一步入队等待者。
    /// `insert` 只在入队时调用，给出等待者的待定单元。入队的 `Pop` 与远端的报告一样交回站点送达
    /// 协调者。
    pub(super) fn pop_locally(
        &mut self,
        key: &[u8],
        insert: impl FnOnce() -> UnitAddress,
        observer: &Observer,
    ) -> (PopOutcome<UnitAddress>, Reports) {
        debug_assert!(self.admits_pop(key), "本核的阻塞弹出先当场准入");
        let outcome = self
            .shard
            .pop_front_or_wait(BlockingPopKey::Borrowed(key), insert);
        let mut reports = Reports::new();
        match outcome {
            PopOutcome::Popped(_) => observer.popped(None),
            PopOutcome::Enqueued(id, unit) => {
                observer.enqueued(unit);
                reports.push((unit, Report::Pop(PopOutcome::Enqueued(id, ()))));
            }
        }
        (outcome, reports)
    }

    /// 协调者的一个请求，报告按发出的次序交回。
    pub(super) fn serve(
        &mut self,
        unit: UnitAddress,
        request: Request,
        clock: &mut Clock,
        observer: &Observer,
    ) -> Reports {
        let mut reports = Reports::new();
        match request {
            Request::Execute(operations) => {
                self.run_or_queue(unit, operations, clock, observer, &mut reports);
            }
            Request::PopFrontOrWait { key } => {
                self.pop_or_queue(unit, key, clock, observer, &mut reports);
            }
            Request::Admit { key, operations } => {
                self.admit(unit, key, operations, clock, observer, &mut reports);
            }
            Request::Readmit { registration, key } => {
                self.readmit(registration, key, clock, observer, &mut reports);
            }
            Request::Proceed(registration) => self.proceed(registration, observer, &mut reports),
            Request::Depart(registration) => self.depart(registration, observer, &mut reports),
            Request::Cancel(id) => self.cancel(unit, id, observer, &mut reports),
        }
        reports
    }

    /// 扫描：授予离开之后变得可授予、却不是队首的排队登记，再级联。
    pub(super) fn sweep(&mut self, observer: &Observer) -> Reports {
        let mut granted = Granted::new();
        self.vll.sweep(SWEEP_BUDGET, &mut granted);
        let mut reports = Reports::new();
        self.cascade(granted, observer, &mut reports);
        reports
    }

    /// 本 shard 需要扫描：最近一次离开之后仍有排队的登记，并且此后没有扫描过。
    pub(super) fn needs_sweep(&self) -> bool {
        self.vll.needs_sweep()
    }

    pub(super) fn shard_counts(&self) -> (usize, usize) {
        (self.shard.key_count(), self.shard.waiter_count())
    }

    pub(super) fn vll_snapshot(&self) -> VllSnapshot {
        self.vll.snapshot()
    }

    /// shard 上没有等待者，VLL 里没有登记。
    #[cfg(test)]
    pub(super) fn is_quiescent(&self) -> bool {
        !self.shard.has_waiters() && self.vll.is_empty()
    }

    #[cfg(test)]
    pub(super) fn check_invariants(&self) {
        self.vll.check_invariant();
    }

    /// 单 shard 单元：当场准入时执行，否则排队。
    fn run_or_queue(
        &mut self,
        unit: UnitAddress,
        operations: OwnedOperations,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        let accesses = || {
            operations
                .iter()
                .map(|operation| accessing(operation.lend()))
        };
        match conflict(&self.vll, accesses) {
            None => self.run(unit, &operations, observer, reports),
            Some(access) => self.queue(
                access,
                Registrant {
                    unit,
                    work: Work::Execute(operations),
                },
                clock,
            ),
        }
    }

    /// 阻塞弹出：当场准入时弹出或入队等待者，否则排队。
    fn pop_or_queue(
        &mut self,
        unit: UnitAddress,
        key: Bytes,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        match conflict(&self.vll, || [popping(&key)]) {
            None => self.pop(unit, key, observer, reports),
            Some(access) => self.queue(
                access,
                Registrant {
                    unit,
                    work: Work::Pop(key),
                },
                clock,
            ),
        }
    }

    /// 多 shard 单元的部分以协调者的排序键准入。
    fn admit(
        &mut self,
        unit: UnitAddress,
        key: SortKey,
        operations: OwnedOperations,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        clock.observe(key);
        let access = self.vll.access(
            operations
                .iter()
                .map(|operation| accessing(operation.lend())),
        );
        self.admit_part(key, access, unit, operations, observer, reports);
    }

    /// 新一轮：登记离开，级联处理完它授予的登记，再以 `key` 重新准入同一个部分。先级联，重新准入
    /// 的登记就不必排在随即离开的单 shard 单元后面。
    fn readmit(
        &mut self,
        registration: RegistrationId,
        key: SortKey,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        clock.observe(key);
        let Departed {
            payload,
            access,
            granted,
            ..
        } = self.depart_part(registration, observer);
        self.cascade(granted.into_iter().collect(), observer, reports);
        let Registrant {
            unit,
            work: Work::Part(operations),
        } = payload
        else {
            unreachable!("只有部分会重新准入")
        };
        self.admit_part(key, access, unit, operations, observer, reports);
    }

    /// 锁点之后含写的部分：执行，收尾，离开，报告 `Executed`，再级联。先交接、再离开：先离开会让
    /// 级联里的弹出拿走欠等待者的元素。
    fn proceed(
        &mut self,
        registration: RegistrationId,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        let Some((
            _,
            Registrant {
                unit,
                work: Work::Part(operations),
            },
        )) = self.vll.registration(registration)
        else {
            panic!("{PARTS_DEPART_ONCE}")
        };
        let unit = *unit;
        let outcomes = execute_all(&mut self.shard, operations);
        observer.executed(Some(unit));
        self.finish(observer, reports);
        let departed = self.depart_part(registration, observer);
        reports.push((unit, Report::Executed(outcomes)));
        self.cascade(departed.granted.into_iter().collect(), observer, reports);
    }

    /// 锁点之后只读的部分离开，再级联。
    fn depart(&mut self, registration: RegistrationId, observer: &Observer, reports: &mut Reports) {
        let departed = self.depart_part(registration, observer);
        self.cascade(departed.granted.into_iter().collect(), observer, reports);
    }

    /// 取消等待者，只动等待者，不经 VLL。落空时不回复：交接的 `HandedOff` 已经先发出。
    fn cancel(
        &mut self,
        unit: UnitAddress,
        id: WaiterId,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        match self.shard.cancel(id) {
            Some(cancelled) => {
                debug_assert_eq!(cancelled, unit, "等待者编号指向发出取消的单元");
                observer.cancelled(unit);
                reports.push((unit, Report::Cancelled));
            }
            None => observer.cancel_missed(unit),
        }
    }

    /// 不能当场准入的单 shard 单元以本核的新排序键排队：排序键大于本 shard 见过的一切排序键，
    /// 所以不会遭到拒绝；与它冲突的登记都在它之前，所以排队。授予由级联处理。
    fn queue(&mut self, access: AccessIndices, registrant: Registrant, clock: &mut Clock) {
        let key = clock.next();
        match self.vll.admit(key, access, registrant) {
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
        observer: &Observer,
        reports: &mut Reports,
    ) {
        let registrant = Registrant {
            unit,
            work: Work::Part(operations),
        };
        let verdict = match self.vll.admit(key, access, registrant) {
            Ok(Admitted { id, granted: true }) => Verdict::Granted(self.grant_part(id, observer)),
            Ok(Admitted { id, granted: false }) => Verdict::Queued(id),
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
        reports.push((unit, Report::Verdict(verdict)));
    }

    /// 部分获得授予：只读的部分随即执行它的读，结果随授予交给协调者；含写的部分等 `Proceed`。
    fn grant_part(&mut self, id: RegistrationId, observer: &Observer) -> Grant {
        let (key, registrant) = self.vll.registration(id).expect(GRANTED_IS_OUTSTANDING);
        let Work::Part(operations) = &registrant.work else {
            unreachable!("只有部分报告授予")
        };
        let unit = registrant.unit;
        observer.granted(unit, key);
        let read_only = operations
            .iter()
            .all(|operation| operation.mode() == AccessMode::Read);
        if !read_only {
            return Grant {
                registration: id,
                reads: None,
            };
        }
        let reads = execute_all(&mut self.shard, operations);
        observer.executed(Some(unit));
        Grant {
            registration: id,
            reads: Some(reads),
        }
    }

    /// 部分离开，记下 `Departed`。
    fn depart_part(
        &mut self,
        registration: RegistrationId,
        observer: &Observer,
    ) -> Departed<Registrant> {
        let departed = self.vll.depart(registration).expect(PARTS_DEPART_ONCE);
        observer.departed(departed.payload.unit, departed.key);
        departed
    }

    /// 授予的登记按次序处理。单 shard 单元与阻塞弹出在授予的这一步内执行、收尾并离开，离开授予的
    /// 新队首排到最后；部分报告授予，留在 VLL 里。
    fn cascade(&mut self, mut granted: Granted, observer: &Observer, reports: &mut Reports) {
        let mut next = 0;
        while let Some(&id) = granted.get(next) {
            next += 1;
            let (_, registrant) = self.vll.registration(id).expect(GRANTED_IS_OUTSTANDING);
            let unit = registrant.unit;
            if let Work::Part(_) = registrant.work {
                let report = Report::Granted(self.grant_part(id, observer));
                reports.push((unit, report));
                continue;
            }
            // 这一步内先离开、再执行：执行、弹出与收尾都不读 VLL，离开授予的新队首排在当前登记之后
            // 处理，所以与先执行、再离开不可区分。
            let departed = self.vll.depart(id).expect(GRANTED_IS_OUTSTANDING);
            granted.extend(departed.granted);
            match departed.payload.work {
                Work::Execute(operations) => self.run(unit, &operations, observer, reports),
                Work::Pop(key) => self.pop(unit, key, observer, reports),
                Work::Part(_) => unreachable!("部分不在级联里离开"),
            }
        }
    }

    /// 单 shard 单元：执行全部操作，收尾，再报告 `Executed`，交接先于它发出。
    fn run(
        &mut self,
        unit: UnitAddress,
        operations: &OwnedOperations,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        let outcomes = execute_all(&mut self.shard, operations);
        observer.executed(Some(unit));
        self.finish(observer, reports);
        reports.push((unit, Report::Executed(outcomes)));
    }

    /// 阻塞弹出：判空与入队在同一步。弹出不会新建列表，所以没有交接。
    fn pop(&mut self, unit: UnitAddress, key: Bytes, observer: &Observer, reports: &mut Reports) {
        let outcome = self
            .shard
            .pop_front_or_wait(BlockingPopKey::Owned(key), || unit);
        match outcome {
            PopOutcome::Popped(_) => observer.popped(Some(unit)),
            PopOutcome::Enqueued(..) => observer.enqueued(unit),
        }
        reports.push((unit, Report::Pop(outcome.without_waiter())));
    }

    /// 收尾：shard 把新建的列表交接给等待者，每个交接以 `HandedOff` 报告给等待者的协调者，按
    /// 交接先后排在报告末尾，先于部分自己的报告发出。
    fn finish(&mut self, observer: &Observer, reports: &mut Reports) {
        for Handoff { waiter, element } in self.shard.finish() {
            observer.handed_off(waiter, &element);
            reports.push((waiter, Report::HandedOff(element)));
        }
    }
}

/// 按调用顺序执行协调者交来的操作：一个部分，或者一个单 shard 单元。部分的写与收尾在同一步，
/// 收尾又先于离开，所以部分开始执行时没有别的单元新建、还没交接的列表。
// 只借 shard：部分的操作借自 VLL 里的登记。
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

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use bytes::Bytes;
    use smallvec::smallvec;

    use super::Participant;
    use crate::engine::Unit;
    use crate::engine::observe::Observer;
    use crate::engine::site::clock::{Clock, ManualClock};
    use crate::engine::site::message::{Grant, Report, Request, Verdict};
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::vocabulary::unit::Operations;
    use crate::engine::vocabulary::unit_address::UnitAddress;
    use crate::runtime::cores::CoreId;
    use crate::vll::SortKey;

    const HERE: CoreId = CoreId::new(0);

    /// 单元记下的操作。
    fn operations(record: impl FnOnce(&mut Unit<'static>)) -> Operations<'static> {
        let mut unit = Unit::with_capacity(1);
        record(&mut unit);
        unit.into_operations()
    }

    #[test]
    fn a_local_unit_or_pop_is_admitted_at_once_only_beside_registrations_it_does_not_conflict_with()
    {
        // 只有一个桶：不同的键都落进同一个桶，冲突只取决于访问模式。
        let mut participant = Participant::new(0);
        let observer = Observer::new(HERE);
        let mut clock = Clock::new(HERE, 2, Rc::new(ManualClock::default()));
        let reading = operations(|unit| unit.get(b"read"));
        let writing = operations(|unit| unit.set(b"written", b"value"));
        let admitted = |participant: &Participant| {
            (
                participant.admits(&reading),
                participant.admits(&writing),
                participant.admits_pop(b"list"),
            )
        };
        assert_eq!(
            admitted(&participant),
            (true, true, true),
            "VLL 为空时都当场准入"
        );

        let part = UnitAddress::fabricated(CoreId::new(1));
        let admit = Request::Admit {
            key: SortKey::new(1),
            operations: smallvec![Operation::Get {
                key: Bytes::from_static(b"held"),
            }],
        };
        let reports = participant.serve(part, admit, &mut clock, &observer);
        let [
            (
                _,
                Report::Verdict(Verdict::Granted(Grant {
                    registration,
                    reads: Some(_),
                })),
            ),
        ] = reports.as_slice()
        else {
            panic!("只读的部分随准入获得授予，读随授予带回")
        };
        participant.check_invariants();
        assert_eq!(
            admitted(&participant),
            (true, false, false),
            "授予的读与读共享，与同一个桶里的写和阻塞弹出冲突"
        );

        let reports =
            participant.serve(part, Request::Depart(*registration), &mut clock, &observer);
        assert!(reports.is_empty(), "只读的部分离开不回复");
        assert_eq!(
            admitted(&participant),
            (true, true, true),
            "部分离开之后都当场准入"
        );
        assert!(participant.is_quiescent());
    }
}
