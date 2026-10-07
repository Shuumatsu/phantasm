use std::hash::BuildHasher;

use bytes::Bytes;
use foldhash::fast::FixedState;
use smallvec::SmallVec;

use super::clock::Clock;
use super::message::{Decision, Grant, OwnedOperations, Report, Request, Verdict};
use crate::engine::RegisteredUnit;
use crate::engine::observe::Observer;
use crate::engine::shard::{Handoff, PopOutcome, Shard, WaiterId};
use crate::engine::vocabulary::operation::{AccessMode, BorrowedOperation, Outcome, OwnedOutcomes};
use crate::engine::vocabulary::unit::Operations;
use crate::engine::vocabulary::unit_address::UnitAddress;
use crate::vll::{
    AccessIndices, Admitted, Advanced, Departed, Mode, RegistrationId, SortKey, Vll, VllSnapshot,
};

const BUCKETS: FixedState = FixedState::with_seed(0x766c_6c5f_6275_636b);

const SWEEP_BUDGET: usize = 128;

const GRANTED_IS_OUTSTANDING: &str = "授予的登记在途，直到它离开";
const PARTS_DEPART_ONCE: &str = "只有协调者让部分离开，每个登记恰好一次";

pub(super) struct Participant {
    shard: Shard<UnitAddress>,
    vll: Vll<Registrant>,
}

struct Registrant {
    unit: UnitAddress,
    granted_at: Option<SortKey>,
    work: Work,
}

enum Work {
    Execute(OwnedOperations),
    Pop(Bytes),
    Part(OwnedOperations),
}

pub(super) type Reports = SmallVec<[(UnitAddress, Report); 2]>;

type Granted = SmallVec<[RegistrationId; 4]>;

fn accessing(operation: BorrowedOperation<'_>) -> (u64, Mode) {
    let mode = match operation.mode() {
        AccessMode::Read => Mode::Shared,
        AccessMode::Write => Mode::Exclusive,
    };
    (BUCKETS.hash_one(operation.key()), mode)
}

fn popping(key: &[u8]) -> (u64, Mode) {
    (BUCKETS.hash_one(key), Mode::Exclusive)
}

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

#[inline(never)]
fn conflicting_access(
    vll: &Vll<Registrant>,
    accesses: impl IntoIterator<Item = (u64, Mode)>,
) -> Option<AccessIndices> {
    let access = vll.access(accesses);
    (!vll.grants_at_tail(&access)).then_some(access)
}

impl Participant {
    pub(super) fn new(bucket_bits: u32) -> Self {
        Self {
            shard: Shard::new(),
            vll: Vll::new(bucket_bits),
        }
    }

    #[inline(always)]
    pub(super) fn admits(&self, operations: &Operations<'_>) -> bool {
        conflict(&self.vll, || operations.iter().map(accessing)).is_none()
    }

    pub(super) fn admits_pop(&self, key: &[u8]) -> bool {
        conflict(&self.vll, || [popping(key)]).is_none()
    }

    #[inline(always)]
    pub(super) fn execute(&mut self, operation: BorrowedOperation<'_>) -> Outcome<&[u8]> {
        self.shard.execute(operation)
    }

    pub(super) fn has_created_lists(&self) -> bool {
        self.shard.has_created_lists()
    }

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

    pub(super) fn pop_locally(
        &mut self,
        key: &[u8],
        insert: impl FnOnce() -> UnitAddress,
        observer: &Observer,
    ) -> (PopOutcome<UnitAddress>, Reports) {
        debug_assert!(self.admits_pop(key), "本核的阻塞弹出先当场准入");
        let outcome = self.shard.pop_front_or_wait(key, insert);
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
            Request::Advance { registration, key } => {
                self.advance(registration, key, clock, observer, &mut reports);
            }
            Request::Proceed(registration) => self.proceed(registration, observer, &mut reports),
            Request::Depart(registration) => self.depart(registration, observer, &mut reports),
            Request::Cancel(id) => self.cancel(unit, id, observer, &mut reports),
        }
        reports
    }

    pub(super) fn sweep(&mut self, observer: &Observer) -> Reports {
        let mut granted = Granted::new();
        self.vll.sweep(SWEEP_BUDGET, &mut granted);
        let mut reports = Reports::new();
        self.cascade(granted, observer, &mut reports);
        reports
    }

    pub(super) fn needs_sweep(&self) -> bool {
        self.vll.needs_sweep()
    }

    pub(super) fn shard_counts(&self) -> (usize, usize) {
        (self.shard.key_count(), self.shard.waiter_count())
    }

    pub(super) fn vll_snapshot(&self) -> VllSnapshot {
        self.vll.snapshot()
    }

    pub(super) fn registrations(&self) -> impl Iterator<Item = RegisteredUnit> {
        self.vll.entries().map(|entry| RegisteredUnit {
            unit: entry.payload.unit.tag(),
            key: entry.key,
            is_granted: entry.is_granted,
        })
    }

    pub(super) fn is_quiescent(&self) -> bool {
        !self.shard.has_waiters() && self.vll.is_empty()
    }

    #[cfg(test)]
    pub(super) fn check_invariants(&self) {
        self.vll.check_invariant();
    }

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
                    granted_at: None,
                    work: Work::Execute(operations),
                },
                clock,
            ),
        }
    }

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
                    granted_at: None,
                    work: Work::Pop(key),
                },
                clock,
            ),
        }
    }

    fn admit(
        &mut self,
        unit: UnitAddress,
        proposal: SortKey,
        operations: OwnedOperations,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        clock.observe(proposal);
        let access = self.vll.access(
            operations
                .iter()
                .map(|operation| accessing(operation.lend())),
        );
        let registrant = Registrant {
            unit,
            granted_at: None,
            work: Work::Part(operations),
        };
        let Admitted { id, key, granted } = self
            .vll
            .admit(proposal, access, registrant, || clock.next());
        let decision = if granted {
            Decision::Granted(self.grant_part(id, observer))
        } else {
            Decision::Queued(id)
        };
        let verdict = Verdict {
            key,
            watermark: clock.watermark(),
            decision,
        };
        reports.push((unit, Report::Verdict(verdict)));
    }

    fn advance(
        &mut self,
        registration: RegistrationId,
        key: SortKey,
        clock: &mut Clock,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        clock.observe(key);
        let (unit, previously_granted) = {
            let Some((_, registrant)) = self.vll.registration_mut(registration) else {
                panic!("{PARTS_DEPART_ONCE}")
            };
            (registrant.unit, registrant.granted_at.take())
        };
        if let Some(old_key) = previously_granted {
            observer.departed(unit, old_key);
        }
        let Advanced { unblocked, .. } = self
            .vll
            .advance(registration, key)
            .expect(PARTS_DEPART_ONCE);
        self.cascade_excluding(unblocked, registration, observer, reports);
        let decision = if self.vll.is_granted(registration) {
            Decision::Granted(self.grant_part(registration, observer))
        } else {
            Decision::Queued(registration)
        };
        let verdict = Verdict {
            key,
            watermark: clock.watermark(),
            decision,
        };
        reports.push((unit, Report::Verdict(verdict)));
    }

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
                ..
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

    fn depart(&mut self, registration: RegistrationId, observer: &Observer, reports: &mut Reports) {
        let departed = self.depart_part(registration, observer);
        self.cascade(departed.granted.into_iter().collect(), observer, reports);
    }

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

    fn queue(&mut self, access: AccessIndices, registrant: Registrant, clock: &mut Clock) {
        let key = clock.next();
        let Admitted { granted, .. } = self.vll.admit(key, access, registrant, || {
            unreachable!("单 shard 单元以最大的排序键排队，后缀恒空")
        });
        debug_assert!(!granted, "与它冲突的登记都在它之前，所以排队");
    }

    fn grant_part(&mut self, id: RegistrationId, observer: &Observer) -> Grant {
        let (key, unit, operations) = {
            let (key, registrant) = self.vll.registration_mut(id).expect(GRANTED_IS_OUTSTANDING);
            debug_assert!(registrant.granted_at.is_none(), "同一把锁不重复授予");
            registrant.granted_at = Some(key);
            let Work::Part(operations) = &registrant.work else {
                unreachable!("只有部分报告授予")
            };
            (key, registrant.unit, operations)
        };
        observer.granted(unit, key);
        let read_only = operations
            .iter()
            .all(|operation| operation.mode() == AccessMode::Read);
        if !read_only {
            return Grant {
                registration: id,
                key,
                reads: None,
            };
        }
        let reads = execute_all(&mut self.shard, operations);
        observer.executed(Some(unit));
        Grant {
            registration: id,
            key,
            reads: Some(reads),
        }
    }

    fn depart_part(
        &mut self,
        registration: RegistrationId,
        observer: &Observer,
    ) -> Departed<Registrant> {
        let departed = self.vll.depart(registration).expect(PARTS_DEPART_ONCE);
        observer.departed(departed.payload.unit, departed.key);
        departed
    }

    fn cascade(&mut self, granted: Granted, observer: &Observer, reports: &mut Reports) {
        self.cascade_inner(granted, None, observer, reports);
    }

    fn cascade_excluding(
        &mut self,
        unblocked: Option<RegistrationId>,
        excluded: RegistrationId,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        self.cascade_inner(
            unblocked.into_iter().collect(),
            Some(excluded),
            observer,
            reports,
        );
    }

    fn cascade_inner(
        &mut self,
        mut granted: Granted,
        excluded: Option<RegistrationId>,
        observer: &Observer,
        reports: &mut Reports,
    ) {
        let mut next = 0;
        while let Some(&id) = granted.get(next) {
            next += 1;
            if Some(id) == excluded {
                continue;
            }
            let (_, registrant) = self.vll.registration(id).expect(GRANTED_IS_OUTSTANDING);
            let unit = registrant.unit;
            if let Work::Part(_) = registrant.work {
                let report = Report::Granted(self.grant_part(id, observer));
                reports.push((unit, report));
                continue;
            }
            let departed = self.vll.depart(id).expect(GRANTED_IS_OUTSTANDING);
            granted.extend(departed.granted);
            match departed.payload.work {
                Work::Execute(operations) => self.run(unit, &operations, observer, reports),
                Work::Pop(key) => self.pop(unit, key, observer, reports),
                Work::Part(_) => unreachable!("部分不在级联里离开"),
            }
        }
    }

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

    fn pop(&mut self, unit: UnitAddress, key: Bytes, observer: &Observer, reports: &mut Reports) {
        let outcome = self.shard.pop_front_or_wait(&key, || unit);
        match outcome {
            PopOutcome::Popped(_) => observer.popped(Some(unit)),
            PopOutcome::Enqueued(..) => observer.enqueued(unit),
        }
        reports.push((unit, Report::Pop(outcome.without_waiter())));
    }

    fn finish(&mut self, observer: &Observer, reports: &mut Reports) {
        for Handoff { waiter, element } in self.shard.finish() {
            observer.handed_off(waiter, &element);
            reports.push((waiter, Report::HandedOff(element)));
        }
    }
}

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
    use phantasm_cores::CoreId;
    use smallvec::smallvec;

    use super::Participant;
    use crate::engine::Unit;
    use crate::engine::observe::Observer;
    use crate::engine::site::clock::{Clock, ManualClock};
    use crate::engine::site::message::{Decision, Grant, Report, Request, Verdict};
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::vocabulary::unit::Operations;
    use crate::engine::vocabulary::unit_address::UnitAddress;
    use crate::vll::SortKey;

    const HERE: CoreId = CoreId::new(0);

    fn operations(record: impl FnOnce(&mut Unit<'static>)) -> Operations<'static> {
        let mut unit = Unit::with_capacity(1);
        record(&mut unit);
        unit.into_operations()
    }

    #[test]
    fn a_local_unit_or_pop_is_admitted_at_once_only_beside_registrations_it_does_not_conflict_with()
    {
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
                Report::Verdict(Verdict {
                    decision:
                        Decision::Granted(Grant {
                            registration,
                            reads: Some(_),
                            ..
                        }),
                    ..
                }),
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
