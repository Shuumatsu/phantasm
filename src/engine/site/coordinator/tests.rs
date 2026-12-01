use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};

use bytes::Bytes;
use smallvec::smallvec;

use super::{Coordinator, Effects};
use crate::engine::Unit;
use crate::engine::observe::Observer;
use crate::engine::shard::{PopOutcome, Shard, WaiterId};
use crate::engine::site::clock::{Clock, ManualClock};
use crate::engine::site::message::{Decision, Grant, Report, Request, Verdict};
use crate::engine::vocabulary::operation::{Outcome, OwnedOutcomes};
use crate::engine::vocabulary::routing::key_on;
use crate::engine::vocabulary::unit_address::UnitAddress;
use crate::engine::wakers::DeferredWakers;
use crate::runtime::cores::CoreId;
use crate::runtime::testing::Flag;
use crate::vll::{RegistrationId, SortKey, Vll};

const HERE: CoreId = CoreId::new(0);
const SHARD: CoreId = CoreId::new(1);

fn waiter_id() -> WaiterId {
    let mut shard = Shard::new();
    let PopOutcome::Enqueued(id, ()) = shard.pop_front_or_wait(b"list", || ()) else {
        panic!("空列表入队等待者")
    };
    id
}

fn clock() -> Clock {
    Clock::new(HERE, 2, Rc::new(ManualClock::default()))
}

fn cancel_of(requests: &[(CoreId, Request)]) -> Option<(CoreId, WaiterId)> {
    match requests {
        [] => None,
        [(shard, Request::Cancel(id))] => Some((*shard, *id)),
        _ => panic!("一步至多交回一条取消"),
    }
}

fn flagged(coordinator: &mut Coordinator, unit: UnitAddress) -> Arc<Flag> {
    let flag = Arc::new(Flag::default());
    let (polled, wakers) = coordinator.poll(unit, &Waker::from(Arc::clone(&flag)));
    assert!(polled.is_pending());
    apply(wakers);
    flag
}

fn apply(wakers: DeferredWakers) {
    let cell = RefCell::new(());
    wakers.apply_after_releasing(cell.borrow_mut());
}

fn taken(coordinator: &mut Coordinator, unit: UnitAddress) -> OwnedOutcomes {
    let (Poll::Ready(outcomes), wakers) = coordinator.poll(unit, Waker::noop()) else {
        panic!("结果已定")
    };
    apply(wakers);
    outcomes
}

#[test]
fn a_cancel_requested_before_the_waiter_id_is_forwarded_when_it_arrives() {
    let mut coordinator = Coordinator::new(HERE);
    let mut clock = clock();
    let unit = coordinator.insert_pop_front_or_wait(SHARD, &Observer::new(HERE));
    let flag = flagged(&mut coordinator, unit);

    let Effects { wakers, requests } = coordinator.cancel_wait(unit);
    assert!(wakers.is_empty());
    assert_eq!(cancel_of(&requests), None, "编号未到，只记下意图");
    let id = waiter_id();
    let Effects { wakers, requests } = coordinator.accept(
        SHARD,
        unit,
        Report::Pop(PopOutcome::Enqueued(id, ())),
        &mut clock,
    );
    assert_eq!(
        cancel_of(&requests),
        Some((SHARD, id)),
        "编号一到就转发取消"
    );
    apply(wakers);
    assert!(flag.is_set(), "单元成为等待者时唤醒句柄");
    assert!(coordinator.is_waiter(unit));
    let Effects { wakers, requests } = coordinator.cancel_wait(unit);
    assert!(wakers.is_empty());
    assert_eq!(cancel_of(&requests), None, "取消只转发一次");

    let flag = flagged(&mut coordinator, unit);
    let Effects { wakers, requests } =
        coordinator.accept(SHARD, unit, Report::Cancelled, &mut clock);
    assert_eq!(cancel_of(&requests), None);
    apply(wakers);
    assert!(flag.is_set(), "结果定下时唤醒句柄");
    assert!(matches!(
        taken(&mut coordinator, unit).as_slice(),
        [Outcome::PopFront(Ok(None))]
    ));
    assert!(coordinator.is_empty(), "取走结果即回收");
}

#[test]
fn a_detached_unit_never_wakes_and_is_reclaimed_once_no_replies_are_due() {
    let mut coordinator = Coordinator::new(HERE);
    let mut clock = clock();
    let unit = coordinator.insert_pop_front_or_wait(SHARD, &Observer::new(HERE));
    let flag = flagged(&mut coordinator, unit);

    let Effects { wakers, requests } = coordinator.abandon(unit);
    assert_eq!(cancel_of(&requests), None, "编号未到，只记下意图");
    assert!(!wakers.is_empty(), "句柄留下的 waker 交回析构");
    apply(wakers);
    assert!(!flag.is_set(), "析构句柄不唤醒");

    let id = waiter_id();
    let Effects { wakers, requests } = coordinator.accept(
        SHARD,
        unit,
        Report::Pop(PopOutcome::Enqueued(id, ())),
        &mut clock,
    );
    assert_eq!(cancel_of(&requests), Some((SHARD, id)));
    assert!(wakers.is_empty(), "脱离句柄的待定单元不唤醒");
    assert!(!coordinator.is_empty(), "等交接或取消的回复");

    let Effects { wakers, requests } = coordinator.accept(
        SHARD,
        unit,
        Report::HandedOff(Bytes::from_static(b"a")),
        &mut clock,
    );
    assert!(wakers.is_empty() && requests.is_empty());
    assert!(coordinator.is_empty(), "结果已定、没有待回复，随即回收");
}

#[test]
fn a_ready_unit_is_reclaimed_as_soon_as_it_is_detached() {
    let mut coordinator = Coordinator::new(HERE);
    let mut clock = clock();
    let unit = coordinator.insert_pop_front_or_wait(SHARD, &Observer::new(HERE));
    let Effects { wakers, requests } = coordinator.accept(
        SHARD,
        unit,
        Report::Pop(PopOutcome::Popped(Ok(Bytes::from_static(b"a")))),
        &mut clock,
    );
    assert!(wakers.is_empty() && requests.is_empty());
    assert!(!coordinator.is_waiter(unit), "当场弹出不入队等待者");

    let Effects { wakers, requests } = coordinator.abandon(unit);
    assert!(wakers.is_empty() && requests.is_empty());
    assert!(coordinator.is_empty(), "结果随脱离句柄的待定单元丢弃");
}

#[derive(Debug, PartialEq)]
enum Sent {
    Admit(SortKey),
    Advance(RegistrationId, SortKey),
    Proceed(RegistrationId),
    Depart(RegistrationId),
}

fn sent(requests: &[(CoreId, Request)]) -> Vec<(usize, Sent)> {
    requests
        .iter()
        .map(|(shard, request)| {
            let sent = match request {
                Request::Admit { key, .. } => Sent::Admit(*key),
                Request::Advance { registration, key } => Sent::Advance(*registration, *key),
                Request::Proceed(registration) => Sent::Proceed(*registration),
                Request::Depart(registration) => Sent::Depart(*registration),
                _ => panic!("多 shard 单元只发准入、前移、放行与离开的请求"),
            };
            (shard.index(), sent)
        })
        .collect()
}

struct Scenario {
    coordinator: Coordinator,
    clock: Clock,
    unit: UnitAddress,
}

impl Scenario {
    fn new(cores: usize, shards: &[usize]) -> (Self, Vec<(usize, Sent)>, SortKey) {
        let keys: Vec<String> = shards
            .iter()
            .map(|&shard| key_on(cores, shard, "key"))
            .collect();
        let mut unit = Unit::with_capacity(keys.len());
        for key in &keys {
            unit.set(key.as_bytes(), b"v");
        }
        let operations = unit.into_operations();
        let mut coordinator = Coordinator::new(HERE);
        let mut clock = Clock::new(HERE, cores, Rc::new(ManualClock::default()));
        let (unit, Effects { wakers, requests }) =
            coordinator.insert_unit(&operations, cores, &mut clock, &Observer::new(HERE));
        assert!(wakers.is_empty());
        let admits = sent(&requests);
        let Some((_, Sent::Admit(key))) = admits.first() else {
            panic!("多 shard 单元先准入")
        };
        let key = *key;
        let scenario = Self {
            coordinator,
            clock,
            unit,
        };
        (scenario, admits, key)
    }

    #[track_caller]
    fn report(&mut self, shard: usize, report: Report) -> Vec<(usize, Sent)> {
        let Effects { wakers, requests } =
            self.coordinator
                .accept(CoreId::new(shard), self.unit, report, &mut self.clock);
        apply(wakers);
        sent(&requests)
    }

    fn is_ready(&mut self) -> bool {
        let (polled, wakers) = self.coordinator.poll(self.unit, Waker::noop());
        apply(wakers);
        polled.is_ready()
    }
}

fn registrations<const N: usize>() -> [RegistrationId; N] {
    let mut vll = Vll::new(0);
    std::array::from_fn(|index| {
        vll.admit(SortKey::new(index as u64), vll.access([]), (), || {
            SortKey::new((index + 1) as u64)
        })
        .id
    })
}

fn verdict_granted(
    registration: RegistrationId,
    key: SortKey,
    reads: Option<OwnedOutcomes>,
) -> Report {
    Report::Verdict(Verdict {
        key,
        watermark: key,
        decision: Decision::Granted(Grant {
            registration,
            key,
            reads,
        }),
    })
}

fn verdict_queued(registration: RegistrationId, key: SortKey) -> Report {
    Report::Verdict(Verdict {
        key,
        watermark: key,
        decision: Decision::Queued(registration),
    })
}

fn stored() -> Report {
    Report::Executed(smallvec![Outcome::Set])
}

#[test]
fn anchoring_collects_all_verdicts_and_advances_lagging_parts_once_to_max_key() {
    let (mut scenario, admits, proposal) = Scenario::new(4, &[1, 2, 3]);
    assert_eq!(
        admits,
        [
            (1, Sent::Admit(proposal)),
            (2, Sent::Admit(proposal)),
            (3, Sent::Admit(proposal)),
        ]
    );
    let [one, two, three] = registrations();
    let mid = SortKey::new(proposal.get() + 50);
    let max = SortKey::new(proposal.get() + 100);

    assert!(scenario.report(1, verdict_queued(one, proposal)).is_empty());
    assert!(scenario.report(2, verdict_queued(two, mid)).is_empty());
    let realigned = scenario.report(3, verdict_queued(three, max));
    assert_eq!(
        realigned,
        [(1, Sent::Advance(one, max)), (2, Sent::Advance(two, max))],
        "全员锚定后一次性向落后部分发送 Advance(K*)"
    );
    assert_eq!(scenario.coordinator.snapshot().realignments, 1);

    assert!(
        scenario
            .report(
                1,
                Report::Granted(Grant {
                    registration: one,
                    key: proposal,
                    reads: None,
                }),
            )
            .is_empty(),
        "被 Advance 跨越的旧键授予丢弃"
    );

    assert!(
        scenario
            .report(1, verdict_granted(one, max, None))
            .is_empty()
    );
    assert!(scenario.report(2, verdict_queued(two, max)).is_empty());
    assert!(
        scenario
            .report(
                3,
                Report::Granted(Grant {
                    registration: three,
                    key: max,
                    reads: None,
                }),
            )
            .is_empty()
    );
    assert_eq!(
        scenario.report(
            2,
            Report::Granted(Grant {
                registration: two,
                key: max,
                reads: None,
            }),
        ),
        [
            (1, Sent::Proceed(one)),
            (2, Sent::Proceed(two)),
            (3, Sent::Proceed(three)),
        ],
        "全员在收敛键 K* 下获得授予后到达锁点"
    );
}

#[test]
fn stale_reads_taken_before_advance_are_discarded_and_replaced_at_converged_key() {
    let (mut scenario, _, proposal) = Scenario::new(3, &[1, 2]);
    let [one, two] = registrations();
    let stale_reads = Some(smallvec![Outcome::Get(Ok(Some(Bytes::from_static(
        b"stale"
    ))))]);
    let fresh_reads = Some(smallvec![Outcome::Get(Ok(Some(Bytes::from_static(
        b"fresh"
    ))))]);
    let converged = SortKey::new(proposal.get() + 80);

    assert!(
        scenario
            .report(1, verdict_granted(one, proposal, stale_reads))
            .is_empty()
    );
    assert_eq!(
        scenario.report(2, verdict_queued(two, converged)),
        [(1, Sent::Advance(one, converged))],
        "已授予只读部分落后于 K*，预读作废并发起 Advance"
    );
    assert!(
        scenario
            .report(
                2,
                Report::Granted(Grant {
                    registration: two,
                    key: converged,
                    reads: None,
                }),
            )
            .is_empty()
    );
    assert_eq!(
        scenario.report(1, verdict_granted(one, converged, fresh_reads)),
        [(1, Sent::Depart(one)), (2, Sent::Proceed(two))],
    );
    assert!(scenario.report(2, stored()).is_empty());
    let outcomes = taken(&mut scenario.coordinator, scenario.unit);
    assert!(matches!(
        outcomes.as_slice(),
        [Outcome::Get(Ok(Some(val))), Outcome::Set] if val == "fresh"
    ));
}

#[test]
fn a_grant_arriving_for_an_anchored_part_before_all_verdicts_arrive_is_retained_if_it_is_max() {
    let (mut scenario, _, proposal) = Scenario::new(3, &[1, 2]);
    let [one, two] = registrations();
    let anchored = SortKey::new(proposal.get() + 40);

    assert!(scenario.report(1, verdict_queued(one, anchored)).is_empty());
    assert!(
        scenario
            .report(
                1,
                Report::Granted(Grant {
                    registration: one,
                    key: anchored,
                    reads: None,
                }),
            )
            .is_empty(),
        "锚定在 K* 的部分在收敛前就已排到队首获得授予"
    );
    assert_eq!(
        scenario.report(2, verdict_granted(two, proposal, None)),
        [(2, Sent::Advance(two, anchored))],
    );
    assert_eq!(
        scenario.report(2, verdict_granted(two, anchored, None)),
        [(1, Sent::Proceed(one)), (2, Sent::Proceed(two))],
        "分片 1 已在 K* 授予，分片 2 前移授予后直接到达锁点"
    );
}

#[test]
fn the_lock_point_departs_read_only_parts_and_proceeds_the_rest() {
    let (mut scenario, _, key) = Scenario::new(4, &[1, 2, 3]);
    let [one, two, three] = registrations();
    let reads = |value: &'static [u8]| -> Option<OwnedOutcomes> {
        Some(smallvec![Outcome::Get(Ok(Some(Bytes::from_static(value))))])
    };

    assert!(
        scenario
            .report(1, verdict_granted(one, key, reads(b"1")))
            .is_empty()
    );
    assert!(
        scenario
            .report(2, verdict_granted(two, key, None))
            .is_empty()
    );
    assert_eq!(
        scenario.report(3, verdict_granted(three, key, reads(b"3"))),
        [
            (1, Sent::Depart(one)),
            (2, Sent::Proceed(two)),
            (3, Sent::Depart(three)),
        ]
    );
    assert!(!scenario.is_ready(), "等含写部分的 Executed");
    assert!(scenario.report(2, stored()).is_empty());
    let outcomes = taken(&mut scenario.coordinator, scenario.unit);
    assert!(matches!(
        outcomes.as_slice(),
        [
            Outcome::Get(Ok(Some(one))),
            Outcome::Set,
            Outcome::Get(Ok(Some(three))),
        ] if one == "1" && three == "3"
    ));
    assert!(scenario.coordinator.is_empty());
}

#[test]
fn a_read_only_unit_settles_at_the_lock_point_and_wakes_its_handle() {
    let (mut scenario, _, key) = Scenario::new(3, &[1, 2]);
    let flag = flagged(&mut scenario.coordinator, scenario.unit);
    let [one, two] = registrations();
    let read =
        |registration| verdict_granted(registration, key, Some(smallvec![Outcome::Get(Ok(None))]));
    assert!(scenario.report(1, read(one)).is_empty());
    assert!(!flag.is_set());
    assert_eq!(
        scenario.report(2, read(two)),
        [(1, Sent::Depart(one)), (2, Sent::Depart(two))]
    );
    assert!(flag.is_set(), "只读的单元在锁点定下结果");
    assert!(scenario.is_ready());
    assert!(scenario.coordinator.is_empty(), "Depart 不回复，没有待回复");
}

#[test]
fn a_detached_unit_runs_through_advance_to_completion() {
    let (mut scenario, _, proposal) = Scenario::new(3, &[1, 2]);
    let [one, two] = registrations();
    let Effects { wakers, requests } = scenario.coordinator.abandon(scenario.unit);
    assert!(
        wakers.is_empty() && requests.is_empty(),
        "句柄析构不放弃准入"
    );

    let converged = SortKey::new(proposal.get() + 100);
    assert!(
        scenario
            .report(1, verdict_granted(one, proposal, None))
            .is_empty()
    );
    assert_eq!(
        scenario.report(2, verdict_granted(two, converged, None)),
        [(1, Sent::Advance(one, converged))],
    );
    assert_eq!(
        scenario.report(1, verdict_granted(one, converged, None)),
        [(1, Sent::Proceed(one)), (2, Sent::Proceed(two))]
    );
    assert!(scenario.report(1, stored()).is_empty());
    assert!(!scenario.coordinator.is_empty(), "还差一个部分的 Executed");
    assert!(scenario.report(2, stored()).is_empty());
    assert!(
        scenario.coordinator.is_empty(),
        "结果已定、没有待回复，脱离句柄的单元随即回收"
    );
}
