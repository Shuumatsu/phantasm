use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};

use bytes::Bytes;
use smallvec::smallvec;

use super::{Coordinator, Effects};
use crate::engine::Unit;
use crate::engine::observe::Observer;
use crate::engine::shard::{BlockingPopKey, PopOutcome, Shard, WaiterId};
use crate::engine::site::clock::{Clock, ManualClock};
use crate::engine::site::message::{Grant, OwnedOperations, Report, Request, Verdict};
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
    let PopOutcome::Enqueued(id, ()) =
        shard.pop_front_or_wait(BlockingPopKey::Borrowed(b"list"), || ())
    else {
        panic!("空列表入队等待者")
    };
    id
}

/// 本核的时钟：这些测试里的报告不会开启新一轮，从不取排序键。
fn clock() -> Clock {
    Clock::new(HERE, 2, Rc::new(ManualClock::default()))
}

/// 这些测试里一步交回的请求至多一条，只会是取消：给出它发往的 shard 与等待者编号。
fn cancel_of(requests: &[(CoreId, Request)]) -> Option<(CoreId, WaiterId)> {
    match requests {
        [] => None,
        [(shard, Request::Cancel(id))] => Some((*shard, *id)),
        _ => panic!("一步至多交回一条取消"),
    }
}

/// 以标志 waker 轮询一次还没定下结果的单元。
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

#[test]
fn polling_keeps_a_waker_that_will_wake_and_hands_back_a_replaced_one() {
    let mut coordinator = Coordinator::new(HERE);
    let unit = coordinator.insert_pop_front_or_wait(SHARD, &Observer::new(HERE));
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(Arc::clone(&flag));

    let (_, wakers) = coordinator.poll(unit, &waker);
    assert!(wakers.is_empty());
    let (_, wakers) = coordinator.poll(unit, &waker);
    assert!(wakers.is_empty(), "同一个 waker 不换");
    let (_, wakers) = coordinator.poll(unit, Waker::noop());
    assert!(!wakers.is_empty(), "换下的 waker 交回析构");
    apply(wakers);
    assert!(!flag.is_set());

    let Effects { wakers, requests } = coordinator.abandon(unit);
    assert_eq!(cancel_of(&requests), None);
    apply(wakers);
}

/// 准入中的单元发出的请求，便于比较。
#[derive(Debug, PartialEq)]
enum Sent {
    Admit(SortKey),
    Readmit(RegistrationId, SortKey),
    Proceed(RegistrationId),
    Depart(RegistrationId),
}

fn sent(requests: &[(CoreId, Request)]) -> Vec<(usize, Sent)> {
    requests
        .iter()
        .map(|(shard, request)| {
            let sent = match request {
                Request::Admit { key, .. } => Sent::Admit(*key),
                Request::Readmit { registration, key } => Sent::Readmit(*registration, *key),
                Request::Proceed(registration) => Sent::Proceed(*registration),
                Request::Depart(registration) => Sent::Depart(*registration),
                _ => panic!("多 shard 单元只发准入、锁点与离开的请求"),
            };
            (shard.index(), sent)
        })
        .collect()
}

/// 本核协调、各部分依次落在 `shards` 上的多 shard 单元，各部分都是一个 `Set`；本核的时钟
/// 从物理时间 0 起。
struct Scenario {
    coordinator: Coordinator,
    clock: Clock,
    unit: UnitAddress,
}

impl Scenario {
    /// 插入单元，返回各部分的首轮 `Admit` 与它们的排序键。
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

    /// `shard` 交来报告，返回这一步发出的请求；结果定下时没有 waker 可唤醒。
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

/// 互不相同的登记编号。
fn registrations<const N: usize>() -> [RegistrationId; N] {
    let mut vll = Vll::new(0);
    std::array::from_fn(|index| {
        vll.admit(SortKey::new(index as u64), vll.access([]), ())
            .expect("没有访问的登记互不冲突")
            .id
    })
}

fn admitted(registration: RegistrationId) -> Report {
    Report::Verdict(Verdict::Granted(Grant {
        registration,
        reads: None,
    }))
}

fn rejected(conflict: SortKey) -> Report {
    Report::Verdict(Verdict::Rejected {
        conflict,
        operations: OwnedOperations::new(),
    })
}

fn stored() -> Report {
    Report::Executed(smallvec![Outcome::Set])
}

#[test]
fn a_follow_up_grant_superseded_by_a_readmit_is_dropped() {
    let (mut scenario, admits, first) = Scenario::new(3, &[1, 2]);
    assert_eq!(admits, [(1, Sent::Admit(first)), (2, Sent::Admit(first))]);
    let [queued, readmitted, granted] = registrations();

    assert!(
        scenario
            .report(1, Report::Verdict(Verdict::Queued(queued)))
            .is_empty()
    );
    let conflict = SortKey::new(first.get() + 100);
    let restarted = scenario.report(2, rejected(conflict));
    let [
        (2, Sent::Admit(second)),
        (1, Sent::Readmit(registration, readmit_key)),
    ] = restarted.as_slice()
    else {
        panic!("新一轮：遭到拒绝的部分重新准入，排队的登记重新准入：{restarted:?}")
    };
    assert!(*second > conflict, "新一轮的排序键大于冲突的排序键");
    assert_eq!((*registration, readmit_key), (queued, second));

    assert!(
        scenario
            .report(
                1,
                Report::Granted(Grant {
                    registration: queued,
                    reads: None,
                }),
            )
            .is_empty(),
        "被 Readmit 取代的登记的授予丢弃"
    );
    assert!(scenario.report(1, admitted(readmitted)).is_empty());
    assert!(!scenario.is_ready(), "另一个部分还没获得授予");
    assert_eq!(
        scenario.report(2, admitted(granted)),
        [(1, Sent::Proceed(readmitted)), (2, Sent::Proceed(granted))],
        "锁点用重新准入得到的登记"
    );
    assert!(scenario.report(1, stored()).is_empty());
    assert!(scenario.report(2, stored()).is_empty());
    assert!(scenario.is_ready());
    assert!(scenario.coordinator.is_empty());
}

#[test]
fn outdated_verdicts_are_requested_again_at_the_current_key() {
    let (mut scenario, _, first) = Scenario::new(4, &[1, 2, 3]);
    let [queued, granted, readmitted, admitted_again] = registrations();

    let restarted = scenario.report(1, rejected(SortKey::new(first.get() + 100)));
    let [(1, Sent::Admit(second))] = restarted.as_slice() else {
        panic!("其余部分的裁决未到，只有遭到拒绝的部分重新准入：{restarted:?}")
    };
    let second = *second;
    assert_eq!(
        scenario.report(2, Report::Verdict(Verdict::Queued(queued))),
        [(2, Sent::Readmit(queued, second))],
        "过时的排队登记以本轮的排序键重新准入"
    );
    let behind = SortKey::new(first.get() + 1);
    assert!(first < behind && behind < second);
    assert_eq!(
        scenario.report(3, rejected(behind)),
        [(3, Sent::Admit(second))],
        "过时的拒绝来自本轮之前的登记：以本轮的排序键重新准入，不开新一轮"
    );
    assert!(scenario.report(1, admitted(granted)).is_empty());
    assert!(scenario.report(2, admitted(readmitted)).is_empty());
    assert_eq!(
        scenario.report(3, admitted(admitted_again)),
        [
            (1, Sent::Proceed(granted)),
            (2, Sent::Proceed(readmitted)),
            (3, Sent::Proceed(admitted_again)),
        ]
    );
}

#[test]
fn an_outdated_rejection_from_a_later_key_starts_a_new_round() {
    let (mut scenario, _, first) = Scenario::new(4, &[1, 2, 3]);
    let [granted, registration] = registrations();

    let restarted = scenario.report(1, rejected(SortKey::new(first.get() + 100)));
    let [(1, Sent::Admit(second))] = restarted.as_slice() else {
        panic!("只有遭到拒绝的部分重新准入：{restarted:?}")
    };
    let second = *second;
    assert!(scenario.report(1, admitted(granted)).is_empty());
    let later = SortKey::new(second.get() + 100);
    let restarted = scenario.report(2, rejected(later));
    let [
        (2, Sent::Admit(third)),
        (1, Sent::Readmit(readmitted, readmit_key)),
    ] = restarted.as_slice()
    else {
        panic!("过时的拒绝来自本轮之后的登记：开新一轮，已授予的部分重新准入：{restarted:?}")
    };
    assert!(*third > later);
    assert_eq!((*readmitted, readmit_key), (granted, third));
    assert_eq!(
        scenario.report(3, admitted(registration)),
        [(3, Sent::Readmit(registration, *third))],
        "第三个部分的裁决此时也已过时"
    );
}

#[test]
fn the_lock_point_departs_read_only_parts_and_proceeds_the_rest() {
    let (mut scenario, _, _) = Scenario::new(4, &[1, 2, 3]);
    let [one, two, three] = registrations();
    let reads = |value: &'static [u8]| -> Option<OwnedOutcomes> {
        Some(smallvec![Outcome::Get(Ok(Some(Bytes::from_static(value))))])
    };

    let read_only = |registration, value| {
        Report::Verdict(Verdict::Granted(Grant {
            registration,
            reads: reads(value),
        }))
    };
    assert!(scenario.report(1, read_only(one, b"1")).is_empty());
    assert!(scenario.report(2, admitted(two)).is_empty());
    assert_eq!(
        scenario.report(3, read_only(three, b"3")),
        [
            (1, Sent::Depart(one)),
            (2, Sent::Proceed(two)),
            (3, Sent::Depart(three)),
        ]
    );
    assert!(!scenario.is_ready(), "等含写部分的 Executed");
    assert!(scenario.report(2, stored()).is_empty());
    let (Poll::Ready(outcomes), wakers) = scenario.coordinator.poll(scenario.unit, Waker::noop())
    else {
        panic!("含写部分的 Executed 到了，结果已定")
    };
    apply(wakers);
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
    let (mut scenario, _, _) = Scenario::new(3, &[1, 2]);
    let flag = flagged(&mut scenario.coordinator, scenario.unit);
    let [one, two] = registrations();
    let read = |registration| {
        Report::Verdict(Verdict::Granted(Grant {
            registration,
            reads: Some(smallvec![Outcome::Get(Ok(None))]),
        }))
    };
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
fn a_detached_unit_runs_through_a_new_round_to_completion() {
    let (mut scenario, _, first) = Scenario::new(3, &[1, 2]);
    let [granted, readmitted, other] = registrations();
    let Effects { wakers, requests } = scenario.coordinator.abandon(scenario.unit);
    assert!(
        wakers.is_empty() && requests.is_empty(),
        "句柄析构不放弃准入"
    );

    assert!(scenario.report(1, admitted(granted)).is_empty());
    let restarted = scenario.report(2, rejected(SortKey::new(first.get() + 100)));
    let [(2, Sent::Admit(second)), (1, Sent::Readmit(_, _))] = restarted.as_slice() else {
        panic!("脱离句柄的单元照样开新一轮：{restarted:?}")
    };
    assert!(*second > first);
    assert!(scenario.report(1, admitted(readmitted)).is_empty());
    assert_eq!(
        scenario.report(2, admitted(other)),
        [(1, Sent::Proceed(readmitted)), (2, Sent::Proceed(other))]
    );
    assert!(scenario.report(1, stored()).is_empty());
    assert!(!scenario.coordinator.is_empty(), "还差一个部分的 Executed");
    assert!(scenario.report(2, stored()).is_empty());
    assert!(
        scenario.coordinator.is_empty(),
        "结果已定、没有待回复，脱离句柄的单元随即回收"
    );
}
