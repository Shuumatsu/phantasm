//! 协调者：本核提交、没有当场完成的单元各有一个待定单元，随参与者的报告与句柄的轮询、取消、
//! 析构走状态转移。
//!
//! 协调者只做状态转移，不发消息：要转发的取消以返回值交回站点。

use std::mem;
use std::task::{Poll, Waker};

use slab::Slab;
use smallvec::{SmallVec, smallvec};

use super::message::Report;
use super::unit_address::UnitAddress;
use crate::engine::deferred_wakers::DeferredWakers;
use crate::engine::operation::{Outcome, OwnedOutcomes, popped_outcomes};
use crate::engine::routing::Split;
use crate::engine::shard::{PopReply, WaiterId};
use crate::runtime::cores::CoreId;

const UNIT_OUTLIVES_HANDLE: &str = "句柄完成或析构之前，它的待定单元一直在协调者的表里";

/// 本核的待定单元，按单元地址存取。
pub(super) struct Coordinator {
    here: CoreId,
    units: Slab<PendingUnit>,
    next_generation: u32,
}

struct PendingUnit {
    generation: u32,
    attachment: Attachment,
    phase: Phase,
}

enum Attachment {
    /// 句柄还等着结果；`Some` 是最近一次轮询留下、还没用来唤醒的 waker，唤醒时取走。
    Attached(Option<Waker>),
    /// 句柄取走了结果或已析构：结果无人取，也不唤醒谁。
    Detached,
}

/// 单元走到哪一步；待回复由阶段推出。
enum Phase {
    /// 等各部分的 `Executed`；待回复是结果未到的部分数。
    Gathering(Gathering),
    /// 阻塞弹出已交给 `shard`（远端时经 `PopOrWait`），等它的 `Pop`：弹出的结果，或者入队的
    /// 等待者的编号。`cancel_requested` 是编号未到时记下的取消意图。
    PopRequested {
        shard: CoreId,
        cancel_requested: bool,
    },
    /// `shard` 上的等待者，`shard` 可以是本核。等交接的 `HandedOff`；取消转发之后也可能是
    /// `Cancelled`，两者恰好到一个。
    Waiter {
        shard: CoreId,
        id: WaiterId,
        cancel_sent: bool,
    },
    /// 结果已定，等句柄取走；没有待回复。
    Ready(OwnedOutcomes),
}

/// 有操作落在别的 shard 上的单元：拆分的方式与已收到的各部分结果。
struct Gathering {
    split: Split,
    /// 各部分的结果，按部分号；`None` 表示那个部分的结果未到。
    outcomes: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

/// 协调者走的一步交回的：留到借用之外处理的 waker，与要转发给等待者所在 shard 的取消。
#[must_use = "waker 要在借用之外处理，取消要转发给等待者所在的 shard"]
pub(super) struct Step {
    pub(super) wakers: DeferredWakers,
    pub(super) cancel: Option<(CoreId, WaiterId)>,
}

impl Gathering {
    /// 各部分的结果都还没到。
    fn new(split: Split) -> Self {
        let outcomes = split.shards().iter().map(|_| None).collect();
        Self { split, outcomes }
    }

    /// `shard` 上那个部分的结果。
    fn fill(&mut self, shard: CoreId, outcomes: OwnedOutcomes) {
        let index = self
            .split
            .shards()
            .iter()
            .position(|&known| known == shard)
            .expect("结果只来自单元涉及的 shard");
        let slot = &mut self.outcomes[index];
        debug_assert!(slot.is_none(), "每个部分的结果恰好到一次");
        *slot = Some(outcomes);
    }

    fn missing(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcomes| outcomes.is_none())
            .count()
    }

    /// 取走到齐的各部分结果，按调用顺序排好。
    fn reassemble(&mut self) -> OwnedOutcomes {
        self.split.reassemble(
            self.outcomes
                .drain(..)
                .map(|outcomes| outcomes.expect("各部分的结果都已到齐")),
        )
    }
}

impl PendingUnit {
    /// 还会交来的报告数。
    fn replies_due(&self) -> usize {
        match &self.phase {
            Phase::Gathering(gathering) => gathering.missing(),
            Phase::PopRequested { .. } | Phase::Waiter { .. } => 1,
            Phase::Ready(_) => 0,
        }
    }

    fn is_reclaimable(&self) -> bool {
        matches!(self.attachment, Attachment::Detached) && self.replies_due() == 0
    }

    fn accept(&mut self, from: CoreId, report: Report) -> Step {
        let mut wakers = DeferredWakers::default();
        let mut cancel = None;
        match (&mut self.phase, report) {
            (Phase::Gathering(gathering), Report::Executed(outcomes)) => {
                gathering.fill(from, outcomes);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut wakers);
                }
            }
            (
                &mut Phase::PopRequested {
                    shard,
                    cancel_requested,
                },
                Report::Pop(reply),
            ) => {
                debug_assert_eq!(shard, from, "Pop 来自阻塞弹出交给的 shard");
                match reply {
                    // 当场的弹出先于任何取消。
                    PopReply::Popped(popped) => {
                        self.settle(popped_outcomes(popped), &mut wakers);
                    }
                    PopReply::Enqueued(id) => {
                        self.phase = Phase::Waiter {
                            shard,
                            id,
                            cancel_sent: cancel_requested,
                        };
                        cancel = cancel_requested.then_some((shard, id));
                        // 单元成为等待者：唤醒句柄，让持有者重新判断 `is_waiter`。
                        self.wake(&mut wakers);
                    }
                }
            }
            (Phase::Waiter { .. }, Report::HandedOff(element)) => {
                self.settle(smallvec![Outcome::PopFront(Ok(Some(element)))], &mut wakers);
            }
            (
                Phase::Waiter {
                    cancel_sent: true, ..
                },
                Report::Cancelled,
            ) => {
                self.settle(smallvec![Outcome::PopFront(Ok(None))], &mut wakers);
            }
            _ => debug_assert!(false, "报告只交给阶段在等它的待定单元"),
        }
        Step { wakers, cancel }
    }

    fn poll(&mut self, waker: &Waker) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        if let Phase::Ready(outcomes) = &mut self.phase {
            let outcomes = mem::take(outcomes);
            self.detach(&mut wakers);
            return (Poll::Ready(outcomes), wakers);
        }
        let Attachment::Attached(registered) = &mut self.attachment else {
            unreachable!("句柄只轮询附着的待定单元");
        };
        if !registered
            .as_ref()
            .is_some_and(|registered| registered.will_wake(waker))
        {
            wakers.drop_later(registered.replace(waker.clone()));
        }
        (Poll::Pending, wakers)
    }

    fn cancel_wait(&mut self) -> Option<(CoreId, WaiterId)> {
        match &mut self.phase {
            Phase::PopRequested {
                cancel_requested, ..
            } => {
                *cancel_requested = true;
                None
            }
            Phase::Waiter {
                shard,
                id,
                cancel_sent: cancel_sent @ false,
            } => {
                *cancel_sent = true;
                Some((*shard, *id))
            }
            Phase::Waiter {
                cancel_sent: true, ..
            }
            | Phase::Gathering(_)
            | Phase::Ready(_) => None,
        }
    }

    fn abandon(&mut self) -> Step {
        let mut wakers = DeferredWakers::default();
        self.detach(&mut wakers);
        let cancel = self.cancel_wait();
        Step { wakers, cancel }
    }

    /// 结果已定：附着时唤醒句柄来取；脱离时随即回收。
    fn settle(&mut self, outcomes: OwnedOutcomes, wakers: &mut DeferredWakers) {
        self.phase = Phase::Ready(outcomes);
        self.wake(wakers);
    }

    fn wake(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(waker) = &mut self.attachment {
            wakers.wake_later(waker.take());
        }
    }

    /// 待定单元脱离句柄：句柄留下的 waker 留到借用之外析构。
    fn detach(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(waker) =
            mem::replace(&mut self.attachment, Attachment::Detached)
        {
            wakers.drop_later(waker);
        }
    }
}

impl Coordinator {
    pub(super) fn new(here: CoreId) -> Self {
        Self {
            here,
            units: Slab::new(),
            next_generation: 0,
        }
    }

    pub(super) fn here(&self) -> CoreId {
        self.here
    }

    /// 插入附着于句柄、汇集各部分结果的待定单元；各部分的结果都还没到。
    pub(super) fn insert_gathering(&mut self, split: Split) -> UnitAddress {
        self.insert(Phase::Gathering(Gathering::new(split)))
    }

    /// 插入附着于句柄、阻塞弹出已交给 `shard` 的待定单元，等它的 `Pop`。
    pub(super) fn insert_pop_requested(&mut self, shard: CoreId) -> UnitAddress {
        self.insert(Phase::PopRequested {
            shard,
            cancel_requested: false,
        })
    }

    fn insert(&mut self, phase: Phase) -> UnitAddress {
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(1);
        let slot = self.units.insert(PendingUnit {
            generation,
            attachment: Attachment::Attached(None),
            phase,
        });
        UnitAddress::new(
            self.here,
            u32::try_from(slot).expect("待定单元数超出 u32"),
            generation,
        )
    }

    /// 参与者交来的报告，按阶段走一步。待回复到齐之前待定单元不会回收，所以报告总能找到它。
    pub(super) fn accept(&mut self, from: CoreId, unit: UnitAddress, report: Report) -> Step {
        self.transition(unit, |pending| pending.accept(from, report))
            .unwrap_or_else(|| {
                debug_assert!(false, "待回复到齐之前待定单元不会回收");
                Step {
                    wakers: DeferredWakers::default(),
                    cancel: None,
                }
            })
    }

    /// 结果已定时取走结果，待定单元脱离句柄；否则留下 `waker`，换下的 waker 留到借用之外析构。
    pub(super) fn poll(
        &mut self,
        unit: UnitAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        self.transition(unit, |pending| pending.poll(waker))
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    pub(super) fn is_waiter(&self, unit: UnitAddress) -> bool {
        let pending = self.get(unit).expect(UNIT_OUTLIVES_HANDLE);
        matches!(pending.phase, Phase::Waiter { .. })
    }

    /// 取消阻塞弹出的等待，返回要转发的取消；编号未到时只记下意图，编号到达时随 [`Step`] 交回。
    /// 其余单元没有等待可取消。
    pub(super) fn cancel_wait(&mut self, unit: UnitAddress) -> Option<(CoreId, WaiterId)> {
        self.transition(unit, PendingUnit::cancel_wait)
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 句柄在完成之前析构：待定单元脱离句柄，阻塞弹出随之取消等待。
    pub(super) fn abandon(&mut self, unit: UnitAddress) -> Step {
        self.transition(unit, PendingUnit::abandon)
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 在地址所指的待定单元上走一步，之后它脱离句柄、也没有待回复时回收。槽位空着或别的待定
    /// 单元已复用这个槽位时返回 `None`。
    fn transition<R>(
        &mut self,
        unit: UnitAddress,
        step: impl FnOnce(&mut PendingUnit) -> R,
    ) -> Option<R> {
        let pending = self.get_mut(unit)?;
        let result = step(pending);
        if pending.is_reclaimable() {
            self.units.remove(unit.slot() as usize);
        }
        Some(result)
    }

    fn get(&self, unit: UnitAddress) -> Option<&PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    fn get_mut(&mut self, unit: UnitAddress) -> Option<&mut PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get_mut(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::task::{Poll, Waker};

    use bytes::Bytes;

    use super::{Coordinator, Step};
    use crate::engine::deferred_wakers::DeferredWakers;
    use crate::engine::operation::{Outcome, OwnedOutcomes};
    use crate::engine::shard::{BlockingPopKey, PopReply, Shard, WaiterId};
    use crate::engine::site::message::Report;
    use crate::engine::site::unit_address::UnitAddress;
    use crate::engine::testing::Flag;
    use crate::runtime::cores::CoreId;

    const HERE: CoreId = CoreId::new(0);
    const SHARD: CoreId = CoreId::new(1);

    fn waiter_id() -> WaiterId {
        let mut shard = Shard::new();
        let PopReply::Enqueued(id) =
            shard.pop_front_or_wait(BlockingPopKey::Borrowed(b"list"), || ())
        else {
            panic!("空列表入队等待者")
        };
        id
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
        let unit = coordinator.insert_pop_requested(SHARD);
        let flag = flagged(&mut coordinator, unit);

        assert_eq!(coordinator.cancel_wait(unit), None, "编号未到，只记下意图");
        let id = waiter_id();
        let Step { wakers, cancel } =
            coordinator.accept(SHARD, unit, Report::Pop(PopReply::Enqueued(id)));
        assert_eq!(cancel, Some((SHARD, id)), "编号一到就转发取消");
        apply(wakers);
        assert!(flag.is_set(), "单元成为等待者时唤醒句柄");
        assert!(coordinator.is_waiter(unit));
        assert_eq!(coordinator.cancel_wait(unit), None, "取消只转发一次");

        let flag = flagged(&mut coordinator, unit);
        let Step { wakers, cancel } = coordinator.accept(SHARD, unit, Report::Cancelled);
        assert_eq!(cancel, None);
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
        let unit = coordinator.insert_pop_requested(SHARD);
        let flag = flagged(&mut coordinator, unit);

        let Step { wakers, cancel } = coordinator.abandon(unit);
        assert_eq!(cancel, None, "编号未到，只记下意图");
        assert!(!wakers.is_empty(), "句柄留下的 waker 交回析构");
        apply(wakers);
        assert!(!flag.is_set(), "析构句柄不唤醒");

        let id = waiter_id();
        let Step { wakers, cancel } =
            coordinator.accept(SHARD, unit, Report::Pop(PopReply::Enqueued(id)));
        assert_eq!(cancel, Some((SHARD, id)));
        assert!(wakers.is_empty(), "脱离句柄的待定单元不唤醒");
        assert!(!coordinator.is_empty(), "等交接或取消的回复");

        let Step { wakers, cancel } =
            coordinator.accept(SHARD, unit, Report::HandedOff(Bytes::from_static(b"a")));
        assert!(wakers.is_empty() && cancel.is_none());
        assert!(coordinator.is_empty(), "结果已定、没有待回复，随即回收");
    }

    #[test]
    fn a_ready_unit_is_reclaimed_as_soon_as_it_is_detached() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
        let Step { wakers, cancel } = coordinator.accept(
            SHARD,
            unit,
            Report::Pop(PopReply::Popped(Ok(Bytes::from_static(b"a")))),
        );
        assert!(wakers.is_empty() && cancel.is_none());
        assert!(!coordinator.is_waiter(unit), "当场弹出不入队等待者");

        let Step { wakers, cancel } = coordinator.abandon(unit);
        assert!(wakers.is_empty() && cancel.is_none());
        assert!(coordinator.is_empty(), "结果随脱离句柄的待定单元丢弃");
    }

    #[test]
    fn polling_keeps_a_waker_that_will_wake_and_hands_back_a_replaced_one() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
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

        let Step { wakers, cancel } = coordinator.abandon(unit);
        assert_eq!(cancel, None);
        apply(wakers);
    }
}
