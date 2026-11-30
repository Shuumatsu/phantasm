//! 协调者：本核提交、没有当场完成的单元各有一个待定单元，随参与者的报告与句柄的轮询、取消、
//! 析构走状态转移。
//!
//! 协调者只做状态转移，不发消息：要发出的请求随 [`Effects`] 交回站点，由站点路由。协议由部分数
//! 决定：只有一个部分的单元发出一条 `Execute`；有多个部分的单元先以同一个排序键在各部分上准入，
//! 各部分都获得授予即到达锁点，此后只读的部分 `Depart`，含写的部分 `Proceed`。
//!
//! 部分遭到拒绝、并且冲突的排序键大于本轮的排序键时，单元以更大的新排序键开始新一轮：遭到拒绝
//! 的部分重新 `Admit`，已登记的部分 `Readmit`；裁决未到的部分过时，裁决到达时以本轮的排序键
//! 补发。协调者不保留操作：重新 `Admit` 用拒绝交还的操作。句柄析构不放弃单元，单元照样走完各轮
//! 直到完成。
//!
//! 排序键时钟与观察者归站点，需要时借来。

mod parts;
mod split;
#[cfg(test)]
mod tests;

use std::mem;
use std::task::{Poll, Waker};

use bytes::Bytes;

use super::clock::Clock;
use super::message::{Report, Request};
use crate::engine::observe::Observer;
use crate::engine::shard::{PopOutcome, WaiterId};
use crate::engine::vocabulary::operation::{
    BorrowedOperation, OwnedOutcomes, blocking_pop_outcomes,
};
use crate::engine::vocabulary::unit::Operations;
use crate::engine::vocabulary::unit_address::UnitAddress;
use crate::engine::wakers::{DeferredWakers, WakerSlot};
use crate::runtime::cores::CoreId;
use crate::slots::Slots;
use parts::{AdmissionRound, Gathering, Requests};
use split::Split;

const UNIT_OUTLIVES_HANDLE: &str = "句柄完成或析构之前，它的待定单元一直在协调者的表里";

/// 本核的待定单元，按单元地址存取。
pub(super) struct Coordinator {
    /// 本核的核号：发出的单元地址带着它，存取时据此核对地址指向本核。
    here: CoreId,
    units: Slots<PendingUnit>,
    units_local_contended: u64,
    units_remote_single_shard: u64,
    units_multi_shard: u64,
    restarts: u64,
}

#[derive(Clone, Copy)]
pub(super) struct CoordinatorSnapshot {
    pub(super) pending_units: usize,
    pub(super) units_local_contended: u64,
    pub(super) units_remote_single_shard: u64,
    pub(super) units_multi_shard: u64,
    pub(super) restarts: u64,
}

struct PendingUnit {
    attachment: Attachment,
    phase: Phase,
}

enum Attachment {
    /// 句柄还等着结果；槽里是最近一次轮询留下、还没用来唤醒的 waker，唤醒时取走。
    Attached(WakerSlot),
    /// 句柄取走了结果或已析构：结果无人取，也不唤醒谁。
    Detached,
}

/// 单元走到哪一步；待回复由阶段推出。
enum Phase {
    /// 等各部分的 `Executed`；待回复是结果未到的部分数。只有一个部分的单元发出 `Execute` 之后，
    /// 有多个部分的单元越过锁点之后，都在这一步。
    Gathering(Gathering),
    /// 有多个部分的单元在锁点之前；待回复是还没获得授予的部分数。
    Admitting(AdmissionRound),
    /// `PopFrontOrWait` 已交给 `shard`，等它的 `Pop`：弹出的结果，或者入队的等待者的编号。
    /// `cancel_requested` 是编号未到时记下的取消意图。
    PopFrontOrWait {
        shard: CoreId,
        cancel_requested: bool,
    },
    /// `shard` 上的等待者，`shard` 可以是本核。等交接的 `HandedOff`；发出 `Cancel` 之后也可能
    /// 是 `Cancelled`，两者恰好到一个。
    Waiter {
        shard: CoreId,
        id: WaiterId,
        cancel_sent: bool,
    },
    /// 结果已定，等句柄取走；没有待回复。
    Ready(OwnedOutcomes),
}

/// 协调者一次状态转移的效果：留到借用之外处理的 waker，与按次序发出的请求及其目的 shard。
#[must_use = "waker 要在借用之外处理，请求要由站点发出"]
#[derive(Default)]
pub(super) struct Effects {
    pub(super) wakers: DeferredWakers,
    pub(super) requests: Requests,
}

impl Effects {
    /// 只发出请求、没有 waker 的效果。
    fn requesting(requests: impl IntoIterator<Item = (CoreId, Request)>) -> Self {
        Self {
            wakers: DeferredWakers::default(),
            requests: requests.into_iter().collect(),
        }
    }
}

impl PendingUnit {
    /// 还会交来的报告数。
    fn replies_due(&self) -> usize {
        match &self.phase {
            Phase::Gathering(gathering) => gathering.missing(),
            Phase::Admitting(round) => round.ungranted(),
            Phase::PopFrontOrWait { .. } | Phase::Waiter { .. } => 1,
            Phase::Ready(_) => 0,
        }
    }

    fn is_reclaimable(&self) -> bool {
        matches!(self.attachment, Attachment::Detached) && self.replies_due() == 0
    }

    fn accept(&mut self, from: CoreId, report: Report, clock: &mut Clock) -> (Effects, bool) {
        let mut effects = Effects::default();
        let mut restarted = false;
        match (&mut self.phase, report) {
            (Phase::Gathering(gathering), Report::Executed(outcomes)) => {
                gathering.fill(from, outcomes);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut effects.wakers);
                }
            }
            (Phase::Admitting(round), Report::Verdict(verdict)) => {
                restarted = round.decide(from, verdict, clock, &mut effects.requests);
                self.pass_lock_point(&mut effects);
            }
            (Phase::Admitting(round), Report::Granted(grant)) => {
                round.grant(from, grant);
                self.pass_lock_point(&mut effects);
            }
            (
                &mut Phase::PopFrontOrWait {
                    shard,
                    cancel_requested,
                },
                Report::Pop(outcome),
            ) => {
                debug_assert_eq!(shard, from, "Pop 来自阻塞弹出交给的 shard");
                match outcome {
                    // 当场的弹出先于任何取消。
                    PopOutcome::Popped(popped) => {
                        self.settle(blocking_pop_outcomes(popped.map(Some)), &mut effects.wakers);
                    }
                    PopOutcome::Enqueued(id, ()) => {
                        self.phase = Phase::Waiter {
                            shard,
                            id,
                            cancel_sent: false,
                        };
                        if cancel_requested {
                            effects.requests.extend(self.cancel_wait());
                        }
                        // 单元成为等待者：唤醒句柄，让持有者重新判断 `is_waiter`。
                        self.wake(&mut effects.wakers);
                    }
                }
            }
            (Phase::Waiter { .. }, Report::HandedOff(element)) => {
                self.settle(
                    blocking_pop_outcomes(Ok(Some(element))),
                    &mut effects.wakers,
                );
            }
            (
                Phase::Waiter {
                    cancel_sent: true, ..
                },
                Report::Cancelled,
            ) => {
                self.settle(blocking_pop_outcomes(Ok(None)), &mut effects.wakers);
            }
            _ => unreachable!("报告只交给阶段在等它的待定单元"),
        }
        (effects, restarted)
    }

    /// 准入中的单元各部分都获得授予时越过锁点，转去汇集含写部分的结果；只读的单元随即定下结果。
    fn pass_lock_point(&mut self, effects: &mut Effects) {
        match mem::replace(&mut self.phase, Phase::Ready(OwnedOutcomes::new())) {
            Phase::Admitting(round) if round.ungranted() == 0 => {
                let mut gathering = round.lock(&mut effects.requests);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut effects.wakers);
                } else {
                    self.phase = Phase::Gathering(gathering);
                }
            }
            phase => self.phase = phase,
        }
    }

    fn poll(&mut self, waker: &Waker) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        if let Phase::Ready(outcomes) = &mut self.phase {
            let outcomes = mem::take(outcomes);
            self.detach(&mut wakers);
            return (Poll::Ready(outcomes), wakers);
        }
        let Attachment::Attached(slot) = &mut self.attachment else {
            unreachable!("句柄只轮询附着的待定单元");
        };
        slot.register(waker, &mut wakers);
        (Poll::Pending, wakers)
    }

    /// 发往等待者所在 shard 的 `Cancel`，每个等待者至多一条；编号未到时只记下意图。
    fn cancel_wait(&mut self) -> Option<(CoreId, Request)> {
        match &mut self.phase {
            Phase::PopFrontOrWait {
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
                Some((*shard, Request::Cancel(*id)))
            }
            Phase::Waiter {
                cancel_sent: true, ..
            }
            | Phase::Gathering(_)
            | Phase::Admitting(_)
            | Phase::Ready(_) => None,
        }
    }

    /// 句柄析构：单元照样执行到底，阻塞弹出随之取消等待。
    fn abandon(&mut self) -> Effects {
        let mut effects = Effects::default();
        self.detach(&mut effects.wakers);
        effects.requests.extend(self.cancel_wait());
        effects
    }

    /// 结果已定：附着时唤醒句柄来取；脱离时随即回收。
    fn settle(&mut self, outcomes: OwnedOutcomes, wakers: &mut DeferredWakers) {
        self.phase = Phase::Ready(outcomes);
        self.wake(wakers);
    }

    fn wake(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(slot) = &mut self.attachment {
            slot.wake(wakers);
        }
    }

    /// 待定单元脱离句柄：句柄留下的 waker 留到借用之外析构。
    fn detach(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(mut slot) =
            mem::replace(&mut self.attachment, Attachment::Detached)
        {
            slot.discard(wakers);
        }
    }
}

impl Coordinator {
    pub(super) fn new(here: CoreId) -> Self {
        Self {
            here,
            units: Slots::new(),
            units_local_contended: 0,
            units_remote_single_shard: 0,
            units_multi_shard: 0,
            restarts: 0,
        }
    }

    pub(super) fn snapshot(&self) -> CoordinatorSnapshot {
        CoordinatorSnapshot {
            pending_units: self.units.len(),
            units_local_contended: self.units_local_contended,
            units_remote_single_shard: self.units_remote_single_shard,
            units_multi_shard: self.units_multi_shard,
            restarts: self.restarts,
        }
    }

    /// 插入附着于句柄的待定单元。操作按 `cores` 拆分成各 shard 上的部分，协议由部分数决定：只有
    /// 一个部分时给它一条 `Execute`；有多个部分时取 `clock` 的新排序键，给每个部分一条 `Admit`。
    /// 请求按部分号排列，带着部分的操作拷贝，本核的部分也在内。
    pub(super) fn insert_unit(
        &mut self,
        operations: &Operations<'_>,
        cores: usize,
        clock: &mut Clock,
        observer: &Observer,
    ) -> (UnitAddress, Effects) {
        // 拆分重算站点判定当场准入时算过的散列：只发生在冷路径上，开销远小于跨核往返。
        let split = Split::route(operations, cores);
        if let &[shard] = split.shards() {
            self.record_single_shard(shard);
            let part = split
                .part(operations, 0)
                .map(BorrowedOperation::into_owned)
                .collect();
            let unit = self.insert(Phase::Gathering(Gathering::new(split)), observer);
            return (unit, Effects::requesting([(shard, Request::Execute(part))]));
        }
        self.units_multi_shard += 1;
        let (round, requests) = AdmissionRound::new(split, clock.next(), operations);
        let unit = self.insert(Phase::Admitting(round), observer);
        (unit, Effects::requesting(requests))
    }

    /// 插入附着于句柄、阻塞弹出交给 `shard` 的待定单元，交回发往它的 `PopFrontOrWait`。
    pub(super) fn request_pop_front_or_wait(
        &mut self,
        shard: CoreId,
        key: Bytes,
        observer: &Observer,
    ) -> (UnitAddress, Effects) {
        self.record_single_shard(shard);
        let unit = self.insert_pop_front_or_wait(shard, observer);
        let effects = Effects::requesting([(shard, Request::PopFrontOrWait { key })]);
        (unit, effects)
    }

    fn record_single_shard(&mut self, shard: CoreId) {
        if shard == self.here {
            self.units_local_contended += 1;
        } else {
            self.units_remote_single_shard += 1;
        }
    }

    /// 插入附着于句柄、阻塞弹出已交给 `shard` 的待定单元，等它的 `Pop`。
    pub(super) fn insert_pop_front_or_wait(
        &mut self,
        shard: CoreId,
        observer: &Observer,
    ) -> UnitAddress {
        let phase = Phase::PopFrontOrWait {
            shard,
            cancel_requested: false,
        };
        self.insert(phase, observer)
    }

    /// 插入待定单元，随即记下 `Pending`：先于这个单元一切带地址的事件。
    fn insert(&mut self, phase: Phase, observer: &Observer) -> UnitAddress {
        let ticket = self.units.insert(PendingUnit {
            attachment: Attachment::Attached(WakerSlot::default()),
            phase,
        });
        let unit = UnitAddress::new(self.here, ticket);
        observer.pending(unit);
        unit
    }

    /// 参与者交来的报告，按阶段走一步；拒绝开启新一轮时取 `clock` 的新排序键。待回复到齐之前
    /// 待定单元不会回收，过时的授予又先于取代它的裁决到达，所以报告总能找到它。
    pub(super) fn accept(
        &mut self,
        from: CoreId,
        unit: UnitAddress,
        report: Report,
        clock: &mut Clock,
    ) -> Effects {
        let (effects, restarted) = self
            .transition(unit, |pending| pending.accept(from, report, clock))
            .expect("待回复到齐之前待定单元不会回收");
        if restarted {
            self.restarts += 1;
        }
        effects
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

    /// 取消阻塞弹出的等待：交回发往等待者所在 shard 的 `Cancel`；编号未到时只记下意图，`Pop`
    /// 带着编号到达的那一步再交回。其余单元没有等待可取消。
    pub(super) fn cancel_wait(&mut self, unit: UnitAddress) -> Effects {
        self.transition(unit, |pending| Effects::requesting(pending.cancel_wait()))
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 句柄在完成之前析构：待定单元脱离句柄，单元照样执行到底，阻塞弹出随之取消等待。
    pub(super) fn abandon(&mut self, unit: UnitAddress) -> Effects {
        self.transition(unit, PendingUnit::abandon)
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 在地址所指的待定单元上走一步，之后它脱离句柄、也没有待回复时回收。待定单元已经回收时
    /// 返回 `None`。
    fn transition<R>(
        &mut self,
        unit: UnitAddress,
        step: impl FnOnce(&mut PendingUnit) -> R,
    ) -> Option<R> {
        let pending = self.get_mut(unit)?;
        let result = step(pending);
        if pending.is_reclaimable() {
            self.units.remove(unit.unit());
        }
        Some(result)
    }

    fn get(&self, unit: UnitAddress) -> Option<&PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units.get(unit.unit())
    }

    fn get_mut(&mut self, unit: UnitAddress) -> Option<&mut PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units.get_mut(unit.unit())
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }
}
