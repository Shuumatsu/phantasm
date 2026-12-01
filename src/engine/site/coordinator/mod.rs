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

pub(super) struct Coordinator {
    here: CoreId,
    units: Slots<PendingUnit>,
    units_local_contended: u64,
    units_remote_single_shard: u64,
    units_multi_shard: u64,
    realignments: u64,
}

#[derive(Clone, Copy)]
pub(super) struct CoordinatorSnapshot {
    pub(super) pending_units: usize,
    pub(super) units_local_contended: u64,
    pub(super) units_remote_single_shard: u64,
    pub(super) units_multi_shard: u64,
    pub(super) realignments: u64,
}

struct PendingUnit {
    attachment: Attachment,
    phase: Phase,
}

enum Attachment {
    Attached(WakerSlot),
    Detached,
}

enum Phase {
    Gathering(Gathering),
    Admitting(AdmissionRound),
    PopFrontOrWait {
        shard: CoreId,
        cancel_requested: bool,
    },
    Waiter {
        shard: CoreId,
        id: WaiterId,
        cancel_sent: bool,
    },
    Ready(OwnedOutcomes),
}

#[must_use = "waker 要在借用之外处理，请求要由站点发出"]
#[derive(Default)]
pub(super) struct Effects {
    pub(super) wakers: DeferredWakers,
    pub(super) requests: Requests,
}

impl Effects {
    fn requesting(requests: impl IntoIterator<Item = (CoreId, Request)>) -> Self {
        Self {
            wakers: DeferredWakers::default(),
            requests: requests.into_iter().collect(),
        }
    }
}

impl PendingUnit {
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
        let mut realigned = false;
        match (&mut self.phase, report) {
            (Phase::Gathering(gathering), Report::Executed(outcomes)) => {
                gathering.fill(from, outcomes);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut effects.wakers);
                }
            }
            (Phase::Admitting(round), Report::Verdict(verdict)) => {
                realigned = round.decide(from, verdict, clock, &mut effects.requests);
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
        (effects, realigned)
    }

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

    fn abandon(&mut self) -> Effects {
        let mut effects = Effects::default();
        self.detach(&mut effects.wakers);
        effects.requests.extend(self.cancel_wait());
        effects
    }

    fn settle(&mut self, outcomes: OwnedOutcomes, wakers: &mut DeferredWakers) {
        self.phase = Phase::Ready(outcomes);
        self.wake(wakers);
    }

    fn wake(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(slot) = &mut self.attachment {
            slot.wake(wakers);
        }
    }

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
            realignments: 0,
        }
    }

    pub(super) fn snapshot(&self) -> CoordinatorSnapshot {
        CoordinatorSnapshot {
            pending_units: self.units.len(),
            units_local_contended: self.units_local_contended,
            units_remote_single_shard: self.units_remote_single_shard,
            units_multi_shard: self.units_multi_shard,
            realignments: self.realignments,
        }
    }

    pub(super) fn insert_unit(
        &mut self,
        operations: &Operations<'_>,
        cores: usize,
        clock: &mut Clock,
        observer: &Observer,
    ) -> (UnitAddress, Effects) {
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

    fn insert(&mut self, phase: Phase, observer: &Observer) -> UnitAddress {
        let ticket = self.units.insert(PendingUnit {
            attachment: Attachment::Attached(WakerSlot::default()),
            phase,
        });
        let unit = UnitAddress::new(self.here, ticket);
        observer.pending(unit);
        unit
    }

    pub(super) fn accept(
        &mut self,
        from: CoreId,
        unit: UnitAddress,
        report: Report,
        clock: &mut Clock,
    ) -> Effects {
        let (effects, realigned) = self
            .transition(unit, |pending| pending.accept(from, report, clock))
            .expect("待回复到齐之前待定单元不会回收");
        if realigned {
            self.realignments += 1;
        }
        effects
    }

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

    pub(super) fn cancel_wait(&mut self, unit: UnitAddress) -> Effects {
        self.transition(unit, |pending| Effects::requesting(pending.cancel_wait()))
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    pub(super) fn abandon(&mut self, unit: UnitAddress) -> Effects {
        self.transition(unit, PendingUnit::abandon)
            .expect(UNIT_OUTLIVES_HANDLE)
    }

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
