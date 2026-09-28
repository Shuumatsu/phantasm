mod access;
mod occupancy;
#[cfg(test)]
mod tests;
mod view;

use std::cmp::Ordering;

use phantasm_slots::{Linked, List, Slots, Ticket};

use access::Buckets;
pub use access::{AccessIndices, MAX_BUCKET_BITS, Mode};
use occupancy::{Occupancy, Scratch};
pub use view::{Entry, Occupied, bucket};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SortKey(u64);

impl SortKey {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistrationId(Ticket);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admitted {
    pub id: RegistrationId,
    pub key: SortKey,
    pub granted: bool,
}

#[must_use = "原位置让出授予的新队首只随这次前移交回一次"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Advanced {
    pub granted: bool,
    pub unblocked: Option<RegistrationId>,
}

#[must_use = "新队首的授予只随这次离开交回一次"]
#[derive(Debug)]
pub struct Departed<P> {
    pub key: SortKey,
    pub payload: P,
    pub granted: Option<RegistrationId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("登记编号不指向在途的登记")]
pub struct NotOutstanding;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct VllSnapshot {
    pub in_flight: usize,
    pub queued: usize,
    pub admitted_granted: u64,
    pub admitted_queued: u64,
    pub anchored: u64,
    pub advanced: u64,
    pub sweeps: u64,
    pub sweep_scanned: u64,
    pub sweep_granted: u64,
    pub sweep_budget_exhausted: u64,
    pub sweep_max_scanned: u64,
}

#[derive(Default, Clone, Copy)]
struct VllCounters {
    admitted_granted: u64,
    admitted_queued: u64,
    anchored: u64,
    advanced: u64,
    sweeps: u64,
    sweep_scanned: u64,
    sweep_granted: u64,
    sweep_budget_exhausted: u64,
    sweep_max_scanned: u64,
}

pub struct Vll<P> {
    buckets: Buckets,
    registrations: Slots<Linked<Registration<P>>>,
    order: List,
    occupancy: Occupancy,
    scratch: Scratch,
    queued: usize,
    departed_since_sweep: bool,
    suspended_sweep: Option<SuspendedSweep>,
    counters: VllCounters,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SuspendedSweep {
    cursor: Ticket,
    cursor_key: SortKey,
    blocked_before: usize,
}

enum Resumption {
    FromHead,
    Nowhere,
    From(SuspendedSweep),
}

const CURSOR_IS_OUTSTANDING: &str = "挂起的扫描停在在途的登记上";

struct Registration<P> {
    key: SortKey,
    access: AccessIndices,
    phase: Phase,
    payload: P,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Queued,
    Granted,
}

#[derive(Clone, Copy)]
enum Leave {
    Departure,
    Relocation,
}

fn grant<P>(registration: &mut Registration<P>, queued: &mut usize) {
    debug_assert_eq!(registration.phase, Phase::Queued);
    registration.phase = Phase::Granted;
    *queued -= 1;
}

impl<P> Vll<P> {
    pub fn new(bucket_bits: u32) -> Self {
        let buckets = Buckets::new(bucket_bits);
        Self {
            buckets,
            registrations: Slots::new(),
            order: List::default(),
            occupancy: Occupancy::new(buckets.index_count()),
            scratch: Scratch::new(buckets.index_count()),
            queued: 0,
            departed_since_sweep: false,
            suspended_sweep: None,
            counters: VllCounters::default(),
        }
    }

    pub fn snapshot(&self) -> VllSnapshot {
        VllSnapshot {
            in_flight: self.registrations.len(),
            queued: self.queued,
            admitted_granted: self.counters.admitted_granted,
            admitted_queued: self.counters.admitted_queued,
            anchored: self.counters.anchored,
            advanced: self.counters.advanced,
            sweeps: self.counters.sweeps,
            sweep_scanned: self.counters.sweep_scanned,
            sweep_granted: self.counters.sweep_granted,
            sweep_budget_exhausted: self.counters.sweep_budget_exhausted,
            sweep_max_scanned: self.counters.sweep_max_scanned,
        }
    }

    pub fn access(&self, accesses: impl IntoIterator<Item = (u64, Mode)>) -> AccessIndices {
        AccessIndices::from_indices(
            accesses
                .into_iter()
                .map(|(hash, mode)| self.buckets.index(hash, mode)),
        )
    }

    pub fn grants_at_tail(&self, access: &AccessIndices) -> bool {
        !self.occupancy.conflicts(access)
    }

    pub fn admit(
        &mut self,
        proposal: SortKey,
        access: AccessIndices,
        payload: P,
        anchor_at_tail: impl FnOnce() -> SortKey,
    ) -> Admitted {
        let mut successor = None;
        let mut suffix_granted_conflict = false;
        for (ticket, later) in self.order.iter_rev(&self.registrations) {
            if later.key <= proposal {
                debug_assert_ne!(later.key, proposal, "在途登记的排序键互不相同");
                break;
            }
            if later.phase == Phase::Granted && later.access.conflicts(&access) {
                suffix_granted_conflict = true;
                break;
            }
            successor = Some(ticket);
        }

        let (key, insert_before, phase) = if suffix_granted_conflict {
            let tail_key = anchor_at_tail();
            debug_assert!(
                self.order
                    .iter_rev(&self.registrations)
                    .next()
                    .is_none_or(|(_, tail)| tail.key < tail_key),
                "顺延锚定的排序键大于队尾"
            );
            self.counters.anchored += 1;
            self.counters.admitted_queued += 1;
            (tail_key, None, Phase::Queued)
        } else {
            let phase = if self.conflicts_before(successor, &access, None) {
                self.counters.admitted_queued += 1;
                Phase::Queued
            } else {
                self.counters.admitted_granted += 1;
                Phase::Granted
            };
            (proposal, successor, phase)
        };

        if let Some(suspended) = &mut self.suspended_sweep
            && key < suspended.cursor_key
        {
            self.scratch.mark(&access);
            suspended.blocked_before += usize::from(phase == Phase::Queued);
        }
        self.occupancy.occupy(&access);
        self.queued += usize::from(phase == Phase::Queued);
        let registration = Registration {
            key,
            access,
            phase,
            payload,
        };
        let ticket = self
            .order
            .insert_before(&mut self.registrations, insert_before, registration);
        Admitted {
            id: RegistrationId(ticket),
            key,
            granted: phase == Phase::Granted,
        }
    }

    pub fn advance(
        &mut self,
        id: RegistrationId,
        key: SortKey,
    ) -> Result<Advanced, NotOutstanding> {
        let (old_key, old_phase, access) = {
            let current = &self.registrations.get(id.0).ok_or(NotOutstanding)?.value;
            assert!(
                current.key < key,
                "前移的目标排序键 {key:?} 必须大于当前排序键 {:?}",
                current.key
            );
            (current.key, current.phase, current.access.clone())
        };
        let resumption = self.resumption_after(old_key, Leave::Relocation);

        let mut successor = None;
        for (ticket, later) in self.order.iter_rev(&self.registrations) {
            if later.key <= key {
                debug_assert!(
                    ticket == id.0 || later.key != key,
                    "在途登记的排序键互不相同"
                );
                break;
            }
            debug_assert!(
                later.phase != Phase::Granted || !later.access.conflicts(&access),
                "守卫区间 ({old_key:?}, {key:?}] 内不存在冲突的已授予登记"
            );
            successor = Some(ticket);
        }

        let new_phase = if self.conflicts_before(successor, &access, Some(&access)) {
            Phase::Queued
        } else {
            Phase::Granted
        };

        if old_phase == Phase::Queued && new_phase == Phase::Granted {
            self.queued -= 1;
        } else if old_phase == Phase::Granted && new_phase == Phase::Queued {
            self.queued += 1;
        }

        let moved = self
            .order
            .relocate_before(&mut self.registrations, id.0, successor)
            .expect("登记仍在途");
        moved.key = key;
        moved.phase = new_phase;

        let mut unblocked = self.grant_queued_head();
        let granted = self
            .registrations
            .get(id.0)
            .expect("登记仍在途")
            .value
            .phase
            == Phase::Granted;
        if unblocked == Some(id) {
            unblocked = None;
        }
        self.settle_sweep_after_leave(resumption);
        self.counters.advanced += 1;

        Ok(Advanced { granted, unblocked })
    }

    fn conflicts_before(
        &self,
        successor: Option<Ticket>,
        access: &AccessIndices,
        self_in_prefix: Option<&AccessIndices>,
    ) -> bool {
        access.iter().any(|index| {
            let total = self.occupancy.contention(index);
            if total == 0 {
                return false;
            }
            let own =
                usize::from(self_in_prefix.is_some_and(|own| own.conflicts_with_index(index)));
            let suffix = self
                .registrations
                .iter_from(successor)
                .filter(|(_, later)| later.access.conflicts_with_index(index))
                .count();
            total > own + suffix
        })
    }

    pub fn depart(&mut self, id: RegistrationId) -> Result<Departed<P>, NotOutstanding> {
        let leaving = self
            .registrations
            .get(id.0)
            .ok_or(NotOutstanding)?
            .value
            .key;
        let resumption = self.resumption_after(leaving, Leave::Departure);
        let Registration {
            key,
            access,
            phase,
            payload,
        } = self
            .order
            .remove(&mut self.registrations, id.0)
            .expect("登记仍在途");
        self.occupancy.release(&access);
        if phase == Phase::Queued {
            self.queued -= 1;
        }
        let granted = self.grant_queued_head();
        self.settle_sweep_after_leave(resumption);
        Ok(Departed {
            key,
            payload,
            granted,
        })
    }

    fn grant_queued_head(&mut self) -> Option<RegistrationId> {
        let ticket = self.order.head(&self.registrations)?;
        let head = &mut self.registrations.get_mut(ticket).expect("队首在途").value;
        if head.phase == Phase::Granted {
            return None;
        }
        grant(head, &mut self.queued);
        Some(RegistrationId(ticket))
    }

    fn resumption_after(&mut self, leaving: SortKey, leave: Leave) -> Resumption {
        let Some(suspended) = self.suspended_sweep.take() else {
            return Resumption::FromHead;
        };
        match (leaving.cmp(&suspended.cursor_key), leave) {
            (Ordering::Greater, _) => Resumption::From(suspended),
            (Ordering::Equal, Leave::Departure) => {
                match self.registrations.next(suspended.cursor) {
                    Some(cursor) => Resumption::From(SuspendedSweep {
                        cursor,
                        cursor_key: self.key_of(cursor),
                        blocked_before: suspended.blocked_before,
                    }),
                    None => Resumption::Nowhere,
                }
            }
            (Ordering::Equal, Leave::Relocation) | (Ordering::Less, _) => Resumption::FromHead,
        }
    }

    fn settle_sweep_after_leave(&mut self, resumption: Resumption) {
        (self.suspended_sweep, self.departed_since_sweep) = match resumption {
            Resumption::From(suspended) if self.queued > suspended.blocked_before => {
                (Some(suspended), true)
            }
            Resumption::From(_) | Resumption::Nowhere => (None, false),
            Resumption::FromHead => (None, self.queued > 0),
        };
        if self.suspended_sweep.is_none() {
            self.scratch.reset();
        }
    }

    fn key_of(&self, cursor: Ticket) -> SortKey {
        self.registrations
            .get(cursor)
            .expect(CURSOR_IS_OUTSTANDING)
            .value
            .key
    }
}
