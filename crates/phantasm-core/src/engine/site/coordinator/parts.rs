use phantasm_cores::CoreId;
use smallvec::SmallVec;

use super::split::Split;
use crate::engine::site::clock::Clock;
use crate::engine::site::message::{Decision, Grant, Request, Verdict};
use crate::engine::vocabulary::operation::{BorrowedOperation, OwnedOutcomes};
use crate::engine::vocabulary::unit::Operations;
use crate::vll::{RegistrationId, SortKey};

pub(super) struct Gathering {
    split: Split,
    outcomes: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

pub(super) struct AdmissionRound {
    split: Split,
    proposal: SortKey,
    key: SortKey,
    stage: RoundStage,
    admissions: SmallVec<[PartAdmission; 2]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RoundStage {
    Anchoring { missing: usize },
    Converged,
}

enum PartAdmission {
    Admitting,
    Anchored { key: SortKey, decision: Decision },
    Advancing { registration: RegistrationId },
    Queued { registration: RegistrationId },
    Granted(Grant),
}

pub(super) type Requests = SmallVec<[(CoreId, Request); 2]>;

impl Gathering {
    pub(super) fn new(split: Split) -> Self {
        let outcomes = split.shards().iter().map(|_| None).collect();
        Self { split, outcomes }
    }

    pub(super) fn fill(&mut self, shard: CoreId, outcomes: OwnedOutcomes) {
        let slot = &mut self.outcomes[position(&self.split, shard)];
        debug_assert!(slot.is_none(), "每个部分的结果恰好到一次");
        *slot = Some(outcomes);
    }

    pub(super) fn missing(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcomes| outcomes.is_none())
            .count()
    }

    pub(super) fn reassemble(&mut self) -> OwnedOutcomes {
        self.split.reassemble(
            self.outcomes
                .drain(..)
                .map(|outcomes| outcomes.expect("各部分的结果都已到齐")),
        )
    }
}

fn position(split: &Split, shard: CoreId) -> usize {
    split
        .shards()
        .iter()
        .position(|&known| known == shard)
        .expect("报告只来自单元涉及的 shard")
}
