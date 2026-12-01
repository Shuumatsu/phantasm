use smallvec::SmallVec;

use super::split::Split;
use crate::engine::site::clock::Clock;
use crate::engine::site::message::{Decision, Grant, Request, Verdict};
use crate::engine::vocabulary::operation::{BorrowedOperation, OwnedOutcomes};
use crate::engine::vocabulary::unit::Operations;
use crate::runtime::cores::CoreId;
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

impl AdmissionRound {
    pub(super) fn new(split: Split, key: SortKey, operations: &Operations<'_>) -> (Self, Requests) {
        let part_count = split.shards().len();
        let requests = (0..part_count)
            .map(|index| {
                let operations = split
                    .part(operations, index)
                    .map(BorrowedOperation::into_owned)
                    .collect();
                (split.shards()[index], Request::Admit { key, operations })
            })
            .collect();
        let admissions = (0..part_count).map(|_| PartAdmission::Admitting).collect();
        (
            Self {
                split,
                proposal: key,
                key,
                stage: RoundStage::Anchoring {
                    missing: part_count,
                },
                admissions,
            },
            requests,
        )
    }

    pub(super) fn ungranted(&self) -> usize {
        self.admissions
            .iter()
            .filter(|admission| !matches!(admission, PartAdmission::Granted(_)))
            .count()
    }

    pub(super) fn decide(
        &mut self,
        from: CoreId,
        verdict: Verdict,
        clock: &mut Clock,
        requests: &mut Requests,
    ) -> bool {
        clock.observe(verdict.watermark);
        clock.observe(verdict.key);
        let index = position(&self.split, from);
        match (&mut self.stage, &self.admissions[index]) {
            (RoundStage::Anchoring { missing }, PartAdmission::Admitting) => {
                debug_assert!(verdict.key >= self.proposal, "分片锚定的排序键不小于提案键");
                if verdict.key > self.key {
                    self.key = verdict.key;
                }
                self.admissions[index] = PartAdmission::Anchored {
                    key: verdict.key,
                    decision: verdict.decision,
                };
                *missing -= 1;
                if *missing == 0 {
                    return self.converge(requests);
                }
                false
            }
            (RoundStage::Converged, &PartAdmission::Advancing { registration }) => {
                debug_assert_eq!(verdict.key, self.key, "前移后的排序键等于收敛键");
                self.admissions[index] = match verdict.decision {
                    Decision::Granted(grant) => {
                        debug_assert_eq!(grant.registration, registration);
                        PartAdmission::Granted(grant)
                    }
                    Decision::Queued(id) => {
                        debug_assert_eq!(id, registration);
                        PartAdmission::Queued { registration }
                    }
                };
                false
            }
            _ => unreachable!("裁决只交给在等它的部分"),
        }
    }

    fn converge(&mut self, requests: &mut Requests) -> bool {
        self.stage = RoundStage::Converged;
        let target = self.key;
        let mut realigned = false;
        for index in 0..self.admissions.len() {
            let slot = std::mem::replace(&mut self.admissions[index], PartAdmission::Admitting);
            let PartAdmission::Anchored { key, decision } = slot else {
                unreachable!("收敛时刻各部分都已锚定")
            };
            if key == target {
                self.admissions[index] = match decision {
                    Decision::Granted(grant) => PartAdmission::Granted(grant),
                    Decision::Queued(registration) => PartAdmission::Queued { registration },
                };
            } else {
                debug_assert!(key < target, "收敛键是各部分锚定键的最大值");
                realigned = true;
                let registration = match decision {
                    Decision::Granted(grant) => grant.registration,
                    Decision::Queued(registration) => registration,
                };
                requests.push((
                    self.split.shards()[index],
                    Request::Advance {
                        registration,
                        key: target,
                    },
                ));
                self.admissions[index] = PartAdmission::Advancing { registration };
            }
        }
        realigned
    }

    pub(super) fn grant(&mut self, from: CoreId, grant: Grant) {
        let index = position(&self.split, from);
        match &mut self.admissions[index] {
            PartAdmission::Anchored {
                key,
                decision: decision @ Decision::Queued(_),
            } if *key == grant.key => {
                *decision = Decision::Granted(grant);
            }
            PartAdmission::Queued { registration }
                if *registration == grant.registration && grant.key == self.key =>
            {
                self.admissions[index] = PartAdmission::Granted(grant);
            }
            PartAdmission::Advancing { registration }
                if *registration == grant.registration && grant.key < self.key => {}
            _ => unreachable!("授予只交给对应的排队登记"),
        }
    }

    pub(super) fn lock(self, requests: &mut Requests) -> Gathering {
        debug_assert!(matches!(self.stage, RoundStage::Converged));
        let Self {
            split, admissions, ..
        } = self;
        let outcomes = split
            .shards()
            .iter()
            .zip(admissions)
            .map(|(&shard, admission)| {
                let PartAdmission::Granted(Grant {
                    registration,
                    reads,
                    ..
                }) = admission
                else {
                    unreachable!("锁点上各部分都已获得授予")
                };
                let request = match reads {
                    Some(_) => Request::Depart(registration),
                    None => Request::Proceed(registration),
                };
                requests.push((shard, request));
                reads
            })
            .collect();
        Gathering { split, outcomes }
    }
}
