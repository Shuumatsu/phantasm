//! 单元按部分号组织的状态，部分号由 [`Split`] 给出：`Gathering` 汇集各部分的结果，
//! `AdmissionRound` 是锁点之前的一轮准入，`PartAdmission` 是其中一个部分的准入。轮次不发消息：
//! 要发出的请求压进 `Requests`，由协调者随它走的一步交回站点。

use smallvec::SmallVec;

use super::split::Split;
use crate::engine::operation::{BorrowedOperation, OwnedOutcomes};
use crate::engine::site::clock::Clock;
use crate::engine::site::message::{OwnedOperations, Request, Verdict};
use crate::engine::unit::Operations;
use crate::runtime::cores::CoreId;
use crate::vll::{RegistrationId, SortKey};

/// 拆分的方式与已收到的各部分结果。
pub(super) struct Gathering {
    split: Split,
    /// 各部分的结果，按部分号；`None` 表示那个部分的结果未到。
    outcomes: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

/// 锁点之前的多 shard 单元：本轮的排序键与各部分的准入。
pub(super) struct AdmissionRound {
    split: Split,
    /// 本轮的排序键，只增不减。
    key: SortKey,
    /// 各部分的准入，按部分号。
    parts: SmallVec<[PartAdmission; 2]>,
}

/// 一个部分的准入。部分至多有一个裁决未到的请求。
enum PartAdmission {
    /// 带着 `key` 的 `Admit` 或 `Readmit` 已经发出，裁决未到；`key` 小于本轮的排序键时过时。
    Requested { key: SortKey },
    /// 登记以本轮的排序键排队，等 `Granted`。
    Waiting { registration: RegistrationId },
    /// 登记以本轮的排序键获得授予；只读的部分带着授予时读到的结果。
    Granted {
        registration: RegistrationId,
        reads: Option<OwnedOutcomes>,
    },
}

pub(super) type Requests = SmallVec<[(CoreId, Request); 2]>;

impl Gathering {
    /// 各部分的结果都还没到。
    pub(super) fn new(split: Split) -> Self {
        let outcomes = split.shards().iter().map(|_| None).collect();
        Self { split, outcomes }
    }

    /// `shard` 上那个部分的结果。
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

    /// 取走到齐的各部分结果，按调用顺序排好。
    pub(super) fn reassemble(&mut self) -> OwnedOutcomes {
        self.split.reassemble(
            self.outcomes
                .drain(..)
                .map(|outcomes| outcomes.expect("各部分的结果都已到齐")),
        )
    }
}

/// `shard` 上那个部分的部分号。
fn position(split: &Split, shard: CoreId) -> usize {
    split
        .shards()
        .iter()
        .position(|&known| known == shard)
        .expect("报告只来自单元涉及的 shard")
}

impl AdmissionRound {
    /// 各部分以 `key` 准入：交回发往各部分的 `Admit`，带着部分的操作拷贝。
    pub(super) fn new(split: Split, key: SortKey, operations: &Operations<'_>) -> (Self, Requests) {
        let requests = (0..split.shards().len())
            .map(|index| {
                let operations = split
                    .part(operations, index)
                    .map(BorrowedOperation::into_owned)
                    .collect();
                (split.shards()[index], Request::Admit { key, operations })
            })
            .collect();
        let parts = split
            .shards()
            .iter()
            .map(|_| PartAdmission::Requested { key })
            .collect();
        (Self { split, key, parts }, requests)
    }

    /// 还没获得授予的部分数。各部分都获得授予时随即越过锁点，所以准入中的单元总有待回复。
    pub(super) fn ungranted(&self) -> usize {
        self.parts
            .iter()
            .filter(|part| !matches!(part, PartAdmission::Granted { .. }))
            .count()
    }

    /// `from` 上那个部分的裁决。
    pub(super) fn decide(
        &mut self,
        from: CoreId,
        verdict: Verdict,
        clock: &mut Clock,
        requests: &mut Requests,
    ) {
        let index = position(&self.split, from);
        let PartAdmission::Requested { key } = self.parts[index] else {
            unreachable!("裁决只交给在等它的部分")
        };
        let outdated = key < self.key;
        match verdict {
            Verdict::Granted {
                registration,
                reads,
            } if !outdated => {
                self.parts[index] = PartAdmission::Granted {
                    registration,
                    reads,
                }
            }
            Verdict::Waiting(registration) if !outdated => {
                self.parts[index] = PartAdmission::Waiting { registration };
            }
            // 过时的登记以本轮的排序键重新准入。
            Verdict::Granted { registration, .. } | Verdict::Waiting(registration) => {
                self.request(index, requests, |key| Request::Readmit {
                    registration,
                    key,
                });
            }
            Verdict::Rejected {
                conflict,
                operations,
            } => {
                clock.observe(conflict);
                if conflict > self.key {
                    self.restart(index, operations, clock, requests);
                } else {
                    assert!(outdated, "拒绝来自排序键更大的已授予登记");
                    // 冲突的登记排在本轮之前：以本轮的排序键重新准入，至多排队。
                    self.request(index, requests, |key| Request::Admit { key, operations });
                }
            }
        }
    }

    /// `from` 上那个部分排队的登记获得授予。
    pub(super) fn grant(
        &mut self,
        from: CoreId,
        registration: RegistrationId,
        reads: Option<OwnedOutcomes>,
    ) {
        let index = position(&self.split, from);
        match self.parts[index] {
            PartAdmission::Waiting {
                registration: waiting,
            } if waiting == registration => {
                self.parts[index] = PartAdmission::Granted {
                    registration,
                    reads,
                };
            }
            // 被 `Readmit` 取代的登记的授予：同一条通道上先于那次 `Readmit` 的裁决到达，丢弃。
            PartAdmission::Requested { .. } => {}
            PartAdmission::Waiting { .. } | PartAdmission::Granted { .. } => {
                unreachable!("授予只交给在排队的登记")
            }
        }
    }

    /// 新一轮：取比此前见过的都大的排序键。遭到拒绝的部分重新 `Admit`；已登记的部分 `Readmit`，
    /// 授予时读到的结果作废；裁决未到的部分不动，它的裁决到达时已经过时。
    fn restart(
        &mut self,
        rejected: usize,
        operations: OwnedOperations,
        clock: &mut Clock,
        requests: &mut Requests,
    ) {
        self.key = clock.next();
        self.request(rejected, requests, |key| Request::Admit { key, operations });
        for index in 0..self.parts.len() {
            if let PartAdmission::Waiting { registration }
            | PartAdmission::Granted { registration, .. } = self.parts[index]
            {
                self.request(index, requests, |key| Request::Readmit {
                    registration,
                    key,
                });
            }
        }
    }

    /// 给第 `index` 个部分发出带着本轮排序键的请求。
    fn request(
        &mut self,
        index: usize,
        requests: &mut Requests,
        request: impl FnOnce(SortKey) -> Request,
    ) {
        let key = self.key;
        requests.push((self.split.shards()[index], request(key)));
        self.parts[index] = PartAdmission::Requested { key };
    }

    /// 锁点：各部分都已获得授予。只读的部分单向 `Depart`，结果已随授予带回；含写的部分
    /// `Proceed`，等它的 `Executed`。
    pub(super) fn lock(self, requests: &mut Requests) -> Gathering {
        let Self { split, parts, .. } = self;
        let outcomes = split
            .shards()
            .iter()
            .zip(parts)
            .map(|(&shard, part)| {
                let PartAdmission::Granted {
                    registration,
                    reads,
                } = part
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
