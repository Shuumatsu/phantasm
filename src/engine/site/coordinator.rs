use std::task::Waker;

use bytes::Bytes;
use slab::Slab;
use smallvec::SmallVec;

use super::address::UnitAddress;
use crate::engine::operation::OwnedOutcomes;
use crate::engine::routing::Split;
use crate::engine::shard::{PopReply, WaiterId};
use crate::runtime::cores::CoreId;

/// 本核协调、没有当场完成的单元，每个单元一个待定单元。句柄取走结果或析构之后待定单元脱离
/// 句柄，待回复到齐后回收。
pub(super) struct Coordinator {
    here: CoreId,
    units: Slab<PendingUnit>,
    next_generation: u32,
}

pub(super) struct PendingUnit {
    generation: u32,
    /// 句柄还等着结果：结果交给它，否则丢弃。
    pub(super) held: bool,
    /// 还会到达的 `Executed`、`Pop` 与取消回复的条数。`HandedOff` 不计入：它到达时单元还是远端
    /// shard 上的等待者，句柄还在，或者已经发出 `Cancel`，取消的回复在同一条通道上排在它之后。
    pub(super) awaiting: u32,
    /// 句柄最近一次轮询留下的 waker。
    pub(super) waker: Option<Waker>,
    pub(super) phase: Phase,
}

pub(super) enum Phase {
    /// 本核 shard 上的等待者：取消与交接都在一步之内完成。
    LocalWaiter(WaiterId),
    /// `PopOrWait` 已发往远端 shard，等它的 `Pop`：弹出的结果，或者入队的等待者的编号。
    /// `cancel_requested` 是取消意图，编号到达时发出 `Cancel`。
    PopRequested {
        shard: CoreId,
        cancel_requested: bool,
    },
    /// 远端 shard 上的等待者；`cancel_sent` 表示 `Cancel` 已经发出，等它的回复。
    RemoteWaiter {
        shard: CoreId,
        id: WaiterId,
        cancel_sent: bool,
    },
    /// 有操作落在别的 shard 上的单元等各部分的 `Executed`。
    Gathering(Gathering),
    /// 结果已定，等句柄取走。
    Ready(OwnedOutcomes),
    /// 结果已取走或丢弃，只等待回复。
    Settled,
}

/// 有操作落在别的 shard 上的单元：拆分的方式与已收到的各部分结果。
pub(super) struct Gathering {
    split: Split,
    /// 各部分的结果，按部分号；`None` 表示那个部分的结果未到。
    outcomes: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

/// 参与者发给协调者的报告。
pub(super) enum Report {
    /// 一个部分各操作的结果，按调用顺序。
    Executed(OwnedOutcomes),
    /// 阻塞弹出当场弹出了元素、键不是列表，或者入队了等待者。
    Pop(PopReply),
    /// 等待者已取消。
    Cancelled,
    /// 等待者已由交接结束，那次交接的 `HandedOff` 在同一条通道上先到。
    AlreadyHandedOff,
    /// 交接给等待者的元素。
    HandedOff(Bytes),
}

impl Gathering {
    /// 各部分的结果都还没到。
    pub(super) fn new(split: Split) -> Self {
        let outcomes = split.shards().iter().map(|_| None).collect();
        Self { split, outcomes }
    }

    /// 一个部分的结果：本核的部分在提交时执行，远端的部分随 `Executed` 回来。
    pub(super) fn fill(&mut self, shard: CoreId, outcomes: OwnedOutcomes) {
        let part = self
            .split
            .shards()
            .iter()
            .position(|&known| known == shard)
            .expect("结果只来自单元涉及的 shard");
        let slot = &mut self.outcomes[part];
        debug_assert!(slot.is_none(), "每个部分的结果恰好到一次");
        *slot = Some(outcomes);
    }

    /// 各部分的结果到齐之后按调用顺序排好。
    pub(super) fn reassemble(self) -> OwnedOutcomes {
        self.split.reassemble(
            self.outcomes
                .into_iter()
                .map(|outcomes| outcomes.expect("各部分的结果都已到齐")),
        )
    }
}

impl PendingUnit {
    /// 句柄不再等结果，也没有待回复。
    pub(super) fn is_reclaimable(&self) -> bool {
        !self.held && self.awaiting == 0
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

    /// 下一次 [`Self::insert`] 给出的地址。
    pub(super) fn vacant_address(&self) -> UnitAddress {
        UnitAddress::new(
            self.here,
            u32::try_from(self.units.vacant_key()).expect("待定单元数超出 u32"),
            self.next_generation,
        )
    }

    /// 插入句柄持有的待定单元；`awaiting` 是 [`PendingUnit::awaiting`] 的初值。
    pub(super) fn insert(&mut self, awaiting: u32, phase: Phase) -> UnitAddress {
        let unit = self.vacant_address();
        self.units.insert(PendingUnit {
            generation: unit.generation(),
            held: true,
            awaiting,
            waker: None,
            phase,
        });
        self.next_generation = self.next_generation.wrapping_add(1);
        unit
    }

    /// 槽位空着或已被别的待定单元复用时返回 `None`。
    pub(super) fn get(&self, unit: UnitAddress) -> Option<&PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    pub(super) fn get_mut(&mut self, unit: UnitAddress) -> Option<&mut PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get_mut(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    /// 参与者发给待定单元的报告。待回复到齐之前待定单元不会回收，所以地址总是匹配；不匹配的
    /// 迟到报告直接丢弃。
    pub(super) fn addressed(&mut self, unit: UnitAddress) -> Option<&mut PendingUnit> {
        let pending = self.get_mut(unit);
        debug_assert!(pending.is_some(), "待回复到齐之前待定单元不会回收");
        pending
    }

    pub(super) fn remove(&mut self, unit: UnitAddress) -> PendingUnit {
        let pending = self.units.remove(unit.slot() as usize);
        debug_assert_eq!(
            pending.generation,
            unit.generation(),
            "移除的必须是地址所指的待定单元"
        );
        pending
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }
}
