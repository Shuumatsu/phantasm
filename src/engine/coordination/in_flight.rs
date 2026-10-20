use std::task::Waker;

use slab::Slab;
use smallvec::SmallVec;

use super::pieces::Pieces;
use crate::engine::operation::OwnedOutcomes;
use crate::engine::shard::WaitId;
use crate::runtime::cores::CoreId;

/// 在途表条目的地址：条目所在的核与核内的槽位。槽位会复用，代数随每次占用递增。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::engine) struct EntryAddress {
    core: CoreId,
    slot: u32,
    generation: u32,
}

impl EntryAddress {
    /// 条目所在的核，也就是单元的协调者。
    pub(super) fn core(self) -> CoreId {
        self.core
    }
}

/// 本核正在协调、没有当场完成的单元，每个单元一个条目。句柄取走结局或析构之后条目转为无主，
/// 预期的消息到齐后回收。
pub(super) struct InFlight {
    core: CoreId,
    entries: Slab<Entry>,
    next_generation: u32,
}

pub(super) struct Entry {
    generation: u32,
    /// 句柄还等着结局：结局交给它，否则丢弃。
    pub(super) held: bool,
    /// 还会到达的 `Granted` 与撤销回复的条数。`Delivery` 不计入：它到达时条目还是远端 shard 上
    /// 的等待者，句柄还在，或者已经发出 `Revoke`，撤销的回复在同一条通道上排在它之后。
    pub(super) awaiting: u32,
    /// 句柄最近一次轮询留下的 waker。
    pub(super) waker: Option<Waker>,
    pub(super) state: EntryState,
}

pub(super) enum EntryState {
    /// 本核 shard 上的等待者：撤销与交接都在一步之内完成。
    LocalWaiter(WaitId),
    /// 阻塞弹出的 `Admit` 已发往远端 shard，等它的 `Granted`：弹出的结果，或者加入的等待者的
    /// 编号。`revoke` 是撤销意图，编号到达时发出 `Revoke`。
    PopAdmitting { shard: CoreId, revoke: bool },
    /// 远端 shard 上的等待者；`revoke_sent` 表示 `Revoke` 已经发出，等它的回复。
    RemoteWaiter {
        shard: CoreId,
        id: WaitId,
        revoke_sent: bool,
    },
    /// 有操作落在别的 shard 上的单元等各片的 `Granted`。
    Gathering(Gathering),
    /// 结局已定，等句柄取走。
    Complete(OwnedOutcomes),
    /// 结果已取走或丢弃，只等预期的消息。
    Settled,
}

/// 有操作落在别的 shard 上的单元：各片的分法与已收到的各片结果。
pub(super) struct Gathering {
    pieces: Pieces,
    /// 各片的结果，按片号；`None` 表示那一片的结果未到。
    results: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

impl Gathering {
    /// 各片的结果都还没到。
    pub(super) fn new(pieces: Pieces) -> Self {
        let results = pieces.shards().iter().map(|_| None).collect();
        Self { pieces, results }
    }

    /// 一片的结果：本核的片在离开时执行，远端的片随 `Granted` 回来。
    pub(super) fn fill(&mut self, shard: CoreId, outcomes: OwnedOutcomes) {
        let piece = self
            .pieces
            .shards()
            .iter()
            .position(|&known| known == shard)
            .expect("结果只来自单元涉及的 shard");
        let slot = &mut self.results[piece];
        debug_assert!(slot.is_none(), "每片的结果恰好到一次");
        *slot = Some(outcomes);
    }

    /// 各片的结果到齐之后按调用顺序排好。
    pub(super) fn assemble(self) -> OwnedOutcomes {
        self.pieces.assemble(
            self.results
                .into_iter()
                .map(|outcomes| outcomes.expect("各片的结果都已到齐")),
        )
    }
}

impl Entry {
    /// 句柄不再等结局，也没有预期的消息。
    pub(super) fn is_finished(&self) -> bool {
        !self.held && self.awaiting == 0
    }
}

impl InFlight {
    pub(super) fn new(core: CoreId) -> Self {
        Self {
            core,
            entries: Slab::new(),
            next_generation: 0,
        }
    }

    pub(super) fn core(&self) -> CoreId {
        self.core
    }

    /// 下一次 [`Self::insert`] 给出的地址。
    pub(super) fn vacant_address(&self) -> EntryAddress {
        EntryAddress {
            core: self.core,
            slot: u32::try_from(self.entries.vacant_key()).expect("在途条目数超出 u32"),
            generation: self.next_generation,
        }
    }

    /// 插入句柄持有的条目；`awaiting` 是 [`Entry::awaiting`] 的初值。
    pub(super) fn insert(&mut self, awaiting: u32, state: EntryState) -> EntryAddress {
        let address = self.vacant_address();
        self.entries.insert(Entry {
            generation: address.generation,
            held: true,
            awaiting,
            waker: None,
            state,
        });
        self.next_generation = self.next_generation.wrapping_add(1);
        address
    }

    /// 槽位空着或已被别的条目复用时返回 `None`。
    pub(super) fn get(&self, address: EntryAddress) -> Option<&Entry> {
        debug_assert_eq!(address.core, self.core, "条目只在它所在的核上访问");
        self.entries
            .get(address.slot as usize)
            .filter(|entry| entry.generation == address.generation)
    }

    pub(super) fn get_mut(&mut self, address: EntryAddress) -> Option<&mut Entry> {
        debug_assert_eq!(address.core, self.core, "条目只在它所在的核上访问");
        self.entries
            .get_mut(address.slot as usize)
            .filter(|entry| entry.generation == address.generation)
    }

    /// 别的核发给条目的消息。预期的消息到齐之前条目不会回收，所以地址总是匹配；不匹配的迟到
    /// 消息直接丢弃。
    pub(super) fn addressed(&mut self, address: EntryAddress) -> Option<&mut Entry> {
        let entry = self.get_mut(address);
        debug_assert!(entry.is_some(), "预期的消息到齐之前条目不会回收");
        entry
    }

    pub(super) fn remove(&mut self, address: EntryAddress) -> Entry {
        let entry = self.entries.remove(address.slot as usize);
        debug_assert_eq!(
            entry.generation, address.generation,
            "移除的必须是地址所指的条目"
        );
        entry
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
