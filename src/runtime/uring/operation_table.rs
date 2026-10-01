use std::any::Any;
use std::rc::Rc;

use io_uring::squeue;
use slab::Slab;

use super::multi_shot::MultiShotShared;
use super::single_shot::SingleShotShared;

/// 取消请求的 `user_data`。它解码出的槽位是 `u32::MAX`，不会与任何 [`OperationId`] 相撞。
pub(super) const UNTRACKED: u64 = u64::MAX;

/// 槽位会复用：取消未发布的操作只注销登记，它在待发布队列里的项留到发布时才出队，
/// 其间槽位可能已交给新操作。按完整身份核对才能认出失效项，不让新操作越过排在前面的
/// 请求提前装进 SQ。代数只有 32 位，回绕后同一槽位可能复用完整身份。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationId(u64);

impl OperationId {
    fn new(slot: usize, generation: u32) -> Self {
        debug_assert!(
            slot < u32::MAX as usize,
            "登记的操作数超出了 user_data 的编码范围"
        );
        Self(u64::from(generation) << 32 | slot as u64)
    }

    pub(super) fn from_user_data(user_data: u64) -> Option<Self> {
        (user_data != UNTRACKED).then_some(Self(user_data))
    }

    pub(super) fn user_data(self) -> u64 {
        self.0
    }

    fn slot(self) -> usize {
        (self.0 & u64::from(u32::MAX)) as usize
    }

    #[cfg(test)]
    pub(super) fn same_slot(self, other: Self) -> bool {
        self.slot() == other.slot()
    }
}

pub(super) struct OperationTable {
    slots: Slab<Operation>,
    next_generation: u32,
}

pub(super) struct Operation {
    id: OperationId,
    pub(super) state: OperationState,
    pub(super) target: CompletionTarget,
}

pub(super) enum OperationState {
    /// 内核还不知道它，取消时直接注销。
    PendingPublication(squeue::Entry),
    /// 内核可能仍在使用它的资源，取消请求也要靠它的身份指认，所以只有它的最后一个完成
    /// 事件能结束它。
    PublishedToSq,
    /// 已登记取消请求，资源保留到目标操作的最终完成事件。
    CancelRequested,
}

pub(super) enum CompletionTarget {
    SingleShot(Rc<SingleShotShared<dyn Any>>),
    MultiShot(Rc<MultiShotShared<dyn Any>>),
}

impl OperationTable {
    pub(super) fn new() -> Self {
        Self {
            slots: Slab::new(),
            next_generation: 0,
        }
    }

    pub(super) fn insert(&mut self, entry: squeue::Entry, target: CompletionTarget) -> OperationId {
        let vacant = self.slots.vacant_entry();
        let id = OperationId::new(vacant.key(), self.next_generation);
        self.next_generation = self.next_generation.wrapping_add(1);
        vacant.insert(Operation {
            id,
            state: OperationState::PendingPublication(entry.user_data(id.user_data())),
            target,
        });
        id
    }

    pub(super) fn get(&self, id: OperationId) -> Option<&Operation> {
        self.slots
            .get(id.slot())
            .filter(|operation| operation.id == id)
    }

    pub(super) fn get_mut(&mut self, id: OperationId) -> Option<&mut Operation> {
        self.slots
            .get_mut(id.slot())
            .filter(|operation| operation.id == id)
    }

    pub(super) fn remove(&mut self, id: OperationId) -> Option<Operation> {
        self.get(id)?;
        Some(self.slots.remove(id.slot()))
    }

    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    #[cfg(test)]
    pub(super) fn next_id(&self) -> OperationId {
        OperationId::new(self.slots.vacant_key(), self.next_generation)
    }
}
