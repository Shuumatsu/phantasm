use std::any::Any;
use std::rc::Rc;

use io_uring::squeue;
use slab::Slab;

use super::multi_shot::MultiShotShared;
use super::single_shot::SingleShotShared;
use crate::runtime::cores::CoreId;

/// 取消请求的 `user_data`。它解码出的槽位是 `u32::MAX`，与 [`WAKE_SLOT`] 一样不会与任何
/// [`OperationId`] 相撞。
pub(super) const UNTRACKED: u64 = u64::MAX;

/// 核间唤醒占用的槽位，另一半是被唤醒的核号：目标核收到的唤醒与发送核自己的唤醒失败都带它，
/// 不会与任何 [`OperationId`] 相撞。
const WAKE_SLOT: u32 = u32::MAX - 1;

/// 唤醒 `core` 号核的 `user_data`。
pub(super) fn wake_user_data(core: CoreId) -> u64 {
    let core = u32::try_from(core.index()).expect("核号放得进 user_data 的一半");
    u64::from(core) << 32 | u64::from(WAKE_SLOT)
}

/// 完成事件的归属，由它的 `user_data` 解出。
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Completer {
    Operation(OperationId),
    /// 核间唤醒，带着被唤醒的核：别的核唤醒本核，或者本核唤醒那个核失败。
    Wake(CoreId),
    Untracked,
}

pub(super) fn completer(user_data: u64) -> Completer {
    if user_data == UNTRACKED {
        Completer::Untracked
    } else if user_data as u32 == WAKE_SLOT {
        Completer::Wake(CoreId::new((user_data >> 32) as usize))
    } else {
        Completer::Operation(OperationId(user_data))
    }
}

/// 槽位会复用：取消未发布的操作只注销登记，它在待发布队列里的项留到发布时才出队，
/// 其间槽位可能已交给新操作。按完整身份核对才能认出失效项，不让新操作越过排在前面的
/// 请求提前装进 SQ。代数只有 32 位，回绕后同一槽位可能复用完整身份。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationId(u64);

impl OperationId {
    fn new(slot: usize, generation: u32) -> Self {
        debug_assert!(
            slot < WAKE_SLOT as usize,
            "登记的操作数超出了 user_data 的编码范围"
        );
        Self(u64::from(generation) << 32 | slot as u64)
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

#[cfg(test)]
mod tests {
    use super::{Completer, OperationId, UNTRACKED, WAKE_SLOT, completer, wake_user_data};
    use crate::runtime::cores::CoreId;

    #[test]
    fn wake_user_data_never_decodes_as_an_operation() {
        for core in [0, 1, 10, u32::MAX as usize].map(CoreId::new) {
            assert_eq!(completer(wake_user_data(core)), Completer::Wake(core));
        }
        assert_eq!(completer(UNTRACKED), Completer::Untracked);
        for (slot, generation) in [(0, 0), (7, u32::MAX), (WAKE_SLOT as usize - 1, 3)] {
            let id = OperationId::new(slot, generation);
            assert_eq!(
                completer(id.user_data()),
                Completer::Operation(id),
                "槽位 {slot}、代数 {generation} 的操作仍归操作表"
            );
        }
    }
}
