//! 本核登记的操作，与完成事件 `user_data` 的布局。
//!
//! 操作的 `user_data` 是它的票据的位模式（`Ticket::to_bits`），低 32 位的槽位从不是 `u32::MAX`。
//! 低 32 位为 `u32::MAX` 的留给不进操作表的完成事件，由高 32 位区分：`u32::MAX` 是取消请求，其余
//! 是被唤醒的核号。

use std::any::Any;
use std::rc::Rc;

use io_uring::squeue;

use super::multi_shot::MultiShotShared;
use super::single_shot::SingleShotShared;
use crate::runtime::cores::CoreId;
use crate::slots::{Slots, Ticket};

/// 取消请求的 `user_data`。
pub(super) const UNTRACKED: u64 = u64::MAX;

/// 唤醒 `core` 号核的 `user_data`：目标核收到的唤醒与发送核自己的唤醒失败都带它。
pub(super) fn wake_user_data(core: CoreId) -> u64 {
    let core = u32::try_from(core.index())
        .ok()
        .filter(|&core| core != u32::MAX)
        .expect("核号放得进 user_data 的高半，且不是取消请求占用的 u32::MAX");
    u64::from(core) << 32 | u64::from(u32::MAX)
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
    match Ticket::from_bits(user_data) {
        Some(ticket) => Completer::Operation(OperationId(ticket)),
        None if user_data == UNTRACKED => Completer::Untracked,
        None => Completer::Wake(CoreId::new((user_data >> 32) as usize)),
    }
}

/// 操作的身份。取消未发布的操作只注销登记，它在待发布队列里的项留到发布时才出队，其间槽位可能
/// 已交给新操作：按完整身份核对才能认出失效项，不让新操作越过排在前面的请求提前装进 SQ。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationId(Ticket);

impl OperationId {
    pub(super) fn user_data(self) -> u64 {
        self.0.to_bits()
    }

    #[cfg(test)]
    pub(super) fn same_slot(self, other: Self) -> bool {
        self.0.same_slot(other.0)
    }
}

pub(super) struct OperationTable {
    operations: Slots<Operation>,
}

pub(super) struct Operation {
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
            operations: Slots::new(),
        }
    }

    /// 登记操作，SQE 带上它的 `user_data`。
    pub(super) fn insert(&mut self, entry: squeue::Entry, target: CompletionTarget) -> OperationId {
        OperationId(self.operations.insert_with(|ticket| Operation {
            state: OperationState::PendingPublication(
                entry.user_data(OperationId(ticket).user_data()),
            ),
            target,
        }))
    }

    pub(super) fn get(&self, id: OperationId) -> Option<&Operation> {
        self.operations.get(id.0)
    }

    pub(super) fn get_mut(&mut self, id: OperationId) -> Option<&mut Operation> {
        self.operations.get_mut(id.0)
    }

    pub(super) fn remove(&mut self, id: OperationId) -> Option<Operation> {
        self.operations.remove(id.0)
    }

    pub(super) fn len(&self) -> usize {
        self.operations.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    #[cfg(test)]
    pub(super) fn next_id(&self) -> OperationId {
        OperationId(self.operations.next_ticket())
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::rc::Rc;

    use io_uring::opcode;

    use super::{
        Completer, CompletionTarget, Operation, OperationId, OperationState, OperationTable,
        SingleShotShared, UNTRACKED, completer, wake_user_data,
    };
    use crate::runtime::cores::CoreId;
    use crate::slots::Ticket;

    #[test]
    fn wake_user_data_never_decodes_as_an_operation() {
        for core in [0, 1, 10, u32::MAX as usize - 1].map(CoreId::new) {
            assert_eq!(completer(wake_user_data(core)), Completer::Wake(core));
        }
        assert_eq!(completer(UNTRACKED), Completer::Untracked);
        for (slot, generation) in [(0, 0), (7, u32::MAX), (u32::MAX - 1, 3)] {
            let user_data = u64::from(generation) << 32 | u64::from(slot);
            let id = OperationId(Ticket::from_bits(user_data).expect("槽位不是 u32::MAX"));
            assert_eq!(
                completer(id.user_data()),
                Completer::Operation(id),
                "槽位 {slot}、代数 {generation} 的操作仍归操作表"
            );
        }
    }

    #[test]
    fn a_registered_entry_carries_the_user_data_of_its_operation() {
        let mut table = OperationTable::new();
        let first = register_nop(&mut table);
        let second = register_nop(&mut table);
        assert!(table.remove(first).is_some());
        let reusing = register_nop(&mut table);
        assert!(reusing.same_slot(first), "槽位被复用");

        for id in [second, reusing] {
            let Some(Operation {
                state: OperationState::PendingPublication(entry),
                ..
            }) = table.get(id)
            else {
                panic!("登记的操作待发布");
            };
            assert_eq!(completer(entry.get_user_data()), Completer::Operation(id));
        }
        assert!(table.get(first).is_none(), "过时的身份找不到复用槽位的操作");
    }

    fn register_nop(table: &mut OperationTable) -> OperationId {
        let shared: Rc<SingleShotShared<dyn Any>> = SingleShotShared::new(());
        table.insert(
            opcode::Nop::new().build(),
            CompletionTarget::SingleShot(shared),
        )
    }
}
