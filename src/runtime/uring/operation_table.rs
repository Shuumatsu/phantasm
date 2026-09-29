//! 登记表：reactor 跟踪的 io_uring 操作，按身份存取。
//!
//! 身份即 SQE 的 `user_data`，由表分配。查询与注销都按完整身份核对，键与代数的编码
//! 不出这个模块。

use std::any::Any;
use std::rc::Rc;

use io_uring::squeue;
use slab::Slab;

use super::multi_shot::MultiShotShared;
use super::single_shot::SingleShotShared;

/// 不需要路由完成事件的 SQE（取消请求）用这个 `user_data`。它解码出的键是
/// `u32::MAX`，登记表不可能长到这么大，所以不会与任何 [`OperationId`] 相撞。
pub(super) const UNTRACKED: u64 = u64::MAX;

/// 一个登记的操作的身份，即 SQE 的 `user_data`：低 32 位是登记表的键，高 32 位是
/// 登记时的代数。
///
/// 键会复用；代数只有 32 位，回绕后同一槽位可能复用完整身份。撤回一个尚未发布的操作
/// 只注销登记，它在待发布队列里的那一项留到发布时才出队；其间键可能已经交给新操作，
/// 新操作的项排在后面。发布时按身份核对，才能认出前一项已经失效，而不是把新操作提前
/// 装进 SQ、越过排在它前面的请求。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationId(u64);

impl OperationId {
    fn new(key: usize, generation: u32) -> Self {
        debug_assert!(
            key < u32::MAX as usize,
            "登记的操作数超出了 user_data 的编码范围"
        );
        Self(u64::from(generation) << 32 | key as u64)
    }

    /// 完成事件的 `user_data` 所指的身份。[`UNTRACKED`] 返回 `None`：这类事件不需要
    /// 路由。身份是否仍然有效由登记表判断。
    pub(super) fn from_user_data(user_data: u64) -> Option<Self> {
        (user_data != UNTRACKED).then_some(Self(user_data))
    }

    pub(super) fn user_data(self) -> u64 {
        self.0
    }

    fn key(self) -> usize {
        (self.0 & u64::from(u32::MAX)) as usize
    }

    /// 两个身份是否落在同一个槽位上。
    #[cfg(test)]
    pub(super) fn same_slot(self, other: Self) -> bool {
        self.key() == other.key()
    }
}

pub(super) struct OperationTable {
    slots: Slab<Operation>,
    /// 下一个登记的操作的代数。
    next_generation: u32,
}

pub(super) struct Operation {
    id: OperationId,
    pub(super) stage: Stage,
    pub(super) target: CompletionTarget,
}

/// 操作走到了哪一步。
pub(super) enum Stage {
    /// 在待发布队列里，内核还不知道它，可以在用户态直接终止。
    Unpublished(squeue::Entry),
    /// 已经装进 SQ。内核可能正在使用它引用的资源，只有它的最后一个完成事件能结束它。
    Published,
}

/// 操作的完成事件交给谁。
///
/// 表里这一份引用直到操作的最终完成事件才释放：此前身份始终有效，取消请求才能指认它；
/// 操作的资源也随它保留到那一刻。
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

    /// 登记一个处于 [`Stage::Unpublished`] 的操作。`entry` 上的 `user_data` 会被覆盖成
    /// 操作的身份。
    pub(super) fn insert(&mut self, entry: squeue::Entry, target: CompletionTarget) -> OperationId {
        let vacant = self.slots.vacant_entry();
        let id = OperationId::new(vacant.key(), self.next_generation);
        self.next_generation = self.next_generation.wrapping_add(1);
        vacant.insert(Operation {
            id,
            stage: Stage::Unpublished(entry.user_data(id.user_data())),
            target,
        });
        id
    }

    pub(super) fn get(&self, id: OperationId) -> Option<&Operation> {
        self.slots
            .get(id.key())
            .filter(|operation| operation.id == id)
    }

    pub(super) fn get_mut(&mut self, id: OperationId) -> Option<&mut Operation> {
        self.slots
            .get_mut(id.key())
            .filter(|operation| operation.id == id)
    }

    pub(super) fn remove(&mut self, id: OperationId) -> Option<Operation> {
        self.get(id)?;
        Some(self.slots.remove(id.key()))
    }

    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// 下一个登记的操作将得到的身份。
    #[cfg(test)]
    pub(super) fn next_id(&self) -> OperationId {
        OperationId::new(self.slots.vacant_key(), self.next_generation)
    }
}
