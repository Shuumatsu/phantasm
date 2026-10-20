use bytes::Bytes;
use smallvec::SmallVec;

use super::in_flight::EntryAddress;
use crate::engine::operation::{Elements, Operation, OwnedOutcomes};
use crate::engine::shard::{WaitId, WrongType};

/// 核间消息，内容只由 engine 解读，只含拥有的数据。
pub struct Message(pub(super) Kind);

// 消息交给别的核的线程。
const _: () = {
    const fn sendable<T: Send>() {}
    sendable::<Message>()
};

pub(super) enum Kind {
    /// 协调者 → shard：一片的操作；shard 收到即授予，并执行全部操作。
    Admit { unit: EntryAddress, piece: Piece },
    /// shard → 协调者：各操作的结果；阻塞弹出时为弹出结果或等待者编号。
    Granted { unit: EntryAddress, grant: Grant },
    /// 协调者 → shard：撤销等待者。
    Revoke { unit: EntryAddress, id: WaitId },
    /// shard → 协调者：等待者已撤销。
    Revoked { unit: EntryAddress },
    /// shard → 协调者：等待者已由交接结束，对应的 `Delivery` 在同一条通道上先到。
    RevokeFailed { unit: EntryAddress },
    /// shard → 等待者所在的核：交接得到的元素。
    Delivery { unit: EntryAddress, element: Bytes },
}

pub(super) enum Piece {
    /// 单元落在这个 shard 上的操作，按调用顺序。
    Operations(SmallVec<[OwnedOperation; 1]>),
    /// 阻塞弹出：弹出，或者加入等待者。
    PopFrontOrWait { key: Bytes },
}

pub(super) enum Grant {
    /// 各操作的结果，按调用顺序。
    Outcomes(OwnedOutcomes),
    /// 阻塞弹出当场弹出了元素，或者键不是列表。
    Popped(Result<Bytes, WrongType>),
    /// 阻塞弹出加入了等待者，带着它的编号。
    Waiter(WaitId),
}

/// 远端片的操作：键、值与元素在建片时拷贝，不与本核的缓冲共享引用计数。
pub(super) enum OwnedOperation {
    Get { key: Bytes },
    Set { key: Bytes, value: Bytes },
    Delete { key: Bytes },
    PushBack { key: Bytes, elements: Box<[Bytes]> },
    PopFront { key: Bytes },
}

impl OwnedOperation {
    pub(super) fn copied(operation: Operation<'_>) -> Self {
        let copy = Bytes::copy_from_slice;
        match operation {
            Operation::Get { key } => Self::Get { key: copy(key) },
            Operation::Set { key, value } => Self::Set {
                key: copy(key),
                value: copy(value),
            },
            Operation::Delete { key } => Self::Delete { key: copy(key) },
            Operation::PushBack { key, elements } => Self::PushBack {
                key: copy(key),
                elements: match elements {
                    Elements::Borrowed(elements) => {
                        elements.iter().map(|element| copy(element)).collect()
                    }
                    Elements::Owned(elements) => {
                        elements.iter().map(|element| copy(element)).collect()
                    }
                },
            },
            Operation::PopFront { key } => Self::PopFront { key: copy(key) },
        }
    }

    pub(super) fn view(&self) -> Operation<'_> {
        match self {
            Self::Get { key } => Operation::Get { key },
            Self::Set { key, value } => Operation::Set { key, value },
            Self::Delete { key } => Operation::Delete { key },
            Self::PushBack { key, elements } => Operation::PushBack {
                key,
                elements: Elements::Owned(elements),
            },
            Self::PopFront { key } => Operation::PopFront { key },
        }
    }
}

/// 测试看到的一条消息：种类与它所属的单元。
#[cfg(test)]
pub(crate) struct Observed {
    pub(crate) kind: MessageKind,
    pub(crate) unit: UnitTag,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
    Admit,
    AdmitBlockingPop,
    Granted,
    Revoke,
    Revoked,
    RevokeFailed,
    Delivery,
}

/// 单元在协调者在途表里的条目，测试只拿它比较身份。
#[cfg(test)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UnitTag(EntryAddress);

#[cfg(test)]
impl Message {
    pub(crate) fn observe(&self) -> Observed {
        let (kind, unit) = match &self.0 {
            Kind::Admit {
                unit,
                piece: Piece::Operations(_),
            } => (MessageKind::Admit, unit),
            Kind::Admit {
                unit,
                piece: Piece::PopFrontOrWait { .. },
            } => (MessageKind::AdmitBlockingPop, unit),
            Kind::Granted { unit, .. } => (MessageKind::Granted, unit),
            Kind::Revoke { unit, .. } => (MessageKind::Revoke, unit),
            Kind::Revoked { unit } => (MessageKind::Revoked, unit),
            Kind::RevokeFailed { unit } => (MessageKind::RevokeFailed, unit),
            Kind::Delivery { unit, .. } => (MessageKind::Delivery, unit),
        };
        Observed {
            kind,
            unit: UnitTag(*unit),
        }
    }
}
