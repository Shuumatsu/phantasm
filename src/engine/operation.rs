//! 单键操作及其结果：engine 各层共用的底层词汇，不依赖 engine 的其他模块。

use bytes::Bytes;
use smallvec::{SmallVec, smallvec};

/// 操作接收方：每个方法对应一种单键操作。
pub trait OperationSink<'k> {
    type Error;

    fn get(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;
    fn set(&mut self, key: &'k [u8], value: &'k [u8]) -> Result<(), Self::Error>;
    fn delete(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;
    fn push_back(&mut self, key: &'k [u8], elements: Elements<'k>) -> Result<(), Self::Error>;
    fn pop_front(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;
}

/// 追加到列表的元素，按调用方的存放方式借来：`&[u8]` 或 `Bytes`；至少一个，由调用方保证。
#[derive(Debug, Clone, Copy)]
pub enum Elements<'k> {
    Slices(&'k [&'k [u8]]),
    Bytes(&'k [Bytes]),
}

/// 访问模式。写蕴含读：按 `Ord` 比较时写大于读。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::engine) enum AccessMode {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("key holds a value of another type")]
pub struct WrongType;

/// 单元上记下的一个操作，只带一个键。
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) enum Operation<'k> {
    Get {
        key: &'k [u8],
    },
    Set {
        key: &'k [u8],
        value: &'k [u8],
    },
    Delete {
        key: &'k [u8],
    },
    PushBack {
        key: &'k [u8],
        elements: Elements<'k>,
    },
    PopFront {
        key: &'k [u8],
    },
}

impl<'k> Operation<'k> {
    pub(in crate::engine) fn key(&self) -> &'k [u8] {
        match *self {
            Self::Get { key }
            | Self::Set { key, .. }
            | Self::Delete { key }
            | Self::PushBack { key, .. }
            | Self::PopFront { key } => key,
        }
    }

    /// `Get` 读，其余操作写。
    pub(in crate::engine) fn mode(&self) -> AccessMode {
        match self {
            Self::Get { .. } => AccessMode::Read,
            Self::Set { .. }
            | Self::Delete { .. }
            | Self::PushBack { .. }
            | Self::PopFront { .. } => AccessMode::Write,
        }
    }

    pub(in crate::engine) fn into_owned(self) -> OwnedOperation {
        let copy = Bytes::copy_from_slice;
        match self {
            Self::Get { key } => OwnedOperation::Get { key: copy(key) },
            Self::Set { key, value } => OwnedOperation::Set {
                key: copy(key),
                value: copy(value),
            },
            Self::Delete { key } => OwnedOperation::Delete { key: copy(key) },
            Self::PushBack { key, elements } => OwnedOperation::PushBack {
                key: copy(key),
                elements: match elements {
                    Elements::Slices(elements) => {
                        elements.iter().map(|element| copy(element)).collect()
                    }
                    Elements::Bytes(elements) => {
                        elements.iter().map(|element| copy(element)).collect()
                    }
                },
            },
            Self::PopFront { key } => OwnedOperation::PopFront { key: copy(key) },
        }
    }
}

/// 发往别的核的操作：发出之前拷贝键、值与元素，消息不引用本核的缓冲。
pub(in crate::engine) enum OwnedOperation {
    Get { key: Bytes },
    Set { key: Bytes, value: Bytes },
    Delete { key: Bytes },
    PushBack { key: Bytes, elements: Box<[Bytes]> },
    PopFront { key: Bytes },
}

impl OwnedOperation {
    pub(in crate::engine) fn as_operation(&self) -> Operation<'_> {
        match self {
            Self::Get { key } => Operation::Get { key },
            Self::Set { key, value } => Operation::Set { key, value },
            Self::Delete { key } => Operation::Delete { key },
            Self::PushBack { key, elements } => Operation::PushBack {
                key,
                elements: Elements::Bytes(elements),
            },
            Self::PopFront { key } => Operation::PopFront { key },
        }
    }
}

/// 一个操作的结果。`V` 是读到的值：在本核 shard 上执行时借自存储，交给句柄或别的核时是拥有的
/// `Bytes`。
#[derive(Debug)]
pub(in crate::engine) enum Outcome<V> {
    Get(Result<Option<V>, WrongType>),
    Set,
    Delete(bool),
    PushBack(Result<usize, WrongType>),
    PopFront(Result<Option<Bytes>, WrongType>),
}

/// 拥有的结果，按调用顺序：一个部分的，或者整个单元的。多数单元只有一个操作。
pub(in crate::engine) type OwnedOutcomes = SmallVec<[Outcome<Bytes>; 1]>;

/// 阻塞弹出当场弹出时单元的结果：弹出的元素，或者键不是列表。
pub(in crate::engine) fn popped_outcomes(popped: Result<Bytes, WrongType>) -> OwnedOutcomes {
    smallvec![Outcome::PopFront(popped.map(Some))]
}

impl Outcome<&[u8]> {
    /// 读到的值拷贝出存储，结果才能留到借用之外。
    pub(in crate::engine) fn into_owned(self) -> Outcome<Bytes> {
        match self {
            Self::Get(value) => Outcome::Get(value.map(|value| value.map(Bytes::copy_from_slice))),
            Self::Set => Outcome::Set,
            Self::Delete(removed) => Outcome::Delete(removed),
            Self::PushBack(length) => Outcome::PushBack(length),
            Self::PopFront(element) => Outcome::PopFront(element),
        }
    }
}
