//! 单键操作及其结果：engine 各层共用的底层词汇，不依赖 engine 的其他模块。

use bytes::Bytes;
use smallvec::{SmallVec, smallvec};

/// 追加到列表的元素，按调用方的存放方式借来：`&[u8]` 或 `Bytes`。
#[derive(Debug, Clone, Copy)]
pub enum Elements<'k> {
    Slices(&'k [&'k [u8]]),
    Bytes(&'k [Bytes]),
}

/// 操作的访问模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum AccessMode {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("key holds a value of another type")]
pub struct WrongType;

/// 单元上记下的一个操作，只带一个键。`B` 是键与值的持有方式，`L` 是追加的元素的持有方式。
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) enum Operation<B, L> {
    Get { key: B },
    Set { key: B, value: B },
    Delete { key: B },
    PushBack { key: B, elements: L },
    PopFront { key: B },
}

/// 记在单元上的操作：键、值与元素都借自调用方，按值复制。
pub(in crate::engine) type BorrowedOperation<'k> = Operation<&'k [u8], Elements<'k>>;

/// 发往别的核的操作：发出之前拷贝键、值与元素，消息不引用本核的缓冲。
pub(in crate::engine) type OwnedOperation = Operation<Bytes, Box<[Bytes]>>;

impl<B, L> Operation<B, L> {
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

    /// 逐字段换一种持有方式。
    fn map_ref<'a, B2, L2>(
        &'a self,
        bytes: impl Fn(&'a B) -> B2,
        elements: impl FnOnce(&'a L) -> L2,
    ) -> Operation<B2, L2> {
        match self {
            Self::Get { key } => Operation::Get { key: bytes(key) },
            Self::Set { key, value } => Operation::Set {
                key: bytes(key),
                value: bytes(value),
            },
            Self::Delete { key } => Operation::Delete { key: bytes(key) },
            Self::PushBack {
                key,
                elements: list,
            } => Operation::PushBack {
                key: bytes(key),
                elements: elements(list),
            },
            Self::PopFront { key } => Operation::PopFront { key: bytes(key) },
        }
    }
}

impl<'k> BorrowedOperation<'k> {
    pub(in crate::engine) fn key(&self) -> &'k [u8] {
        match *self {
            Self::Get { key }
            | Self::Set { key, .. }
            | Self::Delete { key }
            | Self::PushBack { key, .. }
            | Self::PopFront { key } => key,
        }
    }

    pub(in crate::engine) fn into_owned(self) -> OwnedOperation {
        self.map_ref(|key| Bytes::copy_from_slice(key), copy_elements)
    }
}

impl OwnedOperation {
    /// 借出给本核计算访问与执行。
    pub(in crate::engine) fn lend(&self) -> BorrowedOperation<'_> {
        self.map_ref(|bytes| &bytes[..], |elements| Elements::Bytes(elements))
    }
}

/// 元素逐个拷贝，`Bytes` 也拷贝：消息不引用本核的缓冲。
fn copy_elements(elements: &Elements<'_>) -> Box<[Bytes]> {
    match *elements {
        Elements::Slices(elements) => elements
            .iter()
            .map(|element| Bytes::copy_from_slice(element))
            .collect(),
        Elements::Bytes(elements) => elements
            .iter()
            .map(|element| Bytes::copy_from_slice(element))
            .collect(),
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

/// 阻塞弹出的单元只有一个结果：弹出或交接到的元素、取消时的空，或者键不是列表。
pub(in crate::engine) fn blocking_pop_outcomes(
    popped: Result<Option<Bytes>, WrongType>,
) -> OwnedOutcomes {
    smallvec![Outcome::PopFront(popped)]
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

impl Outcome<Bytes> {
    /// 借出已定的结果：读到的值放进 `lent`，借给调用方直到下一次借出。
    #[inline]
    pub(in crate::engine) fn lend(self, lent: &mut Option<Bytes>) -> Outcome<&[u8]> {
        match self {
            Self::Get(Ok(value)) => {
                *lent = value;
                Outcome::Get(Ok(lent.as_deref()))
            }
            Self::Get(Err(wrong_type)) => Outcome::Get(Err(wrong_type)),
            Self::Set => Outcome::Set,
            Self::Delete(removed) => Outcome::Delete(removed),
            Self::PushBack(length) => Outcome::PushBack(length),
            Self::PopFront(element) => Outcome::PopFront(element),
        }
    }
}
