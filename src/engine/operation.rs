use bytes::Bytes;
use smallvec::SmallVec;

use super::access::Mode;
use super::shard::WrongType;

/// 单元的操作，每个只带一个键：准入之前记进访问集，`get` 共享访问，其余独占访问；准入之后
/// 按调用顺序记到作用域上。
pub trait Operations<'k> {
    type Error;

    fn get(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;
    fn set(&mut self, key: &'k [u8], value: &'k [u8]) -> Result<(), Self::Error>;
    fn delete(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;
    fn push_back(&mut self, key: &'k [u8], elements: Elements<'k>) -> Result<(), Self::Error>;
    fn pop_front(&mut self, key: &'k [u8]) -> Result<(), Self::Error>;

    /// 接下来还有 `additional` 个操作：要记下它们时一次备好空间。缺省不备：作用域在准入时已按
    /// 访问集备好。
    fn reserve(&mut self, _additional: usize) {}
}

/// 追加到列表的元素，按调用方的存放方式借来：字节切片或 `Bytes`；至少一个，由调用方保证。
#[derive(Debug, Clone, Copy)]
pub enum Elements<'k> {
    Borrowed(&'k [&'k [u8]]),
    Owned(&'k [Bytes]),
}

/// 作用域上记下的一个操作，只带一个键。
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

    /// `Get` 共享访问，其余操作都写，独占访问。
    pub(in crate::engine) fn mode(&self) -> Mode {
        match self {
            Self::Get { .. } => Mode::Shared,
            Self::Set { .. }
            | Self::Delete { .. }
            | Self::PushBack { .. }
            | Self::PopFront { .. } => Mode::Exclusive,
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

/// 拥有的结果，按调用顺序：一片的，或者整个单元的。多数单元只有一个操作。
pub(in crate::engine) type OwnedOutcomes = SmallVec<[Outcome<Bytes>; 1]>;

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
