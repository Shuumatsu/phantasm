//! 单元：调用方按调用顺序记下单键操作；提交时交出不透明的操作列表。

use std::mem;

use super::operation::{BorrowedOperation, Elements, Operation};

/// 单元：按调用顺序记下的单键操作。记下操作不触及 engine，单元提交给
/// [`Engine::submit`](crate::engine::Engine::submit) 之后才执行；提交之前析构，记下的操作随之
/// 丢弃。
#[must_use = "单元提交之后才执行"]
pub(crate) struct Unit<'k> {
    operations: Operations<'k>,
}

impl<'k> Unit<'k> {
    /// 记下 `operations` 个操作不必分配。
    #[inline(always)]
    pub(crate) fn with_capacity(operations: usize) -> Self {
        Self {
            operations: Operations::with_capacity(operations),
        }
    }

    #[inline(always)]
    pub(crate) fn get(&mut self, key: &'k [u8]) {
        self.operations.push(Operation::Get { key });
    }

    #[inline(always)]
    pub(crate) fn set(&mut self, key: &'k [u8], value: &'k [u8]) {
        self.operations.push(Operation::Set { key, value });
    }

    #[inline(always)]
    pub(crate) fn delete(&mut self, key: &'k [u8]) {
        self.operations.push(Operation::Delete { key });
    }

    /// 零个元素合法：键是列表时长度不变，键不存在时不新建列表。
    #[inline(always)]
    pub(crate) fn push_back(&mut self, key: &'k [u8], elements: Elements<'k>) {
        self.operations.push(Operation::PushBack { key, elements });
    }

    #[inline(always)]
    pub(crate) fn pop_front(&mut self, key: &'k [u8]) {
        self.operations.push(Operation::PopFront { key });
    }

    #[inline(always)]
    pub(in crate::engine) fn into_operations(self) -> Operations<'k> {
        self.operations
    }

    #[inline(always)]
    pub(crate) fn is_empty(&self) -> bool {
        self.operations.len() == 0
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.operations.len()
    }
}

/// 单元按调用顺序记下的操作。前两个各占一个字段，更多的放在堆上。
///
/// 多数单元只有一两个操作。这时 `Operations` 只由普通字段组成，按值读写，也不向外交出指向
/// 内部的指针。编译器因此可以把它整个拆进寄存器，搬动时不经内存。单元与取结果的方法为此都
/// 内联进调用方。
pub(in crate::engine) struct Operations<'k> {
    first: Option<BorrowedOperation<'k>>,
    second: Option<BorrowedOperation<'k>>,
    rest: Vec<BorrowedOperation<'k>>,
}

impl<'k> Operations<'k> {
    #[inline(always)]
    fn with_capacity(operations: usize) -> Self {
        let spilled = operations.saturating_sub(2);
        Self {
            first: None,
            second: None,
            rest: if spilled == 0 {
                Vec::new()
            } else {
                allocated(spilled)
            },
        }
    }

    #[inline(always)]
    fn push(&mut self, operation: BorrowedOperation<'k>) {
        if self.first.is_none() {
            self.first = Some(operation);
        } else if self.second.is_none() {
            self.second = Some(operation);
        } else {
            self.rest = pushed(mem::take(&mut self.rest), operation);
        }
    }

    #[inline(always)]
    pub(in crate::engine) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + usize::from(self.second.is_some()) + self.rest.len()
    }

    /// 各操作的副本，按调用顺序。
    #[inline(always)]
    pub(in crate::engine) fn iter(&self) -> impl Iterator<Item = BorrowedOperation<'k>> + '_ {
        self.first
            .into_iter()
            .chain(self.second)
            .chain(self.rest.iter().copied())
    }
}

/// 堆上一次备足 `spilled` 个操作的空间。
#[cold]
fn allocated<'k>(spilled: usize) -> Vec<BorrowedOperation<'k>> {
    Vec::with_capacity(spilled)
}

#[cold]
fn pushed<'k>(
    mut rest: Vec<BorrowedOperation<'k>>,
    operation: BorrowedOperation<'k>,
) -> Vec<BorrowedOperation<'k>> {
    rest.push(operation);
    rest
}

impl<'k> IntoIterator for Operations<'k> {
    type Item = BorrowedOperation<'k>;
    type IntoIter = IntoIter<'k>;

    #[inline(always)]
    fn into_iter(self) -> IntoIter<'k> {
        IntoIter {
            first: self.first,
            second: self.second,
            rest: self.rest.into_iter(),
        }
    }
}

pub(in crate::engine) struct IntoIter<'k> {
    first: Option<BorrowedOperation<'k>>,
    second: Option<BorrowedOperation<'k>>,
    rest: std::vec::IntoIter<BorrowedOperation<'k>>,
}

impl IntoIter<'_> {
    // `ExactSizeIterator::is_empty` 未稳定，析构路径的判空用这个固有方法。
    #[inline(always)]
    pub(in crate::engine) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'k> Iterator for IntoIter<'k> {
    type Item = BorrowedOperation<'k>;

    #[inline(always)]
    fn next(&mut self) -> Option<BorrowedOperation<'k>> {
        self.first
            .take()
            .or_else(|| self.second.take())
            .or_else(|| self.rest.next())
    }

    #[inline(always)]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = usize::from(self.first.is_some())
            + usize::from(self.second.is_some())
            + self.rest.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for IntoIter<'_> {}

#[cfg(test)]
mod tests {
    use super::Unit;
    use crate::engine::vocabulary::operation::Elements;

    #[test]
    fn operations_come_back_in_call_order() {
        let mut unit = Unit::with_capacity(5);
        unit.get(b"a");
        unit.set(b"b", b"v");
        unit.delete(b"c");
        unit.push_back(b"d", Elements::Slices(&[b"x"]));
        unit.pop_front(b"e");
        assert_eq!(unit.len(), 5);

        let operations = unit.into_operations();
        assert_eq!(operations.len(), 5);
        let keys = [&b"a"[..], b"b", b"c", b"d", b"e"];
        assert_eq!(
            operations
                .iter()
                .map(|operation| operation.key())
                .collect::<Vec<_>>(),
            keys
        );

        let mut remaining = operations.into_iter();
        assert_eq!(
            remaining.next().map(|operation| operation.key()),
            Some(keys[0])
        );
        assert_eq!(remaining.len(), 4);
        assert!(!remaining.is_empty());
        assert_eq!(
            remaining
                .by_ref()
                .map(|operation| operation.key())
                .collect::<Vec<_>>(),
            keys[1..],
            "前两个之后接着堆上的操作"
        );
        assert!(remaining.is_empty());
        assert_eq!(remaining.len(), 0);
    }

    #[test]
    fn a_capacity_holds_every_operation_beyond_the_inline_two() {
        let unit = Unit::with_capacity(2);
        assert_eq!(unit.operations.rest.capacity(), 0, "前两个操作不占堆");

        let keys: Vec<String> = (0..100).map(|index| index.to_string()).collect();
        let mut unit = Unit::with_capacity(keys.len());
        let spilled = unit.operations.rest.as_ptr();
        for key in &keys {
            unit.get(key.as_bytes());
        }
        assert_eq!(
            unit.operations.rest.as_ptr(),
            spilled,
            "备好的空间放得下全部的操作"
        );
        assert_eq!(
            unit.into_operations()
                .iter()
                .map(|operation| operation.key())
                .collect::<Vec<_>>(),
            keys.iter().map(String::as_bytes).collect::<Vec<_>>()
        );
    }
}
