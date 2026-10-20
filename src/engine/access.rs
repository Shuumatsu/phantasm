use std::convert::Infallible;
use std::ptr;

use super::operation::{Elements, Operation, Operations};
use super::recorded::Recorded;

/// 单元在准入时给出的访问集：每个键连同访问模式，同一个键可以出现多次。操作事先已知时经由
/// [`Operations`] 按操作声明，访问模式由操作得出，与作用域检查时相同；否则由调用方直接声明
/// 读或写。
#[derive(Debug, Default)]
pub struct Access<'k> {
    declared: Recorded<(&'k [u8], Mode)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Mode {
    Shared,
    Exclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    #[error("key is not in the access set of the scope")]
    Undeclared,
    #[error("key is declared for reading only")]
    ReadOnly,
}

impl<'k> Access<'k> {
    /// 共享访问：作用域上只能读这个键。
    #[inline(always)]
    pub fn read(&mut self, key: &'k [u8]) {
        self.declared.push((key, Mode::Shared));
    }

    /// 独占访问：作用域上可以读写这个键。
    #[inline(always)]
    pub fn write(&mut self, key: &'k [u8]) {
        self.declared.push((key, Mode::Exclusive));
    }

    #[inline(always)]
    fn declare(&mut self, operation: Operation<'k>) -> Result<(), Infallible> {
        self.declared.push((operation.key(), operation.mode()));
        Ok(())
    }

    /// 声明的项数；访问集由操作声明时等于操作数。
    #[inline(always)]
    pub(super) fn len(&self) -> usize {
        self.declared.len()
    }

    /// 第 `position` 个操作通常带着第 `position` 项声明的同一个切片（访问集与操作出自同一段
    /// 遍历），先比对它。
    #[inline(always)]
    pub(super) fn permit(
        &self,
        position: usize,
        key: &[u8],
        mode: Mode,
    ) -> Result<(), AccessError> {
        match self.declared.get(position) {
            Some((declared, granted)) if ptr::eq(declared, key) && granted >= mode => Ok(()),
            _ => permit_by_content(self.declared.values(), key, mode),
        }
    }
}

impl<'k> Operations<'k> for Access<'k> {
    type Error = Infallible;

    #[inline(always)]
    fn get(&mut self, key: &'k [u8]) -> Result<(), Infallible> {
        self.declare(Operation::Get { key })
    }

    #[inline(always)]
    fn set(&mut self, key: &'k [u8], value: &'k [u8]) -> Result<(), Infallible> {
        self.declare(Operation::Set { key, value })
    }

    #[inline(always)]
    fn delete(&mut self, key: &'k [u8]) -> Result<(), Infallible> {
        self.declare(Operation::Delete { key })
    }

    #[inline(always)]
    fn push_back(&mut self, key: &'k [u8], elements: Elements<'k>) -> Result<(), Infallible> {
        self.declare(Operation::PushBack { key, elements })
    }

    #[inline(always)]
    fn pop_front(&mut self, key: &'k [u8]) -> Result<(), Infallible> {
        self.declare(Operation::PopFront { key })
    }

    #[inline(always)]
    fn reserve(&mut self, additional: usize) {
        self.declared.reserve(additional);
    }
}

/// 按内容扫描整个访问集，取这个键最强的模式。
#[cold]
fn permit_by_content<'k>(
    declared: impl Iterator<Item = (&'k [u8], Mode)>,
    key: &[u8],
    mode: Mode,
) -> Result<(), AccessError> {
    let strongest = declared
        .filter(|&(declared, _)| declared == key)
        .map(|(_, granted)| granted)
        .max();
    match strongest {
        None => Err(AccessError::Undeclared),
        Some(granted) if granted < mode => Err(AccessError::ReadOnly),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::{Access, AccessError, Departed, Elements, Engine, Operations};

    #[test]
    fn an_operation_on_an_undeclared_key_is_rejected() {
        let engine = Engine::new();
        let mut access = Access::default();
        access.write(b"declared");
        let mut scope = engine.admit(access);

        assert_eq!(scope.get(b"other"), Err(AccessError::Undeclared));
        assert_eq!(scope.set(b"other", b"v"), Err(AccessError::Undeclared));
        assert_eq!(scope.delete(b"other"), Err(AccessError::Undeclared));
        assert_eq!(
            scope.push_back(b"other", Elements::Borrowed(&[b"a"])),
            Err(AccessError::Undeclared)
        );
        assert_eq!(scope.pop_front(b"other"), Err(AccessError::Undeclared));
        assert_eq!(scope.get(b"declared"), Ok(()));
    }

    #[test]
    fn a_write_to_a_key_declared_for_reading_is_rejected() {
        let engine = Engine::new();
        let mut access = Access::default();
        access.read(b"key");
        let mut scope = engine.admit(access);

        assert_eq!(scope.set(b"key", b"v"), Err(AccessError::ReadOnly));
        assert_eq!(scope.delete(b"key"), Err(AccessError::ReadOnly));
        assert_eq!(
            scope.push_back(b"key", Elements::Borrowed(&[b"a"])),
            Err(AccessError::ReadOnly)
        );
        assert_eq!(scope.pop_front(b"key"), Err(AccessError::ReadOnly));
        assert_eq!(scope.get(b"key"), Ok(()), "共享访问可以读");
    }

    #[test]
    fn an_access_set_declared_by_operations_grants_their_modes() {
        let engine = Engine::new();
        let mut access = Access::default();
        access.get(b"read");
        access.set(b"set", b"v");
        access.delete(b"deleted");
        access.push_back(b"pushed", Elements::Borrowed(&[b"a"]));
        access.pop_front(b"popped");
        let mut scope = engine.admit(access);

        assert_eq!(scope.get(b"read"), Ok(()));
        assert_eq!(scope.set(b"set", b"v"), Ok(()));
        assert_eq!(scope.delete(b"deleted"), Ok(()));
        assert_eq!(
            scope.push_back(b"pushed", Elements::Borrowed(&[b"a"])),
            Ok(())
        );
        assert_eq!(scope.pop_front(b"popped"), Ok(()));
        assert_eq!(
            scope.set(b"read", b"v"),
            Err(AccessError::ReadOnly),
            "读操作只声明共享访问"
        );
        assert_eq!(scope.get(b"popped"), Ok(()), "写操作声明独占访问，也可以读");
    }

    #[test]
    fn operations_issued_out_of_declaration_order_are_still_checked() {
        let engine = Engine::new();
        let mut access = Access::default();
        access.read(b"read");
        access.write(b"written");
        access.read(b"both");
        access.write(b"both");
        let mut scope = engine.admit(access);

        assert_eq!(scope.set(b"written", b"v"), Ok(()));
        assert_eq!(scope.get(b"read"), Ok(()));
        assert_eq!(scope.set(b"read", b"v"), Err(AccessError::ReadOnly));
        assert_eq!(
            scope.delete(b"both"),
            Ok(()),
            "同一个键声明了多次时取最强的模式"
        );
        assert_eq!(scope.get(b"written"), Ok(()), "独占访问也可以读");
    }

    #[test]
    fn a_rejected_operation_is_not_executed() {
        let engine = Engine::new();
        let mut access = Access::default();
        access.write(b"declared");
        let mut scope = engine.admit(access);
        assert_eq!(scope.set(b"declared", b"1"), Ok(()));
        assert_eq!(scope.set(b"undeclared", b"2"), Err(AccessError::Undeclared));
        let Departed::Complete(mut outcomes) = scope.depart() else {
            panic!("本核的单元当场完成")
        };
        outcomes.stored();
        drop(outcomes);

        let mut access = Access::default();
        access.read(b"declared");
        access.read(b"undeclared");
        let mut scope = engine.admit(access);
        scope.get(b"declared").unwrap();
        scope.get(b"undeclared").unwrap();
        let Departed::Complete(mut outcomes) = scope.depart() else {
            panic!("本核的单元当场完成")
        };
        assert_eq!(outcomes.got(), Ok(Some(&b"1"[..])));
        assert_eq!(outcomes.got(), Ok(None), "被拒的操作没有记下，也就没有执行");
    }
}
