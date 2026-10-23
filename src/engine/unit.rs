//! 单元与访问集：调用方先声明访问集，单元只记下访问集允许的操作。

use std::convert::Infallible;
use std::ptr;

use super::operation::{AccessMode, Elements, Operation, OperationSink};
use super::two_field_vec::TwoFieldVec;

/// 单元创建时给出的访问集：每个键连同访问模式，同一个键可以出现多次。操作事先已知时经由
/// [`OperationSink`] 按操作声明，访问模式由操作得出，与单元检查时相同；否则由调用方直接声明
/// 读或写。
#[derive(Debug, Default)]
pub struct AccessSet<'k> {
    declared: TwoFieldVec<(&'k [u8], AccessMode)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    #[error("key is not in the access set of the unit")]
    Undeclared,
    #[error("key is declared for reading only")]
    ReadOnly,
}

impl<'k> AccessSet<'k> {
    /// 声明读这个键；同一个键还声明了写时以写为准。
    #[inline(always)]
    pub fn read(&mut self, key: &'k [u8]) {
        self.declared.push((key, AccessMode::Read));
    }

    /// 写：单元可以读写这个键。
    #[inline(always)]
    pub fn write(&mut self, key: &'k [u8]) {
        self.declared.push((key, AccessMode::Write));
    }

    /// 再声明 `additional` 项不必再分配。
    #[inline(always)]
    pub fn reserve(&mut self, additional: usize) {
        self.declared.reserve(additional);
    }

    #[inline(always)]
    fn declare(&mut self, operation: Operation<'k>) -> Result<(), Infallible> {
        self.declared.push((operation.key(), operation.mode()));
        Ok(())
    }

    /// 声明的项数；访问集由操作声明时等于操作数。
    #[inline(always)]
    fn len(&self) -> usize {
        self.declared.len()
    }

    /// 调用方通常用同一段遍历代码走两遍：先声明访问集，再记下同样的操作。所以第 `position`
    /// 个操作多半带着第 `position` 项声明的同一个 `&[u8]`，先比对这一项，比对不上才按内容扫描。
    #[inline(always)]
    fn permit(&self, position: usize, key: &[u8], mode: AccessMode) -> Result<(), AccessError> {
        match self.declared.get(position) {
            Some((declared_key, declared_mode))
                if ptr::eq(declared_key, key) && declared_mode >= mode =>
            {
                Ok(())
            }
            _ => permit_by_content(self.declared.items(), key, mode),
        }
    }
}

impl<'k> OperationSink<'k> for AccessSet<'k> {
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
}

/// 按内容扫描整个访问集，取这个键最强的模式。
#[cold]
fn permit_by_content<'k>(
    declared: impl Iterator<Item = (&'k [u8], AccessMode)>,
    key: &[u8],
    mode: AccessMode,
) -> Result<(), AccessError> {
    let strongest = declared
        .filter(|&(declared_key, _)| declared_key == key)
        .map(|(_, declared_mode)| declared_mode)
        .max();
    match strongest {
        None => Err(AccessError::Undeclared),
        Some(declared_mode) if declared_mode < mode => Err(AccessError::ReadOnly),
        Some(_) => Ok(()),
    }
}

/// 单元：先给出访问集，再按调用顺序记下操作，拒绝访问集之外的操作。记下操作不触及 engine，
/// 单元提交给 [`Engine::submit`](super::Engine::submit) 之后才执行；提交之前析构，记下的操作
/// 随之丢弃。
#[must_use = "单元提交之后才执行"]
pub struct Unit<'k> {
    access: AccessSet<'k>,
    operations: TwoFieldVec<Operation<'k>>,
}

impl<'k> Unit<'k> {
    /// 记下操作的空间按访问集的项数一次备好：访问集由操作声明时两者相等。
    #[inline(always)]
    pub fn new(access: AccessSet<'k>) -> Self {
        let mut operations = TwoFieldVec::default();
        operations.reserve(access.len());
        Self { access, operations }
    }

    #[inline(always)]
    pub(in crate::engine) fn into_operations(self) -> TwoFieldVec<Operation<'k>> {
        self.operations
    }

    // 内联进各操作方法，操作的种类在编译期已知，取键与访问模式的分支随之消去。
    #[inline(always)]
    fn record(&mut self, operation: Operation<'k>) -> Result<(), AccessError> {
        self.access
            .permit(self.operations.len(), operation.key(), operation.mode())?;
        self.operations.push(operation);
        Ok(())
    }
}

impl<'k> OperationSink<'k> for Unit<'k> {
    type Error = AccessError;

    #[inline(always)]
    fn get(&mut self, key: &'k [u8]) -> Result<(), AccessError> {
        self.record(Operation::Get { key })
    }

    #[inline(always)]
    fn set(&mut self, key: &'k [u8], value: &'k [u8]) -> Result<(), AccessError> {
        self.record(Operation::Set { key, value })
    }

    #[inline(always)]
    fn delete(&mut self, key: &'k [u8]) -> Result<(), AccessError> {
        self.record(Operation::Delete { key })
    }

    #[inline(always)]
    fn push_back(&mut self, key: &'k [u8], elements: Elements<'k>) -> Result<(), AccessError> {
        self.record(Operation::PushBack { key, elements })
    }

    #[inline(always)]
    fn pop_front(&mut self, key: &'k [u8]) -> Result<(), AccessError> {
        self.record(Operation::PopFront { key })
    }
}

#[cfg(test)]
mod tests {
    use super::{AccessError, AccessSet, Unit};
    use crate::engine::operation::{Elements, OperationSink};

    #[test]
    fn an_operation_on_an_undeclared_key_is_rejected() {
        let mut access = AccessSet::default();
        access.write(b"declared");
        let mut unit = Unit::new(access);

        assert_eq!(unit.get(b"other"), Err(AccessError::Undeclared));
        assert_eq!(unit.set(b"other", b"v"), Err(AccessError::Undeclared));
        assert_eq!(unit.delete(b"other"), Err(AccessError::Undeclared));
        assert_eq!(
            unit.push_back(b"other", Elements::Slices(&[b"a"])),
            Err(AccessError::Undeclared)
        );
        assert_eq!(unit.pop_front(b"other"), Err(AccessError::Undeclared));
        assert_eq!(unit.get(b"declared"), Ok(()));
    }

    #[test]
    fn a_write_to_a_key_declared_for_reading_is_rejected() {
        let mut access = AccessSet::default();
        access.read(b"key");
        let mut unit = Unit::new(access);

        assert_eq!(unit.set(b"key", b"v"), Err(AccessError::ReadOnly));
        assert_eq!(unit.delete(b"key"), Err(AccessError::ReadOnly));
        assert_eq!(
            unit.push_back(b"key", Elements::Slices(&[b"a"])),
            Err(AccessError::ReadOnly)
        );
        assert_eq!(unit.pop_front(b"key"), Err(AccessError::ReadOnly));
        assert_eq!(unit.get(b"key"), Ok(()), "声明为读的键可以读");
    }

    #[test]
    fn an_access_set_declared_by_operations_declares_their_modes() {
        let mut access = AccessSet::default();
        access.get(b"read");
        access.set(b"set", b"v");
        access.delete(b"deleted");
        access.push_back(b"pushed", Elements::Slices(&[b"a"]));
        access.pop_front(b"popped");
        let mut unit = Unit::new(access);

        assert_eq!(unit.get(b"read"), Ok(()));
        assert_eq!(unit.set(b"set", b"v"), Ok(()));
        assert_eq!(unit.delete(b"deleted"), Ok(()));
        assert_eq!(unit.push_back(b"pushed", Elements::Slices(&[b"a"])), Ok(()));
        assert_eq!(unit.pop_front(b"popped"), Ok(()));
        assert_eq!(
            unit.set(b"read", b"v"),
            Err(AccessError::ReadOnly),
            "读操作只声明读"
        );
        assert_eq!(unit.get(b"popped"), Ok(()), "写操作声明写，也可以读");
    }

    #[test]
    fn operations_recorded_out_of_declaration_order_are_still_checked() {
        let mut access = AccessSet::default();
        access.read(b"read");
        access.write(b"written");
        access.read(b"both");
        access.write(b"both");
        let mut unit = Unit::new(access);

        assert_eq!(unit.set(b"written", b"v"), Ok(()));
        assert_eq!(unit.get(b"read"), Ok(()));
        assert_eq!(unit.set(b"read", b"v"), Err(AccessError::ReadOnly));
        assert_eq!(
            unit.delete(b"both"),
            Ok(()),
            "同一个键声明了多次时取最强的模式"
        );
        assert_eq!(unit.get(b"written"), Ok(()), "声明为写的键也可以读");
    }
}
