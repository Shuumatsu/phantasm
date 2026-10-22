use super::access::{Access, AccessError};
use super::handle::Handle;
use super::operation::{Elements, Operation, Operations};
use super::outcomes::Outcomes;
use super::recorded::Recorded;

/// 单元：先给出访问集，再按调用顺序记下操作，访问集之外的操作被拒绝。记下操作不触及 engine，
/// 单元提交给 [`Engine::submit`](super::Engine::submit) 之后才执行；提交之前析构，记下的操作
/// 随之丢弃。
#[must_use = "单元提交之后才执行"]
pub struct Unit<'k> {
    access: Access<'k>,
    operations: Recorded<Operation<'k>>,
}

/// 提交的结果。
#[must_use = "挂起的单元要等句柄给出结果"]
pub enum Submitted<'e, 'k> {
    /// 结果可以取了；本核的单元在取结果的同时执行。
    Ready(Outcomes<'e, 'k>),
    Pending(Handle<'e>),
}

impl<'k> Unit<'k> {
    /// 记下操作的空间按访问集的项数一次备好：访问集由操作声明时两者相等。
    #[inline(always)]
    pub fn new(access: Access<'k>) -> Self {
        let mut operations = Recorded::default();
        operations.reserve(access.len());
        Self { access, operations }
    }

    #[inline(always)]
    pub(super) fn into_operations(self) -> Recorded<Operation<'k>> {
        self.operations
    }

    /// 被拒的操作不记下。
    // 内联进各操作方法，操作的种类在编译期已知，取键与访问模式的分支随之消去。
    #[inline(always)]
    fn record(&mut self, operation: Operation<'k>) -> Result<(), AccessError> {
        self.access
            .permit(self.operations.len(), operation.key(), operation.mode())?;
        self.operations.push(operation);
        Ok(())
    }
}

impl<'k> Operations<'k> for Unit<'k> {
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
