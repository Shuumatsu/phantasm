use std::cell::RefMut;
use std::hint;

use super::Engine;
use super::access::{Access, AccessError};
use super::coordination::{EntryAddress, FirstRemote, State};
use super::handle::Handle;
use super::operation::{Elements, Operation, Operations};
use super::outcomes::Outcomes;
use super::recorded::Recorded;

/// 准入作用域。操作按调用顺序记下；离开时取得 engine 的借用，键都在本核的单元在取结果时逐个
/// 执行，尚未取结果的操作与交接在结果析构时完成；其余单元离开之后经由句柄等各片的结果。离开
/// 之前析构即放弃准入，记下的操作一个也不执行。
#[must_use = "离开之前析构作用域即放弃准入"]
pub struct Scope<'e, 'k> {
    engine: &'e Engine,
    access: Access<'k>,
    operations: Recorded<Operation<'k>>,
}

#[must_use = "没有当场完成的单元要等句柄给出结果"]
pub enum Departed<'e, 'k> {
    /// 结果可以取了；本核的单元在取结果的同时执行。
    Complete(Outcomes<'e, 'k>),
    Pending(Handle<'e>),
}

impl<'e, 'k> Scope<'e, 'k> {
    /// 记下操作的空间按访问集的项数一次备好：访问集由操作声明时两者相等。
    #[inline(always)]
    pub(super) fn new(engine: &'e Engine, access: Access<'k>) -> Self {
        let mut operations = Recorded::default();
        operations.reserve(access.len());
        Self {
            engine,
            access,
            operations,
        }
    }

    /// 结束作用域，已调用的操作执行完毕之后单元离开：单元新建的列表在离开之前交给等待者，
    /// 单元先追加、再弹出同一列表时自己先拿到元素。
    // 内联进调用方，有操作落在别的 shard 上的一支标为冷路径：本核单元的结果才能就地构造在
    // 调用方的栈帧里，不因另一支而整体经内存搬动。
    #[inline(always)]
    pub fn depart(self) -> Departed<'e, 'k> {
        let state = self.engine.state.borrow_mut();
        if let Some(first) = state.first_remote(&self.operations) {
            hint::cold_path();
            let unit = depart_across(state, self.operations, first);
            return Departed::Pending(Handle::new(self.engine, unit));
        }
        Departed::Complete(Outcomes::local(state, self.operations))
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

impl<'k> Operations<'k> for Scope<'_, 'k> {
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

/// 单元有操作落在别的 shard 上：离开时发出各片，本核的片当场执行；返回等各片结果的条目。
// 只交回条目地址：经返回槽交回整个句柄会把调用方的另一支也拖进内存。
#[inline(never)]
fn depart_across(
    mut state: RefMut<'_, State>,
    operations: Recorded<Operation<'_>>,
    first: FirstRemote,
) -> EntryAddress {
    let (unit, effects) = state.depart_across(operations, first);
    effects.apply_after_releasing(state);
    unit
}
