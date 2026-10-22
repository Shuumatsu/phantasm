use std::cell::RefMut;

use bytes::Bytes;

use super::coordination::State;
use super::operation::{Operation, Outcome, OwnedOutcomes};
use super::recorded::{self, Recorded};
use super::shard::WrongType;

/// 单元各操作的结果，按调用顺序逐个取出；取法与操作不对应是调用方的缺陷，直接 panic。
///
/// 本核的单元在取结果的同时执行，`got` 读到的值直接借自存储，所以析构之前 engine 一直借着。
/// 析构时单元离开：执行尚未取结果的操作，再把单元新建的列表交给等待者。提交之后单元执行到底，
/// 与有没有取结果无关。
pub struct Outcomes<'e, 'k>(Source<'e, 'k>);

enum Source<'e, 'k> {
    Local(LocalUnit<'e, 'k>),
    /// 已定的结果，按调用顺序排好。
    Owned {
        outcomes: <OwnedOutcomes as IntoIterator>::IntoIter,
        /// 最近一次 `got` 借出的值。
        lent: Option<Bytes>,
    },
}

struct LocalUnit<'e, 'k> {
    /// 析构时先放回借用，再唤醒交接完成的句柄。
    state: Option<RefMut<'e, State>>,
    operations: recorded::IntoIter<Operation<'k>>,
}

impl<'e, 'k> Outcomes<'e, 'k> {
    #[inline]
    pub(super) fn local(state: RefMut<'e, State>, operations: Recorded<Operation<'k>>) -> Self {
        Self(Source::Local(LocalUnit {
            state: Some(state),
            operations: operations.into_iter(),
        }))
    }

    pub(super) fn owned(outcomes: OwnedOutcomes) -> Self {
        Self(Source::Owned {
            outcomes: outcomes.into_iter(),
            lent: None,
        })
    }

    #[inline]
    pub fn got(&mut self) -> Result<Option<&[u8]>, WrongType> {
        match self.next() {
            Outcome::Get(value) => value,
            _ => mismatched(),
        }
    }

    #[inline]
    pub fn stored(&mut self) {
        match self.next() {
            Outcome::Set => {}
            _ => mismatched(),
        }
    }

    #[inline]
    pub fn deleted(&mut self) -> bool {
        match self.next() {
            Outcome::Delete(removed) => removed,
            _ => mismatched(),
        }
    }

    #[inline]
    pub fn pushed(&mut self) -> Result<usize, WrongType> {
        match self.next() {
            Outcome::PushBack(length) => length,
            _ => mismatched(),
        }
    }

    #[inline]
    pub fn popped(&mut self) -> Result<Option<Bytes>, WrongType> {
        match self.next() {
            Outcome::PopFront(element) => element,
            _ => mismatched(),
        }
    }

    /// 按调用顺序的下一个结果；已定的结果里读到的值放进 `lent` 再借出。
    #[inline(always)]
    fn next(&mut self) -> Outcome<&[u8]> {
        match &mut self.0 {
            Source::Local(unit) => unit.execute(),
            Source::Owned { outcomes, lent } => {
                match outcomes.next().unwrap_or_else(|| mismatched()) {
                    Outcome::Get(Ok(value)) => {
                        *lent = value;
                        Outcome::Get(Ok(lent.as_deref()))
                    }
                    Outcome::Get(Err(wrong_type)) => Outcome::Get(Err(wrong_type)),
                    Outcome::Set => Outcome::Set,
                    Outcome::Delete(removed) => Outcome::Delete(removed),
                    Outcome::PushBack(length) => Outcome::PushBack(length),
                    Outcome::PopFront(element) => Outcome::PopFront(element),
                }
            }
        }
    }
}

impl LocalUnit<'_, '_> {
    /// 按调用顺序执行下一个操作。
    #[inline(always)]
    fn execute(&mut self) -> Outcome<&[u8]> {
        let operation = self.operations.next().unwrap_or_else(|| mismatched());
        self.state
            .as_mut()
            .expect("借用一直持有到析构")
            .execute(operation)
    }
}

impl Drop for LocalUnit<'_, '_> {
    #[inline]
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        // 结果都取了、单元也没有新建列表时，离开只是放回借用。
        if !self.operations.is_empty() || state.has_created_lists() {
            depart(state, &mut self.operations);
        }
    }
}

/// 执行没取结果的操作，交接单元新建的列表，放回借用之后再唤醒。
#[cold]
fn depart(mut state: RefMut<'_, State>, unread: &mut recorded::IntoIter<Operation<'_>>) {
    state.depart(unread).apply_after_releasing(state);
}

#[cold]
#[track_caller]
fn mismatched() -> ! {
    panic!("取结果的次序与单元的操作不符")
}
