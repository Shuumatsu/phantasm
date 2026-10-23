//! 单元的结果，有两种来源：本核的单元持有站点的借用，取结果时逐个执行操作；其余单元与阻塞弹出
//! 给出已定的结果。

use std::cell::RefMut;

use bytes::Bytes;

use super::operation::{Operation, Outcome, OwnedOutcomes, WrongType};
use super::site::Site;
use super::two_field_vec::{self, TwoFieldVec};

/// 单元各操作的结果，按调用顺序逐个取出；取法与操作不对应是调用方的缺陷，直接 panic。
///
/// 本核单元的 `got` 读到的值借自存储，所以析构之前一直持有站点的借用。析构时执行余下的操作，
/// 再收尾：把单元新建的列表交接给等待者。提交之后单元执行到底，与有没有取结果无关。
pub struct Outcomes<'e, 'k>(Source<'e, 'k>);

enum Source<'e, 'k> {
    Executing(Execution<'e, 'k>),
    /// 已定的结果，按调用顺序排好。
    Owned {
        outcomes: <OwnedOutcomes as IntoIterator>::IntoIter,
        /// 最近一次 `got` 借出的值。
        lent: Option<Bytes>,
    },
}

struct Execution<'e, 'k> {
    /// 析构时先放回借用，再唤醒交接完成的句柄。
    site: Option<RefMut<'e, Site>>,
    operations: two_field_vec::IntoIter<Operation<'k>>,
}

impl<'e, 'k> Outcomes<'e, 'k> {
    #[inline]
    pub(super) fn executing(
        site: RefMut<'e, Site>,
        operations: TwoFieldVec<Operation<'k>>,
    ) -> Self {
        Self(Source::Executing(Execution {
            site: Some(site),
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
            Source::Executing(execution) => execution.execute(),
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

impl Execution<'_, '_> {
    /// 按调用顺序执行下一个操作。
    #[inline(always)]
    fn execute(&mut self) -> Outcome<&[u8]> {
        let operation = self.operations.next().unwrap_or_else(|| mismatched());
        self.site
            .as_mut()
            .expect("借用一直持有到析构")
            .execute(operation)
    }
}

impl Drop for Execution<'_, '_> {
    #[inline]
    fn drop(&mut self) {
        let Some(site) = self.site.take() else {
            return;
        };
        // 结果都取了、单元也没有新建列表时，析构只是放回借用。
        if !self.operations.is_empty() || site.has_created_lists() {
            run_remaining(site, &mut self.operations);
        }
    }
}

/// 执行余下的操作，交接单元新建的列表，放回借用之后再唤醒。
#[cold]
fn run_remaining(
    mut site: RefMut<'_, Site>,
    remaining: &mut two_field_vec::IntoIter<Operation<'_>>,
) {
    site.run_remaining(remaining).apply_after_releasing(site);
}

#[cold]
#[track_caller]
fn mismatched() -> ! {
    panic!("取结果的次序与单元的操作不符")
}
