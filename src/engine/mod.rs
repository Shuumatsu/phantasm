//! 本核的 engine：单元提交之后执行，没有当场完成的单元与阻塞弹出以句柄等待。
//!
//! 单元先给出访问集，再按调用顺序记下操作，访问集之外的操作被拒绝；记下操作不触及 engine。
//! 提交时取得 engine 的一次借用，本核单元的操作都在这次借用之内执行：取结果时逐个执行，尚未
//! 取结果的在结果析构时执行，随后单元离开，新建的列表交给等待者，借用放回。提交之前析构单元，
//! 记下的操作随之丢弃。
//!
//! 内部分为协调与 shard 两部分：shard 拥有键值存储与等待者；协调持有在途表，没有当场完成的
//! 单元各占一个条目，结局经由条目交给句柄并以 waker 通知。门面的每个方法都在一次借用之内
//! 完成状态转移；本核单元的这次借用随 [`Outcomes`] 交给调用方，所以 [`Submitted`] 与
//! [`Outcomes`] 都不能跨越 await 持有。轮询换下的与句柄取走结局或析构时取下的 waker 在借用
//! 之外析构，完成的句柄在借用之外唤醒。
//!
//! 协调按操作的键路由：键都在本核的单元同步完成；其余单元提交时每个远端 shard 的操作合成一条
//! `Admit`，本核的片当场执行，各片结果随 `Granted` 回来后按调用顺序交给句柄。键在远端的阻塞
//! 弹出在所属的 shard 上加入等待者；撤销经 `Revoke` 往返，交接的元素随 `Delivery` 送回本核。
//! 句柄取走结局或析构之后条目转为无主，预期的消息到齐后回收。
//!
//! 期限、对端关闭与断开的检测属于上层，这里不读取时钟。只认识键、值与其上的操作，不认识命令名
//! 与 RESP。

mod access;
mod coordination;
mod handle;
mod operation;
mod outcomes;
mod recorded;
mod shard;
#[cfg(test)]
pub(crate) mod testing;
mod unit;

use std::cell::{RefCell, RefMut};
use std::hint;
use std::rc::Rc;

use smallvec::smallvec;

pub use access::{Access, AccessError};
use coordination::{Effects, EntryAddress, FirstRemote, PopStart, State};
pub use coordination::{Message, shard_of};
pub use handle::Handle;
pub use operation::{Elements, Operations};
use operation::{Operation, Outcome};
pub use outcomes::Outcomes;
use recorded::Recorded;
pub use shard::WrongType;
pub use unit::{Submitted, Unit};

use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;

/// 本核的 engine 门面。
pub struct Engine {
    state: RefCell<State>,
}

impl Engine {
    /// 单核部署：路由恒为本核。
    pub fn new() -> Self {
        Self {
            state: RefCell::new(State::new()),
        }
    }

    /// 多核部署中的一个核：键按 [`shard_of`] 路由，远端 shard 的操作经邮箱往返；核号与核数
    /// 取自邮箱。
    pub fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>) -> Self {
        Self {
            state: RefCell::new(State::with_mailbox(mailbox)),
        }
    }

    /// 提交单元：键都在本核时结果当场可取；否则发出各片，返回等各片结果的句柄。单元的操作执行
    /// 完毕之后单元离开，新建的列表在离开之前交给等待者，单元先追加、再弹出同一列表时自己先拿到
    /// 元素。
    // 内联进调用方，有操作落在别的 shard 上的一支标为冷路径：本核单元的结果才能就地构造在
    // 调用方的栈帧里，不因另一支而整体经内存搬动。
    #[inline(always)]
    pub fn submit<'k>(&self, unit: Unit<'k>) -> Submitted<'_, 'k> {
        let operations = unit.into_operations();
        let state = self.state.borrow_mut();
        if let Some(first) = state.first_remote(&operations) {
            hint::cold_path();
            let address = submit_across(state, operations, first);
            return Submitted::Pending(Handle::new(self, address));
        }
        Submitted::Ready(Outcomes::local(state, operations))
    }

    /// 按单 shard 单元执行：弹出，或者在同一步加入等待者，随即离开；此后新建的列表一定交接
    /// 给它。
    // 不内联进请求的处理：阻塞弹出连同键在远端时的 `Admit` 不在热路径上，内联进去会打乱 GET、
    // SET 那一支的寄存器分配与栈帧布局。
    #[inline(never)]
    pub fn pop_front_or_wait(&self, key: &[u8]) -> Submitted<'_, 'static> {
        let start = self.state.borrow_mut().pop_front_or_wait(key);
        match start {
            PopStart::Popped(popped) => {
                let outcome = Outcome::PopFront(popped.map(Some));
                Submitted::Ready(Outcomes::owned(smallvec![outcome]))
            }
            PopStart::Pending(address) => Submitted::Pending(Handle::new(self, address)),
        }
    }

    /// 处理别的核经邮箱发来的一条消息；每个发送核的消息按它发出的次序逐条交来。完成的句柄在
    /// 借用之外唤醒。
    pub fn receive(&self, from: CoreId, message: Message) {
        self.transition(|state| ((), state.receive(from, message)));
    }

    /// 在一次借用之内完成状态转移，放回借用之后再施加它交回的效果。
    fn transition<R>(&self, step: impl FnOnce(&mut State) -> (R, Effects)) -> R {
        let mut state = self.state.borrow_mut();
        let (result, effects) = step(&mut state);
        effects.apply_after_releasing(state);
        result
    }

    /// 在途表为空，shard 上没有等待者。
    #[cfg(test)]
    pub(crate) fn is_quiescent(&self) -> bool {
        self.state.borrow().is_quiescent()
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

/// 单元有操作落在别的 shard 上：发出各片，本核的片当场执行；返回等各片结果的条目。
// 只交回条目地址：经返回槽交回整个句柄会把调用方的另一支也拖进内存。
#[inline(never)]
fn submit_across(
    mut state: RefMut<'_, State>,
    operations: Recorded<Operation<'_>>,
    first: FirstRemote,
) -> EntryAddress {
    let (unit, effects) = state.submit_across(operations, first);
    effects.apply_after_releasing(state);
    unit
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::sync::Arc;
    use std::task::Waker;

    use super::testing::{
        Reentry, complete, flagged, get, poll, pop, popped, push, reentering, wait,
    };
    use super::{Access, Elements, Engine, Operations, Submitted, Unit, WrongType};

    #[test]
    fn a_hand_off_follows_registration_order_and_leaves_the_rest_waiting() {
        let engine = Engine::new();
        let mut waiters: Vec<_> = (0..3).map(|_| wait(&engine, b"list")).collect();
        let flags: Vec<_> = waiters.iter_mut().map(flagged).collect();

        push(&engine, b"list", &[b"a", b"b"]);
        assert!(flags[0].is_set() && flags[1].is_set());
        assert!(!flags[2].is_set(), "元素只够前两个等待者");
        assert_eq!(popped(&mut waiters[0]).as_deref(), Some(&b"a"[..]));
        assert_eq!(popped(&mut waiters[1]).as_deref(), Some(&b"b"[..]));
        assert!(poll(&mut waiters[2], &Waker::from(Arc::clone(&flags[2]))).is_pending());

        push(&engine, b"list", &[b"c", b"d"]);
        assert!(flags[2].is_set());
        assert_eq!(popped(&mut waiters[2]).as_deref(), Some(&b"c"[..]));
        assert_eq!(pop(&engine, b"list").unwrap().as_deref(), Some(&b"d"[..]));
        drop(waiters);
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_unit_pops_its_own_push_before_waiters_do() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
        let flag = flagged(&mut waiter);

        let mut access = Access::default();
        access.write(b"list");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.push_back(b"list", Elements::Borrowed(&[b"a"]))
            .unwrap();
        unit.pop_front(b"list").unwrap();
        let mut outcomes = complete(engine.submit(unit));
        assert_eq!(outcomes.pushed(), Ok(1));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        drop(outcomes);

        assert!(!flag.is_set());
        assert!(
            poll(&mut waiter, Waker::noop()).is_pending(),
            "元素已被单元自己取走，等待者仍在等"
        );
    }

    #[test]
    fn a_list_recreated_within_one_unit_still_reaches_the_waiter() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");

        let mut access = Access::default();
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.push_back(b"list", Elements::Borrowed(&[b"a"]))
            .unwrap();
        unit.pop_front(b"list").unwrap();
        unit.push_back(b"list", Elements::Borrowed(&[b"b"]))
            .unwrap();
        let mut outcomes = complete(engine.submit(unit));
        assert_eq!(outcomes.pushed(), Ok(1));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"b"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_waiter_keeps_waiting_when_the_key_is_no_longer_a_list() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"key");

        let mut access = Access::default();
        access.write(b"key");
        let mut unit = Unit::new(access);
        unit.push_back(b"key", Elements::Borrowed(&[b"a"])).unwrap();
        unit.set(b"key", b"string").unwrap();
        drop(engine.submit(unit));

        assert!(poll(&mut waiter, Waker::noop()).is_pending());
        let Submitted::Ready(mut outcomes) = engine.pop_front_or_wait(b"key") else {
            panic!("键不是列表时不加入等待者")
        };
        assert_eq!(outcomes.popped(), Err(WrongType));
    }

    #[test]
    fn a_revocation_after_the_hand_off_still_yields_the_element() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
        push(&engine, b"list", &[b"a"]);

        waiter.revoke();
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_revoked_wait_completes_empty() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
        let flag = flagged(&mut waiter);

        waiter.revoke();
        assert!(!flag.is_set(), "撤销本身不唤醒，结果由之后的轮询取得");
        assert_eq!(popped(&mut waiter), None);
        assert!(engine.is_quiescent());

        push(&engine, b"list", &[b"a"]);
        assert_eq!(
            pop(&engine, b"list").unwrap().as_deref(),
            Some(&b"a"[..]),
            "撤销之后的元素留在列表里"
        );
    }

    #[test]
    fn a_dropped_handle_leaves_the_queue() {
        let engine = Engine::new();
        let abandoned = wait(&engine, b"list");
        let mut waiter = wait(&engine, b"list");
        drop(abandoned);

        push(&engine, b"list", &[b"a"]);
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());

        let handed_off = wait(&engine, b"list");
        push(&engine, b"list", &[b"b"]);
        drop(handed_off);
        assert!(engine.is_quiescent(), "交接之后析构句柄，元素随之丢弃");
        assert_eq!(pop(&engine, b"list"), Ok(None));
    }

    #[test]
    fn a_unit_dropped_before_submission_executes_nothing() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");

        let mut access = Access::default();
        access.write(b"key");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.set(b"key", b"value").unwrap();
        unit.push_back(b"list", Elements::Borrowed(&[b"a"]))
            .unwrap();
        drop(unit);

        assert_eq!(get(&engine, b"key"), None);
        assert!(poll(&mut waiter, Waker::noop()).is_pending());
    }

    #[test]
    fn outcomes_left_unread_still_execute_and_hand_off() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");

        let mut access = Access::default();
        access.write(b"key");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.set(b"key", b"value").unwrap();
        unit.push_back(b"list", Elements::Borrowed(&[b"a"]))
            .unwrap();
        drop(engine.submit(unit));

        assert_eq!(get(&engine, b"key").as_deref(), Some(&b"value"[..]));
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
    }

    #[test]
    fn a_hand_off_wakes_the_waiter_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = wait(&engine, b"list");

        assert!(poll(&mut waiter, &reentering()).is_pending());
        assert!(poll(&mut waiter, &reentering()).is_pending());
        assert_eq!(reentry.count(), 1, "换下的 waker 在借用之外析构");

        push(&engine, b"list", &[b"a"]);
        assert_eq!(reentry.count(), 3, "交接完成的 waker 在借用之外唤醒并析构");
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
    }

    #[test]
    fn a_revoked_wait_releases_its_waker_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = wait(&engine, b"list");
        assert!(poll(&mut waiter, &reentering()).is_pending());

        waiter.revoke();
        assert_eq!(reentry.count(), 0, "撤销本身不碰 waker");
        assert_eq!(popped(&mut waiter), None);
        assert_eq!(reentry.count(), 1, "取走结局时登记的 waker 在借用之外析构");
    }

    #[test]
    fn a_dropped_handle_releases_its_waker_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = wait(&engine, b"list");
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时登记的 waker 在借用之外析构");
        assert!(engine.is_quiescent());
    }
}
