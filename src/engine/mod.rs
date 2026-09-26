//! 数据模型与执行语义。
//!
//! 只认识键、值和对它们的操作：不认识命令名，也不认识 RESP。单线程独占，因此
//! 没有任何锁。

mod store;
mod value;
mod waiters;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Instant;

use bytes::Bytes;

pub use store::{KeyValueStore, WrongType};
pub use waiters::BlockingPop;
use waiters::ListWaiters;

/// 所有连接共享的存储与阻塞等待者。
///
/// 单线程独占，所以 `RefCell` 的借用只要不跨越 await 就绝不会冲突——而原子单元
/// 全程没有 await 点。跨 await 持有借用由 `clippy::await_holding_refcell_ref`
/// 挡住（见 `Cargo.toml`）。
pub struct Engine {
    store: RefCell<KeyValueStore>,
    waiters: Rc<RefCell<ListWaiters>>,
}

/// [`Engine::pop_front_or_wait`] 的结果。
pub enum PopOrWait {
    /// 列表非空，已弹出队首。
    Popped(Bytes),
    /// 列表为空，已登记为等待者。
    Wait(BlockingPop),
}

impl Engine {
    pub fn new() -> Self {
        Self {
            store: RefCell::new(KeyValueStore::new()),
            waiters: Rc::default(),
        }
    }

    /// 执行一个原子单元：单条命令，或整个事务。
    ///
    /// 单元内没有 await 点，别的客户端插不进来，原子性是免费的。`R` 不能借用
    /// 存储，读出的数据要在 `run` 里就地用掉（编码进响应），因此是零拷贝。
    ///
    /// 单元结束后，把单元内新建的列表交给阻塞的等待者。交接必须等整个单元结束：
    /// 单元先追加、再弹出同一个列表时，自己的弹出必须先拿到元素。
    pub fn atomically<R>(&self, run: impl FnOnce(&mut KeyValueStore) -> R) -> R {
        let mut store = self.store.borrow_mut();
        let result = run(&mut store);

        let created = store.take_created_lists();
        if !created.is_empty() {
            let mut waiters = self.waiters.borrow_mut();
            // 同一单元里"建、删、再建"会记两次；交接幂等，无需去重。
            for key in &created {
                waiters.hand_off(key, &mut store);
            }
        }
        store.recycle_created_lists(created);
        result
    }

    /// 弹出队首；列表为空时登记为等待者，`deadline` 为 `None` 表示一直等。
    ///
    /// 判空与登记在同一次调用里完成。两者之间若插进一次新建列表，交接时它还没
    /// 登记，登记后又再没有新建来唤醒它，它会对着非空列表一直等。
    pub fn pop_front_or_wait(
        &self,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> Result<PopOrWait, WrongType> {
        Ok(match self.atomically(|store| store.pop_front(key))? {
            Some(element) => PopOrWait::Popped(element),
            None => PopOrWait::Wait(ListWaiters::register(&self.waiters, key, deadline)),
        })
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use bytes::Bytes;

    use super::{Engine, PopOrWait, WrongType};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    /// 等待者拿到的结果：外层 `None` 表示还在等。
    type Received = Rc<RefCell<Option<Option<Bytes>>>>;

    /// 在空列表 `key` 上阻塞一个等待者。
    fn block(engine: &Engine, key: &[u8]) -> Received {
        let Ok(PopOrWait::Wait(blocking)) = engine.pop_front_or_wait(key, None) else {
            panic!("列表应当为空")
        };
        let received = Received::default();
        let sink = Rc::clone(&received);
        spawn(async move {
            *sink.borrow_mut() = Some(blocking.await);
        })
        .detach();
        run_ready_tasks();
        received
    }

    #[test]
    fn a_list_created_in_a_unit_goes_to_the_waiter() {
        let engine = Engine::new();
        let received = block(&engine, b"list");

        let length = engine.atomically(|store| store.push_back(b"list", &[b"a"]));
        assert_eq!(length, Ok(1));
        run_ready_tasks();

        assert_eq!(*received.borrow(), Some(Some(Bytes::from_static(b"a"))));
        assert_eq!(
            engine.atomically(|store| store.key_count()),
            0,
            "交给等待者的元素必须真正被取走"
        );
    }

    #[test]
    fn a_unit_sees_its_own_push_before_waiters_do() {
        let engine = Engine::new();
        let received = block(&engine, b"list");

        let popped = engine.atomically(|store| {
            store.push_back(b"list", &[b"a"]).unwrap();
            store.pop_front(b"list").unwrap()
        });
        assert_eq!(popped.as_deref(), Some(&b"a"[..]));
        run_ready_tasks();

        assert!(
            received.borrow().is_none(),
            "元素已被单元自己取走，等待者应当继续等"
        );
    }

    #[test]
    fn a_list_recreated_within_one_unit_still_reaches_the_waiter() {
        let engine = Engine::new();
        let received = block(&engine, b"list");

        engine.atomically(|store| {
            store.push_back(b"list", &[b"a"]).unwrap();
            store.pop_front(b"list").unwrap();
            store.push_back(b"list", &[b"b"]).unwrap();
        });
        run_ready_tasks();

        assert_eq!(*received.borrow(), Some(Some(Bytes::from_static(b"b"))));
    }

    #[test]
    fn pop_front_or_wait_pops_without_registering_when_the_list_is_not_empty() {
        let engine = Engine::new();
        engine
            .atomically(|store| store.push_back(b"list", &[b"a"]))
            .unwrap();

        let outcome = engine.pop_front_or_wait(b"list", None);
        assert!(matches!(outcome, Ok(PopOrWait::Popped(element)) if element == b"a"[..]));
        assert_eq!(engine.waiters.borrow().tracked_key_count(), 0);
    }

    #[test]
    fn pop_front_or_wait_on_a_string_reports_wrong_type_without_registering() {
        let engine = Engine::new();
        engine.atomically(|store| store.set(b"key", b"v"));

        assert!(matches!(
            engine.pop_front_or_wait(b"key", None),
            Err(WrongType)
        ));
        assert_eq!(engine.waiters.borrow().tracked_key_count(), 0);
    }
}
