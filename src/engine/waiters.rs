use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;

use super::store::KeyValueStore;
use crate::runtime::timers::{Sleep, sleep_until};

/// 每个键的队列按阻塞先后排序：Redis 要求最早阻塞的客户端最先拿到元素。
#[derive(Debug, Default)]
pub(super) struct ListWaiters {
    by_key: HashMap<Bytes, VecDeque<Rc<ListWaiter>>>,
}

impl ListWaiters {
    /// 调用方必须刚确认列表为空且其间没有别的操作：否则中间新建的列表交接时它尚未
    /// 登记，之后也不会再被唤醒。
    pub(super) fn register(
        waiters: &Rc<RefCell<Self>>,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> BlockingPop {
        let waiter = Rc::new(ListWaiter {
            delivered: RefCell::new(None),
            waker: RefCell::new(None),
            abandoned: Cell::new(false),
        });

        let key = Bytes::copy_from_slice(key);
        waiters
            .borrow_mut()
            .by_key
            .entry(key.clone())
            .or_default()
            .push_back(Rc::clone(&waiter));

        BlockingPop {
            waiters: Rc::clone(waiters),
            key,
            waiter,
            deadline: deadline.map(sleep_until),
        }
    }

    pub(super) fn hand_off(&mut self, key: &[u8], store: &mut KeyValueStore) {
        let Some(queue) = self.by_key.get_mut(key) else {
            return;
        };

        while let Some(front) = queue.front() {
            if front.abandoned.get() {
                queue.pop_front();
                continue;
            }
            // 键已不是列表时等待者继续阻塞，与 Redis 一致。
            let Ok(Some(element)) = store.pop_front(key) else {
                break;
            };
            let waiter = queue.pop_front().expect("刚刚还在队首");
            waiter.deliver(element);
        }

        if queue.is_empty() {
            self.by_key.remove(key);
        }
    }

    #[cfg(test)]
    pub(super) fn tracked_key_count(&self) -> usize {
        self.by_key.len()
    }

    fn remove_waiter(&mut self, key: &Bytes, waiter: &Rc<ListWaiter>) {
        let Some(queue) = self.by_key.get_mut(key) else {
            return;
        };
        queue.retain(|queued| !Rc::ptr_eq(queued, waiter));
        if queue.is_empty() {
            self.by_key.remove(key);
        }
    }
}

#[derive(Debug)]
struct ListWaiter {
    /// 交接时直接放入元素再唤醒：唤醒后自行弹出会与其他客户端竞争，破坏 FIFO。
    delivered: RefCell<Option<Bytes>>,
    waker: RefCell<Option<Waker>>,
    abandoned: Cell<bool>,
}

impl ListWaiter {
    fn deliver(&self, element: Bytes) {
        self.delivered.replace(Some(element));
        let waker = self.waker.borrow_mut().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// 元素交接之后、被轮询之前客户端断开，元素随之丢失；Redis 同样如此。
pub struct BlockingPop {
    waiters: Rc<RefCell<ListWaiters>>,
    key: Bytes,
    waiter: Rc<ListWaiter>,
    deadline: Option<Sleep>,
}

impl BlockingPop {
    pub fn key(&self) -> &Bytes {
        &self.key
    }
}

impl Future for BlockingPop {
    /// `Some` 是拿到的元素，`None` 是超时。
    type Output = Option<Bytes>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        // 送达优先于超时：元素已从列表取走。
        if let Some(element) = this.waiter.delivered.borrow_mut().take() {
            return Poll::Ready(Some(element));
        }
        if let Some(deadline) = &mut this.deadline
            && Pin::new(deadline).poll(context).is_ready()
        {
            return Poll::Ready(None);
        }
        this.waiter.waker.replace(Some(context.waker().clone()));
        Poll::Pending
    }
}

impl Drop for BlockingPop {
    fn drop(&mut self) {
        self.waiter.abandoned.set(true);
        // 主动摘除，以免反复阻塞再断开让登记表无界增长；标记仍要打，借不到时交接靠它
        // 跳过。
        if let Ok(mut waiters) = self.waiters.try_borrow_mut() {
            waiters.remove_waiter(&self.key, &self.waiter);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;

    use super::ListWaiters;
    use crate::engine::KeyValueStore;
    use crate::runtime::executor::{run_ready_tasks, spawn};
    use crate::runtime::timers::wake_expired;

    type Registry = Rc<RefCell<ListWaiters>>;
    type Outcomes = Rc<RefCell<Vec<(&'static str, Option<Bytes>)>>>;

    fn registry() -> Registry {
        Registry::default()
    }

    fn block(
        registry: &Registry,
        outcomes: &Outcomes,
        name: &'static str,
        key: &[u8],
        deadline: Option<Instant>,
    ) {
        let blocking = ListWaiters::register(registry, key, deadline);
        let outcomes = Rc::clone(outcomes);
        spawn(async move {
            let element = blocking.await;
            outcomes.borrow_mut().push((name, element));
        })
        .detach();
        run_ready_tasks();
    }

    fn hand_off(registry: &Registry, store: &mut KeyValueStore, key: &[u8]) {
        registry.borrow_mut().hand_off(key, store);
        run_ready_tasks();
    }

    #[test]
    fn elements_go_to_the_longest_waiting_client() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let mut store = KeyValueStore::new();

        block(&registry, &outcomes, "first", b"list", None);
        block(&registry, &outcomes, "second", b"list", None);
        assert!(outcomes.borrow().is_empty());

        store.push_back(b"list", &[b"a"]).unwrap();
        hand_off(&registry, &mut store, b"list");

        assert_eq!(
            *outcomes.borrow(),
            [("first", Some(Bytes::from_static(b"a")))],
            "Redis 语义：最早阻塞的客户端最先拿到元素"
        );
        assert_eq!(store.list_length(b"list"), Ok(0), "元素必须被真正取走");

        store.push_back(b"list", &[b"b"]).unwrap();
        hand_off(&registry, &mut store, b"list");
        assert_eq!(
            outcomes.borrow()[1],
            ("second", Some(Bytes::from_static(b"b")))
        );
    }

    #[test]
    fn one_push_of_many_elements_serves_many_waiters() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let mut store = KeyValueStore::new();

        block(&registry, &outcomes, "first", b"list", None);
        block(&registry, &outcomes, "second", b"list", None);

        store.push_back(b"list", &[b"a", b"b", b"c"]).unwrap();
        hand_off(&registry, &mut store, b"list");

        assert_eq!(outcomes.borrow().len(), 2);
        assert_eq!(store.list_length(b"list"), Ok(1), "多出来的元素留在列表里");
    }

    #[test]
    fn a_waiter_times_out_with_no_element() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let deadline = Instant::now() + Duration::from_secs(5);

        block(&registry, &outcomes, "only", b"list", Some(deadline));
        assert!(outcomes.borrow().is_empty());

        wake_expired(deadline);
        run_ready_tasks();
        assert_eq!(*outcomes.borrow(), [("only", None)]);
    }

    #[test]
    fn a_delivered_element_beats_a_deadline_that_expires_at_the_same_time() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let mut store = KeyValueStore::new();
        let deadline = Instant::now() + Duration::from_secs(5);

        block(&registry, &outcomes, "only", b"list", Some(deadline));

        store.push_back(b"list", &[b"a"]).unwrap();
        registry.borrow_mut().hand_off(b"list", &mut store);
        wake_expired(deadline);
        run_ready_tasks();

        assert_eq!(
            *outcomes.borrow(),
            [("only", Some(Bytes::from_static(b"a")))],
            "元素已经从列表里取走了，超时返回 null 会把它丢掉"
        );
    }

    #[test]
    fn a_deregistered_waiter_passes_its_place_to_the_next_in_line() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let mut store = KeyValueStore::new();

        let abandoning = ListWaiters::register(&registry, b"list", None);
        block(&registry, &outcomes, "next", b"list", None);
        drop(abandoning);

        store.push_back(b"list", &[b"a"]).unwrap();
        hand_off(&registry, &mut store, b"list");

        assert_eq!(
            *outcomes.borrow(),
            [("next", Some(Bytes::from_static(b"a")))],
            "已注销的等待者不能吞掉元素"
        );
    }

    #[test]
    fn waiters_stay_blocked_when_the_key_becomes_a_string() {
        let registry = registry();
        let outcomes = Outcomes::default();
        let mut store = KeyValueStore::new();

        block(&registry, &outcomes, "only", b"list", None);
        store.set(b"list", b"not a list");
        hand_off(&registry, &mut store, b"list");

        assert!(
            outcomes.borrow().is_empty(),
            "键被改成 string 时等待者继续阻塞，与 Redis 一致"
        );
    }

    #[test]
    fn cancelled_waiters_do_not_leak_registry_entries() {
        let registry = registry();
        for index in 0..64 {
            let key = format!("key-{index}");
            drop(ListWaiters::register(&registry, key.as_bytes(), None));
        }
        assert_eq!(
            registry.borrow().tracked_key_count(),
            0,
            "等待者取消时必须主动摘除，否则登记表会无界增长"
        );
    }
}
