//! `BLPOP` 的等待者登记表。

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;

use crate::runtime::timers::{Sleep, sleep_until};
use crate::store::KeyValueStore;

/// 按键组织的 `BLPOP` 等待队列。
///
/// 队列内按阻塞先后排序：Redis 语义要求最早阻塞的客户端最先拿到元素。
#[derive(Debug, Default)]
pub struct ListWaiterRegistry {
    by_key: HashMap<Bytes, VecDeque<Rc<ListWaiter>>>,
}

impl ListWaiterRegistry {
    /// 登记一个等待者。
    ///
    /// 调用前必须已经确认列表为空——否则应当走 `LPOP` 的快路径直接返回。
    pub fn block_on_key(
        registry: &Rc<RefCell<Self>>,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> BlockingPop {
        let waiter = Rc::new(ListWaiter {
            delivered: RefCell::new(None),
            waker: RefCell::new(None),
            abandoned: Cell::new(false),
        });

        // 阻塞路径不是热路径（客户端正在等），一次键拷贝无关紧要。
        let key = Bytes::copy_from_slice(key);
        registry
            .borrow_mut()
            .by_key
            .entry(key.clone())
            .or_default()
            .push_back(Rc::clone(&waiter));

        BlockingPop {
            registry: Rc::clone(registry),
            key,
            waiter,
            deadline: deadline.map(sleep_until),
        }
    }

    /// 把 `key` 上现有的元素依次交给等待最久的客户端。
    ///
    /// 在命令（或整个 `EXEC`）执行完之后调用，而不是在 `RPUSH` 内部立刻调用。
    /// 否则 `MULTI; RPUSH k a; LPOP k; EXEC` 里阻塞的客户端会抢在事务自己的
    /// `LPOP` 之前拿到元素。
    pub fn hand_off(&mut self, key: &[u8], store: &mut KeyValueStore) {
        let Some(queue) = self.by_key.get_mut(key) else {
            return;
        };

        while let Some(front) = queue.front() {
            if front.abandoned.get() {
                queue.pop_front();
                continue;
            }
            // 先确认有元素再摘等待者，否则会把元素弹出来又没人接收。
            // 键被 `SET` 改成 string 时返回 WRONGTYPE，等待者继续阻塞——与
            // Redis 一致。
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

    /// 当前登记的键数。用于断言等待者不会泄漏。
    #[cfg(test)]
    pub fn tracked_key_count(&self) -> usize {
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

/// 一个正在等某个列表变为非空的客户端。
#[derive(Debug)]
struct ListWaiter {
    /// `RPUSH` 把元素**直接**塞进这里再唤醒。
    ///
    /// 如果改成"唤醒后让它自己去 `LPOP`"，被唤醒的客户端会与其他客户端的
    /// `LPOP` 竞争同一个元素：既需要重试循环，也破坏了 FIFO 公平。
    delivered: RefCell<Option<Bytes>>,
    waker: RefCell<Option<Waker>>,
    /// 等待者已放弃（超时或连接关闭）。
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

/// `BLPOP` 的等待 future。
///
/// 超时直接内置而不用组合子：一个状态机比"race 两个 future"少一层，而且能明确
/// 表达"同一时刻既送到了元素又到了超时，元素优先"这条语义。
///
/// # 元素可能随客户端一起消失
///
/// 如果元素已经交接给某个等待者、而该等待者在被轮询之前就消失了（连接断开），
/// 元素会随之丢掉。这与 Redis 相同：`serveClientBlockedOnList` 把元素写进客户端
/// 的输出缓冲之后，客户端断开同样会让它一起没。非事务性的阻塞弹出无法避免这个
/// 窗口。
pub struct BlockingPop {
    registry: Rc<RefCell<ListWaiterRegistry>>,
    key: Bytes,
    waiter: Rc<ListWaiter>,
    /// `None` 表示 `timeout 0`，一直等。
    deadline: Option<Sleep>,
}

impl Future for BlockingPop {
    /// `Some` 是拿到的元素，`None` 是超时。
    type Output = Option<Bytes>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        // 先看有没有送到，再看超时：同一时刻两者都成立时元素优先。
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
        // 主动摘除而不只是打标记：否则客户端反复对随机键 `BLPOP` 再断开，就能
        // 让登记表无界增长。标记仍然要打——万一这里借不到，交接时还能跳过。
        if let Ok(mut registry) = self.registry.try_borrow_mut() {
            registry.remove_waiter(&self.key, &self.waiter);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;

    use super::ListWaiterRegistry;
    use crate::runtime::executor::{run_ready_tasks, spawn};
    use crate::runtime::timers::wake_expired;
    use crate::store::KeyValueStore;

    type Registry = Rc<RefCell<ListWaiterRegistry>>;
    /// 各等待者拿到的结果，按恢复顺序记录。
    type Outcomes = Rc<RefCell<Vec<(&'static str, Option<Bytes>)>>>;

    fn registry() -> Registry {
        Registry::default()
    }

    /// 启动一个阻塞等待任务。
    ///
    /// 任务 detach 出去，因为取消的语义要通过 drop [`BlockingPop`] 本身来测——
    /// drop `Task` 的取消是异步的（future 要等下一轮才真正被 drop），那不是
    /// 登记表的契约。
    fn block(
        registry: &Registry,
        outcomes: &Outcomes,
        name: &'static str,
        key: &[u8],
        deadline: Option<Instant>,
    ) {
        let blocking = ListWaiterRegistry::block_on_key(registry, key, deadline);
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

        // 先排在队首，再注销——读取任务放弃等待时就是这个形态。
        let abandoning = ListWaiterRegistry::block_on_key(&registry, b"list", None);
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
        // 对一堆随机键阻塞再断开——这是最容易撑爆登记表的形态。
        for index in 0..64 {
            let key = format!("key-{index}");
            drop(ListWaiterRegistry::block_on_key(
                &registry,
                key.as_bytes(),
                None,
            ));
        }
        assert_eq!(
            registry.borrow().tracked_key_count(),
            0,
            "等待者取消时必须主动摘除，否则登记表会无界增长"
        );
    }
}
