//! 一个 shard 拥有的数据及其上的操作：键值存储与 `BLPOP` 的等待登记。
//!
//! 每个操作同步完成：不等待，不调用 engine 之外的代码，产生的事件以值返回。等待、期限、
//! 对端离开的检测，以及把事件送到等待方，属于上层；所以这里没有 waker 与定时器，不读取
//! 时钟，不引用运行时。
//!
//! 只认识键、值与其上的操作，不认识命令名与 RESP。

mod store;
mod value;
mod waiters;

use bytes::Bytes;

pub use store::{KeyValueStore, WrongType};
use waiters::ListWaiters;
pub use waiters::{Delivery, WaitId};

/// 接收者 `T` 对 engine 不透明，只在登记结束时交还：随交付，或作为撤销的结果。
#[derive(Debug)]
pub struct Engine<T> {
    store: KeyValueStore,
    waiters: ListWaiters<T>,
}

pub enum PopOrWait<T> {
    /// 弹出的元素，或 key 不是列表；接收者没有登记，交还调用方。
    Immediate(Result<Bytes, WrongType>, T),
    Waiting(WaitId),
}

/// 按交接先后排列。
#[must_use = "每个交付的接收者都要得到回复"]
#[derive(Debug)]
pub struct Deliveries<T>(Vec<Delivery<T>>);

impl<T> IntoIterator for Deliveries<T> {
    type Item = Delivery<T>;
    type IntoIter = std::vec::IntoIter<Delivery<T>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<T> Engine<T> {
    pub fn new() -> Self {
        Self {
            store: KeyValueStore::new(),
            waiters: ListWaiters::new(),
        }
    }

    /// 原子单元是单条命令或整个事务。
    ///
    /// 新建列表要等整个单元结束才交给等待者：单元先追加、再弹出同一列表时，自己的
    /// 弹出必须先拿到元素。
    pub fn atomically<R>(
        &mut self,
        run: impl FnOnce(&mut KeyValueStore) -> R,
    ) -> (R, Deliveries<T>) {
        let result = run(&mut self.store);

        let created = self.store.take_created_lists();
        let mut deliveries = Vec::new();
        // 同一单元里"建、删、再建"会记两次；交接幂等，无需去重。
        for key in &created {
            self.waiters.hand_off(key, &mut self.store, &mut deliveries);
        }
        self.store.recycle_created_lists(created);
        (result, Deliveries(deliveries))
    }

    /// 判空与登记在同一步，此后新建的列表一定交接给它。弹出不会新建列表，所以没有交付。
    pub fn pop_front_or_wait(&mut self, key: &[u8], receiver: T) -> PopOrWait<T> {
        match self.store.pop_front(key) {
            Ok(None) => PopOrWait::Waiting(self.waiters.register(key, receiver)),
            Ok(Some(element)) => PopOrWait::Immediate(Ok(element), receiver),
            Err(error) => PopOrWait::Immediate(Err(error), receiver),
        }
    }

    /// 等待者已由交接结束时返回 `None`。接收者由调用方在 engine 的借用之外析构。
    pub fn revoke(&mut self, id: WaitId) -> Option<T> {
        self.waiters.revoke(id)
    }
}

impl<T> Default for Engine<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};

    use bytes::Bytes;
    use proptest::prelude::*;

    use super::{Delivery, Engine, PopOrWait, WaitId, WrongType};

    fn wait(engine: &mut Engine<u32>, key: &[u8], receiver: u32) -> WaitId {
        match engine.pop_front_or_wait(key, receiver) {
            PopOrWait::Waiting(id) => id,
            PopOrWait::Immediate(..) => panic!("列表应当为空"),
        }
    }

    fn push(engine: &mut Engine<u32>, key: &[u8], elements: &[&[u8]]) -> Vec<Delivery<u32>> {
        let (_, deliveries) = engine.atomically(|store| store.push_back(key, elements).unwrap());
        deliveries.into_iter().collect()
    }

    fn delivery(receiver: u32, key: &'static [u8], element: &'static [u8]) -> Delivery<u32> {
        Delivery {
            receiver,
            key: Bytes::from_static(key),
            element: Bytes::from_static(element),
        }
    }

    #[test]
    fn a_hand_off_follows_registration_order_and_leaves_the_rest_waiting() {
        let mut engine = Engine::new();
        for receiver in 1..=3 {
            wait(&mut engine, b"list", receiver);
        }

        assert_eq!(
            push(&mut engine, b"list", &[b"a", b"b"]),
            [delivery(1, b"list", b"a"), delivery(2, b"list", b"b")]
        );
        assert_eq!(
            push(&mut engine, b"list", &[b"c", b"d"]),
            [delivery(3, b"list", b"c")]
        );
        assert!(matches!(
            engine.pop_front_or_wait(b"list", 4),
            PopOrWait::Immediate(Ok(element), 4) if element == "d"
        ));
    }

    #[test]
    fn a_unit_pops_its_own_push_before_waiters_do() {
        let mut engine = Engine::new();
        let id = wait(&mut engine, b"list", 1);

        let (popped, deliveries) = engine.atomically(|store| {
            store.push_back(b"list", &[b"a"]).unwrap();
            store.pop_front(b"list").unwrap()
        });
        assert_eq!(popped.as_deref(), Some(&b"a"[..]));
        assert_eq!(deliveries.into_iter().count(), 0);
        assert_eq!(
            engine.revoke(id),
            Some(1),
            "元素已被单元自己取走，等待者仍在等"
        );
    }

    #[test]
    fn a_list_recreated_within_one_unit_still_reaches_the_waiter() {
        let mut engine = Engine::new();
        wait(&mut engine, b"list", 1);

        let ((), deliveries) = engine.atomically(|store| {
            store.push_back(b"list", &[b"a"]).unwrap();
            store.pop_front(b"list").unwrap();
            store.push_back(b"list", &[b"b"]).unwrap();
        });
        assert_eq!(
            deliveries.into_iter().collect::<Vec<_>>(),
            [delivery(1, b"list", b"b")]
        );
    }

    #[test]
    fn a_waiter_keeps_waiting_when_the_key_is_no_longer_a_list() {
        let mut engine = Engine::new();
        let id = wait(&mut engine, b"key", 1);

        let ((), deliveries) = engine.atomically(|store| {
            store.push_back(b"key", &[b"a"]).unwrap();
            store.set(b"key", b"string");
        });
        assert_eq!(deliveries.into_iter().count(), 0);
        assert!(matches!(
            engine.pop_front_or_wait(b"key", 2),
            PopOrWait::Immediate(Err(WrongType), 2)
        ));
        assert_eq!(engine.revoke(id), Some(1));
    }

    #[test]
    fn a_waiter_ends_exactly_once() {
        let mut engine = Engine::new();
        let handed_off = wait(&mut engine, b"list", 1);
        push(&mut engine, b"list", &[b"a"]);
        assert_eq!(engine.revoke(handed_off), None, "交接已经结束了它");

        let revoked = wait(&mut engine, b"list", 2);
        assert_eq!(engine.revoke(revoked), Some(2));
        assert_eq!(engine.revoke(revoked), None);

        let reusing_the_slot = wait(&mut engine, b"list", 3);
        assert_eq!(engine.revoke(revoked), None, "槽位复用之后旧的身份不再匹配");
        assert_eq!(
            push(&mut engine, b"list", &[b"b"]),
            [delivery(3, b"list", b"b")]
        );
        assert_eq!(engine.revoke(reusing_the_slot), None);
    }

    #[derive(Debug, Clone)]
    enum Step {
        Wait { key: usize },
        Revoke { nth: usize },
        Push { key: usize, count: usize },
    }

    const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            3 => (0..KEYS.len()).prop_map(|key| Step::Wait { key }),
            2 => any::<usize>().prop_map(|nth| Step::Revoke { nth }),
            2 => (0..KEYS.len(), 1..4usize).prop_map(|(key, count)| Step::Push { key, count }),
        ]
    }

    /// 每个 key 上要么只有元素、要么只有等待者：有元素时 `BLPOP` 不登记。
    #[derive(Default)]
    struct Model {
        lists: HashMap<usize, VecDeque<Bytes>>,
        queues: HashMap<usize, VecDeque<u32>>,
    }

    proptest! {
        #[test]
        fn waiters_end_exactly_once_in_registration_order(
            steps in prop::collection::vec(step(), 1..256),
        ) {
            let mut engine = Engine::new();
            let mut model = Model::default();
            let mut issued: Vec<(WaitId, usize, u32)> = Vec::new();
            let mut next_element = 0u32;

            for step in steps {
                match step {
                    Step::Wait { key } => {
                        let receiver = issued.len() as u32;
                        let outcome = engine.pop_front_or_wait(KEYS[key], receiver);
                        match model.lists.entry(key).or_default().pop_front() {
                            Some(expected) => prop_assert!(matches!(
                                outcome,
                                PopOrWait::Immediate(Ok(element), returned)
                                    if element == expected && returned == receiver
                            )),
                            None => match outcome {
                                PopOrWait::Waiting(id) => {
                                    model.queues.entry(key).or_default().push_back(receiver);
                                    issued.push((id, key, receiver));
                                }
                                PopOrWait::Immediate(..) => prop_assert!(false, "空列表上应当登记"),
                            },
                        }
                    }
                    Step::Revoke { nth } => {
                        if issued.is_empty() {
                            continue;
                        }
                        let (id, key, receiver) = issued[nth % issued.len()];
                        let queue = model.queues.entry(key).or_default();
                        let expected = queue
                            .iter()
                            .position(|&waiting| waiting == receiver)
                            .and_then(|position| queue.remove(position));
                        prop_assert_eq!(engine.revoke(id), expected);
                    }
                    Step::Push { key, count } => {
                        let elements: Vec<Bytes> = (0..count)
                            .map(|_| {
                                next_element += 1;
                                Bytes::from(next_element.to_string())
                            })
                            .collect();
                        let (_, deliveries) = engine
                            .atomically(|store| store.push_back(KEYS[key], &elements).unwrap());

                        let list = model.lists.entry(key).or_default();
                        let queue = model.queues.entry(key).or_default();
                        list.extend(elements);
                        let mut expected = Vec::new();
                        while !queue.is_empty() && !list.is_empty() {
                            expected.push(Delivery {
                                receiver: queue.pop_front().unwrap(),
                                key: Bytes::from_static(KEYS[key]),
                                element: list.pop_front().unwrap(),
                            });
                        }
                        prop_assert_eq!(deliveries.into_iter().collect::<Vec<_>>(), expected);
                    }
                }
            }
        }
    }
}
