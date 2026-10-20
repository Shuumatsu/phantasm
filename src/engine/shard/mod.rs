//! 一个 shard 拥有的数据及其上的操作：键值存储与 `BLPOP` 的等待者。
//!
//! 每个操作同步完成：不等待，不调用 shard 之外的代码，产生的交付以值返回。把交付送到等待者
//! 属于协调部分。

mod store;
mod value;
mod waiters;

use bytes::Bytes;

use super::operation::{Elements, Operation, Outcome};
use store::KeyValueStore;
pub use store::WrongType;
use waiters::ListWaiters;
pub(in crate::engine) use waiters::{Delivery, WaitId};

/// 接收者 `T` 对 shard 不透明，只在等待结束时交还：随交付，或作为撤销的结果。
#[derive(Debug)]
pub(in crate::engine) struct Shard<T> {
    store: KeyValueStore,
    waiters: ListWaiters<T>,
}

pub(in crate::engine) enum PopOrWait<T> {
    /// 弹出的元素，或 key 不是列表；接收者没有加入等待者，交还调用方。
    Immediate(Result<Bytes, WrongType>, T),
    Waiting(WaitId),
}

/// 阻塞弹出的键。本核的阻塞弹出借自请求，加入等待者时才拷贝；`Admit` 带来的键已经拥有，加入
/// 等待者时直接移入。
pub(in crate::engine) enum WaiterKey<'k> {
    Borrowed(&'k [u8]),
    Owned(Bytes),
}

impl WaiterKey<'_> {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Borrowed(key) => key,
            Self::Owned(key) => key,
        }
    }

    fn into_owned(self) -> Bytes {
        match self {
            Self::Borrowed(key) => Bytes::copy_from_slice(key),
            Self::Owned(key) => key,
        }
    }
}

/// 按交接先后排列。
#[must_use = "每个交付的接收者都要得到结局"]
#[derive(Debug)]
pub(in crate::engine) struct Deliveries<T>(Vec<Delivery<T>>);

impl<T> IntoIterator for Deliveries<T> {
    type Item = Delivery<T>;
    type IntoIter = std::vec::IntoIter<Delivery<T>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<T> Shard<T> {
    pub(in crate::engine) fn new() -> Self {
        Self {
            store: KeyValueStore::new(),
            waiters: ListWaiters::new(),
        }
    }

    /// 单元的一个操作；单元的操作都执行完毕之后必须调用 [`Self::depart`]。
    // 连同上层的转发一起内联进每个取结果的方法：结果就地解构，不经内存交回。
    #[inline(always)]
    pub(in crate::engine) fn execute(&mut self, operation: Operation<'_>) -> Outcome<&[u8]> {
        match operation {
            Operation::Get { key } => Outcome::Get(self.store.get(key)),
            Operation::Set { key, value } => {
                self.store.set(key, value);
                Outcome::Set
            }
            Operation::Delete { key } => Outcome::Delete(self.store.delete(key)),
            Operation::PushBack { key, elements } => Outcome::PushBack(match elements {
                Elements::Borrowed(elements) => self.store.push_back(key, elements),
                Elements::Owned(elements) => self.store.push_back(key, elements),
            }),
            Operation::PopFront { key } => Outcome::PopFront(self.store.pop_front(key)),
        }
    }

    /// 单元执行过程中新建了列表：离开时可能有交接。
    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.store.has_created_lists()
    }

    /// 单元离开：把它新建的列表交给等待者。新建的列表要等单元的操作都执行完毕才交接：单元
    /// 先追加、再弹出同一列表时，自己的弹出必须先拿到元素。
    pub(in crate::engine) fn depart(&mut self) -> Deliveries<T> {
        let created = self.store.take_created_lists();
        let mut deliveries = Vec::new();
        // 同一单元里"建、删、再建"会记两次；交接幂等，无需去重。
        for key in &created {
            self.waiters.hand_off(key, &mut self.store, &mut deliveries);
        }
        self.store.recycle_created_lists(created);
        Deliveries(deliveries)
    }

    /// 判空与加入等待者在同一步，此后新建的列表一定交接给它。弹出不会新建列表，所以没有交付。
    pub(in crate::engine) fn pop_front_or_wait(
        &mut self,
        key: WaiterKey<'_>,
        receiver: T,
    ) -> PopOrWait<T> {
        match self.store.pop_front(key.as_bytes()) {
            Ok(None) => PopOrWait::Waiting(self.waiters.register(key.into_owned(), receiver)),
            Ok(Some(element)) => PopOrWait::Immediate(Ok(element), receiver),
            Err(error) => PopOrWait::Immediate(Err(error), receiver),
        }
    }

    /// 等待者已由交接结束时返回 `None`。
    pub(in crate::engine) fn revoke(&mut self, id: WaitId) -> Option<T> {
        self.waiters.revoke(id)
    }

    #[cfg(test)]
    pub(in crate::engine) fn has_waiters(&self) -> bool {
        self.waiters.tracked_key_count() > 0
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};

    use bytes::Bytes;
    use proptest::prelude::*;

    use super::{Delivery, Elements, Operation, Outcome, PopOrWait, Shard, WaitId, WaiterKey};

    fn wait(shard: &mut Shard<u32>, key: &[u8], receiver: u32) -> WaitId {
        match shard.pop_front_or_wait(WaiterKey::Borrowed(key), receiver) {
            PopOrWait::Waiting(id) => id,
            PopOrWait::Immediate(..) => panic!("列表应当为空"),
        }
    }

    fn push(shard: &mut Shard<u32>, key: &[u8], elements: &[&[u8]]) -> Vec<Delivery<u32>> {
        let outcome = shard.execute(Operation::PushBack {
            key,
            elements: Elements::Borrowed(elements),
        });
        assert!(matches!(outcome, Outcome::PushBack(Ok(_))));
        shard.depart().into_iter().collect()
    }

    fn delivery(receiver: u32, element: &'static [u8]) -> Delivery<u32> {
        Delivery {
            receiver,
            element: Bytes::from_static(element),
        }
    }

    #[test]
    fn a_revoked_wait_id_does_not_match_the_waiter_reusing_its_slot() {
        let mut shard = Shard::new();
        let handed_off = wait(&mut shard, b"list", 1);
        assert_eq!(push(&mut shard, b"list", &[b"a"]), [delivery(1, b"a")]);
        assert_eq!(shard.revoke(handed_off), None, "交接已经结束了它");

        let revoked = wait(&mut shard, b"list", 2);
        assert_eq!(shard.revoke(revoked), Some(2));
        assert_eq!(shard.revoke(revoked), None);

        let reusing_the_slot = wait(&mut shard, b"list", 3);
        assert_eq!(shard.revoke(revoked), None, "槽位复用之后旧的身份不再匹配");
        assert_eq!(push(&mut shard, b"list", &[b"b"]), [delivery(3, b"b")]);
        assert_eq!(shard.revoke(reusing_the_slot), None);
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

    /// 每个 key 上要么只有元素、要么只有等待者：有元素时 `BLPOP` 不加入等待者。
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
            let mut shard = Shard::new();
            let mut model = Model::default();
            let mut issued: Vec<(WaitId, usize, u32)> = Vec::new();
            let mut next_element = 0u32;

            for step in steps {
                match step {
                    Step::Wait { key } => {
                        let receiver = issued.len() as u32;
                        let outcome = shard.pop_front_or_wait(WaiterKey::Borrowed(KEYS[key]), receiver);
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
                                PopOrWait::Immediate(..) => prop_assert!(false, "空列表上应当加入等待者"),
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
                        prop_assert_eq!(shard.revoke(id), expected);
                    }
                    Step::Push { key, count } => {
                        let elements: Vec<Bytes> = (0..count)
                            .map(|_| {
                                next_element += 1;
                                Bytes::from(next_element.to_string())
                            })
                            .collect();
                        let outcome = shard.execute(Operation::PushBack {
                            key: KEYS[key],
                            elements: Elements::Owned(&elements),
                        });
                        prop_assert!(matches!(outcome, Outcome::PushBack(Ok(_))));
                        let deliveries = shard.depart();

                        let list = model.lists.entry(key).or_default();
                        let queue = model.queues.entry(key).or_default();
                        list.extend(elements);
                        let mut expected = Vec::new();
                        while !queue.is_empty() && !list.is_empty() {
                            expected.push(Delivery {
                                receiver: queue.pop_front().unwrap(),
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
