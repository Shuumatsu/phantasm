//! 一个 shard 拥有的数据及其上的操作：键值存储与阻塞弹出的等待者。
//!
//! 每个操作同步完成；交接只在收尾（[`Shard::finish`]）时产生，以值返回，由站点送到等待者。

mod store;
mod waiters;

use bytes::Bytes;

use super::vocabulary::operation::{BorrowedOperation, Elements, Operation, Outcome, WrongType};
use store::KeyValueStore;
use waiters::ListWaiters;
pub(in crate::engine) use waiters::{Handoff, WaiterId};

/// 等待者 `T` 对 shard 不透明：入队时连同编号交还一份，等待结束时随交接或作为取消的结果交还。
pub(in crate::engine) struct Shard<T> {
    store: KeyValueStore,
    waiters: ListWaiters<T>,
}

/// 阻塞弹出在 shard 上的结果。
pub(in crate::engine) enum PopOutcome<T> {
    /// 弹出的元素，或者键不是列表；没有入队等待者。
    Popped(Result<Bytes, WrongType>),
    /// 入队了等待者：它的编号与等待者本身，结果留到交接或取消。
    Enqueued(WaiterId, T),
}

impl<T> PopOutcome<T> {
    /// 去掉等待者本身，只留编号。
    pub(in crate::engine) fn without_waiter(self) -> PopOutcome<()> {
        match self {
            Self::Popped(popped) => PopOutcome::Popped(popped),
            Self::Enqueued(id, _) => PopOutcome::Enqueued(id, ()),
        }
    }
}

/// 阻塞弹出的键：借来的键到入队等待者时才拷贝；拥有的键入队时直接移入。
pub(in crate::engine) enum BlockingPopKey<'k> {
    Borrowed(&'k [u8]),
    Owned(Bytes),
}

impl BlockingPopKey<'_> {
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
#[must_use = "每个交接的等待者都要得到结果"]
pub(in crate::engine) struct Handoffs<T>(Vec<Handoff<T>>);

impl<T> IntoIterator for Handoffs<T> {
    type Item = Handoff<T>;
    type IntoIter = std::vec::IntoIter<Handoff<T>>;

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

    /// 单元在这个 shard 上的一个操作；单元在这个 shard 上的操作都执行完毕之后必须调用
    /// [`Self::finish`]。
    // 连同上层的转发一起内联进每个取结果的方法：结果就地解构，不经内存交回。
    #[inline(always)]
    pub(in crate::engine) fn execute(
        &mut self,
        operation: BorrowedOperation<'_>,
    ) -> Outcome<&[u8]> {
        match operation {
            Operation::Get { key } => Outcome::Get(self.store.get(key)),
            Operation::Set { key, value } => {
                self.store.set(key, value);
                Outcome::Set
            }
            Operation::Delete { key } => Outcome::Delete(self.store.delete(key)),
            Operation::PushBack { key, elements } => Outcome::PushBack(match elements {
                Elements::Slices(elements) => self.store.push_back(key, elements),
                Elements::Bytes(elements) => self.store.push_back(key, elements),
            }),
            Operation::PopFront { key } => Outcome::PopFront(self.store.pop_front(key)),
        }
    }

    /// 单元执行过程中新建了列表：收尾时可能有交接。
    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.store.has_created_lists()
    }

    /// 单元在这个 shard 上的操作都执行完毕之后收尾：把新建的列表交接给等待者。单元先追加、
    /// 再弹出同一列表时，自己的弹出因此先拿到元素。
    pub(in crate::engine) fn finish(&mut self) -> Handoffs<T> {
        let mut handoffs = Vec::new();
        let created = self.store.take_created_lists();
        // 同一单元里“建、删、再建”会记两次；交接幂等，无需去重。
        for key in &created {
            // 键已不是列表时其余等待者继续等待，与 Redis 一致。
            let pop = || self.store.pop_front(key).ok().flatten();
            self.waiters.hand_off(key, pop, &mut handoffs);
        }
        self.store.recycle_created_lists(created);
        Handoffs(handoffs)
    }

    /// 判空与入队等待者在同一步，所以此后新建的列表交接时，这个等待者已在队列里，按入队先后得到
    /// 元素。`waiter` 只在入队时调用，给出入队的等待者，入队时连同编号一起交还，调用方不必另行
    /// 记下它。弹出不会新建列表，所以没有交接。
    pub(in crate::engine) fn pop_front_or_wait(
        &mut self,
        key: BlockingPopKey<'_>,
        waiter: impl FnOnce() -> T,
    ) -> PopOutcome<T>
    where
        T: Copy,
    {
        match self.store.pop_front(key.as_bytes()) {
            Ok(None) => {
                let waiter = waiter();
                PopOutcome::Enqueued(self.waiters.enqueue(key.into_owned(), waiter), waiter)
            }
            Ok(Some(element)) => PopOutcome::Popped(Ok(element)),
            Err(error) => PopOutcome::Popped(Err(error)),
        }
    }

    /// 等待者已不在队列里时返回 `None`：已由交接结束，或者编号过时。
    pub(in crate::engine) fn cancel(&mut self, id: WaiterId) -> Option<T> {
        self.waiters.cancel(id)
    }

    pub(in crate::engine) fn key_count(&self) -> usize {
        self.store.key_count()
    }

    pub(in crate::engine) fn waiter_count(&self) -> usize {
        self.waiters.waiter_count()
    }

    #[cfg(test)]
    pub(in crate::engine) fn has_waiters(&self) -> bool {
        self.waiters.queue_count() > 0
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::{HashMap, VecDeque};

    use bytes::Bytes;
    use proptest::prelude::*;

    use super::{BlockingPopKey, Handoff, PopOutcome, Shard, WaiterId};
    use crate::engine::vocabulary::operation::{Elements, Operation, Outcome, WrongType};

    fn push(shard: &mut Shard<u32>, key: &[u8], elements: &[&[u8]]) {
        let outcome = shard.execute(Operation::PushBack {
            key,
            elements: Elements::Slices(elements),
        });
        assert!(matches!(outcome, Outcome::PushBack(Ok(_))));
        drop(shard.finish());
    }

    #[test]
    fn the_waiter_is_made_only_when_one_is_enqueued() {
        let mut shard = Shard::new();
        let calls = Cell::new(0);
        let pop_front_or_wait = |shard: &mut Shard<u32>, key: &[u8]| {
            shard.pop_front_or_wait(BlockingPopKey::Borrowed(key), || {
                calls.set(calls.get() + 1);
                7
            })
        };

        push(&mut shard, b"list", &[b"a"]);
        assert!(matches!(
            pop_front_or_wait(&mut shard, b"list"),
            PopOutcome::Popped(Ok(element)) if element == "a"
        ));
        shard.execute(Operation::Set {
            key: b"string",
            value: b"v",
        });
        assert!(matches!(
            pop_front_or_wait(&mut shard, b"string"),
            PopOutcome::Popped(Err(WrongType))
        ));
        assert_eq!(
            calls.get(),
            0,
            "当场弹出或键不是列表时不入队，也就不给出等待者"
        );

        let PopOutcome::Enqueued(id, waiter) = pop_front_or_wait(&mut shard, b"list") else {
            panic!("空列表入队等待者")
        };
        assert_eq!(calls.get(), 1, "入队时恰好给出一次等待者");
        assert_eq!(waiter, 7, "入队时交还等待者");
        assert_eq!(shard.cancel(id), Some(7));
    }

    #[test]
    fn a_created_list_is_recorded_until_the_finish() {
        let mut shard = Shard::<u32>::new();
        let outcome = shard.execute(Operation::PushBack {
            key: b"list",
            elements: Elements::Slices(&[b"a"]),
        });
        assert!(matches!(outcome, Outcome::PushBack(Ok(_))));
        assert!(shard.has_created_lists(), "新建列表要记录");
        drop(shard.finish());
        assert!(!shard.has_created_lists(), "收尾清空新建列表的记录");
    }

    #[derive(Debug, Clone)]
    enum Step {
        PopFrontOrWait { key: usize },
        Cancel { nth: usize },
        Push { key: usize, count: usize },
    }

    const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            3 => (0..KEYS.len()).prop_map(|key| Step::PopFrontOrWait { key }),
            2 => any::<usize>().prop_map(|nth| Step::Cancel { nth }),
            2 => (0..KEYS.len(), 1..4usize).prop_map(|(key, count)| Step::Push { key, count }),
        ]
    }

    /// 每个键上要么只有元素、要么只有等待者：有元素时阻塞弹出不入队等待者。
    #[derive(Default)]
    struct Model {
        lists: HashMap<usize, VecDeque<Bytes>>,
        queues: HashMap<usize, VecDeque<u32>>,
    }

    proptest! {
        #[test]
        fn waiters_end_exactly_once_in_enqueue_order(
            steps in prop::collection::vec(step(), 1..256),
        ) {
            let mut shard = Shard::new();
            let mut model = Model::default();
            let mut issued: Vec<(WaiterId, usize, u32)> = Vec::new();
            let mut next_element = 0u32;

            for step in steps {
                match step {
                    Step::PopFrontOrWait { key } => {
                        let waiter = issued.len() as u32;
                        let outcome =
                            shard.pop_front_or_wait(BlockingPopKey::Borrowed(KEYS[key]), || waiter);
                        match model.lists.entry(key).or_default().pop_front() {
                            Some(expected) => prop_assert!(matches!(
                                outcome,
                                PopOutcome::Popped(Ok(element)) if element == expected
                            )),
                            None => match outcome {
                                PopOutcome::Enqueued(id, _) => {
                                    model.queues.entry(key).or_default().push_back(waiter);
                                    issued.push((id, key, waiter));
                                }
                                PopOutcome::Popped(_) => prop_assert!(false, "空列表上应当入队等待者"),
                            },
                        }
                    }
                    Step::Cancel { nth } => {
                        if issued.is_empty() {
                            continue;
                        }
                        let (id, key, waiter) = issued[nth % issued.len()];
                        let queue = model.queues.entry(key).or_default();
                        let expected = queue
                            .iter()
                            .position(|&waiting| waiting == waiter)
                            .and_then(|position| queue.remove(position));
                        prop_assert_eq!(shard.cancel(id), expected);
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
                            elements: Elements::Bytes(&elements),
                        });
                        prop_assert!(matches!(outcome, Outcome::PushBack(Ok(_))));
                        let handoffs = shard.finish();

                        let list = model.lists.entry(key).or_default();
                        let queue = model.queues.entry(key).or_default();
                        list.extend(elements);
                        let mut expected = Vec::new();
                        while !queue.is_empty() && !list.is_empty() {
                            expected.push(Handoff {
                                waiter: queue.pop_front().unwrap(),
                                element: list.pop_front().unwrap(),
                            });
                        }
                        prop_assert_eq!(handoffs.into_iter().collect::<Vec<_>>(), expected);
                    }
                }
                shard.waiters.check();
            }
        }
    }
}
