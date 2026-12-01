mod compact_bytes;
mod store;
mod table;
mod waiters;

use bytes::Bytes;

use super::vocabulary::operation::{BorrowedOperation, Elements, Operation, Outcome, WrongType};
use store::KeyValueStore;
use waiters::ListWaiters;
pub(in crate::engine) use waiters::{Handoff, WaiterId};

pub(in crate::engine) struct Shard<T> {
    store: KeyValueStore,
    waiters: ListWaiters<T>,
}

pub(in crate::engine) enum PopOutcome<T> {
    Popped(Result<Bytes, WrongType>),
    Enqueued(WaiterId, T),
}

impl<T> PopOutcome<T> {
    pub(in crate::engine) fn without_waiter(self) -> PopOutcome<()> {
        match self {
            Self::Popped(popped) => PopOutcome::Popped(popped),
            Self::Enqueued(id, _) => PopOutcome::Enqueued(id, ()),
        }
    }
}

#[must_use]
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

    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.store.has_created_lists()
    }

    pub(in crate::engine) fn finish(&mut self) -> Handoffs<T> {
        let mut handoffs = Vec::new();
        let created = self.store.take_created_lists();
        for key in &created {
            let key_bytes = key.as_slice();
            let pop = || self.store.pop_front(key_bytes).ok().flatten();
            self.waiters.hand_off(key_bytes, pop, &mut handoffs);
        }
        self.store.recycle_created_lists(created);
        Handoffs(handoffs)
    }

    pub(in crate::engine) fn pop_front_or_wait(
        &mut self,
        key: &[u8],
        waiter: impl FnOnce() -> T,
    ) -> PopOutcome<T>
    where
        T: Copy,
    {
        match self.store.pop_front(key) {
            Ok(None) => {
                let waiter = waiter();
                PopOutcome::Enqueued(self.waiters.enqueue(key, waiter), waiter)
            }
            Ok(Some(element)) => PopOutcome::Popped(Ok(element)),
            Err(error) => PopOutcome::Popped(Err(error)),
        }
    }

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

    use super::{Handoff, PopOutcome, Shard, WaiterId};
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
            shard.pop_front_or_wait(key, || {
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
        assert_eq!(calls.get(), 0);

        let PopOutcome::Enqueued(id, waiter) = pop_front_or_wait(&mut shard, b"list") else {
            panic!("empty list must enqueue waiter")
        };
        assert_eq!(calls.get(), 1);
        assert_eq!(waiter, 7);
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
        assert!(shard.has_created_lists());
        drop(shard.finish());
        assert!(!shard.has_created_lists());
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
                        let outcome = shard.pop_front_or_wait(KEYS[key], || waiter);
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
                                PopOutcome::Popped(_) => prop_assert!(false, "empty list must enqueue waiter"),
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
