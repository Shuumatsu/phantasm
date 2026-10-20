use std::collections::HashMap;

use bytes::Bytes;
use slab::Slab;

use super::store::KeyValueStore;

/// 槽位复用之后旧的身份不再匹配：代数随每次加入递增。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct WaitId {
    slot: usize,
    generation: u64,
}

/// 交接把元素从列表直接交给等待者。
#[derive(Debug, PartialEq, Eq)]
pub(in crate::engine) struct Delivery<T> {
    pub(in crate::engine) receiver: T,
    pub(in crate::engine) element: Bytes,
}

/// 每个 key 的等待队列是穿过槽位的双向链表，按加入先后排列：Redis 要求最早阻塞的客户端
/// 最先拿到元素。撤销因此在常数时间内摘除任意位置的等待者，其余等待者的顺序不变。
#[derive(Debug)]
pub(super) struct ListWaiters<T> {
    waiters: Slab<Waiter<T>>,
    queues: HashMap<Bytes, Queue>,
    next_generation: u64,
    /// 撤销改写的链接数：每次撤销恰好改写两条，与队列长度无关。
    #[cfg(test)]
    relinked: usize,
}

#[derive(Debug)]
struct Waiter<T> {
    generation: u64,
    key: Bytes,
    receiver: T,
    previous: Option<usize>,
    next: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
struct Queue {
    head: usize,
    tail: usize,
}

impl<T> ListWaiters<T> {
    pub(super) fn new() -> Self {
        Self {
            waiters: Slab::new(),
            queues: HashMap::new(),
            next_generation: 0,
            #[cfg(test)]
            relinked: 0,
        }
    }

    /// 调用方必须刚确认列表为空且其间没有别的操作：否则中间新建的列表交接时它尚未加入。
    pub(super) fn register(&mut self, key: Bytes, receiver: T) -> WaitId {
        let slot = self.waiters.vacant_key();
        let generation = self.next_generation;
        self.next_generation += 1;

        let previous = match self.queues.get_mut(&key) {
            Some(queue) => {
                let tail = std::mem::replace(&mut queue.tail, slot);
                self.waiters[tail].next = Some(slot);
                Some(tail)
            }
            None => {
                self.queues.insert(
                    key.clone(),
                    Queue {
                        head: slot,
                        tail: slot,
                    },
                );
                None
            }
        };
        self.waiters.insert(Waiter {
            generation,
            key,
            receiver,
            previous,
            next: None,
        });
        WaitId { slot, generation }
    }

    /// 等待者已由交接结束时返回 `None`。
    pub(super) fn revoke(&mut self, id: WaitId) -> Option<T> {
        if self.waiters.get(id.slot)?.generation != id.generation {
            return None;
        }
        let waiter = self.waiters.remove(id.slot);
        self.unlink(&waiter);
        Some(waiter.receiver)
    }

    /// 从队首起每弹出一个元素就摘除一个等待者。key 已不是列表时其余等待者继续等待，与
    /// Redis 一致。
    pub(super) fn hand_off(
        &mut self,
        key: &[u8],
        store: &mut KeyValueStore,
        deliveries: &mut Vec<Delivery<T>>,
    ) {
        let Some(queue) = self.queues.get_mut(key) else {
            return;
        };
        let mut head = Some(queue.head);
        while let Some(slot) = head {
            let Ok(Some(element)) = store.pop_front(key) else {
                break;
            };
            let waiter = self.waiters.remove(slot);
            head = waiter.next;
            deliveries.push(Delivery {
                receiver: waiter.receiver,
                element,
            });
        }
        match head {
            Some(slot) => {
                self.waiters[slot].previous = None;
                queue.head = slot;
            }
            None => {
                self.queues.remove(key);
            }
        }
    }

    fn unlink(&mut self, waiter: &Waiter<T>) {
        if let Some(previous) = waiter.previous {
            self.waiters[previous].next = waiter.next;
        }
        if let Some(next) = waiter.next {
            self.waiters[next].previous = waiter.previous;
        }
        match (waiter.previous, waiter.next) {
            (None, None) => {
                self.queues.remove(&waiter.key);
            }
            (None, Some(next)) => self.queue(&waiter.key).head = next,
            (Some(previous), None) => self.queue(&waiter.key).tail = previous,
            (Some(_), Some(_)) => {}
        }
        #[cfg(test)]
        {
            self.relinked += 2;
        }
    }

    fn queue(&mut self, key: &[u8]) -> &mut Queue {
        self.queues
            .get_mut(key)
            .expect("队列中还有等待者，它的索引必然存在")
    }

    #[cfg(test)]
    pub(super) fn tracked_key_count(&self) -> usize {
        self.queues.len()
    }

    #[cfg(test)]
    pub(super) fn relinked(&self) -> usize {
        self.relinked
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::ListWaiters;

    #[test]
    fn revoked_waiters_leave_no_index_entries() {
        let mut waiters = ListWaiters::new();
        for index in 0..64 {
            let key = Bytes::from(format!("key-{index}"));
            let id = waiters.register(key, index);
            assert_eq!(waiters.revoke(id), Some(index));
        }
        assert_eq!(waiters.tracked_key_count(), 0);
    }

    #[test]
    fn waiters_leaving_one_key_together_take_linear_work() {
        let count = 1 << 16;
        for in_registration_order in [true, false] {
            let mut waiters = ListWaiters::new();
            let mut ids: Vec<_> = (0..count)
                .map(|index| waiters.register(Bytes::from_static(b"list"), index))
                .collect();
            if !in_registration_order {
                ids.reverse();
            }
            for id in ids {
                assert!(waiters.revoke(id).is_some());
            }
            assert_eq!(waiters.tracked_key_count(), 0);
            assert!(waiters.relinked() <= 2 * count);
        }
    }
}
