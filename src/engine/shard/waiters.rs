use std::collections::HashMap;

use bytes::Bytes;
use slab::Slab;

/// 等待者编号。槽位会复用，代数随每次入队递增，过时的编号因此匹配不到复用槽位的等待者。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct WaiterId {
    slot: usize,
    generation: u64,
}

/// 交接把元素从列表直接交给等待者。
#[derive(Debug, PartialEq, Eq)]
pub(in crate::engine) struct Handoff<T> {
    pub(in crate::engine) waiter: T,
    pub(in crate::engine) element: Bytes,
}

/// 每个键的等待队列按入队先后排列，与 Redis 一致：最早入队的等待者最先拿到元素。队列是穿过
/// 槽位的双向链表，取消因此在常数时间内摘除任意位置的等待者，其余等待者的顺序不变。
#[derive(Debug)]
pub(super) struct ListWaiters<T> {
    waiters: Slab<Enqueued<T>>,
    queues: HashMap<Bytes, Queue>,
    next_generation: u64,
    /// 取消改写的链接数：每次取消恰好改写两条，与队列长度无关。
    #[cfg(test)]
    relinked: usize,
}

#[derive(Debug)]
struct Enqueued<T> {
    generation: u64,
    key: Bytes,
    waiter: T,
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

    /// 调用方必须刚确认列表为空且其间没有别的操作：否则中间新建的列表交接时它尚未入队。
    pub(super) fn enqueue(&mut self, key: Bytes, waiter: T) -> WaiterId {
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
        self.waiters.insert(Enqueued {
            generation,
            key,
            waiter,
            previous,
            next: None,
        });
        WaiterId { slot, generation }
    }

    /// 等待者已由交接结束时返回 `None`。
    pub(super) fn cancel(&mut self, id: WaiterId) -> Option<T> {
        if self.waiters.get(id.slot)?.generation != id.generation {
            return None;
        }
        let enqueued = self.waiters.remove(id.slot);
        self.unlink(&enqueued);
        Some(enqueued.waiter)
    }

    /// 从队首起，`pop` 每给出一个元素就摘除一个等待者；`pop` 给不出时其余等待者继续等待。
    pub(super) fn hand_off(
        &mut self,
        key: &[u8],
        mut pop: impl FnMut() -> Option<Bytes>,
        handoffs: &mut Vec<Handoff<T>>,
    ) {
        let Some(queue) = self.queues.get_mut(key) else {
            return;
        };
        let mut head = Some(queue.head);
        while let Some(slot) = head {
            let Some(element) = pop() else {
                break;
            };
            let enqueued = self.waiters.remove(slot);
            head = enqueued.next;
            handoffs.push(Handoff {
                waiter: enqueued.waiter,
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

    fn unlink(&mut self, enqueued: &Enqueued<T>) {
        if let Some(previous) = enqueued.previous {
            self.waiters[previous].next = enqueued.next;
        }
        if let Some(next) = enqueued.next {
            self.waiters[next].previous = enqueued.previous;
        }
        match (enqueued.previous, enqueued.next) {
            (None, None) => {
                self.queues.remove(&enqueued.key);
            }
            (None, Some(next)) => self.queue(&enqueued.key).head = next,
            (Some(previous), None) => self.queue(&enqueued.key).tail = previous,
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

    use super::{Handoff, ListWaiters};

    #[test]
    fn a_hand_off_stops_when_the_supplier_runs_out() {
        let mut waiters = ListWaiters::new();
        let ids: Vec<_> = (0..3)
            .map(|index| waiters.enqueue(Bytes::from_static(b"list"), index))
            .collect();

        let mut supplied = [Bytes::from_static(b"a")].into_iter();
        let mut calls = 0;
        let mut handoffs = Vec::new();
        waiters.hand_off(
            b"list",
            || {
                calls += 1;
                supplied.next()
            },
            &mut handoffs,
        );
        assert_eq!(
            handoffs,
            [Handoff {
                waiter: 0,
                element: Bytes::from_static(b"a"),
            }]
        );
        assert_eq!(calls, 2, "给不出元素时停下");
        assert_eq!(waiters.cancel(ids[0]), None, "交接已经结束了它");

        let mut handoffs = Vec::new();
        waiters.hand_off(b"list", || Some(Bytes::from_static(b"b")), &mut handoffs);
        assert_eq!(
            handoffs
                .iter()
                .map(|handoff| handoff.waiter)
                .collect::<Vec<_>>(),
            [1, 2],
            "其余等待者按入队先后继续等到下一次交接"
        );
        assert_eq!(waiters.tracked_key_count(), 0);
    }

    #[test]
    fn cancelled_waiters_leave_no_queues_behind() {
        let mut waiters = ListWaiters::new();
        for index in 0..64 {
            let key = Bytes::from(format!("key-{index}"));
            let id = waiters.enqueue(key, index);
            assert_eq!(waiters.cancel(id), Some(index));
        }
        assert_eq!(waiters.tracked_key_count(), 0);
    }

    #[test]
    fn cancelling_every_waiter_of_one_key_takes_linear_work() {
        let count = 1 << 16;
        for in_enqueue_order in [true, false] {
            let mut waiters = ListWaiters::new();
            let mut ids: Vec<_> = (0..count)
                .map(|index| waiters.enqueue(Bytes::from_static(b"list"), index))
                .collect();
            if !in_enqueue_order {
                ids.reverse();
            }
            for id in ids {
                assert!(waiters.cancel(id).is_some());
            }
            assert_eq!(waiters.tracked_key_count(), 0);
            assert!(waiters.relinked() <= 2 * count);
        }
    }
}
