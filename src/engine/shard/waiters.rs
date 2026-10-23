use std::collections::HashMap;

use bytes::Bytes;
use slab::Slab;

/// 等待者编号。槽位会复用，代数随每次入队递增，过时的编号因此匹配不到复用槽位的等待者。
#[derive(Debug, Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct WaiterId {
    slot: usize,
    generation: u64,
}

/// 交接把元素从列表直接交给等待者。
#[derive(Debug)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct Handoff<T> {
    pub(in crate::engine) waiter: T,
    pub(in crate::engine) element: Bytes,
}

/// 每个键的等待队列按入队先后排列，与 Redis 一致：最早入队的等待者最先拿到元素。队列是穿过
/// 槽位的双向链表，取消因此在常数时间内摘除任意位置的等待者，其余等待者的顺序不变。
#[derive(Debug)]
pub(super) struct ListWaiters<T> {
    nodes: Slab<Node<T>>,
    queues: HashMap<Bytes, Queue>,
    next_generation: u64,
}

#[derive(Debug)]
struct Node<T> {
    generation: u64,
    key: Bytes,
    waiter: T,
    previous: Option<usize>,
    next: Option<usize>,
}

#[derive(Debug)]
struct Queue {
    head: usize,
    tail: usize,
}

impl<T> ListWaiters<T> {
    pub(super) fn new() -> Self {
        Self {
            nodes: Slab::new(),
            queues: HashMap::new(),
            next_generation: 0,
        }
    }

    /// 调用方必须刚确认列表为空且其间没有别的操作：否则中间新建的列表交接时它尚未入队。
    pub(super) fn enqueue(&mut self, key: Bytes, waiter: T) -> WaiterId {
        let slot = self.nodes.vacant_key();
        let generation = self.next_generation;
        self.next_generation += 1;

        let previous = match self.queues.get_mut(&key) {
            Some(queue) => {
                let tail = std::mem::replace(&mut queue.tail, slot);
                self.nodes[tail].next = Some(slot);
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
        self.nodes.insert(Node {
            generation,
            key,
            waiter,
            previous,
            next: None,
        });
        WaiterId { slot, generation }
    }

    /// 等待者已不在队列里时返回 `None`：已由交接结束，或者编号过时。
    pub(super) fn cancel(&mut self, id: WaiterId) -> Option<T> {
        if self.nodes.get(id.slot)?.generation != id.generation {
            return None;
        }
        let node = self.nodes.remove(id.slot);
        self.unlink(&node);
        Some(node.waiter)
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
            let node = self.nodes.remove(slot);
            head = node.next;
            handoffs.push(Handoff {
                waiter: node.waiter,
                element,
            });
        }
        match head {
            Some(slot) => {
                self.nodes[slot].previous = None;
                queue.head = slot;
            }
            None => {
                self.queues.remove(key);
            }
        }
    }

    fn unlink(&mut self, node: &Node<T>) {
        if let Some(previous) = node.previous {
            self.nodes[previous].next = node.next;
        }
        if let Some(next) = node.next {
            self.nodes[next].previous = node.previous;
        }
        match (node.previous, node.next) {
            (None, None) => {
                self.queues.remove(&node.key);
            }
            (None, Some(next)) => self.queue(&node.key).head = next,
            (Some(previous), None) => self.queue(&node.key).tail = previous,
            (Some(_), Some(_)) => {}
        }
    }

    fn queue(&mut self, key: &[u8]) -> &mut Queue {
        self.queues
            .get_mut(key)
            .expect("键上还有等待者，它的队列必然存在")
    }

    #[cfg(test)]
    pub(super) fn queue_count(&self) -> usize {
        self.queues.len()
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{Handoff, ListWaiters};

    #[test]
    fn a_handoff_stops_when_the_supplier_runs_out() {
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
        assert_eq!(waiters.queue_count(), 0);
    }

    #[test]
    fn a_cancelled_waiter_id_does_not_match_the_waiter_reusing_its_slot() {
        let mut waiters = ListWaiters::new();
        let cancelled = waiters.enqueue(Bytes::from_static(b"list"), 2);
        assert_eq!(waiters.cancel(cancelled), Some(2));
        assert_eq!(waiters.cancel(cancelled), None);

        let reusing_the_slot = waiters.enqueue(Bytes::from_static(b"list"), 3);
        assert_eq!(reusing_the_slot.slot, cancelled.slot);
        assert_eq!(
            waiters.cancel(cancelled),
            None,
            "过时的编号匹配不到复用槽位的等待者"
        );
        assert_eq!(waiters.cancel(reusing_the_slot), Some(3));
    }

    #[test]
    fn cancelled_waiters_leave_no_queues_behind() {
        let mut waiters = ListWaiters::new();
        for index in 0..64 {
            let key = Bytes::from(format!("key-{index}"));
            let id = waiters.enqueue(key, index);
            assert_eq!(waiters.cancel(id), Some(index));
        }
        assert_eq!(waiters.queue_count(), 0);
    }

    #[test]
    fn cancelling_every_waiter_of_one_key_in_either_order_empties_its_queue() {
        // 摘除若随队列长度线性增长，两种取消顺序中总有一种要走约 2^31 步，测试会明显变慢。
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
            assert_eq!(waiters.queue_count(), 0);
        }
    }
}
