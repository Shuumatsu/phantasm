use std::collections::HashMap;

use bytes::Bytes;

use crate::slots::{Linked, List, Slots, Ticket};

/// 等待者编号，只对发出它的 shard 有意义。
#[derive(Debug, Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct WaiterId(Ticket);

/// 交接把元素从列表直接交给等待者。
#[derive(Debug)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct Handoff<T> {
    pub(in crate::engine) waiter: T,
    pub(in crate::engine) element: Bytes,
}

/// 每个键的等待队列按入队先后排列，与 Redis 一致：最早入队的等待者最先拿到元素。等待者都在
/// 一张槽位表里，每个有等待者的键一条穿过它的链表：取消因此在常数时间内摘除任意位置的等待者，
/// 其余等待者的顺序不变。
pub(super) struct ListWaiters<T> {
    nodes: Slots<Linked<Waiting<T>>>,
    /// 键上最后一个等待者离开时移除它的队列。
    queues: HashMap<Bytes, List>,
}

/// 等待者与它等的键：取消时据此找到它的队列。
struct Waiting<T> {
    key: Bytes,
    waiter: T,
}

impl<T> ListWaiters<T> {
    pub(super) fn new() -> Self {
        Self {
            nodes: Slots::new(),
            queues: HashMap::new(),
        }
    }

    /// 调用方必须刚确认列表为空且其间没有别的操作：否则中间新建的列表交接时它尚未入队。
    pub(super) fn enqueue(&mut self, key: Bytes, waiter: T) -> WaiterId {
        let queue = self.queues.entry(key.clone()).or_default();
        WaiterId(queue.push_back(&mut self.nodes, Waiting { key, waiter }))
    }

    /// 等待者已不在队列里时返回 `None`：已由交接结束，或者编号过时。
    pub(super) fn cancel(&mut self, id: WaiterId) -> Option<T> {
        let key = &self.nodes.get(id.0)?.value.key;
        let queue = self
            .queues
            .get_mut(key)
            .expect("键上还有等待者，它的队列必然存在");
        let Waiting { key, waiter } = queue.remove(&mut self.nodes, id.0).expect("编号刚核对过");
        if queue.is_empty() {
            self.queues.remove(&key);
        }
        Some(waiter)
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
        while !queue.is_empty() {
            let Some(element) = pop() else {
                break;
            };
            let Waiting { waiter, .. } =
                queue.pop_front(&mut self.nodes).expect("非空的队列有队首");
            handoffs.push(Handoff { waiter, element });
        }
        if queue.is_empty() {
            self.queues.remove(key);
        }
    }

    pub(super) fn waiter_count(&self) -> usize {
        self.nodes.len()
    }

    #[cfg(test)]
    pub(super) fn queue_count(&self) -> usize {
        self.queues.len()
    }

    /// 每个队列非空、只有等它的键的等待者、两个方向的链接一致，队列串起全部等待者。
    #[cfg(test)]
    pub(super) fn check(&self) {
        let mut queued = 0;
        for (key, queue) in &self.queues {
            let length = queue.check(&self.nodes);
            assert!(length > 0, "没有等待者的键不留队列");
            assert!(
                queue
                    .iter(&self.nodes)
                    .all(|(_, waiting)| waiting.key == *key),
                "等待者在它等的键的队列里"
            );
            queued += length;
        }
        assert_eq!(queued, self.nodes.len(), "队列串起全部等待者");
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
        waiters.check();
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
        waiters.check();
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
        assert!(reusing_the_slot.0.same_slot(cancelled.0));
        assert_eq!(
            waiters.cancel(cancelled),
            None,
            "过时的编号匹配不到复用槽位的等待者"
        );
        waiters.check();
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
}
