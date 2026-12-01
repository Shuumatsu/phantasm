use bytes::Bytes;

use super::compact_bytes::CompactKey;
use super::table::{Entry, ExtendibleMap};
use crate::slots::{Linked, List, Slots, Ticket};

#[derive(Debug, Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct WaiterId(Ticket);

#[derive(Debug)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(in crate::engine) struct Handoff<T> {
    pub(in crate::engine) waiter: T,
    pub(in crate::engine) element: Bytes,
}

pub(super) struct ListWaiters<T> {
    nodes: Slots<Linked<Waiting<T>>>,
    queues: ExtendibleMap<List>,
}

struct Waiting<T> {
    key: CompactKey,
    waiter: T,
}

impl<T> ListWaiters<T> {
    pub(super) fn new() -> Self {
        Self {
            nodes: Slots::new(),
            queues: ExtendibleMap::new(),
        }
    }

    pub(super) fn enqueue(&mut self, key: &[u8], waiter: T) -> WaiterId {
        let queue = match self.queues.entry(key) {
            Entry::Occupied(occupied) => occupied.into_mut(),
            Entry::Vacant(vacant) => vacant.insert(List::default()),
        };
        let waiting = Waiting {
            key: CompactKey::from_slice(key),
            waiter,
        };
        WaiterId(queue.push_back(&mut self.nodes, waiting))
    }

    pub(super) fn cancel(&mut self, id: WaiterId) -> Option<T> {
        let key = self.nodes.get(id.0)?.value.key.as_slice();
        let mut queue = self
            .queues
            .occupied(key)
            .expect("active waiter must have a queue");
        let Waiting { waiter, .. } = queue
            .get_mut()
            .remove(&mut self.nodes, id.0)
            .expect("verified waiter ticket");
        if queue.get().is_empty() {
            queue.remove();
        }
        Some(waiter)
    }

    pub(super) fn hand_off(
        &mut self,
        key: &[u8],
        mut pop: impl FnMut() -> Option<Bytes>,
        handoffs: &mut Vec<Handoff<T>>,
    ) {
        let Some(mut entry) = self.queues.occupied(key) else {
            return;
        };
        let queue = entry.get_mut();
        while !queue.is_empty() {
            let Some(element) = pop() else {
                break;
            };
            let Waiting { waiter, .. } = queue
                .pop_front(&mut self.nodes)
                .expect("non-empty queue has front");
            handoffs.push(Handoff { waiter, element });
        }
        if queue.is_empty() {
            entry.remove();
        }
    }

    pub(super) fn waiter_count(&self) -> usize {
        self.nodes.len()
    }

    #[cfg(test)]
    pub(super) fn queue_count(&self) -> usize {
        self.queues.len()
    }

    #[cfg(test)]
    pub(super) fn check(&self) {
        let mut queued = 0;
        for (key, queue) in self.queues.iter() {
            let length = queue.check(&self.nodes);
            assert!(length > 0);
            assert!(
                queue
                    .iter(&self.nodes)
                    .all(|(_, waiting)| waiting.key == *key)
            );
            queued += length;
        }
        assert_eq!(queued, self.nodes.len());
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
            .map(|index| waiters.enqueue(b"list", index))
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
        assert_eq!(calls, 2);
        assert_eq!(waiters.cancel(ids[0]), None);

        let mut handoffs = Vec::new();
        waiters.hand_off(b"list", || Some(Bytes::from_static(b"b")), &mut handoffs);
        waiters.check();
        assert_eq!(
            handoffs
                .iter()
                .map(|handoff| handoff.waiter)
                .collect::<Vec<_>>(),
            [1, 2],
        );
        assert_eq!(waiters.queue_count(), 0);
    }

    #[test]
    fn a_cancelled_waiter_id_does_not_match_the_waiter_reusing_its_slot() {
        let mut waiters = ListWaiters::new();
        let cancelled = waiters.enqueue(b"list", 2);
        assert_eq!(waiters.cancel(cancelled), Some(2));
        assert_eq!(waiters.cancel(cancelled), None);

        let reusing_the_slot = waiters.enqueue(b"list", 3);
        assert!(reusing_the_slot.0.same_slot(cancelled.0));
        assert_eq!(waiters.cancel(cancelled), None);
        waiters.check();
        assert_eq!(waiters.cancel(reusing_the_slot), Some(3));
    }

    #[test]
    fn cancelled_waiters_leave_no_queues_behind() {
        let mut waiters = ListWaiters::new();
        for index in 0..64 {
            let key = format!("key-{index}");
            let id = waiters.enqueue(key.as_bytes(), index);
            assert_eq!(waiters.cancel(id), Some(index));
        }
        assert_eq!(waiters.queue_count(), 0);
    }
}
