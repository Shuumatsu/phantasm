//! 穿过槽位的双向链表。沿链接走的操作只看项自己的链接，放在 `Slots<Linked<T>>` 上；用到两端的
//! 操作放在 [`List`] 上。

use std::iter;

use super::{Slots, Ticket};

/// 链表里的一项：值，与前驱、后继的槽位。链接只指向有项的槽位，所以不带代数。
pub(crate) struct Linked<T> {
    previous: Option<u32>,
    next: Option<u32>,
    pub(crate) value: T,
}

/// 一条链表的两端，空链表两端都是 `None`。交给它的票据必须指向这条链表里的项：项不记所属的
/// 链表，别的链表的项会打乱两端。
#[derive(Default)]
pub(crate) struct List {
    head: Option<u32>,
    tail: Option<u32>,
}

impl List {
    pub(crate) fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    pub(crate) fn head<T>(&self, slots: &Slots<Linked<T>>) -> Option<Ticket> {
        self.head.map(|slot| slots.occupied(slot).0)
    }

    pub(crate) fn push_back<T>(&mut self, slots: &mut Slots<Linked<T>>, value: T) -> Ticket {
        self.insert_before(slots, None, value)
    }

    /// 插到 `successor` 之前；没有 `successor` 时追加到队尾。
    pub(crate) fn insert_before<T>(
        &mut self,
        slots: &mut Slots<Linked<T>>,
        successor: Option<Ticket>,
        value: T,
    ) -> Ticket {
        let next = successor.map(|successor| {
            debug_assert!(slots.get(successor).is_some(), "后继在表里");
            successor.slot
        });
        let previous = match next {
            Some(next) => slots.occupied(next).1.previous,
            None => self.tail,
        };
        let ticket = slots.insert(Linked {
            previous,
            next,
            value,
        });
        match previous {
            Some(previous) => slots.occupied_mut(previous).next = Some(ticket.slot),
            None => {
                debug_assert_eq!(self.head, next, "没有前驱的后继是这条链表的队首");
                self.head = Some(ticket.slot);
            }
        }
        match next {
            Some(next) => slots.occupied_mut(next).previous = Some(ticket.slot),
            None => self.tail = Some(ticket.slot),
        }
        ticket
    }

    pub(crate) fn remove<T>(&mut self, slots: &mut Slots<Linked<T>>, ticket: Ticket) -> Option<T> {
        let Linked {
            previous,
            next,
            value,
        } = slots.remove(ticket)?;
        self.unlink(slots, ticket.slot, previous, next);
        Some(value)
    }

    pub(crate) fn relocate_before<'a, T>(
        &mut self,
        slots: &'a mut Slots<Linked<T>>,
        ticket: Ticket,
        successor: Option<Ticket>,
    ) -> Option<&'a mut T> {
        let next = successor.map(|successor| {
            debug_assert!(slots.get(successor).is_some(), "后继在表里");
            successor.slot
        });
        debug_assert_ne!(Some(ticket.slot), next, "重定位的后继异于自身");
        let entry = slots.get_mut(ticket)?;
        let (old_previous, old_next) = (entry.previous, entry.next);
        if old_next != next {
            self.unlink(slots, ticket.slot, old_previous, old_next);
            let new_previous = match next {
                Some(next) => slots.occupied(next).1.previous,
                None => self.tail,
            };
            {
                let moved = slots.occupied_mut(ticket.slot);
                moved.previous = new_previous;
                moved.next = next;
            }
            match new_previous {
                Some(previous) => slots.occupied_mut(previous).next = Some(ticket.slot),
                None => {
                    debug_assert_eq!(self.head, next, "没有前驱的后继是这条链表的队首");
                    self.head = Some(ticket.slot);
                }
            }
            match next {
                Some(next) => slots.occupied_mut(next).previous = Some(ticket.slot),
                None => self.tail = Some(ticket.slot),
            }
        }
        Some(&mut slots.occupied_mut(ticket.slot).value)
    }

    fn unlink<T>(
        &mut self,
        slots: &mut Slots<Linked<T>>,
        slot: u32,
        previous: Option<u32>,
        next: Option<u32>,
    ) {
        match previous {
            Some(previous) => slots.occupied_mut(previous).next = next,
            None => {
                debug_assert_eq!(self.head, Some(slot), "没有前驱的项是这条链表的队首");
                self.head = next;
            }
        }
        match next {
            Some(next) => slots.occupied_mut(next).previous = previous,
            None => {
                debug_assert_eq!(self.tail, Some(slot), "没有后继的项是这条链表的队尾");
                self.tail = previous;
            }
        }
    }

    pub(crate) fn pop_front<T>(&mut self, slots: &mut Slots<Linked<T>>) -> Option<T> {
        let head = self.head(slots)?;
        self.remove(slots, head)
    }

    /// 从队首到队尾。
    #[cfg(test)]
    pub(crate) fn iter<'s, T>(
        &self,
        slots: &'s Slots<Linked<T>>,
    ) -> impl Iterator<Item = (Ticket, &'s T)> + use<'s, T> {
        slots.walk(self.head, |linked| linked.next)
    }

    /// 从队尾到队首。
    pub(crate) fn iter_rev<'s, T>(
        &self,
        slots: &'s Slots<Linked<T>>,
    ) -> impl Iterator<Item = (Ticket, &'s T)> + use<'s, T> {
        slots.walk(self.tail, |linked| linked.previous)
    }

    /// 两个方向的链接一致，返回链表的长度：一张表只承载这些链表时，各链表的长度之和等于表里的
    /// 项数。
    #[cfg(test)]
    pub(crate) fn check<T>(&self, slots: &Slots<Linked<T>>) -> usize {
        // 多走一步：链接成环时也停得下来，长度超出表里的项数。
        let bound = slots.len() + 1;
        let forward: Vec<Ticket> = self
            .iter(slots)
            .take(bound)
            .map(|(ticket, _)| ticket)
            .collect();
        let mut backward: Vec<Ticket> = self
            .iter_rev(slots)
            .take(bound)
            .map(|(ticket, _)| ticket)
            .collect();
        backward.reverse();
        assert_eq!(forward, backward, "两个方向的链接一致");
        assert!(forward.len() < bound, "链表不成环");
        forward.len()
    }
}

impl<T> Slots<Linked<T>> {
    /// `ticket` 之后的项；`ticket` 必须在表里。
    pub(crate) fn next(&self, ticket: Ticket) -> Option<Ticket> {
        let linked = self.get(ticket).expect("起点在表里");
        linked.next.map(|slot| self.occupied(slot).0)
    }

    /// 从 `start` 到它所在链表的队尾；没有 `start` 时为空。
    pub(crate) fn iter_from(&self, start: Option<Ticket>) -> impl Iterator<Item = (Ticket, &T)> {
        debug_assert!(
            start.is_none_or(|start| self.get(start).is_some()),
            "起点在表里"
        );
        self.walk(start.map(|start| start.slot), |linked| linked.next)
    }

    fn walk(
        &self,
        start: Option<u32>,
        step: impl Fn(&Linked<T>) -> Option<u32>,
    ) -> impl Iterator<Item = (Ticket, &T)> {
        let mut cursor = start;
        iter::from_fn(move || {
            let (ticket, linked) = self.occupied(cursor?);
            cursor = step(linked);
            Some((ticket, &linked.value))
        })
    }
}
