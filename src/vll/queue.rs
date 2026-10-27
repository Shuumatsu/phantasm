use std::iter;

use slab::Slab;

/// 登记编号：槽位与代数，只对发出它的 VLL 有意义。槽位会复用，代数随每次插入递增：2^32 次
/// 插入之内，过时的编号匹配不到复用槽位的登记。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistrationId {
    pub(super) slot: u32,
    pub(super) generation: u32,
}

/// 在途登记的队列：穿过槽位的双向链表，任意位置的插入与摘除都是常数时间。次序只由插入位置
/// 决定。
pub(super) struct Queue<T> {
    nodes: Slab<Node<T>>,
    head: Option<u32>,
    tail: Option<u32>,
    next_generation: u32,
}

struct Node<T> {
    generation: u32,
    previous: Option<u32>,
    next: Option<u32>,
    entry: T,
}

impl<T> Node<T> {
    fn id(&self, slot: u32) -> RegistrationId {
        RegistrationId {
            slot,
            generation: self.generation,
        }
    }
}

impl<T> Queue<T> {
    pub(super) fn new() -> Self {
        Self {
            nodes: Slab::new(),
            head: None,
            tail: None,
            next_generation: 0,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub(super) fn get(&self, id: RegistrationId) -> Option<&T> {
        self.nodes
            .get(id.slot as usize)
            .filter(|node| node.generation == id.generation)
            .map(|node| &node.entry)
    }

    pub(super) fn get_mut(&mut self, id: RegistrationId) -> Option<&mut T> {
        self.nodes
            .get_mut(id.slot as usize)
            .filter(|node| node.generation == id.generation)
            .map(|node| &mut node.entry)
    }

    pub(super) fn head(&self) -> Option<RegistrationId> {
        self.head.map(|slot| self.nodes[slot as usize].id(slot))
    }

    pub(super) fn head_mut(&mut self) -> Option<(RegistrationId, &mut T)> {
        let slot = self.head?;
        let node = &mut self.nodes[slot as usize];
        Some((node.id(slot), &mut node.entry))
    }

    /// `id` 之后的登记；`id` 在队列里。
    pub(super) fn next(&self, id: RegistrationId) -> Option<RegistrationId> {
        debug_assert!(self.get(id).is_some(), "起点在队列里");
        self.nodes[id.slot as usize]
            .next
            .map(|slot| self.nodes[slot as usize].id(slot))
    }

    /// 从队首到队尾。
    pub(super) fn iter(&self) -> impl Iterator<Item = (RegistrationId, &T)> {
        self.walk(self.head, |node| node.next)
    }

    /// 从 `start` 到队尾；没有 `start` 时为空。
    pub(super) fn iter_from(
        &self,
        start: Option<RegistrationId>,
    ) -> impl Iterator<Item = (RegistrationId, &T)> {
        debug_assert!(
            start.is_none_or(|id| self.get(id).is_some()),
            "起点在队列里"
        );
        self.walk(start.map(|id| id.slot), |node| node.next)
    }

    /// 从队尾到队首。
    pub(super) fn iter_rev(&self) -> impl Iterator<Item = (RegistrationId, &T)> {
        self.walk(self.tail, |node| node.previous)
    }

    /// 插入到 `successor` 之前；没有 `successor` 时追加到队尾。
    pub(super) fn insert_before(
        &mut self,
        successor: Option<RegistrationId>,
        entry: T,
    ) -> RegistrationId {
        debug_assert!(
            successor.is_none_or(|id| self.get(id).is_some()),
            "后继在队列里"
        );
        let slot = u32::try_from(self.nodes.vacant_key()).expect("在途登记数放得进 u32");
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(1);

        let next = successor.map(|id| id.slot);
        let previous = match next {
            Some(next) => self.nodes[next as usize].previous,
            None => self.tail,
        };
        match previous {
            Some(previous) => self.nodes[previous as usize].next = Some(slot),
            None => self.head = Some(slot),
        }
        match next {
            Some(next) => self.nodes[next as usize].previous = Some(slot),
            None => self.tail = Some(slot),
        }
        self.nodes.insert(Node {
            generation,
            previous,
            next,
            entry,
        });
        RegistrationId { slot, generation }
    }

    pub(super) fn remove(&mut self, id: RegistrationId) -> Option<T> {
        self.get(id)?;
        let node = self.nodes.remove(id.slot as usize);
        match node.previous {
            Some(previous) => self.nodes[previous as usize].next = node.next,
            None => self.head = node.next,
        }
        match node.next {
            Some(next) => self.nodes[next as usize].previous = node.previous,
            None => self.tail = node.previous,
        }
        Some(node.entry)
    }

    fn walk(
        &self,
        start: Option<u32>,
        step: impl Fn(&Node<T>) -> Option<u32>,
    ) -> impl Iterator<Item = (RegistrationId, &T)> {
        let mut cursor = start;
        iter::from_fn(move || {
            let slot = cursor?;
            let node = &self.nodes[slot as usize];
            cursor = step(node);
            Some((node.id(slot), &node.entry))
        })
    }

    /// 两个方向的链接一致，并且串起全部槽位。
    #[cfg(test)]
    pub(super) fn check_links(&self) {
        let bound = self.nodes.len() + 1;
        let forward: Vec<u32> = self.iter().take(bound).map(|(id, _)| id.slot).collect();
        let mut backward: Vec<u32> = self.iter_rev().take(bound).map(|(id, _)| id.slot).collect();
        backward.reverse();
        assert_eq!(forward, backward, "两个方向的链接一致");
        assert_eq!(forward.len(), self.nodes.len(), "链表串起全部槽位");
    }
}
