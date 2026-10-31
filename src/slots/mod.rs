//! 代数槽位表，与穿过它的双向链表。
//!
//! - 槽位表（[`Slots`]）：插入发出票据（[`Ticket`]），即项所在的槽位与插入时的代数；按票据存取时
//!   核对代数。槽位会复用，代数取自表内随每次插入递增的计数器，所以过时的票据匹配不到复用槽位的项。
//! - 链表（[`List`]）：链接与值一起存在槽位里（[`Linked`]），两端由持有者存放，所以一张表可以承载
//!   任意多条链表。插入、摘除与弹出队首都是常数时间。
//!
//! 代数只有 32 位，计数器回绕：同一张表又插入 2^32 次之后，过时的票据才可能与复用槽位的项身份
//! 相同。持有者要在那之前用掉或丢弃票据；crate 里过时的票据至多存活一次跨核往返（与交接相遇的
//! 取消所带的等待者编号），远在回绕之前。
//!
//! vll、runtime 与 engine 各自发出的编号都建在这里，所以这里只依赖 `slab`，不依赖 crate 里的任何
//! 模块。

mod list;
#[cfg(test)]
mod tests;

use slab::Slab;

pub(crate) use list::{Linked, List};

/// 票据：项所在的槽位与插入时的代数，只对发出它的表有意义。
///
/// [`Self::to_bits`] 编码为低 32 位槽位、高 32 位代数的 `u64`。表从不发出槽位 `u32::MAX`，所以
/// 槽位域为 `u32::MAX` 的位模式都不是票据，持有者可以拿它们编码票据之外的东西。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Ticket {
    slot: u32,
    generation: u32,
}

impl Ticket {
    pub(crate) fn to_bits(self) -> u64 {
        u64::from(self.generation) << 32 | u64::from(self.slot)
    }

    /// 槽位域为 `u32::MAX` 的位模式不是票据，给出 `None`。
    pub(crate) fn from_bits(bits: u64) -> Option<Self> {
        let slot = bits as u32;
        (slot != u32::MAX).then_some(Self {
            slot,
            generation: (bits >> 32) as u32,
        })
    }

    #[cfg(test)]
    pub(crate) fn same_slot(self, other: Self) -> bool {
        self.slot == other.slot
    }
}

/// 以票据存取的槽位表。
pub(crate) struct Slots<T> {
    entries: Slab<Entry<T>>,
    /// 下一次插入的代数。
    next_generation: u32,
}

struct Entry<T> {
    generation: u32,
    value: T,
}

impl<T> Slots<T> {
    pub(crate) fn new() -> Self {
        Self {
            entries: Slab::new(),
            next_generation: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn insert(&mut self, value: T) -> Ticket {
        self.insert_with(|_| value)
    }

    /// 以即将发出的票据构造值：值要记下自己的票据时不必先插入再改写。
    pub(crate) fn insert_with(&mut self, value: impl FnOnce(Ticket) -> T) -> Ticket {
        let vacant = self.entries.vacant_entry();
        let ticket = Ticket {
            slot: slot_number(vacant.key()),
            generation: self.next_generation,
        };
        self.next_generation = ticket.generation.wrapping_add(1);
        vacant.insert(Entry {
            generation: ticket.generation,
            value: value(ticket),
        });
        ticket
    }

    /// 票据过时时给出 `None`，下同。
    pub(crate) fn get(&self, ticket: Ticket) -> Option<&T> {
        self.entries
            .get(ticket.slot as usize)
            .filter(|entry| entry.generation == ticket.generation)
            .map(|entry| &entry.value)
    }

    pub(crate) fn get_mut(&mut self, ticket: Ticket) -> Option<&mut T> {
        self.entries
            .get_mut(ticket.slot as usize)
            .filter(|entry| entry.generation == ticket.generation)
            .map(|entry| &mut entry.value)
    }

    pub(crate) fn remove(&mut self, ticket: Ticket) -> Option<T> {
        self.get(ticket)?;
        Some(self.entries.remove(ticket.slot as usize).value)
    }

    /// 下一次插入发出的票据。
    #[cfg(test)]
    pub(crate) fn next_ticket(&self) -> Ticket {
        Ticket {
            slot: slot_number(self.entries.vacant_key()),
            generation: self.next_generation,
        }
    }

    /// 有项的 `slot` 上的票据与值。链表的链接只指向有项的槽位，所以不核对代数。
    fn occupied(&self, slot: u32) -> (Ticket, &T) {
        let entry = &self.entries[slot as usize];
        let ticket = Ticket {
            slot,
            generation: entry.generation,
        };
        (ticket, &entry.value)
    }

    fn occupied_mut(&mut self, slot: u32) -> &mut T {
        &mut self.entries[slot as usize].value
    }
}

fn slot_number(index: usize) -> u32 {
    u32::try_from(index)
        .ok()
        .filter(|&slot| slot != u32::MAX)
        .expect("表里的项少于 u32::MAX 个")
}
