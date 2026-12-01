use std::collections::VecDeque;

use proptest::prelude::*;
use proptest::sample::Index;

use super::{Linked, List, Slots, Ticket};

/// 一张表上交错的链表数。
const LISTS: usize = 3;

#[derive(Debug, Clone)]
enum Step {
    PushBack {
        list: usize,
    },
    /// 插到链表里的某一项之前；链表为空时追加。
    InsertBefore {
        list: usize,
        successor: Index,
    },
    /// 以票据摘除链表里的某一项。
    Remove {
        list: usize,
        which: Index,
    },
    PopFront {
        list: usize,
    },
    RelocateBefore {
        list: usize,
        which: Index,
        successor: Option<Index>,
    },
    Update {
        list: usize,
        which: Index,
    },
    /// 已经摘除的项的票据，交给任一条链表摘除。
    Retired {
        which: Index,
        list: usize,
    },
    /// 任意构造的票据：恰好等于表里某一项的票据时匹配那一项，否则交给任一条链表摘除。
    Forged {
        ticket: Ticket,
        list: usize,
    },
}

fn step() -> impl Strategy<Value = Step> {
    let list = || 0..LISTS;
    // 槽位既落在表里也落在表外；代数常常落在计数器走过的范围里，与表里的项撞上。
    let forged = (0..80u32, prop_oneof![0..64u32, any::<u32>()])
        .prop_map(|(slot, generation)| Ticket { slot, generation });
    prop_oneof![
        3 => list().prop_map(|list| Step::PushBack { list }),
        3 => (list(), any::<Index>())
            .prop_map(|(list, successor)| Step::InsertBefore { list, successor }),
        2 => (list(), any::<Index>()).prop_map(|(list, which)| Step::Remove { list, which }),
        1 => list().prop_map(|list| Step::PopFront { list }),
        2 => (list(), any::<Index>(), proptest::option::of(any::<Index>())).prop_map(
            |(list, which, successor)| Step::RelocateBefore {
                list,
                which,
                successor,
            },
        ),
        1 => (list(), any::<Index>()).prop_map(|(list, which)| Step::Update { list, which }),
        1 => (any::<Index>(), list()).prop_map(|(which, list)| Step::Retired { which, list }),
        1 => (forged, list()).prop_map(|(ticket, list)| Step::Forged { ticket, list }),
    ]
}

/// 一张表与穿过它的几条链表，旁边是朴素模型：每条链表按次序排列的票据与值，以及摘除过的票据。
struct Harness {
    slots: Slots<Linked<u32>>,
    lists: [List; LISTS],
    model: [VecDeque<(Ticket, u32)>; LISTS],
    retired: Vec<Ticket>,
    next_value: u32,
}

impl Harness {
    fn new() -> Self {
        Self {
            slots: Slots::new(),
            lists: Default::default(),
            model: Default::default(),
            retired: Vec::new(),
            next_value: 0,
        }
    }

    fn run(&mut self, step: Step) -> Result<(), TestCaseError> {
        match step {
            Step::PushBack { list } => {
                let end = self.model[list].len();
                self.insert(list, end, |list, slots, value| list.push_back(slots, value))?;
            }
            Step::InsertBefore { list, successor } => {
                let queue = &self.model[list];
                let (position, successor) = if queue.is_empty() {
                    (0, None)
                } else {
                    let position = successor.index(queue.len());
                    (position, Some(queue[position].0))
                };
                self.insert(list, position, |list, slots, value| {
                    list.insert_before(slots, successor, value)
                })?;
            }
            Step::Remove { list, which } => {
                if !self.model[list].is_empty() {
                    let position = which.index(self.model[list].len());
                    let (ticket, value) = self.model[list].remove(position).expect("位置在队列里");
                    prop_assert_eq!(
                        self.lists[list].remove(&mut self.slots, ticket),
                        Some(value)
                    );
                    self.retired.push(ticket);
                }
            }
            Step::PopFront { list } => {
                let expected = self.model[list].pop_front();
                prop_assert_eq!(
                    self.lists[list].pop_front(&mut self.slots),
                    expected.map(|(_, value)| value)
                );
                self.retired.extend(expected.map(|(ticket, _)| ticket));
            }
            Step::RelocateBefore {
                list,
                which,
                successor,
            } => {
                if !self.model[list].is_empty() {
                    let from = which.index(self.model[list].len());
                    let (ticket, value) = self.model[list][from];
                    let successor_ticket = successor
                        .map(|choice| {
                            let target = choice.index(self.model[list].len());
                            self.model[list][target].0
                        })
                        .filter(|&target| target != ticket);
                    let moved =
                        self.lists[list].relocate_before(&mut self.slots, ticket, successor_ticket);
                    prop_assert_eq!(moved.copied(), Some(value));
                    self.model[list].remove(from);
                    let destination = match successor_ticket {
                        Some(target) => self.model[list]
                            .iter()
                            .position(|&(candidate, _)| candidate == target)
                            .expect("后继仍在队列里"),
                        None => self.model[list].len(),
                    };
                    self.model[list].insert(destination, (ticket, value));
                }
            }
            Step::Update { list, which } => {
                if !self.model[list].is_empty() {
                    let value = self.next_value();
                    let position = which.index(self.model[list].len());
                    let entry = &mut self.model[list][position];
                    entry.1 = value;
                    self.slots.get_mut(entry.0).expect("票据在表里").value = value;
                }
            }
            Step::Retired { which, list } => {
                if !self.retired.is_empty() {
                    let ticket = self.retired[which.index(self.retired.len())];
                    self.reject(ticket, list)?;
                }
            }
            Step::Forged { ticket, list } => {
                prop_assert_eq!(Ticket::from_bits(ticket.to_bits()), Some(ticket));
                prop_assert_eq!(
                    Ticket::from_bits(ticket.to_bits() | u64::from(u32::MAX)),
                    None,
                    "槽位域为 u32::MAX 的位模式不是票据"
                );
                let live = self
                    .model
                    .iter()
                    .flatten()
                    .find(|&&(live, _)| live == ticket)
                    .map(|&(_, value)| value);
                match live {
                    Some(value) => prop_assert_eq!(
                        self.slots.get(ticket).map(|linked| linked.value),
                        Some(value)
                    ),
                    None => self.reject(ticket, list)?,
                }
            }
        }
        self.check()
    }

    fn next_value(&mut self) -> u32 {
        let value = self.next_value;
        self.next_value += 1;
        value
    }

    /// 以 `insert` 把新值插进 `list`，在模型里插在 `position`：发出的票据就是事先预告的那张。
    fn insert(
        &mut self,
        list: usize,
        position: usize,
        insert: impl FnOnce(&mut List, &mut Slots<Linked<u32>>, u32) -> Ticket,
    ) -> Result<(), TestCaseError> {
        let value = self.next_value();
        let expected = self.slots.next_ticket();
        let ticket = insert(&mut self.lists[list], &mut self.slots, value);
        prop_assert_eq!(ticket, expected, "插入发出预告的票据");
        prop_assert_eq!(Ticket::from_bits(ticket.to_bits()), Some(ticket));
        self.model[list].insert(position, (ticket, value));
        Ok(())
    }

    /// 不指向表里任何项的票据：存取与摘除都落空，表与链表不变（随后的核对确认）。
    fn reject(&mut self, ticket: Ticket, list: usize) -> Result<(), TestCaseError> {
        prop_assert!(self.slots.get(ticket).is_none());
        prop_assert!(self.slots.get_mut(ticket).is_none());
        prop_assert!(self.slots.remove(ticket).is_none());
        prop_assert!(self.lists[list].remove(&mut self.slots, ticket).is_none());
        prop_assert!(
            self.lists[list]
                .relocate_before(&mut self.slots, ticket, None)
                .is_none()
        );
        Ok(())
    }

    fn check(&self) -> Result<(), TestCaseError> {
        let mut listed = 0;
        for (list, queue) in self.lists.iter().zip(&self.model) {
            listed += list.check(&self.slots);
            let expected: Vec<(Ticket, u32)> = queue.iter().copied().collect();
            let forward: Vec<(Ticket, u32)> = list
                .iter(&self.slots)
                .map(|(ticket, &value)| (ticket, value))
                .collect();
            prop_assert_eq!(&forward, &expected, "从队首到队尾");
            let mut backward: Vec<(Ticket, u32)> = list
                .iter_rev(&self.slots)
                .map(|(ticket, &value)| (ticket, value))
                .collect();
            backward.reverse();
            prop_assert_eq!(&backward, &expected, "从队尾到队首");
            prop_assert_eq!(list.is_empty(), expected.is_empty());
            prop_assert_eq!(
                list.head(&self.slots),
                expected.first().map(|&(ticket, _)| ticket)
            );
            for (position, &(ticket, _)) in expected.iter().enumerate() {
                let suffix: Vec<(Ticket, u32)> = self
                    .slots
                    .iter_from(Some(ticket))
                    .map(|(ticket, &value)| (ticket, value))
                    .collect();
                prop_assert_eq!(&suffix[..], &expected[position..], "从一项到队尾");
                prop_assert_eq!(
                    self.slots.next(ticket),
                    expected.get(position + 1).map(|&(next, _)| next)
                );
            }
        }
        prop_assert!(self.slots.iter_from(None).next().is_none());
        prop_assert_eq!(listed, self.slots.len(), "链表串起表里的全部项");
        prop_assert_eq!(self.slots.is_empty(), listed == 0);
        for &(ticket, value) in self.model.iter().flatten() {
            prop_assert_eq!(
                self.slots.get(ticket).map(|linked| linked.value),
                Some(value)
            );
        }
        for &ticket in &self.retired {
            prop_assert!(
                self.slots.get(ticket).is_none(),
                "摘除之后票据过时，匹配不到复用槽位的项"
            );
        }
        Ok(())
    }
}

proptest! {
    #[test]
    fn tickets_resolve_exactly_while_their_entries_stay_and_lists_keep_their_order(
        steps in prop::collection::vec(step(), 1..256),
    ) {
        let mut harness = Harness::new();
        for step in steps {
            harness.run(step)?;
        }
    }
}

#[test]
fn insert_with_hands_the_value_the_ticket_it_issues() {
    let mut slots = Slots::new();
    let first = slots.insert_with(|ticket| ticket);
    assert_eq!(slots.remove(first), Some(first));

    let reusing = slots.insert_with(|ticket| ticket);
    assert!(
        reusing.same_slot(first) && reusing != first,
        "复用槽位，代数不同"
    );
    assert_eq!(slots.get(reusing), Some(&reusing));
}

#[test]
fn removing_every_entry_of_a_long_list_in_either_order_empties_it() {
    // 摘除若随链表长度线性增长，两种次序中总有一种要走约 2^31 步，测试会明显变慢。
    let count: u32 = 1 << 16;
    for in_insertion_order in [true, false] {
        let mut slots = Slots::new();
        let mut list = List::default();
        let mut tickets: Vec<Ticket> = (0..count)
            .map(|value| list.push_back(&mut slots, value))
            .collect();
        if !in_insertion_order {
            tickets.reverse();
        }
        for ticket in tickets {
            assert!(list.remove(&mut slots, ticket).is_some());
        }
        assert!(list.is_empty());
        assert!(slots.is_empty());
    }
}
