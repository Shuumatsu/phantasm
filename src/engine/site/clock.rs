#[cfg(test)]
use std::cell::Cell;
use std::rc::Rc;

use crate::runtime::cores::CoreId;
use crate::vll::SortKey;

pub(crate) trait PhysicalClock {
    fn micros(&self) -> u64;
}

pub(super) struct Clock {
    core: u64,
    cores: u64,
    core_bits: u32,
    last: u64,
    physical: Rc<dyn PhysicalClock>,
}

impl Clock {
    pub(super) fn new(here: CoreId, cores: usize, physical: Rc<dyn PhysicalClock>) -> Self {
        debug_assert!(here.index() < cores, "核号小于核数");
        Self {
            core: here.index() as u64,
            cores: cores as u64,
            core_bits: usize::BITS - (cores - 1).leading_zeros(),
            last: 0,
            physical,
        }
    }

    pub(super) fn next(&mut self) -> SortKey {
        self.last = self.physical.micros().max(self.last + 1);
        let tie = if self.core_bits == 0 {
            0
        } else {
            (self.core + self.last) % self.cores
        };
        SortKey::new(self.last << self.core_bits | tie)
    }

    pub(super) fn observe(&mut self, key: SortKey) {
        self.last = self.last.max(key.get() >> self.core_bits);
    }

    pub(super) fn watermark(&self) -> SortKey {
        SortKey::new(self.last << self.core_bits)
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct ManualClock(Cell<u64>);

#[cfg(test)]
impl ManualClock {
    pub(crate) fn set(&self, micros: u64) {
        self.0.set(micros);
    }

    pub(crate) fn advance(&self, micros: u64) {
        self.0.set(self.0.get() + micros);
    }
}

#[cfg(test)]
impl PhysicalClock for ManualClock {
    fn micros(&self) -> u64 {
        self.0.get()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use rstest::rstest;

    use super::{Clock, ManualClock};
    use crate::runtime::cores::CoreId;

    fn clock(here: usize, cores: usize, physical: &Rc<ManualClock>) -> Clock {
        Clock::new(CoreId::new(here), cores, physical.clone())
    }

    #[rstest]
    #[case(1, 0)]
    #[case(2, 1)]
    #[case(3, 2)]
    #[case(4, 2)]
    #[case(5, 3)]
    #[case(8, 3)]
    #[case(9, 4)]
    fn the_core_number_takes_the_bits_of_the_largest_core_number(
        #[case] cores: usize,
        #[case] bits: u32,
    ) {
        let physical = Rc::new(ManualClock::default());
        assert_eq!(clock(cores - 1, cores, &physical).core_bits, bits);
    }

    #[test]
    fn keys_from_one_core_strictly_increase_even_when_physical_time_stands_still() {
        let physical = Rc::new(ManualClock::default());
        let mut clock = clock(2, 3, &physical);
        let mut previous = clock.next();
        for step in 0..100 {
            if step % 10 == 0 {
                physical.advance(1);
            }
            let key = clock.next();
            assert!(key > previous, "同一个核的排序键严格递增");
            previous = key;
        }
    }

    #[test]
    fn keys_from_different_cores_never_collide_and_rotate_tie_breaking_fairly() {
        let physical = Rc::new(ManualClock::default());
        let mut clocks: Vec<Clock> = (0..3).map(|core| clock(core, 3, &physical)).collect();
        let mut keys = Vec::new();
        let mut winners = [0usize; 3];
        for round in 0..30 {
            physical.advance(1);
            let round_keys: Vec<_> = clocks.iter_mut().map(Clock::next).collect();
            let smallest = round_keys
                .iter()
                .enumerate()
                .min_by_key(|&(_, key)| key)
                .unwrap()
                .0;
            winners[smallest] += 1;
            keys.extend(round_keys);
            if round % 7 == 0 {
                for clock in &mut clocks {
                    keys.push(clock.next());
                }
            }
        }
        let total = keys.len();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), total, "各核的排序键互不相同");
        assert_eq!(
            winners,
            [10, 10, 10],
            "同微秒低位按逻辑时间轮转，消除静态核号偏置"
        );
    }

    #[test]
    fn a_key_taken_after_observing_another_exceeds_it() {
        let (slow, fast) = (
            Rc::new(ManualClock::default()),
            Rc::new(ManualClock::default()),
        );
        fast.set(1_000);
        let mut behind = clock(0, 2, &slow);
        let mut ahead = clock(1, 2, &fast);
        let observed = ahead.next();
        assert!(behind.next() < observed, "物理时间落后的核取的排序键更小");
        behind.observe(observed);
        assert!(behind.next() > observed, "吸收之后取的排序键更大");
    }

    #[test]
    fn physical_time_dominates_when_it_is_ahead() {
        let physical = Rc::new(ManualClock::default());
        let mut clock = clock(1, 4, &physical);
        clock.next();
        physical.set(500);
        assert_eq!(
            clock.next().get() >> 2,
            500,
            "物理时间领先时逻辑时间取物理时间"
        );
        physical.set(400);
        assert_eq!(
            clock.next().get() >> 2,
            501,
            "物理时间回退时逻辑时间照常递增"
        );
    }
}
