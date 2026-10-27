//! 排序键的时钟：每核一个混合逻辑时钟（HLC），物理时间由部署注入。

#[cfg(test)]
use std::cell::Cell;
use std::rc::Rc;
use std::time::Instant;

use crate::runtime::cores::CoreId;
use crate::vll::SortKey;

/// 排序键的物理时间：各核共用一个起点的微秒数。
pub trait PhysicalClock {
    fn micros(&self) -> u64;
}

/// 单调时钟：自 `epoch` 起的微秒数，各核以同一个 `epoch` 构造。
pub struct MonotonicClock {
    epoch: Instant,
}

impl MonotonicClock {
    pub fn new(epoch: Instant) -> Self {
        Self { epoch }
    }
}

impl PhysicalClock for MonotonicClock {
    fn micros(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX)
    }
}

/// 本核的 HLC。排序键 = 逻辑时间左移核号的位数，低位是核号：各核的排序键互不相同。逻辑时间不小于
/// 物理时间，并吸收本核见过的排序键，所以本核随后取的排序键大于它见过的一切排序键。
pub(in crate::engine) struct Clock {
    core: u64,
    core_bits: u32,
    /// 最近取出或吸收的逻辑时间。
    last: u64,
    physical: Rc<dyn PhysicalClock>,
}

impl Clock {
    /// `cores` 个核中的 `here` 号核：核号占 `cores - 1` 所需的位数，单核时不占位。
    pub(in crate::engine) fn new(
        here: CoreId,
        cores: usize,
        physical: Rc<dyn PhysicalClock>,
    ) -> Self {
        debug_assert!(here.index() < cores, "核号小于核数");
        Self {
            core: here.index() as u64,
            core_bits: usize::BITS - (cores - 1).leading_zeros(),
            last: 0,
            physical,
        }
    }

    /// 新的排序键：大于本核此前取出与吸收的一切排序键。
    pub(in crate::engine) fn next(&mut self) -> SortKey {
        self.last = self.physical.micros().max(self.last + 1);
        SortKey::new(self.last << self.core_bits | self.core)
    }

    /// 吸收收到的排序键。
    pub(in crate::engine) fn observe(&mut self, key: SortKey) {
        self.last = self.last.max(key.get() >> self.core_bits);
    }
}

/// 测试拨动的物理时钟：读数只随 `set` 与 `advance` 改变。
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
    fn keys_from_different_cores_never_collide() {
        let physical = Rc::new(ManualClock::default());
        let mut clocks: Vec<Clock> = (0..3).map(|core| clock(core, 3, &physical)).collect();
        let mut keys = Vec::new();
        for round in 0..20 {
            if round % 7 == 0 {
                physical.advance(1);
            }
            for clock in &mut clocks {
                keys.push(clock.next());
            }
        }
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), 60, "各核的排序键低位是核号，互不相同");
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
            clock.next().get(),
            500 << 2 | 1,
            "物理时间领先时逻辑时间取物理时间"
        );
        physical.set(400);
        assert_eq!(
            clock.next().get(),
            501 << 2 | 1,
            "物理时间回退时逻辑时间照常递增"
        );
    }
}
