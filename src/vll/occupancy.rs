use std::fmt;

use super::access::{AccessIndices, contenders};

/// 每个访问下标一个计数，即论文的 C_S 与 C_X：在途的登记从准入到离开一直占用。
pub(super) struct Occupancy {
    counts: Box<[u32]>,
    /// 全部计数之和，只供检查：在途登记的各下标计数都对、总和也对时，其余下标必然为零，检查
    /// 因此不必遍历全部计数。
    #[cfg(test)]
    total: usize,
}

impl Occupancy {
    pub(super) fn new(index_count: usize) -> Self {
        Self {
            counts: vec![0; index_count].into_boxed_slice(),
            #[cfg(test)]
            total: 0,
        }
    }

    /// 与 `index` 冲突的占用数。
    pub(super) fn contention(&self, index: u32) -> usize {
        contenders(index)
            .map(|other| self.counts[other as usize] as usize)
            .sum()
    }

    pub(super) fn conflicts(&self, access: &AccessIndices) -> bool {
        access.iter().any(|index| self.contention(index) > 0)
    }

    pub(super) fn occupy(&mut self, access: &AccessIndices) {
        for index in access.iter() {
            let count = &mut self.counts[index as usize];
            *count = count.checked_add(1).expect("占用计数溢出");
        }
        #[cfg(test)]
        {
            self.total += access.len();
        }
    }

    pub(super) fn release(&mut self, access: &AccessIndices) {
        for index in access.iter() {
            let count = &mut self.counts[index as usize];
            *count = count.checked_sub(1).expect("释放多于占用，记账已经错位");
        }
        #[cfg(test)]
        {
            self.total -= access.len();
        }
    }

    #[cfg(test)]
    pub(super) fn is_vacant(&self) -> bool {
        self.counts.iter().all(|&count| count == 0)
    }

    /// 计数等于 `accesses` 的占用之和。
    #[cfg(test)]
    pub(super) fn check<'a>(&self, accesses: impl IntoIterator<Item = &'a AccessIndices>) {
        let mut expected = std::collections::BTreeMap::new();
        for index in accesses.into_iter().flat_map(AccessIndices::iter) {
            *expected.entry(index).or_insert(0) += 1;
        }
        for (&index, &count) in &expected {
            assert_eq!(
                self.counts[index as usize], count,
                "下标 {index} 的计数等于占用它的在途登记数"
            );
        }
        assert_eq!(
            self.total,
            expected.values().map(|&count| count as usize).sum(),
            "在途登记之外的下标计数为零"
        );
    }
}

impl fmt::Debug for Occupancy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(
                self.counts
                    .iter()
                    .enumerate()
                    .filter(|(_, count)| **count != 0),
            )
            .finish()
    }
}

/// 扫描用的临时标记，即论文的 D_S 与 D_X：每个访问下标一位。标记不计数，清除一个登记的标记
/// 会连带清除同一下标上别的登记的标记，所以一次扫描结束时整批清除。
pub(super) struct Scratch {
    words: Box<[u64]>,
}

impl Scratch {
    pub(super) fn new(index_count: usize) -> Self {
        Self {
            words: vec![0; index_count.div_ceil(u64::BITS as usize)].into_boxed_slice(),
        }
    }

    /// 标记 `access` 的下标，返回此前的标记里有没有与它冲突的。访问集每桶只有一个下标，先标记
    /// 的下标不影响其余下标的判定。
    pub(super) fn mark(&mut self, access: &AccessIndices) -> bool {
        let mut contended = false;
        for index in access.iter() {
            contended |= contenders(index).any(|other| self.is_marked(other));
            let (word, bit) = locate(index);
            self.words[word] |= bit;
        }
        contended
    }

    pub(super) fn clear(&mut self, access: &AccessIndices) {
        for index in access.iter() {
            let (word, bit) = locate(index);
            self.words[word] &= !bit;
        }
    }

    fn is_marked(&self, index: u32) -> bool {
        let (word, bit) = locate(index);
        self.words[word] & bit != 0
    }

    #[cfg(test)]
    pub(super) fn is_clear(&self) -> bool {
        // 整块与零比较走 memcmp：未优化的测试构建里逐字比较要慢上几十倍。
        const CLEAR: [u64; 256] = [0; 256];
        self.words
            .chunks(CLEAR.len())
            .all(|chunk| *chunk == CLEAR[..chunk.len()])
    }
}

impl fmt::Debug for Scratch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let marked: u32 = self.words.iter().map(|word| word.count_ones()).sum();
        f.debug_struct("Scratch").field("marked", &marked).finish()
    }
}

fn locate(index: u32) -> (usize, u64) {
    ((index / u64::BITS) as usize, 1 << (index % u64::BITS))
}
