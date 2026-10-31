use std::cmp::Ordering;

use smallvec::SmallVec;

/// 访问模式：读共享，写独占。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Shared,
    Exclusive,
}

/// 访问下标 = 桶号 × 2 + 模式位：同一个桶的两种模式相邻，独占在后。
const EXCLUSIVE: u32 = 1;

/// 桶数至多为 `2^MAX_BUCKET_BITS`：访问下标要放得进 `u32`。
pub const MAX_BUCKET_BITS: u32 = 30;

/// 键哈希到桶的映射，桶数为 2 的幂。
#[derive(Clone, Copy)]
pub(super) struct Buckets {
    bits: u32,
}

impl Buckets {
    pub(super) fn new(bits: u32) -> Self {
        assert!(
            bits <= MAX_BUCKET_BITS,
            "桶数至多为 2^{MAX_BUCKET_BITS}，实际为 2^{bits}"
        );
        Self { bits }
    }

    /// 访问下标的个数：每桶两个。
    pub(super) fn index_count(self) -> usize {
        2 << self.bits
    }

    pub(super) fn index(self, hash: u64, mode: Mode) -> u32 {
        let exclusive = match mode {
            Mode::Shared => 0,
            Mode::Exclusive => EXCLUSIVE,
        };
        (self.bucket(hash) << 1) | exclusive
    }

    /// 乘法移位：乘以 2^64/φ 取高位，低位相近的哈希也分散到各桶。只有一个桶时移位量为 64，
    /// `checked_shr` 给出 `None`。
    pub(super) fn bucket(self, hash: u64) -> u32 {
        let mixed = hash.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        mixed
            .checked_shr(u64::BITS - self.bits)
            .map_or(0, |bucket| bucket as u32)
    }
}

/// 一次登记的访问集：访问下标升序，每桶一个；同桶既读又写时取独占。由 `Vll::access` 给出；
/// 下标只取决于桶数，对桶数相同的任何 `Vll` 都有效。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessIndices(SmallVec<[u32; 4]>);

impl AccessIndices {
    /// `indices` 次序任意，可以重复。
    pub(super) fn from_indices(indices: impl IntoIterator<Item = u32>) -> Self {
        let mut indices: SmallVec<[u32; 4]> = indices.into_iter().collect();
        // 升序之后同桶的下标相邻；合并时取模式位的并，独占因此优先。
        indices.sort_unstable();
        indices.dedup_by(|later, kept| {
            let same_bucket = bucket_of(*later) == bucket_of(*kept);
            if same_bucket {
                *kept |= *later;
            }
            same_bucket
        });
        Self(indices)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = u32> {
        self.0.iter().copied()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    /// 两组下标都按桶升序，归并即可找出落在同一个桶上的一对。
    pub(super) fn conflicts(&self, other: &Self) -> bool {
        let (mut mine, mut theirs) = (self.0.as_slice(), other.0.as_slice());
        while let ([left, after_left @ ..], [right, after_right @ ..]) = (mine, theirs) {
            match bucket_of(*left).cmp(&bucket_of(*right)) {
                Ordering::Less => mine = after_left,
                Ordering::Greater => theirs = after_right,
                Ordering::Equal if conflict(*left, *right) => return true,
                Ordering::Equal => (mine, theirs) = (after_left, after_right),
            }
        }
        false
    }

    pub(super) fn conflicts_with_index(&self, index: u32) -> bool {
        self.iter().any(|own| conflict(own, index))
    }
}

/// 冲突规则：同一个桶，并且至少一个独占。
fn conflict(left: u32, right: u32) -> bool {
    bucket_of(left) == bucket_of(right) && (left | right) & EXCLUSIVE != 0
}

/// 与 `index` 冲突的访问下标，即同桶两种模式中按冲突规则与它冲突的那些。
pub(super) fn contenders(index: u32) -> impl Iterator<Item = u32> {
    let shared = index & !EXCLUSIVE;
    [shared, shared | EXCLUSIVE]
        .into_iter()
        .filter(move |&other| conflict(index, other))
}

fn bucket_of(index: u32) -> u32 {
    index >> 1
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{AccessIndices, Buckets, Mode, conflict, contenders};
    use crate::vll::tests::BUCKET_BITS;

    #[test]
    fn contenders_are_the_indices_that_conflict_under_the_rule() {
        for index in 0..8 {
            let expected: Vec<u32> = (0..8).filter(|&other| conflict(index, other)).collect();
            assert_eq!(contenders(index).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn a_shared_index_conflicts_only_with_the_exclusive_index_of_its_bucket() {
        assert!(!conflict(4, 4), "两个读不冲突");
        assert!(conflict(4, 5) && conflict(5, 4) && conflict(5, 5));
        assert!(!conflict(5, 6) && !conflict(3, 4), "不同的桶不冲突");
    }

    #[test]
    fn a_single_bucket_takes_every_hash() {
        let buckets = Buckets::new(0);
        assert_eq!(buckets.index_count(), 2);
        for hash in [0, 1, 0x9E37_79B9_7F4A_7C15, u64::MAX] {
            assert_eq!(buckets.bucket(hash), 0);
        }
    }

    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(BUCKET_BITS)]
    fn consecutive_hashes_spread_evenly_over_every_bucket(#[case] bits: u32) {
        let buckets = Buckets::new(bits);
        let mut counts = vec![0u32; 1 << bits];
        for hash in 0..16u64 << bits {
            counts[buckets.bucket(hash) as usize] += 1;
        }
        assert!(
            counts.iter().all(|&count| (8..=24).contains(&count)),
            "每个桶应当分到约 16 个哈希"
        );
    }

    #[test]
    #[should_panic(expected = "桶数至多为 2^30")]
    fn indices_must_fit_in_u32() {
        Buckets::new(31);
    }

    #[test]
    fn an_access_set_keeps_one_index_per_bucket_and_a_write_wins() {
        let buckets = Buckets::new(BUCKET_BITS);
        let (x, y) = (1, 2);
        let (bucket_x, bucket_y) = (buckets.bucket(x), buckets.bucket(y));
        assert_ne!(bucket_x, bucket_y, "场景里的两个键各落一个桶");

        let access = AccessIndices::from_indices(
            [
                (y, Mode::Shared),
                (x, Mode::Shared),
                (y, Mode::Exclusive),
                (x, Mode::Shared),
            ]
            .map(|(hash, mode)| buckets.index(hash, mode)),
        );
        let mut expected = vec![bucket_x * 2, bucket_y * 2 + 1];
        expected.sort_unstable();
        assert_eq!(access.iter().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn access_sets_conflict_only_on_a_shared_bucket_with_a_write() {
        let reads = AccessIndices::from_indices([2, 4, 8]);
        assert!(!reads.conflicts(&AccessIndices::from_indices([4, 6])));
        assert!(reads.conflicts(&AccessIndices::from_indices([0, 5])));
        assert!(AccessIndices::from_indices([9]).conflicts(&reads));
        assert!(!reads.conflicts(&AccessIndices::from_indices([])));
    }
}
