//! 路由：键按 hash tag 散列到所属的 shard；有操作落在别的 shard 上的单元按 shard 拆分成部分。

use std::hash::BuildHasher;

use foldhash::fast::FixedState;
use smallvec::SmallVec;

use super::operation::{Operation, OwnedOutcomes};
use super::unit::Operations;
use crate::runtime::cores::CoreId;

const ROUTING: FixedState = FixedState::with_seed(0x7068_616e_7461_736d);

/// 键所属的 shard，以核号给出：每个核一个 shard，shard 与所在的核同号。hash tag 规则与
/// Redis Cluster 相同：第一个 `{` 与其后第一个 `}` 之间非空时只散列这一段，否则散列整个键。
/// 种子固定，每个核都算出同一个 shard；代价是不可信的一方可以构造集中到一个核上的键。
pub fn shard_of(key: &[u8], cores: usize) -> CoreId {
    debug_assert_ne!(cores, 0, "至少有一个核");
    if cores == 1 {
        return CoreId::new(0);
    }
    let hash = ROUTING.hash_one(hash_tag(key));
    // 散列值乘核数取高 64 位，均匀映射到 `[0, cores)`。
    CoreId::new(((u128::from(hash) * cores as u128) >> 64) as usize)
}

fn hash_tag(key: &[u8]) -> &[u8] {
    let Some(open) = memchr::memchr(b'{', key) else {
        return key;
    };
    let after = &key[open + 1..];
    match memchr::memchr(b'}', after) {
        Some(close) if close > 0 => &after[..close],
        _ => key,
    }
}

/// 核数为 `cores` 时落在 `shard` 号 shard 上的键：`name` 后面接编号，取第一个落点相符的。
#[cfg(test)]
pub(crate) fn key_on(cores: usize, shard: usize, name: &str) -> String {
    (0u32..)
        .map(|index| format!("{name}:{index}"))
        .find(|key| shard_of(key.as_bytes(), cores).index() == shard)
        .expect("编号足够多时每个 shard 都有键")
}

/// 单元按操作的 shard 拆分成的部分：部分是单元落在一个 shard 上的操作。提交时按它取出各部分
/// 的操作，各部分的结果到齐之后按它排回调用顺序。
pub(in crate::engine) struct Split {
    /// 各部分的 shard，按首次出现的次序；下标就是部分号。
    shards: SmallVec<[CoreId; 2]>,
    /// 每个操作所在的部分号，按调用顺序；只有一个部分时为空，那个部分就是全部操作。
    order: Box<[u32]>,
}

impl Split {
    /// 按各操作的 shard 拆分，各部分按 shard 首次出现的次序排列。
    pub(in crate::engine) fn route(operations: &Operations<'_>, cores: usize) -> Self {
        let mut shards = SmallVec::new();
        let mut order = Vec::new();
        for (position, operation) in operations.iter().enumerate() {
            let shard = shard_of(operation.key(), cores);
            let index = shards
                .iter()
                .position(|&known| known == shard)
                .unwrap_or_else(|| {
                    shards.push(shard);
                    shards.len() - 1
                });
            if shards.len() > 1 {
                if order.is_empty() {
                    // 第二个部分出现时才补记此前在第一个部分的操作：只有一个部分的单元不分配。
                    order.reserve_exact(operations.len());
                    order.resize(position, 0);
                }
                order.push(u32::try_from(index).expect("部分数不超过核数"));
            }
        }
        Self {
            shards,
            order: order.into_boxed_slice(),
        }
    }

    /// 各部分的 shard，下标就是部分号。
    pub(in crate::engine) fn shards(&self) -> &[CoreId] {
        &self.shards
    }

    /// 第 `index` 个部分的操作，按调用顺序。
    pub(in crate::engine) fn part<'p, 'k>(
        &'p self,
        operations: &'p Operations<'k>,
        index: usize,
    ) -> impl Iterator<Item = Operation<'k>> + 'p {
        operations
            .iter()
            .enumerate()
            .filter_map(move |(position, operation)| {
                (self.part_of(position) == index).then_some(operation)
            })
    }

    /// 按部分号排列、每个部分按调用顺序的结果，排回整个单元的调用顺序。
    pub(in crate::engine) fn reassemble(
        &self,
        outcomes: impl IntoIterator<Item = OwnedOutcomes>,
    ) -> OwnedOutcomes {
        let mut outcomes = outcomes.into_iter();
        if self.order.is_empty() {
            return outcomes.next().expect("单元至少有一个部分");
        }
        let mut parts: SmallVec<[_; 2]> = outcomes.map(SmallVec::into_iter).collect();
        self.order
            .iter()
            .map(|&index| {
                parts[index as usize]
                    .next()
                    .expect("每个部分的结果数等于它的操作数")
            })
            .collect()
    }

    fn part_of(&self, position: usize) -> usize {
        self.order.get(position).map_or(0, |&index| index as usize)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{Split, hash_tag, key_on, shard_of};
    use crate::engine::Unit;
    use crate::engine::operation::{Operation, Outcome};
    use crate::engine::unit::Operations;
    use crate::runtime::cores::CoreId;

    #[rstest]
    #[case(b"{user1000}.following", b"user1000")]
    #[case(b"foo{}{bar}", b"foo{}{bar}")]
    #[case(b"{}", b"{}")]
    #[case(b"{", b"{")]
    #[case(b"}", b"}")]
    #[case(b"foo{bar", b"foo{bar")]
    #[case(b"foo{{bar}}zap", b"{bar")]
    #[case(b"foo{bar}{zap}", b"bar")]
    #[case(b"}{a}", b"a")]
    #[case(b"{{}}", b"{")]
    fn hash_tags_follow_the_redis_cluster_rule(#[case] key: &[u8], #[case] tag: &[u8]) {
        assert_eq!(
            hash_tag(key).escape_ascii().to_string(),
            tag.escape_ascii().to_string()
        );
    }

    #[test]
    fn keys_sharing_a_tag_route_to_one_shard() {
        for cores in 2..=11 {
            let shard = shard_of(b"{user1000}.following", cores);
            assert_eq!(shard_of(b"{user1000}.followers", cores), shard);
            assert_eq!(
                shard_of(b"user1000", cores),
                shard,
                "带 tag 的键只散列括号之间的内容"
            );
        }
    }

    #[test]
    fn a_single_core_routes_every_key_to_core_zero() {
        for key in [&b""[..], b"key", b"{tag}key", b"key:00042"] {
            assert_eq!(shard_of(key, 1), CoreId::new(0));
        }
    }

    #[test]
    fn routing_reaches_every_core() {
        const KEYS: usize = 10_000;
        for cores in [2, 3, 4, 8, 11] {
            let mut counts = vec![0; cores];
            for index in 0..KEYS {
                counts[shard_of(format!("key:{index:05}").as_bytes(), cores).index()] += 1;
            }
            let even = KEYS / cores;
            assert!(
                counts.iter().all(|&count| count > even * 3 / 4),
                "{cores} 个核上的键数相差太大：{counts:?}"
            );
        }
    }

    fn gets(keys: &[String]) -> Operations<'_> {
        let mut unit = Unit::with_capacity(keys.len());
        for key in keys {
            unit.get(key.as_bytes());
        }
        unit.into_operations()
    }

    #[test]
    fn a_unit_on_a_single_shard_records_no_order() {
        let keys = [key_on(2, 1, "a"), key_on(2, 1, "b"), key_on(2, 1, "c")];
        let operations = gets(&keys);
        let split = Split::route(&operations, 2);
        assert_eq!(split.shards(), [CoreId::new(1)]);
        assert!(split.order.is_empty(), "只有一个部分的单元不为部分号分配");
        assert_eq!(split.part(&operations, 0).count(), keys.len());
    }

    #[test]
    fn parts_follow_the_first_appearance_of_each_shard() {
        let keys = [
            key_on(3, 0, "a"),
            key_on(3, 0, "b"),
            key_on(3, 2, "c"),
            key_on(3, 0, "d"),
            key_on(3, 1, "e"),
            key_on(3, 2, "f"),
        ];
        let operations = gets(&keys);
        let split = Split::route(&operations, 3);
        assert_eq!(split.shards(), [0, 2, 1].map(CoreId::new));
        assert_eq!(split.order[..], [0, 0, 1, 0, 2, 1]);
        let keys_of = |index| {
            split
                .part(&operations, index)
                .map(|operation| operation.key())
                .collect::<Vec<_>>()
        };
        let key = |index: usize| keys[index].as_bytes();
        assert_eq!(keys_of(0), [key(0), key(1), key(3)]);
        assert_eq!(keys_of(1), [key(2), key(5)]);
        assert_eq!(keys_of(2), [key(4)]);
    }

    #[rstest]
    #[case::one_part(&[1, 1, 1])]
    #[case::two_parts_from_start(&[1, 2, 1])]
    #[case::several_parts(&[0, 0, 2, 0, 1, 2])]
    fn outcomes_gathered_by_part_return_to_call_order(#[case] shards: &[usize]) {
        let keys: Vec<String> = shards
            .iter()
            .enumerate()
            .map(|(position, &shard)| key_on(3, shard, &format!("key{position}")))
            .collect();
        let operations = gets(&keys);
        let split = Split::route(&operations, 3);

        // 每个结果带着它的操作在单元里的位置。
        let position = |operation: Operation<'_>| {
            keys.iter()
                .position(|key| key.as_bytes() == operation.key())
                .expect("操作来自这个单元")
        };
        let outcomes = (0..split.shards().len()).map(|index| {
            split
                .part(&operations, index)
                .map(|operation| Outcome::PushBack(Ok(position(operation))))
                .collect()
        });
        let positions: Vec<usize> = split
            .reassemble(outcomes)
            .into_iter()
            .map(|outcome| match outcome {
                Outcome::PushBack(Ok(position)) => position,
                other => panic!("结果 {other:?} 不是这里给出的"),
            })
            .collect();
        assert_eq!(positions, (0..keys.len()).collect::<Vec<_>>());
    }
}
