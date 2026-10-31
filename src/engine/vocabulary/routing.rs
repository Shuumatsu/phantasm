//! 路由：键按 hash tag 散列到所属的 shard。

use std::hash::BuildHasher;

use foldhash::fast::FixedState;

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
/// 测试据此把键摆到指定的 shard 上。
pub fn key_on(cores: usize, shard: usize, name: &str) -> String {
    assert!(shard < cores, "{cores} 个核里没有 {shard} 号 shard");
    (0u32..)
        .map(|index| format!("{name}:{index}"))
        .find(|key| shard_of(key.as_bytes(), cores).index() == shard)
        .expect("编号足够多时每个 shard 都有键")
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{hash_tag, key_on, shard_of};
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

    #[test]
    fn a_placed_key_routes_to_its_shard() {
        for cores in [1, 2, 3, 4, 11] {
            for shard in 0..cores {
                let key = key_on(cores, shard, "placed");
                assert_eq!(shard_of(key.as_bytes(), cores), CoreId::new(shard), "{key}");
            }
        }
    }
}
