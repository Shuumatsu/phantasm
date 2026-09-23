use std::hash::BuildHasher;

use hashbrown::HashTable;
use hashbrown::hash_table;

use super::compact_bytes::CompactKey;

type TableHasher = foldhash::fast::RandomState;

const H2_BITS: u32 = 7;
const DEFAULT_MAX_SEGMENT_BUCKETS: usize = 16_384;
const MAX_GLOBAL_DEPTH: u8 = 26;

struct Slot<V> {
    hash: u64,
    key: CompactKey,
    value: V,
}

pub(super) struct ExtendibleMap<V, const MAX_SEGMENT_BUCKETS: usize = DEFAULT_MAX_SEGMENT_BUCKETS> {
    hasher: TableHasher,
    len: usize,
    global_depth: u8,
    directory: Vec<u32>,
    segments: Vec<HashTable<Slot<V>>>,
    local_depths: Vec<u8>,
}

pub(super) enum Entry<'map, 'key, V, const MAX_SEGMENT_BUCKETS: usize = DEFAULT_MAX_SEGMENT_BUCKETS>
{
    Occupied(OccupiedEntry<'map, V>),
    Vacant(VacantEntry<'map, 'key, V, MAX_SEGMENT_BUCKETS>),
}

pub(super) struct OccupiedEntry<'map, V> {
    entry: hash_table::OccupiedEntry<'map, Slot<V>>,
    len: &'map mut usize,
}

pub(super) struct VacantEntry<
    'map,
    'key,
    V,
    const MAX_SEGMENT_BUCKETS: usize = DEFAULT_MAX_SEGMENT_BUCKETS,
> {
    map: &'map mut ExtendibleMap<V, MAX_SEGMENT_BUCKETS>,
    hash: u64,
    dir_index: usize,
    segment_id: usize,
    key: &'key [u8],
}

impl<V> OccupiedEntry<'_, V> {
    #[inline]
    pub(super) fn get(&self) -> &V {
        &self.entry.get().value
    }

    #[inline]
    pub(super) fn get_mut(&mut self) -> &mut V {
        &mut self.entry.get_mut().value
    }

    #[inline]
    pub(super) fn remove(self) -> V {
        *self.len -= 1;
        let (slot, _) = self.entry.remove();
        slot.value
    }
}

impl<'map, V> OccupiedEntry<'map, V> {
    #[inline]
    pub(super) fn into_mut(self) -> &'map mut V {
        &mut self.entry.into_mut().value
    }
}

impl<'map, V, const MAX_SEGMENT_BUCKETS: usize> VacantEntry<'map, '_, V, MAX_SEGMENT_BUCKETS> {
    #[inline]
    pub(super) fn insert(self, value: V) -> &'map mut V {
        let Self {
            map,
            hash,
            dir_index,
            mut segment_id,
            key,
        } = self;
        if map.exceeds_segment_cap(segment_id) {
            segment_id = map.rebuild_or_split(dir_index, segment_id, hash);
        }
        map.len += 1;
        let slot = Slot {
            hash,
            key: CompactKey::from_slice(key),
            value,
        };
        let inserted = map.segments[segment_id].insert_unique(hash, slot, |existing| existing.hash);
        &mut inserted.into_mut().value
    }
}

impl<V, const MAX_SEGMENT_BUCKETS: usize> ExtendibleMap<V, MAX_SEGMENT_BUCKETS> {
    const MAX_SEGMENT_LEN: usize = (MAX_SEGMENT_BUCKETS / 8) * 7;
    const IN_PLACE_REHASH_LIMIT: usize = Self::MAX_SEGMENT_LEN / 2;
    const REBUILD_THRESHOLD: usize = (Self::MAX_SEGMENT_LEN * 3) / 4;

    pub(super) fn new() -> Self {
        const {
            assert!(MAX_SEGMENT_BUCKETS.is_power_of_two() && MAX_SEGMENT_BUCKETS >= 8);
            assert!(
                H2_BITS + (MAX_GLOBAL_DEPTH as u32) + MAX_SEGMENT_BUCKETS.trailing_zeros()
                    <= u64::BITS
            );
        }
        Self {
            hasher: TableHasher::default(),
            len: 0,
            global_depth: 0,
            directory: Vec::new(),
            segments: vec![HashTable::new()],
            local_depths: vec![0],
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(super) fn get(&self, key: &[u8]) -> Option<&V> {
        let hash = self.hasher.hash_one(key);
        let (_, segment_id) = self.locate(hash);
        self.segments[segment_id]
            .find(hash, |slot| slot.key == *key)
            .map(|slot| &slot.value)
    }

    #[inline]
    pub(super) fn occupied(&mut self, key: &[u8]) -> Option<OccupiedEntry<'_, V>> {
        let hash = self.hasher.hash_one(key);
        let (_, segment_id) = self.locate(hash);
        let entry = self.segments[segment_id]
            .find_entry(hash, |slot| slot.key == *key)
            .ok()?;
        Some(OccupiedEntry {
            entry,
            len: &mut self.len,
        })
    }

    #[inline]
    pub(super) fn entry<'map, 'key>(
        &'map mut self,
        key: &'key [u8],
    ) -> Entry<'map, 'key, V, MAX_SEGMENT_BUCKETS> {
        let hash = self.hasher.hash_one(key);
        let (dir_index, segment_id) = self.locate(hash);
        if let Some(bucket) =
            self.segments[segment_id].find_bucket_index(hash, |slot| slot.key == *key)
        {
            let entry = self.segments[segment_id]
                .get_bucket_entry(bucket)
                .unwrap_or_else(|_| unreachable!());
            return Entry::Occupied(OccupiedEntry {
                entry,
                len: &mut self.len,
            });
        }
        Entry::Vacant(VacantEntry {
            map: self,
            hash,
            dir_index,
            segment_id,
            key,
        })
    }

    #[inline]
    pub(super) fn remove(&mut self, key: &[u8]) -> Option<V> {
        self.occupied(key).map(OccupiedEntry::remove)
    }

    #[cfg(test)]
    pub(super) fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.segments
            .iter()
            .flat_map(HashTable::iter)
            .map(|slot| (slot.key.as_slice(), &slot.value))
    }

    #[inline]
    fn locate(&self, hash: u64) -> (usize, usize) {
        if self.global_depth == 0 {
            return (0, 0);
        }
        let dir_index = self.directory_index(hash);
        (dir_index, self.directory[dir_index] as usize)
    }

    #[inline]
    fn directory_bits(hash: u64) -> u64 {
        hash << H2_BITS
    }

    #[inline]
    fn directory_index(&self, hash: u64) -> usize {
        debug_assert!(self.global_depth > 0);
        (Self::directory_bits(hash) >> (u64::BITS - u32::from(self.global_depth))) as usize
    }

    #[inline]
    fn split_goes_right(hash: u64, local_depth: u8) -> bool {
        ((Self::directory_bits(hash) >> (u64::BITS - 1 - u32::from(local_depth))) & 1) != 0
    }

    #[inline]
    fn exceeds_segment_cap(&self, segment_id: usize) -> bool {
        let segment = &self.segments[segment_id];
        segment.num_buckets() >= MAX_SEGMENT_BUCKETS
            && segment.len() == segment.capacity()
            && segment.len() >= Self::IN_PLACE_REHASH_LIMIT
    }

    #[cold]
    #[inline(never)]
    fn rebuild_or_split(
        &mut self,
        dir_index: usize,
        segment_id: usize,
        incoming_hash: u64,
    ) -> usize {
        let live_entries = self.segments[segment_id].len();
        let local_depth = self.local_depths[segment_id];

        if live_entries <= Self::REBUILD_THRESHOLD {
            let mut rebuilt = HashTable::with_capacity(Self::MAX_SEGMENT_LEN);
            for slot in self.segments[segment_id].drain() {
                rebuilt.insert_unique(slot.hash, slot, |existing| existing.hash);
            }
            self.segments[segment_id] = rebuilt;
            return segment_id;
        }

        if local_depth >= MAX_GLOBAL_DEPTH {
            return segment_id;
        }

        let doubled = local_depth == self.global_depth;
        if doubled {
            if self.global_depth == 0 {
                self.directory = vec![0, 0];
            } else {
                let mut grown = Vec::with_capacity(self.directory.len() * 2);
                for &id in &self.directory {
                    grown.push(id);
                    grown.push(id);
                }
                self.directory = grown;
            }
            self.global_depth += 1;
        }

        let child_capacity = Self::MAX_SEGMENT_LEN.max(live_entries / 2 + 1);
        let mut left = HashTable::with_capacity(child_capacity);
        let mut right = HashTable::with_capacity(child_capacity);
        for slot in self.segments[segment_id].drain() {
            let destination = if Self::split_goes_right(slot.hash, local_depth) {
                &mut right
            } else {
                &mut left
            };
            destination.insert_unique(slot.hash, slot, |existing| existing.hash);
        }

        let new_depth = local_depth + 1;
        let right_id = u32::try_from(self.segments.len()).expect("segment count fits in u32");
        self.segments[segment_id] = left;
        self.segments.push(right);
        self.local_depths[segment_id] = new_depth;
        self.local_depths.push(new_depth);

        let span = 1usize << (self.global_depth - local_depth);
        let adjusted_dir_index = if doubled { dir_index * 2 } else { dir_index };
        let block_start = adjusted_dir_index & !(span - 1);
        let half = span / 2;
        self.directory[block_start + half..block_start + span].fill(right_id);

        self.directory[self.directory_index(incoming_hash)] as usize
    }

    #[cfg(test)]
    fn check_invariants(&self) {
        assert_eq!(self.segments.len(), self.local_depths.len());
        let total: usize = self.segments.iter().map(HashTable::len).sum();
        assert_eq!(self.len, total);

        if self.global_depth == 0 {
            assert!(self.directory.is_empty());
            assert_eq!(self.segments.len(), 1);
            assert_eq!(self.local_depths[0], 0);
        } else {
            assert_eq!(self.directory.len(), 1usize << self.global_depth);
            let mut cursor = 0;
            while cursor < self.directory.len() {
                let id = self.directory[cursor] as usize;
                let depth = self.local_depths[id];
                assert!(depth > 0 && depth <= self.global_depth);
                let span = 1usize << (self.global_depth - depth);
                assert_eq!(cursor & (span - 1), 0);
                assert!(
                    self.directory[cursor..cursor + span]
                        .iter()
                        .all(|&entry| entry as usize == id)
                );
                cursor += span;
            }
        }

        for (segment_id, segment) in self.segments.iter().enumerate() {
            for slot in segment.iter() {
                assert_eq!(slot.hash, self.hasher.hash_one(slot.key.as_slice()));
                let (_, routed) = self.locate(slot.hash);
                assert_eq!(routed, segment_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::{Entry, ExtendibleMap};

    fn insert_or_update<V, const CAP: usize>(
        map: &mut ExtendibleMap<V, CAP>,
        key: &[u8],
        value: V,
    ) {
        match map.entry(key) {
            Entry::Occupied(mut occupied) => *occupied.get_mut() = value,
            Entry::Vacant(vacant) => {
                vacant.insert(value);
            }
        }
    }

    #[test]
    fn stays_at_depth_zero_until_segment_cap_then_splits_across_depths() {
        let mut map: ExtendibleMap<u64, 16> = ExtendibleMap::new();
        for index in 0..14u64 {
            let key = format!("key:{index:04}");
            insert_or_update(&mut map, key.as_bytes(), index);
            assert_eq!(map.global_depth, 0);
            map.check_invariants();
        }

        for index in 14..500u64 {
            let key = format!("long-prefix-for-heap-keys:{index:06}");
            insert_or_update(&mut map, key.as_bytes(), index);
        }
        assert!(map.global_depth >= 5);
        assert!(map.segments.iter().all(|seg| seg.num_buckets() <= 16));
        map.check_invariants();

        for index in 0..14u64 {
            let key = format!("key:{index:04}");
            assert_eq!(map.get(key.as_bytes()), Some(&index));
        }
        for index in 14..500u64 {
            let key = format!("long-prefix-for-heap-keys:{index:06}");
            assert_eq!(map.get(key.as_bytes()), Some(&index));
        }
    }

    #[test]
    fn tombstone_churn_rebuilds_in_place_without_growing_global_depth() {
        let mut map: ExtendibleMap<u64, 16> = ExtendibleMap::new();
        for round in 0..200u64 {
            let base = round * 8;
            for offset in 0..8 {
                let key = format!("churn:{offset}:{base}");
                insert_or_update(&mut map, key.as_bytes(), base + offset);
            }
            for offset in 0..8 {
                let key = format!("churn:{offset}:{base}");
                assert_eq!(map.remove(key.as_bytes()), Some(base + offset));
            }
            assert_eq!(map.global_depth, 0);
            assert_eq!(map.len(), 0);
            map.check_invariants();
        }
    }

    #[test]
    fn production_segment_cap_transitions_cleanly_across_first_splits() {
        let mut map: ExtendibleMap<usize> = ExtendibleMap::new();
        for index in 0..35_000usize {
            let key = format!("prod-key:{index:06}");
            insert_or_update(&mut map, key.as_bytes(), index);
        }
        assert!(map.global_depth >= 2);
        assert_eq!(map.len(), 35_000);
        map.check_invariants();
        for index in [0usize, 14_335, 14_336, 14_337, 28_672, 34_999] {
            let key = format!("prod-key:{index:06}");
            assert_eq!(map.get(key.as_bytes()), Some(&index));
        }
    }

    #[derive(Debug, Clone)]
    enum Op {
        Set { key: u8, value: u64 },
        Get { key: u8 },
        Remove { key: u8 },
        VacantNoop { key: u8 },
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (0u8..120, any::<u64>()).prop_map(|(key, value)| Op::Set { key, value }),
            3 => (0u8..120).prop_map(|key| Op::Get { key }),
            3 => (0u8..120).prop_map(|key| Op::Remove { key }),
            1 => (0u8..120).prop_map(|key| Op::VacantNoop { key }),
        ]
    }

    fn encoded_key(id: u8) -> Vec<u8> {
        if id.is_multiple_of(2) {
            format!("s:{id:03}").into_bytes()
        } else {
            format!("heap-allocated-key-exceeding-inline-cap:{id:03}").into_bytes()
        }
    }

    proptest! {
        #[test]
        fn matches_reference_hashmap_under_arbitrary_mutations(
            ops in prop::collection::vec(op_strategy(), 1..400),
        ) {
            let mut map: ExtendibleMap<u64, 16> = ExtendibleMap::new();
            let mut model: HashMap<Vec<u8>, u64> = HashMap::new();

            for op in ops {
                match op {
                    Op::Set { key, value } => {
                        let k = encoded_key(key);
                        insert_or_update(&mut map, &k, value);
                        model.insert(k, value);
                    }
                    Op::Get { key } => {
                        let k = encoded_key(key);
                        prop_assert_eq!(map.get(&k).copied(), model.get(&k).copied());
                    }
                    Op::Remove { key } => {
                        let k = encoded_key(key);
                        prop_assert_eq!(map.remove(&k), model.remove(&k));
                    }
                    Op::VacantNoop { key } => {
                        let k = encoded_key(key);
                        let expected = model.get(&k).copied();
                        let found = match map.entry(&k) {
                            Entry::Occupied(occupied) => Some(*occupied.get()),
                            Entry::Vacant(_) => None,
                        };
                        prop_assert_eq!(found, expected);
                    }
                }
                prop_assert_eq!(map.len(), model.len());
            }
            map.check_invariants();
        }
    }
}
