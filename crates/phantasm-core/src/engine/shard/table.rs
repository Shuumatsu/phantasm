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
}
