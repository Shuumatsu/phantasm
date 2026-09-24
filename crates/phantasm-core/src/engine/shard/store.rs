use std::collections::VecDeque;
use std::mem;

use bytes::Bytes;

use super::compact_bytes::{CompactKey, CompactValueBytes};
use super::table::{Entry, ExtendibleMap};
use crate::engine::vocabulary::operation::WrongType;

enum StoredValue {
    ByteString(CompactValueBytes),
    List(VecDeque<Bytes>),
}

pub(super) struct KeyValueStore {
    entries: ExtendibleMap<StoredValue>,
    created_lists: Vec<CompactKey>,
}

impl KeyValueStore {
    pub(super) fn new() -> Self {
        Self {
            entries: ExtendibleMap::new(),
            created_lists: Vec::new(),
        }
    }

    pub(super) fn key_count(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub(super) fn get(&self, key: &[u8]) -> Result<Option<&[u8]>, WrongType> {
        match self.entries.get(key) {
            None => Ok(None),
            Some(StoredValue::ByteString(bytes)) => Ok(Some(bytes.as_slice())),
            Some(StoredValue::List(_)) => Err(WrongType),
        }
    }

    #[inline]
    pub(super) fn set(&mut self, key: &[u8], value: &[u8]) {
        match self.entries.entry(key) {
            Entry::Occupied(mut occupied) => match occupied.get_mut() {
                StoredValue::ByteString(existing) => existing.replace_from_slice(value),
                other => *other = StoredValue::ByteString(CompactValueBytes::from_slice(value)),
            },
            Entry::Vacant(vacant) => {
                vacant.insert(StoredValue::ByteString(CompactValueBytes::from_slice(
                    value,
                )));
            }
        }
    }

    #[inline]
    pub(super) fn delete(&mut self, key: &[u8]) -> bool {
        self.entries.remove(key).is_some()
    }

    pub(super) fn push_back(
        &mut self,
        key: &[u8],
        elements: &[impl AsRef<[u8]>],
    ) -> Result<usize, WrongType> {
        let list = match self.entries.entry(key) {
            Entry::Occupied(occupied) => match occupied.into_mut() {
                StoredValue::List(list) => list,
                StoredValue::ByteString(_) => return Err(WrongType),
            },
            Entry::Vacant(_) if elements.is_empty() => return Ok(0),
            Entry::Vacant(vacant) => {
                self.created_lists.push(CompactKey::from_slice(key));
                let StoredValue::List(list) =
                    vacant.insert(StoredValue::List(VecDeque::with_capacity(elements.len())))
                else {
                    unreachable!()
                };
                list
            }
        };

        for element in elements {
            list.push_back(Bytes::copy_from_slice(element.as_ref()));
        }
        Ok(list.len())
    }

    pub(super) fn pop_front(&mut self, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
        let Some(mut occupied) = self.entries.occupied(key) else {
            return Ok(None);
        };
        let StoredValue::List(list) = occupied.get_mut() else {
            return Err(WrongType);
        };

        let popped = list.pop_front();
        if list.is_empty() {
            occupied.remove();
        }
        Ok(popped)
    }

    pub(super) fn has_created_lists(&self) -> bool {
        !self.created_lists.is_empty()
    }

    pub(super) fn take_created_lists(&mut self) -> Vec<CompactKey> {
        mem::take(&mut self.created_lists)
    }

    pub(super) fn recycle_created_lists(&mut self, mut created: Vec<CompactKey>) {
        debug_assert!(self.created_lists.is_empty());
        created.clear();
        self.created_lists = created;
    }
}
