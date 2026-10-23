use std::collections::HashMap;
use std::collections::VecDeque;

use bytes::Bytes;

use crate::engine::operation::WrongType;

/// `foldhash::fast` 为速度放弃了 HashDoS 抗性；面向不可信客户端时换成
/// `foldhash::quality::RandomState` 或 SipHash。
type StoreHasher = foldhash::fast::RandomState;

#[derive(Debug, Clone, PartialEq, Eq)]
enum StoredValue {
    ByteString(Bytes),
    List(VecDeque<Bytes>),
}

/// 写入方法只接受 `&[u8]` 并自行拷贝，存储绝不引用接收缓冲：否则一个小 value 就能把
/// 整块 provided buffer 永久钉住。
#[derive(Debug)]
pub(super) struct KeyValueStore {
    entries: HashMap<Bytes, StoredValue, StoreHasher>,
}

/// 追加之后的列表长度；追加新建了列表时带着为它分配的键。
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Pushed {
    pub(super) length: usize,
    pub(super) created: Option<Bytes>,
}

impl KeyValueStore {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn key_count(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn get(&self, key: &[u8]) -> Result<Option<&[u8]>, WrongType> {
        match self.entries.get(key) {
            None => Ok(None),
            Some(StoredValue::ByteString(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(WrongType),
        }
    }

    pub(super) fn set(&mut self, key: &[u8], value: &[u8]) {
        let value = StoredValue::ByteString(Bytes::copy_from_slice(value));
        // 不用 `entry`：它要求 owned 键，覆盖既有键时也会拷贝键。
        match self.entries.get_mut(key) {
            Some(existing) => *existing = value,
            None => {
                self.entries.insert(Bytes::copy_from_slice(key), value);
            }
        }
    }

    pub(super) fn delete(&mut self, key: &[u8]) -> bool {
        self.entries.remove(key).is_some()
    }

    pub(super) fn push_back(
        &mut self,
        key: &[u8],
        elements: &[impl AsRef<[u8]>],
    ) -> Result<Pushed, WrongType> {
        debug_assert!(!elements.is_empty(), "至少要有一个元素，应由调用方保证");

        let (list, created) = match self.entries.get_mut(key) {
            Some(StoredValue::List(list)) => (list, None),
            Some(_) => return Err(WrongType),
            None => {
                let owned_key = Bytes::copy_from_slice(key);
                self.entries.insert(
                    owned_key.clone(),
                    StoredValue::List(VecDeque::with_capacity(elements.len())),
                );
                let Some(StoredValue::List(list)) = self.entries.get_mut(key) else {
                    unreachable!("刚插入的就是 List")
                };
                (list, Some(owned_key))
            }
        };

        for element in elements {
            list.push_back(Bytes::copy_from_slice(element.as_ref()));
        }
        Ok(Pushed {
            length: list.len(),
            created,
        })
    }

    /// 弹空后删除该键：Redis 里不存在空列表。
    pub(super) fn pop_front(&mut self, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
        let Some(entry) = self.entries.get_mut(key) else {
            return Ok(None);
        };
        let StoredValue::List(list) = entry else {
            return Err(WrongType);
        };

        let popped = list.pop_front();
        if list.is_empty() {
            self.entries.remove(key);
        }
        Ok(popped)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{KeyValueStore, Pushed};
    use crate::engine::operation::WrongType;

    #[test]
    fn pop_front_drains_in_fifo_order_then_removes_key() {
        let mut store = KeyValueStore::new();
        store.push_back(b"list", &[b"a", b"b"]).unwrap();

        assert_eq!(
            store.pop_front(b"list").unwrap().as_deref(),
            Some(&b"a"[..])
        );
        assert_eq!(store.key_count(), 1, "还有元素时键必须保留");

        assert_eq!(
            store.pop_front(b"list").unwrap().as_deref(),
            Some(&b"b"[..])
        );
        assert_eq!(store.key_count(), 0, "弹空后必须删除键，Redis 里没有空列表");

        assert_eq!(store.pop_front(b"list"), Ok(None));
    }

    #[test]
    fn a_push_reports_the_key_exactly_when_it_creates_the_list() {
        let mut store = KeyValueStore::new();
        assert_eq!(
            store.push_back(b"list", &[b"a"]),
            Ok(Pushed {
                length: 1,
                created: Some(Bytes::from_static(b"list")),
            })
        );
        assert_eq!(
            store.push_back(b"list", &[b"b", b"c"]),
            Ok(Pushed {
                length: 3,
                created: None,
            }),
            "追加到已存在的列表不新建"
        );

        store.set(b"string", b"v");
        assert_eq!(store.push_back(b"string", &[b"a"]), Err(WrongType));

        for _ in 0..3 {
            store.pop_front(b"list").unwrap();
        }
        assert_eq!(
            store.push_back(b"list", &[b"d"]),
            Ok(Pushed {
                length: 1,
                created: Some(Bytes::from_static(b"list")),
            }),
            "弹空后再追加是重新新建"
        );
    }
}
