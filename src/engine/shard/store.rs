use std::collections::HashMap;
use std::collections::VecDeque;
use std::mem;

use bytes::Bytes;

use crate::engine::operation::WrongType;

/// `foldhash::fast` 为速度放弃了 HashDoS 抗性；键来自不可信的一方时换成
/// `foldhash::quality::RandomState` 或 SipHash。
type StoreHasher = foldhash::fast::RandomState;

#[derive(Debug)]
enum StoredValue {
    ByteString(Bytes),
    List(VecDeque<Bytes>),
}

/// 写入方法自行拷贝键、值与元素，拿到 `Bytes` 也拷贝，存储绝不引用调用方的缓冲：否则一个
/// 小值就能把调用方的整块缓冲永久钉住。
#[derive(Debug)]
pub(super) struct KeyValueStore {
    entries: HashMap<Bytes, StoredValue, StoreHasher>,
    /// 上次取走以来新建的列表。空列表即删除，等待者只会等在入队时不存在的键上，所以新建列表
    /// 是交接的充要时机。
    created_lists: Vec<Bytes>,
}

impl KeyValueStore {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::default(),
            created_lists: Vec::new(),
        }
    }

    #[cfg(test)]
    fn key_count(&self) -> usize {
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
        // 不用 `entry`：它要求拥有的键，覆盖既有键时也会拷贝键。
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
    ) -> Result<usize, WrongType> {
        let list = match self.entries.get_mut(key) {
            Some(StoredValue::List(list)) => list,
            Some(_) => return Err(WrongType),
            // 空列表即删除：没有元素可追加时不新建列表。
            None if elements.is_empty() => return Ok(0),
            None => {
                let owned_key = Bytes::copy_from_slice(key);
                self.created_lists.push(owned_key.clone());
                self.entries.insert(
                    owned_key.clone(),
                    StoredValue::List(VecDeque::with_capacity(elements.len())),
                );
                let Some(StoredValue::List(list)) = self.entries.get_mut(key) else {
                    unreachable!("刚插入的就是 List")
                };
                list
            }
        };

        for element in elements {
            list.push_back(Bytes::copy_from_slice(element.as_ref()));
        }
        Ok(list.len())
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

    pub(super) fn has_created_lists(&self) -> bool {
        !self.created_lists.is_empty()
    }

    pub(super) fn take_created_lists(&mut self) -> Vec<Bytes> {
        mem::take(&mut self.created_lists)
    }

    /// 交还取走的记录，复用它的空间。
    pub(super) fn recycle_created_lists(&mut self, mut created: Vec<Bytes>) {
        debug_assert!(
            self.created_lists.is_empty(),
            "交接只会弹出元素，不会新建列表"
        );
        created.clear();
        self.created_lists = created;
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::KeyValueStore;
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
    fn only_a_push_that_creates_the_list_records_it() {
        let mut store = KeyValueStore::new();
        assert_eq!(store.push_back(b"list", &[b"a"]), Ok(1));
        assert_eq!(store.take_created_lists(), [Bytes::from_static(b"list")]);
        assert_eq!(store.push_back(b"list", &[b"b", b"c"]), Ok(3));
        assert!(!store.has_created_lists(), "追加到已存在的列表不记录");

        store.set(b"string", b"v");
        assert!(!store.has_created_lists(), "写入字符串不记录");
        assert_eq!(store.push_back(b"string", &[b"a"]), Err(WrongType));
        assert!(!store.has_created_lists(), "类型不符的追加不记录");

        for _ in 0..3 {
            store.pop_front(b"list").unwrap();
        }
        assert_eq!(store.push_back(b"list", &[b"d"]), Ok(1));
        assert_eq!(
            store.take_created_lists(),
            [Bytes::from_static(b"list")],
            "弹空后再追加是重新新建"
        );
    }

    #[test]
    fn an_empty_push_creates_no_list() {
        let mut store = KeyValueStore::new();
        assert_eq!(store.push_back(b"list", &[] as &[&[u8]]), Ok(0));
        assert_eq!(store.key_count(), 0, "没有元素时不新建列表");
        assert!(!store.has_created_lists());

        store.push_back(b"list", &[b"a"]).unwrap();
        store.take_created_lists();
        assert_eq!(
            store.push_back(b"list", &[] as &[&[u8]]),
            Ok(1),
            "追加零个元素，长度不变"
        );
        assert!(!store.has_created_lists());

        store.set(b"string", b"v");
        assert_eq!(store.push_back(b"string", &[] as &[&[u8]]), Err(WrongType));
    }
}
