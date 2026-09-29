use std::collections::HashMap;
use std::collections::VecDeque;

use bytes::Bytes;

use super::value::StoredValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("key holds a value of another type")]
pub struct WrongType;

/// `foldhash::fast` 为速度放弃了 HashDoS 抗性；面向不可信客户端时换成
/// `foldhash::quality::RandomState` 或 SipHash。
type StoreHasher = foldhash::fast::RandomState;

/// 写入方法只接受 `&[u8]` 并自行拷贝，存储绝不引用接收缓冲：否则一个小 value 就能把
/// 整块 provided buffer 永久钉住。
#[derive(Debug)]
pub struct KeyValueStore {
    entries: HashMap<Bytes, StoredValue, StoreHasher>,
    /// 空列表即删除，等待者只会等在登记时不存在的键上，所以新建列表是唤醒等待者的
    /// 充要时机。
    created_lists: Vec<Bytes>,
}

impl KeyValueStore {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::default(),
            created_lists: Vec::new(),
        }
    }

    pub fn key_count(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<&[u8]>, WrongType> {
        match self.entries.get(key) {
            None => Ok(None),
            Some(StoredValue::ByteString(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(WrongType),
        }
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        let value = StoredValue::ByteString(Bytes::copy_from_slice(value));
        // 不用 `entry`：它要求 owned 键，覆盖既有键时也会拷贝键。
        match self.entries.get_mut(key) {
            Some(existing) => *existing = value,
            None => {
                self.entries.insert(Bytes::copy_from_slice(key), value);
            }
        }
    }

    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.entries.remove(key).is_some()
    }

    pub fn push_back(
        &mut self,
        key: &[u8],
        elements: &[impl AsRef<[u8]>],
    ) -> Result<usize, WrongType> {
        debug_assert!(!elements.is_empty(), "至少要有一个元素，应由调用方保证");

        let list = match self.entries.get_mut(key) {
            Some(StoredValue::List(list)) => list,
            Some(_) => return Err(WrongType),
            None => {
                let owned_key = Bytes::copy_from_slice(key);
                self.created_lists.push(owned_key.clone());
                self.entries.insert(
                    owned_key,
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
    pub fn pop_front(&mut self, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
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

    pub fn list_length(&self, key: &[u8]) -> Result<usize, WrongType> {
        match self.entries.get(key) {
            None => Ok(0),
            Some(StoredValue::List(list)) => Ok(list.len()),
            Some(_) => Err(WrongType),
        }
    }

    pub(super) fn take_created_lists(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.created_lists)
    }

    pub(super) fn recycle_created_lists(&mut self, mut handed_off: Vec<Bytes>) {
        debug_assert!(
            self.created_lists.is_empty(),
            "交接只会弹出元素，不会新建列表"
        );
        handed_off.clear();
        self.created_lists = handed_off;
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyValueStore, WrongType};

    #[test]
    fn get_on_missing_key_is_none() {
        let store = KeyValueStore::new();
        assert_eq!(store.get(b"absent"), Ok(None));
    }

    #[test]
    fn set_then_get_roundtrips_arbitrary_bytes() {
        let mut store = KeyValueStore::new();
        store.set(b"k", b"\x00\xff\r\n not utf8");
        assert_eq!(store.get(b"k"), Ok(Some(&b"\x00\xff\r\n not utf8"[..])));
    }

    #[test]
    fn set_overwrites_any_previous_type() {
        let mut store = KeyValueStore::new();
        store.push_back(b"k", &[b"element"]).unwrap();
        store.set(b"k", b"now a string");
        assert_eq!(store.get(b"k"), Ok(Some(&b"now a string"[..])));
    }

    #[test]
    fn delete_reports_whether_key_existed() {
        let mut store = KeyValueStore::new();
        store.set(b"k", b"v");
        assert!(store.delete(b"k"));
        assert!(!store.delete(b"k"));
        assert_eq!(store.key_count(), 0);
    }

    #[test]
    fn push_back_creates_then_appends() {
        let mut store = KeyValueStore::new();
        assert_eq!(store.push_back(b"list", &[b"a", b"b"]), Ok(2));
        assert_eq!(store.push_back(b"list", &[b"c"]), Ok(3));
        assert_eq!(store.list_length(b"list"), Ok(3));
    }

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
    fn type_mismatches_are_reported_not_silently_coerced() {
        let mut store = KeyValueStore::new();
        store.set(b"string", b"v");
        assert_eq!(store.push_back(b"string", &[b"x"]), Err(WrongType));
        assert_eq!(store.pop_front(b"string"), Err(WrongType));
        assert_eq!(store.list_length(b"string"), Err(WrongType));

        store.push_back(b"list", &[b"x"]).unwrap();
        assert_eq!(store.get(b"list"), Err(WrongType));
    }

    #[test]
    fn only_creating_a_list_is_recorded() {
        let mut store = KeyValueStore::new();
        store.push_back(b"list", &[b"a"]).unwrap();
        store.push_back(b"list", &[b"b"]).unwrap();
        store.set(b"string", b"v");
        assert_eq!(
            store.take_created_lists(),
            [&b"list"[..]],
            "追加到已存在的列表不可能有等待者，不必记录"
        );

        store.pop_front(b"list").unwrap();
        store.pop_front(b"list").unwrap();
        store.push_back(b"list", &[b"c"]).unwrap();
        assert_eq!(
            store.take_created_lists(),
            [&b"list"[..]],
            "弹空后再追加是重新新建"
        );
    }
}
