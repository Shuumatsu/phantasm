//! 键值存储本体。
//!
//! # copy-on-store
//!
//! 写入方法只接受 `&[u8]`、内部自己拷贝，以此在类型层面强制 crate 根文档的不
//! 变量 3。若允许传 `Bytes`，一个指向 io_uring provided buffer 的切片被存进来
//! 就会让那个 16 KiB buffer 被 10 字节的 value 永久钉住、再也回不到缓冲池——
//! 表现为"压测跑一会儿后吞吐雪崩"。

use std::collections::HashMap;
use std::collections::VecDeque;

use bytes::Bytes;

use super::value::StoredValue;

/// 对一个键执行了与其类型不符的操作。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("key holds a value of another type")]
pub struct WrongType;

/// 存储的哈希器。
///
/// `foldhash` 比 std 的 SipHash-1-3 快得多，而这个负载每个请求至少查表一次。
///
/// 代价：`foldhash::fast` 不抗 HashDoS——Redis 用带随机种子的 SipHash-1-2 正是
/// 为此。面向不可信客户端时换成 `foldhash::quality::RandomState` 或 SipHash 是
/// 单行改动，做成类型别名就是为了留这条路。
type StoreHasher = foldhash::fast::RandomState;

/// 单线程键值存储。只存在于 [`Engine`](super::Engine) 之内，经原子单元操作。
#[derive(Debug)]
pub struct KeyValueStore {
    entries: HashMap<Bytes, StoredValue, StoreHasher>,
    /// 自上次交接以来新建的列表键。
    ///
    /// 等待者只会等在登记时不存在的键上：空列表即删除，列表存在就一定弹得出，
    /// 不会走到登记。所以列表被新建是唤醒等待者的充要时机，任何产生列表的操作
    /// 都因此自动触发交接。
    created_lists: Vec<Bytes>,
}

impl KeyValueStore {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::default(),
            created_lists: Vec::new(),
        }
    }

    /// 当前键的个数。
    pub fn key_count(&self) -> usize {
        self.entries.len()
    }

    // --- string 类型 --------------------------------------------------------

    /// 读 string。键不存在返回 `Ok(None)`，键存在但不是 string 返回 `Err`。
    ///
    /// 按 `&[u8]` 查询依赖 `Bytes: Borrow<[u8]>`，因此未命中的读取不产生任何
    /// 分配。
    pub fn get(&self, key: &[u8]) -> Result<Option<&[u8]>, WrongType> {
        match self.entries.get(key) {
            None => Ok(None),
            Some(StoredValue::ByteString(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(WrongType),
        }
    }

    /// 写 string。已有值（含 list）一律被覆盖，与 Redis 一致。
    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        let value = StoredValue::ByteString(Bytes::copy_from_slice(value));
        // 覆盖既有键时不重新分配键。`entry` API 要求 owned 键，会导致无条件
        // 拷贝；代价是未命中时多算一次哈希，换 `hashbrown::HashTable` 可消除。
        match self.entries.get_mut(key) {
            Some(existing) => *existing = value,
            None => {
                self.entries.insert(Bytes::copy_from_slice(key), value);
            }
        }
    }

    /// 删除一个键。返回该键此前是否存在。
    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.entries.remove(key).is_some()
    }

    // --- list 类型 ----------------------------------------------------------

    /// 在列表尾部追加。返回追加之后列表的长度。
    ///
    /// 键不存在时按 Redis 语义创建空列表再追加。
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

    /// 弹出列表队首。列表为空或键不存在返回 `Ok(None)`。
    ///
    /// 弹空后删除该键：Redis 里不存在空列表，这直接影响删除的返回值。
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

    /// 列表长度。键不存在返回 `Ok(0)`，非列表返回 `Err`。
    pub fn list_length(&self, key: &[u8]) -> Result<usize, WrongType> {
        match self.entries.get(key) {
            None => Ok(0),
            Some(StoredValue::List(list)) => Ok(list.len()),
            Some(_) => Err(WrongType),
        }
    }

    // --- 交接 ---------------------------------------------------------------

    /// 取走新建列表的记录。交接完用 [`recycle_created_lists`](Self::recycle_created_lists)
    /// 还回来，复用容量。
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
