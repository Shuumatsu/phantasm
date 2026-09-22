//! 键值存储本体。
//!
//! 单线程独占，因此没有任何锁。命令执行期间不存在 `await`，`MULTI`/`EXEC` 的
//! 原子性是免费的。
//!
//! # copy-on-store
//!
//! 写入方法只接受 `&[u8]`、内部自己拷贝，以此在类型层面强制 crate 根文档的不
//! 变量 3。若允许传 `Bytes`，一个指向 io_uring provided buffer 的切片被存进来
//! 就会让那个 16 KiB buffer 被 10 字节的 value 永久钉住、再也回不到缓冲池——
//! 表现为"压测跑一会儿后吞吐雪崩"。

mod value;

use std::collections::HashMap;
use std::collections::VecDeque;

use bytes::Bytes;

pub use value::StoredValue;

/// 对一个键执行了与其类型不符的操作。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{}", Self::MESSAGE)]
pub struct WrongTypeError;

impl WrongTypeError {
    /// RESP 错误行里的 code。
    pub const CODE: &'static str = "WRONGTYPE";
    /// 错误正文。做成常量，好让这个客户端可以随意触发的错误不产生分配。
    pub const MESSAGE: &'static str = "Operation against a key holding the wrong kind of value";
}

/// 存储的哈希器。
///
/// `foldhash` 比 std 的 SipHash-1-3 快得多，而这个负载每个请求至少查表一次。
///
/// 代价：`foldhash::fast` 不抗 HashDoS——Redis 用带随机种子的 SipHash-1-2 正是
/// 为此。面向不可信客户端时换成 `foldhash::quality::RandomState` 或 SipHash 是
/// 单行改动，做成类型别名就是为了留这条路。
type StoreHasher = foldhash::fast::RandomState;

/// 单线程键值存储。
#[derive(Debug, Default)]
pub struct KeyValueStore {
    entries: HashMap<Bytes, StoredValue, StoreHasher>,
}

impl KeyValueStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// 当前键的个数。
    pub fn key_count(&self) -> usize {
        self.entries.len()
    }

    // --- string 类型 --------------------------------------------------------

    /// `GET key`。键不存在返回 `Ok(None)`，键存在但不是 string 返回 `Err`。
    ///
    /// 按 `&[u8]` 查询依赖 `Bytes: Borrow<[u8]>`，因此未命中的 `GET` 不产生任何
    /// 分配。
    pub fn get(&self, key: &[u8]) -> Result<Option<&[u8]>, WrongTypeError> {
        match self.entries.get(key) {
            None => Ok(None),
            Some(StoredValue::ByteString(bytes)) => Ok(Some(bytes)),
            Some(_) => Err(WrongTypeError),
        }
    }

    /// `SET key value`。已有值（含 list）一律被覆盖，与 Redis 一致。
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

    /// `DEL key`。返回该键此前是否存在。
    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.entries.remove(key).is_some()
    }

    // --- list 类型 ----------------------------------------------------------

    /// `RPUSH key element [element ...]`。返回入队之后列表的长度。
    ///
    /// 键不存在时按 Redis 语义创建空列表再追加。
    pub fn push_back(&mut self, key: &[u8], elements: &[&[u8]]) -> Result<usize, WrongTypeError> {
        debug_assert!(
            !elements.is_empty(),
            "RPUSH 至少要有一个元素，应由命令层校验"
        );

        let list = match self.entries.get_mut(key) {
            Some(StoredValue::List(list)) => list,
            Some(_) => return Err(WrongTypeError),
            None => {
                self.entries.insert(
                    Bytes::copy_from_slice(key),
                    StoredValue::List(VecDeque::with_capacity(elements.len())),
                );
                let Some(StoredValue::List(list)) = self.entries.get_mut(key) else {
                    unreachable!("刚插入的就是 List")
                };
                list
            }
        };

        for element in elements {
            list.push_back(Bytes::copy_from_slice(element));
        }
        Ok(list.len())
    }

    /// `LPOP key`。列表为空或键不存在返回 `Ok(None)`。
    ///
    /// 弹空后删除该键：Redis 里不存在空列表，这直接影响 `DEL` 的返回值。
    pub fn pop_front(&mut self, key: &[u8]) -> Result<Option<Bytes>, WrongTypeError> {
        let Some(entry) = self.entries.get_mut(key) else {
            return Ok(None);
        };
        let StoredValue::List(list) = entry else {
            return Err(WrongTypeError);
        };

        let popped = list.pop_front();
        if list.is_empty() {
            self.entries.remove(key);
        }
        Ok(popped)
    }

    /// 列表长度。键不存在返回 `Ok(0)`，非列表返回 `Err`。
    pub fn list_length(&self, key: &[u8]) -> Result<usize, WrongTypeError> {
        match self.entries.get(key) {
            None => Ok(0),
            Some(StoredValue::List(list)) => Ok(list.len()),
            Some(_) => Err(WrongTypeError),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyValueStore, WrongTypeError};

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
        assert_eq!(store.push_back(b"string", &[b"x"]), Err(WrongTypeError));
        assert_eq!(store.pop_front(b"string"), Err(WrongTypeError));
        assert_eq!(store.list_length(b"string"), Err(WrongTypeError));

        store.push_back(b"list", &[b"x"]).unwrap();
        assert_eq!(store.get(b"list"), Err(WrongTypeError));
    }
}
