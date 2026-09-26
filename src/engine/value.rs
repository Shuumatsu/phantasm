//! 存储里的值类型。

use std::collections::VecDeque;

use bytes::Bytes;

/// 一个键上存放的值。
///
/// Redis 的 "string" 存任意字节而非 UTF-8，故变体名为 `ByteString`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredValue {
    /// 整体读写的字节串。
    ByteString(Bytes),
    /// 尾部追加、队首弹出，两端都需要 O(1)。
    List(VecDeque<Bytes>),
}
