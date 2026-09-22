//! 存储里的值类型。

use std::collections::VecDeque;

use bytes::Bytes;

/// 一个键上存放的值。
///
/// [`type_name`](StoredValue::type_name) 沿用 Redis 的 `string` / `list` 叫法。
/// Redis 的 "string" 存任意字节而非 UTF-8，故变体名为 `ByteString`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredValue {
    /// `SET` / `GET` 操作的对象。
    ByteString(Bytes),
    /// `RPUSH` / `LPOP` / `BLPOP` 操作的对象。这三个命令分别在两端操作，
    /// 两端都需要 O(1)。
    List(VecDeque<Bytes>),
}

impl StoredValue {
    /// Redis 语义下的类型名。
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::ByteString(_) => "string",
            Self::List(_) => "list",
        }
    }
}
