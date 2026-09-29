use std::collections::VecDeque;

use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredValue {
    ByteString(Bytes),
    List(VecDeque<Bytes>),
}
