use std::collections::VecDeque;

use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StoredValue {
    ByteString(Bytes),
    List(VecDeque<Bytes>),
}
