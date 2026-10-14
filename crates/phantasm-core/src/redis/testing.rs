//! redis 层测试共用的手段：收集回复。

use std::cell::RefCell;

use bytes::BytesMut;

use super::sink::ReplySink;
use super::wire::ResponseEncoder;

/// 回复缓冲：回复依次编码进同一个缓冲，由测试取走比对。
#[derive(Default)]
pub(crate) struct Replies(RefCell<BytesMut>);

impl Replies {
    /// 取走至今写入的回复。
    pub(crate) fn take(&self) -> Vec<u8> {
        self.0.take().to_vec()
    }
}

impl ReplySink for Replies {
    fn reply(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>)) {
        encode(&mut ResponseEncoder::new(&mut self.0.borrow_mut()));
    }
}
