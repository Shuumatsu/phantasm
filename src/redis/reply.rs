use std::fmt;

use super::wire::{ProtocolError, ResponseEncoder};

pub trait ReplySink {
    /// 实现只能靠调用 `encode` 得到 `R`，由此保证每个回复恰好编码一次。
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R;
}

/// 写成 `-<code> <message>\r\n`，`message` 取 [`fmt::Display`]，措辞与 Redis 一致。
pub trait ErrorReply: fmt::Display {
    fn code(&self) -> &'static str;
}

impl ErrorReply for ProtocolError {
    fn code(&self) -> &'static str {
        "ERR"
    }
}

pub fn write_error(sink: &impl ReplySink, error: &impl ErrorReply) {
    sink.reply(|encoder| encoder.error(error.code(), &error.to_string()));
}

/// 测试用的回复缓冲：回复依次编码进同一个缓冲，由测试取走比对。
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Replies(std::cell::RefCell<bytes::BytesMut>);

#[cfg(test)]
impl Replies {
    /// 取走至今写入的回复。
    pub(crate) fn take(&self) -> Vec<u8> {
        self.0.take().to_vec()
    }
}

#[cfg(test)]
impl ReplySink for Replies {
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        encode(&mut ResponseEncoder::new(&mut self.0.borrow_mut()))
    }
}
