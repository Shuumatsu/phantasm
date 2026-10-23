use std::fmt;

use bytes::Bytes;

use super::wire::{ProtocolError, ResponseEncoder, SUPPORTED_PROTOCOL_VERSION};
use crate::engine::WrongType;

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

pub(super) fn write_pong(encoder: &mut ResponseEncoder<'_>, message: Option<&[u8]>) {
    match message {
        None => encoder.simple_string("PONG"),
        Some(message) => encoder.bulk_string(message),
    }
}

pub(super) fn write_hello(encoder: &mut ResponseEncoder<'_>, client_id: u64) {
    encoder.map_header(7);
    encoder.bulk_string(b"server");
    encoder.bulk_string(b"phantasm");
    encoder.bulk_string(b"version");
    encoder.bulk_string(env!("CARGO_PKG_VERSION").as_bytes());
    encoder.bulk_string(b"proto");
    encoder.integer(SUPPORTED_PROTOCOL_VERSION);
    encoder.bulk_string(b"id");
    encoder.integer(client_id as i64);
    encoder.bulk_string(b"mode");
    encoder.bulk_string(b"standalone");
    encoder.bulk_string(b"role");
    encoder.bulk_string(b"master");
    encoder.bulk_string(b"modules");
    encoder.array_header(0);
}

/// `BLPOP` 的回复：弹出的元素随键回复；没有元素时为 null，即事务里列表为空，或者等待已取消。
pub(super) fn write_blocking_pop(
    encoder: &mut ResponseEncoder<'_>,
    key: &[u8],
    popped: Result<Option<Bytes>, WrongType>,
) {
    match popped {
        Ok(Some(element)) => write_popped(encoder, key, &element),
        Ok(None) => encoder.null(),
        Err(_) => write_wrong_type(encoder),
    }
}

fn write_popped(encoder: &mut ResponseEncoder<'_>, key: &[u8], element: &[u8]) {
    encoder.array_header(2);
    encoder.bulk_string(key);
    encoder.bulk_string(element);
}

pub(super) fn write_wrong_type(encoder: &mut ResponseEncoder<'_>) {
    encoder.error(
        "WRONGTYPE",
        "Operation against a key holding the wrong kind of value",
    );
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
