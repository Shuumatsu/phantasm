//! redis 层测试共用的手段：编码请求帧，收集回复。

use std::cell::RefCell;

use bytes::BytesMut;

use super::reply::ReplySink;
use super::wire::ResponseEncoder;

/// 把 `arguments` 编码成一帧 RESP 请求，接在 `wire` 后面。
pub(crate) fn encode_request(wire: &mut Vec<u8>, arguments: &[impl AsRef<[u8]>]) {
    wire.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for argument in arguments {
        let argument = argument.as_ref();
        wire.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(b"\r\n");
    }
}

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
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        encode(&mut ResponseEncoder::new(&mut self.0.borrow_mut()))
    }
}
