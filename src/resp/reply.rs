//! 回复的出口与错误回复。

use std::fmt;

use super::wire::{ProtocolError, ResponseEncoder};

/// 回复的出口。
pub trait ReplySink {
    /// 编码**恰好一个**顶层回复值。
    ///
    /// 实现必须恰好调用一次 `encode`，回复无处可去时也一样：命令在 `encode` 里
    /// 执行，读出的数据就地编码进回复，跳过它就跳过了命令的副作用。
    fn reply(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>));
}

/// 能写成错误回复 `-<code> <message>\r\n` 的错误，`message` 取 [`fmt::Display`]，
/// 措辞与 Redis 一致。
pub trait ErrorReply: fmt::Display {
    /// 客户端库据以分类的错误码（`ERR`、`NOPROTO`、`EXECABORT`…）。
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
