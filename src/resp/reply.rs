//! 回复的出口与错误回复。

use std::fmt;

use super::wire::{ProtocolError, ResponseEncoder};

/// 回复的出口。
pub trait ReplySink {
    /// 编码一个顶层回复值。
    ///
    /// 返回 `encode` 的结果：实现只能靠调用 `encode` 得到 `R`，而命令就在 `encode`
    /// 里执行，由此保证它恰好执行一次。
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R;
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
