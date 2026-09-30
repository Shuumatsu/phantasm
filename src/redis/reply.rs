use std::fmt;

use super::wire::{ProtocolError, ResponseEncoder};

pub trait ReplySink {
    /// 实现只能靠调用 `encode` 得到 `R`，而命令在 `encode` 里执行，由此保证恰好执行一次。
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
