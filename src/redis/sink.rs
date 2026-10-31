use super::wire::{ErrorReply, ResponseEncoder};

pub(crate) trait ReplySink {
    /// 实现只能靠调用 `encode` 写回复，由此保证每个回复恰好编码一次。
    fn reply(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>));
}

pub(crate) fn write_error(sink: &impl ReplySink, error: &impl ErrorReply) {
    sink.reply(|encoder| encoder.error(error));
}
