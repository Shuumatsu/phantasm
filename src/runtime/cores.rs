//! 核的词汇：核号、发往别的核的邮箱的契约、唤醒别的核失败。engine 与 runtime 的各层共用它们，所以
//! 这里不依赖 crate 里的任何模块。

use std::fmt;
use std::io;

/// 核的编号，从 0 起连续分配。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CoreId(usize);

impl CoreId {
    pub const fn new(index: usize) -> Self {
        Self(index)
    }

    pub const fn index(self) -> usize {
        self.0
    }
}

impl fmt::Display for CoreId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// 发往别的核的消息。实现只排队：不阻塞，不唤醒本核的任务，不调用调用方之外的代码，所以可以
/// 在调用方的任何借用之内调用。核号与核数由邮箱给出。
pub trait Mailbox<M> {
    fn core(&self) -> CoreId;

    fn cores(&self) -> usize;

    /// 同一对（发送核，接收核）之间的消息按发送次序到达。
    fn send(&self, to: CoreId, message: M);
}

/// 唤醒别的核失败，并且内核报告的错误不是暂时的。
#[derive(Debug, thiserror::Error)]
#[error("唤醒核 {peer} 失败：{source}")]
pub struct WakeError {
    pub(crate) peer: CoreId,
    pub(crate) source: io::Error,
}
