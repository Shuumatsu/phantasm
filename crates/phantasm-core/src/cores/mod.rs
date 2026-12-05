//! 核的词汇：核号、发往别的核的邮箱的契约，以及同一线程上模拟的核间网络（`simulated`）。engine
//! 与服务端的 runtime 共用它们，所以这里不依赖 crate 里的任何模块。

mod simulated;

use std::fmt;

pub use simulated::{SimulatedMailbox, SimulatedNetwork};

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
