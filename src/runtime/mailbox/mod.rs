//! 核间邮箱：每个（发送核，接收核）一条 FIFO 通道，发送永不阻塞。

mod channel;
mod cross_thread;
#[cfg(test)]
mod in_process;

pub use cross_thread::{CoreMailbox, Inbox};
#[cfg(test)]
pub(crate) use in_process::InProcessNetwork;

use crate::runtime::cores::CoreId;

/// 发往别的核的消息。实现只排队：不阻塞，不唤醒本核的任务，不调用调用方之外的代码，所以可以
/// 在调用方的任何借用之内调用。核号与核数由邮箱给出。
pub trait Mailbox<M> {
    fn core(&self) -> CoreId;

    fn cores(&self) -> usize;

    /// 同一对（发送核，接收核）之间的消息按发送次序到达。
    fn send(&self, to: CoreId, message: M);
}
