//! 核间邮箱的实现，契约见 [`Mailbox`](crate::runtime::cores::Mailbox)：每个（发送核，接收核）一条
//! FIFO 通道，发送永不阻塞。跨线程的邮箱挂在所属核的事件循环上；模拟的邮箱只在测试构建里，同一
//! 线程上的 N 个核经它互发消息，由驱动方逐条投递。

mod channel;
mod cross_thread;
#[cfg(test)]
mod simulated;

pub use cross_thread::{CoreMailbox, Inbox};
pub(crate) use cross_thread::{MailboxMonitor, MailboxSnapshot};
#[cfg(test)]
pub(crate) use simulated::SimulatedNetwork;
