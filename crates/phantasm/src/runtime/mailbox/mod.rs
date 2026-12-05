//! 核间邮箱的实现，契约见 [`Mailbox`](phantasm_core::cores::Mailbox)：每个（发送核，接收核）一条
//! FIFO 通道，发送永不阻塞。跨线程的邮箱挂在所属核的事件循环上。

mod channel;
mod cross_thread;

pub use cross_thread::{CoreMailbox, Inbox};
pub(crate) use cross_thread::{MailboxMonitor, MailboxSnapshot};
