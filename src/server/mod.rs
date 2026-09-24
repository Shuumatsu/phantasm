//! 把协议、命令、存储与 runtime 粘起来的服务层。
//!
//! 大部分子模块不接触 IO（outbox、会话、命令执行、阻塞等待表），只有
//! [`connection`] 与 [`listen`] 需要 io_uring。

mod connection;
mod execute;
mod list_waiters;
mod listen;
mod outbox;
mod session;

pub use listen::Server;
