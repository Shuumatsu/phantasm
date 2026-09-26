//! 把协议、命令、engine 与 runtime 粘起来的服务层。
//!
//! 大部分子模块不接触 IO（outbox、会话、命令执行），只有 [`connection`] 与
//! [`listen`] 需要 io_uring。

mod connection;
mod execute;
mod listen;
mod outbox;
mod session;

pub use listen::Server;
