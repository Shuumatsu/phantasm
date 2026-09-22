//! 把协议、命令、存储与 runtime 粘起来的服务层。
//!
//! 大部分子模块不接触 IO（背压、outbox、会话、命令执行），因此可以在任意平台
//! 编译与测试；只有 [`connection`] 与 [`listen`] 需要 io_uring。

// 非 Linux 构建里 `connection` / `listen` 被 cfg 掉，于是本模块其余部分在**非测试**
// 构建中没有消费者。保留它们是为了让背压、outbox、会话、命令执行这些不接触 IO 的
// 逻辑能在宿主机上跑单测——那是本项目主要的开发回路。
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

mod backpressure;
mod execute;
mod list_waiters;
mod outbox;
mod session;

#[cfg(target_os = "linux")]
mod connection;
#[cfg(target_os = "linux")]
mod listen;

#[cfg(target_os = "linux")]
pub use listen::Server;
