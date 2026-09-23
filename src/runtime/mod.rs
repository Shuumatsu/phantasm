//! 单线程 io_uring runtime。
//!
//! # 线程私有的环境状态
//!
//! 运行队列、定时器堆、reactor 都是 thread_local，不作为句柄在调用链上传递。
//! 三条理由：
//!
//! * `async_task::spawn_local` 要求 schedule 函数 `Send + Sync`，它无法捕获 `Rc`；
//! * 操作 future 的 `poll` 与 `drop` 必须能访问运行时，那两处无法接收句柄；
//! * 环用 `IORING_SETUP_SINGLE_ISSUER` 建立，"每线程一个 reactor"是内核要求。
//!
//! 因此这也正是将来 thread-per-core 需要的形状：每个线程自然拥有独立的一套，
//! 且全程不需要原子操作。应用状态（store、限额）不走这条路，仍然作为显式句柄
//! 传递。
//!
//! [`executor`]、[`timers`]、[`budget`] 不依赖 io_uring，可在任意平台编译与测试。

pub mod budget;
pub mod executor;
pub mod timers;

#[cfg(target_os = "linux")]
mod event_loop;
#[cfg(target_os = "linux")]
pub mod uring;

#[cfg(target_os = "linux")]
pub use event_loop::EventLoop;
