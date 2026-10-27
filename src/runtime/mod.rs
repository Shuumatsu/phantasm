//! 运行队列、定时器堆、reactor 是 thread_local，不作为句柄传递：
//! `async_task::spawn_local` 的 schedule 函数必须 `Send + Sync`，捕获不了 `Rc`；
//! 操作 future 的 `poll` 与 `drop` 接收不了句柄；环以 `IORING_SETUP_SINGLE_ISSUER`
//! 建立，只允许一个线程提交。应用状态（engine、限额）作为显式句柄传递。
//!
//! 每核一个线程，各自安装这些 thread_local；本核在核组里的停泊端归事件循环。核之间只经共享内存
//! 传递数据，事件循环每轮轮询；唤醒以 `IORING_OP_MSG_RING` 投进目标核的环。

pub mod cores;
pub mod executor;
pub mod mailbox;
pub mod timers;
pub mod watermark_gate;

mod event_loop;
#[cfg(test)]
pub(crate) mod testing;
pub mod uring;

pub(crate) use event_loop::Poller;
pub use event_loop::{EventLoop, EventLoopError};
