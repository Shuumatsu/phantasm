//! 运行队列、定时器堆、reactor 是 thread_local，不作为句柄传递：
//! `async_task::spawn_local` 的 schedule 函数必须 `Send + Sync`，捕获不了 `Rc`；
//! 操作 future 的 `poll` 与 `drop` 接收不了句柄；环以 `IORING_SETUP_SINGLE_ISSUER`
//! 建立，只允许一个线程提交。应用状态（store、限额）作为显式句柄传递。

pub mod executor;
pub mod timers;
pub mod watermark_gate;

mod event_loop;
pub mod uring;

pub use event_loop::{EventLoop, EventLoopError};
