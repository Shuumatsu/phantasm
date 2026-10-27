//! 运行队列、定时器堆、reactor 是 thread_local，不作为句柄传递：
//! `async_task::spawn_local` 的 schedule 函数必须 `Send + Sync`，捕获不了 `Rc`；
//! 操作 future 的 `poll` 与 `drop` 接收不了句柄；环以 `IORING_SETUP_SINGLE_ISSUER`
//! 建立，只允许一个线程提交。应用状态（engine、限额）作为显式句柄传递。
//!
//! 每核一个线程，各自安装这些 thread_local；本核在核组里的成员归事件循环。核之间只经共享内存
//! 传递数据，事件循环每轮轮询；唤醒以 `IORING_OP_MSG_RING` 投进目标核的环。
//!
//! # 分层
//!
//! 依赖只指向下层：
//!
//! - 核号与邮箱的契约取自 `phantasm_cores`：engine 经它认识核与邮箱，不落在 io_uring 之上。
//! - `uring` 在其上：本线程的 reactor，连同核间唤醒的投递与唤醒失败，以核号指认核。
//! - `group` 在 `uring` 之上：核组的停泊、认领与停止协议。事件循环再在其上，持有本核的成员。
//! - `mailbox` 在事件循环之上：邮箱的实现，跨线程的邮箱挂在事件循环上，由它每轮轮询；通道取自
//!   `phantasm_spsc`。
//! - `net` 在 `uring` 之上：socket 的监听、接受、接收与发送。
//!
//! `executor`、`timers` 与 `watermark_gate` 也是叶子，供上面各层取用。

pub mod executor;
pub mod group;
pub mod mailbox;
pub mod net;
pub mod testing;
pub mod timers;
pub mod uring;
pub mod watermark_gate;

mod event_loop;

use event_loop::Poller;
pub use event_loop::{EventLoop, EventLoopError, EventLoopSnapshot};
