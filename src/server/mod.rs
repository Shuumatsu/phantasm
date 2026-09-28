//! 服务层：监听、连接准入与连接生命周期。
//!
//! 请求只经 [`crate::resp::handle_request`] 处理，这一层不认识任何具体命令。
//! outbox 不接触 IO，只有 `connection` 与 `listen` 需要 io_uring。

mod connection;
mod listen;
mod outbox;

pub use listen::{BindError, RunError, Server};
