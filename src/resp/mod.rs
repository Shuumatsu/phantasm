//! RESP 前端：线协议、命令面与会话。
//!
//! 把 RESP3 请求翻译成 [`crate::engine`] 的操作，再把结果编码成回复。请求只从
//! [`handle_request`] 进入。

mod command;
mod execute;
mod reply;
mod session;
pub mod wire;

pub use execute::{DeferredReply, Handled, Suspended, handle_request};
pub use reply::{ErrorReply, ReplySink, write_error};
pub use session::Session;
