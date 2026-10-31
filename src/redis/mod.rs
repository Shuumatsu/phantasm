//! protocol 层：RESP 请求帧翻译成 engine 的单元，单元的结果编码成 RESP 回复。
//!
//! # 结构
//!
//! 每个模块只依赖列表里排在它前面的模块与 engine：
//!
//! - `wire`：RESP 的字节格式：请求帧的装配、回复的编码与协议版本。不认识命令。
//! - `command`：命令名识别与参数形状校验。
//! - `session`：连接的事务状态：事务打开时命令排队，`EXEC` 时整体交出。
//! - `translate`：命令到单元：把命令的操作记到单元上，给出回复的形状。单独执行的命令交不交给
//!   engine、怎样交，只由这里的 `plan` 决定。
//! - `reply`：按回复的形状编码回复，结果取自单元。
//! - `sink`：回复写到哪里，由调用方实现。
//! - `pending`：没有当场完成的单元：句柄完成时按形状写回复，阻塞弹出的等待因期限或对端关闭而
//!   取消。
//! - `dispatch`：一帧请求的处理：解析，交给会话，执行；当场完成的写回复，否则交回挂起的回复。
//! - 测试支持（`testing`，只在测试构建里）：编码请求帧，收集回复。

mod command;
mod dispatch;
mod pending;
mod reply;
mod session;
mod sink;
#[cfg(test)]
pub(crate) mod testing;
mod translate;
pub mod wire;

// 本层之外只有测试按名字用到它。
#[cfg(test)]
pub(crate) use command::BlockingTimeout;
pub(crate) use dispatch::{Handled, handle_request};
pub(crate) use pending::{PendingReply, ReplyFate};
pub(crate) use session::Session;
pub use session::TransactionQueueLimits;
pub(crate) use sink::{ReplySink, write_error};
