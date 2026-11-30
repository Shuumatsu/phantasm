//! protocol 层：RESP 请求帧翻译成 engine 的单元，单元的结果编码成 RESP 回复；一条连接的请求经
//! 序列器按序处理。
//!
//! # 结构
//!
//! 每个模块只依赖列表里排在它前面的模块与 engine：
//!
//! - `wire`：RESP 的字节格式：请求帧的装配与编码、回复的编码与协议版本。不认识命令。
//! - `command`：命令名识别与参数形状校验。
//! - `session`：连接的事务状态：事务打开时命令排队，`EXEC` 时整体交出。
//! - `translate`：命令到单元：把命令的操作记到单元上，给出回复的形状。单独执行的命令交不交给
//!   engine、怎样交，只由这里的 `plan` 决定。
//! - `reply`：按回复的形状编码回复，结果取自单元。
//! - `sink`：回复写到哪里，由调用方实现。
//! - `pending`：没有当场完成的单元：句柄完成时按形状写回复，阻塞弹出的等待因期限或对端关闭而
//!   取消，只有第一次取消算数。
//! - `dispatch`：一帧请求的处理：解析，交给会话，执行；当场完成的写回复，否则交回挂起的回复。
//! - `sequencer`：一条连接的请求序列：帧按序处理，至多一个挂起的单元，挂起期间的输入暂存。与
//!   传输无关，服务端的读取任务与模拟器共用；本层之外只经它处理请求。
//! - 测试支持（`testing`，只在测试构建里）：收集回复。

mod command;
mod dispatch;
mod pending;
mod reply;
mod sequencer;
mod session;
mod sink;
mod stats;
#[cfg(test)]
pub(crate) mod testing;
mod translate;
pub mod wire;

// 本层之外只有测试按名字用到它。
#[cfg(test)]
pub(crate) use command::BlockingTimeout;
pub(crate) use command::CommandName;
pub(crate) use pending::{Cancellation, ReplyFate};
pub(crate) use sequencer::{Processed, Sequencer};
pub use session::TransactionQueueLimits;
pub(crate) use sink::{ReplySink, write_error};
pub(crate) use stats::{ProtocolSnapshot, ProtocolStats};
