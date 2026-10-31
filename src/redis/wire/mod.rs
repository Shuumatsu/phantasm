//! RESP 的字节格式，两个方向都在这里；不认识命令。
//!
//! - 请求帧的装配：[`RequestAssembler`] 从到达的字节里切出请求帧（[`RequestFrame`]），跨越多次
//!   到达的帧在未处理的输入里攒齐；字节流无法再同步或未处理的输入超出上限时以
//!   [`AssemblyError`] 停下。请求只有 bulk string 数组一种形式；Redis 的 inline 命令按协议错误
//!   处理。
//! - 请求帧的编码：[`encode_request`] 把参数编码成一帧请求。
//! - 回复的编码：`ResponseEncoder` 编码恰好一个 RESP3 值，错误回复的措辞由 `ErrorReply` 给出。
//! - 协议版本：唯一支持 RESP3，`HELLO` 只接受这个版本并在回复里报告它。

mod assembler;
mod error;
mod request;
mod response;
mod unprocessed;

pub use assembler::RequestAssembler;
pub use error::{AssemblyError, ProtocolError};
pub use request::{MAX_BULK_LENGTH, RequestFrame, encode_request};
pub(super) use response::ErrorReply;
pub(crate) use response::ResponseEncoder;

const CRLF: &[u8; 2] = b"\r\n";

/// 唯一支持的协议版本：回复总是按 RESP3 编码，从不协商，与连接有没有发过 `HELLO` 无关；只懂
/// RESP2 的客户端读不懂这些回复。
pub(in crate::redis) const PROTOCOL_VERSION: i64 = 3;
