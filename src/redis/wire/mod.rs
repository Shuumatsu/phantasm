//! 请求侧只接受 bulk string 数组；Redis 的 inline 命令按协议错误处理。

mod assembler;
mod error;
mod request;
mod response;
mod unprocessed;

pub use assembler::RequestAssembler;
pub use error::{AssemblyError, ProtocolError};
pub use request::{MAX_BULK_LENGTH, RequestFrame};
pub use response::{ErrorReply, ResponseEncoder};

const CRLF: &[u8; 2] = b"\r\n";

/// 唯一支持的协议版本：回复只按 RESP3 编码。连接上不记录协议版本，客户端须先发 `HELLO 3`，
/// 否则会收到读不懂的回复。
pub(in crate::redis) const PROTOCOL_VERSION: i64 = 3;
