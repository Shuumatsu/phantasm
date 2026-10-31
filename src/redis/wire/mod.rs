//! RESP 的字节格式，两个方向都在这里：请求帧的装配与编码，回复的编码。请求只有 bulk string
//! 数组一种形式；Redis 的 inline 命令按协议错误处理。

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

/// 唯一支持的协议版本：回复只按 RESP3 编码。连接上不记录协议版本，客户端须先发 `HELLO 3`，
/// 否则会收到读不懂的回复。
pub(in crate::redis) const PROTOCOL_VERSION: i64 = 3;
