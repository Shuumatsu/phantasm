//! RESP3 帧的装配与编码。
//!
//! 请求侧只接受 bulk string 数组（`*<n>\r\n$<len>\r\n<bytes>\r\n…`）；
//! Redis 的 inline 命令不支持，按协议错误处理。

mod assembler;
mod error;
mod integer;
mod request;
mod response;

pub use assembler::RequestAssembler;
pub use error::ProtocolError;
pub use request::{MAX_BULK_LENGTH, RequestFrame};
pub use response::ResponseEncoder;

/// 本服务只讲 RESP3，连接上不记录协议版本。客户端必须自己先发 `HELLO 3`
/// （`redis-cli -3`），否则会按 RESP3 收到 `_\r\n` 这类它读不懂的 null。
pub const SUPPORTED_PROTOCOL_VERSION: i64 = 3;

pub(crate) const CRLF: &[u8; 2] = b"\r\n";
