//! RESP3 帧的装配与编码。
//!
//! 请求侧只接受 bulk string 数组（`*<n>\r\n$<len>\r\n<bytes>\r\n…`）；
//! Redis 的 inline 命令不支持，按协议错误处理。

mod assembler;
mod error;
mod integer;
mod request;
mod response;

pub use assembler::{AfterFrame, RequestAssembler};
pub use error::ProtocolError;
pub use request::{MAX_ARGUMENT_COUNT, MAX_BULK_LENGTH, RequestFrame};
pub use response::ResponseEncoder;

/// 本服务只讲 RESP3。
pub const SUPPORTED_PROTOCOL_VERSION: i64 = 3;

pub(crate) const CRLF: &[u8; 2] = b"\r\n";
