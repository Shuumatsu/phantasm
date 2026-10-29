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
