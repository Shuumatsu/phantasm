mod error;
mod request;
mod response;
mod unprocessed;

pub use error::{AssemblyError, ProtocolError};
pub use request::{MAX_BULK_LENGTH, RequestFrame, encode_request};
pub use response::{ErrorReply, ResponseEncoder};

const CRLF: &[u8; 2] = b"\r\n";
