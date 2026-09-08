mod error;
mod response;
mod unprocessed;

pub use error::{AssemblyError, ProtocolError};
pub use response::{ErrorReply, ResponseEncoder};

const CRLF: &[u8; 2] = b"\r\n";
