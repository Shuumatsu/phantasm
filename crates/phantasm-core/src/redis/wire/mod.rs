mod response;

pub use response::{ErrorReply, ResponseEncoder};

const CRLF: &[u8; 2] = b"\r\n";
