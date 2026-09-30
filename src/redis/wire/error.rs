/// 致命错误：字节流无法再同步，或无法在有限内存内推进。回一条错误后关闭连接。
///
/// `Display` 即发给客户端的文本，措辞与 Redis 一致：有些客户端会匹配错误字符串。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("Protocol error: expected '*', got '{}'", found.escape_ascii())]
    ExpectedArrayHeader { found: u8 },

    #[error("Protocol error: expected '$', got '{}'", found.escape_ascii())]
    ExpectedBulkHeader { found: u8 },

    #[error("Protocol error: invalid multibulk length")]
    InvalidMultibulkLength,

    #[error("Protocol error: invalid bulk length")]
    InvalidBulkLength,

    #[error("Protocol error: unterminated header line")]
    UnterminatedHeaderLine,

    #[error("Protocol error: too big inline request")]
    HeaderLineTooLong,

    #[error("Protocol error: empty header line")]
    EmptyHeaderLine,

    #[error("Protocol error: missing CRLF after bulk payload")]
    MissingCrlfAfterBulk,

    #[error("Protocol error: request exceeds the input buffer limit")]
    UnprocessedInputLimitExceeded,
}

#[cfg(test)]
mod tests {
    use super::ProtocolError;

    #[test]
    fn unexpected_bytes_render_as_printable_ascii() {
        assert_eq!(
            ProtocolError::ExpectedArrayHeader { found: b'\r' }.to_string(),
            r"Protocol error: expected '*', got '\r'"
        );
        assert_eq!(
            ProtocolError::ExpectedBulkHeader { found: 0xff }.to_string(),
            r"Protocol error: expected '$', got '\xff'"
        );
    }
}
