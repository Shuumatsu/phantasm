use super::response::ErrorReply;
use super::unprocessed::InputLimitExceeded;

/// 字节流无法再同步的具体原因；`Display` 经 [`AssemblyError::Protocol`] 原样成为回给客户端的
/// 错误文本。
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

    #[error("Protocol error: expected '\\n' after '\\r', got '{}'", found.escape_ascii())]
    ExpectedLineFeed { found: u8 },

    #[error("Protocol error: too big mbulk count string")]
    MultibulkCountTooLong,

    #[error("Protocol error: too big bulk count string")]
    BulkCountTooLong,

    #[error("Protocol error: empty header line")]
    EmptyHeaderLine,

    #[error("Protocol error: missing CRLF after bulk payload")]
    MissingCrlfAfterBulk,
}

/// 装配器停下的原因。两种都回一条错误后关闭连接。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AssemblyError {
    /// 字节流无法再同步。
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// 未处理的输入超出上限：字节流本身合法，只是不再为它缓冲。
    #[error("request exceeds the input buffer limit")]
    InputLimitExceeded,
}

impl ErrorReply for AssemblyError {
    fn code(&self) -> &'static str {
        "ERR"
    }
}

impl From<InputLimitExceeded> for AssemblyError {
    fn from(_: InputLimitExceeded) -> Self {
        Self::InputLimitExceeded
    }
}

#[cfg(test)]
mod tests {
    use super::{AssemblyError, ProtocolError};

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
        assert_eq!(
            ProtocolError::ExpectedLineFeed { found: b'X' }.to_string(),
            r"Protocol error: expected '\n' after '\r', got 'X'"
        );
    }

    #[test]
    fn an_assembly_error_renders_the_text_sent_to_the_client() {
        assert_eq!(
            AssemblyError::from(ProtocolError::InvalidBulkLength).to_string(),
            "Protocol error: invalid bulk length"
        );
        assert_eq!(
            AssemblyError::InputLimitExceeded.to_string(),
            "request exceeds the input buffer limit"
        );
    }
}
