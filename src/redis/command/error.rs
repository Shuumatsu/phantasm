use crate::redis::wire::ErrorReply;

/// 可恢复：回一条错误后连接照常使用。致命错误是 [`AssemblyError`](crate::redis::wire::AssemblyError)。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(in crate::redis) enum ParseError {
    #[error("unknown command '{name}'")]
    UnknownCommand { name: String },

    #[error("wrong number of arguments for '{command}' command")]
    WrongArgumentCount { command: &'static str },

    #[error("timeout is not a float or out of range")]
    TimeoutNotAFloat,

    #[error("timeout is negative")]
    NegativeTimeout,

    #[error("unsupported protocol version")]
    UnsupportedProtocolVersion,

    #[error("Syntax error in HELLO option '{option}'")]
    UnsupportedHelloOption { option: String },
}

impl ErrorReply for ParseError {
    fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedProtocolVersion => "NOPROTO",
            _ => "ERR",
        }
    }
}

impl ParseError {
    pub(in crate::redis) fn unknown_command(name: &[u8]) -> Self {
        Self::UnknownCommand {
            name: render_untrusted_bytes(name),
        }
    }

    pub(in crate::redis) fn unsupported_hello_option(option: &[u8]) -> Self {
        Self::UnsupportedHelloOption {
            option: render_untrusted_bytes(option),
        }
    }
}

/// 截断以免错误路径上按客户端输入分配大字符串；转义以免 CR/LF 注入 RESP 流。
fn render_untrusted_bytes(bytes: &[u8]) -> String {
    const MAX_REPORTED_LENGTH: usize = 64;
    bytes[..bytes.len().min(MAX_REPORTED_LENGTH)]
        .escape_ascii()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::ParseError;

    #[test]
    fn unknown_command_escapes_and_truncates() {
        let error = ParseError::unknown_command(b"we\r\nird");
        assert_eq!(error.to_string(), r"unknown command 'we\r\nird'");

        let error = ParseError::unknown_command(b"a\"");
        assert_eq!(error.to_string(), r#"unknown command 'a\"'"#);

        let error = ParseError::unknown_command(&[b'x'; 200]);
        let ParseError::UnknownCommand { name } = &error else {
            panic!("变体不对")
        };
        assert_eq!(name.len(), 64, "过长的命令名必须截断");
    }
}
