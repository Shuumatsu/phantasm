//! 命令层错误。

use std::fmt;

use bstr::BStr;

/// 命令层错误——全部可恢复：回一条 RESP 错误之后连接可以继续使用。
///
/// 与 [`ProtocolError`](crate::protocol::ProtocolError) 的区分做进了类型：后者
/// 意味着字节流已错位，必须关连接。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommandError {
    /// 命令名不在支持列表里。
    #[error("unknown command '{name}'")]
    UnknownCommand { name: String },

    /// 参数个数不对。
    #[error("wrong number of arguments for '{command}' command")]
    WrongArgumentCount { command: &'static str },

    /// `BLPOP` 的 timeout 不是合法浮点数。
    #[error("timeout is not a float or out of range")]
    TimeoutNotAFloat,

    /// `BLPOP` 的 timeout 是负数。
    #[error("timeout is negative")]
    NegativeTimeout,

    /// `HELLO` 请求了本服务不讲的协议版本。
    #[error("unsupported protocol version")]
    UnsupportedProtocolVersion,

    /// `HELLO` 带了本服务不支持的选项（`AUTH` / `SETNAME`）。
    #[error("Syntax error in HELLO option '{option}'")]
    UnsupportedHelloOption { option: String },

    /// `EXEC` 或 `DISCARD` 时并不在事务里。
    #[error("{command} without MULTI")]
    NotInTransaction { command: &'static str },

    /// 事务里又发了 `MULTI`。
    #[error("MULTI calls can not be nested")]
    NestedTransaction,

    /// 事务排队期间有命令出错，`EXEC` 因此被拒绝。
    #[error("Transaction discarded because of previous errors.")]
    TransactionAborted,

    /// 事务队列超过
    /// [`BackpressureLimits`](crate::config::BackpressureLimits) 的上限。
    #[error("transaction queue limit reached")]
    TransactionQueueFull,
}

impl CommandError {
    /// RESP 错误行里的 code，客户端库按它分类。
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedProtocolVersion => "NOPROTO",
            Self::TransactionAborted => "EXECABORT",
            _ => "ERR",
        }
    }

    pub fn unknown_command(name: &[u8]) -> Self {
        Self::UnknownCommand {
            name: render_untrusted_bytes(name),
        }
    }

    pub fn unsupported_hello_option(option: &[u8]) -> Self {
        Self::UnsupportedHelloOption {
            option: render_untrusted_bytes(option),
        }
    }
}

/// 把来自客户端的任意字节渲染进错误消息：先截断，再转义。
///
/// 截断挡住"用任意长的二进制垃圾当命令名、让服务端在错误路径上反复分配大字符串"；
/// 转义挡住 CR/LF 让 RESP 流错位——后者等于把协议注入能力交给客户端。
fn render_untrusted_bytes(bytes: &[u8]) -> String {
    const MAX_REPORTED_LENGTH: usize = 64;
    let truncated = &bytes[..bytes.len().min(MAX_REPORTED_LENGTH)];
    EscapedBytes(truncated).to_string()
}

/// 把任意字节渲染成单行可读文本。
struct EscapedBytes<'a>(&'a [u8]);

impl fmt::Display for EscapedBytes<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `BStr` 的 Debug 输出形如 `"ab\xffcd"`。
        let quoted = format!("{:?}", BStr::new(self.0));
        formatter.write_str(quoted.trim_matches('"'))
    }
}

#[cfg(test)]
mod tests {
    use super::CommandError;

    #[test]
    fn unknown_command_escapes_and_truncates() {
        let error = CommandError::unknown_command(b"we\r\nird");
        assert_eq!(error.to_string(), r"unknown command 'we\r\nird'");

        let error = CommandError::unknown_command(&[b'x'; 200]);
        let CommandError::UnknownCommand { name } = &error else {
            panic!("变体不对")
        };
        assert_eq!(name.len(), 64, "过长的命令名必须截断");
    }

    #[test]
    fn codes_match_redis() {
        assert_eq!(CommandError::UnsupportedProtocolVersion.code(), "NOPROTO");
        assert_eq!(CommandError::TransactionAborted.code(), "EXECABORT");
        assert_eq!(CommandError::NestedTransaction.code(), "ERR");
    }
}
