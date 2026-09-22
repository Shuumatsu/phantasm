//! 协议层错误。

use std::fmt;

/// 协议错误——**每一个变体都是致命的**。
///
/// 走到这里意味着字节流已经无法再同步（长度头非法、帧类型不认识、缺少 CRLF），
/// 唯一正确的处理是回一条错误然后关闭连接。可恢复的错误（未知命令、arity 不对、
/// 类型不匹配）不在这里，见 [`crate::command::CommandError`]——那类错误回完
/// 之后连接可以继续使用。
///
/// [`fmt::Display`] 产出的就是要发给客户端的文本，措辞与 Redis 保持一致，
/// 因为有些客户端会对错误字符串做匹配。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    /// 首字节不是 `*`。本服务不支持 inline 命令。
    #[error("Protocol error: expected '*', got '{}'", PrintableByte(*found))]
    ExpectedArrayHeader { found: u8 },

    /// 数组元素的首字节不是 `$`。
    #[error("Protocol error: expected '$', got '{}'", PrintableByte(*found))]
    ExpectedBulkHeader { found: u8 },

    /// `*` 后面的数字非法（非十进制、溢出、或超出 [`MAX_ARGUMENT_COUNT`] 上限）。
    ///
    /// [`MAX_ARGUMENT_COUNT`]: crate::protocol::MAX_ARGUMENT_COUNT
    #[error("Protocol error: invalid multibulk length")]
    InvalidMultibulkLength,

    /// `$` 后面的数字非法（非十进制、为负、溢出、或超出 [`MAX_BULK_LENGTH`] 上限）。
    ///
    /// [`MAX_BULK_LENGTH`]: crate::protocol::MAX_BULK_LENGTH
    #[error("Protocol error: invalid bulk length")]
    InvalidBulkLength,

    /// 长度头这一行里 `\r` 后面不是 `\n`。
    #[error("Protocol error: unterminated header line")]
    UnterminatedHeaderLine,

    /// 在合法长度头的最大长度内没有找到 CRLF——不可能是合法输入，早失败以免
    /// 为垃圾流无限缓冲。
    #[error("Protocol error: too big inline request")]
    HeaderLineTooLong,

    /// 长度头这一行是空的（例如直接来了个 CRLF）。
    #[error("Protocol error: empty header line")]
    EmptyHeaderLine,

    /// bulk 内容后面不是 CRLF。
    #[error("Protocol error: missing CRLF after bulk payload")]
    MissingCrlfAfterBulk,

    /// 单个请求攒到的字节超过了连接的输入缓冲上限。
    ///
    /// 这其实是背压/滥用防护而不是"协议写错了"，但后果一样：我们无法在有限
    /// 内存里取得进展，只能关连接。Redis 的 `client-query-buffer-limit` 也是
    /// 这么处理的。
    #[error("Protocol error: request exceeds the input buffer limit")]
    InputBufferLimitExceeded,

    /// [`split_frame`] 收到的字节不构成一个完整的帧。
    ///
    /// 定界器判定完整之后才会调用拆分器，所以这个变体出现就说明两者不一致，
    /// 是 phantasm 自己的 bug。这里仍然返回错误而不是 panic，避免任何形式的
    /// panic-based DoS。
    ///
    /// [`split_frame`]: crate::protocol::split_frame
    #[error("Protocol error: truncated frame")]
    TruncatedFrame,
}

/// 把一个字节渲染成可读形式：可打印 ASCII 原样输出，其余转义成 `\xNN`。
struct PrintableByte(u8);

impl fmt::Display for PrintableByte {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            0x20..=0x7e => write!(formatter, "{}", self.0 as char),
            other => write!(formatter, "\\x{other:02x}"),
        }
    }
}
