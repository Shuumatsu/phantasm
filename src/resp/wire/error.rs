//! 线协议错误。

/// 请求字节流上的致命错误：回一条错误，然后关闭连接。
///
/// 每个变体要么让字节流无法再同步（长度头非法、帧类型不认识、缺少 CRLF），要么让
/// 连接无法在有限内存里取得进展（超出输入上限）。回完之后连接可以继续使用的错误
/// （未知命令、arity 不对、类型不匹配）不在这里。
///
/// [`Display`](std::fmt::Display) 产出的就是要发给客户端的文本，措辞与 Redis 保持一致，
/// 因为有些客户端会对错误字符串做匹配。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    /// 首字节不是 `*`。本服务不支持 inline 命令。
    #[error("Protocol error: expected '*', got '{}'", found.escape_ascii())]
    ExpectedArrayHeader { found: u8 },

    /// 数组元素的首字节不是 `$`。
    #[error("Protocol error: expected '$', got '{}'", found.escape_ascii())]
    ExpectedBulkHeader { found: u8 },

    /// `*` 后面的数字非法（非十进制、溢出、或超出参数个数上限）。
    #[error("Protocol error: invalid multibulk length")]
    InvalidMultibulkLength,

    /// `$` 后面的数字非法（非十进制、为负、溢出、或超出 [`MAX_BULK_LENGTH`] 上限）。
    ///
    /// [`MAX_BULK_LENGTH`]: super::MAX_BULK_LENGTH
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

    /// 已收到、还没处理的字节超过了连接的输入上限。Redis 的
    /// `client-query-buffer-limit` 同样关连接。
    #[error("Protocol error: request exceeds the input buffer limit")]
    InputBufferLimitExceeded,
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
