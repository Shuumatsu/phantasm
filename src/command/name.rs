//! 命令名的识别。

/// 本服务支持的全部命令。变体名取描述性写法，文档里标注对应的 Redis 命令名。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandName {
    /// `GET`
    Get,
    /// `SET`
    Set,
    /// `MGET`
    GetMany,
    /// `MSET`
    SetMany,
    /// `DEL`
    Delete,
    /// `RPUSH`
    PushBack,
    /// `LPOP`
    PopFront,
    /// `BLPOP`
    PopFrontBlocking,
    /// `MULTI`
    BeginTransaction,
    /// `EXEC`
    CommitTransaction,
    /// `DISCARD`
    DiscardTransaction,
    /// `PING`
    Ping,
    /// `HELLO`
    Hello,
}

/// 受支持命令名的长度上界（最长的 `DISCARD` 是 7）。留到 16 让不认识的长名字
/// 也能在栈上完成大小写归一，不必分配。
const MAX_COMMAND_NAME_LENGTH: usize = 16;

impl CommandName {
    /// 识别命令名，大小写不敏感。不认识返回 `None`。
    pub fn parse(name: &[u8]) -> Option<Self> {
        if name.len() > MAX_COMMAND_NAME_LENGTH {
            return None;
        }
        let mut uppercased = [0u8; MAX_COMMAND_NAME_LENGTH];
        for (slot, byte) in uppercased.iter_mut().zip(name) {
            *slot = byte.to_ascii_uppercase();
        }

        Some(match &uppercased[..name.len()] {
            b"GET" => Self::Get,
            b"SET" => Self::Set,
            b"MGET" => Self::GetMany,
            b"MSET" => Self::SetMany,
            b"DEL" => Self::Delete,
            b"RPUSH" => Self::PushBack,
            b"LPOP" => Self::PopFront,
            b"BLPOP" => Self::PopFrontBlocking,
            b"MULTI" => Self::BeginTransaction,
            b"EXEC" => Self::CommitTransaction,
            b"DISCARD" => Self::DiscardTransaction,
            b"PING" => Self::Ping,
            b"HELLO" => Self::Hello,
            _ => return None,
        })
    }

    /// Redis 的规范命令名（小写），用于错误文本，例如
    /// `wrong number of arguments for 'rpush' command`。
    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Set => "set",
            Self::GetMany => "mget",
            Self::SetMany => "mset",
            Self::Delete => "del",
            Self::PushBack => "rpush",
            Self::PopFront => "lpop",
            Self::PopFrontBlocking => "blpop",
            Self::BeginTransaction => "multi",
            Self::CommitTransaction => "exec",
            Self::DiscardTransaction => "discard",
            Self::Ping => "ping",
            Self::Hello => "hello",
        }
    }

    /// `MULTI` 之后是否仍然立即执行。
    ///
    /// 事务控制命令自身立即执行，其余一切排队并回 `+QUEUED`。
    pub fn bypasses_transaction_queue(self) -> bool {
        matches!(
            self,
            Self::BeginTransaction | Self::CommitTransaction | Self::DiscardTransaction
        )
    }
}

#[cfg(test)]
mod tests {
    use super::CommandName;

    #[test]
    fn recognises_names_case_insensitively() {
        assert_eq!(CommandName::parse(b"get"), Some(CommandName::Get));
        assert_eq!(CommandName::parse(b"GET"), Some(CommandName::Get));
        assert_eq!(CommandName::parse(b"GeT"), Some(CommandName::Get));
        assert_eq!(
            CommandName::parse(b"blpop"),
            Some(CommandName::PopFrontBlocking)
        );
    }

    #[test]
    fn rejects_unknown_and_oversized_names() {
        assert_eq!(CommandName::parse(b""), None);
        assert_eq!(CommandName::parse(b"GETS"), None);
        assert_eq!(CommandName::parse(b"SUBSCRIBE"), None);
        assert_eq!(CommandName::parse(&[b'A'; 64]), None);
    }

    #[test]
    fn non_ascii_bytes_do_not_panic() {
        assert_eq!(CommandName::parse(b"\xff\xfe"), None);
    }
}
