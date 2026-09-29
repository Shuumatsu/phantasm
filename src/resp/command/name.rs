#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandName {
    Get,
    Set,
    GetMany,
    SetMany,
    Delete,
    PushBack,
    PopFront,
    PopFrontBlocking,
    BeginTransaction,
    CommitTransaction,
    DiscardTransaction,
    Ping,
    Hello,
}

/// 不得小于最长的受支持命令名。
const MAX_COMMAND_NAME_LENGTH: usize = 16;

impl CommandName {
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
