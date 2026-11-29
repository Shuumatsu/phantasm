macro_rules! command_names {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub(super) enum CommandName {
            $($variant),+
        }

        impl CommandName {
            pub(super) fn parse(name: &[u8]) -> Option<Self> {
                $(
                    if name.eq_ignore_ascii_case($name.as_bytes()) {
                        return Some(Self::$variant);
                    }
                )+
                None
            }

            pub(super) fn canonical_name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+
                }
            }
        }
    };
}

command_names! {
    Get => "get",
    Set => "set",
    GetMany => "mget",
    SetMany => "mset",
    Delete => "del",
    PushBack => "rpush",
    PopFront => "lpop",
    PopFrontBlocking => "blpop",
    BeginTransaction => "multi",
    CommitTransaction => "exec",
    DiscardTransaction => "discard",
    Ping => "ping",
    Hello => "hello",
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
}
