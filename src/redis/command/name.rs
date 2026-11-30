macro_rules! command_names {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[repr(usize)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub(crate) enum CommandName {
            $($variant),+
        }

        impl CommandName {
            pub(crate) const COUNT: usize = <[&str]>::len(&[$($name),+]);

            pub(crate) const NAMES: [&'static str; Self::COUNT] = [$($name),+];

            #[inline(always)]
            pub(crate) const fn index(self) -> usize {
                self as usize
            }

            pub(super) fn parse(name: &[u8]) -> Option<Self> {
                $(
                    if name.eq_ignore_ascii_case($name.as_bytes()) {
                        return Some(Self::$variant);
                    }
                )+
                None
            }

            pub(crate) const fn canonical_name(self) -> &'static str {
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
