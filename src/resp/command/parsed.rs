use std::fmt;
use std::marker::PhantomData;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::error::ParseError;
use super::name::CommandName;
use crate::resp::wire::SUPPORTED_PROTOCOL_VERSION;

type Arguments<'a> = &'a [&'a [u8]];

/// Redis 的 `timeout 0` 表示永久阻塞，故单列 `Forever`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockingTimeout {
    Forever,
    After(Duration),
}

impl BlockingTimeout {
    /// `None` 表示一直等；超出 `Instant` 范围的截止时刻同样视为一直等。
    pub fn deadline_from(self, now: Instant) -> Option<Instant> {
        match self {
            Self::Forever => None,
            Self::After(duration) => now.checked_add(duration),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request<'frame> {
    Transaction(TransactionControl),
    Command(Command<Borrowed<'frame>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionControl {
    Begin,
    Commit,
    Discard,
}

pub trait Payload {
    type Bytes: AsRef<[u8]> + fmt::Debug + Clone + Eq;
    type List: AsRef<[Self::Bytes]> + fmt::Debug + Clone + Eq;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Borrowed<'frame>(PhantomData<&'frame [u8]>);

impl<'frame> Payload for Borrowed<'frame> {
    type Bytes = &'frame [u8];
    type List = &'frame [&'frame [u8]];
}

/// 排进事务的命令要活到 `EXEC`，那时请求帧早已归还。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owned {}

impl Payload for Owned {
    type Bytes = Bytes;
    type List = Box<[Bytes]>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<P: Payload> {
    Get {
        key: P::Bytes,
    },
    Set {
        key: P::Bytes,
        value: P::Bytes,
    },
    GetMany {
        keys: P::List,
    },
    /// 扁平的 `key, value, key, value…`，长度保证为正偶数。
    SetMany {
        pairs: P::List,
    },
    Delete {
        keys: P::List,
    },
    PushBack {
        key: P::Bytes,
        elements: P::List,
    },
    PopFront {
        key: P::Bytes,
    },
    PopFrontBlocking {
        key: P::Bytes,
        timeout: BlockingTimeout,
    },
    Ping {
        message: Option<P::Bytes>,
    },
    Hello,
}

impl<P: Payload> Command<P> {
    pub fn payload_len(&self) -> usize {
        fn total<B: AsRef<[u8]>>(items: &[B]) -> usize {
            items.iter().map(|item| item.as_ref().len()).sum()
        }
        match self {
            Self::Get { key } | Self::PopFront { key } | Self::PopFrontBlocking { key, .. } => {
                key.as_ref().len()
            }
            Self::Set { key, value } => key.as_ref().len() + value.as_ref().len(),
            Self::GetMany { keys } | Self::Delete { keys } => total(keys.as_ref()),
            Self::SetMany { pairs } => total(pairs.as_ref()),
            Self::PushBack { key, elements } => key.as_ref().len() + total(elements.as_ref()),
            Self::Ping { message } => message.as_ref().map_or(0, |message| message.as_ref().len()),
            Self::Hello => 0,
        }
    }
}

impl Command<Borrowed<'_>> {
    pub fn into_owned(self) -> Command<Owned> {
        let bytes = Bytes::copy_from_slice;
        let list =
            |items: &[&[u8]]| -> Box<[Bytes]> { items.iter().map(|item| bytes(item)).collect() };
        match self {
            Self::Get { key } => Command::Get { key: bytes(key) },
            Self::Set { key, value } => Command::Set {
                key: bytes(key),
                value: bytes(value),
            },
            Self::GetMany { keys } => Command::GetMany { keys: list(keys) },
            Self::SetMany { pairs } => Command::SetMany { pairs: list(pairs) },
            Self::Delete { keys } => Command::Delete { keys: list(keys) },
            Self::PushBack { key, elements } => Command::PushBack {
                key: bytes(key),
                elements: list(elements),
            },
            Self::PopFront { key } => Command::PopFront { key: bytes(key) },
            Self::PopFrontBlocking { key, timeout } => Command::PopFrontBlocking {
                key: bytes(key),
                timeout,
            },
            Self::Ping { message } => Command::Ping {
                message: message.map(bytes),
            },
            Self::Hello => Command::Hello,
        }
    }
}

pub fn parse_request<'frame>(
    name: &[u8],
    arguments: Arguments<'frame>,
) -> Result<Request<'frame>, ParseError> {
    let Some(command_name) = CommandName::parse(name) else {
        return Err(ParseError::unknown_command(name));
    };

    let command = match command_name {
        CommandName::BeginTransaction => {
            let [] = exactly(arguments, command_name)?;
            return Ok(Request::Transaction(TransactionControl::Begin));
        }
        CommandName::CommitTransaction => {
            let [] = exactly(arguments, command_name)?;
            return Ok(Request::Transaction(TransactionControl::Commit));
        }
        CommandName::DiscardTransaction => {
            let [] = exactly(arguments, command_name)?;
            return Ok(Request::Transaction(TransactionControl::Discard));
        }
        CommandName::Get => {
            let [key] = exactly(arguments, command_name)?;
            Command::Get { key }
        }
        CommandName::Set => {
            let [key, value] = exactly(arguments, command_name)?;
            Command::Set { key, value }
        }
        CommandName::GetMany => Command::GetMany {
            keys: at_least(arguments, 1, command_name)?,
        },
        CommandName::SetMany => {
            let pairs = at_least(arguments, 2, command_name)?;
            if !pairs.len().is_multiple_of(2) {
                return Err(ParseError::WrongArgumentCount {
                    command: command_name.canonical_name(),
                });
            }
            Command::SetMany { pairs }
        }
        CommandName::Delete => Command::Delete {
            keys: at_least(arguments, 1, command_name)?,
        },
        CommandName::PushBack => match *arguments {
            [key, ref elements @ ..] if !elements.is_empty() => Command::PushBack { key, elements },
            _ => {
                return Err(ParseError::WrongArgumentCount {
                    command: command_name.canonical_name(),
                });
            }
        },
        CommandName::PopFront => {
            let [key] = exactly(arguments, command_name)?;
            Command::PopFront { key }
        }
        CommandName::PopFrontBlocking => {
            let [key, timeout] = exactly(arguments, command_name)?;
            Command::PopFrontBlocking {
                key,
                timeout: parse_blocking_timeout(timeout)?,
            }
        }
        CommandName::Ping => match arguments {
            [] => Command::Ping { message: None },
            [message] => Command::Ping {
                message: Some(*message),
            },
            _ => {
                return Err(ParseError::WrongArgumentCount {
                    command: command_name.canonical_name(),
                });
            }
        },
        CommandName::Hello => {
            if let [version, options @ ..] = arguments {
                check_protocol_version(version)?;
                if let [option, ..] = options {
                    return Err(ParseError::unsupported_hello_option(option));
                }
            }
            Command::Hello
        }
    };
    Ok(Request::Command(command))
}

fn exactly<'a, const N: usize>(
    arguments: Arguments<'a>,
    command: CommandName,
) -> Result<[&'a [u8]; N], ParseError> {
    <[&'a [u8]; N]>::try_from(arguments).map_err(|_| ParseError::WrongArgumentCount {
        command: command.canonical_name(),
    })
}

fn at_least<'a>(
    arguments: Arguments<'a>,
    minimum: usize,
    command: CommandName,
) -> Result<Arguments<'a>, ParseError> {
    if arguments.len() < minimum {
        return Err(ParseError::WrongArgumentCount {
            command: command.canonical_name(),
        });
    }
    Ok(arguments)
}

fn parse_blocking_timeout(text: &[u8]) -> Result<BlockingTimeout, ParseError> {
    let text = str::from_utf8(text).map_err(|_| ParseError::TimeoutNotAFloat)?;
    let seconds: f64 = text.parse().map_err(|_| ParseError::TimeoutNotAFloat)?;

    // Rust 的 f64 解析接受 `inf` / `nan`。
    if !seconds.is_finite() {
        return Err(ParseError::TimeoutNotAFloat);
    }
    if seconds < 0.0 {
        return Err(ParseError::NegativeTimeout);
    }
    if seconds == 0.0 {
        return Ok(BlockingTimeout::Forever);
    }
    Duration::try_from_secs_f64(seconds)
        .map(BlockingTimeout::After)
        .map_err(|_| ParseError::TimeoutNotAFloat)
}

/// 只认规范十进制写法，其余一律 `NOPROTO`；Redis 对非整数回 `ERR`，此处有意简化。
fn check_protocol_version(text: &[u8]) -> Result<(), ParseError> {
    let mut canonical = itoa::Buffer::new();
    if text != canonical.format(SUPPORTED_PROTOCOL_VERSION).as_bytes() {
        return Err(ParseError::UnsupportedProtocolVersion);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use rstest::rstest;

    use super::{
        BlockingTimeout, Command, Owned, ParseError, Request, TransactionControl, parse_request,
    };
    use crate::resp::ErrorReply;

    fn words(request: &str) -> Vec<&[u8]> {
        request.split_whitespace().map(str::as_bytes).collect()
    }

    fn with_parsed<R>(
        arguments: &[&[u8]],
        inspect: impl FnOnce(&Request<'_>) -> R,
    ) -> Result<R, ParseError> {
        let (name, rest) = arguments.split_first().expect("请求至少要有命令名");
        Ok(inspect(&parse_request(name, rest)?))
    }

    #[track_caller]
    fn expect_error(arguments: &[&[u8]]) -> ParseError {
        with_parsed(arguments, |_| ()).expect_err("应当解析失败")
    }

    #[test]
    fn parses_string_commands() {
        with_parsed(&words("GET key"), |parsed| {
            assert_eq!(parsed, &Request::Command(Command::Get { key: b"key" }));
        })
        .unwrap();

        with_parsed(&words("SET key value"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::Set {
                    key: b"key",
                    value: b"value"
                })
            );
        })
        .unwrap();
    }

    #[test]
    fn parses_multi_key_commands() {
        with_parsed(&words("MGET a b c"), |parsed| {
            let Request::Command(Command::GetMany { keys }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*keys, [&b"a"[..], b"b", b"c"]);
        })
        .unwrap();

        with_parsed(&words("MSET a 1 b 2"), |parsed| {
            let Request::Command(Command::SetMany { pairs }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*pairs, [&b"a"[..], b"1", b"b", b"2"]);
        })
        .unwrap();

        with_parsed(&words("DEL a b"), |parsed| {
            let Request::Command(Command::Delete { keys }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*keys, [&b"a"[..], b"b"]);
        })
        .unwrap();
    }

    #[test]
    fn parses_list_commands_splitting_key_from_elements() {
        with_parsed(&words("RPUSH list a b"), |parsed| {
            let Request::Command(Command::PushBack { key, elements }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*key, b"list");
            assert_eq!(*elements, [&b"a"[..], b"b"]);
        })
        .unwrap();

        with_parsed(&words("LPOP list"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::PopFront { key: b"list" })
            );
        })
        .unwrap();
    }

    #[test]
    fn arguments_may_contain_arbitrary_bytes() {
        let key: &[u8] = b"we\r\n ird\x00";
        with_parsed(&[&b"SET"[..], key, b""], |parsed| {
            assert_eq!(parsed, &Request::Command(Command::Set { key, value: b"" }));
        })
        .unwrap();
    }

    #[rstest]
    #[case("0", BlockingTimeout::Forever)]
    #[case("0.0", BlockingTimeout::Forever)]
    #[case("1", BlockingTimeout::After(Duration::from_secs(1)))]
    #[case("1.5", BlockingTimeout::After(Duration::from_millis(1500)))]
    #[case("0.001", BlockingTimeout::After(Duration::from_millis(1)))]
    fn parses_blocking_timeout(#[case] text: &str, #[case] expected: BlockingTimeout) {
        with_parsed(&[&b"BLPOP"[..], b"list", text.as_bytes()], |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::PopFrontBlocking {
                    key: b"list",
                    timeout: expected,
                })
            );
        })
        .unwrap();
    }

    #[test]
    fn a_timeout_beyond_representable_time_waits_forever() {
        with_parsed(&words("BLPOP list 1e19"), |parsed| {
            let Request::Command(Command::PopFrontBlocking { timeout, .. }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert!(matches!(timeout, BlockingTimeout::After(_)));
            assert_eq!(timeout.deadline_from(Instant::now()), None);
        })
        .unwrap();
    }

    #[rstest]
    #[case("-1", ParseError::NegativeTimeout)]
    #[case("-0.5", ParseError::NegativeTimeout)]
    #[case("abc", ParseError::TimeoutNotAFloat)]
    #[case("", ParseError::TimeoutNotAFloat)]
    #[case("inf", ParseError::TimeoutNotAFloat)]
    #[case("nan", ParseError::TimeoutNotAFloat)]
    #[case("1e400", ParseError::TimeoutNotAFloat)]
    fn rejects_bad_blocking_timeout(#[case] text: &str, #[case] expected: ParseError) {
        assert_eq!(
            expect_error(&[&b"BLPOP"[..], b"list", text.as_bytes()]),
            expected
        );
    }

    #[rstest]
    #[case("MULTI", TransactionControl::Begin)]
    #[case("EXEC", TransactionControl::Commit)]
    #[case("DISCARD", TransactionControl::Discard)]
    fn parses_transaction_control(#[case] request: &str, #[case] expected: TransactionControl) {
        with_parsed(&words(request), |parsed| {
            assert_eq!(parsed, &Request::Transaction(expected));
        })
        .unwrap();
    }

    #[test]
    fn ping_carries_an_optional_message() {
        with_parsed(&words("PING"), |parsed| {
            assert_eq!(parsed, &Request::Command(Command::Ping { message: None }));
        })
        .unwrap();
        with_parsed(&words("PING hello"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::Ping {
                    message: Some(b"hello")
                })
            );
        })
        .unwrap();
    }

    #[test]
    fn hello_accepts_only_resp3() {
        for accepted in ["HELLO", "HELLO 3"] {
            with_parsed(&words(accepted), |parsed| {
                assert_eq!(parsed, &Request::Command(Command::Hello));
            })
            .unwrap();
        }

        for rejected in ["2", "1", "4", "x", "3.0", "+3", "03"] {
            let error = expect_error(&[&b"HELLO"[..], rejected.as_bytes()]);
            assert_eq!(
                error,
                ParseError::UnsupportedProtocolVersion,
                "HELLO {rejected} 应当被拒"
            );
            assert_eq!(error.code(), "NOPROTO");
        }
    }

    #[test]
    fn hello_rejects_unsupported_options() {
        assert_eq!(
            expect_error(&words("HELLO 3 AUTH user pass")),
            ParseError::UnsupportedHelloOption {
                option: "AUTH".to_owned()
            }
        );
        assert_eq!(
            expect_error(&words("HELLO 2 AUTH user pass")),
            ParseError::UnsupportedProtocolVersion,
            "版本号先于选项校验"
        );
    }

    #[test]
    fn command_names_are_case_insensitive() {
        with_parsed(&words("get k"), |parsed| {
            assert_eq!(parsed, &Request::Command(Command::Get { key: b"k" }));
        })
        .unwrap();
        with_parsed(&words("BlPoP k 0"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::PopFrontBlocking {
                    key: b"k",
                    timeout: BlockingTimeout::Forever
                })
            );
        })
        .unwrap();
        with_parsed(&words("multi"), |parsed| {
            assert_eq!(parsed, &Request::Transaction(TransactionControl::Begin));
        })
        .unwrap();
    }

    #[test]
    fn into_owned_copies_every_argument() {
        with_parsed(&words("RPUSH list a bc"), |parsed| {
            let Request::Command(command) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            let owned: Command<Owned> = command.clone().into_owned();
            assert_eq!(
                owned,
                Command::PushBack {
                    key: Bytes::from_static(b"list"),
                    elements: [Bytes::from_static(b"a"), Bytes::from_static(b"bc")].into(),
                }
            );
            assert_eq!(owned.payload_len(), command.payload_len());
        })
        .unwrap();
    }

    #[rstest]
    #[case("GET key", 3)]
    #[case("SET key value", 8)]
    #[case("MSET a 1 bb 22", 6)]
    #[case("RPUSH list a bc", 7)]
    #[case("BLPOP list 0", 4)]
    #[case("PING", 0)]
    #[case("HELLO 3", 0)]
    fn payload_len_counts_argument_bytes(#[case] request: &str, #[case] expected: usize) {
        with_parsed(&words(request), |parsed| {
            let Request::Command(command) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(command.payload_len(), expected);
        })
        .unwrap();
    }

    #[rstest]
    #[case("GET", "get")]
    #[case("SET k", "set")]
    #[case("MGET", "mget")]
    #[case("MSET", "mset")]
    #[case("DEL", "del")]
    #[case("RPUSH k", "rpush")]
    #[case("LPOP", "lpop")]
    #[case("BLPOP k", "blpop")]
    #[case("GET a b", "get")]
    #[case("SET a b c", "set")]
    #[case("LPOP a b", "lpop")]
    #[case("BLPOP k 0 extra", "blpop")]
    #[case("MULTI x", "multi")]
    #[case("EXEC x", "exec")]
    #[case("DISCARD x", "discard")]
    #[case("PING a b", "ping")]
    #[case("MSET a", "mset")]
    #[case("MSET a 1 b", "mset")]
    fn reports_wrong_argument_count(#[case] request: &str, #[case] command: &'static str) {
        assert_eq!(
            expect_error(&words(request)),
            ParseError::WrongArgumentCount { command },
            "{request:?} 的 arity 校验不对"
        );
    }

    #[test]
    fn reports_unknown_commands_with_escaped_names() {
        assert_eq!(
            expect_error(&words("SUBSCRIBE ch")),
            ParseError::UnknownCommand {
                name: "SUBSCRIBE".to_owned()
            }
        );

        let error = expect_error(&[&b"na\r\nme"[..]]);
        assert_eq!(error.to_string(), r"unknown command 'na\r\nme'");
        assert!(!error.to_string().contains(['\r', '\n']));
    }
}
