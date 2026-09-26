//! 从请求参数解析出已校验的请求。

use std::fmt;
use std::marker::PhantomData;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::error::ParseError;
use super::name::CommandName;
use crate::resp::wire::SUPPORTED_PROTOCOL_VERSION;

/// 帧里连续的一段参数，指向请求帧本身。
type Arguments<'a> = &'a [&'a [u8]];

/// `BLPOP` 的超时。
///
/// `timeout 0` 表示永久阻塞。用独立变体而不是 `Duration::ZERO`：后者的自然读法
/// 是"立即超时"，语义正好相反。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockingTimeout {
    /// `timeout 0`：一直等到有元素可弹。
    Forever,
    /// 等待指定时长后返回 null。
    After(Duration),
}

impl BlockingTimeout {
    /// 从 `now` 起算的截止时刻，`None` 表示一直等。
    ///
    /// `Forever` 不登记定时器，因此不占定时器堆的槽位；连接总数上限已经约束了
    /// 永久阻塞的客户端数量。超出 `Instant` 表示范围的截止时刻永远不会到来，
    /// 同样是一直等。
    pub fn deadline_from(self, now: Instant) -> Option<Instant> {
        match self {
            Self::Forever => None,
            Self::After(duration) => now.checked_add(duration),
        }
    }
}

/// 一条请求解析后的形态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request<'frame> {
    /// 操作会话本身的事务控制，永远不进事务队列。
    Transaction(TransactionControl),
    /// 其余命令：立即执行，或在事务里排队。
    Command(Command<Borrowed<'frame>>),
}

/// 事务控制命令。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionControl {
    /// `MULTI`
    Begin,
    /// `EXEC`
    Commit,
    /// `DISCARD`
    Discard,
}

/// 命令里的字节以什么形式存放。
pub trait Payload {
    type Bytes: AsRef<[u8]> + fmt::Debug + Clone + Eq;
    type List: AsRef<[Self::Bytes]> + fmt::Debug + Clone + Eq;
}

/// 借用请求帧：零拷贝，活不过帧所在的那一批处理（crate 根文档不变量 4）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Borrowed<'frame>(PhantomData<&'frame [u8]>);

impl<'frame> Payload for Borrowed<'frame> {
    type Bytes = &'frame [u8];
    type List = &'frame [&'frame [u8]];
}

/// 拥有所有权的副本：排进事务的命令要活到 `EXEC`，那时帧早已归还。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owned {}

impl Payload for Owned {
    type Bytes = Bytes;
    type List = Box<[Bytes]>;
}

/// 一条已通过名称识别与参数校验、可以执行或排进事务的命令。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<P: Payload> {
    /// `GET key`
    Get { key: P::Bytes },
    /// `SET key value`
    Set { key: P::Bytes, value: P::Bytes },
    /// `MGET key [key ...]`
    GetMany { keys: P::List },
    /// `MSET key value [key value ...]`
    ///
    /// `pairs` 是扁平的 `key, value, key, value…`，长度保证为正偶数。
    SetMany { pairs: P::List },
    /// `DEL key [key ...]`
    Delete { keys: P::List },
    /// `RPUSH key element [element ...]`
    PushBack { key: P::Bytes, elements: P::List },
    /// `LPOP key`
    PopFront { key: P::Bytes },
    /// `BLPOP key timeout`
    PopFrontBlocking {
        key: P::Bytes,
        timeout: BlockingTimeout,
    },
    /// `PING [message]`
    Ping { message: Option<P::Bytes> },
    /// `HELLO [protover]`。不带版本号时用当前协议回复；本服务只讲 RESP3，
    /// 故两种形式回复相同。
    Hello { protocol_version: Option<i64> },
}

impl<P: Payload> Command<P> {
    /// 命令携带的参数字节数，事务队列按它计量。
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
            Self::Hello { .. } => 0,
        }
    }
}

impl Command<Borrowed<'_>> {
    /// 拷贝成拥有所有权的形式。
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
            Self::Hello { protocol_version } => Command::Hello { protocol_version },
        }
    }
}

/// 把命令名与其余参数解析成请求。
///
/// 入参是切片而不是 [`RequestFrame`](crate::resp::wire::RequestFrame)：解析只关心
/// 参数，不依赖 RESP 的帧类型。所有字节都借用自入参，`'frame` 保证请求不会比
/// 输入缓冲活得更久（crate 根文档不变量 4）。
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
        CommandName::PushBack => {
            let arguments = at_least(arguments, 2, command_name)?;
            let (&key, elements) = arguments.split_first().expect("至少两个参数");
            Command::PushBack { key, elements }
        }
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
        CommandName::Hello => match arguments {
            [] => Command::Hello {
                protocol_version: None,
            },
            [version] => Command::Hello {
                protocol_version: Some(parse_protocol_version(version)?),
            },
            [_version, option, ..] => {
                return Err(ParseError::unsupported_hello_option(option));
            }
        },
    };
    Ok(Request::Command(command))
}

/// 取恰好 `N` 个参数。
fn exactly<'a, const N: usize>(
    arguments: Arguments<'a>,
    command: CommandName,
) -> Result<[&'a [u8]; N], ParseError> {
    <[&'a [u8]; N]>::try_from(arguments).map_err(|_| ParseError::WrongArgumentCount {
        command: command.canonical_name(),
    })
}

/// 要求至少 `minimum` 个参数，原样返回。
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

/// 解析 `BLPOP` 的 timeout（秒，可带小数）。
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

/// 解析 `HELLO` 的版本号。
///
/// 这里的整数规则与 RESP 长度头不同，两者不可共用一个解析函数：长度头允许前导
/// 零（`$007` 等价于 `$7`），而 Redis 解析命令参数里的整数走 `string2ll`，它
/// 拒绝前导零——`HELLO 03` 因此是 `NOPROTO` 而不是版本 3。
fn parse_protocol_version(text: &[u8]) -> Result<i64, ParseError> {
    if text != b"3" {
        return Err(ParseError::UnsupportedProtocolVersion);
    }
    Ok(SUPPORTED_PROTOCOL_VERSION)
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

    /// 把 `"GET key"` 这种写法变成参数列表，让测试矩阵读起来就是线上请求。
    fn words(request: &str) -> Vec<&[u8]> {
        request.split_whitespace().map(str::as_bytes).collect()
    }

    /// 在闭包里检查解析结果。
    ///
    /// 用闭包是被生命周期逼出来的，而这个约束就是设计意图：`Request` 借用请求
    /// 帧，编译器不允许它逃出帧的作用域。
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

    // --- 正常形态 ---------------------------------------------------------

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
        // 能解析成 `Duration`，却加不到 `Instant` 上：溢出不能 panic。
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
        with_parsed(&words("HELLO"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::Hello {
                    protocol_version: None
                })
            );
        })
        .unwrap();
        with_parsed(&words("HELLO 3"), |parsed| {
            assert_eq!(
                parsed,
                &Request::Command(Command::Hello {
                    protocol_version: Some(3)
                })
            );
        })
        .unwrap();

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

    // --- 拥有所有权的副本 ---------------------------------------------------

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

    // --- 错误形态 ---------------------------------------------------------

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
