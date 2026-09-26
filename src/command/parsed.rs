//! 从请求帧解析出已校验的命令。

use std::time::{Duration, Instant};

use super::error::CommandError;
use super::name::CommandName;
use crate::protocol::SUPPORTED_PROTOCOL_VERSION;

/// 帧里连续的一段参数，指向请求帧本身。
pub type Arguments<'a> = &'a [&'a [u8]];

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

/// 一条已通过名称识别与参数校验的命令。
///
/// 所有字节都是指向请求帧的借用切片，`'frame` 保证命令不会比输入缓冲活得更久
/// （crate 根文档不变量 4）。长期持有（`MULTI` 排队、写入 store）必须显式拷贝。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<'frame> {
    /// `GET key`
    Get { key: &'frame [u8] },
    /// `SET key value`
    Set {
        key: &'frame [u8],
        value: &'frame [u8],
    },
    /// `MGET key [key ...]`
    GetMany { keys: Arguments<'frame> },
    /// `MSET key value [key value ...]`
    ///
    /// `pairs` 是扁平的 `key, value, key, value…`，长度保证为正偶数。
    SetMany { pairs: Arguments<'frame> },
    /// `DEL key [key ...]`
    Delete { keys: Arguments<'frame> },
    /// `RPUSH key element [element ...]`
    PushBack {
        key: &'frame [u8],
        elements: Arguments<'frame>,
    },
    /// `LPOP key`
    PopFront { key: &'frame [u8] },
    /// `BLPOP key timeout`
    PopFrontBlocking {
        key: &'frame [u8],
        timeout: BlockingTimeout,
    },
    /// `MULTI`
    BeginTransaction,
    /// `EXEC`
    CommitTransaction,
    /// `DISCARD`
    DiscardTransaction,
    /// `PING [message]`
    Ping { message: Option<&'frame [u8]> },
    /// `HELLO [protover]`。不带版本号时用当前协议回复；本服务只讲 RESP3，
    /// 故两种形式回复相同。
    Hello { protocol_version: Option<i64> },
}

impl Command<'_> {
    /// 这条命令对应的命令名。
    pub fn name(&self) -> CommandName {
        match self {
            Self::Get { .. } => CommandName::Get,
            Self::Set { .. } => CommandName::Set,
            Self::GetMany { .. } => CommandName::GetMany,
            Self::SetMany { .. } => CommandName::SetMany,
            Self::Delete { .. } => CommandName::Delete,
            Self::PushBack { .. } => CommandName::PushBack,
            Self::PopFront { .. } => CommandName::PopFront,
            Self::PopFrontBlocking { .. } => CommandName::PopFrontBlocking,
            Self::BeginTransaction => CommandName::BeginTransaction,
            Self::CommitTransaction => CommandName::CommitTransaction,
            Self::DiscardTransaction => CommandName::DiscardTransaction,
            Self::Ping { .. } => CommandName::Ping,
            Self::Hello { .. } => CommandName::Hello,
        }
    }
}

/// 把一串参数解析成命令。
///
/// 入参是参数切片而不是 [`RequestFrame`](crate::protocol::RequestFrame)，因为
/// `EXEC` 要重放事务里排队的命令，那里没有帧、只有拥有所有权的参数副本。
///
/// `Ok(None)` 表示没有参数（对应 `*0\r\n` 这种空帧）：消费掉、不执行、也不回复。
/// 调用方必须照做，否则响应会比请求多一条，破坏 crate 根文档的不变量 2。
pub fn parse_command<'frame>(
    arguments: &'frame [&'frame [u8]],
) -> Result<Option<Command<'frame>>, CommandError> {
    let Some((&name, rest)) = arguments.split_first() else {
        return Ok(None);
    };
    let Some(command_name) = CommandName::parse(name) else {
        return Err(CommandError::unknown_command(name));
    };

    let command = match command_name {
        CommandName::Get => {
            let [key] = exactly(rest, command_name)?;
            Command::Get { key }
        }
        CommandName::Set => {
            let [key, value] = exactly(rest, command_name)?;
            Command::Set { key, value }
        }
        CommandName::GetMany => Command::GetMany {
            keys: at_least(rest, 1, command_name)?,
        },
        CommandName::SetMany => {
            let pairs = at_least(rest, 2, command_name)?;
            if !pairs.len().is_multiple_of(2) {
                return Err(CommandError::WrongArgumentCount {
                    command: command_name.canonical_name(),
                });
            }
            Command::SetMany { pairs }
        }
        CommandName::Delete => Command::Delete {
            keys: at_least(rest, 1, command_name)?,
        },
        CommandName::PushBack => {
            let arguments = at_least(rest, 2, command_name)?;
            let (key, elements) = arguments.split_first().expect("至少两个参数");
            Command::PushBack { key, elements }
        }
        CommandName::PopFront => {
            let [key] = exactly(rest, command_name)?;
            Command::PopFront { key }
        }
        CommandName::PopFrontBlocking => {
            let [key, timeout] = exactly(rest, command_name)?;
            Command::PopFrontBlocking {
                key,
                timeout: parse_blocking_timeout(timeout)?,
            }
        }
        CommandName::BeginTransaction => {
            let [] = exactly(rest, command_name)?;
            Command::BeginTransaction
        }
        CommandName::CommitTransaction => {
            let [] = exactly(rest, command_name)?;
            Command::CommitTransaction
        }
        CommandName::DiscardTransaction => {
            let [] = exactly(rest, command_name)?;
            Command::DiscardTransaction
        }
        CommandName::Ping => match rest {
            [] => Command::Ping { message: None },
            [message] => Command::Ping {
                message: Some(message),
            },
            _ => {
                return Err(CommandError::WrongArgumentCount {
                    command: command_name.canonical_name(),
                });
            }
        },
        CommandName::Hello => match rest {
            [] => Command::Hello {
                protocol_version: None,
            },
            [version] => Command::Hello {
                protocol_version: Some(parse_protocol_version(version)?),
            },
            [_version, option, ..] => {
                return Err(CommandError::unsupported_hello_option(option));
            }
        },
    };
    Ok(Some(command))
}

/// 取恰好 `N` 个参数。
fn exactly<'a, const N: usize>(
    arguments: Arguments<'a>,
    command: CommandName,
) -> Result<[&'a [u8]; N], CommandError> {
    <[&'a [u8]; N]>::try_from(arguments).map_err(|_| CommandError::WrongArgumentCount {
        command: command.canonical_name(),
    })
}

/// 要求至少 `minimum` 个参数，原样返回。
fn at_least<'a>(
    arguments: Arguments<'a>,
    minimum: usize,
    command: CommandName,
) -> Result<Arguments<'a>, CommandError> {
    if arguments.len() < minimum {
        return Err(CommandError::WrongArgumentCount {
            command: command.canonical_name(),
        });
    }
    Ok(arguments)
}

/// 解析 `BLPOP` 的 timeout（秒，可带小数）。
fn parse_blocking_timeout(text: &[u8]) -> Result<BlockingTimeout, CommandError> {
    let text = str::from_utf8(text).map_err(|_| CommandError::TimeoutNotAFloat)?;
    let seconds: f64 = text.parse().map_err(|_| CommandError::TimeoutNotAFloat)?;

    // Rust 的 f64 解析接受 `inf` / `nan`。
    if !seconds.is_finite() {
        return Err(CommandError::TimeoutNotAFloat);
    }
    if seconds < 0.0 {
        return Err(CommandError::NegativeTimeout);
    }
    if seconds == 0.0 {
        return Ok(BlockingTimeout::Forever);
    }
    Duration::try_from_secs_f64(seconds)
        .map(BlockingTimeout::After)
        .map_err(|_| CommandError::TimeoutNotAFloat)
}

/// 解析 `HELLO` 的版本号。
///
/// 这里的整数规则与 RESP 长度头不同，两者不可共用一个解析函数：长度头允许前导
/// 零（`$007` 等价于 `$7`），而 Redis 解析命令参数里的整数走 `string2ll`，它
/// 拒绝前导零——`HELLO 03` 因此是 `NOPROTO` 而不是版本 3。
fn parse_protocol_version(text: &[u8]) -> Result<i64, CommandError> {
    if text != b"3" {
        return Err(CommandError::UnsupportedProtocolVersion);
    }
    Ok(SUPPORTED_PROTOCOL_VERSION)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use rstest::rstest;

    use super::{BlockingTimeout, Command, CommandError, parse_command};

    /// 把 `"GET key"` 这种写法变成参数列表，让测试矩阵读起来就是线上请求。
    fn words(request: &str) -> Vec<&[u8]> {
        request.split_whitespace().map(str::as_bytes).collect()
    }

    /// 在闭包里检查解析结果。
    ///
    /// 用闭包是被生命周期逼出来的，而这个约束就是设计意图：`Command` 借用请求
    /// 帧，编译器不允许它逃出帧的作用域。
    fn with_parsed<R>(
        arguments: &[&[u8]],
        inspect: impl FnOnce(Option<&Command<'_>>) -> R,
    ) -> Result<R, CommandError> {
        Ok(inspect(parse_command(arguments)?.as_ref()))
    }

    #[track_caller]
    fn expect_error(arguments: &[&[u8]]) -> CommandError {
        with_parsed(arguments, |_| ()).expect_err("应当解析失败")
    }

    // --- 正常形态 ---------------------------------------------------------

    #[test]
    fn parses_string_commands() {
        with_parsed(&words("GET key"), |parsed| {
            assert_eq!(parsed, Some(&Command::Get { key: b"key" }));
        })
        .unwrap();

        with_parsed(&words("SET key value"), |parsed| {
            assert_eq!(
                parsed,
                Some(&Command::Set {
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
            let Some(Command::GetMany { keys }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*keys, [&b"a"[..], b"b", b"c"]);
        })
        .unwrap();

        with_parsed(&words("MSET a 1 b 2"), |parsed| {
            let Some(Command::SetMany { pairs }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*pairs, [&b"a"[..], b"1", b"b", b"2"]);
        })
        .unwrap();

        with_parsed(&words("DEL a b"), |parsed| {
            let Some(Command::Delete { keys }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*keys, [&b"a"[..], b"b"]);
        })
        .unwrap();
    }

    #[test]
    fn parses_list_commands_splitting_key_from_elements() {
        with_parsed(&words("RPUSH list a b"), |parsed| {
            let Some(Command::PushBack { key, elements }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert_eq!(*key, b"list");
            assert_eq!(*elements, [&b"a"[..], b"b"]);
        })
        .unwrap();

        with_parsed(&words("LPOP list"), |parsed| {
            assert_eq!(parsed, Some(&Command::PopFront { key: b"list" }));
        })
        .unwrap();
    }

    #[test]
    fn arguments_may_contain_arbitrary_bytes() {
        let key: &[u8] = b"we\r\n ird\x00";
        with_parsed(&[&b"SET"[..], key, b""], |parsed| {
            assert_eq!(parsed, Some(&Command::Set { key, value: b"" }));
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
                Some(&Command::PopFrontBlocking {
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
            let Some(Command::PopFrontBlocking { timeout, .. }) = parsed else {
                panic!("变体不对: {parsed:?}")
            };
            assert!(matches!(timeout, BlockingTimeout::After(_)));
            assert_eq!(timeout.deadline_from(Instant::now()), None);
        })
        .unwrap();
    }

    #[rstest]
    #[case("-1", CommandError::NegativeTimeout)]
    #[case("-0.5", CommandError::NegativeTimeout)]
    #[case("abc", CommandError::TimeoutNotAFloat)]
    #[case("", CommandError::TimeoutNotAFloat)]
    #[case("inf", CommandError::TimeoutNotAFloat)]
    #[case("nan", CommandError::TimeoutNotAFloat)]
    #[case("1e400", CommandError::TimeoutNotAFloat)]
    fn rejects_bad_blocking_timeout(#[case] text: &str, #[case] expected: CommandError) {
        assert_eq!(
            expect_error(&[&b"BLPOP"[..], b"list", text.as_bytes()]),
            expected
        );
    }

    #[rstest]
    #[case("MULTI", Command::BeginTransaction)]
    #[case("EXEC", Command::CommitTransaction)]
    #[case("DISCARD", Command::DiscardTransaction)]
    #[case("PING", Command::Ping { message: None })]
    fn parses_argumentless_commands(#[case] request: &str, #[case] expected: Command<'static>) {
        with_parsed(&words(request), |parsed| {
            assert_eq!(parsed, Some(&expected));
        })
        .unwrap();
    }

    #[test]
    fn ping_carries_an_optional_message() {
        with_parsed(&words("PING hello"), |parsed| {
            assert_eq!(
                parsed,
                Some(&Command::Ping {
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
                Some(&Command::Hello {
                    protocol_version: None
                })
            );
        })
        .unwrap();
        with_parsed(&words("HELLO 3"), |parsed| {
            assert_eq!(
                parsed,
                Some(&Command::Hello {
                    protocol_version: Some(3)
                })
            );
        })
        .unwrap();

        for rejected in ["2", "1", "4", "x", "3.0", "+3", "03"] {
            let error = expect_error(&[&b"HELLO"[..], rejected.as_bytes()]);
            assert_eq!(
                error,
                CommandError::UnsupportedProtocolVersion,
                "HELLO {rejected} 应当被拒"
            );
            assert_eq!(error.code(), "NOPROTO");
        }
    }

    #[test]
    fn hello_rejects_unsupported_options() {
        assert_eq!(
            expect_error(&words("HELLO 3 AUTH user pass")),
            CommandError::UnsupportedHelloOption {
                option: "AUTH".to_owned()
            }
        );
    }

    #[test]
    fn command_names_are_case_insensitive() {
        with_parsed(&words("get k"), |parsed| {
            assert_eq!(parsed, Some(&Command::Get { key: b"k" }));
        })
        .unwrap();
        with_parsed(&words("BlPoP k 0"), |parsed| {
            assert_eq!(
                parsed,
                Some(&Command::PopFrontBlocking {
                    key: b"k",
                    timeout: BlockingTimeout::Forever
                })
            );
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
            CommandError::WrongArgumentCount { command },
            "{request:?} 的 arity 校验不对"
        );
    }

    #[test]
    fn reports_unknown_commands_with_escaped_names() {
        assert_eq!(
            expect_error(&words("SUBSCRIBE ch")),
            CommandError::UnknownCommand {
                name: "SUBSCRIBE".to_owned()
            }
        );

        let error = expect_error(&[&b"na\r\nme"[..]]);
        assert_eq!(error.to_string(), r"unknown command 'na\r\nme'");
        assert!(!error.to_string().contains(['\r', '\n']));
    }

    #[test]
    fn empty_frame_yields_no_command() {
        assert!(
            parse_command(&[]).unwrap().is_none(),
            "空帧必须解析成「没有命令」，否则会多回一个响应"
        );
    }
}
