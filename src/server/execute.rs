//! 命令执行。

use std::time::Instant;

use super::outbox::Outbox;
use super::session::{Session, TransactionError};
use crate::command::{Command, ErrorReply, Owned, Payload, Request, TransactionControl};
use crate::engine::{BlockingPop, Engine, KeyValueStore, PopOrWait};
use crate::protocol::{ResponseEncoder, SUPPORTED_PROTOCOL_VERSION};

/// 分发一条请求的结果。
pub enum Dispatched {
    /// 响应已经写进 outbox。
    Responded,
    /// 列表为空，`BLPOP` 已登记为等待者，需要真正阻塞。
    ///
    /// 同步的帧处理回调没法 await，所以把等待交回读取任务，由它在回调之外等待。
    /// 这也顺带守住了顺序：该连接的后续帧在等待期间不会被处理。
    MustBlock(BlockingPop),
}

/// 分发一条已校验的请求。
pub fn dispatch(
    request: Request<'_>,
    session: &mut Session,
    engine: &Engine,
    outbox: &Outbox,
) -> Dispatched {
    let command = match request {
        Request::Transaction(control) => {
            control_transaction(control, session, engine, outbox);
            return Dispatched::Responded;
        }
        Request::Command(command) => command,
    };

    if session.is_queuing() {
        match session.enqueue(command) {
            Ok(()) => outbox.write_response(|encoder| encoder.simple_string("QUEUED")),
            Err(error) => write_error(outbox, &error),
        }
        return Dispatched::Responded;
    }

    match command {
        // `BLPOP` 是唯一可能挂起的命令，必须在创建 encoder 之前判定——阻塞时
        // 不写任何响应，而 `ResponseEncoder` 要求恰好写一个顶层值。
        Command::PopFrontBlocking { key, timeout } => {
            match engine.pop_front_or_wait(key, timeout.deadline_from(Instant::now())) {
                Err(_) => {
                    outbox.write_response(write_wrong_type);
                    Dispatched::Responded
                }
                Ok(PopOrWait::Popped(element)) => {
                    outbox.write_response(|encoder| write_popped(encoder, key, &element));
                    Dispatched::Responded
                }
                Ok(PopOrWait::Wait(blocking)) => Dispatched::MustBlock(blocking),
            }
        }

        immediate => {
            let client_id = session.client_id();
            engine.atomically(|store| {
                outbox.write_response(|encoder| execute(&immediate, store, client_id, encoder));
            });
            Dispatched::Responded
        }
    }
}

/// `MULTI` / `EXEC` / `DISCARD`：即使在排队期也立即执行。
fn control_transaction(
    control: TransactionControl,
    session: &mut Session,
    engine: &Engine,
    outbox: &Outbox,
) {
    match control {
        TransactionControl::Begin => report(outbox, session.begin_transaction()),
        TransactionControl::Discard => report(outbox, session.discard_transaction()),
        TransactionControl::Commit => match session.commit_transaction() {
            Ok(queued) => commit(&queued, session.client_id(), engine, outbox),
            Err(error) => write_error(outbox, &error),
        },
    }
}

/// `EXEC`：整个事务作为一个原子单元执行，整体作为一个数组回复。
fn commit(queued: &[Command<Owned>], client_id: u64, engine: &Engine, outbox: &Outbox) {
    engine.atomically(|store| {
        outbox.write_response(|encoder| {
            encoder.array_header(queued.len());
            for command in queued {
                execute(command, store, client_id, encoder);
            }
        });
    });
}

/// 把 `Result<(), TransactionError>` 变成 `+OK` 或错误回复。
fn report(outbox: &Outbox, outcome: Result<(), TransactionError>) {
    match outcome {
        Ok(()) => outbox.write_response(|encoder| encoder.simple_string("OK")),
        Err(error) => write_error(outbox, &error),
    }
}

/// 在一个原子单元里执行一条命令。
///
/// `BLPOP` 在这里按**立即语义**处理（空列表回 null），这正是 Redis 对事务内
/// `BLPOP` 的要求：事务里不能阻塞，否则整个服务会被一条命令卡住。
fn execute<P: Payload>(
    command: &Command<P>,
    store: &mut KeyValueStore,
    client_id: u64,
    encoder: &mut ResponseEncoder<'_>,
) {
    match command {
        Command::Get { key } => match store.get(key.as_ref()) {
            Ok(Some(value)) => encoder.bulk_string(value),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder),
        },

        Command::Set { key, value } => {
            store.set(key.as_ref(), value.as_ref());
            encoder.simple_string("OK");
        }

        Command::GetMany { keys } => {
            let keys = keys.as_ref();
            encoder.array_header(keys.len());
            for key in keys {
                // Redis 的 `MGET` 对类型不符的键回 null 而不是报错。
                match store.get(key.as_ref()) {
                    Ok(Some(value)) => encoder.bulk_string(value),
                    Ok(None) | Err(_) => encoder.null(),
                }
            }
        }

        Command::SetMany { pairs } => {
            // 参数个数由命令层保证为正偶数。
            for [key, value] in pairs.as_ref().as_chunks::<2>().0 {
                store.set(key.as_ref(), value.as_ref());
            }
            encoder.simple_string("OK");
        }

        Command::Delete { keys } => {
            let mut removed = 0;
            for key in keys.as_ref() {
                if store.delete(key.as_ref()) {
                    removed += 1;
                }
            }
            encoder.integer(removed);
        }

        Command::PushBack { key, elements } => {
            match store.push_back(key.as_ref(), elements.as_ref()) {
                Ok(length) => encoder.integer(length as i64),
                Err(_) => write_wrong_type(encoder),
            }
        }

        Command::PopFront { key } => match store.pop_front(key.as_ref()) {
            Ok(Some(element)) => encoder.bulk_string(&element),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder),
        },

        Command::PopFrontBlocking { key, .. } => match store.pop_front(key.as_ref()) {
            Ok(Some(element)) => write_popped(encoder, key.as_ref(), &element),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder),
        },

        Command::Ping { message } => match message {
            None => encoder.simple_string("PONG"),
            Some(message) => encoder.bulk_string(message.as_ref()),
        },

        Command::Hello { .. } => write_hello(encoder, client_id),
    }
}

/// `BLPOP` 成功时的回复：`[键, 元素]`。
fn write_popped(encoder: &mut ResponseEncoder<'_>, key: &[u8], element: &[u8]) {
    encoder.array_header(2);
    encoder.bulk_string(key);
    encoder.bulk_string(element);
}

/// `HELLO` 的回复：服务端信息映射。
fn write_hello(encoder: &mut ResponseEncoder<'_>, client_id: u64) {
    encoder.map_header(7);
    encoder.bulk_string(b"server");
    encoder.bulk_string(b"phantasm");
    encoder.bulk_string(b"version");
    encoder.bulk_string(env!("CARGO_PKG_VERSION").as_bytes());
    encoder.bulk_string(b"proto");
    encoder.integer(SUPPORTED_PROTOCOL_VERSION);
    encoder.bulk_string(b"id");
    encoder.integer(client_id as i64);
    encoder.bulk_string(b"mode");
    encoder.bulk_string(b"standalone");
    encoder.bulk_string(b"role");
    encoder.bulk_string(b"master");
    encoder.bulk_string(b"modules");
    encoder.array_header(0);
}

/// 键上的值类型与命令不符。
fn write_wrong_type(encoder: &mut ResponseEncoder<'_>) {
    encoder.error(
        "WRONGTYPE",
        "Operation against a key holding the wrong kind of value",
    );
}

pub fn write_error(outbox: &Outbox, error: &impl ErrorReply) {
    outbox.write_response(|encoder| encoder.error(error.code(), &error.to_string()));
}

/// `BLPOP` 阻塞等待结束后的回复：拿到元素是 `[键, 元素]`，超时是 null。
pub fn write_blocking_pop_reply(outbox: &Outbox, key: &[u8], element: Option<&[u8]>) {
    outbox.write_response(|encoder| match element {
        Some(element) => write_popped(encoder, key, element),
        None => encoder.null(),
    });
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use bytes::Bytes;

    use super::{Dispatched, dispatch};
    use crate::command::parse_request;
    use crate::config::BackpressureLimits;
    use crate::engine::{Engine, PopOrWait};
    use crate::runtime::budget::Budget;
    use crate::runtime::executor::{run_ready_tasks, spawn};
    use crate::server::outbox::Outbox;
    use crate::server::session::Session;

    struct Harness {
        engine: Engine,
        session: Session,
        outbox: Outbox,
    }

    /// 另一个客户端阻塞弹出的结果：外层 `None` 表示还在等。
    type Received = Rc<RefCell<Option<Option<Bytes>>>>;

    impl Harness {
        fn new() -> Self {
            Self::with_limits(BackpressureLimits::default())
        }

        fn with_limits(limits: BackpressureLimits) -> Self {
            Self {
                engine: Engine::new(),
                session: Session::new(42, &limits),
                outbox: Outbox::new(
                    Rc::new(Budget::new(1 << 20, 1 << 19)),
                    Rc::new(Budget::new(1 << 24, 1 << 23)),
                ),
            }
        }

        /// 执行 `"SET key value"` 这样的命令，返回写出的响应字节。
        #[track_caller]
        fn run(&mut self, request: &str) -> Vec<u8> {
            assert!(
                matches!(self.dispatch(request), Dispatched::Responded),
                "{request:?} 不该要求阻塞"
            );
            self.outbox.drain_for_test().to_vec()
        }

        /// 让另一个客户端在空列表 `key` 上阻塞。
        fn block_another_client(&self, key: &[u8]) -> Received {
            let Ok(PopOrWait::Wait(blocking)) = self.engine.pop_front_or_wait(key, None) else {
                panic!("列表应当为空")
            };
            let received = Received::default();
            let sink = Rc::clone(&received);
            spawn(async move {
                *sink.borrow_mut() = Some(blocking.await);
            })
            .detach();
            run_ready_tasks();
            received
        }

        #[track_caller]
        fn dispatch(&mut self, request: &str) -> Dispatched {
            let arguments: Vec<&[u8]> = request.split(' ').map(str::as_bytes).collect();
            let (name, rest) = arguments.split_first().expect("测试里的命令非空");
            let request = parse_request(name, rest).expect("测试里的命令应当合法");
            dispatch(request, &mut self.session, &self.engine, &self.outbox)
        }
    }

    // --- string ---------------------------------------------------------

    #[test]
    fn get_and_set() {
        let mut harness = Harness::new();
        assert_eq!(harness.run("GET absent"), b"_\r\n");
        assert_eq!(harness.run("SET key value"), b"+OK\r\n");
        assert_eq!(harness.run("GET key"), b"$5\r\nvalue\r\n");
    }

    #[test]
    fn get_on_a_list_reports_wrong_type() {
        let mut harness = Harness::new();
        harness.run("RPUSH list a");
        assert_eq!(
            harness.run("GET list"),
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
    }

    #[test]
    fn mget_returns_null_for_missing_and_wrongly_typed_keys() {
        let mut harness = Harness::new();
        harness.run("SET hit value");
        harness.run("RPUSH list a");

        // Redis 的 MGET 对类型不符的键回 null 而不是报错。
        assert_eq!(
            harness.run("MGET hit absent list"),
            b"*3\r\n$5\r\nvalue\r\n_\r\n_\r\n"
        );
    }

    #[test]
    fn mset_writes_every_pair() {
        let mut harness = Harness::new();
        assert_eq!(harness.run("MSET a 1 b 2"), b"+OK\r\n");
        assert_eq!(harness.run("MGET a b"), b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
    }

    #[test]
    fn del_counts_only_the_keys_that_existed() {
        let mut harness = Harness::new();
        harness.run("MSET a 1 b 2");
        assert_eq!(harness.run("DEL a b absent"), b":2\r\n");
        assert_eq!(harness.run("DEL a"), b":0\r\n");
    }

    // --- list -----------------------------------------------------------

    #[test]
    fn rpush_reports_the_new_length_and_lpop_drains_in_order() {
        let mut harness = Harness::new();
        assert_eq!(harness.run("RPUSH list a b"), b":2\r\n");
        assert_eq!(harness.run("RPUSH list c"), b":3\r\n");

        assert_eq!(harness.run("LPOP list"), b"$1\r\na\r\n");
        assert_eq!(harness.run("LPOP list"), b"$1\r\nb\r\n");
        assert_eq!(harness.run("LPOP list"), b"$1\r\nc\r\n");
        assert_eq!(harness.run("LPOP list"), b"_\r\n");
    }

    #[test]
    fn list_commands_on_a_string_report_wrong_type() {
        let mut harness = Harness::new();
        harness.run("SET key value");
        for request in ["RPUSH key a", "LPOP key", "BLPOP key 0"] {
            assert!(
                harness.run(request).starts_with(b"-WRONGTYPE"),
                "{request:?} 应当报 WRONGTYPE"
            );
        }
    }

    #[test]
    fn blpop_returns_key_and_element_when_the_list_is_not_empty() {
        let mut harness = Harness::new();
        harness.run("RPUSH list a");
        assert_eq!(
            harness.run("BLPOP list 0"),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn blpop_on_an_empty_list_asks_to_block() {
        let mut harness = Harness::new();
        let outcome = harness.dispatch("BLPOP list 0");
        assert!(
            matches!(&outcome, Dispatched::MustBlock(blocking) if blocking.key() == &b"list"[..]),
            "空列表上的 BLPOP 应当登记等待"
        );
        assert_eq!(
            harness.outbox.buffered_bytes(),
            0,
            "阻塞时不能写任何响应，否则响应会比请求多"
        );
    }

    // --- 连接命令 --------------------------------------------------------

    #[test]
    fn ping_with_and_without_a_message() {
        let mut harness = Harness::new();
        assert_eq!(harness.run("PING"), b"+PONG\r\n");
        assert_eq!(harness.run("PING hello"), b"$5\r\nhello\r\n");
    }

    #[test]
    fn hello_reports_protocol_three_and_the_client_id() {
        let mut harness = Harness::new();
        let reply = harness.run("HELLO 3");
        assert!(reply.starts_with(b"%7\r\n"), "RESP3 映射");
        assert!(reply.windows(9).any(|w| w == b"$5\r\nproto"));
        assert!(reply.windows(4).any(|w| w == b":3\r\n"));
        assert!(reply.windows(5).any(|w| w == b":42\r\n"), "客户端编号");
    }

    // --- 事务 ------------------------------------------------------------

    #[test]
    fn multi_queues_then_exec_replays_in_order() {
        let mut harness = Harness::new();
        assert_eq!(harness.run("MULTI"), b"+OK\r\n");
        assert_eq!(harness.run("SET a 1"), b"+QUEUED\r\n");
        assert_eq!(harness.run("GET a"), b"+QUEUED\r\n");
        assert_eq!(
            harness.run("EXEC"),
            b"*2\r\n+OK\r\n$1\r\n1\r\n",
            "EXEC 的回复是一个数组，元素是各命令的结果"
        );
    }

    #[test]
    fn exec_with_an_empty_transaction_replies_with_an_empty_array() {
        let mut harness = Harness::new();
        harness.run("MULTI");
        assert_eq!(harness.run("EXEC"), b"*0\r\n");
    }

    #[test]
    fn transaction_control_commands_bypass_the_queue() {
        let mut harness = Harness::new();
        harness.run("MULTI");
        assert_eq!(
            harness.run("MULTI"),
            b"-ERR MULTI calls can not be nested\r\n",
            "MULTI 自身不排队"
        );
        assert_eq!(harness.run("DISCARD"), b"+OK\r\n");
        assert_eq!(harness.run("EXEC"), b"-ERR EXEC without MULTI\r\n");
    }

    #[test]
    fn a_queueing_error_makes_exec_abort() {
        let mut harness = Harness::new();
        harness.run("MULTI");
        harness.run("SET a 1");
        harness.session.note_queueing_error();
        assert_eq!(
            harness.run("EXEC"),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }

    #[test]
    fn a_full_transaction_queue_aborts_instead_of_truncating() {
        let mut harness = Harness::with_limits(BackpressureLimits {
            per_connection_queued_command_limit: 1,
            ..BackpressureLimits::default()
        });
        harness.run("MULTI");
        assert_eq!(harness.run("PING"), b"+QUEUED\r\n");
        assert_eq!(
            harness.run("PING"),
            b"-ERR transaction queue limit reached\r\n"
        );
        assert_eq!(
            harness.run("EXEC"),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }

    #[test]
    fn blpop_inside_a_transaction_does_not_block() {
        // 事务里不能阻塞，否则一条命令就能把整个服务卡住。Redis 让它退化成
        // 立即返回 null。
        let mut harness = Harness::new();
        harness.run("MULTI");
        assert_eq!(harness.run("BLPOP list 0"), b"+QUEUED\r\n");
        assert_eq!(harness.run("EXEC"), b"*1\r\n_\r\n");
    }

    #[test]
    fn a_transaction_sees_its_own_push_before_blocked_clients_do() {
        // 交接必须推迟到整个 EXEC 结束：否则阻塞的客户端会抢在事务自己的
        // LPOP 之前拿到元素。
        let harness = &mut Harness::new();
        let popped = harness.block_another_client(b"list");

        harness.run("MULTI");
        harness.run("RPUSH list a");
        harness.run("LPOP list");
        assert_eq!(
            harness.run("EXEC"),
            b"*2\r\n:1\r\n$1\r\na\r\n",
            "事务自己的 LPOP 必须先拿到元素"
        );

        run_ready_tasks();
        assert!(
            popped.borrow().is_none(),
            "元素已被事务取走，阻塞的客户端应当继续等"
        );
    }

    #[test]
    fn a_push_outside_a_transaction_reaches_a_blocked_client() {
        let harness = &mut Harness::new();
        let popped = harness.block_another_client(b"list");

        assert_eq!(harness.run("RPUSH list a"), b":1\r\n");
        run_ready_tasks();
        assert_eq!(
            *popped.borrow(),
            Some(Some(Bytes::from_static(b"a"))),
            "非事务的 RPUSH 应当立刻把元素交给等待最久的客户端"
        );
    }
}
