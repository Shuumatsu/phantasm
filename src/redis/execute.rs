use std::cell::RefCell;
use std::mem::ManuallyDrop;
use std::time::Instant;

use super::command::{
    Borrowed, Command, Owned, Request, Storage, TransactionControl, parse_request,
};
use super::reply::{Client, ReplySink, write_error};
use super::session::{Session, TransactionError};
use super::wire::{RequestFrame, ResponseEncoder, SUPPORTED_PROTOCOL_VERSION};
use crate::engine::{Delivery, Engine, KeyValueStore, PopOrWait, WaitId};

pub enum Handled<'engine, T> {
    Replied,
    /// 由调用方在帧处理之外等待回复写入；等待期间不得处理该连接的后续请求，否则回复乱序。
    Blocked(BlockedCommand<'engine, T>),
}

/// 等待登记的凭证：析构即撤销，没有被交接的登记总会被撤销。
pub struct BlockedCommand<'engine, T> {
    engine: &'engine RefCell<Engine<T>>,
    id: WaitId,
    deadline: Option<Instant>,
}

impl<T: ReplySink> BlockedCommand<'_, T> {
    /// `None` 表示一直等。
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// 撤销取回接收者时回复 null；等待者已由交接结束时，交付的回复已经写进接收者。
    pub fn time_out(self) {
        let blocked = ManuallyDrop::new(self);
        let revoked = blocked.engine.borrow_mut().revoke(blocked.id);
        if let Some(receiver) = revoked {
            receiver.reply(|encoder| encoder.null());
        }
    }
}

impl<T> Drop for BlockedCommand<'_, T> {
    fn drop(&mut self) {
        let revoked = self.engine.borrow_mut().revoke(self.id);
        // 接收者在 engine 的借用之外析构。
        drop(revoked);
    }
}

pub fn handle_request<'engine, C: Client>(
    frame: &RequestFrame<'_>,
    session: &mut Session,
    engine: &'engine RefCell<Engine<C::Receiver>>,
    client: &C,
) -> Handled<'engine, C::Receiver> {
    let command = match parse_request(frame.name(), frame.arguments()) {
        Ok(Request::Transaction(control)) => {
            control_transaction(control, session, engine, client);
            return Handled::Replied;
        }
        Ok(Request::Command(command)) => command,
        Err(error) => {
            write_error(client, &error);
            if let Some(transaction) = session.transaction() {
                transaction.poison();
            }
            return Handled::Replied;
        }
    };

    if let Some(transaction) = session.transaction() {
        match transaction.push(command) {
            Ok(()) => client.reply(|encoder| encoder.simple_string("QUEUED")),
            Err(error) => write_error(client, &error),
        }
        return Handled::Replied;
    }

    execute_now(command, session.client_id(), engine, client)
}

fn execute_now<'engine, C: Client>(
    command: Command<Borrowed<'_>>,
    client_id: u64,
    engine: &'engine RefCell<Engine<C::Receiver>>,
    client: &C,
) -> Handled<'engine, C::Receiver> {
    match command {
        // 阻塞必须在创建 encoder 之前判定：阻塞时不写回复，而 encoder 要求恰好
        // 一个顶层值。
        Command::PopFrontBlocking { key, timeout } => {
            let deadline = timeout.deadline_from(Instant::now());
            let outcome = engine
                .borrow_mut()
                .pop_front_or_wait(key, client.receiver());
            match outcome {
                PopOrWait::Waiting(id) => {
                    return Handled::Blocked(BlockedCommand {
                        engine,
                        id,
                        deadline,
                    });
                }
                PopOrWait::Immediate(Ok(element), _) => {
                    client.reply(|encoder| write_popped(encoder, key, &element));
                }
                PopOrWait::Immediate(Err(_), _) => client.reply(write_wrong_type),
            }
            Handled::Replied
        }

        immediate => {
            execute_atomically(engine, client, |store, encoder| {
                execute(&immediate, store, client_id, encoder);
            });
            Handled::Replied
        }
    }
}

/// 单条命令与 `EXEC` 都经由这里执行原子单元，交付只在这里处理：发起者的回复在单元内写进
/// 它的回复端，交接产生的回复在单元结束、借用释放之后的同一步写进各自的接收者。
fn execute_atomically<T: ReplySink>(
    engine: &RefCell<Engine<T>>,
    sink: &impl ReplySink,
    encode: impl FnOnce(&mut KeyValueStore, &mut ResponseEncoder<'_>),
) {
    let ((), deliveries) = engine
        .borrow_mut()
        .atomically(|store| sink.reply(|encoder| encode(store, encoder)));
    for Delivery {
        receiver,
        key,
        element,
    } in deliveries
    {
        receiver.reply(|encoder| write_popped(encoder, &key, &element));
    }
}

fn control_transaction<T: ReplySink>(
    control: TransactionControl,
    session: &mut Session,
    engine: &RefCell<Engine<T>>,
    sink: &impl ReplySink,
) {
    match control {
        TransactionControl::Begin => report(sink, session.begin_transaction()),
        TransactionControl::Discard => report(sink, session.discard_transaction()),
        TransactionControl::Commit => match session.commit_transaction() {
            Ok(queued) => commit(&queued, session.client_id(), engine, sink),
            Err(error) => write_error(sink, &error),
        },
    }
}

fn commit<T: ReplySink>(
    queued: &[Command<Owned>],
    client_id: u64,
    engine: &RefCell<Engine<T>>,
    sink: &impl ReplySink,
) {
    execute_atomically(engine, sink, |store, encoder| {
        encoder.array_header(queued.len());
        for command in queued {
            execute(command, store, client_id, encoder);
        }
    });
}

fn report(sink: &impl ReplySink, outcome: Result<(), TransactionError>) {
    match outcome {
        Ok(()) => sink.reply(|encoder| encoder.simple_string("OK")),
        Err(error) => write_error(sink, &error),
    }
}

/// `BLPOP` 在此按立即语义执行（空列表回 null）：Redis 规定事务内不阻塞。
fn execute<S: Storage>(
    command: &Command<S>,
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

        Command::Hello => write_hello(encoder, client_id),
    }
}

fn write_popped(encoder: &mut ResponseEncoder<'_>, key: &[u8], element: &[u8]) {
    encoder.array_header(2);
    encoder.bulk_string(key);
    encoder.bulk_string(element);
}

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

fn write_wrong_type(encoder: &mut ResponseEncoder<'_>) {
    encoder.error(
        "WRONGTYPE",
        "Operation against a key holding the wrong kind of value",
    );
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ops::ControlFlow;
    use std::rc::Rc;

    use bytes::BytesMut;

    use super::{BlockedCommand, Handled, handle_request};
    use crate::config::{Limits, TransactionQueueLimits};
    use crate::engine::Engine;
    use crate::redis::wire::{RequestAssembler, ResponseEncoder};
    use crate::redis::{Client, ReplySink, Session};

    /// 回复端与它给出的接收者写进同一份输出。
    #[derive(Clone, Default)]
    struct Output(Rc<RefCell<BytesMut>>);

    impl Output {
        fn take(&self) -> Vec<u8> {
            self.0.take().to_vec()
        }
    }

    impl ReplySink for Output {
        fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
            encode(&mut ResponseEncoder::new(&mut self.0.borrow_mut()))
        }
    }

    impl Client for Output {
        type Receiver = Self;

        fn receiver(&self) -> Self {
            self.clone()
        }
    }

    type SharedEngine = RefCell<Engine<Output>>;

    fn engine() -> SharedEngine {
        RefCell::new(Engine::new())
    }

    struct Peer<'engine> {
        engine: &'engine SharedEngine,
        session: Session,
        output: Output,
    }

    impl<'engine> Peer<'engine> {
        fn new(engine: &'engine SharedEngine) -> Self {
            Self::with_limits(engine, Limits::default())
        }

        fn with_limits(engine: &'engine SharedEngine, limits: Limits) -> Self {
            Self {
                engine,
                session: Session::new(42, limits.transaction_queue),
                output: Output::default(),
            }
        }

        #[track_caller]
        fn run(&mut self, request: &str) -> Vec<u8> {
            assert!(
                matches!(self.handle(request), Handled::Replied),
                "{request:?} 不该阻塞"
            );
            self.output.take()
        }

        #[track_caller]
        fn block(&mut self, request: &str) -> BlockedCommand<'engine, Output> {
            let Handled::Blocked(blocked) = self.handle(request) else {
                panic!("{request:?} 应当阻塞")
            };
            assert!(self.output.take().is_empty(), "阻塞时不写回复");
            blocked
        }

        #[track_caller]
        fn handle(&mut self, request: &str) -> Handled<'engine, Output> {
            let words: Vec<&str> = request.split(' ').collect();
            let mut wire = format!("*{}\r\n", words.len());
            for word in words {
                wire += &format!("${}\r\n{word}\r\n", word.len());
            }

            let flow = RequestAssembler::new(wire.len())
                .feed(wire.as_bytes(), |frame| {
                    ControlFlow::Break(handle_request(
                        &frame,
                        &mut self.session,
                        self.engine,
                        &self.output,
                    ))
                })
                .unwrap();
            let ControlFlow::Break(handled) = flow else {
                panic!("恰好一帧")
            };
            handled
        }
    }

    #[test]
    fn mget_returns_null_for_missing_and_wrongly_typed_keys() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        client.run("SET hit value");
        client.run("RPUSH list a");

        assert_eq!(
            client.run("MGET hit absent list"),
            b"*3\r\n$5\r\nvalue\r\n_\r\n_\r\n"
        );
    }

    #[test]
    fn mset_writes_every_pair() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        assert_eq!(client.run("MSET a 1 b 2"), b"+OK\r\n");
        assert_eq!(client.run("MGET a b"), b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
    }

    #[test]
    fn rpush_reports_the_new_length_and_lpop_drains_in_order() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        assert_eq!(client.run("RPUSH list a b"), b":2\r\n");
        assert_eq!(client.run("RPUSH list c"), b":3\r\n");

        assert_eq!(client.run("LPOP list"), b"$1\r\na\r\n");
        assert_eq!(client.run("LPOP list"), b"$1\r\nb\r\n");
        assert_eq!(client.run("LPOP list"), b"$1\r\nc\r\n");
        assert_eq!(client.run("LPOP list"), b"_\r\n");
    }

    #[test]
    fn list_commands_on_a_string_report_wrong_type() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        client.run("SET key value");
        for request in ["RPUSH key a", "LPOP key", "BLPOP key 0"] {
            assert!(
                client.run(request).starts_with(b"-WRONGTYPE"),
                "{request:?} 应当报 WRONGTYPE"
            );
        }
    }

    #[test]
    fn blpop_returns_key_and_element_when_the_list_is_not_empty() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        client.run("RPUSH list a");
        assert_eq!(
            client.run("BLPOP list 0"),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn hello_reports_protocol_three_and_the_client_id() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        let reply = client.run("HELLO 3");
        assert!(reply.starts_with(b"%7\r\n"), "RESP3 映射");
        assert!(reply.windows(9).any(|w| w == b"$5\r\nproto"));
        assert!(reply.windows(4).any(|w| w == b":3\r\n"));
        assert!(reply.windows(5).any(|w| w == b":42\r\n"), "客户端编号");
    }

    #[test]
    fn exec_with_an_empty_transaction_replies_with_an_empty_array() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        client.run("MULTI");
        assert_eq!(client.run("EXEC"), b"*0\r\n");
    }

    #[test]
    fn transaction_control_commands_bypass_the_queue() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        client.run("MULTI");
        assert_eq!(
            client.run("MULTI"),
            b"-ERR MULTI calls can not be nested\r\n",
            "MULTI 自身不排队"
        );
        assert_eq!(client.run("DISCARD"), b"+OK\r\n");
        assert_eq!(client.run("EXEC"), b"-ERR EXEC without MULTI\r\n");
    }

    #[test]
    fn a_full_transaction_queue_aborts_instead_of_truncating() {
        let engine = engine();
        let mut client = Peer::with_limits(
            &engine,
            Limits {
                transaction_queue: TransactionQueueLimits {
                    commands: 1,
                    ..Limits::default().transaction_queue
                },
                ..Limits::default()
            },
        );
        client.run("MULTI");
        assert_eq!(client.run("PING"), b"+QUEUED\r\n");
        assert_eq!(
            client.run("PING"),
            b"-ERR transaction queue limit reached\r\n"
        );
        assert_eq!(
            client.run("EXEC"),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
    }

    #[test]
    fn a_hand_off_writes_the_reply_into_the_blocked_connection_in_the_same_step() {
        let engine = engine();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);
        let _blocked = waiter.block("BLPOP list 0");

        assert_eq!(pusher.run("RPUSH list a b"), b":2\r\n");
        assert_eq!(waiter.output.take(), b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n");
        assert_eq!(pusher.run("LPOP list"), b"$1\r\nb\r\n");
    }

    #[test]
    fn a_transaction_sees_its_own_push_before_blocked_clients_do() {
        let engine = engine();
        let mut client = Peer::new(&engine);
        let mut waiter = Peer::new(&engine);
        let _blocked = waiter.block("BLPOP list 0");

        client.run("MULTI");
        client.run("RPUSH list a");
        client.run("LPOP list");
        assert_eq!(
            client.run("EXEC"),
            b"*2\r\n:1\r\n$1\r\na\r\n",
            "事务自己的 LPOP 必须先拿到元素"
        );
        assert!(
            waiter.output.take().is_empty(),
            "元素已被事务取走，阻塞的客户端应当继续等"
        );
    }

    #[test]
    fn a_timeout_replies_null_unless_the_hand_off_came_first() {
        let engine = engine();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);

        let timed_out = waiter.block("BLPOP list 1");
        assert!(timed_out.deadline().is_some());
        timed_out.time_out();
        assert_eq!(waiter.output.take(), b"_\r\n");

        let handed_off = waiter.block("BLPOP list 1");
        pusher.run("RPUSH list a");
        handed_off.time_out();
        assert_eq!(
            waiter.output.take(),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n",
            "交接已经确定了回复，超时不再写"
        );
    }

    #[test]
    fn a_departed_waiter_leaves_the_queue() {
        let engine = engine();
        let mut departed = Peer::new(&engine);
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);

        let forever = departed.block("BLPOP list 0");
        assert_eq!(forever.deadline(), None);
        drop(forever);
        let _blocked = waiter.block("BLPOP list 0");

        pusher.run("RPUSH list a");
        assert!(departed.output.take().is_empty());
        assert_eq!(waiter.output.take(), b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n");
    }
}
