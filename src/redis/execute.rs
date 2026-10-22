use std::time::Instant;

use super::command::{Borrowed, Command, Owned, Request, TransactionControl, parse_request};
use super::pending::Pending;
use super::reply::{ReplySink, write_error};
use super::session::{Session, TransactionError};
use super::unit::{
    UnitReply, count_operations, issue, write_blocking_pop, write_hello, write_pong,
};
use super::wire::RequestFrame;
use crate::engine::{Access, Engine, Operations, Submitted, Unit};

#[must_use = "挂起的单元要等它写入回复，否则回复丢失"]
pub enum Handled<'engine> {
    Replied,
    /// 单元没有当场完成：调用方在帧处理之外等它完成；等待期间不得处理该连接的后续请求，否则
    /// 回复乱序。
    Pending(Pending<'engine>),
}

pub fn handle_request<'engine>(
    frame: &RequestFrame<'_>,
    session: &mut Session,
    engine: &'engine Engine,
    client: &impl ReplySink,
) -> Handled<'engine> {
    let command = match parse_request(frame.name(), frame.arguments()) {
        Ok(Request::Transaction(control)) => {
            return control_transaction(control, session, engine, client);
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

    execute(command, session.client_id(), engine, client)
}

const ISSUED_AS_DECLARED: &str = "访问集与操作出自同一段遍历";

fn execute<'engine>(
    command: Command<Borrowed<'_>>,
    client_id: u64,
    engine: &'engine Engine,
    client: &impl ReplySink,
) -> Handled<'engine> {
    match command {
        Command::Ping { message } => {
            client.reply(|encoder| write_pong(encoder, message));
            Handled::Replied
        }

        Command::Hello => {
            client.reply(|encoder| write_hello(encoder, client_id));
            Handled::Replied
        }

        Command::PopFrontBlocking { key, timeout } => match engine.pop_front_or_wait(key) {
            Submitted::Ready(mut outcomes) => {
                client.reply(|encoder| write_blocking_pop(encoder, key, outcomes.popped()));
                Handled::Replied
            }
            Submitted::Pending(handle) => {
                let deadline = timeout.deadline_from(Instant::now());
                Handled::Pending(Pending::blocking_pop(handle, key, deadline))
            }
        },

        keyed => {
            let mut access = Access::default();
            let Ok(_) = issue(&keyed, &mut access);
            let mut unit = Unit::new(access);
            let shape = issue(&keyed, &mut unit).expect(ISSUED_AS_DECLARED);
            reply_or_pend(
                engine.submit(unit),
                UnitReply::Command(shape),
                client_id,
                client,
            )
        }
    }
}

fn control_transaction<'engine>(
    control: TransactionControl,
    session: &mut Session,
    engine: &'engine Engine,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    match control {
        TransactionControl::Begin => report(sink, session.begin_transaction()),
        TransactionControl::Discard => report(sink, session.discard_transaction()),
        TransactionControl::Commit => match session.commit_transaction() {
            Ok(queued) => return commit(&queued, session.client_id(), engine, sink),
            Err(error) => write_error(sink, &error),
        },
    }
    Handled::Replied
}

/// 队列里的全部命令在同一个单元里按排队次序执行。
fn commit<'engine>(
    queued: &[Command<Owned>],
    client_id: u64,
    engine: &'engine Engine,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    // 访问集按整个事务的操作数备一次空间，逐条声明时不再扩容；单元随后按访问集备好。
    let mut access = Access::default();
    access.reserve(count_operations(queued));
    for command in queued {
        let Ok(_) = issue(command, &mut access);
    }
    let mut unit = Unit::new(access);
    let shapes = queued
        .iter()
        .map(|command| issue(command, &mut unit).expect(ISSUED_AS_DECLARED))
        .collect();
    reply_or_pend(
        engine.submit(unit),
        UnitReply::Transaction(shapes),
        client_id,
        sink,
    )
}

/// 单元当场完成时立即写回复，否则连同回复形状交给调用方等待。
// 内联进调用方，提交的结果就地取用，不必整体搬进另一个栈帧。
#[inline(always)]
fn reply_or_pend<'engine>(
    submitted: Submitted<'engine, '_>,
    reply: UnitReply<&[u8]>,
    client_id: u64,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    match submitted {
        Submitted::Ready(mut outcomes) => {
            sink.reply(|encoder| reply.write(&mut outcomes, client_id, encoder));
            Handled::Replied
        }
        Submitted::Pending(handle) => {
            Handled::Pending(Pending::results(handle, reply.copied(), client_id))
        }
    }
}

fn report(sink: &impl ReplySink, outcome: Result<(), TransactionError>) {
    match outcome {
        Ok(()) => sink.reply(|encoder| encoder.simple_string("OK")),
        Err(error) => write_error(sink, &error),
    }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    use super::{Handled, Pending, handle_request};
    use crate::engine::Engine;
    use crate::engine::testing::{Cores, Flag};
    use crate::redis::wire::RequestAssembler;
    use crate::redis::{Replies, ReplyDropped, Session, TransactionQueueLimits};

    struct Peer<'engine> {
        engine: &'engine Engine,
        session: Session,
        output: Replies,
    }

    impl<'engine> Peer<'engine> {
        fn new(engine: &'engine Engine) -> Self {
            Self::with_limits(engine, TransactionQueueLimits::default())
        }

        fn with_limits(engine: &'engine Engine, limits: TransactionQueueLimits) -> Self {
            Self {
                engine,
                session: Session::new(42, limits),
                output: Replies::default(),
            }
        }

        #[track_caller]
        fn run(&mut self, request: &str) -> Vec<u8> {
            assert!(
                matches!(self.handle(request), Handled::Replied),
                "{request:?} 不该挂起"
            );
            self.output.take()
        }

        #[track_caller]
        fn pend(&mut self, request: &str) -> Pending<'engine> {
            let Handled::Pending(pending) = self.handle(request) else {
                panic!("{request:?} 应当挂起")
            };
            assert!(self.output.take().is_empty(), "挂起时不写回复");
            pending
        }

        /// 以 `flag` 轮询一次，单元还没完成。
        #[track_caller]
        fn poll_pending(&self, pending: &mut Pending<'engine>, flag: &Arc<Flag>) {
            let waker = Waker::from(Arc::clone(flag));
            assert!(
                pending
                    .poll_reply(&mut Context::from_waker(&waker), &self.output)
                    .is_pending(),
                "单元还没完成"
            );
        }

        /// 句柄应当已经完成：回复在这次轮询里写入。
        #[track_caller]
        fn finish(&mut self, pending: &mut Pending<'engine>) -> Vec<u8> {
            assert_eq!(
                pending.poll_reply(&mut Context::from_waker(Waker::noop()), &self.output),
                Poll::Ready(Ok(())),
                "单元应当已经完成并回复"
            );
            self.output.take()
        }

        /// 句柄应当已经完成，对端关闭引起的撤销先生效：回复丢弃，什么也不写。
        #[track_caller]
        fn dropped(&mut self, pending: &mut Pending<'engine>) {
            assert_eq!(
                pending.poll_reply(&mut Context::from_waker(Waker::noop()), &self.output),
                Poll::Ready(Err(ReplyDropped)),
                "回复应当已经丢弃"
            );
            assert!(self.output.take().is_empty(), "丢弃的回复不写出");
        }

        #[track_caller]
        fn handle(&mut self, request: &str) -> Handled<'engine> {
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
        let engine = Engine::new();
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
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        assert_eq!(client.run("MSET a 1 b 2"), b"+OK\r\n");
        assert_eq!(client.run("MGET a b"), b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
    }

    #[test]
    fn rpush_reports_the_new_length_and_lpop_drains_in_order() {
        let engine = Engine::new();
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
        let engine = Engine::new();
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
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        client.run("RPUSH list a");
        assert_eq!(
            client.run("BLPOP list 0"),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn hello_reports_protocol_three_and_the_client_id() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        let reply = client.run("HELLO 3");
        assert!(reply.starts_with(b"%7\r\n"), "RESP3 映射");
        assert!(reply.windows(9).any(|w| w == b"$5\r\nproto"));
        assert!(reply.windows(4).any(|w| w == b":3\r\n"));
        assert!(reply.windows(5).any(|w| w == b":42\r\n"), "客户端编号");
    }

    #[test]
    fn exec_with_an_empty_transaction_replies_with_an_empty_array() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        client.run("MULTI");
        assert_eq!(client.run("EXEC"), b"*0\r\n");
    }

    #[test]
    fn transaction_control_commands_bypass_the_queue() {
        let engine = Engine::new();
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
        let engine = Engine::new();
        let mut client = Peer::with_limits(
            &engine,
            TransactionQueueLimits {
                commands: 1,
                ..TransactionQueueLimits::default()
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
    fn every_command_inside_exec_replies_as_it_does_alone() {
        const COMMANDS: [&str; 18] = [
            "SET string value",
            "GET string",
            "GET absent",
            "MSET a 1 b 2",
            "RPUSH list x y z",
            "MGET a string absent list",
            "RPUSH string w",
            "GET list",
            "LPOP list",
            "BLPOP list 0",
            "LPOP list",
            "LPOP list",
            "LPOP string",
            "BLPOP string 0",
            "DEL a b absent",
            "PING",
            "PING message",
            "HELLO 3",
        ];

        let alone_engine = Engine::new();
        let mut alone = Peer::new(&alone_engine);
        let mut expected = format!("*{}\r\n", COMMANDS.len()).into_bytes();
        for request in COMMANDS {
            expected.extend(alone.run(request));
        }

        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        client.run("MULTI");
        for request in COMMANDS {
            assert_eq!(client.run(request), b"+QUEUED\r\n");
        }
        assert_eq!(
            String::from_utf8_lossy(&client.run("EXEC")),
            String::from_utf8_lossy(&expected)
        );
    }

    #[test]
    fn a_hand_off_completes_the_blocked_unit_in_the_same_step() {
        let engine = Engine::new();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);
        let mut blocked = waiter.pend("BLPOP list 0");
        let flag = Arc::new(Flag::default());
        waiter.poll_pending(&mut blocked, &flag);

        assert_eq!(pusher.run("RPUSH list a b"), b":2\r\n");
        assert!(flag.is_set(), "交接在 RPUSH 的同一步完成阻塞的单元");
        assert_eq!(
            waiter.finish(&mut blocked),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
        assert_eq!(pusher.run("LPOP list"), b"$1\r\nb\r\n");
    }

    #[test]
    fn a_transaction_sees_its_own_push_before_blocked_clients_do() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        let mut waiter = Peer::new(&engine);
        let mut blocked = waiter.pend("BLPOP list 0");

        client.run("MULTI");
        client.run("RPUSH list a");
        client.run("LPOP list");
        assert_eq!(
            client.run("EXEC"),
            b"*2\r\n:1\r\n$1\r\na\r\n",
            "事务自己的 LPOP 必须先拿到元素"
        );
        assert!(
            blocked
                .poll_reply(&mut Context::from_waker(Waker::noop()), &waiter.output)
                .is_pending(),
            "元素已被事务取走，阻塞的客户端应当继续等"
        );
    }

    #[test]
    fn a_timeout_replies_null_unless_the_hand_off_came_first() {
        let engine = Engine::new();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);

        let mut timed_out = waiter.pend("BLPOP list 1");
        assert!(timed_out.deadline().is_some());
        timed_out.revoke();
        assert_eq!(waiter.finish(&mut timed_out), b"_\r\n");

        let mut handed_off = waiter.pend("BLPOP list 1");
        pusher.run("RPUSH list a");
        handed_off.revoke();
        assert_eq!(
            waiter.finish(&mut handed_off),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n",
            "交接已经确定了回复，超时不再改写"
        );
    }

    #[test]
    fn a_disconnected_waiter_leaves_the_queue() {
        let engine = Engine::new();
        let mut disconnected = Peer::new(&engine);
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);

        let forever = disconnected.pend("BLPOP list 0");
        assert_eq!(forever.deadline(), None);
        drop(forever);
        let mut blocked = waiter.pend("BLPOP list 0");

        pusher.run("RPUSH list a");
        assert_eq!(
            pusher.run("LPOP list"),
            b"_\r\n",
            "元素交给了还在等的客户端"
        );
        assert_eq!(
            waiter.finish(&mut blocked),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn a_cross_shard_mget_replies_once_both_grants_arrive() {
        let cores = Cores::new(3);
        let (one, two) = (cores.key_on(1, "one"), cores.key_on(2, "two"));
        assert_eq!(
            Peer::new(cores.engine(1)).run(&format!("SET {one} 1")),
            b"+OK\r\n"
        );
        assert_eq!(
            Peer::new(cores.engine(2)).run(&format!("SET {two} 2")),
            b"+OK\r\n"
        );

        let mut client = Peer::new(cores.engine(0));
        let mut pending = client.pend(&format!("MGET {one} {two}"));
        let flag = Arc::new(Flag::default());
        client.poll_pending(&mut pending, &flag);
        cores.deliver(0, 1);
        cores.deliver(0, 2);
        cores.deliver(1, 0);
        assert!(!flag.is_set(), "还差 2 号 shard 的结果");
        client.poll_pending(&mut pending, &flag);
        cores.deliver(2, 0);
        assert!(flag.is_set());
        assert_eq!(client.finish(&mut pending), b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_cross_shard_exec_replies_in_queue_order() {
        let cores = Cores::new(2);
        let (local, remote, list) = (
            cores.key_on(0, "local"),
            cores.key_on(1, "remote"),
            cores.key_on(1, "list"),
        );
        let mut client = Peer::new(cores.engine(0));
        client.run("MULTI");
        for request in [
            format!("SET {local} 1"),
            format!("SET {remote} 2"),
            format!("GET {remote}"),
            format!("GET {local}"),
            format!("RPUSH {list} a b"),
            format!("LPOP {list}"),
            format!("DEL {local} {remote} {list}"),
            "PING".to_owned(),
        ] {
            assert_eq!(client.run(&request), b"+QUEUED\r\n");
        }
        let mut pending = client.pend("EXEC");
        cores.deliver_all();
        assert_eq!(
            String::from_utf8_lossy(&client.finish(&mut pending)),
            "*8\r\n+OK\r\n+OK\r\n$1\r\n2\r\n$1\r\n1\r\n:2\r\n$1\r\na\r\n:3\r\n+PONG\r\n"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_blpop_replies_null_after_its_revocation() {
        let cores = Cores::new(2);
        let list = cores.key_on(1, "list");
        let mut waiter = Peer::new(cores.engine(0));
        let mut blocked = waiter.pend(&format!("BLPOP {list} 1"));
        assert!(blocked.deadline().is_some());
        cores.deliver_all();

        blocked.revoke();
        let flag = Arc::new(Flag::default());
        waiter.poll_pending(&mut blocked, &flag);
        cores.deliver_all();
        assert!(flag.is_set(), "撤销经远端 shard 确认之后单元完成");
        assert_eq!(waiter.finish(&mut blocked), b"_\r\n");
        assert_eq!(
            Peer::new(cores.engine(1)).run(&format!("RPUSH {list} a")),
            b":1\r\n",
            "撤销的等待者已经出队"
        );
        assert!(cores.are_quiescent());
    }

    /// `BLPOP` 从 `key` 弹出 `element` 时的回复。
    fn popped_reply(key: &str, element: &str) -> Vec<u8> {
        format!(
            "*2\r\n${}\r\n{key}\r\n${}\r\n{element}\r\n",
            key.len(),
            element.len()
        )
        .into_bytes()
    }

    #[test]
    fn a_remote_blpop_revoked_by_a_peer_close_replies_the_element_popped_at_grant() {
        let cores = Cores::new(2);
        let list = cores.key_on(1, "list");
        assert_eq!(
            Peer::new(cores.engine(1)).run(&format!("RPUSH {list} a")),
            b":1\r\n"
        );
        let mut client = Peer::new(cores.engine(0));
        let mut blocked = client.pend(&format!("BLPOP {list} 0"));

        blocked.revoke_for_peer_close();
        cores.deliver_all();
        assert_eq!(
            client.finish(&mut blocked),
            popped_reply(&list, "a"),
            "授予时弹出的元素照常回复，与键在本核时一样"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_blpop_revoked_by_a_peer_close_drops_its_reply_once_the_revocation_takes_effect() {
        let cores = Cores::new(2);
        for shard in [0, 1] {
            let list = cores.key_on(shard, "list");
            let mut client = Peer::new(cores.engine(0));
            let mut blocked = client.pend(&format!("BLPOP {list} 0"));
            cores.deliver_all();

            blocked.revoke_for_peer_close();
            cores.deliver_all();
            client.dropped(&mut blocked);
            let mut pusher = Peer::new(cores.engine(shard));
            assert_eq!(pusher.run(&format!("RPUSH {list} a")), b":1\r\n");
            assert_eq!(
                pusher.run(&format!("LPOP {list}")),
                b"$1\r\na\r\n",
                "撤销的等待者已经出队，元素留在列表里"
            );
            assert!(cores.are_quiescent());
        }
    }

    #[test]
    fn the_first_revocation_decides_the_reply_once_it_takes_effect() {
        let cores = Cores::new(2);
        for shard in [0, 1] {
            let list = cores.key_on(shard, "list");
            let mut client = Peer::new(cores.engine(0));

            let mut expired = client.pend(&format!("BLPOP {list} 1"));
            cores.deliver_all();
            expired.revoke();
            expired.revoke_for_peer_close();
            cores.deliver_all();
            assert_eq!(
                client.finish(&mut expired),
                b"_\r\n",
                "期限先撤销了等待，回复 null，与键在本核时一样"
            );

            let mut closed = client.pend(&format!("BLPOP {list} 1"));
            cores.deliver_all();
            closed.revoke_for_peer_close();
            closed.revoke();
            cores.deliver_all();
            client.dropped(&mut closed);
            assert!(
                cores.are_quiescent(),
                "此后的期限不再撤销，没有残留的消息与条目"
            );
        }
    }

    #[test]
    fn a_remote_blpop_revoked_by_a_peer_close_replies_an_element_handed_off_first() {
        let cores = Cores::new(2);
        let list = cores.key_on(1, "list");
        let mut client = Peer::new(cores.engine(0));
        let mut blocked = client.pend(&format!("BLPOP {list} 0"));
        cores.deliver_all();

        blocked.revoke_for_peer_close();
        assert_eq!(
            Peer::new(cores.engine(1)).run(&format!("RPUSH {list} a")),
            b":1\r\n"
        );
        cores.deliver_all();
        assert_eq!(
            client.finish(&mut blocked),
            popped_reply(&list, "a"),
            "交接先于撤销生效，元素照常回复，不随对端关闭丢失"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_blpop_revoked_by_its_deadline_replies_an_element_handed_off_first() {
        let cores = Cores::new(2);
        let list = cores.key_on(1, "list");
        let mut client = Peer::new(cores.engine(0));
        let mut blocked = client.pend(&format!("BLPOP {list} 1"));
        cores.deliver_all();

        blocked.revoke();
        assert_eq!(
            Peer::new(cores.engine(1)).run(&format!("RPUSH {list} a")),
            b":1\r\n"
        );
        blocked.revoke_for_peer_close();
        cores.deliver_all();
        assert_eq!(
            client.finish(&mut blocked),
            popped_reply(&list, "a"),
            "交接先于期限的撤销生效，回复元素，此后的对端关闭不改写结局"
        );
        assert!(cores.are_quiescent());
    }
}
