//! 一帧请求的处理：解析之后事务打开时交给会话排队，否则按 [`plan`] 执行；当场完成的写回复，
//! 没有当场完成的交回挂起的回复。

use super::command::{
    BorrowedCommand, CommandName, OwnedCommand, Request, TransactionControl, parse_request,
};
use super::pending::PendingReply;
use super::reply::{write_blocking_pop, write_engine_free, write_outcomes};
use super::session::{Enqueued, Session, TransactionError};
use super::sink::{ReplySink, write_error};
use super::stats::ProtocolStats;
use super::translate::{Plan, UnitReply, plan, unit_for_transaction};
use super::wire::{ErrorReply, RequestFrame};
use crate::engine::{Engine, Submitted};

#[must_use = "等待中的回复要等它写入，否则回复丢失"]
pub(super) enum Handled<'engine> {
    Replied,
    /// 单元没有当场完成：序列器在帧处理之外等它完成，其间不处理该连接的后续请求，否则回复
    /// 乱序。
    Awaiting(PendingReply<'engine>),
}

/// 处理一帧请求：当场完成时回复已经写进 `sink`，否则交回挂起的回复。
pub(super) fn handle_request<'engine>(
    frame: &RequestFrame<'_>,
    session: &mut Session,
    engine: &'engine Engine,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    let command = match parse_request(frame.name(), frame.arguments()) {
        Ok(Request::Transaction(control)) => {
            return control_transaction(control, session, engine, stats, sink);
        }
        Ok(Request::Command(command)) => command,
        Err(error) => return reject(session, stats, sink, &error),
    };

    match session.enqueue(command) {
        Enqueued::NoTransaction => {
            stats.record_command(command.name());
            run(&command, session.client_id(), engine, stats, sink)
        }
        Enqueued::Queued => {
            sink.reply(|encoder| encoder.simple_string("QUEUED"));
            Handled::Replied
        }
        Enqueued::Rejected(error) => reject(session, stats, sink, &error),
    }
}

fn run<'engine>(
    command: &BorrowedCommand<'_>,
    client_id: u64,
    engine: &'engine Engine,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    match plan(command, client_id) {
        Plan::EngineFree(reply) => {
            sink.reply(|encoder| write_engine_free(encoder, &reply));
            Handled::Replied
        }

        Plan::Unit(unit, reply) => reply_or_pend(engine.submit(unit), reply, stats, sink),

        Plan::BlockingPop { key, timeout } => match engine.pop_front_or_wait(key) {
            Submitted::Ready(mut outcomes) => {
                sink.reply(|encoder| write_blocking_pop(encoder, key, outcomes.popped(), stats));
                Handled::Replied
            }
            Submitted::Pending(handle) => {
                Handled::Awaiting(PendingReply::blocking_pop(handle, key, timeout))
            }
        },
    }
}

fn control_transaction<'engine>(
    control: TransactionControl,
    session: &mut Session,
    engine: &'engine Engine,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    match control {
        TransactionControl::Begin => {
            write_ok_or_error(sink, stats, CommandName::BeginTransaction, session.multi());
        }
        TransactionControl::Discard => {
            write_ok_or_error(
                sink,
                stats,
                CommandName::DiscardTransaction,
                session.discard(),
            );
        }
        TransactionControl::Commit => match session.exec() {
            Ok(queued) => {
                stats.record_command(CommandName::CommitTransaction);
                return exec_queued(&queued, session.client_id(), engine, stats, sink);
            }
            Err(error) => {
                stats.record_rejected();
                write_error(sink, &error);
            }
        },
    }
    Handled::Replied
}

fn exec_queued<'engine>(
    queued: &[OwnedCommand],
    client_id: u64,
    engine: &'engine Engine,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    for command in queued {
        stats.record_command(command.name());
    }
    let (unit, reply) = unit_for_transaction(queued, client_id);
    reply_or_pend(engine.submit(unit), reply, stats, sink)
}

/// 单元当场完成时立即写回复，否则连同回复的形状交给调用方等待。
// 内联进调用方，提交的结果就地取用，不必整体搬进另一个栈帧。
#[inline(always)]
fn reply_or_pend<'engine>(
    submitted: Submitted<'engine, '_>,
    reply: UnitReply,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
) -> Handled<'engine> {
    match submitted {
        Submitted::Ready(mut outcomes) => {
            sink.reply(|encoder| write_outcomes(encoder, &reply, &mut outcomes, stats));
            Handled::Replied
        }
        Submitted::Pending(handle) => Handled::Awaiting(PendingReply::outcomes(handle, reply)),
    }
}

fn reject<'engine>(
    session: &mut Session,
    stats: &ProtocolStats,
    sink: &impl ReplySink,
    error: &impl ErrorReply,
) -> Handled<'engine> {
    stats.record_rejected();
    write_error(sink, error);
    session.command_rejected();
    Handled::Replied
}

fn write_ok_or_error(
    sink: &impl ReplySink,
    stats: &ProtocolStats,
    command: CommandName,
    result: Result<(), TransactionError>,
) {
    match result {
        Ok(()) => {
            stats.record_command(command);
            sink.reply(|encoder| encoder.simple_string("OK"));
        }
        Err(error) => {
            stats.record_rejected();
            write_error(sink, &error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;
    use std::task::{Context, Poll, Waker};

    use super::{CommandName, Handled, PendingReply, ProtocolStats, Session, handle_request};
    use crate::engine::testing::Cores;
    use crate::engine::{Engine, key_on};
    use crate::redis::testing::Replies;
    use crate::redis::wire::{RequestAssembler, encode_request};
    use crate::redis::{BlockingTimeout, Cancellation, ReplyFate, TransactionQueueLimits};

    struct Peer<'engine> {
        engine: &'engine Engine,
        stats: ProtocolStats,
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
                stats: ProtocolStats::new(),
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
        fn pend(&mut self, request: &str) -> PendingReply<'engine> {
            let Handled::Awaiting(pending) = self.handle(request) else {
                panic!("{request:?} 应当挂起")
            };
            assert!(self.output.take().is_empty(), "挂起时不写回复");
            pending
        }

        /// 句柄应当已经完成：回复在这次轮询里写入。
        #[track_caller]
        fn replied(&mut self, pending: &mut PendingReply<'engine>) -> Vec<u8> {
            assert_eq!(
                pending.poll_reply(
                    &mut Context::from_waker(Waker::noop()),
                    &self.stats,
                    &self.output
                ),
                Poll::Ready(ReplyFate::Replied),
                "单元应当已经完成并回复"
            );
            self.output.take()
        }

        /// 句柄应当已经完成，对端关闭引起的取消先生效：回复丢弃，什么也不写。
        #[track_caller]
        fn dropped(&mut self, pending: &mut PendingReply<'engine>) {
            assert_eq!(
                pending.poll_reply(
                    &mut Context::from_waker(Waker::noop()),
                    &self.stats,
                    &self.output
                ),
                Poll::Ready(ReplyFate::Dropped),
                "回复应当已经丢弃"
            );
            assert!(self.output.take().is_empty(), "丢弃的回复不写出");
        }

        #[track_caller]
        fn handle(&mut self, request: &str) -> Handled<'engine> {
            let words: Vec<&str> = request.split(' ').collect();
            let mut wire = Vec::new();
            encode_request(&mut wire, &words);

            let flow = RequestAssembler::new(wire.len())
                .feed(&wire, |frame| {
                    ControlFlow::Break(handle_request(
                        &frame,
                        &mut self.session,
                        self.engine,
                        &self.stats,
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
        let has_entry = |entry: &[u8]| reply.windows(entry.len()).any(|w| w == entry);
        assert!(has_entry(b"$5\r\nproto\r\n:3\r\n"), "协议版本");
        assert!(has_entry(b"$2\r\nid\r\n:42\r\n"), "客户端编号");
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
    fn a_command_beyond_the_queued_byte_limit_aborts_the_transaction() {
        let engine = Engine::new();
        let mut client = Peer::with_limits(
            &engine,
            TransactionQueueLimits {
                bytes: 8,
                ..TransactionQueueLimits::default()
            },
        );
        client.run("MULTI");
        assert_eq!(
            client.run("SET key a-long-enough-value"),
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
    fn a_handoff_replies_the_element_to_the_blocked_client() {
        let engine = Engine::new();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);
        let mut blocked = waiter.pend("BLPOP list 0");

        assert_eq!(pusher.run("RPUSH list a b"), b":2\r\n");
        assert_eq!(
            waiter.replied(&mut blocked),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
        );
        assert_eq!(pusher.run("LPOP list"), b"$1\r\nb\r\n");
    }

    #[test]
    fn a_timeout_replies_null_unless_the_handoff_came_first() {
        let engine = Engine::new();
        let mut waiter = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);

        let mut timed_out = waiter.pend("BLPOP list 1");
        assert!(matches!(
            timed_out.wait_timeout(),
            Some(BlockingTimeout::After(_))
        ));
        assert_eq!(timed_out.expire(), Cancellation::Issued);
        assert_eq!(waiter.replied(&mut timed_out), b"_\r\n");

        let mut handed_off = waiter.pend("BLPOP list 1");
        pusher.run("RPUSH list a");
        assert_eq!(handed_off.expire(), Cancellation::Issued);
        assert_eq!(
            waiter.replied(&mut handed_off),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n",
            "交接已经确定了回复，超时不再改写"
        );
    }

    #[test]
    fn a_pending_mget_replies_when_its_handle_completes() {
        let cores = Cores::new(3);
        let (one, two) = (
            key_on(cores.count(), 1, "one"),
            key_on(cores.count(), 2, "two"),
        );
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
        cores.deliver_all();
        assert_eq!(
            client.replied(&mut pending),
            b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n"
        );
    }

    #[test]
    fn a_cross_shard_exec_replies_in_queue_order() {
        let cores = Cores::new(2);
        let (local, remote, list) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
            key_on(cores.count(), 1, "list"),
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
            String::from_utf8_lossy(&client.replied(&mut pending)),
            "*8\r\n+OK\r\n+OK\r\n$1\r\n2\r\n$1\r\n1\r\n:2\r\n$1\r\na\r\n:3\r\n+PONG\r\n"
        );
    }

    #[test]
    fn a_blpop_cancelled_by_a_peer_close_drops_its_reply_once_the_cancellation_takes_effect() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        let mut blocked = client.pend("BLPOP list 0");

        assert_eq!(blocked.cancel_for_peer_close(), Cancellation::Issued);
        client.dropped(&mut blocked);
        let mut pusher = Peer::new(&engine);
        assert_eq!(pusher.run("RPUSH list a"), b":1\r\n");
        assert_eq!(
            pusher.run("LPOP list"),
            b"$1\r\na\r\n",
            "取消的等待者已经出队，元素留在列表里"
        );
    }

    #[test]
    fn a_peer_close_after_a_handoff_still_replies_the_element() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);
        let mut pusher = Peer::new(&engine);
        let mut blocked = client.pend("BLPOP list 0");
        assert_eq!(blocked.wait_timeout(), Some(BlockingTimeout::Forever));

        assert_eq!(pusher.run("RPUSH list a"), b":1\r\n");
        assert_eq!(blocked.cancel_for_peer_close(), Cancellation::Issued);
        assert_eq!(
            client.replied(&mut blocked),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n",
            "交接已经先于取消生效，元素照常回复，不随对端关闭丢失"
        );
    }

    #[test]
    fn protocol_stats_count_executed_commands_rejections_and_wrongtype_only_when_replied() {
        let engine = Engine::new();
        let mut client = Peer::new(&engine);

        client.run("SET s 1");
        client.run("GET s");
        // 排入后放弃的事务不计入子命令执行。
        client.run("MULTI");
        client.run("SET s 2");
        client.run("DISCARD");

        // 提交的事务计入 EXEC 与其中的子命令；MGET 对类型不符回 null，不计入 WRONGTYPE。
        client.run("MULTI");
        client.run("RPUSH list a");
        client.run("MGET s list");
        client.run("GET list");
        client.run("EXEC");

        // 未知命令与非法事务控制都计入拒绝。
        let _ = client.run("NOPE");
        let _ = client.run("EXEC");

        let snapshot = client.stats.snapshot();
        assert_eq!(snapshot.commands[CommandName::Set.index()], 1);
        assert_eq!(snapshot.commands[CommandName::Get.index()], 2);
        assert_eq!(snapshot.commands[CommandName::PushBack.index()], 1);
        assert_eq!(snapshot.commands[CommandName::GetMany.index()], 1);
        assert_eq!(snapshot.commands[CommandName::BeginTransaction.index()], 2);
        assert_eq!(
            snapshot.commands[CommandName::DiscardTransaction.index()],
            1
        );
        assert_eq!(snapshot.commands[CommandName::CommitTransaction.index()], 1);
        assert_eq!(snapshot.rejected_commands, 2);
        assert_eq!(snapshot.wrongtype_errors, 1);
    }
}
