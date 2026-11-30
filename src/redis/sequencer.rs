//! 一条连接的请求序列：帧按到达的次序处理，单元没有当场完成时停下等它完成，其间到达的输入只
//! 暂存，完成之后接着处理。所以每条连接至多一个挂起的单元，回复的次序就是请求的次序。
//!
//! 挂起的阻塞弹出因期限到达或对端关闭写方向而取消等待，只有第一次取消算数，回复见
//! [`PendingReply`]。对端关闭写方向之后不再有新的输入，此后挂起的单元一挂起就不再等别的连接。
//! 回复丢弃时读取随之结束，暂存的请求不再处理。
//!
//! 与传输无关：什么时候接收、按哪个时钟算期限、怎样停驻与唤醒，由持有它的读取任务或模拟器
//! 决定；这里只持有一条连接的协议状态，并做状态转移。

use std::ops::ControlFlow;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use super::command::BlockingTimeout;
use super::dispatch::{Handled, handle_request};
use super::pending::{Cancellation, PendingReply, ReplyFate};
use super::session::{Session, TransactionQueueLimits};
use super::sink::ReplySink;
use super::stats::ProtocolStats;
use super::wire::{AssemblyError, RequestAssembler};
use crate::engine::Engine;

/// 一条连接的请求序列，协议见模块文档。
pub(crate) struct Sequencer<'engine> {
    engine: &'engine Engine,
    stats: Rc<ProtocolStats>,
    session: Session,
    assembler: RequestAssembler,
    /// 挂起的单元：它完成之前不处理后续的帧。
    pending: Option<PendingReply<'engine>>,
    /// 对端已经关闭写方向：此后不再有新的输入，挂起的单元不再等别的连接。
    half_closed: bool,
}

/// 一次 [`Sequencer::feed`] 停下的缘由。
#[derive(Debug, PartialEq, Eq)]
#[must_use = "停下的缘由决定接下来等什么"]
pub(crate) enum Processed<P> {
    /// 输入用完，没有挂起的单元：等对端的下一批字节。
    Exhausted,
    /// 最后处理的一帧的单元没有当场完成：等它完成（[`Sequencer::poll_reply`]），其间到达的
    /// 输入暂存（[`Sequencer::stash`]）。
    Awaiting,
    /// `pace` 在一帧回复之后要求停下：剩余的输入留到下一次 `feed`。
    Paused(P),
}

/// 装配器在一帧之后停下的缘由。
enum Stop<'engine, P> {
    Paused(P),
    Awaiting(PendingReply<'engine>),
}

impl<'engine> Sequencer<'engine> {
    pub(crate) fn new(
        engine: &'engine Engine,
        stats: Rc<ProtocolStats>,
        client_id: u64,
        transaction_queue: TransactionQueueLimits,
        unprocessed_input_limit: usize,
    ) -> Self {
        Self {
            engine,
            stats,
            session: Session::new(client_id, transaction_queue),
            assembler: RequestAssembler::new(unprocessed_input_limit),
            pending: None,
            half_closed: false,
        }
    }

    /// 处理此前暂存的输入与 `input` 里的帧，直到输入用完、单元挂起，或者 `pace` 要求停下。每帧
    /// 当场回复之后问一次 `pace`，挂起的帧不经过它。对端已经关闭写方向时，挂起的单元随即不再等
    /// 别的连接。只在没有挂起的单元时调用：单元完成之前处理后续的帧会让回复乱序。
    pub(crate) fn feed<P>(
        &mut self,
        input: &[u8],
        sink: &impl ReplySink,
        mut pace: impl FnMut() -> ControlFlow<P>,
    ) -> Result<Processed<P>, AssemblyError> {
        assert!(
            self.pending.is_none(),
            "单元完成之前不处理后续的帧，否则回复乱序"
        );
        let Self {
            engine,
            stats,
            session,
            assembler,
            ..
        } = self;
        let engine: &'engine Engine = engine;
        let flow = assembler
            .feed(input, |frame| {
                match handle_request(&frame, session, engine, stats, sink) {
                    Handled::Replied => pace().map_break(Stop::Paused),
                    Handled::Awaiting(pending) => ControlFlow::Break(Stop::Awaiting(pending)),
                }
            })
            .inspect_err(|_| stats.record_rejected())?;
        Ok(match flow {
            ControlFlow::Continue(()) => Processed::Exhausted,
            ControlFlow::Break(Stop::Paused(pause)) => Processed::Paused(pause),
            ControlFlow::Break(Stop::Awaiting(mut pending)) => {
                if self.half_closed {
                    // 生来就取消的等待经 `wait_timeout` 为 `None` 可见，不另行报告。
                    let _ = pending.cancel_for_peer_close();
                }
                self.pending = Some(pending);
                Processed::Awaiting
            }
        })
    }

    /// 单元挂起期间到达的输入：暂存，单元完成之后由 [`Self::feed`] 接着处理。
    pub(crate) fn stash(&mut self, input: &[u8]) -> Result<(), AssemblyError> {
        self.assembler
            .stash(input)
            .inspect_err(|_| self.stats.record_rejected())
    }

    /// 轮询挂起的单元：完成时回复已按请求的次序写进 `sink`，或者丢弃。回复丢弃时读取随之结束，
    /// 此后不再 `feed`：暂存的请求不再处理，也就没有回复。
    pub(crate) fn poll_reply(
        &mut self,
        context: &mut Context<'_>,
        sink: &impl ReplySink,
    ) -> Poll<ReplyFate> {
        let pending = self.pending.as_mut().expect("轮询的是挂起的单元");
        let fate = ready!(pending.poll_reply(context, &self.stats, sink));
        self.pending = None;
        Poll::Ready(fate)
    }

    /// 期限到达：取消挂起的阻塞弹出的等待。回复仍在句柄完成时定下，调用方随即再轮询。
    pub(crate) fn expire(&mut self) -> Cancellation {
        self.pending.as_mut().expect("到期的是挂起的单元").expire()
    }

    /// 对端关闭了写方向：此后不再有新的输入；挂起的单元不再等别的连接，阻塞弹出随之取消等待，
    /// 调用方随即再轮询。
    pub(crate) fn half_close(&mut self) -> Cancellation {
        self.half_closed = true;
        self.pending
            .as_mut()
            .map_or(Cancellation::Ignored, PendingReply::cancel_for_peer_close)
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub(crate) fn is_half_closed(&self) -> bool {
        self.half_closed
    }

    /// 挂起的单元在等别的连接，可能一直等下去：阻塞弹出入队了等待者。
    pub(crate) fn waits_for_other_connections(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(PendingReply::waits_for_other_connections)
    }

    /// 挂起的阻塞弹出还没取消的等待的超时，期限由调用方按自己的时钟算出；没有这样的等待时为
    /// `None`。
    pub(crate) fn wait_timeout(&self) -> Option<BlockingTimeout> {
        self.pending.as_ref()?.wait_timeout()
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::ops::ControlFlow;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    use super::{Processed, ProtocolStats, Sequencer};
    use crate::engine::testing::{Cores, push};
    use crate::engine::{Engine, key_on};
    use crate::redis::testing::Replies;
    use crate::redis::wire::encode_request;
    use crate::redis::{BlockingTimeout, Cancellation, ReplyFate, TransactionQueueLimits};

    /// 一条连接的序列器与它收到的回复。
    struct Client<'engine> {
        stats: Rc<ProtocolStats>,
        sequencer: Sequencer<'engine>,
        output: Replies,
    }

    impl<'engine> Client<'engine> {
        fn new(engine: &'engine Engine) -> Self {
            let stats = Rc::new(ProtocolStats::new());
            Self {
                sequencer: Sequencer::new(
                    engine,
                    Rc::clone(&stats),
                    1,
                    TransactionQueueLimits::default(),
                    1 << 20,
                ),
                stats,
                output: Replies::default(),
            }
        }

        /// 处理 `requests` 连同暂存的输入，每帧回复之后都接着处理。
        fn feed(&mut self, requests: &[&str]) -> Processed<Infallible> {
            self.sequencer
                .feed(&wire(requests), &self.output, || ControlFlow::Continue(()))
                .unwrap()
        }

        fn poll(&mut self) -> Poll<ReplyFate> {
            self.sequencer
                .poll_reply(&mut Context::from_waker(Waker::noop()), &self.output)
        }
    }

    /// 依次编码成请求帧，每条请求的参数以空格分隔。
    fn wire(requests: &[&str]) -> Vec<u8> {
        let mut wire = Vec::new();
        for request in requests {
            encode_request(&mut wire, &request.split(' ').collect::<Vec<_>>());
        }
        wire
    }

    #[test]
    fn a_pending_unit_stops_processing_until_it_replies() {
        let engine = Engine::new();
        let mut client = Client::new(&engine);
        let mut paced = 0;
        let processed = client
            .sequencer
            .feed(&wire(&["BLPOP list 0", "PING"]), &client.output, || {
                paced += 1;
                ControlFlow::<Infallible>::Continue(())
            })
            .unwrap();
        assert_eq!(processed, Processed::Awaiting);
        assert_eq!(paced, 0, "挂起的帧不经过 pace");
        assert!(
            client.output.take().is_empty(),
            "挂起时不写回复，之后的帧也不处理"
        );
        assert!(
            client.sequencer.waits_for_other_connections(),
            "空列表上的阻塞弹出入队了等待者"
        );
        assert_eq!(
            client.sequencer.wait_timeout(),
            Some(BlockingTimeout::Forever)
        );

        push(&engine, b"list", &[b"a"]);
        assert_eq!(client.poll(), Poll::Ready(ReplyFate::Replied));
        assert!(!client.sequencer.has_pending());
        assert_eq!(client.feed(&[]), Processed::Exhausted);
        assert_eq!(
            client.output.take(),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n+PONG\r\n",
            "挂起的单元之后的帧在它回复之后处理，回复按请求的次序"
        );
    }

    #[test]
    fn input_stashed_while_pending_is_processed_after_completion() {
        let engine = Engine::new();
        let mut client = Client::new(&engine);
        assert_eq!(client.feed(&["BLPOP list 0"]), Processed::Awaiting);
        client
            .sequencer
            .stash(&wire(&["PING", "LPOP list"]))
            .unwrap();
        assert_eq!(client.poll(), Poll::Pending);

        push(&engine, b"list", &[b"a", b"b"]);
        assert_eq!(client.poll(), Poll::Ready(ReplyFate::Replied));
        assert_eq!(client.feed(&[]), Processed::Exhausted);
        assert_eq!(
            client.output.take(),
            b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n+PONG\r\n$1\r\nb\r\n"
        );
    }

    #[test]
    fn pace_pauses_between_replied_frames() {
        let engine = Engine::new();
        let mut client = Client::new(&engine);
        let mut replied = 0;
        let processed = client
            .sequencer
            .feed(&wire(&["PING", "PING", "PING"]), &client.output, || {
                replied += 1;
                if replied == 2 {
                    ControlFlow::Break("paused")
                } else {
                    ControlFlow::Continue(())
                }
            })
            .unwrap();
        assert_eq!(processed, Processed::Paused("paused"));
        assert_eq!(
            client.output.take(),
            b"+PONG\r\n+PONG\r\n",
            "停下之后的帧留到下一次"
        );
        assert_eq!(client.feed(&[]), Processed::Exhausted);
        assert_eq!(client.output.take(), b"+PONG\r\n");
    }

    #[test]
    fn a_unit_pending_after_half_close_is_cancelled_at_once() {
        let cores = Cores::new(2);
        let (remote, list) = (
            key_on(cores.count(), 1, "remote"),
            key_on(cores.count(), 0, "list"),
        );
        let mut client = Client::new(cores.engine(0));
        assert_eq!(
            client.feed(&[format!("GET {remote}").as_str()]),
            Processed::Awaiting
        );
        client
            .sequencer
            .stash(&wire(&[format!("BLPOP {list} 0").as_str(), "PING"]))
            .unwrap();
        assert_eq!(
            client.sequencer.half_close(),
            Cancellation::Ignored,
            "远端的读不等别的连接，不受对端关闭影响"
        );
        cores.deliver_all();
        assert_eq!(client.poll(), Poll::Ready(ReplyFate::Replied));
        assert_eq!(client.output.take(), b"_\r\n");

        assert_eq!(client.feed(&[]), Processed::Awaiting);
        assert_eq!(
            client.sequencer.wait_timeout(),
            None,
            "对端已经关闭写方向，阻塞弹出一挂起就取消了等待"
        );
        assert_eq!(client.poll(), Poll::Ready(ReplyFate::Dropped));
        assert!(
            client.output.take().is_empty(),
            "取消先生效，回复丢弃，此后的请求不再处理"
        );
        assert!(cores.are_quiescent(), "取消的等待者已经出队");
    }

    #[test]
    fn the_first_cancellation_wins() {
        let engine = Engine::new();

        let mut expired = Client::new(&engine);
        assert_eq!(expired.feed(&["BLPOP list 1"]), Processed::Awaiting);
        assert!(matches!(
            expired.sequencer.wait_timeout(),
            Some(BlockingTimeout::After(_))
        ));
        assert_eq!(expired.sequencer.expire(), Cancellation::Issued);
        assert_eq!(
            expired.sequencer.wait_timeout(),
            None,
            "取消之后不再有待执行的期限"
        );
        assert_eq!(expired.sequencer.half_close(), Cancellation::Ignored);
        assert!(expired.sequencer.is_half_closed());
        assert_eq!(expired.poll(), Poll::Ready(ReplyFate::Replied));
        assert_eq!(
            expired.output.take(),
            b"_\r\n",
            "期限先取消了等待，回复 null"
        );

        let mut closed = Client::new(&engine);
        assert_eq!(closed.feed(&["BLPOP list 1"]), Processed::Awaiting);
        assert_eq!(closed.sequencer.half_close(), Cancellation::Issued);
        assert_eq!(closed.sequencer.expire(), Cancellation::Ignored);
        assert_eq!(closed.poll(), Poll::Ready(ReplyFate::Dropped));
        assert!(
            closed.output.take().is_empty(),
            "对端关闭先取消了等待，回复丢弃"
        );
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_remote_blocking_pop_that_pops_first_replies_to_a_half_closed_peer() {
        let cores = Cores::new(2);
        let list = key_on(cores.count(), 1, "list");
        push(cores.engine(1), list.as_bytes(), &[b"x"]);
        let mut client = Client::new(cores.engine(0));
        assert_eq!(
            client.feed(&[format!("BLPOP {list} 0").as_str(), "PING"]),
            Processed::Awaiting
        );
        assert_eq!(
            client.sequencer.half_close(),
            Cancellation::Issued,
            "还没取消过的阻塞弹出随对端关闭取消等待"
        );

        cores.deliver_all();
        assert_eq!(client.poll(), Poll::Ready(ReplyFate::Replied));
        assert_eq!(client.feed(&[]), Processed::Exhausted);
        assert_eq!(
            String::from_utf8_lossy(&client.output.take()),
            format!("*2\r\n${}\r\n{list}\r\n$1\r\nx\r\n+PONG\r\n", list.len()),
            "shard 上的弹出先于取消，元素照常回复，之后的请求照常处理"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn framing_rejections_in_feed_and_stash_increment_rejected_commands() {
        let engine = Engine::new();
        let mut client = Client::new(&engine);
        assert!(
            client
                .sequencer
                .feed(b"invalid\r\n", &client.output, || {
                    ControlFlow::<()>::Continue(())
                })
                .is_err()
        );
        assert_eq!(client.stats.snapshot().rejected_commands, 1);

        let stats = Rc::new(ProtocolStats::new());
        let mut small = Sequencer::new(
            &engine,
            Rc::clone(&stats),
            1,
            TransactionQueueLimits::default(),
            32,
        );
        let output = Replies::default();
        assert_eq!(
            small
                .feed(&wire(&["BLPOP l 0"]), &output, || {
                    ControlFlow::<()>::Continue(())
                })
                .unwrap(),
            Processed::Awaiting
        );
        assert!(small.stash(&[b'x'; 64]).is_err());
        assert_eq!(stats.snapshot().rejected_commands, 1);
    }

    #[test]
    #[should_panic(expected = "单元完成之前不处理后续的帧")]
    fn feeding_while_a_unit_is_pending_panics() {
        let engine = Engine::new();
        let mut client = Client::new(&engine);
        assert_eq!(client.feed(&["BLPOP list 0"]), Processed::Awaiting);
        _ = client.feed(&["PING"]);
    }
}
