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
pub struct Sequencer<'engine> {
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
pub enum Processed<P> {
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
    pub fn new(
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
    pub fn feed<P>(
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
    pub fn stash(&mut self, input: &[u8]) -> Result<(), AssemblyError> {
        self.assembler
            .stash(input)
            .inspect_err(|_| self.stats.record_rejected())
    }

    /// 轮询挂起的单元：完成时回复已按请求的次序写进 `sink`，或者丢弃。回复丢弃时读取随之结束，
    /// 此后不再 `feed`：暂存的请求不再处理，也就没有回复。
    pub fn poll_reply(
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
    pub fn expire(&mut self) -> Cancellation {
        self.pending.as_mut().expect("到期的是挂起的单元").expire()
    }

    /// 对端关闭了写方向：此后不再有新的输入；挂起的单元不再等别的连接，阻塞弹出随之取消等待，
    /// 调用方随即再轮询。
    pub fn half_close(&mut self) -> Cancellation {
        self.half_closed = true;
        self.pending
            .as_mut()
            .map_or(Cancellation::Ignored, PendingReply::cancel_for_peer_close)
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub fn is_half_closed(&self) -> bool {
        self.half_closed
    }

    /// 挂起的单元在等别的连接，可能一直等下去：阻塞弹出入队了等待者。
    pub fn waits_for_other_connections(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(PendingReply::waits_for_other_connections)
    }

    /// 挂起的阻塞弹出还没取消的等待的超时，期限由调用方按自己的时钟算出；没有这样的等待时为
    /// `None`。
    pub fn wait_timeout(&self) -> Option<BlockingTimeout> {
        self.pending.as_ref()?.wait_timeout()
    }
}
