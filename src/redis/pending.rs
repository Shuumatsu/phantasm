//! 没有当场完成的单元：句柄完成时按回复形状写回复。阻塞弹出的哪一次取消算数，只由这里判定。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::Bytes;

use super::command::BlockingTimeout;
use super::reply::{write_blocking_pop, write_outcomes};
use super::sink::ReplySink;
use super::stats::ProtocolStats;
use super::translate::UnitReply;
use crate::engine::Handle;

/// 挂起的回复。析构即放弃回复：阻塞弹出随之取消等待，其余结果丢弃。
///
/// 阻塞弹出的等待因期限到达或对端关闭写方向而取消，只有第一次取消算数。回复在句柄完成时按结果
/// 定下：取消先生效时，期限引起的回复 null，对端关闭引起的丢弃回复；shard 上的弹出或交接先于
/// 取消时，回复弹出的元素（弹出时键不是列表则是类型错误），与取消的缘由无关。
#[must_use = "析构即放弃单元的回复"]
pub(super) struct PendingReply<'engine> {
    handle: Handle<'engine>,
    awaiting: Awaiting,
}

enum Awaiting {
    /// 阻塞弹出：列表为空时等别的连接追加元素，期限到达或对端关闭写方向时取消等待。弹出的元素
    /// 随键回复。
    BlockingPop {
        key: Bytes,
        timeout: BlockingTimeout,
        /// 第一次取消的缘由，决定取消先生效时的回复。
        cancelled: Option<CancelCause>,
    },
    /// 其余单元不等别的连接，结果总会到齐。
    Outcomes { reply: UnitReply },
}

enum CancelCause {
    /// 期限到达：取消先生效时回复 null。
    Expired,
    /// 对端关闭写方向：取消先生效时丢弃回复。
    PeerClosed,
}

/// 一次取消的去向。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "这次取消算不算数只由它报告"]
pub(crate) enum Cancellation {
    /// 阻塞弹出的第一次取消：交给句柄取消等待。
    Issued,
    /// 什么也不做：没有还没取消过的阻塞弹出等待。
    Ignored,
}

/// 句柄完成时回复的去向。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyFate {
    /// 回复已写入 sink。
    Replied,
    /// 对端关闭写方向引起的取消先生效：回复丢弃。
    Dropped,
}

impl<'engine> PendingReply<'engine> {
    pub(super) fn blocking_pop(
        handle: Handle<'engine>,
        key: &[u8],
        timeout: BlockingTimeout,
    ) -> Self {
        Self {
            handle,
            awaiting: Awaiting::BlockingPop {
                key: Bytes::copy_from_slice(key),
                timeout,
                cancelled: None,
            },
        }
    }

    pub(super) fn outcomes(handle: Handle<'engine>, reply: UnitReply) -> Self {
        Self {
            handle,
            awaiting: Awaiting::Outcomes { reply },
        }
    }

    /// 单元在等别的连接，可能一直等下去：阻塞弹出入队了等待者。其余单元的结果总会到齐。
    pub(super) fn waits_for_other_connections(&self) -> bool {
        matches!(self.awaiting, Awaiting::BlockingPop { .. }) && self.handle.is_waiter()
    }

    /// 还没取消的阻塞弹出等待的超时；等待取消之后，以及其余单元，没有。期限由调用方按自己的
    /// 时钟从超时算出。
    pub(super) fn wait_timeout(&self) -> Option<BlockingTimeout> {
        match self.awaiting {
            Awaiting::BlockingPop {
                timeout,
                cancelled: None,
                ..
            } => Some(timeout),
            Awaiting::BlockingPop { .. } | Awaiting::Outcomes { .. } => None,
        }
    }

    /// 期限已到：取消阻塞弹出的等待，回复见 [`PendingReply`]。调用方随后再轮询
    /// [`Self::poll_reply`] 写入回复。
    pub(super) fn expire(&mut self) -> Cancellation {
        self.cancel_for(CancelCause::Expired)
    }

    /// 对端关闭了写方向，不再等别的连接：阻塞弹出随之取消等待，回复见 [`PendingReply`]；其余
    /// 单元不等别的连接，照常完成。调用方随后再轮询 [`Self::poll_reply`]。
    pub(super) fn cancel_for_peer_close(&mut self) -> Cancellation {
        self.cancel_for(CancelCause::PeerClosed)
    }

    /// 只有第一次取消交给句柄，此后的取消什么也不做。
    fn cancel_for(&mut self, cause: CancelCause) -> Cancellation {
        let Awaiting::BlockingPop {
            cancelled: cancelled @ None,
            ..
        } = &mut self.awaiting
        else {
            return Cancellation::Ignored;
        };
        *cancelled = Some(cause);
        self.handle.cancel_wait();
        Cancellation::Issued
    }

    /// 句柄完成时把回复写进 `sink`，恰好一次；对端关闭引起的取消先生效时不写，回复丢弃。
    pub(super) fn poll_reply(
        &mut self,
        context: &mut Context<'_>,
        stats: &ProtocolStats,
        sink: &impl ReplySink,
    ) -> Poll<ReplyFate> {
        let mut outcomes = ready!(Pin::new(&mut self.handle).poll(context));
        match &self.awaiting {
            Awaiting::BlockingPop { key, cancelled, .. } => {
                let popped = outcomes.popped();
                // 阻塞弹出只在取消先生效时结果为空。
                if matches!(popped, Ok(None)) && matches!(cancelled, Some(CancelCause::PeerClosed))
                {
                    return Poll::Ready(ReplyFate::Dropped);
                }
                sink.reply(|encoder| write_blocking_pop(encoder, key, popped, stats));
            }
            Awaiting::Outcomes { reply } => {
                sink.reply(|encoder| write_outcomes(encoder, reply, &mut outcomes, stats));
            }
        }
        Poll::Ready(ReplyFate::Replied)
    }
}
