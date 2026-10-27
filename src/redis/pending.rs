//! 没有当场完成的单元：句柄完成时按回复形状写回复。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use bytes::Bytes;

use super::reply::{ReplySink, write_blocking_pop};
use super::unit::UnitReply;
use crate::engine::Handle;
#[cfg(test)]
use crate::engine::testing::UnitTag;

/// 挂起的单元连同它的回复形状。析构即放弃回复：阻塞弹出随之取消等待，其余结果丢弃。
///
/// 阻塞弹出的等待因期限到达或对端关闭写方向而取消，只有第一次取消算数。回复在句柄完成时按结果
/// 定下：取消先生效时，期限引起的回复 null，对端关闭引起的丢弃回复；shard 上的弹出或交接先于
/// 取消时，回复弹出的元素（弹出时键不是列表则是类型错误），与取消的缘由无关。
#[must_use = "析构即放弃单元的回复"]
pub struct Pending<'engine> {
    handle: Handle<'engine>,
    awaiting: Awaiting,
}

/// 对端关闭写方向引起的取消先生效：回复丢弃。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplyDropped;

enum Awaiting {
    /// 阻塞弹出：列表为空时等别的连接追加元素，期限到达或对端关闭写方向时取消等待。弹出的元素
    /// 随键回复。
    Element {
        key: Bytes,
        deadline: Option<Instant>,
        /// 第一次取消的缘由，决定取消先生效时的回复。
        cancelled: Option<CancelCause>,
    },
    /// 其余单元不等别的连接，结果总会到齐。
    Outcomes {
        reply: UnitReply<Bytes>,
        client_id: u64,
    },
}

enum CancelCause {
    /// 期限到达：取消先生效时回复 null。
    Expired,
    /// 对端关闭写方向：取消先生效时丢弃回复。
    PeerClosed,
}

impl<'engine> Pending<'engine> {
    pub(super) fn blocking_pop(
        handle: Handle<'engine>,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            handle,
            awaiting: Awaiting::Element {
                key: Bytes::copy_from_slice(key),
                deadline,
                cancelled: None,
            },
        }
    }

    pub(super) fn outcomes(
        handle: Handle<'engine>,
        reply: UnitReply<Bytes>,
        client_id: u64,
    ) -> Self {
        Self {
            handle,
            awaiting: Awaiting::Outcomes { reply, client_id },
        }
    }

    /// 单元在等别的连接，可能一直等下去：阻塞弹出入队了等待者。其余单元的结果总会到齐。
    pub fn waits_for_other_connections(&self) -> bool {
        self.handle.is_waiter()
    }

    #[cfg(test)]
    pub(crate) fn unit_tag(&self) -> UnitTag {
        self.handle.unit_tag()
    }

    /// `None` 表示一直等；只有阻塞弹出带期限。
    pub fn deadline(&self) -> Option<Instant> {
        match self.awaiting {
            Awaiting::Element { deadline, .. } => deadline,
            Awaiting::Outcomes { .. } => None,
        }
    }

    /// 期限已到：取消阻塞弹出的等待，回复见 [`Pending`]。调用方随后再轮询
    /// [`Self::poll_reply`] 写入回复。
    pub fn expire(&mut self) {
        self.cancel_for(CancelCause::Expired);
    }

    /// 对端关闭了写方向，不再等别的连接：阻塞弹出随之取消等待，回复见 [`Pending`]；其余单元不等
    /// 别的连接，照常完成。调用方随后再轮询 [`Self::poll_reply`]。
    pub fn cancel_for_peer_close(&mut self) {
        self.cancel_for(CancelCause::PeerClosed);
    }

    /// 只有第一次取消交给句柄，此后的取消什么也不做。
    fn cancel_for(&mut self, cause: CancelCause) {
        if let Awaiting::Element {
            cancelled: cancelled @ None,
            ..
        } = &mut self.awaiting
        {
            *cancelled = Some(cause);
            self.handle.cancel_wait();
        }
    }

    /// 句柄完成时把回复写进 `sink`，恰好一次；对端关闭引起的取消先生效时不写，回复丢弃。
    pub fn poll_reply(
        &mut self,
        context: &mut Context<'_>,
        sink: &impl ReplySink,
    ) -> Poll<Result<(), ReplyDropped>> {
        let mut outcomes = ready!(Pin::new(&mut self.handle).poll(context));
        match &self.awaiting {
            Awaiting::Element { key, cancelled, .. } => {
                let popped = outcomes.popped();
                // 阻塞弹出只在取消先生效时结果为空。
                if matches!(popped, Ok(None)) && matches!(cancelled, Some(CancelCause::PeerClosed))
                {
                    return Poll::Ready(Err(ReplyDropped));
                }
                sink.reply(|encoder| write_blocking_pop(encoder, key, popped));
            }
            Awaiting::Outcomes { reply, client_id } => {
                sink.reply(|encoder| reply.write(&mut outcomes, *client_id, encoder));
            }
        }
        Poll::Ready(Ok(()))
    }
}
