//! 没有当场完成的单元：句柄完成时按回复形状写回复。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use bytes::Bytes;

use super::reply::ReplySink;
use super::unit::{UnitReply, write_blocking_pop};
use crate::engine::Handle;

/// 挂起的单元连同它的回复形状。析构即放弃回复：阻塞弹出随之撤销，其余结果丢弃。
///
/// 阻塞弹出的等待因期限到达或对端关闭写方向而撤销，只有第一次撤销算数。回复在句柄完成时按结局
/// 定下：撤销先生效时，期限引起的回复 null，对端关闭引起的丢弃回复；授予时的弹出或交接先于撤销
/// 时，回复弹出的元素（授予时键不是列表则是类型错误），与撤销的缘由无关。
#[must_use = "析构即放弃单元的回复"]
pub struct Pending<'engine> {
    handle: Handle<'engine>,
    awaiting: Awaiting,
}

/// 对端关闭写方向引起的撤销先生效：回复丢弃。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplyDropped;

enum Awaiting {
    /// 阻塞弹出等别的连接追加元素：期限到达或对端关闭写方向时撤销。弹出的元素随键回复。
    Element {
        key: Bytes,
        deadline: Option<Instant>,
        /// 第一次撤销的缘由，决定撤销先生效时的回复。
        revoked: Option<Revocation>,
    },
    /// 其余单元不等别的连接，结果总会到齐。
    Results {
        reply: UnitReply<Bytes>,
        client_id: u64,
    },
}

enum Revocation {
    /// 期限到达：撤销先生效时回复 null。
    Expired,
    /// 对端关闭写方向：撤销先生效时丢弃回复。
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
                revoked: None,
            },
        }
    }

    pub(super) fn results(
        handle: Handle<'engine>,
        reply: UnitReply<Bytes>,
        client_id: u64,
    ) -> Self {
        Self {
            handle,
            awaiting: Awaiting::Results { reply, client_id },
        }
    }

    /// 单元在等别的连接，可能一直等下去：阻塞弹出加入了等待者。其余单元的结果总会到齐。
    pub fn waits_for_other_connections(&self) -> bool {
        self.handle.waits_for_other_connections()
    }

    /// `None` 表示一直等；只有阻塞弹出带期限。
    pub fn deadline(&self) -> Option<Instant> {
        match self.awaiting {
            Awaiting::Element { deadline, .. } => deadline,
            Awaiting::Results { .. } => None,
        }
    }

    /// 期限已到：撤销阻塞弹出的等待，回复见 [`Pending`]。撤销本身不唤醒：调用方随后再轮询
    /// [`Self::poll_reply`] 写入回复。
    pub fn revoke(&mut self) {
        self.revoke_for(Revocation::Expired);
    }

    /// 对端关闭了写方向，不再等别的连接：阻塞弹出随之撤销等待，回复见 [`Pending`]；其余单元不等
    /// 别的连接，照常完成。与 [`Self::revoke`] 一样不唤醒。
    pub fn revoke_for_peer_close(&mut self) {
        self.revoke_for(Revocation::PeerClosed);
    }

    /// 只有第一次撤销交给句柄，此后的撤销什么也不做。
    fn revoke_for(&mut self, cause: Revocation) {
        if let Awaiting::Element {
            revoked: revoked @ None,
            ..
        } = &mut self.awaiting
        {
            *revoked = Some(cause);
            self.handle.revoke();
        }
    }

    /// 句柄完成时把回复写进 `sink`，恰好一次；对端关闭引起的撤销先生效时不写，回复丢弃。
    pub fn poll_reply(
        &mut self,
        context: &mut Context<'_>,
        sink: &impl ReplySink,
    ) -> Poll<Result<(), ReplyDropped>> {
        let mut outcomes = ready!(Pin::new(&mut self.handle).poll(context));
        match &self.awaiting {
            Awaiting::Element { key, revoked, .. } => {
                let popped = outcomes.popped();
                // 阻塞弹出只在撤销先生效时结果为空。
                if matches!(popped, Ok(None)) && matches!(revoked, Some(Revocation::PeerClosed)) {
                    return Poll::Ready(Err(ReplyDropped));
                }
                sink.reply(|encoder| write_blocking_pop(encoder, key, popped));
            }
            Awaiting::Results { reply, client_id } => {
                sink.reply(|encoder| reply.write(&mut outcomes, *client_id, encoder));
            }
        }
        Poll::Ready(Ok(()))
    }
}
