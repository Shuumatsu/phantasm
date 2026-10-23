//! 核间协议：协调者发出请求，参与者回以报告；每条消息都带着单元地址。
//!
//! 参与者先送出一个部分引起的交接，再回复这个部分的 `Executed`。
//!
//! 取消落空只因交接已经结束了等待者，那次交接的 `HandedOff` 已经先发往协调者，所以落空的取消
//! 不回复；发出 `Cancel` 之后协调者恰好收到 `HandedOff` 与 `Cancelled` 之一。

use bytes::Bytes;
use smallvec::SmallVec;

use super::unit_address::UnitAddress;
use crate::engine::operation::{OwnedOperation, OwnedOutcomes};
use crate::engine::shard::{PopReply, WaiterId};

/// 核间消息，内容只由 engine 解读，只含拥有的数据。
pub struct Message(pub(super) Body);

// 消息交给别的核的线程。
const _: () = {
    const fn sendable<T: Send>() {}
    sendable::<Message>()
};

pub(super) enum Body {
    /// 协调者 → 参与者。
    Request { unit: UnitAddress, request: Request },
    /// 参与者 → 协调者。
    Report { unit: UnitAddress, report: Report },
}

pub(super) enum Request {
    /// 单元落在参与者 shard 上的部分，按调用顺序；收到即执行全部操作，回以 `Executed`。
    Execute(SmallVec<[OwnedOperation; 1]>),
    /// 阻塞弹出：弹出，或者入队等待者，回以 `Pop`。
    PopOrWait { key: Bytes },
    /// 取消等待者，生效时回以 `Cancelled`。
    Cancel(WaiterId),
}

/// 参与者交给协调者的报告。
pub(super) enum Report {
    /// 一个部分各操作的结果，按调用顺序。
    Executed(OwnedOutcomes),
    /// 阻塞弹出当场弹出了元素、键不是列表，或者入队了等待者。
    Pop(PopReply),
    /// 等待者已取消。
    Cancelled,
    /// 交接给等待者的元素，参与者在交接时送出。
    HandedOff(Bytes),
}

/// 测试看到的一条消息：种类与它所属的单元。
#[cfg(test)]
pub(crate) struct Observed {
    pub(crate) kind: MessageKind,
    pub(crate) unit: UnitTag,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
    Execute,
    PopOrWait,
    Cancel,
    Executed,
    Pop,
    Cancelled,
    HandedOff,
}

/// 单元在协调者上的地址，测试只拿它比较身份。
#[cfg(test)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UnitTag(UnitAddress);

#[cfg(test)]
impl Message {
    pub(in crate::engine) fn observe(&self) -> Observed {
        let (kind, unit) = match &self.0 {
            Body::Request { unit, request } => {
                let kind = match request {
                    Request::Execute(_) => MessageKind::Execute,
                    Request::PopOrWait { .. } => MessageKind::PopOrWait,
                    Request::Cancel(_) => MessageKind::Cancel,
                };
                (kind, unit)
            }
            Body::Report { unit, report } => {
                let kind = match report {
                    Report::Executed(_) => MessageKind::Executed,
                    Report::Pop(_) => MessageKind::Pop,
                    Report::Cancelled => MessageKind::Cancelled,
                    Report::HandedOff(_) => MessageKind::HandedOff,
                };
                (kind, unit)
            }
        };
        Observed {
            kind,
            unit: UnitTag(*unit),
        }
    }
}
