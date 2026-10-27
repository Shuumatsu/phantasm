//! 协调者与参与者之间的协议：协调者发出请求，参与者回以报告；每条消息都带着单元地址。
//!
//! | 请求 | 何时发出 | 参与者的报告 |
//! |---|---|---|
//! | `Execute` | 单 shard 单元不能当场准入 | 恰好一条 `Executed` |
//! | `PopFrontOrWait` | 阻塞弹出不能当场准入 | 恰好一条 `Pop` |
//! | `Admit` | 多 shard 单元的每个部分 | 恰好一条 `Verdict`；排队时日后再一条 `Granted` |
//! | `Readmit` | 拒绝之后的新一轮 | 同 `Admit` |
//! | `Proceed` | 锁点，含写的部分 | 交接的 `HandedOff` 之后恰好一条 `Executed` |
//! | `Depart` | 锁点，只读的部分 | 不回复 |
//! | `Cancel` | 取消等待者 | `Cancelled`，或者不回复 |
//!
//! 参与者先送出一个部分引起的交接，再回复这个部分的 `Executed`。
//!
//! 排队的登记获得授予时送出 `Granted`；登记随后被 `Readmit` 取代时，这条 `Granted` 先于那次
//! `Readmit` 的 `Verdict` 到达，协调者丢弃它。
//!
//! 取消落空只因交接已经结束了等待者，那次交接的 `HandedOff` 已经先发往协调者，所以落空的取消
//! 不回复；发出 `Cancel` 之后协调者恰好收到 `HandedOff` 与 `Cancelled` 之一。

use bytes::Bytes;
use smallvec::SmallVec;

use crate::engine::shard::WaiterId;
use crate::engine::vocabulary::operation::{OwnedOperation, OwnedOutcomes, WrongType};
use crate::engine::vocabulary::unit_address::UnitAddress;
#[cfg(test)]
use crate::engine::vocabulary::unit_address::UnitTag;
use crate::vll::{RegistrationId, SortKey};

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

/// 单元落在一个 shard 上的操作，按调用顺序；只含拥有的数据。
pub(super) type OwnedOperations = SmallVec<[OwnedOperation; 1]>;

pub(super) enum Request {
    /// 单 shard 单元：当场准入时执行全部操作，否则排队、授予时执行；回以 `Executed`。
    Execute(OwnedOperations),
    /// 阻塞弹出：当场准入时弹出或入队等待者，否则排队、授予时这样做；回以 `Pop`。
    PopFrontOrWait { key: Bytes },
    /// 多 shard 单元的一个部分以 `key` 准入，回以 `Verdict`。
    Admit {
        key: SortKey,
        operations: OwnedOperations,
    },
    /// 新一轮：登记离开，同一个部分以 `key` 重新准入，回以 `Verdict`。
    Readmit {
        registration: RegistrationId,
        key: SortKey,
    },
    /// 锁点之后执行含写的部分，收尾，离开，回以 `Executed`。
    Proceed(RegistrationId),
    /// 锁点之后只读的部分离开，不回复：它的读已随授予带回。
    Depart(RegistrationId),
    /// 取消等待者，生效时回以 `Cancelled`。
    Cancel(WaiterId),
}

/// 参与者交给协调者的报告。
pub(super) enum Report {
    /// 一个部分各操作的结果，按调用顺序。
    Executed(OwnedOutcomes),
    /// 阻塞弹出当场弹出了元素、键不是列表，或者入队了等待者。
    Pop(PopReply),
    /// `Admit` 或 `Readmit` 的裁决。
    Verdict(Verdict),
    /// 排队的登记获得授予。
    Granted(Grant),
    /// 等待者已取消。
    Cancelled,
    /// 交接给等待者的元素，参与者在交接时送出。
    HandedOff(Bytes),
}

/// 参与者对阻塞弹出的报告：shard 上的结果去掉等待者本身，协调者只需要编号。
pub(super) enum PopReply {
    /// 弹出的元素，或者键不是列表；没有入队等待者。
    Popped(Result<Bytes, WrongType>),
    /// 入队了等待者，结果留到交接或取消。
    Enqueued(WaiterId),
}

/// 部分的登记获得授予。`reads` 只在部分只读时为 `Some`：授予时执行的全部读的结果，按调用顺序。
pub(super) struct Grant {
    pub(super) registration: RegistrationId,
    pub(super) reads: Option<OwnedOutcomes>,
}

/// 部分准入的裁决。
pub(super) enum Verdict {
    /// 登记随准入获得授予。
    Granted(Grant),
    /// 登记在排队，授予时再报告 `Granted`。
    Queued(RegistrationId),
    /// 有排序键更大、已授予并且冲突的登记：交还部分的操作。
    Rejected {
        conflict: SortKey,
        operations: OwnedOperations,
    },
}

/// 测试看到的一条消息：种类与它所属的单元。
#[cfg(test)]
pub(crate) struct Observed {
    pub(crate) kind: MessageKind,
    pub(crate) unit: UnitTag,
}

/// `Verdict` 按裁决分为三种。
#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
    Execute,
    PopFrontOrWait,
    Admit,
    Readmit,
    Proceed,
    Depart,
    Cancel,
    Executed,
    Pop,
    VerdictGranted,
    VerdictQueued,
    VerdictRejected,
    Granted,
    Cancelled,
    HandedOff,
}

#[cfg(test)]
impl Message {
    pub(in crate::engine) fn observe(&self) -> Observed {
        let (kind, unit) = match &self.0 {
            Body::Request { unit, request } => {
                let kind = match request {
                    Request::Execute(_) => MessageKind::Execute,
                    Request::PopFrontOrWait { .. } => MessageKind::PopFrontOrWait,
                    Request::Admit { .. } => MessageKind::Admit,
                    Request::Readmit { .. } => MessageKind::Readmit,
                    Request::Proceed(_) => MessageKind::Proceed,
                    Request::Depart(_) => MessageKind::Depart,
                    Request::Cancel(_) => MessageKind::Cancel,
                };
                (kind, unit)
            }
            Body::Report { unit, report } => {
                let kind = match report {
                    Report::Executed(_) => MessageKind::Executed,
                    Report::Pop(_) => MessageKind::Pop,
                    Report::Verdict(Verdict::Granted(_)) => MessageKind::VerdictGranted,
                    Report::Verdict(Verdict::Queued(_)) => MessageKind::VerdictQueued,
                    Report::Verdict(Verdict::Rejected { .. }) => MessageKind::VerdictRejected,
                    Report::Granted(_) => MessageKind::Granted,
                    Report::Cancelled => MessageKind::Cancelled,
                    Report::HandedOff(_) => MessageKind::HandedOff,
                };
                (kind, unit)
            }
        };
        Observed {
            kind,
            unit: unit.tag(),
        }
    }
}
