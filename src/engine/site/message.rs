use bytes::Bytes;
use smallvec::SmallVec;

use crate::engine::shard::{PopOutcome, WaiterId};
use crate::engine::vocabulary::operation::{OwnedOperation, OwnedOutcomes};
use crate::engine::vocabulary::unit_address::UnitAddress;
#[cfg(test)]
use crate::engine::vocabulary::unit_address::UnitTag;
use crate::vll::{RegistrationId, SortKey};

pub(crate) struct Message(pub(super) Body);

const _: () = {
    const fn sendable<T: Send>() {}
    sendable::<Message>()
};

pub(super) enum Body {
    Request { unit: UnitAddress, request: Request },
    Report { unit: UnitAddress, report: Report },
}

pub(super) type OwnedOperations = SmallVec<[OwnedOperation; 1]>;

pub(super) enum Request {
    Execute(OwnedOperations),
    PopFrontOrWait {
        key: Bytes,
    },
    Admit {
        key: SortKey,
        operations: OwnedOperations,
    },
    Advance {
        registration: RegistrationId,
        key: SortKey,
    },
    Proceed(RegistrationId),
    Depart(RegistrationId),
    Cancel(WaiterId),
}

pub(super) enum Report {
    Executed(OwnedOutcomes),
    Pop(PopOutcome<()>),
    Verdict(Verdict),
    Granted(Grant),
    Cancelled,
    HandedOff(Bytes),
}

pub(super) struct Grant {
    pub(super) registration: RegistrationId,
    pub(super) key: SortKey,
    pub(super) reads: Option<OwnedOutcomes>,
}

pub(super) struct Verdict {
    pub(super) key: SortKey,
    pub(super) watermark: SortKey,
    pub(super) decision: Decision,
}

pub(super) enum Decision {
    Granted(Grant),
    Queued(RegistrationId),
}

#[cfg(test)]
pub(crate) struct Observed {
    pub(crate) kind: MessageKind,
    pub(in crate::engine) unit: UnitTag,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MessageKind {
    Execute,
    PopFrontOrWait,
    Admit,
    Advance,
    Proceed,
    Depart,
    Cancel,
    Executed,
    Pop,
    VerdictGranted,
    VerdictQueued,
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
                    Request::Advance { .. } => MessageKind::Advance,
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
                    Report::Verdict(Verdict {
                        decision: Decision::Granted(_),
                        ..
                    }) => MessageKind::VerdictGranted,
                    Report::Verdict(Verdict {
                        decision: Decision::Queued(_),
                        ..
                    }) => MessageKind::VerdictQueued,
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
