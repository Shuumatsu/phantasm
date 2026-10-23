mod address;
mod coordinator;
mod message;

use std::mem;
use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::Bytes;
use smallvec::smallvec;

use super::effects::DeferredWakers;
use super::operation::{Operation, Outcome, OwnedOperation, OwnedOutcomes, WrongType};
use super::routing::{Split, shard_of};
use super::shard::{Handoff, PopReply, Shard, WaiterKey};
use super::two_field_vec::TwoFieldVec;
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;
pub(in crate::engine) use address::UnitAddress;
use coordinator::{Coordinator, Gathering, PendingUnit, Phase, Report};
pub use message::Message;
use message::{Body, Request};
#[cfg(test)]
pub(crate) use message::{MessageKind, Observed, UnitTag};

/// 本核的 shard 与协调者，多核部署时还有通往别的核的邮箱。没有当场完成的单元在协调者那里是一个
/// 待定单元，阻塞弹出以单元地址入队 shard 上的等待者。
pub(in crate::engine) struct Site {
    shard: Shard<UnitAddress>,
    coordinator: Coordinator,
    peers: Option<Peers>,
}

/// 别的核：键按核数路由到所属的 shard，发往远端 shard 的消息经邮箱。
struct Peers {
    cores: usize,
    mailbox: Rc<dyn Mailbox<Message>>,
}

impl Peers {
    fn send(&self, to: CoreId, body: Body) {
        self.mailbox.send(to, Message(body));
    }
}

pub(in crate::engine) enum PopOrPending {
    Popped(Result<Bytes, WrongType>),
    Pending(UnitAddress),
}

const UNIT_OUTLIVES_HANDLE: &str = "句柄完成或析构之前，它的待定单元一直在协调者的表里";
const MULTI_CORE: &str = "远端的部分、等待者与消息只出现在多核部署里";

impl Site {
    pub(in crate::engine) fn new() -> Self {
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(CoreId::new(0)),
            peers: None,
        }
    }

    /// 多核部署中的一个核：核号与核数取自邮箱。
    pub(in crate::engine) fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>) -> Self {
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(mailbox.core()),
            peers: Some(Peers {
                cores: mailbox.cores(),
                mailbox,
            }),
        }
    }

    /// 本核单元的一个操作；单元的操作都执行完毕之后必须调用 [`Self::finish_local`]。
    #[inline(always)]
    pub(in crate::engine) fn execute(&mut self, operation: Operation<'_>) -> Outcome<&[u8]> {
        self.shard.execute(operation)
    }

    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.shard.has_created_lists()
    }

    /// 本核的单元收尾：执行没取结果的操作，再把单元新建的列表交给等待者。
    pub(in crate::engine) fn finish_local<'k>(
        &mut self,
        unread: impl IntoIterator<Item = Operation<'k>>,
    ) -> DeferredWakers {
        for operation in unread {
            self.shard.execute(operation);
        }
        let mut wakers = DeferredWakers::default();
        self.finish_part(&mut wakers);
        wakers
    }

    /// 单元的键都在本核。
    #[inline(always)]
    pub(in crate::engine) fn is_local(&self, operations: &TwoFieldVec<Operation<'_>>) -> bool {
        let Some(peers) = &self.peers else {
            return true;
        };
        let here = self.coordinator.here();
        operations
            .items()
            .all(|operation| shard_of(operation.key(), peers.cores) == here)
    }

    /// 单元有操作落在别的 shard 上：每个远端部分合成一条 `Execute`，按 shard 首次出现的次序连续
    /// 发出；本核的部分当场执行并交接。各部分的结果随 `Executed` 回到返回的待定单元。
    pub(in crate::engine) fn submit_across(
        &mut self,
        operations: TwoFieldVec<Operation<'_>>,
    ) -> (UnitAddress, DeferredWakers) {
        let peers = self.peers.as_ref().expect(MULTI_CORE);
        let here = self.coordinator.here();
        let split = Split::route(&operations, peers.cores);

        let unit = self.coordinator.vacant_address();
        let mut local = None;
        for (index, &shard) in split.shards().iter().enumerate() {
            if shard == here {
                local = Some(index);
                continue;
            }
            let part = split
                .part(&operations, index)
                .map(OwnedOperation::copied)
                .collect();
            peers.send(
                shard,
                Body::Request {
                    unit,
                    request: Request::Execute(part),
                },
            );
        }
        let remote = split.shards().len() - usize::from(local.is_some());
        let awaiting = u32::try_from(remote).expect("部分数不超过核数");
        let local_outcomes = local.map(|index| {
            split
                .part(&operations, index)
                .map(|operation| self.shard.execute(operation).into_owned())
                .collect()
        });

        let mut gathering = Gathering::new(split);
        if let Some(outcomes) = local_outcomes {
            gathering.fill(here, outcomes);
        }
        let inserted = self
            .coordinator
            .insert(awaiting, Phase::Gathering(gathering));
        debug_assert_eq!(inserted, unit, "单元以下一个空槽的地址发出 Execute");
        let mut wakers = DeferredWakers::default();
        if local.is_some() {
            self.finish_part(&mut wakers);
        }
        (unit, wakers)
    }

    /// 键在本核时弹出，或者在同一步入队等待者；键在远端时由所属的 shard 这样做，结果随 `Pop`
    /// 回来。
    pub(in crate::engine) fn pop_front_or_wait(&mut self, key: &[u8]) -> PopOrPending {
        if let Some(peers) = &self.peers {
            let shard = shard_of(key, peers.cores);
            if shard != self.coordinator.here() {
                let unit = self.coordinator.insert(
                    1,
                    Phase::PopRequested {
                        shard,
                        cancel_requested: false,
                    },
                );
                let key = Bytes::copy_from_slice(key);
                peers.send(
                    shard,
                    Body::Request {
                        unit,
                        request: Request::PopOrWait { key },
                    },
                );
                return PopOrPending::Pending(unit);
            }
        }
        let unit = self.coordinator.vacant_address();
        match self.shard.pop_front_or_wait(WaiterKey::Borrowed(key), unit) {
            PopReply::Popped(popped) => PopOrPending::Popped(popped),
            PopReply::Waiting(id) => {
                let inserted = self.coordinator.insert(0, Phase::LocalWaiter(id));
                debug_assert_eq!(inserted, unit, "入队等待者时用的是下一个空槽的地址");
                PopOrPending::Pending(unit)
            }
        }
    }

    pub(in crate::engine) fn poll(
        &mut self,
        unit: UnitAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        let pending = self.coordinator.get_mut(unit).expect(UNIT_OUTLIVES_HANDLE);
        let polled = match &mut pending.phase {
            Phase::Ready(outcomes) => {
                let outcomes = mem::take(outcomes);
                self.detach(unit, &mut wakers);
                Poll::Ready(outcomes)
            }
            _ => {
                if !pending
                    .waker
                    .as_ref()
                    .is_some_and(|registered| registered.will_wake(waker))
                {
                    wakers.drop_later(pending.waker.replace(waker.clone()));
                }
                Poll::Pending
            }
        };
        (polled, wakers)
    }

    /// 单元是 shard 上的等待者：阻塞弹出入队了等待者，结果取决于之后何时有元素追加。其余单元的
    /// 结果总会到达。
    pub(in crate::engine) fn is_waiter(&self, unit: UnitAddress) -> bool {
        self.coordinator.get(unit).is_some_and(|pending| {
            matches!(
                pending.phase,
                Phase::LocalWaiter(_) | Phase::RemoteWaiter { .. }
            )
        })
    }

    /// 取消阻塞弹出的等待：本核的等待者当场取消；远端的等待者发出 `Cancel`，编号未到时先记下
    /// 意图。其余单元没有等待可取消。
    pub(in crate::engine) fn cancel_wait(&mut self, unit: UnitAddress) {
        let pending = self.coordinator.get_mut(unit).expect(UNIT_OUTLIVES_HANDLE);
        match &mut pending.phase {
            Phase::LocalWaiter(id) => {
                let cancelled = self.shard.cancel(*id);
                debug_assert_eq!(cancelled, Some(unit), "交接会在同一步结束单元的等待");
                pending.phase = Phase::Ready(smallvec![Outcome::PopFront(Ok(None))]);
            }
            Phase::PopRequested {
                cancel_requested, ..
            } => *cancel_requested = true,
            Phase::RemoteWaiter {
                shard,
                id,
                cancel_sent,
            } => {
                if !*cancel_sent {
                    *cancel_sent = true;
                    pending.awaiting += 1;
                    let peers = self.peers.as_ref().expect(MULTI_CORE);
                    peers.send(
                        *shard,
                        Body::Request {
                            unit,
                            request: Request::Cancel(*id),
                        },
                    );
                }
            }
            Phase::Gathering(_) | Phase::Ready(_) | Phase::Settled => {}
        }
    }

    /// 句柄在完成之前析构，放弃结果：阻塞弹出随之取消等待，其余单元的结果丢弃。
    pub(in crate::engine) fn abandon(&mut self, unit: UnitAddress) -> DeferredWakers {
        self.cancel_wait(unit);
        let mut wakers = DeferredWakers::default();
        self.detach(unit, &mut wakers);
        wakers
    }

    /// 句柄不再等结果：取走了结果，或者在完成之前析构。它留下的 waker 取下，没取走的结果丢弃；
    /// 待定单元脱离句柄，待回复到齐后回收。
    fn detach(&mut self, unit: UnitAddress, wakers: &mut DeferredWakers) {
        let pending = self.coordinator.get_mut(unit).expect(UNIT_OUTLIVES_HANDLE);
        pending.held = false;
        wakers.drop_later(pending.waker.take());
        if matches!(pending.phase, Phase::Gathering(_) | Phase::Ready(_)) {
            pending.phase = Phase::Settled;
        }
        if pending.is_reclaimable() {
            self.reclaim(unit);
        }
    }

    /// 别的核发来的一条消息：请求由参与者一侧处理，报告交给协调者那里的待定单元。
    pub(in crate::engine) fn receive(
        &mut self,
        from: CoreId,
        Message(body): Message,
    ) -> DeferredWakers {
        let mut wakers = DeferredWakers::default();
        match body {
            Body::Request { unit, request } => {
                debug_assert_eq!(unit.coordinator(), from, "请求来自单元的协调者");
                self.serve(unit, request, &mut wakers);
            }
            Body::Report { unit, report } => {
                self.advance(unit, &mut wakers, |pending, peers, wakers| {
                    accept(pending, unit, from, report, peers, wakers);
                });
            }
        }
        wakers
    }

    /// 参与者一侧：执行收到的部分、弹出或入队等待者、取消等待者，报告回到单元的协调者。交接已经
    /// 结束了要取消的等待者时，那次交接的 `HandedOff` 已经在同一条通道上先发出。
    fn serve(&mut self, unit: UnitAddress, request: Request, wakers: &mut DeferredWakers) {
        let report = match request {
            Request::Execute(operations) => {
                let outcomes = operations
                    .iter()
                    .map(|operation| self.shard.execute(operation.as_operation()).into_owned())
                    .collect();
                self.finish_part(wakers);
                Report::Executed(outcomes)
            }
            Request::PopOrWait { key } => {
                Report::Pop(self.shard.pop_front_or_wait(WaiterKey::Owned(key), unit))
            }
            Request::Cancel(id) => match self.shard.cancel(id) {
                Some(cancelled) => {
                    debug_assert_eq!(cancelled, unit, "等待者编号指向发出取消的单元");
                    Report::Cancelled
                }
                None => Report::AlreadyHandedOff,
            },
        };
        let peers = self.peers.as_ref().expect(MULTI_CORE);
        peers.send(unit.coordinator(), Body::Report { unit, report });
    }

    /// 发给本核待定单元的报告：按阶段走一步，走完之后句柄不再等结果、也没有待回复时回收。地址
    /// 不符的迟到报告丢弃。
    fn advance(
        &mut self,
        unit: UnitAddress,
        wakers: &mut DeferredWakers,
        step: impl FnOnce(&mut PendingUnit, &Peers, &mut DeferredWakers),
    ) {
        let Some(pending) = self.coordinator.addressed(unit) else {
            return;
        };
        step(pending, self.peers.as_ref().expect(MULTI_CORE), wakers);
        if pending.is_reclaimable() {
            self.reclaim(unit);
        }
    }

    /// 单元在本核 shard 上的部分执行完毕：新建的列表交给等待者。本核的等待者就地完成，waker 收进
    /// `wakers`；别的核的等待者经 `HandedOff` 收到元素。
    fn finish_part(&mut self, wakers: &mut DeferredWakers) {
        let here = self.coordinator.here();
        for Handoff {
            waiter: unit,
            element,
        } in self.shard.finish()
        {
            if unit.coordinator() != here {
                let peers = self.peers.as_ref().expect(MULTI_CORE);
                peers.send(
                    unit.coordinator(),
                    Body::Report {
                        unit,
                        report: Report::HandedOff(element),
                    },
                );
                continue;
            }
            let pending = self
                .coordinator
                .get_mut(unit)
                .expect("本核的等待者总有在世的待定单元");
            debug_assert!(
                matches!(pending.phase, Phase::LocalWaiter(_)),
                "交接只给还在等的等待者"
            );
            pending.phase = Phase::Ready(smallvec![Outcome::PopFront(Ok(Some(element)))]);
            wakers.wake_later(pending.waker.take());
        }
    }

    /// 移除句柄不再等结果、也没有待回复的待定单元。
    fn reclaim(&mut self, unit: UnitAddress) {
        let removed = self.coordinator.remove(unit);
        debug_assert!(removed.waker.is_none(), "句柄放手时已取下 waker");
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_quiescent(&self) -> bool {
        self.coordinator.is_empty() && !self.shard.has_waiters()
    }
}

/// 单元的结果已定：句柄还等着结果时交给它并唤醒，否则丢弃。
fn settle(pending: &mut PendingUnit, outcomes: OwnedOutcomes, wakers: &mut DeferredWakers) {
    if pending.held {
        pending.phase = Phase::Ready(outcomes);
        wakers.wake_later(pending.waker.take());
    } else {
        pending.phase = Phase::Settled;
    }
}

/// 参与者的报告在待定单元上走的一步。
fn accept(
    pending: &mut PendingUnit,
    unit: UnitAddress,
    from: CoreId,
    report: Report,
    peers: &Peers,
    wakers: &mut DeferredWakers,
) {
    match report {
        Report::Executed(outcomes) => executed(pending, from, outcomes, wakers),
        Report::Pop(reply) => pop_reply(pending, unit, from, reply, peers, wakers),
        Report::Cancelled => cancelled(pending, wakers),
        Report::AlreadyHandedOff => already_handed_off(pending),
        Report::HandedOff(element) => handed_off(pending, element, wakers),
    }
}

/// `Executed`：一个远端部分的结果。
fn executed(
    pending: &mut PendingUnit,
    from: CoreId,
    outcomes: OwnedOutcomes,
    wakers: &mut DeferredWakers,
) {
    match mem::replace(&mut pending.phase, Phase::Settled) {
        Phase::Gathering(mut gathering) => {
            pending.awaiting -= 1;
            gathering.fill(from, outcomes);
            if pending.awaiting == 0 {
                settle(pending, gathering.reassemble(), wakers);
            } else {
                pending.phase = Phase::Gathering(gathering);
            }
        }
        Phase::Settled => pending.awaiting -= 1,
        phase => {
            debug_assert!(false, "Executed 只发给等着它的待定单元");
            pending.phase = phase;
        }
    }
}

/// `Pop`：阻塞弹出当场弹出的结果，或者入队的等待者。
fn pop_reply(
    pending: &mut PendingUnit,
    unit: UnitAddress,
    from: CoreId,
    reply: PopReply,
    peers: &Peers,
    wakers: &mut DeferredWakers,
) {
    match (mem::replace(&mut pending.phase, Phase::Settled), reply) {
        // 当场的弹出先于任何取消。
        (Phase::PopRequested { .. }, PopReply::Popped(popped)) => {
            pending.awaiting -= 1;
            settle(
                pending,
                smallvec![Outcome::PopFront(popped.map(Some))],
                wakers,
            );
        }
        (
            Phase::PopRequested {
                shard,
                cancel_requested,
            },
            PopReply::Waiting(id),
        ) => {
            debug_assert_eq!(shard, from, "Pop 来自 PopOrWait 发往的 shard");
            if cancel_requested {
                // 取消意图在编号到达时生效：等取消的回复，替下这条 Pop。
                peers.send(
                    shard,
                    Body::Request {
                        unit,
                        request: Request::Cancel(id),
                    },
                );
            } else {
                pending.awaiting -= 1;
            }
            pending.phase = Phase::RemoteWaiter {
                shard,
                id,
                cancel_sent: cancel_requested,
            };
            // 单元从此是等待者：唤醒句柄，持有者据此重新判断。
            wakers.wake_later(pending.waker.take());
        }
        (phase, _) => {
            debug_assert!(false, "Pop 只发给等着它的待定单元");
            pending.phase = phase;
        }
    }
}

/// `Cancelled`：取消在远端 shard 上先于交接生效。
fn cancelled(pending: &mut PendingUnit, wakers: &mut DeferredWakers) {
    if matches!(
        pending.phase,
        Phase::RemoteWaiter {
            cancel_sent: true,
            ..
        }
    ) {
        pending.awaiting -= 1;
        settle(pending, smallvec![Outcome::PopFront(Ok(None))], wakers);
    } else {
        debug_assert!(false, "Cancelled 只回复发出了 Cancel 的等待者");
    }
}

/// `AlreadyHandedOff`：交接先结束了等待者，结果已随先到的 `HandedOff` 定下。
fn already_handed_off(pending: &mut PendingUnit) {
    debug_assert!(
        matches!(pending.phase, Phase::Ready(_) | Phase::Settled),
        "交接的 HandedOff 先于 AlreadyHandedOff 到达"
    );
    pending.awaiting -= 1;
}

/// `HandedOff`：交接把元素交给了远端 shard 上的等待者。
fn handed_off(pending: &mut PendingUnit, element: Bytes, wakers: &mut DeferredWakers) {
    if matches!(pending.phase, Phase::RemoteWaiter { .. }) {
        settle(
            pending,
            smallvec![Outcome::PopFront(Ok(Some(element)))],
            wakers,
        );
    } else {
        debug_assert!(false, "HandedOff 只发给远端 shard 上还在等的等待者");
    }
}
