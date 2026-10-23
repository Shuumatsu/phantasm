//! 站点：本核的协调者与参与者。
//!
//! 协调者一侧为本核提交、没有当场完成的单元保留待定单元，参与者一侧执行本核 shard 上的请求。
//! 对方在本核时，两侧在同一次借用里直接调用同一套处理函数；对方在别的核时经邮箱发消息。邮箱
//! 不能发往本核，所以同核的往来只能直接调用。

mod coordinator;
mod message;
mod unit_address;

use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::Bytes;
use smallvec::SmallVec;

use super::deferred_wakers::DeferredWakers;
use super::operation::{Operation, Outcome, OwnedOperation, OwnedOutcomes, popped_outcomes};
use super::routing::{Split, shard_of};
use super::shard::{BlockingPopKey, Handoff, Handoffs, PopReply, Shard, WaiterId};
use super::two_field_vec::TwoFieldVec;
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;
use coordinator::{Coordinator, Step};
pub use message::Message;
use message::{Body, Report, Request};
#[cfg(test)]
pub(crate) use message::{MessageKind, Observed, UnitTag};
pub(in crate::engine) use unit_address::UnitAddress;

/// 本核的 shard 与协调者；多核部署时还有核数与通往别的核的邮箱。shard 上的等待者是单元地址。
pub(in crate::engine) struct Site {
    shard: Shard<UnitAddress>,
    coordinator: Coordinator,
    multi_core: Option<MultiCore>,
}

/// 多核部署：核数（含本核）把键路由到所属的 shard，发往别的核的请求与报告都经邮箱。
struct MultiCore {
    cores: usize,
    mailbox: Rc<dyn Mailbox<Message>>,
}

/// 阻塞弹出当场弹出的结果，或者等结果的待定单元。
pub(in crate::engine) enum PopOrPending {
    Popped(OwnedOutcomes),
    Pending(UnitAddress),
}

const REMOTE_IMPLIES_MULTI_CORE: &str = "远端的部分、等待者与消息只出现在多核部署里";

impl Site {
    pub(in crate::engine) fn new() -> Self {
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(CoreId::new(0)),
            multi_core: None,
        }
    }

    /// 多核部署中的一个核：核号与核数取自邮箱。
    pub(in crate::engine) fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>) -> Self {
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(mailbox.core()),
            multi_core: Some(MultiCore {
                cores: mailbox.cores(),
                mailbox,
            }),
        }
    }

    /// 本核单元的一个操作。[`Self::run_remaining`] 执行余下的操作并收尾。
    #[inline(always)]
    pub(in crate::engine) fn execute(&mut self, operation: Operation<'_>) -> Outcome<&[u8]> {
        self.shard.execute(operation)
    }

    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.shard.has_created_lists()
    }

    /// 执行本核单元余下的操作，再收尾：把单元新建的列表交接给等待者。
    pub(in crate::engine) fn run_remaining<'k>(
        &mut self,
        remaining: impl IntoIterator<Item = Operation<'k>>,
    ) -> DeferredWakers {
        for operation in remaining {
            self.shard.execute(operation);
        }
        let mut wakers = DeferredWakers::default();
        self.finish_part(&mut wakers);
        wakers
    }

    #[inline(always)]
    pub(in crate::engine) fn is_local(&self, operations: &TwoFieldVec<Operation<'_>>) -> bool {
        let Some(multi_core) = &self.multi_core else {
            return true;
        };
        let here = self.coordinator.here();
        operations
            .items()
            .all(|operation| shard_of(operation.key(), multi_core.cores) == here)
    }

    /// 单元有操作落在别的 shard 上：先拆分，把每个远端部分拷贝成一条 `Execute`；再插入汇集各
    /// 部分结果的待定单元，按 shard 首次出现的次序连续发出各 `Execute`，最后执行本核的部分。
    /// 各部分的结果随 `Executed` 交给返回的待定单元。
    pub(in crate::engine) fn submit_across(
        &mut self,
        operations: TwoFieldVec<Operation<'_>>,
    ) -> (UnitAddress, DeferredWakers) {
        let cores = self
            .multi_core
            .as_ref()
            .expect(REMOTE_IMPLIES_MULTI_CORE)
            .cores;
        let here = self.coordinator.here();
        // `Split::route` 重算 `is_local` 算过的散列：只发生在冷路径上，开销远小于跨核往返。
        let split = Split::route(&operations, cores);

        let mut remote: SmallVec<[(CoreId, Request); 2]> = SmallVec::new();
        let mut local: Option<SmallVec<[Operation<'_>; 1]>> = None;
        for (index, &shard) in split.shards().iter().enumerate() {
            let part = split.part(&operations, index);
            if shard == here {
                local = Some(part.collect());
            } else {
                let part = part.map(Operation::into_owned).collect();
                remote.push((shard, Request::Execute(part)));
            }
        }

        let unit = self.coordinator.insert_gathering(split);
        for (shard, request) in remote {
            self.send(shard, Body::Request { unit, request });
        }
        let mut wakers = DeferredWakers::default();
        if let Some(local) = local {
            let outcomes = self.run_part(local, &mut wakers);
            self.accept(here, unit, Report::Executed(outcomes), &mut wakers);
        }
        (unit, wakers)
    }

    /// 键在本核时弹出，或者在同一步入队等待者；键在远端时由所属的 shard 这样做，结果随 `Pop`
    /// 回来。本核的当场弹出不插入待定单元。
    pub(in crate::engine) fn pop_front_or_wait(&mut self, key: &[u8]) -> PopOrPending {
        let here = self.coordinator.here();
        if let Some(multi_core) = &self.multi_core {
            let shard = shard_of(key, multi_core.cores);
            if shard != here {
                let unit = self.coordinator.insert_pop_requested(shard);
                let key = Bytes::copy_from_slice(key);
                self.send(
                    shard,
                    Body::Request {
                        unit,
                        request: Request::PopOrWait { key },
                    },
                );
                return PopOrPending::Pending(unit);
            }
        }
        let mut inserted = None;
        let reply = self
            .shard
            .pop_front_or_wait(BlockingPopKey::Borrowed(key), || {
                let unit = self.coordinator.insert_pop_requested(here);
                inserted = Some(unit);
                unit
            });
        let id = match reply {
            PopReply::Popped(popped) => return PopOrPending::Popped(popped_outcomes(popped)),
            PopReply::Enqueued(id) => id,
        };
        let unit = inserted.expect("入队等待者时插入了待定单元");
        let mut wakers = DeferredWakers::default();
        self.accept(here, unit, Report::Pop(PopReply::Enqueued(id)), &mut wakers);
        debug_assert!(wakers.is_empty(), "刚插入的待定单元还没有 waker");
        PopOrPending::Pending(unit)
    }

    pub(in crate::engine) fn poll(
        &mut self,
        unit: UnitAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        self.coordinator.poll(unit, waker)
    }

    pub(in crate::engine) fn is_waiter(&self, unit: UnitAddress) -> bool {
        self.coordinator.is_waiter(unit)
    }

    /// 取消阻塞弹出的等待：本核的等待者当场取消；远端的等待者经 `Cancel` 取消，编号未到时先
    /// 记下意图。其余单元没有等待可取消。
    pub(in crate::engine) fn cancel_wait(&mut self, unit: UnitAddress) -> DeferredWakers {
        let mut wakers = DeferredWakers::default();
        if let Some((shard, id)) = self.coordinator.cancel_wait(unit) {
            self.forward_cancel(unit, shard, id, &mut wakers);
        }
        wakers
    }

    /// 待定单元脱离句柄，协调者交回的取消经 [`Self::forward_cancel`] 转发。
    pub(in crate::engine) fn abandon(&mut self, unit: UnitAddress) -> DeferredWakers {
        let mut wakers = DeferredWakers::default();
        let step = self.coordinator.abandon(unit);
        self.follow(unit, step, &mut wakers);
        wakers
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
            Body::Report { unit, report } => self.accept(from, unit, report, &mut wakers),
        }
        wakers
    }

    /// 参与者一侧：执行收到的部分、弹出或入队等待者、取消等待者，报告回到单元的协调者。
    fn serve(&mut self, unit: UnitAddress, request: Request, wakers: &mut DeferredWakers) {
        let report = match request {
            Request::Execute(operations) => Report::Executed(
                self.run_part(operations.iter().map(OwnedOperation::as_operation), wakers),
            ),
            Request::PopOrWait { key } => Report::Pop(
                self.shard
                    .pop_front_or_wait(BlockingPopKey::Owned(key), || unit),
            ),
            Request::Cancel(id) => {
                // 取消落空时交接的 `HandedOff` 已经先发出，不回复。
                let Some(cancelled) = self.shard.cancel(id) else {
                    return;
                };
                debug_assert_eq!(cancelled, unit, "等待者编号指向发出取消的单元");
                Report::Cancelled
            }
        };
        self.send(unit.coordinator(), Body::Report { unit, report });
    }

    /// 交给本核待定单元的报告：经邮箱从别的核来，或者参与者就在本核时直接交来。
    fn accept(
        &mut self,
        from: CoreId,
        unit: UnitAddress,
        report: Report,
        wakers: &mut DeferredWakers,
    ) {
        let step = self.coordinator.accept(from, unit, report);
        self.follow(unit, step, wakers);
    }

    /// 协调者走的一步：收下它交回的 waker，转发它交回的取消。
    fn follow(&mut self, unit: UnitAddress, step: Step, wakers: &mut DeferredWakers) {
        wakers.extend(step.wakers);
        if let Some((shard, id)) = step.cancel {
            self.forward_cancel(unit, shard, id, wakers);
        }
    }

    /// 把取消交给等待者所在的 shard：本核的等待者当场取消，远端的经 `Cancel`。
    fn forward_cancel(
        &mut self,
        unit: UnitAddress,
        shard: CoreId,
        id: WaiterId,
        wakers: &mut DeferredWakers,
    ) {
        let here = self.coordinator.here();
        if shard != here {
            self.send(
                shard,
                Body::Request {
                    unit,
                    request: Request::Cancel(id),
                },
            );
            return;
        }
        let cancelled = self.shard.cancel(id);
        debug_assert_eq!(
            cancelled,
            Some(unit),
            "本核的交接在同一步定下结果，所以等待者一定还在队列里"
        );
        self.accept(here, unit, Report::Cancelled, wakers);
    }

    /// 单元在本核 shard 上的部分：逐个执行、取出拥有的结果，再收尾。
    fn run_part<'k>(
        &mut self,
        operations: impl IntoIterator<Item = Operation<'k>>,
        wakers: &mut DeferredWakers,
    ) -> OwnedOutcomes {
        let outcomes = operations
            .into_iter()
            .map(|operation| self.shard.execute(operation).into_owned())
            .collect();
        self.finish_part(wakers);
        outcomes
    }

    /// 单元在本核 shard 上的部分执行完毕：新建的列表交接给等待者。
    fn finish_part(&mut self, wakers: &mut DeferredWakers) {
        let handoffs = self.shard.finish();
        self.forward_handoffs(handoffs, wakers);
    }

    /// 把交接转发给等待者的协调者：本核的直接交给协调者，waker 收进 `wakers`；别的核的经
    /// `HandedOff`。
    fn forward_handoffs(&mut self, handoffs: Handoffs<UnitAddress>, wakers: &mut DeferredWakers) {
        let here = self.coordinator.here();
        for Handoff {
            waiter: unit,
            element,
        } in handoffs
        {
            let report = Report::HandedOff(element);
            if unit.coordinator() == here {
                self.accept(here, unit, report, wakers);
            } else {
                self.send(unit.coordinator(), Body::Report { unit, report });
            }
        }
    }

    /// 发往别的核。
    fn send(&self, to: CoreId, body: Body) {
        self.multi_core
            .as_ref()
            .expect(REMOTE_IMPLIES_MULTI_CORE)
            .mailbox
            .send(to, Message(body));
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_quiescent(&self) -> bool {
        self.coordinator.is_empty() && !self.shard.has_waiters()
    }
}
