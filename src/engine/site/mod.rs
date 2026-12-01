//! 站点：本核的协调者与参与者，以及两者之间的路由。
//!
//! 协调者（`coordinator`）为本核提交、没有当场完成的单元保留待定单元；参与者（`participant`）拥有
//! 本 shard 与它的 VLL。两侧之间只经 [`Site::send`] 收发消息：发往本核的排进本核的队列，发往别的
//! 核的经邮箱。发往同一个核的消息按发出的次序处理，目的地是本核还是别的核都一样。
//!
//! 每个入口返回之前按次序处理本核的队列，直到队列为空：处理一条消息时再发往本核的消息排在
//! 队尾，不递归处理。所以入口之间本核的队列总是空的。
//!
//! 站点持有本核的排序键时钟与观察者，两侧共用，需要时借出。单核是核数为 1 的部署，经同一结构
//! 运行，VLL 恒空：键都路由到本核，VLL 为空时单元都当场准入，阻塞弹出都当场弹出或入队等待者，
//! 协调者只会发出不经 VLL 的取消，所以 VLL 从不出现登记。单核因此从不取排序键，消息也都发往本核，
//! 不经邮箱。

mod clock;
mod coordinator;
mod message;
mod participant;
mod single_core;

use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::Bytes;

use super::EngineSnapshot;
use super::observe::Observer;
use super::shard::PopOutcome;
use super::vocabulary::operation::{
    BorrowedOperation, Outcome, OwnedOutcomes, blocking_pop_outcomes,
};
use super::vocabulary::routing::shard_of;
use super::vocabulary::unit::Operations;
use super::vocabulary::unit_address::UnitAddress;
use super::wakers::{DeferredWakers, WakerSlot};
use crate::runtime::cores::{CoreId, Mailbox};
use clock::Clock;
#[cfg(test)]
pub(super) use clock::ManualClock;
pub(crate) use clock::PhysicalClock;
use coordinator::{Coordinator, Effects};
use message::Body;
pub(crate) use message::Message;
#[cfg(test)]
pub(crate) use message::MessageKind;
#[cfg(test)]
pub(super) use message::Observed;
use participant::{Participant, Reports};
use single_core::{NeverRead, NoPeers};

/// 本核的协调者与参与者、两侧共用的时钟与观察者、本核的队列，以及核号、核数与通往别的核的邮箱。
pub(super) struct Site {
    /// 本核的核号，取自邮箱：键在不在本核、消息发不发往本核都据此判定。
    here: CoreId,
    /// 核数（含本核），取自邮箱：键据此路由到所属的 shard。
    cores: usize,
    mailbox: Rc<dyn Mailbox<Message>>,
    /// 本核的队列：发往本核、还没处理的消息，按发出的次序。
    deliveries: VecDeque<Body>,
    coordinator: Coordinator,
    participant: Participant,
    /// 本核的排序键时钟，协调者与参与者共用。
    clock: Clock,
    /// 本核的观察者，协调者与参与者共用；本核当场执行的单元由站点经它记下。
    observer: Observer,
    /// 扫描任务等 VLL 需要扫描时留下的 waker。
    sweep_waker: WakerSlot,
    /// 本核当场准入完成的单元计数（含当场弹出或入队等待者的本核阻塞弹出）。
    units_local_fast: u64,
}

/// 阻塞弹出当场弹出的结果，或者等结果的待定单元。
pub(super) enum PopOrPending {
    Popped(OwnedOutcomes),
    Pending(UnitAddress),
}

impl Site {
    /// 单核：只有本核，VLL 恒空，只取一个桶。
    pub(super) fn new() -> Self {
        Self::with_mailbox(Rc::new(NoPeers), Rc::new(NeverRead), 0)
    }

    /// `mailbox` 所属的核：核号与核数取自邮箱，排序键的物理时间取自 `physical`，本 shard 的 VLL
    /// 有 `2^bucket_bits` 个桶。
    pub(super) fn with_mailbox(
        mailbox: Rc<dyn Mailbox<Message>>,
        physical: Rc<dyn PhysicalClock>,
        bucket_bits: u32,
    ) -> Self {
        let (here, cores) = (mailbox.core(), mailbox.cores());
        Self {
            here,
            cores,
            mailbox,
            deliveries: VecDeque::new(),
            coordinator: Coordinator::new(here),
            participant: Participant::new(bucket_bits),
            clock: Clock::new(here, cores, physical),
            observer: Observer::new(here),
            sweep_waker: WakerSlot::default(),
            units_local_fast: 0,
        }
    }

    pub(super) fn snapshot(&self) -> EngineSnapshot {
        let (keys, blocked_waiters) = self.participant.shard_counts();
        let coordinator = self.coordinator.snapshot();
        EngineSnapshot {
            keys,
            blocked_waiters,
            pending_units: coordinator.pending_units,
            units_local_fast: self.units_local_fast,
            units_local_contended: coordinator.units_local_contended,
            units_remote_single_shard: coordinator.units_remote_single_shard,
            units_multi_shard: coordinator.units_multi_shard,
            vll_realignments: coordinator.realignments,
            vll: self.participant.vll_snapshot(),
        }
    }

    /// 单元当场准入：键都在本核，并且参与者当场准入它。
    #[inline(always)]
    pub(super) fn admits_locally(&self, operations: &Operations<'_>) -> bool {
        // 只有一个 shard 时键都在本核，VLL 恒空（见模块文档）：不必散列键，也不必判定冲突。
        if self.cores == 1 {
            return true;
        }
        operations
            .iter()
            .all(|operation| shard_of(operation.key(), self.cores) == self.here)
            && self.participant.admits(operations)
    }

    /// 本核当场准入的单元开始执行：记下执行。
    #[inline(always)]
    pub(super) fn executing_locally(&mut self) {
        self.units_local_fast += 1;
        self.observer.executed(None);
    }

    /// 本核单元的一个操作。[`Self::run_remaining`] 执行余下的操作并收尾。
    #[inline(always)]
    pub(super) fn execute(&mut self, operation: BorrowedOperation<'_>) -> Outcome<&[u8]> {
        self.participant.execute(operation)
    }

    pub(super) fn has_created_lists(&self) -> bool {
        self.participant.has_created_lists()
    }

    /// 执行本核单元余下的操作，再收尾：把单元新建的列表交接给等待者。
    pub(super) fn run_remaining<'k>(
        &mut self,
        remaining: impl IntoIterator<Item = BorrowedOperation<'k>>,
    ) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, _| {
            let reports = site.participant.run_remaining(remaining, &site.observer);
            site.send_reports(reports);
        });
        wakers
    }

    /// 单元不能当场准入：交给协调者，由协调者拆分成各 shard 上的部分并按部分数决定协议，发出的
    /// 请求经本核的队列或邮箱送达。本核的部分也经本核的队列，在返回之前处理。
    pub(super) fn coordinate(
        &mut self,
        operations: Operations<'_>,
    ) -> (UnitAddress, DeferredWakers) {
        self.enter(|site, wakers| {
            let (unit, effects) = site.coordinator.insert_unit(
                &operations,
                site.cores,
                &mut site.clock,
                &site.observer,
            );
            site.follow(unit, effects, wakers);
            unit
        })
    }

    /// 键在本核并且当场准入时弹出，或者在同一步入队等待者；否则交给所属的 shard，由它在准入时
    /// 这样做，结果随 `Pop` 回来。本核的当场弹出不插入待定单元。
    pub(super) fn pop_front_or_wait(&mut self, key: &[u8]) -> (PopOrPending, DeferredWakers) {
        self.enter(|site, wakers| {
            let shard = shard_of(key, site.cores);
            if shard != site.here || !site.participant.admits_pop(key) {
                let key = Bytes::copy_from_slice(key);
                let (unit, effects) =
                    site.coordinator
                        .request_pop_front_or_wait(shard, key, &site.observer);
                site.follow(unit, effects, wakers);
                return PopOrPending::Pending(unit);
            }
            // 参与者入队等待者的同一步，向协调者插入等待者的待定单元。
            site.units_local_fast += 1;
            let Self {
                here,
                participant,
                coordinator,
                observer,
                ..
            } = site;
            let (outcome, reports) = participant.pop_locally(
                key,
                || coordinator.insert_pop_front_or_wait(*here, observer),
                observer,
            );
            site.send_reports(reports);
            match outcome {
                PopOutcome::Popped(popped) => {
                    PopOrPending::Popped(blocking_pop_outcomes(popped.map(Some)))
                }
                PopOutcome::Enqueued(_, unit) => PopOrPending::Pending(unit),
            }
        })
    }

    pub(super) fn poll(
        &mut self,
        unit: UnitAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        self.coordinator.poll(unit, waker)
    }

    pub(super) fn is_waiter(&self, unit: UnitAddress) -> bool {
        self.coordinator.is_waiter(unit)
    }

    /// 取消阻塞弹出的等待：`Cancel` 发往等待者所在的 shard，编号未到时先记下意图。等待者在本核
    /// 时，返回之前结果已定。其余单元没有等待可取消。
    pub(super) fn cancel_wait(&mut self, unit: UnitAddress) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| {
            let effects = site.coordinator.cancel_wait(unit);
            site.follow(unit, effects, wakers);
        });
        wakers
    }

    /// 待定单元脱离句柄：单元照样执行到底，阻塞弹出随之取消等待。
    pub(super) fn abandon(&mut self, unit: UnitAddress) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| {
            let effects = site.coordinator.abandon(unit);
            site.follow(unit, effects, wakers);
        });
        wakers
    }

    /// 别的核经邮箱发来的一条消息。
    pub(super) fn receive(&mut self, from: CoreId, Message(body): Message) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| site.handle(from, body, wakers));
        wakers
    }

    /// 扫描本 shard 的 VLL：授予离开之后变得可授予的排队登记，在同一步处理完。
    pub(super) fn sweep(&mut self) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, _| {
            let reports = site.participant.sweep(&site.observer);
            site.send_reports(reports);
        });
        wakers
    }

    /// 本 shard 需要扫描时就绪：最近一次离开之后仍有排队的登记，并且此后没有扫描过。否则留下
    /// `waker`，入口返回之前需要扫描时唤醒它；换下的 waker 留到借用之外析构。
    pub(super) fn poll_until_sweep_needed(&mut self, waker: &Waker) -> (Poll<()>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        if self.participant.needs_sweep() {
            self.sweep_waker.discard(&mut wakers);
            return (Poll::Ready(()), wakers);
        }
        self.sweep_waker.register(waker, &mut wakers);
        (Poll::Pending, wakers)
    }

    /// 入口：此时本核的队列为空，`step` 发往本核的消息在返回之前处理完。
    fn enter<R>(
        &mut self,
        step: impl FnOnce(&mut Self, &mut DeferredWakers) -> R,
    ) -> (R, DeferredWakers) {
        debug_assert!(self.deliveries.is_empty(), "入口之间本核的队列为空");
        let mut wakers = DeferredWakers::default();
        let result = step(self, &mut wakers);
        self.drain(&mut wakers);
        (result, wakers)
    }

    /// 按发出的次序处理本核的队列，直到队列为空。登记只在入口之内离开，所以入口返回之前 VLL
    /// 需要扫描时唤醒扫描任务。
    fn drain(&mut self, wakers: &mut DeferredWakers) {
        while let Some(body) = self.deliveries.pop_front() {
            self.handle(self.here, body, wakers);
        }
        if self.participant.needs_sweep() {
            self.sweep_waker.wake(wakers);
        }
    }

    /// `from` 发来的一条消息：请求交给参与者，报告交给协调者那里的待定单元。
    fn handle(&mut self, from: CoreId, body: Body, wakers: &mut DeferredWakers) {
        match body {
            Body::Request { unit, request } => {
                debug_assert_eq!(unit.coordinator(), from, "请求来自单元的协调者");
                let reports =
                    self.participant
                        .serve(unit, request, &mut self.clock, &self.observer);
                self.send_reports(reports);
            }
            Body::Report { unit, report } => {
                let effects = self.coordinator.accept(from, unit, report, &mut self.clock);
                self.follow(unit, effects, wakers);
            }
        }
    }

    /// 参与者的报告按次序发往各自单元的协调者。
    fn send_reports(&mut self, reports: Reports) {
        for (unit, report) in reports {
            self.send(unit.coordinator(), Body::Report { unit, report });
        }
    }

    /// 跟进协调者一次状态转移的效果：收下交回的 waker，按次序发出交回的请求。
    fn follow(&mut self, unit: UnitAddress, effects: Effects, wakers: &mut DeferredWakers) {
        wakers.extend(effects.wakers);
        for (to, request) in effects.requests {
            self.send(to, Body::Request { unit, request });
        }
    }

    /// 发往本核的消息排进本核的队列，发往别的核的经邮箱。
    fn send(&mut self, to: CoreId, body: Body) {
        if to == self.here {
            self.deliveries.push_back(body);
        } else {
            self.mailbox.send(to, Message(body));
        }
    }

    #[cfg(test)]
    pub(super) fn is_quiescent(&self) -> bool {
        self.deliveries.is_empty() && self.coordinator.is_empty() && self.participant.is_quiescent()
    }

    #[cfg(test)]
    pub(super) fn check_invariants(&self) {
        self.participant.check_invariants();
    }

    #[cfg(test)]
    pub(super) fn needs_sweep(&self) -> bool {
        self.participant.needs_sweep()
    }
}
