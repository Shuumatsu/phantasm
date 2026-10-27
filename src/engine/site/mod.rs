//! 站点：本核的协调者与参与者，以及两者之间的路由。
//!
//! 协调者一侧为本核提交、没有当场完成的单元保留待定单元；参与者一侧经本 shard 的 VLL 准入收到
//! 的请求，获得授予时执行。两侧之间只经 [`Site::send`] 收发消息：发往本核的排进本核的队列，发往
//! 别的核的经邮箱。发往同一个核的消息按发出的次序处理，目的地是本核还是别的核都一样。
//!
//! 每个入口返回之前按次序处理本核的队列，直到队列为空：处理一条消息时再发往本核的消息排在
//! 队尾，不递归处理。所以入口之间本核的队列总是空的。
//!
//! 多核部署时站点持有本 shard 的 VLL 与本核的排序键时钟。单核部署不分配两者：单元的键都在本核，
//! 也没有别的核的单元登记，所以单元都当场准入。

mod clock;
mod coordinator;
mod message;
mod participant;
mod unit_address;

use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::Bytes;

use super::deferred_wakers::DeferredWakers;
use super::operation::{Operation, Outcome, OwnedOutcomes, popped_outcomes};
use super::routing::{Split, shard_of};
use super::shard::{BlockingPopKey, PopReply, Shard};
use super::two_field_vec::TwoFieldVec;
#[cfg(test)]
use crate::engine::testing::{self, EventKind};
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;
use crate::vll::{self, Vll};
use clock::Clock;
pub use clock::{MonotonicClock, PhysicalClock};
use coordinator::{Coordinator, Step};
pub use message::Message;
use message::{Body, Report, Request};
#[cfg(test)]
pub(crate) use message::{MessageKind, Observed};
use participant::{Participant, Registration, Reports, accessing, conflict, popping};
pub(in crate::engine) use unit_address::UnitAddress;
#[cfg(test)]
pub(crate) use unit_address::UnitTag;

/// 本核的 shard、协调者与本核的队列；多核部署时还有核数、通往别的核的邮箱、VLL 与时钟。shard
/// 上的等待者是单元地址。
pub(in crate::engine) struct Site {
    shard: Shard<UnitAddress>,
    coordinator: Coordinator,
    /// 本核的队列：发往本核、还没处理的消息，按发出的次序。
    deliveries: VecDeque<Body>,
    multi_core: Option<MultiCore>,
}

/// 多核部署：核数（含本核）把键路由到所属的 shard，发往别的核的请求与报告都经邮箱。
struct MultiCore {
    cores: usize,
    mailbox: Rc<dyn Mailbox<Message>>,
    /// 本 shard 在途的登记。
    vll: Vll<Registration>,
    /// 本核的排序键时钟，协调者与参与者共用。
    clock: Clock,
    /// 扫描任务等 VLL 需要扫描时留下的 waker。
    sweep_waker: Option<Waker>,
}

/// 阻塞弹出当场弹出的结果，或者等结果的待定单元。
pub(in crate::engine) enum PopOrPending {
    Popped(OwnedOutcomes),
    Pending(UnitAddress),
}

const REMOTE_IMPLIES_MULTI_CORE: &str = "远端的部分、等待者与消息只出现在多核部署里";
const ADMISSION_IMPLIES_MULTI_CORE: &str =
    "单核部署的单元都当场准入，取消之外的请求只出现在多核部署里";

impl Site {
    pub(in crate::engine) fn new() -> Self {
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(CoreId::new(0)),
            deliveries: VecDeque::new(),
            multi_core: None,
        }
    }

    /// 多核部署中的一个核：核号与核数取自邮箱，排序键的物理时间取自 `physical`。
    pub(in crate::engine) fn with_mailbox(
        mailbox: Rc<dyn Mailbox<Message>>,
        physical: Rc<dyn PhysicalClock>,
    ) -> Self {
        let (here, cores) = (mailbox.core(), mailbox.cores());
        Self {
            shard: Shard::new(),
            coordinator: Coordinator::new(here),
            deliveries: VecDeque::new(),
            multi_core: Some(MultiCore {
                cores,
                mailbox,
                vll: Vll::new(vll::BUCKET_BITS),
                clock: Clock::new(here, cores, physical),
                sweep_waker: None,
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
        let ((), wakers) = self.enter(|site, _| {
            for operation in remaining {
                site.shard.execute(operation);
            }
            let mut reports = Reports::new();
            participant::finish(&mut site.shard, site.coordinator.here(), &mut reports);
            site.send_reports(reports);
        });
        wakers
    }

    /// 单元当场准入：键都在本核，并且本 shard 的 VLL 为空或与在途的登记都不冲突。单核部署总是
    /// 当场准入。
    #[inline(always)]
    pub(in crate::engine) fn admits_locally(
        &self,
        operations: &TwoFieldVec<Operation<'_>>,
    ) -> bool {
        let Some(multi_core) = &self.multi_core else {
            return true;
        };
        let here = self.coordinator.here();
        operations
            .items()
            .all(|operation| shard_of(operation.key(), multi_core.cores) == here)
            // 探测只拿到各项的副本，拿不到 `TwoFieldVec` 的地址：它才能留在寄存器里。
            && conflict(&multi_core.vll, || operations.items().map(accessing)).is_none()
    }

    /// 单元不能当场准入：拆分之后交给协调者，由协调者按部分数决定协议，发出的请求经本核的队列或
    /// 邮箱送达。本核的部分也经本核的队列，在返回之前处理。
    pub(in crate::engine) fn coordinate(
        &mut self,
        operations: TwoFieldVec<Operation<'_>>,
    ) -> (UnitAddress, DeferredWakers) {
        let cores = self
            .multi_core
            .as_ref()
            .expect(ADMISSION_IMPLIES_MULTI_CORE)
            .cores;
        // `Split::route` 重算 `admits_locally` 算过的散列：只发生在冷路径上，开销远小于跨核往返。
        let split = Split::route(&operations, cores);
        self.enter(|site, wakers| {
            let clock = &mut site
                .multi_core
                .as_mut()
                .expect(ADMISSION_IMPLIES_MULTI_CORE)
                .clock;
            let (unit, step) = site.coordinator.insert_unit(split, &operations, clock);
            site.follow(unit, step, wakers);
            unit
        })
    }

    /// 键在本核并且当场准入时弹出，或者在同一步入队等待者；否则交给所属的 shard，由它在准入时
    /// 这样做，结果随 `Pop` 回来。本核的当场弹出不插入待定单元。
    pub(in crate::engine) fn pop_front_or_wait(
        &mut self,
        key: &[u8],
    ) -> (PopOrPending, DeferredWakers) {
        self.enter(|site, wakers| {
            let here = site.coordinator.here();
            if let Some(multi_core) = &site.multi_core {
                let shard = shard_of(key, multi_core.cores);
                if shard != here || conflict(&multi_core.vll, || [popping(key)]).is_some() {
                    let key = Bytes::copy_from_slice(key);
                    let (unit, step) = site.coordinator.request_pop(shard, key);
                    site.follow(unit, step, wakers);
                    return PopOrPending::Pending(unit);
                }
            }
            let mut inserted = None;
            let reply = site
                .shard
                .pop_front_or_wait(BlockingPopKey::Borrowed(key), || {
                    let unit = site.coordinator.insert_pop_requested(here);
                    inserted = Some(unit);
                    unit
                });
            #[cfg(test)]
            testing::record(here, inserted, participant::pop_event(&reply));
            let id = match reply {
                PopReply::Popped(popped) => return PopOrPending::Popped(popped_outcomes(popped)),
                PopReply::Enqueued(id) => id,
            };
            let unit = inserted.expect("入队等待者时插入了待定单元");
            let report = Report::Pop(PopReply::Enqueued(id));
            site.send(here, Body::Report { unit, report });
            PopOrPending::Pending(unit)
        })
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

    /// 取消阻塞弹出的等待：`Cancel` 发往等待者所在的 shard，编号未到时先记下意图。等待者在本核
    /// 时，返回之前结果已定。其余单元没有等待可取消。
    pub(in crate::engine) fn cancel_wait(&mut self, unit: UnitAddress) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| {
            let step = site.coordinator.cancel_wait(unit);
            site.follow(unit, step, wakers);
        });
        wakers
    }

    /// 待定单元脱离句柄：单元照样执行到底，阻塞弹出随之取消等待。
    pub(in crate::engine) fn abandon(&mut self, unit: UnitAddress) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| {
            let step = site.coordinator.abandon(unit);
            site.follow(unit, step, wakers);
        });
        wakers
    }

    /// 别的核经邮箱发来的一条消息。
    pub(in crate::engine) fn receive(
        &mut self,
        from: CoreId,
        Message(body): Message,
    ) -> DeferredWakers {
        let ((), wakers) = self.enter(|site, wakers| site.handle(from, body, wakers));
        wakers
    }

    /// 扫描本 shard 的 VLL：授予离开之后变得可授予的排队登记，在同一步处理完。单核部署没有
    /// VLL，什么也不做。
    pub(in crate::engine) fn sweep(&mut self) -> DeferredWakers {
        if self.multi_core.is_none() {
            return DeferredWakers::default();
        }
        let ((), wakers) = self.enter(|site, _| {
            let reports = site.participant().sweep();
            site.send_reports(reports);
        });
        wakers
    }

    /// 本 shard 需要扫描时就绪：最近一次离开之后仍有排队的登记，并且此后没有扫描过。否则留下
    /// `waker`，入口返回之前需要扫描时唤醒它；换下的 waker 留到借用之外析构。单核部署从不就绪。
    pub(in crate::engine) fn poll_sweep_needed(
        &mut self,
        waker: &Waker,
    ) -> (Poll<()>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        let Some(multi_core) = &mut self.multi_core else {
            return (Poll::Pending, wakers);
        };
        let registered = &mut multi_core.sweep_waker;
        if multi_core.vll.needs_sweep() {
            wakers.drop_later(registered.take());
            return (Poll::Ready(()), wakers);
        }
        if !registered
            .as_ref()
            .is_some_and(|registered| registered.will_wake(waker))
        {
            wakers.drop_later(registered.replace(waker.clone()));
        }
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
        let here = self.coordinator.here();
        while let Some(body) = self.deliveries.pop_front() {
            self.handle(here, body, wakers);
        }
        if let Some(multi_core) = &mut self.multi_core
            && multi_core.vll.needs_sweep()
        {
            wakers.wake_later(multi_core.sweep_waker.take());
        }
    }

    /// `from` 发来的一条消息：请求由参与者一侧处理，报告交给协调者那里的待定单元。
    fn handle(&mut self, from: CoreId, body: Body, wakers: &mut DeferredWakers) {
        match body {
            Body::Request { unit, request } => {
                debug_assert_eq!(unit.coordinator(), from, "请求来自单元的协调者");
                self.serve(unit, request);
            }
            Body::Report { unit, report } => {
                let clock = self
                    .multi_core
                    .as_mut()
                    .map(|multi_core| &mut multi_core.clock);
                let step = self.coordinator.accept(from, unit, report, clock);
                self.follow(unit, step, wakers);
            }
        }
    }

    /// 参与者一侧：请求经 VLL 准入，报告发回单元的协调者。取消只动等待者，不经 VLL。
    fn serve(&mut self, unit: UnitAddress, request: Request) {
        let reports = match request {
            Request::Execute(operations) => self.participant().execute(unit, operations),
            Request::PopOrWait { key } => self.participant().pop_or_wait(unit, key),
            Request::Admit { key, operations } => self.participant().admit(unit, key, operations),
            Request::Readmit { registration, key } => self.participant().readmit(registration, key),
            Request::Proceed(registration) => self.participant().proceed(registration),
            Request::Depart(registration) => self.participant().depart(registration),
            Request::Cancel(id) => {
                // 取消落空时交接的 `HandedOff` 已经先发出，不回复。
                let Some(cancelled) = self.shard.cancel(id) else {
                    #[cfg(test)]
                    testing::record(self.coordinator.here(), Some(unit), EventKind::CancelMissed);
                    return;
                };
                debug_assert_eq!(cancelled, unit, "等待者编号指向发出取消的单元");
                #[cfg(test)]
                testing::record(self.coordinator.here(), Some(unit), EventKind::Cancelled);
                Reports::from_iter([(unit, Report::Cancelled)])
            }
        };
        self.send_reports(reports);
    }

    /// 本核的参与者，借用 shard 与 VLL、时钟。
    fn participant(&mut self) -> Participant<'_> {
        let multi_core = self
            .multi_core
            .as_mut()
            .expect(ADMISSION_IMPLIES_MULTI_CORE);
        Participant {
            shard: &mut self.shard,
            vll: &mut multi_core.vll,
            clock: &mut multi_core.clock,
            here: self.coordinator.here(),
            reports: Reports::new(),
        }
    }

    /// 参与者的报告按次序发往各自单元的协调者。
    fn send_reports(&mut self, reports: Reports) {
        for (unit, report) in reports {
            self.send(unit.coordinator(), Body::Report { unit, report });
        }
    }

    /// 协调者走的一步：收下它交回的 waker，按次序发出它交回的请求。
    fn follow(&mut self, unit: UnitAddress, step: Step, wakers: &mut DeferredWakers) {
        wakers.extend(step.wakers);
        for (to, request) in step.requests {
            self.send(to, Body::Request { unit, request });
        }
    }

    /// 发往本核的消息排进本核的队列，发往别的核的经邮箱。
    fn send(&mut self, to: CoreId, body: Body) {
        if to == self.coordinator.here() {
            self.deliveries.push_back(body);
        } else {
            self.multi_core
                .as_ref()
                .expect(REMOTE_IMPLIES_MULTI_CORE)
                .mailbox
                .send(to, Message(body));
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn here(&self) -> CoreId {
        self.coordinator.here()
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_quiescent(&self) -> bool {
        self.deliveries.is_empty()
            && self.coordinator.is_empty()
            && !self.shard.has_waiters()
            && self
                .multi_core
                .as_ref()
                .is_none_or(|multi_core| multi_core.vll.is_empty())
    }

    #[cfg(test)]
    pub(in crate::engine) fn check_invariants(&self) {
        if let Some(multi_core) = &self.multi_core {
            multi_core.vll.check_invariant();
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn needs_sweep(&self) -> bool {
        self.multi_core
            .as_ref()
            .is_some_and(|multi_core| multi_core.vll.needs_sweep())
    }

    /// 本 shard 的 VLL 改用 `2^bucket_bits` 个桶，只在还没有登记时调用。
    #[cfg(test)]
    pub(in crate::engine) fn use_bucket_bits(&mut self, bucket_bits: u32) {
        let multi_core = self.multi_core.as_mut().expect("只有多核部署有 VLL");
        assert!(multi_core.vll.is_empty(), "换用桶数时 VLL 里还没有登记");
        multi_core.vll = Vll::new(bucket_bits);
    }
}
