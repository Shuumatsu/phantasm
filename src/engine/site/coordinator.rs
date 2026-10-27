//! 协调者：本核提交、没有当场完成的单元各有一个待定单元，随参与者的报告与句柄的轮询、取消、
//! 析构走状态转移。
//!
//! 协调者只做状态转移，不发消息：要发出的请求随 [`Step`] 交回站点，由站点路由。协议由部分数
//! 决定：只有一个部分的单元发出一条 `Execute`；有多个部分的单元先以同一个排序键在各部分上准入，
//! 各部分都获得授予即到达锁点，此后只读的部分 `Depart`，含写的部分 `Proceed`。
//!
//! 部分遭到拒绝、并且冲突的排序键大于本轮的排序键时，单元以更大的新排序键开始新一轮：遭到拒绝
//! 的部分重新 `Admit`，已登记的部分 `Readmit`；裁决未到的部分过时，裁决到达时以本轮的排序键
//! 补发。协调者不保留操作：重新 `Admit` 用拒绝交还的操作。句柄析构不放弃单元，单元照样走完各轮
//! 直到完成。

use std::mem;
use std::task::{Poll, Waker};

use bytes::Bytes;
use slab::Slab;
use smallvec::{SmallVec, smallvec};

use super::clock::Clock;
use super::message::{OwnedOperations, Report, Request, Verdict};
use crate::engine::deferred_wakers::DeferredWakers;
use crate::engine::observe::Observer;
use crate::engine::operation::{Operation, Outcome, OwnedOutcomes, popped_outcomes};
use crate::engine::routing::Split;
use crate::engine::shard::{PopReply, WaiterId};
use crate::engine::unit::Operations;
use crate::engine::unit_address::UnitAddress;
use crate::runtime::cores::CoreId;
use crate::vll::{RegistrationId, SortKey};

const UNIT_OUTLIVES_HANDLE: &str = "句柄完成或析构之前，它的待定单元一直在协调者的表里";
const REJECTION_IMPLIES_MULTI_CORE: &str = "拒绝只出现在多核部署里，站点随报告交来时钟";

/// 本核的待定单元，按单元地址存取。
pub(super) struct Coordinator {
    here: CoreId,
    units: Slab<PendingUnit>,
    next_generation: u32,
}

struct PendingUnit {
    generation: u32,
    attachment: Attachment,
    phase: Phase,
}

enum Attachment {
    /// 句柄还等着结果；`Some` 是最近一次轮询留下、还没用来唤醒的 waker，唤醒时取走。
    Attached(Option<Waker>),
    /// 句柄取走了结果或已析构：结果无人取，也不唤醒谁。
    Detached,
}

/// 单元走到哪一步；待回复由阶段推出。
enum Phase {
    /// 等各部分的 `Executed`；待回复是结果未到的部分数。只有一个部分的单元发出 `Execute` 之后，
    /// 有多个部分的单元越过锁点之后，都在这一步。
    Gathering(Gathering),
    /// 有多个部分的单元在锁点之前；待回复是还没获得授予的部分数。
    Admitting(Admission),
    /// 阻塞弹出已交给 `shard`（`PopOrWait`），等它的 `Pop`：弹出的结果，或者入队的等待者的编号。
    /// `cancel_requested` 是编号未到时记下的取消意图。
    PopRequested {
        shard: CoreId,
        cancel_requested: bool,
    },
    /// `shard` 上的等待者，`shard` 可以是本核。等交接的 `HandedOff`；发出 `Cancel` 之后也可能
    /// 是 `Cancelled`，两者恰好到一个。
    Waiter {
        shard: CoreId,
        id: WaiterId,
        cancel_sent: bool,
    },
    /// 结果已定，等句柄取走；没有待回复。
    Ready(OwnedOutcomes),
}

/// 拆分的方式与已收到的各部分结果。
struct Gathering {
    split: Split,
    /// 各部分的结果，按部分号；`None` 表示那个部分的结果未到。
    outcomes: SmallVec<[Option<OwnedOutcomes>; 2]>,
}

/// 锁点之前的多 shard 单元：本轮的排序键与各部分的准入。
struct Admission {
    split: Split,
    /// 本轮的排序键，只增不减。
    key: SortKey,
    /// 各部分的准入，按部分号。
    parts: SmallVec<[Part; 2]>,
}

/// 一个部分的准入。部分至多有一个裁决未到的请求。
enum Part {
    /// 带着 `key` 的 `Admit` 或 `Readmit` 已经发出，裁决未到；`key` 小于本轮的排序键时过时。
    Requested { key: SortKey },
    /// 登记以本轮的排序键排队，等 `Granted`。
    Waiting { registration: RegistrationId },
    /// 登记以本轮的排序键获得授予；只读的部分带着授予时读到的结果。
    Granted {
        registration: RegistrationId,
        reads: Option<OwnedOutcomes>,
    },
}

type Requests = SmallVec<[(CoreId, Request); 2]>;

/// 协调者走的一步交回的：留到借用之外处理的 waker，与按次序发出的请求及其目的 shard。
#[must_use = "waker 要在借用之外处理，请求要由站点发出"]
#[derive(Default)]
pub(super) struct Step {
    pub(super) wakers: DeferredWakers,
    pub(super) requests: Requests,
}

impl Step {
    /// 只发出请求、没有 waker 的一步。
    fn requesting(requests: impl IntoIterator<Item = (CoreId, Request)>) -> Self {
        Self {
            wakers: DeferredWakers::default(),
            requests: requests.into_iter().collect(),
        }
    }
}

impl Gathering {
    /// 各部分的结果都还没到。
    fn new(split: Split) -> Self {
        let outcomes = split.shards().iter().map(|_| None).collect();
        Self { split, outcomes }
    }

    /// `shard` 上那个部分的结果。
    fn fill(&mut self, shard: CoreId, outcomes: OwnedOutcomes) {
        let slot = &mut self.outcomes[position(&self.split, shard)];
        debug_assert!(slot.is_none(), "每个部分的结果恰好到一次");
        *slot = Some(outcomes);
    }

    fn missing(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcomes| outcomes.is_none())
            .count()
    }

    /// 取走到齐的各部分结果，按调用顺序排好。
    fn reassemble(&mut self) -> OwnedOutcomes {
        self.split.reassemble(
            self.outcomes
                .drain(..)
                .map(|outcomes| outcomes.expect("各部分的结果都已到齐")),
        )
    }
}

/// `shard` 上那个部分的部分号。
fn position(split: &Split, shard: CoreId) -> usize {
    split
        .shards()
        .iter()
        .position(|&known| known == shard)
        .expect("报告只来自单元涉及的 shard")
}

impl Admission {
    /// 各部分以 `key` 准入：交回发往各部分的 `Admit`，带着部分的操作拷贝。
    fn new(split: Split, key: SortKey, operations: &Operations<'_>) -> (Self, Requests) {
        let requests = (0..split.shards().len())
            .map(|index| {
                let operations = split
                    .part(operations, index)
                    .map(Operation::into_owned)
                    .collect();
                (split.shards()[index], Request::Admit { key, operations })
            })
            .collect();
        let parts = split
            .shards()
            .iter()
            .map(|_| Part::Requested { key })
            .collect();
        (Self { split, key, parts }, requests)
    }

    /// 还没获得授予的部分数。各部分都获得授予时随即越过锁点，所以准入中的单元总有待回复。
    fn ungranted(&self) -> usize {
        self.parts
            .iter()
            .filter(|part| !matches!(part, Part::Granted { .. }))
            .count()
    }

    /// `from` 上那个部分的裁决。
    fn decide(
        &mut self,
        from: CoreId,
        verdict: Verdict,
        clock: Option<&mut Clock>,
        requests: &mut Requests,
    ) {
        let index = position(&self.split, from);
        let Part::Requested { key } = self.parts[index] else {
            unreachable!("裁决只交给在等它的部分")
        };
        let outdated = key < self.key;
        match verdict {
            Verdict::Granted {
                registration,
                reads,
            } if !outdated => {
                self.parts[index] = Part::Granted {
                    registration,
                    reads,
                }
            }
            Verdict::Waiting(registration) if !outdated => {
                self.parts[index] = Part::Waiting { registration };
            }
            // 过时的登记以本轮的排序键重新准入。
            Verdict::Granted { registration, .. } | Verdict::Waiting(registration) => {
                self.request(index, requests, |key| Request::Readmit {
                    registration,
                    key,
                });
            }
            Verdict::Rejected {
                conflict,
                operations,
            } => {
                let clock = clock.expect(REJECTION_IMPLIES_MULTI_CORE);
                clock.observe(conflict);
                if conflict > self.key {
                    self.restart(index, operations, clock, requests);
                } else {
                    assert!(outdated, "拒绝来自排序键更大的已授予登记");
                    // 冲突的登记排在本轮之前：以本轮的排序键重新准入，至多排队。
                    self.request(index, requests, |key| Request::Admit { key, operations });
                }
            }
        }
    }

    /// `from` 上那个部分排队的登记获得授予。
    fn grant(&mut self, from: CoreId, registration: RegistrationId, reads: Option<OwnedOutcomes>) {
        let index = position(&self.split, from);
        match self.parts[index] {
            Part::Waiting {
                registration: waiting,
            } if waiting == registration => {
                self.parts[index] = Part::Granted {
                    registration,
                    reads,
                };
            }
            // 被 `Readmit` 取代的登记的授予：同一条通道上先于那次 `Readmit` 的裁决到达，丢弃。
            Part::Requested { .. } => {}
            Part::Waiting { .. } | Part::Granted { .. } => unreachable!("授予只交给在排队的登记"),
        }
    }

    /// 新一轮：取比此前见过的都大的排序键。遭到拒绝的部分重新 `Admit`；已登记的部分 `Readmit`，
    /// 授予时读到的结果作废；裁决未到的部分不动，它的裁决到达时已经过时。
    fn restart(
        &mut self,
        rejected: usize,
        operations: OwnedOperations,
        clock: &mut Clock,
        requests: &mut Requests,
    ) {
        self.key = clock.next();
        self.request(rejected, requests, |key| Request::Admit { key, operations });
        for index in 0..self.parts.len() {
            if let Part::Waiting { registration } | Part::Granted { registration, .. } =
                self.parts[index]
            {
                self.request(index, requests, |key| Request::Readmit {
                    registration,
                    key,
                });
            }
        }
    }

    /// 给第 `index` 个部分发出带着本轮排序键的请求。
    fn request(
        &mut self,
        index: usize,
        requests: &mut Requests,
        request: impl FnOnce(SortKey) -> Request,
    ) {
        let key = self.key;
        requests.push((self.split.shards()[index], request(key)));
        self.parts[index] = Part::Requested { key };
    }

    /// 锁点：各部分都已获得授予。只读的部分单向 `Depart`，结果已随授予带回；含写的部分
    /// `Proceed`，等它的 `Executed`。
    fn lock(self, requests: &mut Requests) -> Gathering {
        let Self { split, parts, .. } = self;
        let outcomes = split
            .shards()
            .iter()
            .zip(parts)
            .map(|(&shard, part)| {
                let Part::Granted {
                    registration,
                    reads,
                } = part
                else {
                    unreachable!("锁点上各部分都已获得授予")
                };
                let request = match reads {
                    Some(_) => Request::Depart(registration),
                    None => Request::Proceed(registration),
                };
                requests.push((shard, request));
                reads
            })
            .collect();
        Gathering { split, outcomes }
    }
}

impl PendingUnit {
    /// 还会交来的报告数。
    fn replies_due(&self) -> usize {
        match &self.phase {
            Phase::Gathering(gathering) => gathering.missing(),
            Phase::Admitting(admission) => admission.ungranted(),
            Phase::PopRequested { .. } | Phase::Waiter { .. } => 1,
            Phase::Ready(_) => 0,
        }
    }

    fn is_reclaimable(&self) -> bool {
        matches!(self.attachment, Attachment::Detached) && self.replies_due() == 0
    }

    fn accept(&mut self, from: CoreId, report: Report, clock: Option<&mut Clock>) -> Step {
        let mut step = Step::default();
        match (&mut self.phase, report) {
            (Phase::Gathering(gathering), Report::Executed(outcomes)) => {
                gathering.fill(from, outcomes);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut step.wakers);
                }
            }
            (Phase::Admitting(admission), Report::Admission(verdict)) => {
                admission.decide(from, verdict, clock, &mut step.requests);
                self.pass_lock_point(&mut step);
            }
            (
                Phase::Admitting(admission),
                Report::Granted {
                    registration,
                    reads,
                },
            ) => {
                admission.grant(from, registration, reads);
                self.pass_lock_point(&mut step);
            }
            (
                &mut Phase::PopRequested {
                    shard,
                    cancel_requested,
                },
                Report::Pop(reply),
            ) => {
                debug_assert_eq!(shard, from, "Pop 来自阻塞弹出交给的 shard");
                match reply {
                    // 当场的弹出先于任何取消。
                    PopReply::Popped(popped) => {
                        self.settle(popped_outcomes(popped), &mut step.wakers);
                    }
                    PopReply::Enqueued(id) => {
                        self.phase = Phase::Waiter {
                            shard,
                            id,
                            cancel_sent: false,
                        };
                        if cancel_requested {
                            step.requests.extend(self.cancel_wait());
                        }
                        // 单元成为等待者：唤醒句柄，让持有者重新判断 `is_waiter`。
                        self.wake(&mut step.wakers);
                    }
                }
            }
            (Phase::Waiter { .. }, Report::HandedOff(element)) => {
                self.settle(
                    smallvec![Outcome::PopFront(Ok(Some(element)))],
                    &mut step.wakers,
                );
            }
            (
                Phase::Waiter {
                    cancel_sent: true, ..
                },
                Report::Cancelled,
            ) => {
                self.settle(smallvec![Outcome::PopFront(Ok(None))], &mut step.wakers);
            }
            _ => debug_assert!(false, "报告只交给阶段在等它的待定单元"),
        }
        step
    }

    /// 准入中的单元各部分都获得授予时越过锁点，转去汇集含写部分的结果；只读的单元随即定下结果。
    fn pass_lock_point(&mut self, step: &mut Step) {
        match mem::replace(&mut self.phase, Phase::Ready(OwnedOutcomes::new())) {
            Phase::Admitting(admission) if admission.ungranted() == 0 => {
                let mut gathering = admission.lock(&mut step.requests);
                if gathering.missing() == 0 {
                    let outcomes = gathering.reassemble();
                    self.settle(outcomes, &mut step.wakers);
                } else {
                    self.phase = Phase::Gathering(gathering);
                }
            }
            phase => self.phase = phase,
        }
    }

    fn poll(&mut self, waker: &Waker) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        let mut wakers = DeferredWakers::default();
        if let Phase::Ready(outcomes) = &mut self.phase {
            let outcomes = mem::take(outcomes);
            self.detach(&mut wakers);
            return (Poll::Ready(outcomes), wakers);
        }
        let Attachment::Attached(registered) = &mut self.attachment else {
            unreachable!("句柄只轮询附着的待定单元");
        };
        if !registered
            .as_ref()
            .is_some_and(|registered| registered.will_wake(waker))
        {
            wakers.drop_later(registered.replace(waker.clone()));
        }
        (Poll::Pending, wakers)
    }

    /// 发往等待者所在 shard 的 `Cancel`，每个等待者至多一条；编号未到时只记下意图。
    fn cancel_wait(&mut self) -> Option<(CoreId, Request)> {
        match &mut self.phase {
            Phase::PopRequested {
                cancel_requested, ..
            } => {
                *cancel_requested = true;
                None
            }
            Phase::Waiter {
                shard,
                id,
                cancel_sent: cancel_sent @ false,
            } => {
                *cancel_sent = true;
                Some((*shard, Request::Cancel(*id)))
            }
            Phase::Waiter {
                cancel_sent: true, ..
            }
            | Phase::Gathering(_)
            | Phase::Admitting(_)
            | Phase::Ready(_) => None,
        }
    }

    /// 句柄析构：单元照样执行到底，阻塞弹出随之取消等待。
    fn abandon(&mut self) -> Step {
        let mut step = Step::default();
        self.detach(&mut step.wakers);
        step.requests.extend(self.cancel_wait());
        step
    }

    /// 结果已定：附着时唤醒句柄来取；脱离时随即回收。
    fn settle(&mut self, outcomes: OwnedOutcomes, wakers: &mut DeferredWakers) {
        self.phase = Phase::Ready(outcomes);
        self.wake(wakers);
    }

    fn wake(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(waker) = &mut self.attachment {
            wakers.wake_later(waker.take());
        }
    }

    /// 待定单元脱离句柄：句柄留下的 waker 留到借用之外析构。
    fn detach(&mut self, wakers: &mut DeferredWakers) {
        if let Attachment::Attached(waker) =
            mem::replace(&mut self.attachment, Attachment::Detached)
        {
            wakers.drop_later(waker);
        }
    }
}

impl Coordinator {
    pub(super) fn new(here: CoreId) -> Self {
        Self {
            here,
            units: Slab::new(),
            next_generation: 0,
        }
    }

    pub(super) fn here(&self) -> CoreId {
        self.here
    }

    /// 插入附着于句柄的待定单元，协议由部分数决定：只有一个部分时给它一条 `Execute`；有多个部分
    /// 时取 `clock` 的新排序键，给每个部分一条 `Admit`。请求按部分号排列，带着部分的操作拷贝，
    /// 本核的部分也在内。
    pub(super) fn insert_unit(
        &mut self,
        split: Split,
        operations: &Operations<'_>,
        clock: &mut Clock,
    ) -> (UnitAddress, Step) {
        if let &[shard] = split.shards() {
            let part = split
                .part(operations, 0)
                .map(Operation::into_owned)
                .collect();
            let unit = self.insert(Phase::Gathering(Gathering::new(split)));
            return (unit, Step::requesting([(shard, Request::Execute(part))]));
        }
        let (admission, requests) = Admission::new(split, clock.next(), operations);
        let unit = self.insert(Phase::Admitting(admission));
        (unit, Step::requesting(requests))
    }

    /// 插入附着于句柄、阻塞弹出交给 `shard` 的待定单元，交回发往它的 `PopOrWait`。
    pub(super) fn request_pop(&mut self, shard: CoreId, key: Bytes) -> (UnitAddress, Step) {
        let unit = self.insert_pop_requested(shard);
        let step = Step::requesting([(shard, Request::PopOrWait { key })]);
        (unit, step)
    }

    /// 插入附着于句柄、阻塞弹出已交给 `shard` 的待定单元，等它的 `Pop`。
    pub(super) fn insert_pop_requested(&mut self, shard: CoreId) -> UnitAddress {
        self.insert(Phase::PopRequested {
            shard,
            cancel_requested: false,
        })
    }

    /// 插入待定单元，随即记下 `Pending`：先于这个单元一切带地址的事件。
    fn insert(&mut self, phase: Phase) -> UnitAddress {
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(1);
        let slot = self.units.insert(PendingUnit {
            generation,
            attachment: Attachment::Attached(None),
            phase,
        });
        let unit = UnitAddress::new(
            self.here,
            u32::try_from(slot).expect("待定单元数超出 u32"),
            generation,
        );
        // 观察者只是核号，与 here 同源：就地构造，不让协调者另持一份。
        Observer::new(self.here).pending(unit);
        unit
    }

    /// 参与者交来的报告，按阶段走一步；`clock` 是多核部署的时钟，拒绝开启新一轮时要用。待回复
    /// 到齐之前待定单元不会回收，过时的授予又先于取代它的裁决到达，所以报告总能找到它。
    pub(super) fn accept(
        &mut self,
        from: CoreId,
        unit: UnitAddress,
        report: Report,
        clock: Option<&mut Clock>,
    ) -> Step {
        self.transition(unit, |pending| pending.accept(from, report, clock))
            .unwrap_or_else(|| {
                debug_assert!(false, "待回复到齐之前待定单元不会回收");
                Step::default()
            })
    }

    /// 结果已定时取走结果，待定单元脱离句柄；否则留下 `waker`，换下的 waker 留到借用之外析构。
    pub(super) fn poll(
        &mut self,
        unit: UnitAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, DeferredWakers) {
        self.transition(unit, |pending| pending.poll(waker))
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    pub(super) fn is_waiter(&self, unit: UnitAddress) -> bool {
        let pending = self.get(unit).expect(UNIT_OUTLIVES_HANDLE);
        matches!(pending.phase, Phase::Waiter { .. })
    }

    /// 取消阻塞弹出的等待：交回发往等待者所在 shard 的 `Cancel`；编号未到时只记下意图，`Pop`
    /// 带着编号到达的那一步再交回。其余单元没有等待可取消。
    pub(super) fn cancel_wait(&mut self, unit: UnitAddress) -> Step {
        self.transition(unit, |pending| Step::requesting(pending.cancel_wait()))
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 句柄在完成之前析构：待定单元脱离句柄，单元照样执行到底，阻塞弹出随之取消等待。
    pub(super) fn abandon(&mut self, unit: UnitAddress) -> Step {
        self.transition(unit, PendingUnit::abandon)
            .expect(UNIT_OUTLIVES_HANDLE)
    }

    /// 在地址所指的待定单元上走一步，之后它脱离句柄、也没有待回复时回收。槽位空着或别的待定
    /// 单元已复用这个槽位时返回 `None`。
    fn transition<R>(
        &mut self,
        unit: UnitAddress,
        step: impl FnOnce(&mut PendingUnit) -> R,
    ) -> Option<R> {
        let pending = self.get_mut(unit)?;
        let result = step(pending);
        if pending.is_reclaimable() {
            self.units.remove(unit.slot() as usize);
        }
        Some(result)
    }

    fn get(&self, unit: UnitAddress) -> Option<&PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    fn get_mut(&mut self, unit: UnitAddress) -> Option<&mut PendingUnit> {
        debug_assert_eq!(unit.coordinator(), self.here, "待定单元只在协调者上访问");
        self.units
            .get_mut(unit.slot() as usize)
            .filter(|pending| pending.generation == unit.generation())
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::task::{Poll, Waker};

    use bytes::Bytes;
    use smallvec::smallvec;

    use super::{Coordinator, Step};
    use crate::engine::Unit;
    use crate::engine::deferred_wakers::DeferredWakers;
    use crate::engine::operation::{Outcome, OwnedOutcomes};
    use crate::engine::routing::{Split, key_on};
    use crate::engine::shard::{BlockingPopKey, PopReply, Shard, WaiterId};
    use crate::engine::site::clock::{Clock, ManualClock};
    use crate::engine::site::message::{OwnedOperations, Report, Request, Verdict};
    use crate::engine::unit_address::UnitAddress;
    use crate::runtime::cores::CoreId;
    use crate::runtime::testing::Flag;
    use crate::vll::{RegistrationId, SortKey, Vll};

    const HERE: CoreId = CoreId::new(0);
    const SHARD: CoreId = CoreId::new(1);

    fn waiter_id() -> WaiterId {
        let mut shard = Shard::new();
        let PopReply::Enqueued(id) =
            shard.pop_front_or_wait(BlockingPopKey::Borrowed(b"list"), || ())
        else {
            panic!("空列表入队等待者")
        };
        id
    }

    /// 这些测试里一步交回的请求至多一条，只会是取消：给出它发往的 shard 与等待者编号。
    fn cancel_of(requests: &[(CoreId, Request)]) -> Option<(CoreId, WaiterId)> {
        match requests {
            [] => None,
            [(shard, Request::Cancel(id))] => Some((*shard, *id)),
            _ => panic!("一步至多交回一条取消"),
        }
    }

    /// 以标志 waker 轮询一次还没定下结果的单元。
    fn flagged(coordinator: &mut Coordinator, unit: UnitAddress) -> Arc<Flag> {
        let flag = Arc::new(Flag::default());
        let (polled, wakers) = coordinator.poll(unit, &Waker::from(Arc::clone(&flag)));
        assert!(polled.is_pending());
        apply(wakers);
        flag
    }

    fn apply(wakers: DeferredWakers) {
        let cell = RefCell::new(());
        wakers.apply_after_releasing(cell.borrow_mut());
    }

    fn taken(coordinator: &mut Coordinator, unit: UnitAddress) -> OwnedOutcomes {
        let (Poll::Ready(outcomes), wakers) = coordinator.poll(unit, Waker::noop()) else {
            panic!("结果已定")
        };
        apply(wakers);
        outcomes
    }

    #[test]
    fn a_cancel_requested_before_the_waiter_id_is_forwarded_when_it_arrives() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
        let flag = flagged(&mut coordinator, unit);

        let Step { wakers, requests } = coordinator.cancel_wait(unit);
        assert!(wakers.is_empty());
        assert_eq!(cancel_of(&requests), None, "编号未到，只记下意图");
        let id = waiter_id();
        let Step { wakers, requests } =
            coordinator.accept(SHARD, unit, Report::Pop(PopReply::Enqueued(id)), None);
        assert_eq!(
            cancel_of(&requests),
            Some((SHARD, id)),
            "编号一到就转发取消"
        );
        apply(wakers);
        assert!(flag.is_set(), "单元成为等待者时唤醒句柄");
        assert!(coordinator.is_waiter(unit));
        let Step { wakers, requests } = coordinator.cancel_wait(unit);
        assert!(wakers.is_empty());
        assert_eq!(cancel_of(&requests), None, "取消只转发一次");

        let flag = flagged(&mut coordinator, unit);
        let Step { wakers, requests } = coordinator.accept(SHARD, unit, Report::Cancelled, None);
        assert_eq!(cancel_of(&requests), None);
        apply(wakers);
        assert!(flag.is_set(), "结果定下时唤醒句柄");
        assert!(matches!(
            taken(&mut coordinator, unit).as_slice(),
            [Outcome::PopFront(Ok(None))]
        ));
        assert!(coordinator.is_empty(), "取走结果即回收");
    }

    #[test]
    fn a_detached_unit_never_wakes_and_is_reclaimed_once_no_replies_are_due() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
        let flag = flagged(&mut coordinator, unit);

        let Step { wakers, requests } = coordinator.abandon(unit);
        assert_eq!(cancel_of(&requests), None, "编号未到，只记下意图");
        assert!(!wakers.is_empty(), "句柄留下的 waker 交回析构");
        apply(wakers);
        assert!(!flag.is_set(), "析构句柄不唤醒");

        let id = waiter_id();
        let Step { wakers, requests } =
            coordinator.accept(SHARD, unit, Report::Pop(PopReply::Enqueued(id)), None);
        assert_eq!(cancel_of(&requests), Some((SHARD, id)));
        assert!(wakers.is_empty(), "脱离句柄的待定单元不唤醒");
        assert!(!coordinator.is_empty(), "等交接或取消的回复");

        let Step { wakers, requests } = coordinator.accept(
            SHARD,
            unit,
            Report::HandedOff(Bytes::from_static(b"a")),
            None,
        );
        assert!(wakers.is_empty() && requests.is_empty());
        assert!(coordinator.is_empty(), "结果已定、没有待回复，随即回收");
    }

    #[test]
    fn a_ready_unit_is_reclaimed_as_soon_as_it_is_detached() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
        let Step { wakers, requests } = coordinator.accept(
            SHARD,
            unit,
            Report::Pop(PopReply::Popped(Ok(Bytes::from_static(b"a")))),
            None,
        );
        assert!(wakers.is_empty() && requests.is_empty());
        assert!(!coordinator.is_waiter(unit), "当场弹出不入队等待者");

        let Step { wakers, requests } = coordinator.abandon(unit);
        assert!(wakers.is_empty() && requests.is_empty());
        assert!(coordinator.is_empty(), "结果随脱离句柄的待定单元丢弃");
    }

    #[test]
    fn polling_keeps_a_waker_that_will_wake_and_hands_back_a_replaced_one() {
        let mut coordinator = Coordinator::new(HERE);
        let unit = coordinator.insert_pop_requested(SHARD);
        let flag = Arc::new(Flag::default());
        let waker = Waker::from(Arc::clone(&flag));

        let (_, wakers) = coordinator.poll(unit, &waker);
        assert!(wakers.is_empty());
        let (_, wakers) = coordinator.poll(unit, &waker);
        assert!(wakers.is_empty(), "同一个 waker 不换");
        let (_, wakers) = coordinator.poll(unit, Waker::noop());
        assert!(!wakers.is_empty(), "换下的 waker 交回析构");
        apply(wakers);
        assert!(!flag.is_set());

        let Step { wakers, requests } = coordinator.abandon(unit);
        assert_eq!(cancel_of(&requests), None);
        apply(wakers);
    }

    /// 准入中的单元发出的请求，便于比较。
    #[derive(Debug, PartialEq)]
    enum Sent {
        Admit(SortKey),
        Readmit(RegistrationId, SortKey),
        Proceed(RegistrationId),
        Depart(RegistrationId),
    }

    fn sent(requests: &[(CoreId, Request)]) -> Vec<(usize, Sent)> {
        requests
            .iter()
            .map(|(shard, request)| {
                let sent = match request {
                    Request::Admit { key, .. } => Sent::Admit(*key),
                    Request::Readmit { registration, key } => Sent::Readmit(*registration, *key),
                    Request::Proceed(registration) => Sent::Proceed(*registration),
                    Request::Depart(registration) => Sent::Depart(*registration),
                    _ => panic!("多 shard 单元只发准入、锁点与离开的请求"),
                };
                (shard.index(), sent)
            })
            .collect()
    }

    /// 本核协调、各部分依次落在 `shards` 上的多 shard 单元，各部分都是一个 `Set`；本核的时钟
    /// 从物理时间 0 起。
    struct Scenario {
        coordinator: Coordinator,
        clock: Clock,
        unit: UnitAddress,
    }

    impl Scenario {
        /// 插入单元，返回各部分的首轮 `Admit` 与它们的排序键。
        fn new(cores: usize, shards: &[usize]) -> (Self, Vec<(usize, Sent)>, SortKey) {
            let keys: Vec<String> = shards
                .iter()
                .map(|&shard| key_on(cores, shard, "key"))
                .collect();
            let mut unit = Unit::with_capacity(keys.len());
            for key in &keys {
                unit.set(key.as_bytes(), b"v");
            }
            let operations = unit.into_operations();
            let mut coordinator = Coordinator::new(HERE);
            let mut clock = Clock::new(HERE, cores, Rc::new(ManualClock::default()));
            let split = Split::route(&operations, cores);
            let (unit, Step { wakers, requests }) =
                coordinator.insert_unit(split, &operations, &mut clock);
            assert!(wakers.is_empty());
            let admits = sent(&requests);
            let Some((_, Sent::Admit(key))) = admits.first() else {
                panic!("多 shard 单元先准入")
            };
            let key = *key;
            let scenario = Self {
                coordinator,
                clock,
                unit,
            };
            (scenario, admits, key)
        }

        /// `shard` 交来报告，返回这一步发出的请求；结果定下时没有 waker 可唤醒。
        #[track_caller]
        fn report(&mut self, shard: usize, report: Report) -> Vec<(usize, Sent)> {
            let Step { wakers, requests } = self.coordinator.accept(
                CoreId::new(shard),
                self.unit,
                report,
                Some(&mut self.clock),
            );
            apply(wakers);
            sent(&requests)
        }

        fn is_ready(&mut self) -> bool {
            let (polled, wakers) = self.coordinator.poll(self.unit, Waker::noop());
            apply(wakers);
            polled.is_ready()
        }
    }

    /// 互不相同的登记编号。
    fn registrations<const N: usize>() -> [RegistrationId; N] {
        let mut vll = Vll::new(0);
        std::array::from_fn(|index| {
            vll.admit(SortKey::new(index as u64), vll.access([]), ())
                .expect("没有访问的登记互不冲突")
                .id
        })
    }

    fn admitted(registration: RegistrationId) -> Report {
        Report::Admission(Verdict::Granted {
            registration,
            reads: None,
        })
    }

    fn rejected(conflict: SortKey) -> Report {
        Report::Admission(Verdict::Rejected {
            conflict,
            operations: OwnedOperations::new(),
        })
    }

    fn stored() -> Report {
        Report::Executed(smallvec![Outcome::Set])
    }

    #[test]
    fn a_follow_up_grant_superseded_by_a_readmit_is_dropped() {
        let (mut scenario, admits, first) = Scenario::new(3, &[1, 2]);
        assert_eq!(admits, [(1, Sent::Admit(first)), (2, Sent::Admit(first))]);
        let [waiting, readmitted, granted] = registrations();

        assert!(
            scenario
                .report(1, Report::Admission(Verdict::Waiting(waiting)))
                .is_empty()
        );
        let conflict = SortKey::new(first.get() + 100);
        let restarted = scenario.report(2, rejected(conflict));
        let [
            (2, Sent::Admit(second)),
            (1, Sent::Readmit(registration, readmit_key)),
        ] = restarted.as_slice()
        else {
            panic!("新一轮：遭到拒绝的部分重新准入，排队的登记重新准入：{restarted:?}")
        };
        assert!(*second > conflict, "新一轮的排序键大于冲突的排序键");
        assert_eq!((*registration, readmit_key), (waiting, second));

        assert!(
            scenario
                .report(
                    1,
                    Report::Granted {
                        registration: waiting,
                        reads: None,
                    },
                )
                .is_empty(),
            "被 Readmit 取代的登记的授予丢弃"
        );
        assert!(scenario.report(1, admitted(readmitted)).is_empty());
        assert!(!scenario.is_ready(), "另一个部分还没获得授予");
        assert_eq!(
            scenario.report(2, admitted(granted)),
            [(1, Sent::Proceed(readmitted)), (2, Sent::Proceed(granted))],
            "锁点用重新准入得到的登记"
        );
        assert!(scenario.report(1, stored()).is_empty());
        assert!(scenario.report(2, stored()).is_empty());
        assert!(scenario.is_ready());
        assert!(scenario.coordinator.is_empty());
    }

    #[test]
    fn outdated_verdicts_are_requested_again_at_the_current_key() {
        let (mut scenario, _, first) = Scenario::new(4, &[1, 2, 3]);
        let [waiting, granted, readmitted, admitted_again] = registrations();

        let restarted = scenario.report(1, rejected(SortKey::new(first.get() + 100)));
        let [(1, Sent::Admit(second))] = restarted.as_slice() else {
            panic!("其余部分的裁决未到，只有遭到拒绝的部分重新准入：{restarted:?}")
        };
        let second = *second;
        assert_eq!(
            scenario.report(2, Report::Admission(Verdict::Waiting(waiting))),
            [(2, Sent::Readmit(waiting, second))],
            "过时的排队登记以本轮的排序键重新准入"
        );
        let behind = SortKey::new(first.get() + 1);
        assert!(first < behind && behind < second);
        assert_eq!(
            scenario.report(3, rejected(behind)),
            [(3, Sent::Admit(second))],
            "过时的拒绝来自本轮之前的登记：以本轮的排序键重新准入，不开新一轮"
        );
        assert!(scenario.report(1, admitted(granted)).is_empty());
        assert!(scenario.report(2, admitted(readmitted)).is_empty());
        assert_eq!(
            scenario.report(3, admitted(admitted_again)),
            [
                (1, Sent::Proceed(granted)),
                (2, Sent::Proceed(readmitted)),
                (3, Sent::Proceed(admitted_again)),
            ]
        );
    }

    #[test]
    fn an_outdated_rejection_from_a_later_key_starts_a_new_round() {
        let (mut scenario, _, first) = Scenario::new(4, &[1, 2, 3]);
        let [granted, registration] = registrations();

        let restarted = scenario.report(1, rejected(SortKey::new(first.get() + 100)));
        let [(1, Sent::Admit(second))] = restarted.as_slice() else {
            panic!("只有遭到拒绝的部分重新准入：{restarted:?}")
        };
        let second = *second;
        assert!(scenario.report(1, admitted(granted)).is_empty());
        let later = SortKey::new(second.get() + 100);
        let restarted = scenario.report(2, rejected(later));
        let [
            (2, Sent::Admit(third)),
            (1, Sent::Readmit(readmitted, readmit_key)),
        ] = restarted.as_slice()
        else {
            panic!("过时的拒绝来自本轮之后的登记：开新一轮，已授予的部分重新准入：{restarted:?}")
        };
        assert!(*third > later);
        assert_eq!((*readmitted, readmit_key), (granted, third));
        assert_eq!(
            scenario.report(3, admitted(registration)),
            [(3, Sent::Readmit(registration, *third))],
            "第三个部分的裁决此时也已过时"
        );
    }

    #[test]
    fn the_lock_point_departs_read_only_parts_and_proceeds_the_rest() {
        let (mut scenario, _, _) = Scenario::new(4, &[1, 2, 3]);
        let [one, two, three] = registrations();
        let reads = |value: &'static [u8]| -> Option<OwnedOutcomes> {
            Some(smallvec![Outcome::Get(Ok(Some(Bytes::from_static(value))))])
        };

        let read_only = |registration, value| {
            Report::Admission(Verdict::Granted {
                registration,
                reads: reads(value),
            })
        };
        assert!(scenario.report(1, read_only(one, b"1")).is_empty());
        assert!(scenario.report(2, admitted(two)).is_empty());
        assert_eq!(
            scenario.report(3, read_only(three, b"3")),
            [
                (1, Sent::Depart(one)),
                (2, Sent::Proceed(two)),
                (3, Sent::Depart(three)),
            ]
        );
        assert!(!scenario.is_ready(), "等含写部分的 Executed");
        assert!(scenario.report(2, stored()).is_empty());
        let (Poll::Ready(outcomes), wakers) =
            scenario.coordinator.poll(scenario.unit, Waker::noop())
        else {
            panic!("含写部分的 Executed 到了，结果已定")
        };
        apply(wakers);
        assert!(matches!(
            outcomes.as_slice(),
            [
                Outcome::Get(Ok(Some(one))),
                Outcome::Set,
                Outcome::Get(Ok(Some(three))),
            ] if one == "1" && three == "3"
        ));
        assert!(scenario.coordinator.is_empty());
    }

    #[test]
    fn a_read_only_unit_settles_at_the_lock_point_and_wakes_its_handle() {
        let (mut scenario, _, _) = Scenario::new(3, &[1, 2]);
        let flag = flagged(&mut scenario.coordinator, scenario.unit);
        let [one, two] = registrations();
        let read = |registration| {
            Report::Admission(Verdict::Granted {
                registration,
                reads: Some(smallvec![Outcome::Get(Ok(None))]),
            })
        };
        assert!(scenario.report(1, read(one)).is_empty());
        assert!(!flag.is_set());
        assert_eq!(
            scenario.report(2, read(two)),
            [(1, Sent::Depart(one)), (2, Sent::Depart(two))]
        );
        assert!(flag.is_set(), "只读的单元在锁点定下结果");
        assert!(scenario.is_ready());
        assert!(scenario.coordinator.is_empty(), "Depart 不回复，没有待回复");
    }

    #[test]
    fn a_detached_unit_runs_through_a_new_round_to_completion() {
        let (mut scenario, _, first) = Scenario::new(3, &[1, 2]);
        let [granted, readmitted, other] = registrations();
        let Step { wakers, requests } = scenario.coordinator.abandon(scenario.unit);
        assert!(
            wakers.is_empty() && requests.is_empty(),
            "句柄析构不放弃准入"
        );

        assert!(scenario.report(1, admitted(granted)).is_empty());
        let restarted = scenario.report(2, rejected(SortKey::new(first.get() + 100)));
        let [(2, Sent::Admit(second)), (1, Sent::Readmit(_, _))] = restarted.as_slice() else {
            panic!("脱离句柄的单元照样开新一轮：{restarted:?}")
        };
        assert!(*second > first);
        assert!(scenario.report(1, admitted(readmitted)).is_empty());
        assert_eq!(
            scenario.report(2, admitted(other)),
            [(1, Sent::Proceed(readmitted)), (2, Sent::Proceed(other))]
        );
        assert!(scenario.report(1, stored()).is_empty());
        assert!(!scenario.coordinator.is_empty(), "还差一个部分的 Executed");
        assert!(scenario.report(2, stored()).is_empty());
        assert!(
            scenario.coordinator.is_empty(),
            "结果已定、没有待回复，脱离句柄的单元随即回收"
        );
    }
}
