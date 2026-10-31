//! 测试用的部署与观察夹具。同一线程上的 N 个核共用一个模拟的网络，每核一个 engine 与一个手动的
//! 物理时钟，消息由测试逐条投递，每次投递之后检查接收方的 VLL 不变量。句柄的完成以标志 waker
//! 观察；重入 waker 检查 waker 是否在借用之外唤醒与析构。事件的词汇与记录器在 `observe`，这里
//! 再导出。

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use bytes::Bytes;

pub(crate) use super::observe::{Event, EventKind, Recorder};
use super::site::ManualClock;
pub(crate) use super::site::{MessageKind, Observed};
use super::vocabulary::operation::{BorrowedOperation, Operation};
pub(crate) use super::vocabulary::routing::key_on;
pub(crate) use super::vocabulary::unit_address::UnitTag;
use super::{Elements, Engine, Handle, Message, Outcomes, Submitted, Unit, WrongType};
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::SimulatedNetwork;
use crate::runtime::testing::Flag;

/// 测试部署的桶数：桶足够多，测试里的键几乎不落进同一个桶。少桶的部署经
/// [`Cores::with_bucket_bits`] 建立。
pub(crate) const BUCKET_BITS: u32 = 16;

/// 同一线程上模拟的一组核。
pub(crate) struct Cores {
    network: Rc<SimulatedNetwork<Message>>,
    clocks: Box<[Rc<ManualClock>]>,
    engines: Box<[Engine]>,
}

impl Cores {
    /// 各核的物理时钟都从 0 起，由测试拨动；VLL 取测试部署的桶数。
    pub(crate) fn new(count: usize) -> Self {
        Self::with_bucket_bits(count, BUCKET_BITS)
    }

    /// 同 [`Self::new`]，各核的 VLL 有 `2^bucket_bits` 个桶：桶少时不同的键常常落进同一个桶。
    pub(crate) fn with_bucket_bits(count: usize, bucket_bits: u32) -> Self {
        let network = SimulatedNetwork::new(count);
        let clocks: Box<[Rc<ManualClock>]> = (0..count)
            .map(|_| Rc::new(ManualClock::default()))
            .collect();
        let engines = clocks
            .iter()
            .enumerate()
            .map(|(core, clock)| engine_with(&network, core, Rc::clone(clock), bucket_bits))
            .collect();
        Self {
            network,
            clocks,
            engines,
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.engines.len()
    }

    pub(crate) fn engine(&self, core: usize) -> &Engine {
        &self.engines[core]
    }

    /// `core` 号核的物理时钟：拨动它决定这个核此后取的排序键。
    pub(crate) fn clock(&self, core: usize) -> &ManualClock {
        &self.clocks[core]
    }

    pub(crate) fn network(&self) -> &SimulatedNetwork<Message> {
        &self.network
    }

    /// 投递 `from` 发往 `to` 的下一条消息，见 [`deliver`]。
    pub(crate) fn deliver(&self, from: usize, to: usize) -> Option<Observed> {
        deliver(&self.network, from, to, &self.engines[to])
    }

    /// 投递 `from` 发往 `to` 的全部消息，按投递的次序返回它们的种类。
    pub(in crate::engine) fn deliver_kinds(&self, from: usize, to: usize) -> Vec<MessageKind> {
        std::iter::from_fn(|| Some(self.deliver(from, to)?.kind)).collect()
    }

    /// 逐条投递到网络上没有消息为止，投递引发的消息也一并投递。
    pub(crate) fn deliver_all(&self) {
        while let Some(&(from, to)) = self.network.busy_channels().first() {
            self.deliver(from.index(), to.index());
        }
    }

    /// 投递全部消息、扫描需要扫描的核，直到网络上没有消息，也没有核需要扫描。每次投递与扫描
    /// 之后检查接收方或扫描的核的 VLL 不变量。
    pub(in crate::engine) fn settle(&self) {
        loop {
            self.deliver_all();
            let sweeping: Vec<&Engine> = self
                .engines
                .iter()
                .filter(|engine| engine.needs_sweep())
                .collect();
            if sweeping.is_empty() {
                return;
            }
            for engine in sweeping {
                engine.sweep();
                engine.check_invariants();
            }
        }
    }

    /// 落在 `shard` 号 shard 上的键，见 [`key_on`]。
    pub(crate) fn key_on(&self, shard: usize, name: &str) -> String {
        key_on(self.count(), shard, name)
    }

    /// 网络上没有消息，每个核的队列为空，也没有待定单元、等待者与登记。
    pub(crate) fn are_quiescent(&self) -> bool {
        self.network.is_empty() && self.engines.iter().all(Engine::is_quiescent)
    }

    /// 每个核的 VLL 不变量都成立。
    pub(crate) fn check_invariants(&self) {
        for engine in &self.engines {
            engine.check_invariants();
        }
    }
}

/// `network` 上 `core` 号核的 engine，物理时钟从 0 起，VLL 取测试部署的桶数。
pub(crate) fn engine_on(network: &Rc<SimulatedNetwork<Message>>, core: usize) -> Engine {
    engine_with(network, core, Rc::new(ManualClock::default()), BUCKET_BITS)
}

/// `network` 上 `core` 号核的 engine，物理时钟取 `clock`，VLL 有 `2^bucket_bits` 个桶。
fn engine_with(
    network: &Rc<SimulatedNetwork<Message>>,
    core: usize,
    clock: Rc<ManualClock>,
    bucket_bits: u32,
) -> Engine {
    Engine::with_mailbox(
        Rc::new(network.mailbox(CoreId::new(core))),
        clock,
        bucket_bits,
    )
}

/// 把 `from` 发往 `to` 的下一条消息交给 `to` 号核的 `engine`，再检查它的 VLL 不变量：不变量
/// 定义在入口的边界上，投递是一次完整的入口。返回投递之前看到的种类与单元；通道为空时返回
/// `None`。
pub(crate) fn deliver(
    network: &SimulatedNetwork<Message>,
    from: usize,
    to: usize,
    engine: &Engine,
) -> Option<Observed> {
    let (from, to) = (CoreId::new(from), CoreId::new(to));
    let message = network.take(from, to)?;
    let observed = message.observe();
    engine.receive(from, message);
    engine.check_invariants();
    Some(observed)
}

thread_local! {
    /// 重入 waker 唤醒与析构时调用：借用一次装好的 engine。
    static PROBE: RefCell<Option<Rc<dyn Fn()>>> = const { RefCell::new(None) };
    static REENTRIES: Cell<usize> = const { Cell::new(0) };
}

/// 重入 waker 进入的 engine，只在本线程上：装好时重入计数清零，析构时卸下。
pub(in crate::engine) struct Reentry(());

impl Reentry {
    /// 重入单独的 `engine`。
    pub(in crate::engine) fn engine(engine: &Rc<Engine>) -> Self {
        let engine = Rc::clone(engine);
        Self::install(move || assert_eq!(get(&engine, b"probe"), None))
    }

    /// 重入 `cores` 的 `core` 号核：探测的键落在这个核上，单元当场完成。
    pub(in crate::engine) fn core(cores: &Rc<Cores>, core: usize) -> Self {
        let key = cores.key_on(core, "probe");
        let cores = Rc::clone(cores);
        Self::install(move || assert_eq!(get(cores.engine(core), key.as_bytes()), None))
    }

    fn install(probe: impl Fn() + 'static) -> Self {
        PROBE.set(Some(Rc::new(probe)));
        REENTRIES.set(0);
        Self(())
    }

    /// 装好之后重入的次数。
    pub(in crate::engine) fn count(&self) -> usize {
        REENTRIES.get()
    }
}

impl Drop for Reentry {
    fn drop(&mut self) {
        PROBE.take();
    }
}

/// 唤醒与析构都重新进入装好的 engine：站点的借用还没放回时 panic。
struct ReenteringWaker;

impl Wake for ReenteringWaker {
    fn wake(self: Arc<Self>) {
        reenter();
    }
}

impl Drop for ReenteringWaker {
    fn drop(&mut self) {
        reenter();
    }
}

fn reenter() {
    // 重入失败的 panic 展开时还会析构这个 waker：再 panic 一次会中止整个测试进程。
    if thread::panicking() {
        return;
    }
    let probe = PROBE
        .with_borrow(Clone::clone)
        .expect("测试先装好重入的 engine");
    probe();
    REENTRIES.set(REENTRIES.get() + 1);
}

/// 交给轮询的临时重入 waker：语句结束之后，待定单元里的克隆就是最后一份引用。
pub(in crate::engine) fn reentering() -> Waker {
    Waker::from(Arc::new(ReenteringWaker))
}

pub(in crate::engine) fn poll<'e>(
    handle: &mut Handle<'e>,
    waker: &Waker,
) -> Poll<Outcomes<'e, 'static>> {
    Pin::new(handle).poll(&mut Context::from_waker(waker))
}

/// 以标志 waker 轮询一次还没完成的句柄。
#[track_caller]
pub(in crate::engine) fn flagged(handle: &mut Handle<'_>) -> Arc<Flag> {
    let flag = Arc::new(Flag::default());
    assert!(poll(handle, &Waker::from(Arc::clone(&flag))).is_pending());
    flag
}

/// 已经完成的句柄给出的结果。
#[track_caller]
pub(in crate::engine) fn completed<'e>(handle: &mut Handle<'e>) -> Outcomes<'e, 'static> {
    let Poll::Ready(outcomes) = poll(handle, Waker::noop()) else {
        panic!("句柄应当已经完成")
    };
    outcomes
}

/// 已经完成的阻塞弹出给出的元素。
#[track_caller]
pub(in crate::engine) fn popped(handle: &mut Handle<'_>) -> Option<Bytes> {
    completed(handle).popped().unwrap()
}

#[track_caller]
pub(in crate::engine) fn ready<'e, 'k>(submitted: Submitted<'e, 'k>) -> Outcomes<'e, 'k> {
    match submitted {
        Submitted::Ready(outcomes) => outcomes,
        Submitted::Pending(_) => panic!("应当当场给出结果"),
    }
}

#[track_caller]
pub(in crate::engine) fn pending<'e>(submitted: Submitted<'e, '_>) -> Handle<'e> {
    match submitted {
        Submitted::Pending(handle) => handle,
        Submitted::Ready(_) => panic!("单元应当等句柄给出结果"),
    }
}

/// 给出句柄的阻塞弹出。键在本核并且当场准入时已入队等待者；否则由所属的 shard 在准入之后弹出
/// 或入队等待者。
#[track_caller]
pub(in crate::engine) fn blocking_pop<'e>(engine: &'e Engine, key: &[u8]) -> Handle<'e> {
    pending(engine.pop_front_or_wait(key))
}

/// 把 `key` 设为 `value` 的操作。
pub(in crate::engine) fn set_operation<'k>(key: &'k str, value: &'k [u8]) -> BorrowedOperation<'k> {
    Operation::Set {
        key: key.as_bytes(),
        value,
    }
}

/// 操作按次序记下到单元，与 redis 层相同。
pub(in crate::engine) fn unit_of<'k>(operations: &[BorrowedOperation<'k>]) -> Unit<'k> {
    let mut unit = Unit::with_capacity(operations.len());
    for &operation in operations {
        match operation {
            Operation::Get { key } => unit.get(key),
            Operation::Set { key, value } => unit.set(key, value),
            Operation::Delete { key } => unit.delete(key),
            Operation::PushBack { key, elements } => unit.push_back(key, elements),
            Operation::PopFront { key } => unit.pop_front(key),
        }
    }
    unit
}

// 以下三个单元的键都在本核，当场完成。

#[track_caller]
pub(crate) fn push(engine: &Engine, key: &[u8], elements: &[&[u8]]) {
    let unit = unit_of(&[Operation::PushBack {
        key,
        elements: Elements::Slices(elements),
    }]);
    ready(engine.submit(unit)).pushed().unwrap();
}

#[track_caller]
pub(in crate::engine) fn pop(engine: &Engine, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
    ready(engine.submit(unit_of(&[Operation::PopFront { key }]))).popped()
}

#[track_caller]
pub(in crate::engine) fn get(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
    ready(engine.submit(unit_of(&[Operation::Get { key }])))
        .got()
        .unwrap()
        .map(<[u8]>::to_vec)
}
