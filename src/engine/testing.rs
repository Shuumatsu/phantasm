//! 测试用的部署与观察手段。同一线程上的 N 个核共用一个进程内网络，每核一个 engine 与一个手动的
//! 物理时钟，消息由测试逐条投递。句柄的完成以标志 waker 观察；各 shard 上执行的事件由记录器按
//! 执行的次序收下；重入 waker 检查 waker 是否在借用之外唤醒与析构。

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use bytes::Bytes;

use super::operation::Operation;
use super::site::UnitAddress;
pub(crate) use super::site::{MessageKind, Observed, UnitTag};
use super::{
    AccessSet, Elements, Engine, Handle, Message, OperationSink, Outcomes, PhysicalClock,
    Submitted, Unit, WrongType, shard_of,
};
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::InProcessNetwork;
use crate::vll::SortKey;

/// 同一线程上模拟的一组核。
pub(crate) struct Cores {
    network: Rc<InProcessNetwork<Message>>,
    clocks: Box<[Rc<ManualClock>]>,
    engines: Box<[Engine]>,
}

impl Cores {
    /// 各核的物理时钟都从 0 起，由测试拨动。
    pub(crate) fn new(count: usize) -> Self {
        let network = InProcessNetwork::new(count);
        let clocks: Box<[Rc<ManualClock>]> = (0..count)
            .map(|_| Rc::new(ManualClock::default()))
            .collect();
        let engines = clocks
            .iter()
            .enumerate()
            .map(|(core, clock)| engine_with(&network, core, Rc::clone(clock)))
            .collect();
        Self {
            network,
            clocks,
            engines,
        }
    }

    /// 同 [`Self::new`]，各核的 VLL 有 `2^bucket_bits` 个桶：桶少时不同的键常常落进同一个桶。
    pub(crate) fn with_bucket_bits(count: usize, bucket_bits: u32) -> Self {
        let cores = Self::new(count);
        for engine in &cores.engines {
            engine.use_bucket_bits(bucket_bits);
        }
        cores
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

    pub(crate) fn network(&self) -> &InProcessNetwork<Message> {
        &self.network
    }

    /// 投递 `from` 发往 `to` 的下一条消息，返回投递之前看到的种类与单元；通道为空时返回 `None`。
    pub(crate) fn deliver(&self, from: usize, to: usize) -> Option<Observed> {
        deliver(&self.network, from, to, &self.engines[to])
    }

    /// 逐条投递到网络上没有消息为止，投递引发的消息也一并投递。
    pub(crate) fn deliver_all(&self) {
        while let Some(&(from, to)) = self.network.busy_channels().first() {
            self.deliver(from.index(), to.index());
        }
    }

    /// 投递全部消息、扫描需要扫描的核，直到网络上没有消息，也没有核需要扫描；每一轮之后各核的
    /// VLL 不变量都成立。
    pub(crate) fn settle(&self) {
        loop {
            self.deliver_all();
            self.check_invariants();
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

/// `network` 上 `core` 号核的 engine，物理时钟从 0 起。
pub(crate) fn engine_on(network: &Rc<InProcessNetwork<Message>>, core: usize) -> Engine {
    engine_with(network, core, Rc::new(ManualClock::default()))
}

/// `network` 上 `core` 号核的 engine，物理时钟取 `clock`。
fn engine_with(
    network: &Rc<InProcessNetwork<Message>>,
    core: usize,
    clock: Rc<ManualClock>,
) -> Engine {
    Engine::with_mailbox(Rc::new(network.mailbox(CoreId::new(core))), clock)
}

/// 测试拨动的物理时钟：读数只随 `set` 与 `advance` 改变。
#[derive(Default)]
pub(crate) struct ManualClock(Cell<u64>);

impl ManualClock {
    pub(crate) fn set(&self, micros: u64) {
        self.0.set(micros);
    }

    pub(crate) fn advance(&self, micros: u64) {
        self.0.set(self.0.get() + micros);
    }
}

impl PhysicalClock for ManualClock {
    fn micros(&self) -> u64 {
        self.0.get()
    }
}

/// 把 `from` 发往 `to` 的下一条消息交给 `to` 号核的 `engine`，返回投递之前看到的种类与单元；
/// 通道为空时返回 `None`。
pub(crate) fn deliver(
    network: &InProcessNetwork<Message>,
    from: usize,
    to: usize,
    engine: &Engine,
) -> Option<Observed> {
    let (from, to) = (CoreId::new(from), CoreId::new(to));
    let message = network.take(from, to)?;
    let observed = message.observe();
    engine.receive(from, message);
    Some(observed)
}

/// 核数为 `cores` 时落在 `shard` 号 shard 上的键：`name` 后面接编号，取第一个落点相符的。
pub(crate) fn key_on(cores: usize, shard: usize, name: &str) -> String {
    (0u32..)
        .map(|index| format!("{name}:{index}"))
        .find(|key| shard_of(key.as_bytes(), cores).index() == shard)
        .expect("编号足够多时每个 shard 都有键")
}

/// 唤醒时置位的 waker。
#[derive(Default)]
pub(crate) struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Flag {
    pub(crate) fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// 取走标志：置位过时返回 `true` 并复位。
    pub(crate) fn take(&self) -> bool {
        self.0.swap(false, Ordering::Relaxed)
    }
}

/// engine 在 `shard` 上执行的一件事。
#[derive(Debug)]
pub(crate) struct Event {
    pub(crate) shard: CoreId,
    /// 事件所属的单元；本核当场执行、没有待定单元的单元为 `None`。
    pub(crate) unit: Option<UnitTag>,
    pub(crate) kind: EventKind,
}

#[derive(Debug)]
pub(crate) enum EventKind {
    /// 单元在这个 shard 上的部分在事件次序的这个位置执行，即它落在这个 shard 上的全部操作，
    /// 其间不穿插别的事件；这个部分收尾引起的 `HandedOff` 紧随其后。只读的部分在每次授予时
    /// 执行，最后一次的读算数；其余部分恰好执行一次。
    Executed,
    /// 多 shard 单元的部分以排序键 `key` 获得授予。
    Granted { key: SortKey },
    /// 多 shard 单元的部分以排序键 `key` 离开，释放它的锁。
    Departed { key: SortKey },
    /// 阻塞弹出当场弹出了元素，或者键不是列表；没有入队等待者。
    Popped,
    /// 阻塞弹出入队了等待者。
    Enqueued,
    /// 交接把 `element` 交给了这个单元的等待者。
    HandedOff { element: Bytes },
    /// 取消移出了这个单元还在等的等待者。
    Cancelled,
    /// 取消落空：这个单元的等待者已不在队列里。
    CancelMissed,
}

thread_local! {
    /// 装好的记录器收下的事件：本线程上的 engine 共用，次序就是执行的次序。
    static EVENTS: RefCell<Option<Vec<Event>>> = const { RefCell::new(None) };
}

/// 本线程上的事件记录器：装好时开始记录，析构时卸下。
pub(crate) struct Recorder(());

impl Recorder {
    pub(crate) fn install() -> Self {
        let installed = EVENTS.replace(Some(Vec::new()));
        assert!(installed.is_none(), "同一线程上至多装一个记录器");
        Self(())
    }

    /// 取走此前记下的事件，按执行的次序。
    pub(crate) fn take(&self) -> Vec<Event> {
        EVENTS.with_borrow_mut(|events| mem::take(events.as_mut().expect("析构之前记录器一直装着")))
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        EVENTS.take();
    }
}

/// 记下 `shard` 上执行的一件事；`unit` 是事件所属的单元，本核当场执行、没有待定单元的单元为
/// `None`。没有装记录器时什么也不做。
pub(in crate::engine) fn record(shard: CoreId, unit: Option<UnitAddress>, kind: EventKind) {
    EVENTS.with_borrow_mut(|events| {
        if let Some(events) = events {
            events.push(Event {
                shard,
                unit: unit.map(UnitAddress::tag),
                kind,
            });
        }
    });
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
pub(in crate::engine) fn set_operation<'k>(key: &'k str, value: &'k [u8]) -> Operation<'k> {
    Operation::Set {
        key: key.as_bytes(),
        value,
    }
}

/// 同一列操作走两遍：先声明访问集，再记下到单元，与 redis 层相同。
#[track_caller]
pub(in crate::engine) fn unit_of<'k>(operations: &[Operation<'k>]) -> Unit<'k> {
    let mut access = AccessSet::default();
    for &operation in operations {
        let Ok(()) = issue(&mut access, operation);
    }
    let mut unit = Unit::new(access);
    for &operation in operations {
        issue(&mut unit, operation).unwrap();
    }
    unit
}

fn issue<'k, S: OperationSink<'k>>(sink: &mut S, operation: Operation<'k>) -> Result<(), S::Error> {
    match operation {
        Operation::Get { key } => sink.get(key),
        Operation::Set { key, value } => sink.set(key, value),
        Operation::Delete { key } => sink.delete(key),
        Operation::PushBack { key, elements } => sink.push_back(key, elements),
        Operation::PopFront { key } => sink.pop_front(key),
    }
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
