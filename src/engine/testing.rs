//! 测试用的部署与观察手段。同一线程上的 N 个核共用一个进程内网络，每核一个 engine，消息由
//! 测试逐条投递。句柄的完成以标志 waker 观察；重入 waker 检查 waker 是否在借用之外唤醒与析构。

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use bytes::Bytes;

use super::operation::Operation;
pub(crate) use super::site::{MessageKind, Observed, UnitTag};
use super::{
    AccessSet, Elements, Engine, Handle, Message, OperationSink, Outcomes, Submitted, Unit,
    WrongType, shard_of,
};
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::InProcessNetwork;

/// 同一线程上模拟的一组核。
pub(crate) struct Cores {
    network: Rc<InProcessNetwork<Message>>,
    engines: Box<[Engine]>,
}

impl Cores {
    pub(crate) fn new(count: usize) -> Self {
        let network = InProcessNetwork::new(count);
        let engines = (0..count).map(|core| engine_on(&network, core)).collect();
        Self { network, engines }
    }

    pub(crate) fn count(&self) -> usize {
        self.engines.len()
    }

    pub(crate) fn engine(&self, core: usize) -> &Engine {
        &self.engines[core]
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

    /// 落在 `shard` 号 shard 上的键，见 [`key_on`]。
    pub(crate) fn key_on(&self, shard: usize, name: &str) -> String {
        key_on(self.count(), shard, name)
    }

    /// 网络上没有消息，每个核都没有待定单元与等待者。
    pub(crate) fn are_quiescent(&self) -> bool {
        self.network.is_empty() && self.engines.iter().all(Engine::is_quiescent)
    }
}

/// `network` 上 `core` 号核的 engine。
pub(crate) fn engine_on(network: &Rc<InProcessNetwork<Message>>, core: usize) -> Engine {
    Engine::with_mailbox(Rc::new(network.mailbox(CoreId::new(core))))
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

/// 已经完成的阻塞弹出给出的元素。
#[track_caller]
pub(in crate::engine) fn popped(handle: &mut Handle<'_>) -> Option<Bytes> {
    let Poll::Ready(mut outcomes) = poll(handle, Waker::noop()) else {
        panic!("句柄应当已经完成")
    };
    outcomes.popped().unwrap()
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

/// 给出句柄的阻塞弹出。键在本核时已入队等待者；键在远端时由所属的 shard 弹出或入队等待者。
#[track_caller]
pub(in crate::engine) fn blocking_pop<'e>(engine: &'e Engine, key: &[u8]) -> Handle<'e> {
    pending(engine.pop_front_or_wait(key))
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
