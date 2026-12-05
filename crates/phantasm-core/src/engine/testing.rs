//! 测试支持：标志 waker、重入 waker，以及提交单元、取结果的手段。句柄的完成以标志 waker 观察；
//! 重入 waker 检查 waker 是否在借用之外唤醒与析构。模拟部署在 `simulated`，事件的词汇与记录器在
//! `observe`，这里再导出。

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use bytes::Bytes;

pub(crate) use super::observe::{Event, EventKind, Recorder};
pub(crate) use super::simulated::{BUCKET_BITS, Cores, push};
pub(crate) use super::site::MessageKind;
use super::vocabulary::operation::{BorrowedOperation, Operation};
pub(crate) use super::vocabulary::unit_address::UnitTag;
use super::{Engine, Handle, Outcomes, Submitted, Unit, WrongType, key_on};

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
        let key = key_on(cores.count(), core, "probe");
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

// 以下两个单元的键都在本核，当场完成。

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
