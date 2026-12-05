use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::mem;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

use io_uring::types::{CancelBuilder, SubmitArgs, Timespec};
use io_uring::{EnterFlags, IoUring, cqueue, opcode, squeue};
use phantasm_core::cores::CoreId;

use super::completion::Completion;
use super::multi_shot::{Delivered, MultiShot, MultiShotEvent, MultiShotShared, ResultKind};
use super::operation_table::{
    Completer, CompletionTarget, Operation, OperationId, OperationState, OperationTable, UNTRACKED,
    completer,
};
use super::provided_buffers::{
    PROVIDED_BUFFER_GROUP, ProvidedBufferConfigError, ProvidedBufferLease, ProvidedBufferPool,
    validate_pool_dimensions,
};
use super::single_shot::{SingleShot, SingleShotShared, StableResources};
use super::wake::{self, Rings, WakeError, WakeFailure};

thread_local! {
    static REACTOR: RefCell<Option<Reactor>> = const { RefCell::new(None) };
}

#[derive(Debug, Clone)]
pub struct IoUringConfig {
    pub submission_queue_entries: u32,
    pub completion_queue_entries: u32,
    pub provided_buffer_count: u16,
    pub provided_buffer_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IoUringConfigError {
    #[error("{name} 必须至少为 1")]
    ZeroQueueEntries { name: &'static str },
    #[error(transparent)]
    ProvidedBuffers(#[from] ProvidedBufferConfigError),
}

impl IoUringConfig {
    pub fn validate(&self) -> Result<(), IoUringConfigError> {
        if self.submission_queue_entries == 0 {
            return Err(IoUringConfigError::ZeroQueueEntries {
                name: "submission_queue_entries",
            });
        }
        if self.completion_queue_entries == 0 {
            return Err(IoUringConfigError::ZeroQueueEntries {
                name: "completion_queue_entries",
            });
        }
        validate_pool_dimensions(self.provided_buffer_count, self.provided_buffer_size)
            .map(drop)?;
        Ok(())
    }
}

impl Default for IoUringConfig {
    fn default() -> Self {
        Self {
            submission_queue_entries: 1024,
            completion_queue_entries: 8192,
            provided_buffer_count: 256,
            provided_buffer_size: 16 * 1024,
        }
    }
}

pub(in crate::runtime) fn install(config: &IoUringConfig) -> io::Result<ReactorGuard> {
    let reactor = Reactor::new(config)?;
    REACTOR.with_borrow_mut(|slot| {
        assert!(slot.is_none(), "当前线程已经安装了 reactor");
        *slot = Some(reactor);
    });
    Ok(ReactorGuard)
}

pub(in crate::runtime) struct ReactorGuard;

impl Drop for ReactorGuard {
    fn drop(&mut self) {
        // 在借用之外析构：登记表释放的资源可能请求取消，那时 reactor 已经卸载。
        let reactor = REACTOR.with_borrow_mut(Option::take);
        drop(reactor);
    }
}

/// # Safety
///
/// `entry` 里的裸指针必须指向 `resources` 的堆内容；`entry` 引用的 fd 必须由 `resources`
/// 保持打开。
pub(crate) unsafe fn start_single_shot<R: StableResources>(
    entry: squeue::Entry,
    resources: R,
) -> SingleShot<R> {
    with_reactor(|reactor| {
        let shared = SingleShotShared::new(resources);
        let erased: Rc<SingleShotShared<dyn Any>> = shared.clone();
        let target = CompletionTarget::SingleShot(erased);
        // SAFETY: 由本函数的调用方保证。
        let id = unsafe { reactor.track(entry, target) };
        SingleShot::new(id, shared)
    })
}

/// 收割时未取事件到达 `unclaimed_event_threshold` 即请求取消，占用的界见 [`super::multi_shot`]。
///
/// # Safety
///
/// `entry` 不得引用任何用户内存：数据只能落进 provided buffer 池。`entry` 引用的 fd
/// 必须由 `resources` 保持打开。
///
/// `result_kind` 必须如实描述 `entry` 的非负结果：声明为
/// [`ResultKind::FileDescriptor`] 时，每个非负结果都会被当作无主的新 fd 接管并关闭。
pub(crate) unsafe fn start_multi_shot(
    entry: squeue::Entry,
    result_kind: ResultKind,
    unclaimed_event_threshold: usize,
    resources: impl Any,
) -> MultiShot {
    with_reactor(|reactor| {
        let shared = MultiShotShared::new(result_kind, unclaimed_event_threshold, resources);
        let target = CompletionTarget::MultiShot(Rc::clone(&shared));
        // SAFETY: 由本函数的调用方保证。
        let id = unsafe { reactor.track(entry, target) };
        MultiShot::new(shared, id)
    })
}

/// 在 drop 路径上调用，所以容忍 reactor 已经卸载：环不在了，操作也就不在了。
pub(super) fn request_cancel(id: OperationId) {
    let removed = REACTOR.try_with(|slot| {
        slot.borrow_mut()
            .as_mut()
            .and_then(|reactor| reactor.request_cancel(id))
    });
    drop(removed);
}

fn cancellation(id: OperationId) -> squeue::Entry {
    opcode::AsyncCancel::new(id.user_data())
        .build()
        .user_data(UNTRACKED)
}

/// 加入一组核：在 `rings` 里发布本核环的副本，供别的核投递唤醒；此后没有登记的操作时也可以阻塞，
/// 等别的核唤醒。
pub(in crate::runtime) fn join(rings: Arc<Rings>, core: CoreId) -> io::Result<()> {
    with_reactor(|reactor| {
        assert!(reactor.rings.is_none(), "本核只加入一组核");
        // SAFETY: 环在借用期间保持打开。
        let ring =
            unsafe { BorrowedFd::borrow_raw(reactor.ring.as_raw_fd()) }.try_clone_to_owned()?;
        rings.publish(core, ring);
        reactor.rings = Some(rings);
        Ok(())
    })
}

/// 唤醒同组的 `core` 号核，随本核下一次进入内核提交；SQ 满时按序留到之后提交。暂时失败的唤醒由
/// reactor 重发，别的失败由 [`drive`] 报告。
pub(in crate::runtime) fn submit_wake(core: CoreId) {
    with_reactor(|reactor| {
        reactor
            .pending_submissions
            .push_back(PendingSubmission::Wake(core));
    });
}

pub(crate) async fn wait_for_provided_buffer_admission() {
    let pool = with_reactor(|reactor| Rc::clone(&reactor.provided_buffers));
    pool.wait_for_admission().await;
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UringSnapshot {
    pub(crate) provided_buffers_leased: usize,
    pub(crate) provided_buffers_enobufs_total: u64,
}

pub(crate) fn snapshot() -> UringSnapshot {
    with_reactor(|reactor| UringSnapshot {
        provided_buffers_leased: reactor.provided_buffers.leased_count(),
        provided_buffers_enobufs_total: reactor.enobufs_total,
    })
}

#[cfg(test)]
pub(crate) fn leased_provided_buffer_count() -> usize {
    with_reactor(|reactor| reactor.provided_buffers.leased_count())
}

/// 一次 [`drive`] 最多等多久；reactor 可能按自身状态收紧。
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) enum Wait {
    Never,
    Indefinitely,
    Until(Instant),
}

#[derive(Debug, thiserror::Error)]
pub(in crate::runtime) enum DriveError {
    #[error("没有登记的操作可等")]
    NothingToWaitFor,
    #[error("io_uring_enter 失败：{0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Wake(#[from] WakeError),
}

/// 收割完本次进入内核得到的全部完成事件之后，才报告其中第一个失败的唤醒。
pub(in crate::runtime) fn drive(max_wait: Wait) -> Result<(), DriveError> {
    with_reactor(|reactor| reactor.publish_and_enter(max_wait))?;
    let mut failed_wake = None;
    while let Some(effects) = with_reactor(|reactor| reactor.reap_one(&mut failed_wake)) {
        effects.apply();
    }
    failed_wake.map_or(Ok(()), |error| Err(error.into()))
}

#[cfg(test)]
pub(crate) fn tracked_operation_count() -> usize {
    with_reactor(|reactor| reactor.operations.len())
}

fn with_reactor<T>(action: impl FnOnce(&mut Reactor) -> T) -> T {
    REACTOR.with_borrow_mut(|slot| {
        let reactor = slot
            .as_mut()
            .expect("reactor 未安装：io_uring 操作只能在 EventLoop 内部发起");
        action(reactor)
    })
}

/// 方法都在 `REACTOR` 的借用之内运行，所以不调用外部代码：释放的值与待调用的 waker 交还
/// 调用方，借用结束之后再析构、唤醒。外部代码可以合法地访问 reactor（drop 句柄可能请求取消，
/// 首次轮询即登记操作），在借用之内运行就会重入，再次借用时 panic。
struct Reactor {
    ring: IoUring,
    operations: OperationTable,
    /// 按提交次序排列。取消请求只为已经发布的操作生成，所以目标总是先于它的取消进入 SQ。
    pending_submissions: VecDeque<PendingSubmission>,
    /// 本核所在的那组核的环，唤醒按核号投进其中；加入之后，没有登记的操作时别的核的唤醒也值得等。
    /// 排在 `ring` 之后析构：SQ 里还没提交的唤醒随环一起放下，之后才关闭它们指向的环。
    rings: Option<Arc<Rings>>,
    /// 内核按描述符环取用的 buffer 内存。析构时先从环上注销（见 `Drop`），之后才释放。
    provided_buffers: Rc<ProvidedBufferPool>,
    /// 多发接收因 provided buffer 池耗尽以 `-ENOBUFS` 停下的累计次数。
    enobufs_total: u64,
}

/// 按提交次序排队的一项。操作与取消只记身份，SQE 留在登记表里，发布时按完整身份核对登记表，
/// 对不上说明目标已经结束，跳过；唤醒不进登记表，发布时按核号取目标环。未发布就取消的操作直接
/// 注销，它的项留到发布时才出队，其间槽位可能已交给新操作：核对完整身份才认得出这样的失效项，
/// 不让新操作越过排在前面的请求提前装进 SQ。
#[derive(Clone, Copy)]
enum PendingSubmission {
    Operation(OperationId),
    Cancellation(OperationId),
    /// 唤醒同组的别的核。
    Wake(CoreId),
}

/// 一条 CQE 的效果，在 reactor 的借用结束之后执行。
#[must_use]
#[derive(Default)]
struct CompletionEffects {
    /// 注销的操作，连同它的资源。
    retired_operation: Option<Operation>,
    /// 消费者已放弃、待释放的多发事件。
    rejected_event: Option<MultiShotEvent>,
    /// 没有交给任何消费者的缓冲租约。
    unused_buffer: Option<ProvidedBufferLease>,
    waker: Option<Waker>,
}

impl CompletionEffects {
    fn apply(self) {
        let Self {
            retired_operation,
            rejected_event,
            unused_buffer,
            waker,
        } = self;
        // 先释放再唤醒：waker 可能在 `wake` 里同步轮询消费者，单发操作完成时要求登记表
        // 已经交出它那一份引用。
        drop((retired_operation, rejected_event, unused_buffer));
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl Reactor {
    fn new(config: &IoUringConfig) -> io::Result<Self> {
        config
            .validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let ring = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            // 让内核在 SQ ring 的 flags 里发布"有完成事件待取"，`want == 0` 的 enter 才会把
            // defer 的事件冲出来。少了它，不阻塞的那一轮收不到任何完成事件。
            .setup_taskrun_flag()
            .setup_submit_all()
            .setup_cqsize(config.completion_queue_entries)
            .build(config.submission_queue_entries)?;

        let provided_buffers = Rc::new(ProvidedBufferPool::new(
            config.provided_buffer_count,
            config.provided_buffer_size,
        )?);
        // SAFETY: 描述符环归 `provided_buffers` 所有，析构时先注销再释放（见 `Drop`）。
        unsafe {
            ring.submitter().register_buf_ring_with_flags(
                provided_buffers.ring_address(),
                provided_buffers.buffer_count(),
                PROVIDED_BUFFER_GROUP,
                0,
            )?;
        }

        Ok(Self {
            ring,
            operations: OperationTable::new(),
            pending_submissions: VecDeque::new(),
            rings: None,
            provided_buffers,
            enobufs_total: 0,
        })
    }

    /// # Safety
    ///
    /// `entry` 引用的内存与 fd 必须保持有效，直到操作从登记表注销。
    unsafe fn track(&mut self, entry: squeue::Entry, target: CompletionTarget) -> OperationId {
        let id = self.operations.insert(entry, target);
        self.pending_submissions
            .push_back(PendingSubmission::Operation(id));
        id
    }

    /// 已发布的操作只登记取消请求，随下一次发布装进 SQ，在那之前内核仍可能交付它的完成事件；
    /// 未发布的直接注销。
    fn request_cancel(&mut self, id: OperationId) -> Option<Operation> {
        let operation = self.operations.get_mut(id)?;
        match operation.state {
            // 它在待发布队列里的项由发布跳过，见 `PendingSubmission`。
            OperationState::PendingPublication(_) => self.operations.remove(id),
            OperationState::PublishedToSq => {
                operation.state = OperationState::CancelRequested;
                self.pending_submissions
                    .push_back(PendingSubmission::Cancellation(id));
                None
            }
            OperationState::CancelRequested => None,
        }
    }

    fn publish_and_enter(&mut self, max_wait: Wait) -> Result<(), DriveError> {
        self.publish();
        let wait = if !self.pending_submissions.is_empty() {
            // 内核看不见待发布队列，留在里面的请求可能正是唯一能立即完成的那个，
            // 阻塞会把它挡在内核之外。
            Wait::Never
        } else if self.operations.is_empty()
            && self.rings.is_none()
            && matches!(max_wait, Wait::Indefinitely)
        {
            return Err(DriveError::NothingToWaitFor);
        } else {
            // 装进 SQ 未必已被内核取走，但阻塞依然安全：每次 enter 都以 SQ 里的全部 SQE
            // 为 `to_submit`，内核提交数少于 `to_submit` 时跳过等待直接返回。
            max_wait
        };
        self.enter(wait)?;
        Ok(())
    }

    fn publish(&mut self) {
        let Self {
            ring,
            operations,
            pending_submissions,
            rings,
            ..
        } = self;
        let mut submission = ring.submission();
        while let Some(&publication) = pending_submissions.front() {
            match publication {
                PendingSubmission::Operation(id) => {
                    let Some(operation) = operations.get_mut(id) else {
                        pending_submissions.pop_front();
                        continue;
                    };
                    let OperationState::PendingPublication(entry) = &operation.state else {
                        unreachable!("操作 {id:?} 在待发布队列里出现了两次");
                    };
                    // SAFETY: 由登记时 `track` 的调用方保证。
                    if unsafe { submission.push(entry) }.is_err() {
                        return;
                    }
                    operation.state = OperationState::PublishedToSq;
                }
                PendingSubmission::Cancellation(target) => {
                    // SAFETY: 取消请求不引用任何用户内存。
                    if operations.get(target).is_some()
                        && unsafe { submission.push(&cancellation(target)) }.is_err()
                    {
                        return;
                    }
                }
                PendingSubmission::Wake(core) => {
                    let target = rings
                        .as_deref()
                        .and_then(|rings| rings.get(core))
                        .expect("唤醒的是同组里已经发布了环的核");
                    let wake =
                        wake::entry(target.as_raw_fd(), core).flags(squeue::Flags::SKIP_SUCCESS);
                    // SAFETY: 唤醒不引用任何用户内存；目标环的副本存在 `rings` 里，活到环析构之后。
                    if unsafe { submission.push(&wake) }.is_err() {
                        return;
                    }
                }
            }
            pending_submissions.pop_front();
        }
    }

    fn enter(&mut self, wait: Wait) -> io::Result<()> {
        let submitter = self.ring.submitter();
        let outcome = match wait {
            Wait::Never => submitter.submit(),
            Wait::Indefinitely => submitter.submit_and_wait(1),
            Wait::Until(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let timeout = Timespec::new()
                    .sec(remaining.as_secs())
                    .nsec(remaining.subsec_nanos());
                submitter.submit_with_args(1, &SubmitArgs::new().timespec(&timeout))
            }
        };

        match outcome {
            Ok(_) => Ok(()),
            // 超时而没有事件。
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            // CQ 满，内核暂不接收提交：先收割，下一轮再提交。
            Err(error) if error.raw_os_error() == Some(libc::EBUSY) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// 本核的唤醒失败不进效果：暂时的重新排队，别的记进 `failed_wake`，只留第一个。
    fn reap_one(&mut self, failed_wake: &mut Option<WakeError>) -> Option<CompletionEffects> {
        let event = self.ring.completion().next()?;
        let completion = Completion {
            result: event.result(),
            flags: event.flags(),
        };
        // 内核交出 buffer 的这一刻立即立约，此后无论事件交给谁、有没有人要，buffer
        // 都随租约 drop 回到池里。
        let mut effects = CompletionEffects {
            unused_buffer: cqueue::buffer_select(completion.flags).map(|id| {
                let received = u32::try_from(completion.result).unwrap_or(0);
                self.provided_buffers.lease(id, received)
            }),
            ..CompletionEffects::default()
        };
        let id = match completer(event.user_data()) {
            Completer::Operation(id) => id,
            // 别的核的唤醒只为结束本核在内核里的等待，它们写下的数据由事件循环每轮轮询。
            Completer::Wake(core) => {
                if completion.result < 0
                    && let Err(error) = self.wake_failed(core, completion.result)
                {
                    failed_wake.get_or_insert(error);
                }
                return Some(effects);
            }
            Completer::Untracked => return Some(effects),
        };

        let Some(operation) = self.operations.get(id) else {
            debug_assert!(false, "完成事件 {id:?} 找不到登记的操作");
            return Some(effects);
        };
        match &operation.target {
            CompletionTarget::SingleShot(shared) => {
                effects.waker = shared.complete(completion);
                effects.retired_operation = self.operations.remove(id);
            }
            CompletionTarget::MultiShot(shared) => {
                if completion.result == -libc::ENOBUFS {
                    self.enobufs_total += 1;
                }
                let is_last = !cqueue::more(completion.flags);
                match shared.deliver(completion, effects.unused_buffer.take(), is_last) {
                    Delivered::Queued {
                        waker,
                        should_cancel,
                    } => {
                        if should_cancel {
                            effects.retired_operation = self.request_cancel(id);
                        }
                        effects.waker = waker;
                    }
                    Delivered::Abandoned(event) => effects.rejected_event = Some(event),
                }
                if is_last {
                    effects.retired_operation = self.operations.remove(id);
                }
            }
        }
        Some(effects)
    }

    /// 目标环的属主线程已经退出在这里是失败，在停机的唤醒（[`wake::wake_from_outside`]）里不是：
    /// 运行期间同组的核消失是致命的，任何一个核退出，服务都会停下；停机时目标核已经退出，正是停机
    /// 要达到的状态。
    fn wake_failed(&mut self, core: CoreId, result: i32) -> Result<(), WakeError> {
        let errno = -result;
        match WakeFailure::of(errno) {
            WakeFailure::Transient => {
                self.pending_submissions
                    .push_back(PendingSubmission::Wake(core));
                Ok(())
            }
            WakeFailure::TargetExited | WakeFailure::Permanent => Err(WakeError {
                peer: core,
                source: io::Error::from_raw_os_error(errno),
            }),
        }
    }

    /// 执行环上延后的完成：`DEFER_TASKRUN` 的环只在提交者带 GETEVENTS 进入内核时执行它们，每次进入
    /// 只执行一部分，余下的仍以 `IORING_SQ_TASKRUN` 标出。
    fn flush_deferred_completions(&mut self) {
        // 每次进入至少执行一项，次数以登记的操作数为界，析构不会卡在这里。
        for _ in 0..=self.operations.len() {
            if !self.ring.submission().taskrun() {
                return;
            }
            // SAFETY: 不提交任何条目：SQ 里还没提交的条目引用着即将释放的资源。不带扩展参数。
            let entered = unsafe {
                self.ring.submitter().enter::<libc::sigset_t>(
                    0,
                    0,
                    EnterFlags::GETEVENTS.bits(),
                    None,
                )
            };
            if let Err(error) = entered
                && error.kind() != io::ErrorKind::Interrupted
            {
                return;
            }
        }
    }
}

impl Drop for Reactor {
    /// 环的 fd 可能还有别的核持有的副本，关闭本核这一份未必结束环，已经提交的请求会随环存活，
    /// 继续引用登记表里的缓冲与 socket、描述符环与 buffer 内存。所以先同步取消全部请求，再注销
    /// 描述符环，字段随后按声明顺序析构、释放它们。
    fn drop(&mut self) {
        let cancelled = self
            .ring
            .submitter()
            .register_sync_cancel(None, CancelBuilder::any());
        if let Err(error) = cancelled
            && error.raw_os_error() != Some(libc::ENOENT)
        {
            // 取消不了，内核就可能仍在引用这些资源：宁可泄漏也不释放。
            mem::forget(mem::replace(&mut self.operations, OperationTable::new()));
            mem::forget(Rc::clone(&self.provided_buffers));
            return;
        }
        // 被取消的请求在延后的完成里结束，内核这才放下它们引用的文件；不冲出来，监听与连接就
        // 一直开着。
        self.flush_deferred_completions();
        // 请求都已取消，不会再有人从描述符环取 buffer，注销失败也不妨碍释放。
        let _ = self
            .ring
            .submitter()
            .unregister_buf_ring(PROVIDED_BUFFER_GROUP);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::Future;
    use std::io::{self, Read, Write};
    use std::net::{Ipv4Addr, SocketAddr};
    use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
    use std::pin::pin;
    use std::rc::Rc;
    use std::sync::{Arc, mpsc};
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use io_uring::{IoUring, opcode, types};
    use phantasm_core::cores::CoreId;
    use socket2::{Domain, SockAddr, Socket, Type};

    use super::{
        DriveError, IoUringConfig, MultiShot, OperationId, OperationState, PROVIDED_BUFFER_GROUP,
        PendingSubmission, ResultKind, Rings, StableResources, Wait, drive, join, start_multi_shot,
        start_single_shot, submit_wake, tracked_operation_count, with_reactor,
    };
    use crate::runtime::executor::yield_now;
    use crate::runtime::testing::spin_until;
    use crate::runtime::uring::WakeError;
    use crate::runtime::uring::operation_table::wake_user_data;
    use crate::runtime::uring::testing::not_a_ring;
    use crate::runtime::{EventLoop, EventLoopError};

    fn event_loop() -> EventLoop {
        EventLoop::new(&IoUringConfig::default())
            .expect("内核需要支持 SINGLE_ISSUER + DEFER_TASKRUN")
    }

    fn next_operation_id() -> OperationId {
        with_reactor(|reactor| reactor.operations.next_id())
    }

    fn file_descriptor(socket: &Socket) -> types::Fd {
        types::Fd(socket.as_raw_fd())
    }

    fn socket_pair() -> (Socket, Socket) {
        Socket::pair(Domain::UNIX, Type::STREAM, None).expect("socketpair")
    }

    fn listening_socket() -> Rc<Socket> {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        socket.bind(&SockAddr::from(loopback)).unwrap();
        socket.listen(16).unwrap();
        Rc::new(socket)
    }

    fn local_address(socket: &Socket) -> SocketAddr {
        socket.local_addr().unwrap().as_socket().unwrap()
    }

    fn accept_multi(listener: &Rc<Socket>) -> MultiShot {
        let entry = opcode::AcceptMulti::new(file_descriptor(listener)).build();
        // SAFETY: 不带地址输出参数，不引用调用方内存；fd 由随操作保留的租约保持打开；
        // 非负结果是新连接的 fd。
        unsafe {
            start_multi_shot(
                entry,
                ResultKind::FileDescriptor,
                usize::MAX,
                Rc::clone(listener),
            )
        }
    }

    fn start_nop() -> super::SingleShot<()> {
        // SAFETY: Nop 不引用任何内存或 fd。
        unsafe { start_single_shot(opcode::Nop::new().build(), ()) }
    }

    /// 本核以 `core` 号加入一组 `cores` 个核，返回这组核的环。
    fn join_group(cores: usize, core: CoreId) -> Arc<Rings> {
        let rings = Arc::new(Rings::new(cores));
        join(Arc::clone(&rings), core).unwrap();
        rings
    }

    /// 别的核的替身环：不延后完成事件，唤醒随发送方的提交直接可见。
    fn stand_in_ring() -> (IoUring, OwnedFd) {
        let ring = IoUring::new(8).unwrap();
        // SAFETY: 环在借用期间保持打开。
        let duplicate = unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) }
            .try_clone_to_owned()
            .unwrap();
        (ring, duplicate)
    }

    /// 只由随操作保留的租约持有的多发接收，返回操作的句柄与 socket 对端。
    fn receive_multi_on_socket_pair() -> (MultiShot, Socket) {
        let (local, peer) = socket_pair();
        let local = Rc::new(local);
        let entry = opcode::RecvMulti::new(file_descriptor(&local), PROVIDED_BUFFER_GROUP).build();
        // SAFETY: 数据只落进 provided buffer 池；fd 由随操作保留的租约保持打开；非负结果是字节数。
        let operation =
            unsafe { start_multi_shot(entry, ResultKind::ByteCount, usize::MAX, local) };
        (operation, peer)
    }

    thread_local! {
        /// 仍有在飞操作的句柄，外部代码从任何地方都够得到。
        static STRANDED: RefCell<Option<MultiShot>> = const { RefCell::new(None) };
    }

    fn drop_stranded() {
        drop(STRANDED.take());
    }

    /// 析构时 drop [`STRANDED`] 的资源。
    struct DropsStranded;

    impl Drop for DropsStranded {
        fn drop(&mut self) {
            drop_stranded();
        }
    }

    // SAFETY: 不含缓冲，内核不持有指向它的指针。
    unsafe impl StableResources for DropsStranded {}

    /// 唤醒时 drop [`STRANDED`] 的 waker。
    struct WakeDropsStranded;

    impl Wake for WakeDropsStranded {
        fn wake(self: Arc<Self>) {
            drop_stranded();
        }
    }

    #[test]
    fn more_operations_than_the_submission_queue_holds_all_complete() {
        let config = IoUringConfig {
            submission_queue_entries: 1,
            completion_queue_entries: 256,
            ..IoUringConfig::default()
        };
        let mut event_loop = EventLoop::new(&config).unwrap();

        let completed = event_loop
            .block_on(async {
                let operations: Vec<_> = (0..64).map(|_| start_nop()).collect();
                let mut completed = 0;
                for operation in operations {
                    operation.await.0.to_result().unwrap();
                    completed += 1;
                }
                completed
            })
            .unwrap();

        assert_eq!(completed, 64);
        assert_eq!(tracked_operation_count(), 0);
    }

    #[test]
    fn the_reactor_does_not_block_while_requests_remain_unpublished() {
        // 两槽的 SQ 只装得下前两个 accept，第三个在发布之后仍留在待发布队列里。
        let config = IoUringConfig {
            submission_queue_entries: 2,
            ..IoUringConfig::default()
        };
        let silent = [listening_socket(), listening_socket(), listening_socket()];

        // 安全网：drive 迟迟不返回时给最先进入内核的 accept 送一条连接，让错误路径以
        // 断言失败结束而不是挂死。
        let (returned, rescue) = mpsc::channel::<()>();
        let first_in_kernel = local_address(&silent[0]);
        let rescuer = thread::spawn(move || {
            let rescued = rescue.recv_timeout(Duration::from_secs(2)).is_err();
            if rescued {
                let _ = std::net::TcpStream::connect(first_in_kernel);
            }
            rescued
        });

        let _event_loop = EventLoop::new(&config).unwrap();
        let _accepts: Vec<_> = silent.iter().map(accept_multi).collect();
        drive(Wait::Indefinitely).unwrap();
        let _ = returned.send(());

        assert!(
            !rescuer.join().unwrap(),
            "待发布队列非空时 reactor 仍按等待上限阻塞"
        );
        assert_eq!(
            with_reactor(|reactor| reactor.pending_submissions.len()),
            1,
            "发布之后应当仍有 SQ 装不下的请求"
        );
    }

    #[test]
    fn a_cancellation_whose_target_has_ended_is_not_something_to_wait_for() {
        let _event_loop = event_loop();
        let ended = next_operation_id();
        with_reactor(|reactor| {
            reactor
                .pending_submissions
                .push_back(PendingSubmission::Cancellation(ended));
            let outcome = reactor.publish_and_enter(Wait::Indefinitely);
            assert!(
                matches!(outcome, Err(DriveError::NothingToWaitFor)),
                "{outcome:?}"
            );
            assert!(
                reactor.pending_submissions.is_empty(),
                "失效的取消请求应当出队"
            );
            assert!(
                reactor.ring.submission().is_empty(),
                "失效的取消请求不应装进 SQ"
            );
        });
    }

    #[test]
    fn backpressure_and_consumer_drop_register_one_cancellation() {
        let _event_loop = EventLoop::new(&IoUringConfig {
            provided_buffer_count: 16,
            provided_buffer_size: 1,
            ..IoUringConfig::default()
        })
        .unwrap();
        let (local, peer) = socket_pair();
        let local = Rc::new(local);
        let id = next_operation_id();
        let entry = opcode::RecvMulti::new(file_descriptor(&local), PROVIDED_BUFFER_GROUP).build();
        // SAFETY: 数据只落进 provided buffer 池；fd 由资源租约保持打开；非负结果是字节数。
        let mut operation =
            unsafe { start_multi_shot(entry, ResultKind::ByteCount, 1, Rc::clone(&local)) };
        assert_eq!(peer.send(&[1, 2, 3]).unwrap(), 3);
        drive(Wait::Indefinitely).unwrap();

        {
            let mut next = pin!(operation.next_event());
            let Poll::Ready(Some(event)) =
                next.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("接收事件已经到达");
            };
            assert!(event.buffer.is_some());
        }

        with_reactor(|reactor| {
            assert_eq!(reactor.pending_submissions.len(), 1);
            assert!(matches!(
                reactor.pending_submissions.front(),
                Some(PendingSubmission::Cancellation(target)) if *target == id
            ));
            assert!(reactor.request_cancel(id).is_none());
            assert_eq!(reactor.pending_submissions.len(), 1);

            reactor.publish();
            assert!(reactor.pending_submissions.is_empty());
            assert!(reactor.request_cancel(id).is_none());
            assert!(reactor.pending_submissions.is_empty());
        });

        drop(operation);
        assert!(with_reactor(|reactor| reactor
            .pending_submissions
            .is_empty()));
        assert_eq!(tracked_operation_count(), 1);
        assert_eq!(Rc::strong_count(&local), 2, "资源保留到最终完成事件");
        for _ in 0..1000 {
            if tracked_operation_count() == 0 {
                break;
            }
            drive(Wait::Never).unwrap();
        }
        assert_eq!(tracked_operation_count(), 0);
        assert_eq!(Rc::strong_count(&local), 1);
    }

    #[test]
    fn dropping_a_published_operation_keeps_its_resources_until_its_completion_is_reaped() {
        let (local, peer) = socket_pair();
        let mut event_loop = event_loop();
        let (local, peer) = event_loop
            .block_on(async move {
                // 套接字租约兼作探针：计数回到 1 说明资源已经释放。
                let local = Rc::new(local);
                let buffer = vec![0_u8; 64];
                let entry = opcode::Recv::new(
                    file_descriptor(&local),
                    buffer.as_ptr().cast_mut(),
                    buffer.len() as u32,
                )
                .build();
                // SAFETY: 指针指向 buffer 的堆内容；fd 由随操作保留的租约保持打开。
                let operation = unsafe { start_single_shot(entry, (buffer, Rc::clone(&local))) };
                // 让出即经过一次 enter：接收进入内核，停在等数据上。
                yield_now().await;

                drop(operation);
                assert_eq!(
                    tracked_operation_count(),
                    1,
                    "内核可能仍在使用资源，登记要等完成事件"
                );
                assert_eq!(Rc::strong_count(&local), 2, "资源随登记保留");

                spin_until(|| tracked_operation_count() == 0).await;
                assert_eq!(
                    Rc::strong_count(&local),
                    1,
                    "完成事件收割之后资源随登记释放"
                );
                (local, peer)
            })
            .unwrap();

        (&peer).write_all(b"after").unwrap();
        local.set_nonblocking(true).unwrap();
        let mut received = [0_u8; 8];
        let length = (&*local).read(&mut received).expect("数据留在本端");
        assert_eq!(&received[..length], b"after", "被取消的接收没有取走数据");
    }

    #[test]
    fn resources_released_by_a_completion_may_cancel_other_operations() {
        let stranded_listener = listening_socket();
        let (local, _peer) = socket_pair();
        let mut event_loop = event_loop();
        event_loop
            .block_on(async move {
                STRANDED.set(Some(accept_multi(&stranded_listener)));
                let local = Rc::new(local);
                let buffer = vec![0_u8; 64];
                let entry = opcode::Recv::new(
                    file_descriptor(&local),
                    buffer.as_ptr().cast_mut(),
                    buffer.len() as u32,
                )
                .build();
                // SAFETY: 指针指向 buffer 的堆内容；fd 由随操作保留的租约保持打开。
                let receive = unsafe { start_single_shot(entry, (buffer, (local, DropsStranded))) };
                // 让出即经过一次 enter：两个操作都进入内核，停在等数据与等连接上。
                yield_now().await;

                // 登记表那一份引用成为最后一份，资源在收割最终 CQE 时释放。
                drop(receive);
                spin_until(|| tracked_operation_count() == 0).await;
            })
            .unwrap();
    }

    #[test]
    fn a_waker_called_by_a_completion_may_cancel_other_operations() {
        let stranded_listener = listening_socket();
        let listener = listening_socket();
        let address = local_address(&listener);
        let mut event_loop = event_loop();
        event_loop
            .block_on(async move {
                STRANDED.set(Some(accept_multi(&stranded_listener)));
                let mut accepting = accept_multi(&listener);
                let mut next = pin!(accepting.next_event());
                let waker = Waker::from(Arc::new(WakeDropsStranded));
                // 以这个 waker 登记等待，连接到达时由收割唤醒。
                assert!(
                    next.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                let _client = std::net::TcpStream::connect(address).unwrap();

                // 只剩 `accepting`：被 drop 的句柄的 accept 已经取消并收割。
                spin_until(|| tracked_operation_count() == 1).await;
                let accepted = next.await.expect("连接已经到达");
                assert!(accepted.file_descriptor.is_some());
            })
            .unwrap();
    }

    #[test]
    fn a_handle_outliving_its_reactor_leaves_the_next_reactor_alone() {
        let first = event_loop();
        let stale_id = next_operation_id();
        let stale = start_nop();
        drop(first);

        let _second = event_loop();
        assert_eq!(next_operation_id(), stale_id, "新 reactor 复用了同一个身份");
        let _fresh = start_nop();
        drop(stale);
        assert_eq!(
            tracked_operation_count(),
            1,
            "旧句柄不能以旧身份取消新 reactor 的操作"
        );
    }

    #[test]
    fn a_published_multi_shot_receive_keeps_its_socket_open_until_it_ends() {
        // 操作装进 SQ、还没 enter 时连同本地租约一起被 drop。fd 若此时关闭，号码可能交给
        // 新 socket，SQE 被内核取走时就会作用到新 socket 上。
        let (local, old_peer) = socket_pair();
        let mut event_loop = event_loop();
        let (old_peer, fresh_local, fresh_peer) = event_loop
            .block_on(async move {
                let local = Rc::new(local);
                let entry =
                    opcode::RecvMulti::new(file_descriptor(&local), PROVIDED_BUFFER_GROUP).build();
                // SAFETY: 数据只落进 provided buffer 池；fd 由随操作保留的租约保持打开；非负
                // 结果是字节数。
                let operation = unsafe {
                    start_multi_shot(entry, ResultKind::ByteCount, usize::MAX, Rc::clone(&local))
                };
                with_reactor(|reactor| reactor.publish());
                drop(operation);
                let stale = local.as_raw_fd();
                drop(local);

                let (fresh_local, fresh_peer) = socket_pair();
                assert_ne!(fresh_local.as_raw_fd(), stale, "fd 仍由操作的租约占着");
                assert_ne!(fresh_peer.as_raw_fd(), stale, "fd 仍由操作的租约占着");
                (&fresh_peer).write_all(b"fresh").unwrap();

                spin_until(|| tracked_operation_count() == 0).await;
                (old_peer, fresh_local, fresh_peer)
            })
            .unwrap();

        old_peer
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        (&old_peer)
            .read_to_end(&mut Vec::new())
            .expect("操作结束、最后一份租约释放之后 socket 关闭，对端读到 EOF");

        fresh_local.set_nonblocking(true).unwrap();
        fresh_peer.set_nonblocking(true).unwrap();
        let mut received = [0_u8; 16];
        let length = (&fresh_local).read(&mut received).unwrap();
        assert_eq!(
            &received[..length],
            b"fresh",
            "新 socket 上的数据没有被读走"
        );
        assert_eq!(
            (&fresh_peer).read(&mut received).unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "新 socket 上没有写入数据"
        );
    }

    #[test]
    fn an_operation_cancelled_before_publication_is_not_something_to_wait_for() {
        // 未发布时取消的操作在待发布队列里留下一个失效发布项，但它永远不会产生完成事件。
        let listener = listening_socket();
        let mut event_loop = event_loop();
        let error = event_loop
            .block_on(async move {
                drop(accept_multi(&listener));
                std::future::pending::<()>().await
            })
            .expect_err("只剩失效发布项时应当报错而不是挂死");
        assert!(matches!(error, EventLoopError::Stalled), "{error}");
    }

    #[test]
    fn a_stale_publication_does_not_publish_the_operation_that_reused_its_slot() {
        // SQ 只有一格：一次发布只装得下队列里第一个有效的请求。
        let config = IoUringConfig {
            submission_queue_entries: 1,
            ..IoUringConfig::default()
        };
        let listener = listening_socket();

        let mut event_loop = EventLoop::new(&config).unwrap();
        event_loop
            .block_on(async move {
                let cancelled = next_operation_id();
                let cancelled_operation = accept_multi(&listener);
                let earlier = next_operation_id();
                let earlier_operation = start_nop();
                drop(cancelled_operation);
                let reuser = next_operation_id();
                assert!(reuser.same_slot(cancelled), "槽位被复用");
                let reuser_operation = start_nop();

                with_reactor(|reactor| {
                    reactor.publish();
                    assert!(
                        matches!(
                            reactor
                                .operations
                                .get(earlier)
                                .map(|operation| &operation.state),
                            Some(OperationState::PublishedToSq)
                        ),
                        "排在前面的请求先装进 SQ"
                    );
                    assert!(
                        matches!(
                            reactor
                                .operations
                                .get(reuser)
                                .map(|operation| &operation.state),
                            Some(OperationState::PendingPublication(_))
                        ),
                        "复用了槽位的操作不能借失效项提前发布"
                    );
                });
                earlier_operation.await;
                reuser_operation.await;
            })
            .unwrap();

        assert_eq!(tracked_operation_count(), 0);
    }

    #[test]
    fn a_peer_wake_bypasses_the_operation_table() {
        let _event_loop = event_loop();
        let here = CoreId::new(3);
        let _rings = join_group(4, here);
        submit_wake(here);

        drive(Wait::Indefinitely).expect("唤醒结束了内核里的等待");
        assert_eq!(tracked_operation_count(), 0, "唤醒不进操作表");
    }

    #[test]
    fn a_failed_wake_is_reported_with_its_target() {
        let _event_loop = event_loop();
        let rings = join_group(6, CoreId::new(0));
        let target = CoreId::new(5);
        rings.publish(target, not_a_ring());
        submit_wake(target);

        let error = drive(Wait::Never).expect_err("唤醒失败");
        assert!(
            matches!(
                &error,
                DriveError::Wake(WakeError { peer, source })
                    if *peer == target && source.raw_os_error() == Some(libc::EBADFD)
            ),
            "失败的唤醒带着被唤醒的核号与错误码报告：{error}"
        );
        assert_eq!(tracked_operation_count(), 0);
    }

    #[test]
    fn a_wake_that_failed_for_lack_of_memory_is_resubmitted() {
        let (mut peer_ring, duplicate) = stand_in_ring();
        let _event_loop = event_loop();
        let peer = CoreId::new(1);
        let rings = join_group(2, CoreId::new(0));
        rings.publish(peer, duplicate);

        // 内核报告唤醒 1 号核缺内存失败。
        with_reactor(|reactor| reactor.wake_failed(peer, -libc::ENOMEM)).unwrap();
        drive(Wait::Never).unwrap();
        assert_eq!(peer_ring.completion().count(), 1, "暂时失败的唤醒重发");
        drive(Wait::Never).unwrap();
        assert_eq!(peer_ring.completion().count(), 0, "重发成功之后不再重发");
    }

    #[test]
    fn a_joined_ring_may_wait_without_operations() {
        let _event_loop = event_loop();
        assert!(
            matches!(drive(Wait::Indefinitely), Err(DriveError::NothingToWaitFor)),
            "加入一组核之前，没有登记的操作就无事可等"
        );

        let here = CoreId::new(0);
        let rings = join_group(1, here);
        let shared = rings.get(here).unwrap().try_clone_to_owned().unwrap();
        let wake = wake_user_data(here);
        // 先计时再起线程：唤醒总在计时之后至少 50 ms，下限不受本线程何时被调度影响。
        let started = Instant::now();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let mut ring = IoUring::new(4).unwrap();
            let entry =
                opcode::MsgRingData::new(types::Fd(shared.as_raw_fd()), 0, wake, None).build();
            // SAFETY: 唤醒不引用用户内存；目标 fd 在提交期间保持打开。
            unsafe { ring.submission().push(&entry) }.unwrap();
            ring.submit_and_wait(1).unwrap();
        });

        drive(Wait::Indefinitely).expect("加入之后，别的核的唤醒也值得等，且不是本核的唤醒失败");
        assert!(
            started.elapsed() >= Duration::from_millis(40),
            "等到了别的线程的唤醒才返回"
        );
    }

    #[test]
    fn a_dropped_reactor_ends_its_operations_even_if_its_ring_is_shared() {
        let event_loop = event_loop();
        let rings = join_group(1, CoreId::new(0));
        // 多于内核每次进入执行的延后完成，析构要反复冲出。
        let (receives, peers): (Vec<_>, Vec<_>) =
            (0..64).map(|_| receive_multi_on_socket_pair()).unzip();
        drive(Wait::Never).unwrap();
        assert_eq!(tracked_operation_count(), 64, "接收都已提交给内核");

        drop(event_loop);
        drop(receives);
        for peer in &peers {
            peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            assert_eq!(
                (&*peer)
                    .read(&mut [0; 1])
                    .expect("本端关闭之后对端读到 EOF"),
                0,
                "环仍有别的副本，析构的 reactor 也要结束内核里的请求，socket 才能关闭"
            );
        }
        drop(rings);
    }
}
