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
use phantasm_cores::CoreId;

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

pub(crate) fn install(config: &IoUringConfig) -> io::Result<ReactorGuard> {
    let reactor = Reactor::new(config)?;
    REACTOR.with_borrow_mut(|slot| {
        assert!(slot.is_none(), "当前线程已经安装了 reactor");
        *slot = Some(reactor);
    });
    Ok(ReactorGuard)
}

pub(crate) struct ReactorGuard;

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
pub(crate) fn join(rings: Arc<Rings>, core: CoreId) -> io::Result<()> {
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
pub(crate) fn submit_wake(core: CoreId) {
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
pub struct UringSnapshot {
    pub provided_buffers_leased: usize,
    pub provided_buffers_enobufs_total: u64,
}

pub fn snapshot() -> UringSnapshot {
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
pub(crate) enum Wait {
    Never,
    Indefinitely,
    Until(Instant),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum DriveError {
    #[error("没有登记的操作可等")]
    NothingToWaitFor,
    #[error("io_uring_enter 失败：{0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Wake(#[from] WakeError),
}

/// 收割完本次进入内核得到的全部完成事件之后，才报告其中第一个失败的唤醒。
pub(crate) fn drive(max_wait: Wait) -> Result<(), DriveError> {
    with_reactor(|reactor| reactor.publish_and_enter(max_wait))?;
    let mut failed_wake = None;
    while let Some(effects) = with_reactor(|reactor| reactor.reap_one(&mut failed_wake)) {
        effects.apply();
    }
    failed_wake.map_or(Ok(()), |error| Err(error.into()))
}

pub fn tracked_operation_count() -> usize {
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
