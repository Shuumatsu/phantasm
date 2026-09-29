//! io_uring 环的持有者：提交 SQE、收割 CQE。

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;
use std::time::Instant;

use io_uring::types::{SubmitArgs, Timespec};
use io_uring::{IoUring, cqueue, opcode, squeue};

use super::completion::Completion;
use super::multi_shot::{MultiShot, MultiShotShared, ResultKind};
use super::operation_table::{CompletionTarget, OperationId, OperationTable, Stage, UNTRACKED};
use super::provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBufferPool};
use super::single_shot::{SingleShot, SingleShotShared, StableResources};
use crate::config::IoUringConfig;

thread_local! {
    /// 本线程的 reactor。
    ///
    /// 与运行队列一样是线程私有的：环用 `IORING_SETUP_SINGLE_ISSUER` 建立，只允许
    /// 一个线程提交，所以"每线程一个 reactor"不是简化而是内核要求。
    static REACTOR: RefCell<Option<Reactor>> = const { RefCell::new(None) };
}

/// 在当前线程安装 reactor，guard drop 时卸载。
pub(crate) fn install(config: &IoUringConfig) -> io::Result<ReactorGuard> {
    let reactor = Reactor::new(config)?;
    REACTOR.with_borrow_mut(|slot| {
        assert!(slot.is_none(), "当前线程已经安装了 reactor");
        *slot = Some(reactor);
    });
    Ok(ReactorGuard)
}

/// 安装 reactor 的凭证。
pub(crate) struct ReactorGuard;

impl Drop for ReactorGuard {
    fn drop(&mut self) {
        REACTOR.with_borrow_mut(|slot| *slot = None);
    }
}

/// 启动一个单发操作。
///
/// `entry` 上的 `user_data` 会被覆盖成操作的身份。
///
/// # Safety
///
/// `entry` 里的裸指针必须指向 `resources` 的堆内容；`entry` 引用的 fd 必须由 `resources`
/// 保持打开。二者都要维持到完成事件被收割：操作可能在 future drop 之后才结束。
/// 调用方应当把这个函数包装成针对具体操作的安全接口。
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

/// 启动一个多发操作。未取事件达到 `unclaimed_event_threshold` 时自动请求取消，见
/// [`MultiShot`] 所在模块的文档。
///
/// `entry` 上的 `user_data` 会被覆盖成操作的身份。
///
/// # Safety
///
/// `entry` 不得引用任何用户内存：数据只能落进 provided buffer 池。`entry` 引用的 fd
/// 必须由 `resources` 保持打开，直到最后一个完成事件被收割。
///
/// `result_kind` 必须如实描述 `entry` 的非负结果：声明为
/// [`ResultKind::FileDescriptor`] 时，每个非负结果都会被当作无主的新 fd 接管并
/// 最终关闭。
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

/// 取消一个操作，见 [`Reactor::cancel`]。
///
/// 在 drop 路径上调用，所以容忍 reactor 已经卸载（例如线程退出时任务晚于 reactor
/// 析构）：环已经不在，操作自然也不在了。
pub(crate) fn cancel(id: OperationId) {
    let _ = REACTOR.try_with(|slot| {
        if let Some(reactor) = slot.borrow_mut().as_mut() {
            reactor.cancel(id);
        }
    });
}

fn cancellation(id: OperationId) -> squeue::Entry {
    opcode::AsyncCancel::new(id.user_data())
        .build()
        .user_data(UNTRACKED)
}

/// 等到 provided buffer 池里攒回足够的 buffer。
pub(crate) async fn wait_for_provided_buffers() {
    let pool = with_reactor(|reactor| Rc::clone(&reactor.provided_buffers));
    pool.wait_for_free_buffers().await;
}

/// 当前租出的 provided buffer 数。租约全部释放后回到 0，可据此检查泄漏。
pub fn provided_buffers_in_use() -> usize {
    with_reactor(|reactor| reactor.provided_buffers.in_use())
}

/// 事件循环允许一次 [`drive`] 等待多久；reactor 还可能按自身状态收紧。
#[derive(Debug, Clone, Copy)]
pub(crate) enum Wait {
    /// 不允许等待。
    Never,
    /// 允许无限等待，直到至少一个完成事件。
    Indefinitely,
    /// 允许等待至少一个完成事件，但最迟到这一刻：届时最早的定时器到期。
    Until(Instant),
}

/// reactor 无法按许可推进。
#[derive(Debug, thiserror::Error)]
pub(crate) enum DriveError {
    /// 允许无限等待，但没有登记的操作可等。
    #[error("没有登记的操作可等")]
    NothingToWaitFor,
    #[error("io_uring_enter 失败：{0}")]
    Io(#[from] io::Error),
}

/// 推进一次 I/O：把待发布的请求装进 SQ，进入内核提交并在 `permit` 允许的范围内
/// 等待，再收割完成事件、唤醒等待者。
pub(crate) fn drive(permit: Wait) -> Result<(), DriveError> {
    with_reactor(|reactor| reactor.drive(permit))
}

/// 已登记、还没结束的操作数，含尚未发布的。操作全部结束后回到 0，可据此检查泄漏。
pub fn tracked_operation_count() -> usize {
    with_reactor(|reactor| reactor.operations.len())
}

/// 在当前线程的 reactor 上执行 `action`。
///
/// 借用绝不允许跨越 await：所有调用点都是短函数，借用在返回前结束。
fn with_reactor<T>(action: impl FnOnce(&mut Reactor) -> T) -> T {
    REACTOR.with_borrow_mut(|slot| {
        let reactor = slot
            .as_mut()
            .expect("reactor 未安装：io_uring 操作只能在 EventLoop 内部发起");
        action(reactor)
    })
}

struct Reactor {
    ring: IoUring,
    /// 登记表：已启动、还没结束的操作。
    operations: OperationTable,
    /// 待发布队列：还没装进 SQ 的请求，按提交次序排列。取消请求只为已经发布的操作
    /// 生成，所以目标总是先于它的取消进入 SQ；队列为空时登记表里的操作都已发布。
    unpublished: VecDeque<Publication>,
    /// 必须排在 `ring` 之后：字段按声明顺序 drop，环先关闭、内核不再写入，buffer
    /// 内存才可能释放。
    provided_buffers: Rc<ProvidedBufferPool>,
}

/// 待发布队列的一项。队列只记次序与身份，登记表是唯一数据源：操作的 SQE 留在登记表
/// 里，取消请求发布时才生成；发布时两种项都按完整身份核对登记表，对不上就跳过。
#[derive(Clone, Copy)]
enum Publication {
    /// 登记表里处于 [`Stage::Unpublished`] 的操作。身份对不上，说明它在发布前已经终止，
    /// 键可能也已复用。
    Operation(OperationId),
    /// 取消一个已经发布的操作。身份对不上，说明目标在发布前已经结束，没有东西可取消。
    Cancellation(OperationId),
}

impl Reactor {
    fn new(config: &IoUringConfig) -> io::Result<Self> {
        let ring = IoUring::builder()
            // 只有一个线程提交，让内核省掉相应的同步。
            .setup_single_issuer()
            // 把完成事件的处理推迟到我们主动 enter 时，大幅减少中断与 IPI。
            // 依赖 single_issuer，内核 6.1 起可用。
            .setup_defer_taskrun()
            // 让内核在 SQ ring 的 flags 里发布"有完成事件待取"，`want == 0` 的
            // enter 因此也能把 defer 的事件冲出来。少了这个标志，不阻塞的那一轮
            // 就收不到任何完成事件。
            .setup_taskrun_flag()
            // 一个 SQE 失败不影响同批其余 SQE 的提交。
            .setup_submit_all()
            .setup_cqsize(config.completion_queue_entries)
            .build(config.submission_queue_entries)?;

        let provided_buffers = Rc::new(ProvidedBufferPool::new(
            config.provided_buffer_count,
            config.provided_buffer_size,
        )?);
        // SAFETY: 描述符环归 `provided_buffers` 所有，而字段顺序保证它比环活得久。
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
            unpublished: VecDeque::new(),
            provided_buffers,
        })
    }

    /// 登记一个操作并排进待发布队列。`entry` 上的 `user_data` 会被覆盖成操作的身份。
    ///
    /// # Safety
    ///
    /// `entry` 引用的内存与 fd 在操作的最后一个完成事件到达前必须有效，见
    /// [`start_single_shot`]。
    unsafe fn track(&mut self, entry: squeue::Entry, target: CompletionTarget) -> OperationId {
        let id = self.operations.insert(entry, target);
        self.unpublished.push_back(Publication::Operation(id));
        id
    }

    /// 取消一个操作。尚未发布就撤回：只注销登记，内核从未见过它；已经发布才排一个
    /// 取消请求，此时目标已经进了 SQ，内核必然先见到目标。
    fn cancel(&mut self, id: OperationId) {
        let Some(operation) = self.operations.get(id) else {
            // 目标已经结束。
            return;
        };
        match operation.stage {
            Stage::Unpublished(_) => {
                // 队列里的那一项发布时身份对不上，被跳过。
                self.operations.remove(id);
            }
            Stage::Published => self.unpublished.push_back(Publication::Cancellation(id)),
        }
    }

    fn drive(&mut self, permit: Wait) -> Result<(), DriveError> {
        self.publish();
        let wait = if !self.unpublished.is_empty() {
            // 内核看不见待发布队列，留在里面的请求可能正是唯一能立即完成的那个，
            // 阻塞会把它挡在内核之外。
            Wait::Never
        } else if self.operations.is_empty() && matches!(permit, Wait::Indefinitely) {
            return Err(DriveError::NothingToWaitFor);
        } else {
            // 装进 SQ 未必已被内核取走，上一次 enter 可能只提交了一部分。阻塞依然安全：
            // 每次 enter 都以 SQ 里的全部 SQE 为 `to_submit`，内核提交数少于
            // `to_submit` 时跳过等待直接返回。
            permit
        };
        self.enter(wait)?;
        self.reap_completions();
        Ok(())
    }

    /// 按次序把待发布的请求装进 SQ，直到 SQ 装满。
    fn publish(&mut self) {
        let Self {
            ring,
            operations,
            unpublished,
            ..
        } = self;
        let mut submission = ring.submission();
        while let Some(&publication) = unpublished.front() {
            match publication {
                Publication::Operation(id) => {
                    let Some(operation) = operations.get_mut(id) else {
                        unpublished.pop_front();
                        continue;
                    };
                    let Stage::Unpublished(entry) = &operation.stage else {
                        unreachable!("操作 {id:?} 在待发布队列里出现了两次");
                    };
                    // SAFETY: 由登记时 `track` 的调用方保证。
                    if unsafe { submission.push(entry) }.is_err() {
                        return;
                    }
                    operation.stage = Stage::Published;
                }
                Publication::Cancellation(target) => {
                    // SAFETY: 取消请求不引用任何用户内存。
                    if operations.get(target).is_some()
                        && unsafe { submission.push(&cancellation(target)) }.is_err()
                    {
                        return;
                    }
                }
            }
            unpublished.pop_front();
        }
    }

    fn enter(&mut self, wait: Wait) -> io::Result<()> {
        let submitter = self.ring.submitter();
        let outcome = match wait {
            Wait::Never => submitter.submit(),
            Wait::Indefinitely => submitter.submit_and_wait(1),
            Wait::Until(deadline) => {
                // 已经到期时时长为零，内核立即以 ETIME 返回。
                let remaining = deadline.saturating_duration_since(Instant::now());
                let timeout = Timespec::new()
                    .sec(remaining.as_secs())
                    .nsec(remaining.subsec_nanos());
                submitter.submit_with_args(1, &SubmitArgs::new().timespec(&timeout))
            }
        };

        match outcome {
            Ok(_) => Ok(()),
            // 等够了但没有事件。内核用 ETIME 表达，不是错误。
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(()),
            // 信号打断，下一轮继续。
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            // CQ 环满，内核暂时不收新的提交。先收割再重试。
            Err(error) if error.raw_os_error() == Some(libc::EBUSY) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// 收割完成事件并唤醒等待者。
    ///
    /// 唤醒与注销都在持有 reactor 借用的情况下进行：`Waker::wake` 只是把 `Runnable`
    /// 推进运行队列，不会执行任务体；注销和丢弃事件时释放的资源（缓冲、socket 租约、
    /// provided buffer 租约、fd），析构都不访问 reactor。因此不可能重入 reactor。
    fn reap_completions(&mut self) {
        let Self {
            ring,
            operations,
            unpublished,
            provided_buffers,
            ..
        } = self;
        let mut queue = ring.completion();
        queue.sync();

        for event in &mut queue {
            let completion = Completion {
                result: event.result(),
                flags: event.flags(),
            };
            // 内核交出 buffer 的这一刻立即立约。此后无论事件交给谁、有没有人要，
            // buffer 都随租约 drop 回到池里。
            let buffer = cqueue::buffer_select(completion.flags).map(|id| {
                let received = u32::try_from(completion.result).unwrap_or(0);
                provided_buffers.lease(id, received)
            });
            let Some(id) = OperationId::from_user_data(event.user_data()) else {
                continue;
            };

            // 已发布的操作只在最后一个完成事件时注销，所以带身份的事件一定找得到操作。
            let Some(operation) = operations.get(id) else {
                debug_assert!(false, "完成事件 {id:?} 找不到登记的操作");
                continue;
            };
            let waker = match &operation.target {
                CompletionTarget::SingleShot(shared) => {
                    let waker = shared.complete(completion);
                    operations.remove(id);
                    waker
                }
                CompletionTarget::MultiShot(shared) => {
                    let is_last = !cqueue::more(completion.flags);
                    let delivered = shared.deliver(completion, buffer, is_last);
                    if delivered.cancel {
                        unpublished.push_back(Publication::Cancellation(id));
                    }
                    if is_last {
                        operations.remove(id);
                    }
                    delivered.waker
                }
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Read, Write};
    use std::net::{Ipv4Addr, SocketAddr};
    use std::os::fd::AsRawFd;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use io_uring::{opcode, types};
    use rstest::rstest;
    use socket2::{Domain, SockAddr, Socket, Type};

    use super::{
        DriveError, MultiShot, OperationId, PROVIDED_BUFFER_GROUP, Publication, ResultKind, Stage,
        Wait, start_multi_shot, start_single_shot, tracked_operation_count, with_reactor,
    };
    use crate::config::IoUringConfig;
    use crate::runtime::executor::yield_now;
    use crate::runtime::timers::sleep_until;
    use crate::runtime::{EventLoop, EventLoopError};

    fn event_loop() -> EventLoop {
        EventLoop::new(&IoUringConfig::default())
            .expect("内核需要支持 SINGLE_ISSUER + DEFER_TASKRUN")
    }

    /// 下一个登记的操作将得到的身份。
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

    /// 启动一个无操作，用于验证提交/收割回路本身。
    fn start_nop() -> super::SingleShot<()> {
        // SAFETY: Nop 不引用任何内存或 fd。
        unsafe { start_single_shot(opcode::Nop::new().build(), ()) }
    }

    /// 启动一个无操作，资源是 `probe` 的一份克隆：`probe` 的引用计数回到 1，说明资源
    /// 已经释放。
    fn start_probed_nop(probe: &Rc<()>) -> super::SingleShot<Rc<()>> {
        // SAFETY: Nop 不引用任何内存或 fd。
        unsafe { start_single_shot(opcode::Nop::new().build(), Rc::clone(probe)) }
    }

    /// 反复让出直到 `condition` 成立，超过 `rounds` 轮就失败。
    async fn spin_until(rounds: usize, condition: impl Fn() -> bool) {
        for _ in 0..rounds {
            if condition() {
                return;
            }
            yield_now().await;
        }
        panic!("等待条件在 {rounds} 轮内未成立");
    }

    #[test]
    fn a_started_operation_completes() {
        let mut event_loop = event_loop();
        let completion = event_loop.block_on(async { start_nop().await.0 }).unwrap();
        assert_eq!(completion.to_result().unwrap(), 0);
        assert_eq!(tracked_operation_count(), 0, "完成后登记必须注销");
    }

    #[rstest]
    fn more_operations_than_the_submission_queue_holds_all_complete(
        #[values(1, 2, 8)] submission_queue_entries: u32,
    ) {
        let config = IoUringConfig {
            submission_queue_entries,
            completion_queue_entries: 256,
            ..IoUringConfig::default()
        };
        let mut event_loop = EventLoop::new(&config).unwrap();

        let completed = event_loop
            .block_on(async {
                // 远超 SQ 深度：多出来的留在待发布队列里分批提交，而不是丢掉。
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
    fn a_request_the_submission_queue_could_not_hold_is_submitted_before_the_loop_waits() {
        // 两个静默监听器的 accept 占满两槽的 SQ，第三个 accept 只能排在用户态队列
        // 里，而它的监听器上已经有连接在等。
        let config = IoUringConfig {
            submission_queue_entries: 2,
            ..IoUringConfig::default()
        };
        let silent = [listening_socket(), listening_socket()];
        let ready = listening_socket();
        let _client = std::net::TcpStream::connect(local_address(&ready)).unwrap();

        // 安全网：第三个 accept 迟迟不完成时，给静默监听器送一条无关连接把事件循环
        // 叫醒，让错误路径以断言失败结束而不是挂死。
        let (accepted, rescue) = mpsc::channel::<()>();
        let unrelated = local_address(&silent[0]);
        let rescuer = thread::spawn(move || {
            let rescued = rescue.recv_timeout(Duration::from_secs(2)).is_err();
            if rescued {
                let _ = std::net::TcpStream::connect(unrelated);
            }
            rescued
        });

        let mut event_loop = EventLoop::new(&config).unwrap();
        event_loop
            .block_on(async move {
                let _silent: Vec<_> = silent.iter().map(accept_multi).collect();
                let event = accept_multi(&ready).next_event().await.expect("连接事件");
                assert!(event.file_descriptor.is_some());
                let _ = accepted.send(());
            })
            .unwrap();

        assert!(
            !rescuer.join().unwrap(),
            "第三个 accept 等到了一条无关连接才得以提交"
        );
    }

    #[test]
    fn the_reactor_does_not_block_while_requests_remain_unpublished() {
        // 两槽的 SQ 只装得下前两个 accept，第三个在发布之后仍留在待发布队列里。
        let config = IoUringConfig {
            submission_queue_entries: 2,
            ..IoUringConfig::default()
        };
        let silent = [listening_socket(), listening_socket(), listening_socket()];

        // 安全网：drive 迟迟不返回时，给最先进入内核的那个 accept 送一条连接把它
        // 叫醒，让错误路径以断言失败结束而不是挂死。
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
        with_reactor(|reactor| reactor.drive(Wait::Indefinitely)).expect("drive 失败");
        let _ = returned.send(());

        assert!(
            !rescuer.join().unwrap(),
            "待发布队列非空时 reactor 仍按许可阻塞"
        );
        assert_eq!(
            with_reactor(|reactor| reactor.unpublished.len()),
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
                .unpublished
                .push_back(Publication::Cancellation(ended));
            let outcome = reactor.drive(Wait::Indefinitely);
            assert!(
                matches!(outcome, Err(DriveError::NothingToWaitFor)),
                "{outcome:?}"
            );
            assert!(reactor.unpublished.is_empty(), "失效的取消请求应当出队");
            assert!(
                reactor.ring.submission().is_empty(),
                "失效的取消请求不应装进 SQ"
            );
        });
    }

    #[test]
    fn a_multi_shot_dropped_before_publication_never_reaches_the_kernel() {
        // 连接已经在 backlog 里：accept 一旦进入内核就会当场把它接走。
        let listener = listening_socket();
        let _client = std::net::TcpStream::connect(local_address(&listener)).unwrap();

        let mut event_loop = event_loop();
        let listener = event_loop
            .block_on(async move {
                drop(accept_multi(&listener));
                assert_eq!(tracked_operation_count(), 0, "未发布的操作在用户态直接终止");
                // 经过一次 enter：请求若还排在队列里，此时已经进了内核。
                yield_now().await;
                listener
            })
            .unwrap();

        listener.set_nonblocking(true).unwrap();
        listener.accept().expect("连接仍留在 backlog 里");
    }

    #[test]
    fn dropping_an_unpublished_operation_withdraws_it_and_releases_its_resources() {
        let _event_loop = event_loop();
        let probe = Rc::new(());
        drop(start_probed_nop(&probe));
        assert_eq!(tracked_operation_count(), 0, "未发布的操作在用户态直接撤回");
        assert_eq!(Rc::strong_count(&probe), 1, "撤回之后资源随句柄释放");
    }

    #[test]
    fn dropping_a_published_operation_keeps_its_resources_until_its_completion_is_reaped() {
        let (local, peer) = socket_pair();
        let mut event_loop = event_loop();
        let (local, peer) = event_loop
            .block_on(async move {
                // 套接字租约兼作探针：操作持有一份，计数回到 1 说明资源已经释放。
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
                // 经过一次 enter：接收进入内核，停在等数据上。
                yield_now().await;

                drop(operation);
                assert_eq!(
                    tracked_operation_count(),
                    1,
                    "内核可能仍在使用资源，登记要等完成事件"
                );
                assert_eq!(Rc::strong_count(&local), 2, "资源随登记保留");

                spin_until(1000, || tracked_operation_count() == 0).await;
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
    fn dropping_an_operation_whose_completion_was_reaped_releases_its_resources() {
        let mut event_loop = event_loop();
        event_loop
            .block_on(async {
                let probe = Rc::new(());
                let operation = start_probed_nop(&probe);
                spin_until(1000, || tracked_operation_count() == 0).await;
                assert_eq!(Rc::strong_count(&probe), 2, "结果未取，资源留在句柄里");

                drop(operation);
                assert_eq!(Rc::strong_count(&probe), 1);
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
            "旧句柄不能以旧身份撤回新 reactor 的操作"
        );
    }

    #[test]
    fn a_published_send_keeps_its_socket_open_until_it_ends() {
        a_published_operation_keeps_its_socket_open(|socket| {
            let payload = Bytes::from_static(b"stale");
            let entry = opcode::Send::new(
                file_descriptor(socket),
                payload.as_ptr(),
                payload.len() as u32,
            )
            .build();
            // SAFETY: 指针指向 payload 的堆缓冲；fd 由随操作保留的租约保持打开。
            unsafe { start_single_shot(entry, (payload, Rc::clone(socket))) }
        });
    }

    #[test]
    fn a_published_multi_shot_receive_keeps_its_socket_open_until_it_ends() {
        a_published_operation_keeps_its_socket_open(|socket| {
            let entry =
                opcode::RecvMulti::new(file_descriptor(socket), PROVIDED_BUFFER_GROUP).build();
            // SAFETY: 数据只落进 provided buffer 池；fd 由随操作保留的租约保持打开；非负
            // 结果是字节数。
            unsafe { start_multi_shot(entry, ResultKind::ByteCount, usize::MAX, Rc::clone(socket)) }
        });
    }

    /// 操作装进 SQ、还没 enter 时连同本地租约一起被 drop。操作持有的租约让 fd 保持打开：
    /// 号码不会交给新 socket，SQE 被内核取走时也就不会作用到新 socket 上。
    fn a_published_operation_keeps_its_socket_open<O: 'static>(
        start: impl FnOnce(&Rc<Socket>) -> O + 'static,
    ) {
        let (local, old_peer) = socket_pair();
        let mut event_loop = event_loop();
        let (old_peer, fresh_local, fresh_peer) = event_loop
            .block_on(async move {
                let local = Rc::new(local);
                let operation = start(&local);
                with_reactor(|reactor| reactor.publish());
                drop(operation);
                let stale = local.as_raw_fd();
                drop(local);

                let (fresh_local, fresh_peer) = socket_pair();
                assert_ne!(fresh_local.as_raw_fd(), stale, "fd 仍由操作的租约占着");
                assert_ne!(fresh_peer.as_raw_fd(), stale, "fd 仍由操作的租约占着");
                (&fresh_peer).write_all(b"fresh").unwrap();

                spin_until(1000, || tracked_operation_count() == 0).await;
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
    fn an_idle_timed_wait_is_not_an_error() {
        // 内核用 ETIME 表示"等够了但没有事件"。事件循环必须容忍它，否则每次
        // 空闲超时都会让服务退出。
        let mut event_loop = event_loop();
        let started = Instant::now();
        event_loop
            .block_on(async {
                sleep_until(Instant::now() + Duration::from_millis(30)).await;
            })
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(30));
    }

    #[test]
    fn a_loop_with_nothing_to_wait_for_reports_an_error_instead_of_hanging() {
        let mut event_loop = event_loop();
        let error = event_loop
            .block_on(std::future::pending::<()>())
            .expect_err("既没有未结束的操作也没有定时器，应当报错而不是挂死");
        assert!(matches!(error, EventLoopError::Stalled), "{error}");
    }

    #[test]
    fn a_request_withdrawn_before_publication_is_not_something_to_wait_for() {
        // 撤回的请求仍在待发布队列里占着一项，但它永远不会产生完成事件。
        let listener = listening_socket();
        let mut event_loop = event_loop();
        let error = event_loop
            .block_on(async move {
                drop(accept_multi(&listener));
                std::future::pending::<()>().await
            })
            .expect_err("只剩撤回的请求时应当报错而不是挂死");
        assert!(matches!(error, EventLoopError::Stalled), "{error}");
    }

    #[test]
    fn bytes_round_trip_through_a_socket_pair() {
        let (sender, receiver) = socket_pair();

        let mut event_loop = event_loop();
        let received = event_loop
            .block_on(async move {
                let (sender, receiver) = (Rc::new(sender), Rc::new(receiver));
                let payload = Bytes::from_static(b"*1\r\n$4\r\nPING\r\n");
                let entry = opcode::Send::new(
                    file_descriptor(&sender),
                    payload.as_ptr(),
                    payload.len() as u32,
                )
                .build();
                // SAFETY: 指针指向 payload 的堆缓冲，移动 `Bytes` 不移动它的内容（见
                // StableResources）；fd 由随操作保留的租约保持打开。
                let (completion, (payload, _)) =
                    unsafe { start_single_shot(entry, (payload, sender)) }.await;
                assert_eq!(completion.to_result().unwrap() as usize, payload.len());

                let buffer = vec![0_u8; 64];
                let entry = opcode::Recv::new(
                    file_descriptor(&receiver),
                    buffer.as_ptr().cast_mut(),
                    buffer.len() as u32,
                )
                .build();
                // SAFETY: 同上，缓冲在堆上。
                let (completion, (mut buffer, _)) =
                    unsafe { start_single_shot(entry, (buffer, receiver)) }.await;
                let received = completion.to_result().unwrap() as usize;
                buffer.truncate(received);
                buffer
            })
            .unwrap();

        assert_eq!(received, b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(tracked_operation_count(), 0);
    }

    #[test]
    fn a_withdrawn_entry_does_not_publish_the_operation_that_reused_its_key() {
        // SQ 只有一格：一次发布只装得下队列里第一个有效的请求。
        let config = IoUringConfig {
            submission_queue_entries: 1,
            ..IoUringConfig::default()
        };
        let listener = listening_socket();

        let mut event_loop = EventLoop::new(&config).unwrap();
        event_loop
            .block_on(async move {
                let withdrawn = next_operation_id();
                let withdrawn_operation = accept_multi(&listener);
                let earlier = next_operation_id();
                let earlier_operation = start_nop();
                drop(withdrawn_operation);
                let reuser = next_operation_id();
                assert!(reuser.same_slot(withdrawn), "键被复用");
                let reuser_operation = start_nop();

                with_reactor(|reactor| {
                    reactor.publish();
                    assert!(
                        matches!(
                            reactor
                                .operations
                                .get(earlier)
                                .map(|operation| &operation.stage),
                            Some(Stage::Published)
                        ),
                        "排在前面的请求先装进 SQ"
                    );
                    assert!(
                        matches!(
                            reactor
                                .operations
                                .get(reuser)
                                .map(|operation| &operation.stage),
                            Some(Stage::Unpublished(_))
                        ),
                        "复用了键的操作不能借失效项提前发布"
                    );
                });
                earlier_operation.await;
                reuser_operation.await;
            })
            .unwrap();

        assert_eq!(tracked_operation_count(), 0);
    }
}
