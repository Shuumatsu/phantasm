//! io_uring 环的持有者：提交 SQE、收割 CQE。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use io_uring::types::{SubmitArgs, Timespec};
use io_uring::{IoUring, cqueue, opcode, squeue};
use slab::Slab;

use super::completion::Completion;
use super::multi_shot::{MultiShot, MultiShotShared, ResultKind};
use super::provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBufferPool};
use super::single_shot::{SingleShot, SingleShotShared, StableResources};
use crate::config::IoUringConfig;

/// 不需要路由完成事件的 SQE（取消请求）用这个 `user_data`。它解码出的键是
/// `u32::MAX`，登记表不可能长到这么大，所以不会与任何 [`OperationId`] 相撞。
const UNTRACKED: u64 = u64::MAX;

/// 一个在飞操作的身份，即 SQE 的 `user_data`：低 32 位是登记表的键，高 32 位是
/// 登记时的代数。
///
/// 键会复用，身份不会。取消请求从发出到被内核处理之间，目标操作可能已经结束、
/// 键已经交给了新操作（例如同一批完成事件里先触发背压取消、随后操作自行结束）。
/// 按键取消会误杀新操作；按身份取消只会落空，内核回 `ENOENT`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationId(u64);

impl OperationId {
    fn new(key: usize, generation: u32) -> Self {
        debug_assert!(
            key < u32::MAX as usize,
            "在飞操作数超出了 user_data 的编码范围"
        );
        Self(u64::from(generation) << 32 | key as u64)
    }

    fn key(self) -> usize {
        (self.0 & u64::from(u32::MAX)) as usize
    }
}

thread_local! {
    /// 本线程的 reactor。
    ///
    /// 与运行队列一样是线程私有的：环用 `IORING_SETUP_SINGLE_ISSUER` 建立，只允许
    /// 一个线程提交，所以"每线程一个 reactor"不是简化而是内核要求。
    static REACTOR: RefCell<Option<Reactor>> = const { RefCell::new(None) };
}

/// 在当前线程安装 reactor，guard drop 时卸载。
pub(crate) fn install(config: &IoUringConfig) -> io::Result<Installed> {
    let reactor = Reactor::new(config)?;
    REACTOR.with_borrow_mut(|installed| {
        assert!(installed.is_none(), "当前线程已经安装了 reactor");
        *installed = Some(reactor);
    });
    Ok(Installed)
}

/// 安装 reactor 的凭证。
pub(crate) struct Installed;

impl Drop for Installed {
    fn drop(&mut self) {
        REACTOR.with_borrow_mut(|installed| *installed = None);
    }
}

/// 提交一个单发操作。
///
/// `entry` 上的 `user_data` 会被覆盖成操作的身份。
///
/// # Safety
///
/// `entry` 里的裸指针必须指向 `resources` 内部，且在操作完成前保持有效。
/// 调用方应当把这个函数包装成针对具体操作的安全接口。
pub(crate) unsafe fn submit_single_shot<R: StableResources>(
    entry: squeue::Entry,
    resources: R,
) -> SingleShot<R> {
    with_reactor(|reactor| {
        let shared = SingleShotShared::submitted();
        let id = reactor.register(RegisteredOperation::SingleShot(Rc::clone(&shared)));
        // SAFETY: 由本函数的调用方保证。
        unsafe { reactor.enqueue(entry.user_data(id.0)) };
        SingleShot::new(shared, resources)
    })
}

/// 提交一个多发操作。未取事件达到 `pending_limit` 时自动请求取消，见
/// [`MultiShot`] 所在模块的文档。
///
/// `entry` 上的 `user_data` 会被覆盖成操作的身份。
///
/// # Safety
///
/// `entry` 不得引用任何用户内存：多发操作没有随行资源，数据只能落进
/// provided buffer 池。
///
/// `result_kind` 必须如实描述 `entry` 的非负结果：声明为
/// [`ResultKind::FileDescriptor`] 时，每个非负结果都会被当作无主的新 fd 接管并
/// 最终关闭。
pub(crate) unsafe fn submit_multi_shot(
    entry: squeue::Entry,
    result_kind: ResultKind,
    pending_limit: usize,
) -> MultiShot {
    with_reactor(|reactor| {
        let shared = MultiShotShared::new(result_kind, pending_limit);
        let id = reactor.register(RegisteredOperation::MultiShot(Rc::clone(&shared)));
        // SAFETY: 由本函数的调用方保证。
        unsafe { reactor.enqueue(entry.user_data(id.0)) };
        MultiShot::new(shared, id)
    })
}

/// 请求取消一个仍在运行的多发操作。
///
/// 在 drop 路径上调用，所以容忍 reactor 已经卸载（例如线程退出时任务晚于 reactor
/// 析构）：环已经不在，操作自然也不在了。
pub(crate) fn cancel(id: OperationId) {
    let _ = REACTOR.try_with(|installed| {
        if let Some(reactor) = installed.borrow_mut().as_mut() {
            // SAFETY: 取消请求不引用任何用户内存。
            unsafe { reactor.enqueue(cancellation(id)) };
        }
    });
}

fn cancellation(id: OperationId) -> squeue::Entry {
    opcode::AsyncCancel::new(id.0).build().user_data(UNTRACKED)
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

/// 提交攒下的 SQE；`wait_for > 0` 时阻塞等待完成事件，最多等 `timeout`。
pub(crate) fn submit_and_wait(wait_for: usize, timeout: Option<Duration>) -> io::Result<usize> {
    with_reactor(|reactor| reactor.submit_and_wait(wait_for, timeout))
}

/// 收割完成事件并唤醒等待者，返回唤醒数量。
pub(crate) fn reap_completions() -> usize {
    with_reactor(Reactor::reap_completions)
}

/// 在飞操作数。事件循环用它判断"是不是已经无事可等"。
pub fn in_flight_count() -> usize {
    with_reactor(|reactor| reactor.operations.len())
}

/// 在当前线程的 reactor 上执行 `action`。
///
/// 借用绝不允许跨越 await：所有调用点都是短函数，借用在返回前结束。
fn with_reactor<T>(action: impl FnOnce(&mut Reactor) -> T) -> T {
    REACTOR.with_borrow_mut(|installed| {
        let reactor = installed
            .as_mut()
            .expect("reactor 未安装：io_uring 操作只能在 EventLoop 内部发起");
        action(reactor)
    })
}

struct Reactor {
    ring: IoUring,
    /// 登记表；键编码在 [`OperationId`] 里。
    operations: Slab<RegisteredOperation>,
    /// 下一个登记的操作的代数。
    next_generation: u32,
    /// 还没放进 SQ 环的 SQE：环满时的溢出，以及收割期间产生的取消请求（收割时
    /// 环被完成队列借着）。下一次提交前灌进去。
    deferred: VecDeque<squeue::Entry>,
    /// 必须排在 `ring` 之后：字段按声明顺序 drop，环先关闭、内核不再写入，buffer
    /// 内存才可能释放。
    provided_buffers: Rc<ProvidedBufferPool>,
}

enum RegisteredOperation {
    SingleShot(Rc<SingleShotShared>),
    /// 直到最后一个事件才注销，此前它的身份始终有效，取消请求才能指认它。
    MultiShot(Rc<MultiShotShared>),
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
            operations: Slab::new(),
            next_generation: 0,
            deferred: VecDeque::new(),
            provided_buffers,
        })
    }

    fn register(&mut self, operation: RegisteredOperation) -> OperationId {
        let key = self.operations.insert(operation);
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(1);
        OperationId::new(key, generation)
    }

    /// 把 SQE 放进提交队列；队列满就先排队。
    ///
    /// # Safety
    ///
    /// `entry` 引用的内存在操作完成前必须有效，见 [`submit_single_shot`]。
    unsafe fn enqueue(&mut self, entry: squeue::Entry) {
        // SAFETY: 由调用方保证 entry 引用的内存在操作完成前有效。
        if unsafe { self.ring.submission().push(&entry) }.is_err() {
            self.deferred.push_back(entry);
        }
    }

    fn flush_deferred(&mut self) {
        let Self { ring, deferred, .. } = self;
        let mut submission = ring.submission();
        while let Some(entry) = deferred.front() {
            // SAFETY: 这些 entry 进 deferred 之前就已经满足 enqueue 的契约。
            if unsafe { submission.push(entry) }.is_err() {
                break;
            }
            deferred.pop_front();
        }
    }

    fn submit_and_wait(&mut self, wait_for: usize, timeout: Option<Duration>) -> io::Result<usize> {
        self.flush_deferred();

        let submitter = self.ring.submitter();
        let outcome = match timeout {
            None => submitter.submit_and_wait(wait_for),
            Some(timeout) => {
                let deadline = Timespec::new()
                    .sec(timeout.as_secs())
                    .nsec(timeout.subsec_nanos());
                submitter.submit_with_args(wait_for, &SubmitArgs::new().timespec(&deadline))
            }
        };

        match outcome {
            Ok(submitted) => Ok(submitted),
            // 等够了但没有事件。内核用 ETIME 表达，不是错误。
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(0),
            // 信号打断，下一轮继续。
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(0),
            // CQ 环满，内核暂时不收新的提交。先收割再重试。
            Err(error) if error.raw_os_error() == Some(libc::EBUSY) => Ok(0),
            Err(error) => Err(error),
        }
    }

    /// 收割完成事件并唤醒等待者。
    ///
    /// 唤醒在持有 reactor 借用的情况下进行：`Waker::wake` 只是把 `Runnable` 推进
    /// 运行队列，不会执行任务体，因此不可能重入 reactor。
    fn reap_completions(&mut self) -> usize {
        let Self {
            ring,
            operations,
            deferred,
            provided_buffers,
            ..
        } = self;
        let mut queue = ring.completion();
        queue.sync();

        let mut woken = 0;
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
            if event.user_data() == UNTRACKED {
                continue;
            }
            let id = OperationId(event.user_data());
            let key = id.key();

            // 登记表只在最后一个完成事件时注销，所以带身份的事件一定找得到操作。
            let Some(operation) = operations.get(key) else {
                debug_assert!(false, "完成事件 {id:?} 找不到登记的操作");
                continue;
            };
            let waker = match operation {
                RegisteredOperation::SingleShot(shared) => {
                    let waker = shared.complete(completion);
                    operations.remove(key);
                    waker
                }
                RegisteredOperation::MultiShot(shared) => {
                    let is_last = !cqueue::more(completion.flags);
                    let delivered = shared.deliver(completion, buffer, is_last);
                    if delivered.cancel {
                        deferred.push_back(cancellation(id));
                    }
                    if is_last {
                        operations.remove(key);
                    }
                    delivered.waker
                }
            };
            if let Some(waker) = waker {
                waker.wake();
                woken += 1;
            }
        }
        woken
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use io_uring::{opcode, types};
    use socket2::{Domain, Socket, Type};

    use super::{
        OperationId, PROVIDED_BUFFER_GROUP, ResultKind, cancel, in_flight_count, submit_multi_shot,
        submit_single_shot, with_reactor,
    };
    use crate::config::IoUringConfig;
    use crate::runtime::EventLoop;
    use crate::runtime::executor::yield_now;
    use crate::runtime::timers::sleep_until;

    fn event_loop() -> EventLoop {
        EventLoop::new(&IoUringConfig::default())
            .expect("内核需要支持 SINGLE_ISSUER + DEFER_TASKRUN")
    }

    /// 下一个登记的操作将得到的身份。
    fn next_operation_id() -> OperationId {
        with_reactor(|reactor| {
            OperationId::new(reactor.operations.vacant_key(), reactor.next_generation)
        })
    }

    fn file_descriptor(socket: &Socket) -> types::Fd {
        types::Fd(std::os::fd::AsRawFd::as_raw_fd(socket))
    }

    /// 提交一个无操作，用于验证提交/收割回路本身。
    fn submit_nop() -> super::SingleShot<()> {
        // SAFETY: Nop 不引用任何内存。
        unsafe { submit_single_shot(opcode::Nop::new().build(), ()) }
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
    fn a_submitted_operation_completes() {
        let mut event_loop = event_loop();
        let completion = event_loop.block_on(async { submit_nop().await.0 }).unwrap();
        assert_eq!(completion.to_result().unwrap(), 0);
        assert_eq!(in_flight_count(), 0, "完成后登记必须注销");
    }

    #[test]
    fn more_operations_than_the_submission_queue_holds_are_deferred_not_dropped() {
        let config = IoUringConfig {
            submission_queue_entries: 8,
            completion_queue_entries: 256,
            ..IoUringConfig::default()
        };
        let mut event_loop = EventLoop::new(&config).unwrap();

        let completed = event_loop
            .block_on(async {
                // 远超 SQ 深度：多出来的必须排进 deferred 队列，而不是丢掉。
                let operations: Vec<_> = (0..64).map(|_| submit_nop()).collect();
                let mut completed = 0;
                for operation in operations {
                    operation.await.0.to_result().unwrap();
                    completed += 1;
                }
                completed
            })
            .unwrap();

        assert_eq!(completed, 64);
        assert_eq!(in_flight_count(), 0);
    }

    #[test]
    fn dropping_an_operation_escrows_its_resources_until_the_completion_arrives() {
        let mut event_loop = event_loop();
        event_loop
            .block_on(async {
                let buffer = vec![0_u8; 4096];
                // SAFETY: Nop 不读这块缓冲；这里只是要一个非空的 resources 来
                // 验证寄存路径。
                let operation = unsafe { submit_single_shot(opcode::Nop::new().build(), buffer) };
                drop(operation);
                assert_eq!(in_flight_count(), 1, "内核可能仍持有资源，登记不能立刻注销");

                spin_until(1000, || in_flight_count() == 0).await;
            })
            .unwrap();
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
            .expect_err("既没有在飞操作也没有定时器，应当报错而不是挂死");
        assert!(error.to_string().contains("无事可等"), "{error}");
    }

    #[test]
    fn bytes_round_trip_through_a_socket_pair() {
        let (sender, receiver) =
            Socket::pair(Domain::UNIX, Type::STREAM, None).expect("socketpair");
        let sender_fd = types::Fd(std::os::fd::AsRawFd::as_raw_fd(&sender));
        let receiver_fd = types::Fd(std::os::fd::AsRawFd::as_raw_fd(&receiver));

        let mut event_loop = event_loop();
        let received = event_loop
            .block_on(async move {
                let payload = Bytes::from_static(b"*1\r\n$4\r\nPING\r\n");
                let entry =
                    opcode::Send::new(sender_fd, payload.as_ptr(), payload.len() as u32).build();
                // SAFETY: 指针指向 payload 的堆缓冲；payload 随操作一起移动，
                // 而移动 `Bytes` 不移动它的内容（见 StableResources）。
                let (completion, payload) = unsafe { submit_single_shot(entry, payload) }.await;
                assert_eq!(completion.to_result().unwrap() as usize, payload.len());

                let buffer = vec![0_u8; 64];
                let entry =
                    opcode::Recv::new(receiver_fd, buffer.as_ptr().cast_mut(), buffer.len() as u32)
                        .build();
                // SAFETY: 同上，缓冲在堆上且随操作移动。
                let (completion, mut buffer) = unsafe { submit_single_shot(entry, buffer) }.await;
                let received = completion.to_result().unwrap() as usize;
                buffer.truncate(received);
                buffer
            })
            .unwrap();

        assert_eq!(received, b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(in_flight_count(), 0);
    }

    #[test]
    fn a_stale_cancellation_misses_the_operation_that_reused_its_key() {
        // 第一对 socket 上的多发接收读到 EOF 自然结束，腾出它的键；第二对上的
        // 单发接收随即复用这个键。发给前者的取消请求此时已经过期。
        let (first_peer, first) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
        let (second_peer, second) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();

        let mut event_loop = event_loop();
        let received = event_loop
            .block_on(async move {
                let stale = next_operation_id();
                let entry =
                    opcode::RecvMulti::new(file_descriptor(&first), PROVIDED_BUFFER_GROUP).build();
                // SAFETY: 选 buffer 的接收不引用调用方内存。
                let mut ended =
                    unsafe { submit_multi_shot(entry, ResultKind::ByteCount, usize::MAX) };
                drop(first_peer);
                let end_of_stream = ended.next_event().await.expect("EOF 事件");
                assert_eq!(end_of_stream.completion.result, 0);
                assert!(ended.next_event().await.is_none(), "EOF 之后操作结束");

                assert_eq!(next_operation_id().key(), stale.key(), "键被复用");
                let buffer = vec![0_u8; 16];
                let entry = opcode::Recv::new(
                    file_descriptor(&second),
                    buffer.as_ptr().cast_mut(),
                    buffer.len() as u32,
                )
                .build();
                // SAFETY: 缓冲在堆上且随操作移动。
                let receive = unsafe { submit_single_shot(entry, buffer) };

                cancel(stale);
                // 让取消请求先提交、落空，再给第二对 socket 发数据。
                for _ in 0..8 {
                    yield_now().await;
                }
                second_peer.send(b"x").unwrap();
                let (completion, _) = receive.await;
                completion.to_result()
            })
            .unwrap();

        assert_eq!(received.expect("过期的取消请求不能误杀复用了键的操作"), 1);
    }
}
