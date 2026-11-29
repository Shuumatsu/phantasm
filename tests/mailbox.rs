//! 核间唤醒的内核前提与跨线程邮箱的压力测试。
//!
//! 前五个测试以裸环确认目标内核的行为：环以 `SINGLE_ISSUER + DEFER_TASKRUN` 建立时，
//! `MSG_RING` 能唤醒正在内核里等待的目标核。其余测试让每个核在自己的线程上运行事件循环，经
//! 邮箱收发，或者由核组的停止句柄停下。丢失的唤醒表现为挂死而不是崩溃，所以每个测试只以 `recv_timeout` 等别的
//! 线程的报告，不 join 可能卡在内核里的线程。

use std::cell::Cell;
use std::future::{Future, pending, poll_fn};
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use io_uring::types::{Fd, SubmitArgs, Timespec};
use io_uring::{IoUring, opcode, squeue};
use phantasm::runtime::cores::{CoreId, Mailbox};
use phantasm::runtime::executor::{spawn, yield_now};
use phantasm::runtime::group::{Member, group};
use phantasm::runtime::mailbox::{CoreMailbox, Inbox};
use phantasm::runtime::timers::sleep_until;
use phantasm::runtime::uring::IoUringConfig;
use phantasm::runtime::{EventLoop, EventLoopError};

const WATCHDOG: Duration = Duration::from_secs(10);
/// 压力测试整体的时限：调试构建里十万次往返也只需几秒。
const STRESS_WATCHDOG: Duration = Duration::from_secs(120);
const WAKE_DATA: u64 = 0x7761_6b65;
const WAKE_RESULT: i32 = 7;

/// 与 reactor 的环同样的建立参数。
fn ring() -> IoUring {
    IoUring::builder()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .setup_taskrun_flag()
        .setup_submit_all()
        .setup_cqsize(64)
        .build(16)
        .expect("内核需要支持 SINGLE_ISSUER + DEFER_TASKRUN")
}

/// 环的 fd 的副本，交给别的线程投递唤醒。
fn duplicate(ring: &IoUring) -> OwnedFd {
    // SAFETY: 环在借用期间保持打开。
    unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) }
        .try_clone_to_owned()
        .expect("复制环的 fd")
}

fn wake_entry(target: &OwnedFd, user_data: u64) -> squeue::Entry {
    opcode::MsgRingData::new(Fd(target.as_raw_fd()), WAKE_RESULT, WAKE_DATA, None)
        .build()
        .user_data(user_data)
}

/// 从本线程的新环向 `target` 投递一次唤醒，成功时不在本环留下完成事件。
fn send_wake(target: &OwnedFd) {
    let mut ring = ring();
    let entry = wake_entry(target, 1).flags(squeue::Flags::SKIP_SUCCESS);
    // SAFETY: 唤醒不引用用户内存；目标 fd 在提交期间保持打开。
    unsafe { ring.submission().push(&entry) }.expect("SQ 有空位");
    ring.submit().expect("提交唤醒");
    assert!(
        ring.completion().is_empty(),
        "成功的唤醒不在发送方留下完成事件"
    );
}

/// 取出唯一的完成事件：唤醒带来的 user_data 与结果。
fn single_completion(ring: &mut IoUring) -> (u64, i32) {
    let mut completion = ring.completion();
    let event = completion.next().expect("唤醒的完成事件已经到达");
    assert!(completion.next().is_none(), "只有一个完成事件");
    (event.user_data(), event.result())
}

/// 目标线程的报告：在内核里等了多久，收到的完成事件。
struct Woken {
    waited: Duration,
    completion: (u64, i32),
}

/// 在新线程上建环，把环的副本交回，再以 `wait` 等待，报告等了多久与收到的完成事件。
fn spawn_target(
    wait: impl FnOnce(&mut IoUring) + Send + 'static,
) -> (OwnedFd, mpsc::Receiver<Woken>) {
    let (ring_sender, ring_receiver) = mpsc::channel();
    let (report, reported) = mpsc::channel();
    thread::spawn(move || {
        let mut ring = ring();
        // 交回环之前计时：调用方拿到环之后才可能唤醒它，等过的下限不受本线程何时被调度影响。
        let started = Instant::now();
        ring_sender.send(duplicate(&ring)).unwrap();
        wait(&mut ring);
        let waited = started.elapsed();
        let _ = report.send(Woken {
            waited,
            completion: single_completion(&mut ring),
        });
    });
    let target = ring_receiver
        .recv_timeout(WATCHDOG)
        .expect("目标线程建好环");
    (target, reported)
}

#[test]
fn msg_ring_wakes_a_ring_blocked_in_the_kernel() {
    let (target, reported) = spawn_target(|ring| {
        ring.submit_and_wait(1).expect("等待完成事件");
    });
    // 让目标先进入内核等待。
    thread::sleep(Duration::from_millis(100));
    send_wake(&target);

    let Woken { waited, completion } = reported
        .recv_timeout(WATCHDOG)
        .expect("MSG_RING 应当唤醒在内核里等待的环");
    assert!(
        waited >= Duration::from_millis(50),
        "目标确实等过：{waited:?}"
    );
    assert_eq!(completion, (WAKE_DATA, WAKE_RESULT));
}

#[test]
fn a_wake_sent_before_the_target_blocks_is_kept() {
    let (sent, wake_sent) = mpsc::channel::<()>();
    let (target, reported) = spawn_target(move |ring| {
        wake_sent.recv().unwrap();
        ring.submit_and_wait(1).expect("等待完成事件");
    });
    send_wake(&target);
    sent.send(()).unwrap();

    let Woken { waited, completion } = reported
        .recv_timeout(WATCHDOG)
        .expect("目标阻塞之前送达的唤醒不能丢");
    assert!(
        waited < Duration::from_secs(1),
        "唤醒已经送达，等待应当立即返回：{waited:?}"
    );
    assert_eq!(completion, (WAKE_DATA, WAKE_RESULT));
}

#[test]
fn msg_ring_ends_a_timed_wait_early() {
    let (target, reported) = spawn_target(|ring| {
        let timeout = Timespec::new().sec(30);
        ring.submitter()
            .submit_with_args(1, &SubmitArgs::new().timespec(&timeout))
            .expect("限时等待完成事件");
    });
    thread::sleep(Duration::from_millis(100));
    send_wake(&target);

    let Woken { waited, completion } = reported
        .recv_timeout(WATCHDOG)
        .expect("MSG_RING 应当提前结束限时等待");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
    assert_eq!(completion, (WAKE_DATA, WAKE_RESULT));
}

#[test]
fn a_non_blocking_enter_flushes_a_pending_remote_wake() {
    let (sent, wake_sent) = mpsc::channel::<()>();
    let (target, reported) = spawn_target(move |ring| {
        wake_sent.recv().unwrap();
        assert!(
            ring.submission().taskrun(),
            "忙碌的目标从 SQ 的标志看到有待处理的完成事件"
        );
        assert!(
            ring.completion().is_empty(),
            "完成事件要等目标进入内核才冲出"
        );
        ring.submit().expect("不阻塞的 enter");
    });
    send_wake(&target);
    sent.send(()).unwrap();

    let Woken { completion, .. } = reported
        .recv_timeout(WATCHDOG)
        .expect("目标线程报告完成事件");
    assert_eq!(completion, (WAKE_DATA, WAKE_RESULT));
}

#[test]
fn a_successful_wake_posts_nothing_on_the_sender_and_a_failed_one_reports_its_errno() {
    let (target, reported) = spawn_target(|ring| {
        ring.submit_and_wait(1).expect("等待完成事件");
    });
    send_wake(&target);
    let Woken { completion, .. } = reported.recv_timeout(WATCHDOG).expect("目标收到唤醒");
    assert_eq!(completion, (WAKE_DATA, WAKE_RESULT));

    // SAFETY: eventfd 的参数都是合法值，返回值立即检查。
    let event = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    assert!(event >= 0, "eventfd 失败");
    // SAFETY: fd 刚由 eventfd 返回，此后只归这里所有。
    let not_a_ring = unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(event) };
    let mut ring = ring();
    let entry = wake_entry(&not_a_ring, 42).flags(squeue::Flags::SKIP_SUCCESS);
    // SAFETY: 唤醒不引用用户内存；目标 fd 在提交期间保持打开。
    unsafe { ring.submission().push(&entry) }.expect("SQ 有空位");
    ring.submit().expect("提交唤醒");
    assert_eq!(
        single_completion(&mut ring),
        (42, -libc::EBADFD),
        "失败的唤醒以自己的 user_data 报告错误码，submit 返回时已经可见"
    );
}

/// 一组 `cores` 个核，各核带着自己的邮箱端，每条通道的容量为 `capacity`。
fn cores_with_mailboxes<M>(cores: usize, capacity: usize) -> Vec<(Member, CoreMailbox<M>)> {
    let (members, _shutdown) = group(cores);
    members
        .into_iter()
        .zip(CoreMailbox::network(cores, capacity))
        .collect()
}

/// 以 `member` 加入核组的事件循环。
fn join(member: Member) -> EventLoop {
    EventLoop::join(&IoUringConfig::default(), member).expect("建立事件循环")
}

/// 在新线程上运行一个核：建事件循环，挂上邮箱端，以发送端与收件端运行 `body`，完成之后报告它的
/// 结果。
fn run_core<M, F>(
    (member, mailbox): (Member, CoreMailbox<M>),
    body: impl FnOnce(Rc<dyn Mailbox<M>>, Inbox<M>) -> F + Send + 'static,
) -> mpsc::Receiver<F::Output>
where
    M: Send + 'static,
    F: Future + 'static,
    F::Output: Send + 'static,
{
    let (report, reported) = mpsc::channel();
    thread::spawn(move || {
        let mut event_loop = join(member);
        let (mailbox, inbox) = mailbox.attach(&mut event_loop);
        let output = event_loop
            .block_on(body(mailbox, inbox))
            .expect("事件循环正常运转");
        let _ = report.send(output);
    });
    reported
}

/// 等核的报告，超时说明有唤醒丢失。
#[track_caller]
fn outcome<T>(reported: &mpsc::Receiver<T>) -> T {
    reported
        .recv_timeout(STRESS_WATCHDOG)
        .expect("核没有在时限内完成：唤醒丢失，或者核的线程 panic")
}

async fn sleep_for(duration: Duration) {
    sleep_until(Instant::now() + duration).await;
}

const FIRST: CoreId = CoreId::new(0);
const SECOND: CoreId = CoreId::new(1);
const ACKNOWLEDGED: u64 = u64::MAX;

#[test]
fn an_overflowing_channel_delivers_every_message_in_send_order() {
    const MESSAGES: u64 = 100_000;
    let mut cores = cores_with_mailboxes(2, 4);
    let receiver = cores.pop().unwrap();
    let sender = cores.pop().unwrap();

    let sent = run_core(sender, |mailbox, mut inbox| async move {
        for burst in 0..MESSAGES / 1000 {
            for message in burst * 1000..(burst + 1) * 1000 {
                mailbox.send(SECOND, message);
            }
            yield_now().await;
        }
        // 接收方收齐之后才确认：在此之前事件循环一直在转，溢出队列随轮末刷出。
        inbox.ready().await;
        inbox.try_receive()
    });
    let received = run_core(receiver, |mailbox, mut inbox| async move {
        let mut next = 0;
        while next < MESSAGES {
            inbox.ready().await;
            // 慢接收方：每轮至多取 16 条，每取 4096 条睡一毫秒。
            for _ in 0..16 {
                let Some((from, message)) = inbox.try_receive() else {
                    break;
                };
                assert_eq!((from, message), (FIRST, next), "消息按发送次序到达");
                next += 1;
                if next % 4096 == 0 {
                    sleep_for(Duration::from_millis(1)).await;
                }
            }
            yield_now().await;
        }
        mailbox.send(FIRST, ACKNOWLEDGED);
        next
    });

    assert_eq!(outcome(&received), MESSAGES);
    assert_eq!(outcome(&sent), Some((SECOND, ACKNOWLEDGED)));
}

#[test]
fn a_parked_sender_resumes_flushing_when_the_receiver_drains() {
    const MESSAGES: u64 = 64;
    let mut cores = cores_with_mailboxes(2, 4);
    let receiver = cores.pop().unwrap();
    let sender = cores.pop().unwrap();

    let sent = run_core(sender, |mailbox, mut inbox| async move {
        for message in 0..MESSAGES {
            mailbox.send(SECOND, message);
        }
        // 通道只装得下 4 条，其余留在溢出队列；本核随即停泊，只有接收方腾出空位时唤醒它，才能
        // 继续刷出。
        inbox.ready().await;
        inbox.try_receive()
    });
    // 让发送方先在满了的通道前停泊。
    thread::sleep(Duration::from_millis(100));
    let received = run_core(receiver, |mailbox, mut inbox| async move {
        let mut received = Vec::new();
        while received.len() < MESSAGES as usize {
            inbox.ready().await;
            // 每轮只取一条：发送方每刷出一批，都要等接收方再唤醒它。
            let (from, message) = inbox.try_receive().expect("有消息才就绪");
            assert_eq!(from, FIRST);
            received.push(message);
            yield_now().await;
        }
        mailbox.send(FIRST, ACKNOWLEDGED);
        received
    });

    assert_eq!(outcome(&received), (0..MESSAGES).collect::<Vec<_>>());
    assert_eq!(outcome(&sent), Some((SECOND, ACKNOWLEDGED)));
}

#[test]
fn parking_racing_with_sends_never_loses_a_wake() {
    const ROUNDS: u64 = 100_000;
    let mut cores = cores_with_mailboxes(2, 4);
    let answering = cores.pop().unwrap();
    let asking = cores.pop().unwrap();

    // 两边每次都等对方的消息，等待时停泊：每条消息都与对方的停泊竞争。
    let asked = run_core(asking, |mailbox, mut inbox| async move {
        for round in 0..ROUNDS {
            mailbox.send(SECOND, round);
            inbox.ready().await;
            assert_eq!(inbox.try_receive(), Some((SECOND, round)));
        }
        ROUNDS
    });
    let answered = run_core(answering, |mailbox, mut inbox| async move {
        for round in 0..ROUNDS {
            inbox.ready().await;
            assert_eq!(inbox.try_receive(), Some((FIRST, round)));
            mailbox.send(FIRST, round);
        }
        ROUNDS
    });

    assert_eq!(outcome(&answered), ROUNDS);
    assert_eq!(outcome(&asked), ROUNDS);
}

/// xorshift64：各核以不同的种子取随机数，结果可复现。
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

#[test]
fn all_to_all_traffic_keeps_per_channel_order() {
    const CORES: usize = 4;
    const PER_CHANNEL: u64 = 20_000;
    let finished = Arc::new(AtomicUsize::new(0));

    let reports: Vec<_> = cores_with_mailboxes(CORES, 8)
        .into_iter()
        .enumerate()
        .map(|(core, member)| {
            let finished = Arc::clone(&finished);
            run_core(member, move |mailbox, mut inbox| async move {
                let mut random = Random(0x9e37_79b9_7f4a_7c15 ^ core as u64);
                let mut sent = [0_u64; CORES];
                let mut received = [0_u64; CORES];
                let peers = || (0..CORES).filter(move |&peer| peer != core);
                loop {
                    let sending = peers().any(|peer| sent[peer] < PER_CHANNEL);
                    for _ in 0..random.below(64) {
                        let peer = peers()
                            .nth(random.below(CORES as u64 - 1) as usize)
                            .unwrap();
                        if sent[peer] < PER_CHANNEL {
                            mailbox.send(CoreId::new(peer), sent[peer]);
                            sent[peer] += 1;
                        }
                    }
                    while let Some((from, message)) = inbox.try_receive() {
                        assert_eq!(message, received[from.index()], "来自核 {from} 的消息乱序");
                        received[from.index()] += 1;
                    }
                    if !sending && peers().all(|peer| received[peer] == PER_CHANNEL) {
                        break;
                    }
                    match random.below(4) {
                        0 => sleep_for(Duration::from_micros(random.below(500))).await,
                        // 发完之后只靠别的核唤醒。
                        1 if !sending => inbox.ready().await,
                        _ => yield_now().await,
                    }
                }
                // 别的核还在收时继续转：溢出队列只在事件循环运转时刷出，腾出空位的唤醒也照常响应。
                finished.fetch_add(1, Ordering::SeqCst);
                while finished.load(Ordering::SeqCst) < CORES {
                    sleep_for(Duration::from_millis(1)).await;
                }
                received
            })
        })
        .collect();

    for (core, reported) in reports.iter().enumerate() {
        let received = outcome(reported);
        for (peer, count) in received.into_iter().enumerate() {
            let expected = if peer == core { 0 } else { PER_CHANNEL };
            assert_eq!(count, expected, "核 {core} 收到核 {peer} 的消息数");
        }
    }
}

/// 停下的核报告的结局：事件循环是否以 `Stopped` 结束。
fn stop_reports(members: Vec<Member>) -> mpsc::Receiver<bool> {
    let (report, reported) = mpsc::channel();
    for member in members {
        let report = report.clone();
        thread::spawn(move || {
            let ended = join(member).block_on(pending::<()>());
            let _ = report.send(matches!(ended, Err(EventLoopError::Stopped)));
        });
    }
    reported
}

#[track_caller]
fn expect_stopped(reported: &mpsc::Receiver<bool>, cores: usize) {
    for _ in 0..cores {
        let stopped = reported
            .recv_timeout(WATCHDOG)
            .expect("核没有在时限内停下：唤醒丢失");
        assert!(stopped, "核以 Stopped 结束");
    }
}

#[test]
fn a_core_that_joins_after_the_stop_sees_it_when_it_first_parks() {
    const CORES: usize = 3;
    let (members, shutdown) = group(CORES);
    let failures = shutdown.stop();
    assert!(
        failures.is_empty(),
        "还没有发布环的核无需唤醒：{failures:?}"
    );
    expect_stopped(&stop_reports(members), CORES);
}

#[test]
fn a_single_core_group_stops_too() {
    let (members, shutdown) = group(1);
    let reported = stop_reports(members);
    thread::sleep(Duration::from_millis(100));
    let failures = shutdown.stop();
    assert!(failures.is_empty(), "唤醒失败：{failures:?}");
    expect_stopped(&reported, 1);
}

#[test]
fn stopping_wakes_cores_parked_in_the_kernel() {
    const CORES: usize = 3;
    let (members, shutdown) = group(CORES);
    let reported = stop_reports(members);
    // 各核加入核组之后无事可做，在内核里停泊。
    thread::sleep(Duration::from_millis(100));
    let failures = shutdown.stop();
    assert!(failures.is_empty(), "唤醒失败：{failures:?}");
    expect_stopped(&reported, CORES);
}

/// 析构时报告自己，并唤醒另一个任务，像连接结束时归还名额、唤醒等名额的接受循环。
struct WakeOnDrop {
    waiting: Rc<Cell<Option<std::task::Waker>>>,
    dropped: mpsc::Sender<&'static str>,
}

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        if let Some(waker) = self.waiting.take() {
            waker.wake();
        }
        let _ = self.dropped.send("让出的任务");
    }
}

#[test]
fn a_stopped_core_cancels_tasks_that_wake_each_other_while_dropping() {
    const CORES: usize = 2;
    let (members, shutdown) = group(CORES);
    let (dropped, cancelled) = mpsc::channel();
    let threads: Vec<_> = members
        .into_iter()
        .map(|member| {
            let dropped = dropped.clone();
            thread::spawn(move || {
                let mut event_loop = join(member);
                // 一个任务只把 waker 留给另一个任务，另一个任务不停让出、析构时唤醒它。
                let waiting = Rc::new(Cell::new(None));
                let slot = Rc::clone(&waiting);
                let report = ReportOnDrop(dropped.clone());
                spawn(poll_fn(move |context| {
                    let _ = &report;
                    slot.set(Some(context.waker().clone()));
                    std::task::Poll::<()>::Pending
                }))
                .detach();
                let guard = WakeOnDrop { waiting, dropped };
                spawn(async move {
                    let _guard = guard;
                    loop {
                        yield_now().await;
                    }
                })
                .detach();
                let ended = event_loop.block_on(pending::<()>());
                assert!(matches!(ended, Err(EventLoopError::Stopped)));
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(100));
    let failures = shutdown.stop();
    assert!(failures.is_empty(), "唤醒失败：{failures:?}");
    for thread in threads {
        assert!(
            thread.join().is_ok(),
            "核的线程正常退出，没有在析构中 panic"
        );
    }
    drop(dropped);
    let reports: Vec<_> = cancelled.iter().collect();
    for task in ["让出的任务", "等待的任务"] {
        assert_eq!(
            reports.iter().filter(|&&report| report == task).count(),
            CORES,
            "每个核上的{task}都已取消：{reports:?}"
        );
    }
}

struct ReportOnDrop(mpsc::Sender<&'static str>);

impl Drop for ReportOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send("等待的任务");
    }
}
