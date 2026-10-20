//! 演示 wake.rs 的两条唤醒路径（仅 Linux，io_uring 不支持 macOS）：
//!
//! - 路径 A：核 0 经 mailbox 发消息给核 1，mailbox 认领核 1 的停泊标志，
//!           调 `submit_wake(1)` → MSG_RING SQE 随核 0 的 enter 投进核 1 的环。
//!
//! - 路径 B：主线程调 `shutdown.stop()` → `wake_from_outside` 建临时环，
//!           向所有已发布的核投 MSG_RING，同步等结果。
//!
//! 运行：cargo run --example wake_demo

use std::rc::Rc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use phantasm::runtime::cores::{self, CoreId};
use phantasm::runtime::mailbox::{CoreMailbox, Inbox, Mailbox};
use phantasm::runtime::uring::IoUringConfig;
use phantasm::runtime::{EventLoop, EventLoopError};

fn main() {
    // ── 建立 2 核核组 ────────────────────────────────────────────────────
    // group() 分配：
    //   members[0] → 核 0 的 Member（移到核 0 的线程）
    //   members[1] → 核 1 的 Member（移到核 1 的线程）
    //   shutdown   → 可以在任何线程（包括主线程）上调用
    let (mut members, shutdown) = cores::group(2);
    let member_1 = members.pop().unwrap();
    let member_0 = members.pop().unwrap();

    // ── 核间邮箱网络 ─────────────────────────────────────────────────────
    // mailboxes[0] 属于核 0，mailboxes[1] 属于核 1；各自移到所属线程 attach。
    let mut mailboxes: Vec<CoreMailbox<String>> = CoreMailbox::network(2, /*capacity=*/ 16);
    let mailbox_1 = mailboxes.pop().unwrap(); // 核 1 的邮箱端
    let mailbox_0 = mailboxes.pop().unwrap(); // 核 0 的邮箱端

    let config = IoUringConfig::default();
    let config_0 = config.clone();

    // 用 Barrier 让两个核都 attach 之后再开始，避免核 0 发消息时核 1 还没就绪。
    let barrier = Arc::new(Barrier::new(2));

    // ── 核 1 的线程 ──────────────────────────────────────────────────────
    let barrier_1 = Arc::clone(&barrier);
    let t1 = thread::Builder::new()
        .name("core-1".into())
        .spawn(move || {
            // EventLoop::join 内部：
            //   uring::join(rings, core=1)
            //     → 复制环 fd → rings.publish(1, owned_fd)  ← 写进 Rings[1]
            let mut event_loop = EventLoop::join(&config, member_1)
                .expect("无法建立核 1 的事件循环");

            // attach 把 mailbox_1 挂进事件循环，每轮开头 poller.poll() 会唤醒等消息的任务。
            let (_sender_1, mut inbox_1): (Rc<dyn Mailbox<String>>, Inbox<String>) =
                mailbox_1.attach(&mut event_loop);

            barrier_1.wait(); // 等核 0 也 attach 完毕

            // 跑一个 async 任务：等 inbox 里有消息，打印，然后自然结束。
            // 等消息期间核 1 会阻塞在 io_uring_enter 里。
            let result = event_loop.block_on(async move {
                inbox_1.ready().await; // ← 核 1 停泊，等核 0 的 MSG_RING 唤醒它
                while let Some((from, msg)) = inbox_1.try_receive() {
                    println!("[核 1] 收到来自核 {from} 的消息：{msg:?}");
                }
            });

            match result {
                Ok(()) => println!("[核 1] 任务完成，正常退出"),
                Err(EventLoopError::Stopped) => println!("[核 1] 收到停止信号，退出"),
                Err(e) => println!("[核 1] 错误：{e}"),
            }
        })
        .unwrap();

    // ── 核 0 的线程 ──────────────────────────────────────────────────────
    let barrier_0 = Arc::clone(&barrier);
    let t0 = thread::Builder::new()
        .name("core-0".into())
        .spawn(move || {
            let mut event_loop = EventLoop::join(&config_0, member_0)
                .expect("无法建立核 0 的事件循环");

            // attach 把 mailbox_0 挂进事件循环。
            // sender_0 是 Rc<dyn Mailbox<String>>，可以发给任何核。
            let (sender_0, _inbox_0): (Rc<dyn Mailbox<String>>, Inbox<String>) =
                mailbox_0.attach(&mut event_loop);

            barrier_0.wait(); // 等核 1 也 attach 完毕

            // ── 路径 A 演示 ─────────────────────────────────────────────
            // 发消息给核 1，然后让事件循环过一轮。
            // 轮末 wake_peers() 认领核 1 的停泊标志，调 submit_wake(1)：
            //   → PendingSubmission::Wake{core:1} 入队
            //   → 下一次 enter_kernel 时 publish() 取 rings[1].fd
            //   → MsgRingData SQE 投进核 1 的环（IORING_OP_MSG_RING）
            //   → 核 1 的 CQ 收到完成事件，从 enter 返回，reap_one() 看到
            //     Completer::Wake{core:0}，继续下一轮，inbox_waker 被 poll 唤醒
            let result = event_loop.block_on(async move {
                sender_0.send(CoreId::new(1), "hello from core 0".to_string());
                // async {} 立即完成，事件循环照常走完这一轮（含 wake_peers + enter）
            });

            match result {
                Ok(()) => println!("[核 0] 消息已发送"),
                Err(e) => println!("[核 0] 错误：{e}"),
            }
        })
        .unwrap();

    // 等核 0 发完消息，给核 1 足够时间处理
    thread::sleep(Duration::from_millis(200));

    // ── 路径 B 演示 ──────────────────────────────────────────────────────
    // 主线程不在任何核的 EventLoop 里，没有 reactor。
    // shutdown.stop() 内部：
    //   stopping.store(true, Relaxed)
    //   fence(SeqCst)                     ← 与核的停泊后复查排序
    //   wake_from_outside(&rings)
    //     → 枚举所有已发布的核的 OwnedFd（Rings[0]、Rings[1]）
    //     → IoUring::new(2)               ← 临时环，仅用于这次停机
    //     → 投递 2 条 MsgRingData SQE
    //     → submit_and_wait(2)            ← 同步等全部 CQE
    //     → EOWNERDEAD → 忽略（核已退出）
    //     → 其他错误 → 返回
    println!("[主线程] 发出停止信号（路径 B：wake_from_outside）");
    let failures = shutdown.stop();
    if failures.is_empty() {
        println!("[主线程] 全部核已唤醒");
    } else {
        for f in &failures {
            println!("[主线程] 唤醒核 {} 失败：{}", f.peer, f.error);
        }
    }

    t0.join().unwrap();
    t1.join().unwrap();
    println!("[主线程] 所有线程已退出");
}
