//! N 核版本的 wake.rs 演示（仅 Linux）。
//!
//! 每个核跑同一份逻辑：等消息、打印、结束。
//! 核 0 向所有其他核各发一条消息，触发路径 A（submit_wake）。
//! 主线程等所有工作线程跑完后调 shutdown.stop()，触发路径 B（wake_from_outside）。
//!
//! 运行：cargo run --example wake_demo_n -- --cores 4

use std::rc::Rc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use phantasm::runtime::cores::{self, CoreId};
use phantasm::runtime::mailbox::{CoreMailbox, Inbox, Mailbox};
use phantasm::runtime::uring::IoUringConfig;
use phantasm::runtime::{EventLoop, EventLoopError};

fn main() {
    let cores: usize = std::env::args()
        .skip_while(|a| a != "--cores")
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);

    println!("启动 {cores} 个核");

    // ── 建立 N 核核组 ─────────────────────────────────────────────────────
    let (members, shutdown) = cores::group(cores);

    // ── 邮箱网络 ──────────────────────────────────────────────────────────
    // network() 返回按核号排列的 Vec；pop() 从末尾取，所以先 reverse 再分配。
    let mut mailboxes: Vec<CoreMailbox<String>> = CoreMailbox::network(cores, 64);
    mailboxes.reverse(); // mailboxes[i] 属于核 i

    let config = IoUringConfig::default();

    // 所有工作线程都 attach 之后再让核 0 开始发消息。
    let barrier = Arc::new(Barrier::new(cores));

    // ── 为每个核启动一个线程 ──────────────────────────────────────────────
    let handles: Vec<_> = members
        .into_iter()
        .zip(mailboxes)
        .map(|(member, mailbox)| {
            let core_id = member.core();
            let config = config.clone();
            let barrier = Arc::clone(&barrier);

            thread::Builder::new()
                .name(format!("core-{core_id}"))
                .spawn(move || worker(core_id, cores, member, mailbox, config, barrier))
                .unwrap()
        })
        .collect();

    // 给工作线程足够时间跑完
    thread::sleep(Duration::from_millis(500));

    // ── 路径 B：主线程（无 reactor）唤醒所有核 ───────────────────────────
    println!("[主线程] 发出停止信号（wake_from_outside）");
    let failures = shutdown.stop();
    if failures.is_empty() {
        println!("[主线程] 全部核已唤醒");
    } else {
        for f in &failures {
            eprintln!("[主线程] 唤醒核 {} 失败：{}", f.peer, f.error);
        }
    }

    for handle in handles {
        handle.join().unwrap();
    }
    println!("[主线程] 所有线程已退出");
}

/// 每个核运行的统一逻辑。
fn worker(
    core_id: CoreId,
    cores: usize,
    member: cores::Member,
    mailbox: CoreMailbox<String>,
    config: IoUringConfig,
    barrier: Arc<Barrier>,
) {
    // join：建 reactor + 把本核环 fd 发布到 Rings[core_id]
    let mut event_loop = EventLoop::join(&config, member)
        .unwrap_or_else(|e| panic!("核 {core_id} 无法建立事件循环：{e}"));

    // attach：把邮箱端挂进事件循环，获得共享发送端与唯一收件端
    let (sender, mut inbox): (Rc<dyn Mailbox<String>>, Inbox<String>) =
        mailbox.attach(&mut event_loop);

    barrier.wait(); // 所有核都 attach 完毕后再开始

    let result = event_loop.block_on(async move {
        if core_id.index() == 0 {
            // ── 路径 A 触发点 ────────────────────────────────────────
            // 核 0 向所有其他核各发一条消息。
            // 轮末 wake_peers() 认领各核的停泊标志，
            // 调 submit_wake(peer) → MSG_RING SQE 随核 0 的 enter 投出。
            for peer in 1..cores {
                sender.send(CoreId::new(peer), format!("hello from core {core_id}"));
            }
            println!("[核 {core_id}] 已向 {} 个核发送消息", cores - 1);
        } else {
            // 非 0 核：等消息，打印后退出
            inbox.ready().await; // 停泊，等核 0 的 MSG_RING 唤醒
            while let Some((from, msg)) = inbox.try_receive() {
                println!("[核 {core_id}] 收到来自核 {from} 的消息：{msg:?}");
            }
        }
    });

    match result {
        Ok(()) => println!("[核 {core_id}] 任务完成"),
        Err(EventLoopError::Stopped) => println!("[核 {core_id}] 收到停止信号"),
        Err(e) => eprintln!("[核 {core_id}] 错误：{e}"),
    }
}
