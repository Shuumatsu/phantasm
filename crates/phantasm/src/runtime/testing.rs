//! 单元测试共用的手段：在事件循环里等条件成立。条件由本线程的任务与 reactor 推进时用
//! [`spin_until`]，由别的线程推进时用 [`eventually`]。

use std::time::{Duration, Instant};

use super::executor::yield_now;
use super::timers::sleep_until;

/// 每轮事件循环查一次，至多一万轮。
pub(crate) async fn spin_until(condition: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        yield_now().await;
    }
    panic!("等待的条件一万轮之内没有成立");
}

/// 每毫秒查一次，至多五秒。
pub(crate) async fn eventually(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "等待的条件五秒之内没有成立");
        sleep_until(Instant::now() + Duration::from_millis(1)).await;
    }
}
