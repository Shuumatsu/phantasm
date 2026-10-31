//! uring 各模块与核组的单元测试共用的手段。

use std::os::fd::{FromRawFd, OwnedFd};

use crate::runtime::executor::yield_now;

/// 不是环的 fd：向它投递的唤醒必然失败。
pub(crate) fn not_a_ring() -> OwnedFd {
    // SAFETY: 参数都是合法值，返回值立即检查。
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    assert!(fd >= 0, "eventfd 失败");
    // SAFETY: fd 刚由 eventfd 返回，此后只归这里所有。
    unsafe { OwnedFd::from_raw_fd(fd) }
}

/// 每轮查一次，至多 `rounds` 轮。
pub(crate) async fn spin_until(rounds: usize, condition: impl Fn() -> bool) {
    for _ in 0..rounds {
        if condition() {
            return;
        }
        yield_now().await;
    }
    panic!("等待条件在 {rounds} 轮内未成立");
}
