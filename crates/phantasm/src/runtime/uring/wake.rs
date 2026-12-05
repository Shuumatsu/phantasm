//! 核之间的唤醒：以 `IORING_OP_MSG_RING` 投进目标核的环。目标核收到的完成事件只结束它在内核里的
//! 等待。

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::sync::OnceLock;

use io_uring::types::Fd;
use io_uring::{IoUring, opcode, squeue};
use phantasm_core::cores::CoreId;

use super::operation_table::{Completer, completer, wake_user_data};

/// 唤醒别的核失败，并且内核报告的错误不是暂时的。
#[derive(Debug, thiserror::Error)]
#[error("唤醒核 {peer} 失败：{source}")]
pub struct WakeError {
    pub(crate) peer: CoreId,
    pub(crate) source: io::Error,
}

/// 一组核的环，按核号排列。每个核加入时发布自己的环的副本，副本活到最后一个持有者放下：投递唤醒
/// 的 reactor 与停机句柄各持有一份，SQE 里的 fd 号在提交之前不会交给别的文件。
pub(in crate::runtime) struct Rings(Box<[OnceLock<OwnedFd>]>);

impl Rings {
    pub(in crate::runtime) fn new(cores: usize) -> Self {
        Self((0..cores).map(|_| OnceLock::new()).collect())
    }

    pub(in crate::runtime) fn publish(&self, core: CoreId, ring: OwnedFd) {
        let published = self.0[core.index()].set(ring);
        assert!(published.is_ok(), "核 {core} 的环只发布一次");
    }

    pub(super) fn get(&self, core: CoreId) -> Option<BorrowedFd<'_>> {
        self.0[core.index()].get().map(AsFd::as_fd)
    }
}

/// 唤醒以 `ring` 为环的 `core` 号核：目标核收到带同样 `user_data` 的完成事件；发送方以同样的
/// `user_data` 收到结果，由此认出唤醒的是哪个核。
pub(super) fn entry(ring: RawFd, core: CoreId) -> squeue::Entry {
    let user_data = wake_user_data(core);
    opcode::MsgRingData::new(Fd(ring), 0, user_data, None)
        .build()
        .user_data(user_data)
}

pub(super) enum WakeFailure {
    Transient,
    TargetExited,
    Permanent,
}

impl WakeFailure {
    pub(super) fn of(errno: i32) -> Self {
        match errno {
            libc::ENOMEM | libc::EAGAIN => Self::Transient,
            libc::EOWNERDEAD => Self::TargetExited,
            _ => Self::Permanent,
        }
    }
}

const OUTSIDE_WAKE_ATTEMPTS: usize = 3;

/// 不经本线程的 reactor 唤醒 `rings` 里每个已经发布了环的核：建一个临时环逐个投递，收齐全部结果，
/// 返回唤醒失败的核。目标环的属主线程已经退出不算失败，缘由见 `Reactor::wake_failed`。
pub(in crate::runtime) fn wake_from_outside(rings: &Rings) -> Vec<WakeError> {
    let mut pending: Vec<_> = rings
        .0
        .iter()
        .enumerate()
        .filter_map(|(core, ring)| Some((ring.get()?.as_raw_fd(), CoreId::new(core))))
        .collect();
    let failed = |peer, errno| WakeError {
        peer,
        source: io::Error::from_raw_os_error(errno),
    };
    let mut failures = Vec::new();
    for attempt in 1..=OUTSIDE_WAKE_ATTEMPTS {
        if pending.is_empty() {
            break;
        }
        // SAFETY: 目标环的副本存在 `rings` 里，借用期间保持打开。
        let results = match unsafe { wake_once(&pending) } {
            Ok(results) => results,
            Err(error) => {
                let errno = error.raw_os_error().unwrap_or(libc::EIO);
                failures.extend(pending.iter().map(|&(_, core)| failed(core, errno)));
                break;
            }
        };
        let mut retry = Vec::new();
        for (core, result) in results {
            let errno = -result;
            if errno == 0 {
                continue;
            }
            match WakeFailure::of(errno) {
                WakeFailure::TargetExited => {}
                WakeFailure::Transient if attempt < OUTSIDE_WAKE_ATTEMPTS => {
                    retry.extend(
                        pending
                            .iter()
                            .copied()
                            .filter(|&(_, target)| target == core),
                    );
                }
                WakeFailure::Transient | WakeFailure::Permanent => {
                    failures.push(failed(core, errno));
                }
            }
        }
        pending = retry;
    }
    failures
}

/// 一个临时环投递一轮唤醒，收齐每个目标的结果。
///
/// # Safety
///
/// 每个目标环的 fd 必须在调用期间保持打开。
unsafe fn wake_once(targets: &[(RawFd, CoreId)]) -> io::Result<Vec<(CoreId, i32)>> {
    let entries = u32::try_from(targets.len()).expect("核数放得进 u32");
    let mut ring = IoUring::new(entries)?;
    for &(target, core) in targets {
        // SAFETY: 唤醒不引用用户内存；目标环的 fd 由调用方保持打开。
        unsafe { ring.submission().push(&entry(target, core)) }.expect("临时环的 SQ 按唤醒数建立");
    }
    let mut results = Vec::with_capacity(targets.len());
    while results.len() < targets.len() {
        match ring.submit_and_wait(targets.len() - results.len()) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
        results.extend(ring.completion().map(|event| {
            let Completer::Wake(core) = completer(event.user_data()) else {
                unreachable!("临时环上只有唤醒")
            };
            (core, event.result())
        }));
    }
    Ok(results)
}
