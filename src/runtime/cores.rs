//! 一组核：各核的停泊标志与环，以及全部核共享的停止标志。核之间以 `IORING_OP_MSG_RING` 互相唤醒，
//! 只唤醒正在停泊的核。
//!
//! 停泊：一个核进入内核等待之前先置停泊标志，过一道 SeqCst 栅栏，再复查有没有事可做；别的核写下
//! 这个核要看见的数据之后，过一道 SeqCst 栅栏，再认领它的停泊标志，认领到的负责唤醒。由两道栅栏，
//! 要么复查时看得见数据，要么认领时看得见停泊标志。每次停泊至多被一个核认领；复查之后放弃的停泊
//! 仍可能被认领，多出的唤醒只让下一次进入内核立即返回。
//!
//! 停止：任何线程都可以置停止标志，再唤醒每个已经发布了环的核，不看停泊标志：别的核认领了停泊
//! 标志、却没来得及发出唤醒就停下时，停止也不会漏掉它。停泊之后的复查也看停止标志，排序与数据
//! 相同。

use std::fmt;
use std::io;
#[cfg(test)]
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};

use crate::runtime::uring::{self, Rings};

/// 核的编号，从 0 起连续分配。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CoreId(usize);

impl CoreId {
    pub const fn new(index: usize) -> Self {
        Self(index)
    }

    pub const fn index(self) -> usize {
        self.0
    }
}

impl fmt::Display for CoreId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// 唤醒别的核失败，并且内核报告的错误不是暂时的。
#[derive(Debug, thiserror::Error)]
#[error("唤醒核 {peer} 失败：{error}")]
pub struct WakeError {
    pub peer: CoreId,
    #[source]
    pub error: io::Error,
}

/// `cores` 个核组成一组：第 i 个成员属于 i 号核，连同让全部核停下的句柄。在一个线程上建立，成员
/// 各自移到所属核的线程上加入事件循环。
pub fn group(cores: usize) -> (Vec<Member>, Shutdown) {
    let shared = Arc::new(Shared {
        parked: (0..cores).map(|_| Parked::default()).collect(),
        rings: Arc::new(Rings::new(cores)),
        stopping: AtomicBool::new(false),
    });
    let members = (0..cores)
        .map(|core| Member {
            core: CoreId::new(core),
            shared: Arc::clone(&shared),
        })
        .collect();
    (members, Shutdown { shared })
}

/// 一组核里的一个核，移到它的线程上加入那里的事件循环。
pub struct Member {
    core: CoreId,
    shared: Arc<Shared>,
}

/// 让全部核停下的句柄，可以交给任何线程。
pub struct Shutdown {
    shared: Arc<Shared>,
}

struct Shared {
    parked: Box<[Parked]>,
    rings: Arc<Rings>,
    /// 置位之后，各核在下一次从内核返回时停下。
    stopping: AtomicBool,
}

/// 这个核即将或正在内核里等待；认领它的核负责唤醒。各核的标志不在同一缓存行上。
#[derive(Default)]
#[repr(align(128))]
struct Parked(AtomicBool);

impl Member {
    pub fn core(&self) -> CoreId {
        self.core
    }

    pub fn cores(&self) -> usize {
        self.shared.parked.len()
    }

    /// 不运行事件循环的核：以 `ring` 当作它的环发布，停泊标志由测试摆布。
    #[cfg(test)]
    pub(crate) fn stand_in(self, ring: OwnedFd) -> StandIn {
        self.shared.rings.publish(self.core.index(), ring);
        StandIn(Parking::from(self))
    }
}

impl Shutdown {
    /// 置停止标志，再唤醒每个已经发布了环的核；各核在下一次从内核返回时停下。可以在任何线程上
    /// 调用，重复调用无害。返回唤醒失败的核：它们留在内核里等待，直到自己的下一个事件。
    #[must_use = "唤醒失败的核不会停下"]
    pub fn stop(&self) -> Vec<WakeError> {
        self.shared.stopping.store(true, Ordering::Relaxed);
        // 停止标志同各核停泊之后的复查以 SeqCst 栅栏排序。环在一个核第一次停泊之前发布：这里读
        // 不到环时，那个核停泊之后的复查一定看得见停止标志。
        fence(Ordering::SeqCst);
        uring::wake_from_outside(&self.shared.rings)
            .into_iter()
            .map(|(core, error)| WakeError {
                peer: CoreId::new(core),
                error,
            })
            .collect()
    }
}

/// 本核在组里的停泊端，归本核的事件循环。
pub(crate) struct Parking {
    core: CoreId,
    shared: Arc<Shared>,
}

impl From<Member> for Parking {
    fn from(Member { core, shared }: Member) -> Self {
        Self { core, shared }
    }
}

impl Parking {
    /// 不在任何组里：自成一个核，不发布环，别的线程唤醒不了它，停止标志也无从置位。
    pub(crate) fn alone() -> Self {
        let (mut members, _) = group(1);
        Self::from(members.pop().expect("一个核的组有一个成员"))
    }

    /// 发布本核的环供别的核投递唤醒，必须在本核第一次停泊之前：停泊标志以 Release 写入，认领者
    /// 以 Acquire 认领，由此看得见环。
    pub(crate) fn publish_ring(&self) -> io::Result<()> {
        uring::join(Arc::clone(&self.shared.rings), self.core.index())
    }

    pub(crate) fn core(&self) -> CoreId {
        self.core
    }

    pub(crate) fn cores(&self) -> usize {
        self.shared.parked.len()
    }

    /// 即将阻塞：置停泊标志，过栅栏，再复查停止标志与 `has_work`。返回 `false` 表示有事可做，
    /// 不该阻塞。
    pub(crate) fn park(&self, has_work: impl FnOnce() -> bool) -> bool {
        let parked = self.own();
        parked.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        if self.stopping() || has_work() {
            // 认领者可能已经抢到标志：多一次唤醒，下一次进入内核立即返回。
            parked.store(false, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 从内核返回：撤回停泊。
    pub(crate) fn unpark(&self) {
        let parked = self.own();
        if parked.load(Ordering::Relaxed) {
            parked.store(false, Ordering::Relaxed);
        }
    }

    /// 认领 `peer` 的停泊标志，认领到时唤醒它：同一次停泊只有一个认领者。调用方写下 `peer` 要
    /// 看见的数据之后，先过一道 SeqCst 栅栏再认领。
    pub(crate) fn claim(&self, peer: CoreId) {
        debug_assert_ne!(peer, self.core, "本核之内不经唤醒");
        let parked = &self.shared.parked[peer.index()].0;
        if parked.load(Ordering::Relaxed) && parked.swap(false, Ordering::Acquire) {
            uring::submit_wake(peer.index());
        }
    }

    /// 停止标志已经置位：事件循环不再继续。
    pub(crate) fn stopping(&self) -> bool {
        self.shared.stopping.load(Ordering::Relaxed)
    }

    fn own(&self) -> &AtomicBool {
        &self.shared.parked[self.core.index()].0
    }
}

#[cfg(test)]
pub(crate) struct StandIn(Parking);

#[cfg(test)]
impl StandIn {
    pub(crate) fn park(&self) {
        self.0.own().store(true, Ordering::Release);
    }

    pub(crate) fn is_parked(&self) -> bool {
        self.0.own().load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::{AsRawFd, BorrowedFd};

    use io_uring::IoUring;

    use super::{Parking, group};

    #[test]
    fn stopping_wakes_every_published_core_whatever_its_parking_flag() {
        let mut ring = IoUring::new(8).unwrap();
        // SAFETY: 环在借用期间保持打开。
        let duplicate = unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) }
            .try_clone_to_owned()
            .unwrap();
        let (mut members, shutdown) = group(3);
        let published = members.pop().unwrap().stand_in(duplicate);
        let unpublished = Parking::from(members.pop().unwrap());
        assert!(
            !published.is_parked(),
            "发布了环的核没有停泊，或者停泊标志已被别的核认领"
        );

        let failures = shutdown.stop();
        assert!(failures.is_empty(), "唤醒失败：{failures:?}");
        assert_eq!(ring.completion().count(), 1, "停止不看停泊标志，直接唤醒");
        assert!(
            unpublished.stopping(),
            "没有发布环的核不被唤醒，停泊之后的复查看见停止标志"
        );
    }
}
