//! 跨线程的邮箱：每个（发送核，接收核）一条 SPSC 通道，挂在所属核的事件循环上，由它每轮轮询。
//!
//! 发送永不阻塞：通道满时消息进本地的溢出队列，队列非空期间新消息一律排在它后面，每轮开头按序
//! 刷进通道。按核组的停泊协议，两种情形要认领别的核：发送方放进了消息，接收核停泊之后的复查要
//! 看见它；接收方从一条发送方正溢出的通道里取走了消息，发送方的复查要看见空位。停泊之后的复查
//! 看入站通道里有没有消息、溢出队列能不能刷出。

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::sync::atomic::{Ordering, fence};
use std::task::{Poll, Waker};

use super::Mailbox;
use super::channel::{Consumer, Producer, channel};
use crate::runtime::cores::CoreId;
use crate::runtime::{EventLoop, Poller};

/// 一个核的邮箱端：发往各核与来自各核的通道。在一个线程上一起建立，各自移到所属核的线程上挂到
/// 事件循环。
pub struct CoreMailbox<M> {
    core: CoreId,
    /// 按接收核编号，本核那一格为空。
    outbound: Box<[Option<Outbound<M>>]>,
    /// 按发送核编号，本核那一格为空。
    inbound: Box<[Option<Inbound<M>>]>,
    /// 有溢出队列还没刷空：只有这时每轮开头才要刷出。
    overflowing: Cell<bool>,
    /// 本轮放进或取走过消息：只有这时轮末才要认领别的核。
    signalled: Cell<bool>,
    /// 等消息的任务，由每轮开头的轮询唤醒。
    inbox_waker: Cell<Option<Waker>>,
}

/// 本核的收件端，挂上事件循环时与共享的发送端分开。只此一个且不能复制，取消息与等消息都要
/// 独占它，所以至多一个任务等消息，一个 waker 槽位就够。
pub struct Inbox<M> {
    mailbox: Rc<CoreMailbox<M>>,
    /// 收件时先看的发送核：各来源之间逐条轮转。
    next_source: usize,
}

struct Outbound<M> {
    producer: Producer<M>,
    /// 通道满时排队的消息。
    overflow: RefCell<VecDeque<M>>,
    /// 本轮放进了通道：轮末认领接收核的停泊标志。
    pushed: Cell<bool>,
}

struct Inbound<M> {
    consumer: Consumer<M>,
    /// 本轮取走过消息：发送核溢出时，轮末让它继续刷出。
    drained: Cell<bool>,
}

impl<M> CoreMailbox<M> {
    /// `cores` 个核的邮箱端，第 i 个属于 i 号核；每条通道的容量为 `capacity`，取 2 的幂。
    pub fn network(cores: usize, capacity: usize) -> Vec<Self> {
        let mut outbound: Vec<Vec<Option<Outbound<M>>>> = (0..cores)
            .map(|_| (0..cores).map(|_| None).collect())
            .collect();
        let mut inbound: Vec<Vec<Option<Inbound<M>>>> = (0..cores)
            .map(|_| (0..cores).map(|_| None).collect())
            .collect();
        for from in 0..cores {
            for to in (0..cores).filter(|&to| to != from) {
                let (producer, consumer) = channel(capacity);
                outbound[from][to] = Some(Outbound {
                    producer,
                    overflow: RefCell::default(),
                    pushed: Cell::new(false),
                });
                inbound[to][from] = Some(Inbound {
                    consumer,
                    drained: Cell::new(false),
                });
            }
        }
        outbound
            .into_iter()
            .zip(inbound)
            .enumerate()
            .map(|(core, (outbound, inbound))| Self {
                core: CoreId::new(core),
                outbound: outbound.into_boxed_slice(),
                inbound: inbound.into_boxed_slice(),
                overflowing: Cell::new(false),
                signalled: Cell::new(false),
                inbox_waker: Cell::new(None),
            })
            .collect()
    }

    /// 分成共享的发送端与唯一的收件端。
    fn split(self) -> (Rc<Self>, Inbox<M>) {
        let mailbox = Rc::new(self);
        let inbox = Inbox {
            mailbox: Rc::clone(&mailbox),
            next_source: 0,
        };
        (mailbox, inbox)
    }

    fn has_mail(&self) -> bool {
        self.inbound
            .iter()
            .flatten()
            .any(|inbound| inbound.consumer.has_message())
    }
}

impl<M: 'static> CoreMailbox<M> {
    /// 挂到所属核的事件循环上，由它每轮轮询。返回共享的发送端与唯一的收件端。
    pub fn attach(self, event_loop: &mut EventLoop) -> (Rc<dyn Mailbox<M>>, Inbox<M>) {
        assert_eq!(
            (event_loop.core(), event_loop.cores()),
            (self.core, self.cores()),
            "邮箱端挂在所属核的事件循环上"
        );
        let (mailbox, inbox) = self.split();
        event_loop.add_poller(Rc::clone(&mailbox) as Rc<dyn Poller>);
        (mailbox, inbox)
    }
}

impl<M> Inbox<M> {
    /// 下一条入站消息，在各来源之间逐条轮转；没有消息时返回 `None`。
    pub fn try_receive(&mut self) -> Option<(CoreId, M)> {
        let inbound = &self.mailbox.inbound;
        let cores = inbound.len();
        let (source, message) = (0..cores)
            .map(|offset| (self.next_source + offset) % cores)
            .find_map(|source| {
                let channel = inbound[source].as_ref()?;
                let message = channel.consumer.pop()?;
                channel.drained.set(true);
                Some((source, message))
            })?;
        self.mailbox.signalled.set(true);
        self.next_source = (source + 1) % cores;
        Some((CoreId::new(source), message))
    }

    /// 有入站消息时完成；否则登记 waker，由每轮开头的轮询唤醒。
    pub fn ready(&mut self) -> impl Future<Output = ()> + '_ {
        poll_fn(|context| {
            if self.mailbox.has_mail() {
                return Poll::Ready(());
            }
            self.mailbox.inbox_waker.set(Some(context.waker().clone()));
            Poll::Pending
        })
    }
}

impl<M> Outbound<M> {
    /// 返回消息是否放进了通道；没有时它进了溢出队列。
    fn send(&self, message: M) -> bool {
        let mut overflow = self.overflow.borrow_mut();
        if !overflow.is_empty() {
            overflow.push_back(message);
            return false;
        }
        match self.producer.try_push(message) {
            Ok(()) => {
                self.pushed.set(true);
                true
            }
            Err(message) => {
                overflow.push_back(message);
                self.producer.set_congested(true);
                false
            }
        }
    }

    /// 把溢出队列按序刷进通道，返回队列是否已经刷空。
    fn flush(&self) -> bool {
        let mut overflow = self.overflow.borrow_mut();
        if overflow.is_empty() {
            return true;
        }
        while let Some(message) = overflow.pop_front() {
            if let Err(message) = self.producer.try_push(message) {
                overflow.push_front(message);
                return false;
            }
            self.pushed.set(true);
        }
        self.producer.set_congested(false);
        true
    }

    fn can_flush(&self) -> bool {
        !self.overflow.borrow().is_empty() && self.producer.has_room()
    }
}

impl<M> Mailbox<M> for CoreMailbox<M> {
    fn core(&self) -> CoreId {
        self.core
    }

    fn cores(&self) -> usize {
        self.outbound.len()
    }

    fn send(&self, to: CoreId, message: M) {
        let outbound = self.outbound[to.index()]
            .as_ref()
            .expect("本核之内不经邮箱");
        if outbound.send(message) {
            self.signalled.set(true);
        } else {
            self.overflowing.set(true);
        }
    }
}

impl<M> Poller for CoreMailbox<M> {
    fn poll(&self) {
        if self.overflowing.get() {
            let mut emptied = true;
            let mut pushed = false;
            for outbound in self.outbound.iter().flatten() {
                emptied &= outbound.flush();
                pushed |= outbound.pushed.get();
            }
            self.overflowing.set(!emptied);
            if pushed {
                self.signalled.set(true);
            }
        }
        // 收件任务没在等时不扫描：它自己会在 `ready` 里复查。
        if let Some(waker) = self.inbox_waker.take() {
            if self.has_mail() {
                waker.wake();
            } else {
                self.inbox_waker.set(Some(waker));
            }
        }
    }

    fn wake_peers(&self, wake: &mut dyn FnMut(CoreId)) {
        if !self.signalled.replace(false) {
            return;
        }
        // 本轮放进通道的消息与取走消息腾出的空位，同目标核停泊之后的复查以 SeqCst 栅栏排序。
        fence(Ordering::SeqCst);
        for (peer, outbound) in self.outbound.iter().enumerate() {
            if outbound
                .as_ref()
                .is_some_and(|outbound| outbound.pushed.take())
            {
                wake(CoreId::new(peer));
            }
        }
        for (source, inbound) in self.inbound.iter().enumerate() {
            if let Some(inbound) = inbound
                && inbound.drained.take()
                && inbound.consumer.sender_congested()
            {
                wake(CoreId::new(source));
            }
        }
    }

    fn has_work(&self) -> bool {
        self.has_mail()
            || (self.overflowing.get() && self.outbound.iter().flatten().any(Outbound::can_flush))
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
    use std::rc::Rc;

    use io_uring::IoUring;

    use super::{CoreMailbox, Inbox};
    use crate::runtime::cores::{CoreId, StandIn, WakeError, group};
    use crate::runtime::mailbox::Mailbox;
    use crate::runtime::uring::IoUringConfig;
    use crate::runtime::uring::testing::not_a_ring;
    use crate::runtime::{EventLoop, EventLoopError};

    const PEER: CoreId = CoreId::new(1);

    /// 本线程上的 0 号核挂在事件循环上；1 号核不运行，它的环与停泊标志由测试摆布。
    struct Cores {
        mailbox: Rc<CoreMailbox<u32>>,
        peer: Inbox<u32>,
        stand_in: StandIn,
        event_loop: EventLoop,
    }

    impl Cores {
        /// `peer_ring` 当作 1 号核的环发布。
        fn new(peer_ring: OwnedFd) -> Self {
            let (mut members, _shutdown) = group(2);
            let stand_in = members.pop().unwrap().stand_in(peer_ring);
            let mut event_loop =
                EventLoop::join(&IoUringConfig::default(), members.pop().unwrap()).unwrap();
            let mut mailboxes = CoreMailbox::network(2, 4);
            let peer = mailboxes.pop().unwrap().split().1;
            let (_, inbox) = mailboxes.pop().unwrap().attach(&mut event_loop);
            Self {
                // 挂上时交回的发送端抹去了具体类型；收件端引用着同一个邮箱端。
                mailbox: Rc::clone(&inbox.mailbox),
                peer,
                stand_in,
                event_loop,
            }
        }

        /// 0 号核过完一轮：根 future 当场完成，事件循环照常结束这一轮，轮末的唤醒随不阻塞的进入
        /// 内核提交。
        fn round(&mut self) -> Result<(), EventLoopError> {
            self.event_loop.block_on(async {})
        }
    }

    /// 1 号核的替身环：不延后完成事件，唤醒随发送方的提交直接可见。
    fn stand_in_ring() -> (IoUring, OwnedFd) {
        let ring = IoUring::new(8).unwrap();
        // SAFETY: 环在借用期间保持打开。
        let duplicate = unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) }
            .try_clone_to_owned()
            .unwrap();
        (ring, duplicate)
    }

    fn wakes(ring: &mut IoUring) -> usize {
        ring.completion().count()
    }

    #[test]
    fn a_claimed_target_is_not_woken_again_until_it_parks() {
        let (mut peer_ring, duplicate) = stand_in_ring();
        let mut cores = Cores::new(duplicate);

        cores.stand_in.park();
        cores.mailbox.send(PEER, 1);
        cores.mailbox.send(PEER, 2);
        cores.round().unwrap();
        assert_eq!(
            wakes(&mut peer_ring),
            1,
            "一轮之内发往同一个核的消息只唤醒一次"
        );
        assert!(!cores.stand_in.is_parked(), "认领者取走了停泊标志");

        cores.mailbox.send(PEER, 3);
        cores.round().unwrap();
        assert_eq!(wakes(&mut peer_ring), 0, "目标核没有再停泊，不再唤醒");

        cores.stand_in.park();
        cores.mailbox.send(PEER, 4);
        cores.round().unwrap();
        assert_eq!(wakes(&mut peer_ring), 1, "再次停泊之后的消息重新唤醒");

        let received: Vec<_> = std::iter::from_fn(|| cores.peer.try_receive()).collect();
        assert_eq!(
            received,
            [1, 2, 3, 4].map(|message| (CoreId::new(0), message))
        );
    }

    #[test]
    fn an_unexpected_wake_failure_stops_the_core() {
        let cores = Cores::new(not_a_ring());
        cores.stand_in.park();

        let Cores {
            mailbox,
            peer: _peer,
            stand_in: _stand_in,
            mut event_loop,
        } = cores;
        let error = event_loop
            .block_on(async move {
                mailbox.send(PEER, 1);
                pending::<()>().await
            })
            .expect_err("唤醒失败的核停下来");
        assert!(
            matches!(
                &error,
                EventLoopError::Wake(WakeError { peer, error })
                    if *peer == PEER && error.raw_os_error() == Some(libc::EBADFD)
            ),
            "{error}"
        );
    }
}
