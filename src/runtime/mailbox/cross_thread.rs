use std::cell::{Cell, OnceCell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, OnceLock};
use std::task::{Poll, Waker};

use super::channel::{Consumer, Producer, Ring, new_inbound};
use crate::runtime::cores::{CoreId, Mailbox};
use crate::runtime::{EventLoop, Poller};

pub struct CoreMailbox<M> {
    core: CoreId,
    network: Arc<SharedNetwork<M>>,
}

struct AttachedMailbox<M> {
    core: CoreId,
    outbound: Box<[Option<Outbound<M>>]>,
    inbound: Box<[Option<Inbound<M>>]>,
    overflowing: Cell<bool>,
    signalled: Cell<bool>,
    inbox_waker: Cell<Option<Waker>>,
}

pub struct Inbox<M> {
    mailbox: Rc<AttachedMailbox<M>>,
    next_source: usize,
}

struct SharedNetwork<M> {
    cores: usize,
    capacity: usize,
    links: Box<[Link<M>]>,
}

struct Link<M> {
    ring: OnceLock<Arc<Ring<M>>>,
    sender_waiting: AtomicBool,
}

struct Outbound<M> {
    network: Arc<SharedNetwork<M>>,
    from: usize,
    to: usize,
    producer: OnceCell<Producer<M>>,
    overflow: RefCell<VecDeque<M>>,
    overflow_messages: Cell<u64>,
    pushed: Cell<bool>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MailboxSnapshot {
    pub(crate) overflow_depth: usize,
    pub(crate) overflow_messages_total: u64,
}

trait MailboxProbe {
    fn snapshot(&self) -> MailboxSnapshot;
}

#[derive(Clone)]
pub(crate) struct MailboxMonitor {
    probe: Rc<dyn MailboxProbe>,
}

impl MailboxMonitor {
    pub(crate) fn snapshot(&self) -> MailboxSnapshot {
        self.probe.snapshot()
    }
}

struct Inbound<M> {
    consumer: Consumer<M>,
    drained: Cell<bool>,
    wake_waiting_sender: Cell<bool>,
}

impl<M> SharedNetwork<M> {
    fn link(&self, from: usize, to: usize) -> &Link<M> {
        &self.links[to * self.cores + from]
    }
}

impl<M> CoreMailbox<M> {
    pub fn network(cores: usize, capacity: usize) -> Vec<Self> {
        assert!(capacity.is_power_of_two(), "通道容量取 2 的幂");
        let links = (0..cores * cores)
            .map(|_| Link {
                ring: OnceLock::new(),
                sender_waiting: AtomicBool::new(false),
            })
            .collect();
        let network = Arc::new(SharedNetwork {
            cores,
            capacity,
            links,
        });
        (0..cores)
            .map(|core| Self {
                core: CoreId::new(core),
                network: Arc::clone(&network),
            })
            .collect()
    }

    fn split(self) -> (Rc<AttachedMailbox<M>>, Inbox<M>) {
        let cores = self.network.cores;
        let to = self.core.index();
        let consumers: Vec<Option<Consumer<M>>> = (0..cores)
            .map(|from| {
                if from == to {
                    return None;
                }
                let (ring, consumer) = new_inbound(self.network.capacity);
                let published = self.network.link(from, to).ring.set(ring);
                assert!(published.is_ok(), "核 {} 的入站通道只建立一次", self.core);
                Some(consumer)
            })
            .collect();
        fence(Ordering::SeqCst);

        let mut wake_any_sender = false;
        let inbound: Box<[Option<Inbound<M>>]> = consumers
            .into_iter()
            .enumerate()
            .map(|(from, consumer)| {
                let consumer = consumer?;
                let sender_waited = self
                    .network
                    .link(from, to)
                    .sender_waiting
                    .swap(false, Ordering::Acquire);
                wake_any_sender |= sender_waited;
                Some(Inbound {
                    consumer,
                    drained: Cell::new(false),
                    wake_waiting_sender: Cell::new(sender_waited),
                })
            })
            .collect();

        let outbound: Box<[Option<Outbound<M>>]> = (0..cores)
            .map(|peer| {
                (peer != to).then(|| Outbound {
                    network: Arc::clone(&self.network),
                    from: to,
                    to: peer,
                    producer: OnceCell::new(),
                    overflow: RefCell::default(),
                    overflow_messages: Cell::new(0),
                    pushed: Cell::new(false),
                })
            })
            .collect();

        let mailbox = Rc::new(AttachedMailbox {
            core: self.core,
            outbound,
            inbound,
            overflowing: Cell::new(false),
            signalled: Cell::new(wake_any_sender),
            inbox_waker: Cell::new(None),
        });
        let inbox = Inbox {
            mailbox: Rc::clone(&mailbox),
            next_source: 0,
        };
        (mailbox, inbox)
    }
}

impl<M: 'static> CoreMailbox<M> {
    pub fn attach(self, event_loop: &mut EventLoop) -> (Rc<dyn Mailbox<M>>, Inbox<M>) {
        assert_eq!(
            (event_loop.core(), event_loop.cores()),
            (self.core, self.network.cores),
            "邮箱端挂在所属核的事件循环上"
        );
        let (mailbox, inbox) = self.split();
        event_loop.add_poller(Rc::clone(&mailbox) as Rc<dyn Poller>);
        (mailbox, inbox)
    }
}

impl<M> AttachedMailbox<M> {
    fn has_mail(&self) -> bool {
        self.inbound
            .iter()
            .flatten()
            .any(|inbound| inbound.consumer.has_message())
    }
}

impl<M: 'static> Inbox<M> {
    pub(crate) fn monitor(&self) -> MailboxMonitor {
        MailboxMonitor {
            probe: Rc::clone(&self.mailbox) as Rc<dyn MailboxProbe>,
        }
    }
}

impl<M> MailboxProbe for AttachedMailbox<M> {
    fn snapshot(&self) -> MailboxSnapshot {
        let mut overflow_depth = 0;
        let mut overflow_messages_total = 0;
        for outbound in self.outbound.iter().flatten() {
            overflow_depth += outbound.overflow.borrow().len();
            overflow_messages_total += outbound.overflow_messages.get();
        }
        MailboxSnapshot {
            overflow_depth,
            overflow_messages_total,
        }
    }
}

impl<M> Inbox<M> {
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
    fn connect_producer(&self) -> Option<&Producer<M>> {
        if let Some(producer) = self.producer.get() {
            return Some(producer);
        }
        let ring = self.network.link(self.from, self.to).ring.get()?;
        let _ = self.producer.set(Producer::new(Arc::clone(ring)));
        self.producer.get()
    }

    fn send(&self, message: M) -> bool {
        let mut overflow = self.overflow.borrow_mut();
        if !overflow.is_empty() {
            overflow.push_back(message);
            self.overflow_messages.set(self.overflow_messages.get() + 1);
            return false;
        }
        if let Some(producer) = self.connect_producer() {
            return match producer.try_push(message) {
                Ok(()) => {
                    self.pushed.set(true);
                    true
                }
                Err(message) => {
                    overflow.push_back(message);
                    self.overflow_messages.set(self.overflow_messages.get() + 1);
                    producer.set_congested(true);
                    false
                }
            };
        }

        overflow.push_back(message);
        self.overflow_messages.set(self.overflow_messages.get() + 1);
        let link = self.network.link(self.from, self.to);
        link.sender_waiting.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        drop(overflow);
        if self.connect_producer().is_some() {
            link.sender_waiting.store(false, Ordering::Relaxed);
            return self.flush();
        }
        false
    }

    fn flush(&self) -> bool {
        let mut overflow = self.overflow.borrow_mut();
        if overflow.is_empty() {
            return true;
        }
        let Some(producer) = self.connect_producer() else {
            return false;
        };
        while let Some(message) = overflow.pop_front() {
            if let Err(message) = producer.try_push(message) {
                overflow.push_front(message);
                producer.set_congested(true);
                return false;
            }
            self.pushed.set(true);
        }
        producer.set_congested(false);
        true
    }

    fn can_flush(&self) -> bool {
        !self.overflow.borrow().is_empty()
            && self.connect_producer().is_some_and(Producer::has_room)
    }
}

impl<M> Mailbox<M> for AttachedMailbox<M> {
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
        if !outbound.send(message) {
            self.overflowing.set(true);
        }
        if outbound.pushed.get() {
            self.signalled.set(true);
        }
    }
}

impl<M> Poller for AttachedMailbox<M> {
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
            if let Some(inbound) = inbound {
                let waiting = inbound.wake_waiting_sender.take();
                let drained = inbound.drained.take() && inbound.consumer.sender_congested();
                if waiting || drained {
                    wake(CoreId::new(source));
                }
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
    use crate::runtime::cores::{CoreId, Mailbox, WakeError};
    use crate::runtime::group::{StandIn, group};
    use crate::runtime::uring::IoUringConfig;
    use crate::runtime::uring::testing::not_a_ring;
    use crate::runtime::{EventLoop, EventLoopError, Poller};

    const PEER: CoreId = CoreId::new(1);

    struct Cores {
        mailbox: Rc<dyn Mailbox<u32>>,
        peer: Inbox<u32>,
        stand_in: StandIn,
        event_loop: EventLoop,
    }

    impl Cores {
        fn new(peer_ring: OwnedFd) -> Self {
            let (mut members, _shutdown) = group(2);
            let stand_in = members.pop().unwrap().stand_in(peer_ring);
            let mut event_loop =
                EventLoop::join(&IoUringConfig::default(), members.pop().unwrap()).unwrap();
            let mut mailboxes = CoreMailbox::network(2, 4);
            let peer = mailboxes.pop().unwrap().split().1;
            let (mailbox, _inbox) = mailboxes.pop().unwrap().attach(&mut event_loop);
            Self {
                mailbox,
                peer,
                stand_in,
                event_loop,
            }
        }

        fn round(&mut self) -> Result<(), EventLoopError> {
            self.event_loop.block_on(async {})
        }
    }

    fn stand_in_ring() -> (IoUring, OwnedFd) {
        let ring = IoUring::new(8).unwrap();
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
        assert_eq!(wakes(&mut peer_ring), 1);
        assert!(!cores.stand_in.is_parked());

        cores.mailbox.send(PEER, 3);
        cores.round().unwrap();
        assert_eq!(wakes(&mut peer_ring), 0);

        cores.stand_in.park();
        cores.mailbox.send(PEER, 4);
        cores.round().unwrap();
        assert_eq!(wakes(&mut peer_ring), 1);

        let received: Vec<_> = std::iter::from_fn(|| cores.peer.try_receive()).collect();
        assert_eq!(
            received,
            [1, 2, 3, 4].map(|message| (CoreId::new(0), message))
        );
    }

    #[test]
    fn messages_sent_before_the_receiver_attaches_wait_locally_and_wake_the_sender_once_attached() {
        let (mut sender_ring, sender_duplicate) = stand_in_ring();
        let (mut members, _shutdown) = group(2);
        let peer_member = members.pop().unwrap();
        let sender_stand_in = members.pop().unwrap().stand_in(sender_duplicate);

        let mut mailboxes = CoreMailbox::network(2, 2);
        let peer_mailbox = mailboxes.pop().unwrap();
        let (sender_mailbox, sender_inbox) = mailboxes.pop().unwrap().split();
        let sender_monitor = sender_inbox.monitor();

        for message in [10, 20, 30] {
            sender_mailbox.send(PEER, message);
        }
        assert_eq!(sender_monitor.snapshot().overflow_depth, 3);
        assert_eq!(sender_monitor.snapshot().overflow_messages_total, 3);
        sender_stand_in.park();

        let mut peer_loop = EventLoop::join(&IoUringConfig::default(), peer_member).unwrap();
        let (_peer_outbound, mut peer_inbox) = peer_mailbox.attach(&mut peer_loop);
        peer_loop.block_on(async {}).unwrap();
        assert_eq!(wakes(&mut sender_ring), 1);

        sender_mailbox.poll();
        assert_eq!(sender_monitor.snapshot().overflow_depth, 1);
        assert_eq!(peer_inbox.try_receive(), Some((CoreId::new(0), 10)));
        assert_eq!(peer_inbox.try_receive(), Some((CoreId::new(0), 20)));
        assert_eq!(peer_inbox.try_receive(), None);
        sender_stand_in.park();
        peer_loop.block_on(async {}).unwrap();
        assert_eq!(wakes(&mut sender_ring), 1);
        sender_mailbox.poll();
        assert_eq!(sender_monitor.snapshot().overflow_depth, 0);
        assert_eq!(sender_monitor.snapshot().overflow_messages_total, 3);
        assert_eq!(peer_inbox.try_receive(), Some((CoreId::new(0), 30)));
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
            .unwrap_err();
        assert!(
            matches!(
                &error,
                EventLoopError::Wake(WakeError { peer, source })
                    if *peer == PEER && source.raw_os_error() == Some(libc::EBADFD)
            ),
            "{error}"
        );
    }
}
