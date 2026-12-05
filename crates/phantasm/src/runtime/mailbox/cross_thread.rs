use std::cell::{Cell, OnceCell};
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::sync::atomic::{Ordering, fence};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Poll, Waker};

use phantasm_core::cores::{CoreId, Mailbox};

use super::channel::{Consumer, Producer, channel};
use crate::runtime::{EventLoop, Poller};

pub struct CoreMailbox<M> {
    core: CoreId,
    network: Arc<SharedNetwork<M>>,
}

struct AttachedMailbox<M> {
    core: CoreId,
    outbound: Box<[Option<Outbound<M>>]>,
    inbound: Box<[Option<Inbound<M>>]>,
    signalled: Cell<bool>,
    inbox_waker: Cell<Option<Waker>>,
}

pub struct Inbox<M> {
    mailbox: Rc<AttachedMailbox<M>>,
    next_source: usize,
}

struct SharedNetwork<M> {
    cores: usize,
    segment_capacity: usize,
    links: Box<[Link<M>]>,
}

struct Link<M> {
    consumer: OnceLock<Mutex<Option<Consumer<M>>>>,
}

struct Outbound<M> {
    producer: Producer<M>,
    pushed: Cell<bool>,
}

struct Inbound<M> {
    network: Arc<SharedNetwork<M>>,
    from: usize,
    to: usize,
    consumer: OnceCell<Consumer<M>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MailboxSnapshot {
    pub(crate) inbound_depth: usize,
    pub(crate) outbound_segments: usize,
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

impl<M> SharedNetwork<M> {
    fn link(&self, from: usize, to: usize) -> &Link<M> {
        &self.links[to * self.cores + from]
    }
}

impl<M> CoreMailbox<M> {
    pub fn network(cores: usize, segment_capacity: usize) -> Vec<Self> {
        assert!(segment_capacity.is_power_of_two(), "通道每段容量取 2 的幂");
        let links = (0..cores * cores)
            .map(|_| Link {
                consumer: OnceLock::new(),
            })
            .collect();
        let network = Arc::new(SharedNetwork {
            cores,
            segment_capacity,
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
        let here = self.core.index();

        let outbound: Box<[Option<Outbound<M>>]> = (0..cores)
            .map(|peer| {
                if peer == here {
                    return None;
                }
                let (producer, consumer) = channel(self.network.segment_capacity);
                let published = self
                    .network
                    .link(here, peer)
                    .consumer
                    .set(Mutex::new(Some(consumer)));
                assert!(
                    published.is_ok(),
                    "核 {} 发往核 {peer} 的通道只建立一次",
                    self.core
                );
                Some(Outbound {
                    producer,
                    pushed: Cell::new(false),
                })
            })
            .collect();

        let inbound: Box<[Option<Inbound<M>>]> = (0..cores)
            .map(|source| {
                (source != here).then(|| Inbound {
                    network: Arc::clone(&self.network),
                    from: source,
                    to: here,
                    consumer: OnceCell::new(),
                })
            })
            .collect();

        let mailbox = Rc::new(AttachedMailbox {
            core: self.core,
            outbound,
            inbound,
            signalled: Cell::new(false),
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

impl<M> Inbound<M> {
    fn connect_consumer(&self) -> Option<&Consumer<M>> {
        if let Some(consumer) = self.consumer.get() {
            return Some(consumer);
        }
        let slot = self.network.link(self.from, self.to).consumer.get()?;
        if let Some(consumer) = slot.lock().expect("通道交接锁未中毒").take() {
            let _ = self.consumer.set(consumer);
        }
        self.consumer.get()
    }

    fn has_message(&self) -> bool {
        self.connect_consumer().is_some_and(Consumer::has_message)
    }

    fn pop(&self) -> Option<M> {
        self.connect_consumer()?.pop()
    }

    fn pending(&self) -> usize {
        self.connect_consumer().map_or(0, Consumer::pending)
    }
}

impl<M> AttachedMailbox<M> {
    fn has_mail(&self) -> bool {
        self.inbound.iter().flatten().any(Inbound::has_message)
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
        let inbound_depth = self.inbound.iter().flatten().map(Inbound::pending).sum();
        let outbound_segments = self
            .outbound
            .iter()
            .flatten()
            .map(|outbound| outbound.producer.allocated_segments())
            .sum();
        MailboxSnapshot {
            inbound_depth,
            outbound_segments,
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
                let message = channel.pop()?;
                Some((source, message))
            })?;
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
    fn send(&self, message: M) {
        self.producer.push(message);
        self.pushed.set(true);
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
        outbound.send(message);
        self.signalled.set(true);
    }
}

impl<M> Poller for AttachedMailbox<M> {
    fn poll(&self) {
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
    }

    fn has_work(&self) -> bool {
        self.has_mail()
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
    use std::rc::Rc;

    use io_uring::IoUring;
    use phantasm_core::cores::{CoreId, Mailbox};

    use super::{CoreMailbox, Inbox};
    use crate::runtime::group::{StandIn, group};
    use crate::runtime::uring::IoUringConfig;
    use crate::runtime::uring::WakeError;
    use crate::runtime::uring::testing::not_a_ring;
    use crate::runtime::{EventLoop, EventLoopError};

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
    fn messages_sent_before_the_receiver_attaches_are_published_immediately_across_segments() {
        let (mut members, _shutdown) = group(2);
        let peer_member = members.pop().unwrap();
        let (_sender_ring, sender_duplicate) = stand_in_ring();
        let _sender_stand_in = members.pop().unwrap().stand_in(sender_duplicate);

        let mut mailboxes = CoreMailbox::network(2, 2);
        let peer_mailbox = mailboxes.pop().unwrap();
        let (sender_mailbox, sender_inbox) = mailboxes.pop().unwrap().split();
        let sender_monitor = sender_inbox.monitor();

        for message in [10, 20, 30, 40, 50] {
            sender_mailbox.send(PEER, message);
        }
        assert_eq!(sender_monitor.snapshot().outbound_segments, 3);

        let mut peer_loop = EventLoop::join(&IoUringConfig::default(), peer_member).unwrap();
        let (_peer_outbound, mut peer_inbox) = peer_mailbox.attach(&mut peer_loop);
        let peer_monitor = peer_inbox.monitor();
        assert_eq!(peer_monitor.snapshot().inbound_depth, 5);

        let received: Vec<_> = std::iter::from_fn(|| peer_inbox.try_receive()).collect();
        assert_eq!(
            received,
            [10, 20, 30, 40, 50].map(|message| (CoreId::new(0), message))
        );
        assert_eq!(peer_monitor.snapshot().inbound_depth, 0);
        assert_eq!(sender_monitor.snapshot().outbound_segments, 2);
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
