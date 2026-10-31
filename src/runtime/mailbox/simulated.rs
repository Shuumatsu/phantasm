//! 同一线程上模拟的 N 个核：消息停在各自的（发送核，接收核）通道里，由驱动方逐条取出投递。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use crate::runtime::cores::{CoreId, Mailbox};

pub(crate) struct SimulatedNetwork<M> {
    cores: usize,
    /// 第 `from × cores + to` 条是 `from` 发往 `to` 的通道。
    channels: RefCell<Vec<VecDeque<M>>>,
}

impl<M> SimulatedNetwork<M> {
    pub(crate) fn new(cores: usize) -> Rc<Self> {
        Rc::new(Self {
            cores,
            channels: RefCell::new((0..cores * cores).map(|_| VecDeque::new()).collect()),
        })
    }

    pub(crate) fn mailbox(self: &Rc<Self>, core: CoreId) -> SimulatedMailbox<M> {
        assert!(core.index() < self.cores, "核号 {core} 超出核数");
        SimulatedMailbox {
            network: Rc::clone(self),
            core,
        }
    }

    /// 有消息待投递的通道，按（发送核，接收核）排列。
    pub(crate) fn busy_channels(&self) -> Vec<(CoreId, CoreId)> {
        self.channels
            .borrow()
            .iter()
            .enumerate()
            .filter(|(_, channel)| !channel.is_empty())
            .map(|(index, _)| {
                (
                    CoreId::new(index / self.cores),
                    CoreId::new(index % self.cores),
                )
            })
            .collect()
    }

    /// `from` 发往 `to` 的通道里最早的消息。
    pub(crate) fn take(&self, from: CoreId, to: CoreId) -> Option<M> {
        self.channels.borrow_mut()[self.channel(from, to)].pop_front()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.channels.borrow().iter().all(VecDeque::is_empty)
    }

    fn channel(&self, from: CoreId, to: CoreId) -> usize {
        from.index() * self.cores + to.index()
    }
}

/// 一个模拟核的邮箱端。
pub(crate) struct SimulatedMailbox<M> {
    network: Rc<SimulatedNetwork<M>>,
    core: CoreId,
}

impl<M> Mailbox<M> for SimulatedMailbox<M> {
    fn core(&self) -> CoreId {
        self.core
    }

    fn cores(&self) -> usize {
        self.network.cores
    }

    fn send(&self, to: CoreId, message: M) {
        debug_assert_ne!(to, self.core, "本核之内不经邮箱");
        let channel = self.network.channel(self.core, to);
        self.network.channels.borrow_mut()[channel].push_back(message);
    }
}

#[cfg(test)]
mod tests {
    use super::{CoreId, Mailbox, SimulatedNetwork};

    #[test]
    fn each_channel_delivers_in_send_order() {
        let core = CoreId::new;
        let network = SimulatedNetwork::new(3);
        let mailboxes: Vec<_> = (0..3).map(|index| network.mailbox(core(index))).collect();
        assert_eq!((mailboxes[2].core(), mailboxes[2].cores()), (core(2), 3));

        for round in 0..3 {
            mailboxes[0].send(core(1), (0, round));
            mailboxes[2].send(core(1), (2, round));
            mailboxes[1].send(core(0), (1, round));
        }
        assert_eq!(
            network.busy_channels(),
            [(core(0), core(1)), (core(1), core(0)), (core(2), core(1))]
        );

        for round in 0..3 {
            assert_eq!(network.take(core(2), core(1)), Some((2, round)));
            assert_eq!(
                network.take(core(0), core(1)),
                Some((0, round)),
                "发往同一个核的两条通道互不影响次序"
            );
        }
        assert_eq!(network.take(core(0), core(1)), None);
        assert_eq!(network.busy_channels(), [(core(1), core(0))]);

        mailboxes[1].send(core(0), (1, 3));
        for round in 0..4 {
            assert_eq!(network.take(core(1), core(0)), Some((1, round)));
        }
        assert!(network.is_empty());
    }
}
