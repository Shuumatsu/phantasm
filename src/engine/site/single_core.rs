//! 单核的邮箱与物理时钟。单核的 VLL 恒空（见站点的模块文档）：没有别的核可发消息，也从不取
//! 排序键，所以两者的发送与读数都不会被调用。

use super::clock::PhysicalClock;
use super::message::Message;
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;

/// 只有本核的邮箱。
pub(super) struct NoPeers;

impl Mailbox<Message> for NoPeers {
    fn core(&self) -> CoreId {
        CoreId::new(0)
    }

    fn cores(&self) -> usize {
        1
    }

    fn send(&self, to: CoreId, _: Message) {
        unreachable!("单核没有别的核可发：{to}")
    }
}

/// 从不读数的物理时钟。
pub(super) struct NeverRead;

impl PhysicalClock for NeverRead {
    fn micros(&self) -> u64 {
        unreachable!("单核的 VLL 恒空，从不取排序键")
    }
}
