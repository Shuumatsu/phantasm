//! 消费者可能跟不上多发操作，未取事件连同其资源会无限堆积：一条连接的接收就能吃光
//! provided buffer 池，accept 则不断打开新 fd。所以收割时未取事件到达阈值，reactor 就请求取消，
//! 数据留在 socket 缓冲、连接留在 backlog，背压传到对端。
//!
//! 阈值只是停止的触发条件。取消请求随下一次进入内核才提交，而内核在一次进入里成批交付完成事件，
//! 所以取消生效之前未取事件可能远超阈值：占用以阈值加内核的一批为界，这一批又以 provided buffer
//! 池（接收）或 backlog（accept）为界。池耗尽时接收以 `ENOBUFS` 结束，重新提交要等池的放行闸门，
//! 池由此恢复。保证的是：到达阈值之后操作必然结束，消费者取尽事件之后才重新提交（见
//! [`RearmingMultiShot`]）。
//!
//! [`RearmingMultiShot`]: super::RearmingMultiShot

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::os::fd::{FromRawFd, OwnedFd};
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::completion::Completion;
use super::operation_table::OperationId;
use super::provided_buffers::ProvidedBufferLease;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResultKind {
    ByteCount,
    FileDescriptor,
}

#[derive(Debug)]
pub(crate) struct MultiShotEvent {
    pub(crate) completion: Completion,
    pub(crate) buffer: Option<ProvidedBufferLease>,
    pub(crate) file_descriptor: Option<OwnedFd>,
}

pub(super) struct MultiShotShared<R: ?Sized> {
    result_kind: ResultKind,
    state: RefCell<State>,
    /// 让 SQE 引用的 fd 保持打开，直到最终完成事件被收割。
    _resources: R,
}

struct State {
    events: VecDeque<MultiShotEvent>,
    /// 收割时未取事件到达此值即请求取消，占用的界见模块文档。
    unclaimed_event_threshold: usize,
    waker: Option<Waker>,
    terminal_received: bool,
    consumer_dropped: bool,
}

pub(super) enum Delivered {
    Queued {
        waker: Option<Waker>,
        should_cancel: bool,
    },
    /// 事件交还调用方析构。
    Abandoned(MultiShotEvent),
}

impl MultiShotShared<dyn Any> {
    pub(super) fn new(
        result_kind: ResultKind,
        unclaimed_event_threshold: usize,
        resources: impl Any,
    ) -> Rc<Self> {
        debug_assert!(
            unclaimed_event_threshold > 0,
            "待取阈值为 0 会让每次投递都触发取消"
        );
        Rc::new(MultiShotShared {
            result_kind,
            state: RefCell::new(State {
                events: VecDeque::new(),
                unclaimed_event_threshold,
                waker: None,
                terminal_received: false,
                consumer_dropped: false,
            }),
            _resources: resources,
        })
    }

    pub(super) fn deliver(
        &self,
        completion: Completion,
        buffer: Option<ProvidedBufferLease>,
        is_last: bool,
    ) -> Delivered {
        let file_descriptor = match self.result_kind {
            ResultKind::FileDescriptor if completion.result >= 0 => {
                // SAFETY: 提交方声明了非负结果是内核刚装入的 fd，此前无人拥有它。
                Some(unsafe { OwnedFd::from_raw_fd(completion.result) })
            }
            _ => None,
        };
        let event = MultiShotEvent {
            completion,
            buffer,
            file_descriptor,
        };

        let mut state = self.state.borrow_mut();
        debug_assert!(!state.terminal_received, "多发操作结束之后又收到了事件");
        state.terminal_received = is_last;

        if state.consumer_dropped {
            return Delivered::Abandoned(event);
        }

        state.events.push_back(event);
        let should_cancel = !is_last && state.events.len() >= state.unclaimed_event_threshold;
        Delivered::Queued {
            waker: state.waker.take(),
            should_cancel,
        }
    }

    fn poll_next(&self, waker: &Waker) -> Poll<Option<MultiShotEvent>> {
        let mut state = self.state.borrow_mut();
        if let Some(event) = state.events.pop_front() {
            return Poll::Ready(Some(event));
        }
        if state.terminal_received {
            return Poll::Ready(None);
        }
        state.waker = Some(waker.clone());
        Poll::Pending
    }

    fn abandon(&self) -> bool {
        let (unclaimed, should_cancel) = {
            let mut state = self.state.borrow_mut();
            state.consumer_dropped = true;
            state.waker = None;
            let should_cancel = !state.terminal_received;
            (std::mem::take(&mut state.events), should_cancel)
        };
        drop(unclaimed);
        should_cancel
    }
}

pub(crate) struct MultiShot {
    shared: Rc<MultiShotShared<dyn Any>>,
    id: OperationId,
}

impl MultiShot {
    pub(super) fn new(shared: Rc<MultiShotShared<dyn Any>>, id: OperationId) -> Self {
        Self { shared, id }
    }

    /// `None` 表示操作已经结束，事件已经取尽。
    pub(super) fn next_event(&mut self) -> impl Future<Output = Option<MultiShotEvent>> + '_ {
        poll_fn(|context| self.shared.poll_next(context.waker()))
    }
}

impl Drop for MultiShot {
    fn drop(&mut self) {
        let should_cancel = self.shared.abandon();
        if should_cancel {
            super::reactor::request_cancel(self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::io::Read;
    use std::os::fd::{AsRawFd, IntoRawFd};
    use std::os::unix::net::UnixStream;
    use std::task::{Poll, Waker};

    use super::{Completion, Delivered, MultiShotEvent, MultiShotShared, ResultKind};

    fn deliver(shared: &MultiShotShared<dyn Any>, result: i32, is_last: bool) -> Delivered {
        shared.deliver(Completion { result, flags: 0 }, None, is_last)
    }

    fn should_cancel(delivered: Delivered) -> bool {
        match delivered {
            Delivered::Queued { should_cancel, .. } => should_cancel,
            Delivered::Abandoned(_) => panic!("消费者没有放弃"),
        }
    }

    fn poll_event(shared: &MultiShotShared<dyn Any>) -> Poll<Option<MultiShotEvent>> {
        shared.poll_next(Waker::noop())
    }

    fn peer_is_closed(kept: &UnixStream) -> bool {
        matches!((&*kept).read(&mut [0_u8; 1]), Ok(0))
    }

    #[test]
    fn a_lagging_consumer_requests_cancellation_until_the_terminal_event() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 2, ());
        assert!(!should_cancel(deliver(&shared, 1, false)));
        assert!(should_cancel(deliver(&shared, 2, false)), "待取数到达阈值");
        assert!(
            should_cancel(deliver(&shared, 3, false)),
            "待取数仍超过阈值，停止条件持续成立"
        );
        assert!(!should_cancel(deliver(&shared, -libc::ECANCELED, true)));
    }

    #[test]
    fn a_terminal_event_is_drained_before_the_stream_ends() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        deliver(&shared, 1, false);
        deliver(&shared, 0, true);

        for result in [1, 0] {
            let Poll::Ready(Some(event)) = poll_event(&shared) else {
                panic!("终止之后仍应取出已投递的事件");
            };
            assert_eq!(event.completion.result, result);
        }
        assert!(matches!(poll_event(&shared), Poll::Ready(None)));
        assert!(!shared.abandon(), "自然结束之后无需请求取消");
    }

    #[test]
    fn only_non_negative_results_of_descriptor_operations_are_claimed() {
        let (kept, _peer) = UnixStream::pair().unwrap();
        // 字节数恰好等于某个打开的 fd 号：误接管会关掉别人的 fd。
        let counting = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        deliver(&counting, kept.as_raw_fd(), false);
        let Poll::Ready(Some(event)) = poll_event(&counting) else {
            panic!("事件已投递");
        };
        assert!(event.file_descriptor.is_none());

        let accepting = MultiShotShared::new(ResultKind::FileDescriptor, 8, ());
        deliver(&accepting, -libc::EMFILE, true);
        let Poll::Ready(Some(event)) = poll_event(&accepting) else {
            panic!("事件已投递");
        };
        assert!(event.file_descriptor.is_none(), "错误结果不是 fd");
    }

    #[test]
    fn claimed_descriptors_nobody_takes_are_closed() {
        let shared = MultiShotShared::new(ResultKind::FileDescriptor, 8, ());

        let (queued, queued_peer) = UnixStream::pair().unwrap();
        deliver(&shared, queued_peer.into_raw_fd(), false);
        shared.abandon();
        assert!(peer_is_closed(&queued), "消费者放弃时未取的 fd 随之关闭");

        let (late, late_peer) = UnixStream::pair().unwrap();
        drop(deliver(&shared, late_peer.into_raw_fd(), true));
        assert!(
            peer_is_closed(&late),
            "消费者放弃之后到达的 fd 随交还的事件关闭"
        );
    }
}
