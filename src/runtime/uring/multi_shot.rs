//! 消费者可能跟不上多发操作，未取事件连同其资源会无限堆积：一条连接的接收就能吃光
//! provided buffer 池，accept 则不断打开新 fd。所以未取事件到达阈值时 reactor 请求取消，
//! 数据留在 socket 缓冲、连接留在 backlog，背压传到对端；消费者取尽事件后自行重新提交。

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::os::fd::{FromRawFd, OwnedFd};
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::completion::Completion;
use super::operation_table::OperationId;
use super::provided_buffers::ProvidedBuffer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultKind {
    ByteCount,
    FileDescriptor,
}

#[derive(Debug)]
pub struct MultiShotEvent {
    pub completion: Completion,
    pub buffer: Option<ProvidedBuffer>,
    pub file_descriptor: Option<OwnedFd>,
}

pub(crate) struct MultiShotShared<R: ?Sized> {
    result_kind: ResultKind,
    state: RefCell<State>,
    /// 让 SQE 引用的 fd 保持打开，直到最终完成事件被收割。
    _resources: R,
}

struct State {
    events: VecDeque<MultiShotEvent>,
    unclaimed_event_threshold: usize,
    waker: Option<Waker>,
    finished: bool,
    cancel_requested: bool,
    abandoned: bool,
}

pub(crate) struct Delivered {
    pub(crate) waker: Option<Waker>,
    pub(crate) cancel: bool,
}

impl MultiShotShared<dyn Any> {
    pub(crate) fn new(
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
                finished: false,
                cancel_requested: false,
                abandoned: false,
            }),
            _resources: resources,
        })
    }

    pub(crate) fn deliver(
        &self,
        completion: Completion,
        buffer: Option<ProvidedBuffer>,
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
        debug_assert!(!state.finished, "多发操作结束之后又收到了事件");
        state.finished = is_last;

        if state.abandoned {
            drop(state);
            drop(event);
            return Delivered {
                waker: None,
                cancel: false,
            };
        }

        state.events.push_back(event);
        let cancel = !is_last
            && !state.cancel_requested
            && state.events.len() >= state.unclaimed_event_threshold;
        state.cancel_requested |= cancel;
        Delivered {
            waker: state.waker.take(),
            cancel,
        }
    }

    fn poll_next(&self, waker: &Waker) -> Poll<Option<MultiShotEvent>> {
        let mut state = self.state.borrow_mut();
        if let Some(event) = state.events.pop_front() {
            return Poll::Ready(Some(event));
        }
        if state.finished {
            return Poll::Ready(None);
        }
        state.waker = Some(waker.clone());
        Poll::Pending
    }

    fn abandon(&self) -> bool {
        let (unclaimed, needs_cancel) = {
            let mut state = self.state.borrow_mut();
            state.abandoned = true;
            state.waker = None;
            let needs_cancel = !state.finished && !state.cancel_requested;
            state.cancel_requested = true;
            (std::mem::take(&mut state.events), needs_cancel)
        };
        drop(unclaimed);
        needs_cancel
    }
}

pub struct MultiShot {
    shared: Rc<MultiShotShared<dyn Any>>,
    id: OperationId,
}

impl MultiShot {
    pub(crate) fn new(shared: Rc<MultiShotShared<dyn Any>>, id: OperationId) -> Self {
        Self { shared, id }
    }

    pub fn next_event(&mut self) -> impl Future<Output = Option<MultiShotEvent>> + '_ {
        poll_fn(|context| self.shared.poll_next(context.waker()))
    }
}

impl Drop for MultiShot {
    fn drop(&mut self) {
        if self.shared.abandon() {
            super::reactor::cancel(self.id);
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

    use super::{Delivered, MultiShotEvent, MultiShotShared, ResultKind};
    use crate::runtime::uring::Completion;

    fn deliver(shared: &MultiShotShared<dyn Any>, result: i32, is_last: bool) -> Delivered {
        shared.deliver(Completion { result, flags: 0 }, None, is_last)
    }

    fn poll_event(shared: &MultiShotShared<dyn Any>) -> Poll<Option<MultiShotEvent>> {
        shared.poll_next(Waker::noop())
    }

    fn poll(shared: &MultiShotShared<dyn Any>) -> Poll<Option<i32>> {
        poll_event(shared).map(|event| event.map(|event| event.completion.result))
    }

    fn peer_is_closed(kept: &UnixStream) -> bool {
        matches!((&*kept).read(&mut [0_u8; 1]), Ok(0))
    }

    #[test]
    fn events_are_taken_in_arrival_order_then_the_end_is_reported() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        assert_eq!(poll(&shared), Poll::Pending);

        deliver(&shared, 1, false);
        deliver(&shared, 2, true);
        assert_eq!(poll(&shared), Poll::Ready(Some(1)));
        assert_eq!(poll(&shared), Poll::Ready(Some(2)));
        assert_eq!(poll(&shared), Poll::Ready(None), "结束且取尽之后报告终止");
    }

    #[test]
    fn a_lagging_consumer_triggers_exactly_one_cancellation() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 2, ());
        assert!(!deliver(&shared, 1, false).cancel);
        assert!(deliver(&shared, 2, false).cancel, "待取数到达阈值");
        assert!(
            !deliver(&shared, 3, false).cancel,
            "取消落地之前的事件不能重复请求"
        );
    }

    #[test]
    fn the_last_event_never_requests_cancellation() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 1, ());
        assert!(!deliver(&shared, 0, true).cancel);
    }

    #[test]
    fn a_departing_consumer_cancels_only_a_running_operation() {
        let running = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        deliver(&running, 1, false);
        assert!(running.abandon());
        assert!(
            running.state.borrow().events.is_empty(),
            "未取的事件随消费者离开而释放"
        );

        let finished = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        deliver(&finished, 0, true);
        assert!(!finished.abandon());

        let cancelling = MultiShotShared::new(ResultKind::ByteCount, 1, ());
        deliver(&cancelling, 1, false);
        assert!(!cancelling.abandon(), "已经请求过取消");
    }

    #[test]
    fn events_after_departure_are_discarded() {
        let shared = MultiShotShared::new(ResultKind::ByteCount, 8, ());
        shared.abandon();
        let delivered = deliver(&shared, 1, false);
        assert!(delivered.waker.is_none());
        assert!(shared.state.borrow().events.is_empty());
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
        assert!(peer_is_closed(&queued), "消费者离开时未取的 fd 随之关闭");

        let (late, late_peer) = UnixStream::pair().unwrap();
        deliver(&shared, late_peer.into_raw_fd(), true);
        assert!(peer_is_closed(&late), "消费者离开之后到达的 fd 立即关闭");
    }
}
