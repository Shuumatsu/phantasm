//! 多发操作：一次提交，持续产出完成事件，直到内核发出不带 `F_MORE` 的最后一个。
//!
//! 与单发操作不同，消费者可能跟不上：数据到达得比读取任务处理得快时，未取的事件
//! 连同它们占着的 provided buffer 会无限堆积，一条连接就能吃光整个池。所以每个
//! 多发操作都有待取上限，到达上限时 reactor 请求取消。操作停下后内核不再取
//! buffer，数据留在 socket 缓冲里，TCP 窗口随之关闭，背压端到端传到对端；消费者
//! 取尽事件后自行重新提交。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::operation::Completion;
use super::provided_buffers::ProvidedBuffer;
use super::reactor::OperationId;

/// 多发操作的一个完成事件。
#[derive(Debug)]
pub struct MultiShotEvent {
    pub completion: Completion,
    /// 事件带回的 provided buffer（`IORING_CQE_F_BUFFER`）。
    pub buffer: Option<ProvidedBuffer>,
}

/// 一个在飞多发操作的共享槽位：消费者与 reactor 各持一个 `Rc`。
pub(crate) struct MultiShotSlot {
    state: RefCell<SlotState>,
}

struct SlotState {
    /// 已到达、消费者还没取走的事件。
    events: VecDeque<MultiShotEvent>,
    /// 待取事件到这个数就请求取消。
    pending_limit: usize,
    waker: Option<Waker>,
    /// 最后一个事件已到，不会再有新事件。
    finished: bool,
    /// 取消请求已经发出，不再重复。
    cancel_requested: bool,
    /// 消费者已经离开；此后到达的事件直接丢弃，buffer 随之归还。
    abandoned: bool,
}

/// reactor 投递一个事件之后要做的事。
pub(crate) struct Delivered {
    pub(crate) waker: Option<Waker>,
    /// 待取事件到达上限，需要提交取消请求。
    pub(crate) cancel: bool,
}

impl MultiShotSlot {
    pub(crate) fn new(pending_limit: usize) -> Rc<Self> {
        debug_assert!(pending_limit > 0, "待取上限为 0 会让每次投递都触发取消");
        Rc::new(Self {
            state: RefCell::new(SlotState {
                events: VecDeque::new(),
                pending_limit,
                waker: None,
                finished: false,
                cancel_requested: false,
                abandoned: false,
            }),
        })
    }

    /// reactor 收到一个完成事件。`is_last` 表示它不带 `F_MORE`，操作就此结束。
    pub(crate) fn deliver(&self, event: MultiShotEvent, is_last: bool) -> Delivered {
        let mut state = self.state.borrow_mut();
        debug_assert!(!state.finished, "多发操作结束之后又收到了事件");
        state.finished = is_last;

        if state.abandoned {
            // 借用之外释放：归还 buffer 会唤醒等池的连接。
            drop(state);
            drop(event);
            return Delivered {
                waker: None,
                cancel: false,
            };
        }

        state.events.push_back(event);
        let cancel =
            !is_last && !state.cancel_requested && state.events.len() >= state.pending_limit;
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

    /// 消费者离开。返回是否需要提交取消：操作仍在运行，且还没请求过取消。
    fn abandon(&self) -> bool {
        let (unclaimed, needs_cancel) = {
            let mut state = self.state.borrow_mut();
            state.abandoned = true;
            state.waker = None;
            let needs_cancel = !state.finished && !state.cancel_requested;
            state.cancel_requested = true;
            (std::mem::take(&mut state.events), needs_cancel)
        };
        // 借用之外释放，理由同 `deliver`。
        drop(unclaimed);
        needs_cancel
    }
}

/// 一个在飞的多发操作。drop 时若操作仍在运行就请求取消。
pub struct MultiShot {
    slot: Rc<MultiShotSlot>,
    /// 取消请求靠它指认操作。
    id: OperationId,
}

impl MultiShot {
    pub(crate) fn new(slot: Rc<MultiShotSlot>, id: OperationId) -> Self {
        Self { slot, id }
    }

    /// 取下一个事件。`None` 表示操作已经结束且事件已经取尽。
    pub fn next_event(&mut self) -> impl Future<Output = Option<MultiShotEvent>> + '_ {
        poll_fn(|context| self.slot.poll_next(context.waker()))
    }
}

impl Drop for MultiShot {
    fn drop(&mut self) {
        if self.slot.abandon() {
            super::reactor::cancel(self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Poll, Waker};

    use super::{MultiShotEvent, MultiShotSlot};
    use crate::runtime::uring::Completion;

    fn event(result: i32) -> MultiShotEvent {
        MultiShotEvent {
            completion: Completion { result, flags: 0 },
            buffer: None,
        }
    }

    fn poll(slot: &MultiShotSlot) -> Poll<Option<i32>> {
        slot.poll_next(Waker::noop())
            .map(|event| event.map(|event| event.completion.result))
    }

    #[test]
    fn events_are_taken_in_arrival_order_then_the_end_is_reported() {
        let slot = MultiShotSlot::new(8);
        assert_eq!(poll(&slot), Poll::Pending);

        slot.deliver(event(1), false);
        slot.deliver(event(2), true);
        assert_eq!(poll(&slot), Poll::Ready(Some(1)));
        assert_eq!(poll(&slot), Poll::Ready(Some(2)));
        assert_eq!(poll(&slot), Poll::Ready(None), "结束且取尽之后报告终止");
    }

    #[test]
    fn a_lagging_consumer_triggers_exactly_one_cancellation() {
        let slot = MultiShotSlot::new(2);
        assert!(!slot.deliver(event(1), false).cancel);
        assert!(slot.deliver(event(2), false).cancel, "待取数到达上限");
        assert!(
            !slot.deliver(event(3), false).cancel,
            "取消落地之前的事件不能重复请求"
        );
    }

    #[test]
    fn the_last_event_never_requests_cancellation() {
        // 操作已经结束，取消只会白白占一个 SQE。
        let slot = MultiShotSlot::new(1);
        assert!(!slot.deliver(event(0), true).cancel);
    }

    #[test]
    fn a_departing_consumer_cancels_only_a_running_operation() {
        let running = MultiShotSlot::new(8);
        running.deliver(event(1), false);
        assert!(running.abandon());
        assert!(
            running.state.borrow().events.is_empty(),
            "未取的事件随消费者离开而释放"
        );

        let finished = MultiShotSlot::new(8);
        finished.deliver(event(0), true);
        assert!(!finished.abandon());

        let cancelling = MultiShotSlot::new(1);
        cancelling.deliver(event(1), false);
        assert!(!cancelling.abandon(), "已经请求过取消");
    }

    #[test]
    fn events_after_departure_are_discarded() {
        let slot = MultiShotSlot::new(8);
        slot.abandon();
        let delivered = slot.deliver(event(1), false);
        assert!(delivered.waker.is_none());
        assert!(slot.state.borrow().events.is_empty());
    }
}
