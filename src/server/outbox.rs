use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use crate::config::Watermarks;
use crate::redis::wire::ResponseEncoder;
use crate::redis::{Client, ReplySink};
use crate::runtime::watermark_gate::WatermarkGate;

/// 读取任务与写出任务之间的响应缓冲，也是两者之间唯一的收尾通道。
///
/// 占用包括已交给写出任务、尚未确认写出的字节。每个字节编码时计入本连接与全局占用，
/// 确认写出或中止时归还，恰好一次。
///
/// 优雅关闭（[`finish_reading`](Self::finish_reading)）时写出任务冲干剩余字节后退出；
/// 中止（[`abort`](Self::abort)）时清空响应缓冲，两个任务从各自的等待中醒来退出。
///
/// 阻塞命令的回复经由 [`BlockedReply`] 写进这里，同时结束读取任务的暂停。
pub struct Outbox {
    state: RefCell<State>,
    watermarks: Watermarks,
    global: Rc<WatermarkGate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aborted;

#[derive(Debug, Clone, Copy)]
pub enum Side {
    Reader,
    Writer,
}

struct State {
    pending: BytesMut,
    /// 交给写出任务、还没确认写出的字节；短写的剩余留在这里先发。
    sending: Bytes,
    open: bool,
    phase: Phase,
    /// 写出任务在等数据或在发送期间等中止。
    writer: Option<Waker>,
    reader: Option<Waker>,
    /// 最近一个 [`BlockedReply`] 已经写入回复。
    blocked_answered: bool,
}

impl State {
    fn buffered(&self) -> usize {
        self.pending.len() + self.sending.len()
    }

    fn waker_slot(&mut self, side: Side) -> &mut Option<Waker> {
        match side {
            Side::Reader => &mut self.reader,
            Side::Writer => &mut self.writer,
        }
    }

    /// `sending` 非空时写出任务会自己回来取，不唤醒它。
    fn take_idle_writer(&mut self) -> Option<Waker> {
        if self.sending.is_empty() {
            self.writer.take()
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Reading,
    Draining,
    Aborted,
}

impl Outbox {
    pub fn new(watermarks: Watermarks, global: Rc<WatermarkGate>) -> Self {
        Self {
            state: RefCell::new(State {
                pending: BytesMut::new(),
                sending: Bytes::new(),
                open: true,
                phase: Phase::Reading,
                writer: None,
                reader: None,
                blocked_answered: false,
            }),
            watermarks,
            global,
        }
    }

    pub fn has_room(&self) -> bool {
        let state = self.state.borrow();
        state.phase != Phase::Aborted && state.open && self.global.is_open()
    }

    /// 必须在执行下一个命令之前调用：已经执行的命令必须产出响应。
    pub async fn wait_for_room(&self) -> Result<(), Aborted> {
        self.unless_aborted(Side::Reader, async {
            // 只有读取任务会增加本连接占用，所以等全局闸门期间本连接闸门不会关闭。
            poll_fn(|context| {
                let mut state = self.state.borrow_mut();
                if state.open {
                    Poll::Ready(())
                } else {
                    state.reader = Some(context.waker().clone());
                    Poll::Pending
                }
            })
            .await;
            self.global.wait_for_admission().await;
        })
        .await
    }

    pub fn poll_blocked_answered(&self, context: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state.borrow_mut();
        if state.blocked_answered {
            return Poll::Ready(());
        }
        state.reader = Some(context.waker().clone());
        Poll::Pending
    }

    /// 两个任务可能无限期停留的等待都必须经过这里，否则一方判定连接失效后，另一方会一直
    /// 占着名额和 fd。
    pub async fn unless_aborted<F: Future>(
        &self,
        side: Side,
        future: F,
    ) -> Result<F::Output, Aborted> {
        let mut future = pin!(future);
        poll_fn(|context| {
            {
                let mut state = self.state.borrow_mut();
                if state.phase == Phase::Aborted {
                    return Poll::Ready(Err(Aborted));
                }
                *state.waker_slot(side) = Some(context.waker().clone());
            }
            future.as_mut().poll(context).map(Ok)
        })
        .await
    }

    /// 短写的剩余优先，否则一次取走全部累积字节，一批流水线响应因此合并成一次 send。
    /// `None` 表示写出任务该退出。
    pub fn next_to_send(&self) -> impl Future<Output = Option<Bytes>> + '_ {
        NextToSend { outbox: self }
    }

    pub fn confirm_sent(&self, bytes: usize) {
        let reader = {
            let mut state = self.state.borrow_mut();
            // 中止时已经连同这些字节一起归还了额度。
            if state.phase == Phase::Aborted {
                return;
            }
            // 发完时切出空值、释放对原分配的引用，`pending` 才能收回那块内存。
            state.sending = state.sending.slice(bytes..);
            let was_open = state.open;
            state.open = self.watermarks.next_open(was_open, state.buffered());
            if state.open && !was_open {
                state.reader.take()
            } else {
                None
            }
        };
        self.global.release(bytes);
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    pub fn finish_reading(&self) {
        let writer = {
            let mut state = self.state.borrow_mut();
            if state.phase == Phase::Reading {
                state.phase = Phase::Draining;
            }
            state.take_idle_writer()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    pub fn abort(&self) {
        let (buffered, wakers) = {
            let mut state = self.state.borrow_mut();
            if state.phase == Phase::Aborted {
                return;
            }
            state.phase = Phase::Aborted;
            let buffered = state.buffered();
            state.pending = BytesMut::new();
            state.sending = Bytes::new();
            state.open = self.watermarks.next_open(state.open, state.buffered());
            (buffered, [state.writer.take(), state.reader.take()])
        };
        self.global.release(buffered);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }
}

impl ReplySink for Outbox {
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        let (result, written, writer) = {
            let mut state = self.state.borrow_mut();
            let before = state.pending.len();
            let result = encode(&mut ResponseEncoder::new(&mut state.pending));
            if state.phase == Phase::Aborted {
                state.pending.truncate(before);
                return result;
            }
            state.open = self.watermarks.next_open(state.open, state.buffered());
            (
                result,
                state.pending.len() - before,
                state.take_idle_writer(),
            )
        };

        self.global.charge(written);
        if let Some(writer) = writer {
            writer.wake();
        }
        result
    }
}

impl ReplySink for Rc<Outbox> {
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        Outbox::reply(self, encode)
    }
}

impl Client for Rc<Outbox> {
    type Receiver = BlockedReply;

    /// 一条连接同时至多有一条阻塞的命令，新的回复端从未回复开始。
    fn receiver(&self) -> BlockedReply {
        self.state.borrow_mut().blocked_answered = false;
        BlockedReply {
            outbox: Rc::clone(self),
        }
    }
}

/// 阻塞命令的回复端，作为接收者登记在 engine 中：交接的元素或超时的 null 由它写入。
pub struct BlockedReply {
    outbox: Rc<Outbox>,
}

impl ReplySink for BlockedReply {
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        let result = self.outbox.reply(encode);
        let reader = {
            let mut state = self.outbox.state.borrow_mut();
            state.blocked_answered = true;
            state.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        result
    }
}

struct NextToSend<'outbox> {
    outbox: &'outbox Outbox,
}

impl Future for NextToSend<'_> {
    type Output = Option<Bytes>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.outbox.state.borrow_mut();

        if state.phase == Phase::Aborted {
            return Poll::Ready(None);
        }
        if state.sending.is_empty() && !state.pending.is_empty() {
            state.sending = state.pending.split().freeze();
        }
        if !state.sending.is_empty() {
            return Poll::Ready(Some(state.sending.clone()));
        }
        if state.phase == Phase::Draining {
            return Poll::Ready(None);
        }
        state.writer = Some(context.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::future::{Future, pending, poll_fn};
    use std::rc::Rc;
    use std::task::Poll;

    use bytes::Bytes;

    use super::{Aborted, Outbox, ReplySink, Side, WatermarkGate, Watermarks};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn outbox(connection_limit: usize, global_limit: usize) -> Rc<Outbox> {
        outbox_sharing(
            connection_limit,
            &Rc::new(WatermarkGate::new(
                Watermarks::new(global_limit, global_limit / 2).unwrap(),
            )),
        )
    }

    fn outbox_sharing(connection_limit: usize, global: &Rc<WatermarkGate>) -> Rc<Outbox> {
        Rc::new(Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::clone(global),
        ))
    }

    fn pending_len(outbox: &Outbox) -> usize {
        outbox.state.borrow().pending.len()
    }

    type SentChunks = Rc<RefCell<Vec<Option<Bytes>>>>;

    fn spawn_one_take(outbox: &Rc<Outbox>) -> SentChunks {
        let chunks = SentChunks::default();
        let sink = Rc::clone(&chunks);
        let outbox = Rc::clone(outbox);
        spawn(async move {
            let chunk = outbox.next_to_send().await;
            sink.borrow_mut().push(chunk);
        })
        .detach();
        run_ready_tasks();
        chunks
    }

    type Waited = Rc<RefCell<Option<Result<(), Aborted>>>>;

    fn spawn_room_wait(outbox: &Rc<Outbox>) -> Waited {
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let reader = Rc::clone(outbox);
        spawn(async move {
            let room = reader.wait_for_room().await;
            *sink.borrow_mut() = Some(room);
        })
        .detach();
        run_ready_tasks();
        outcome
    }

    fn spawn_abortable_wait(
        outbox: &Rc<Outbox>,
        side: Side,
        future: impl Future<Output = ()> + 'static,
    ) -> Waited {
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let waiter = Rc::clone(outbox);
        spawn(async move {
            let waited = waiter.unless_aborted(side, future).await;
            *sink.borrow_mut() = Some(waited);
        })
        .detach();
        run_ready_tasks();
        outcome
    }

    fn counting_pending(polls: &Rc<Cell<usize>>) -> impl Future<Output = ()> + 'static {
        let polls = Rc::clone(polls);
        poll_fn(move |_| {
            polls.set(polls.get() + 1);
            Poll::Pending
        })
    }

    #[test]
    fn a_batch_of_responses_is_taken_as_one_chunk() {
        let outbox = outbox(1024, 4096);
        for _ in 0..3 {
            outbox.reply(|encoder| encoder.simple_string("OK"));
        }

        let chunks = spawn_one_take(&outbox);
        assert_eq!(
            chunks.borrow()[0].as_deref(),
            Some(&b"+OK\r\n+OK\r\n+OK\r\n"[..])
        );
        assert_eq!(pending_len(&outbox), 0);
    }

    #[test]
    fn a_short_write_resends_only_the_remainder() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        let first = spawn_one_take(&outbox);
        assert_eq!(first.borrow()[0].as_deref(), Some(&b"+OK\r\n"[..]));

        outbox.confirm_sent(2);
        outbox.reply(|encoder| encoder.integer(7));
        let remainder = spawn_one_take(&outbox);
        assert_eq!(
            remainder.borrow()[0].as_deref(),
            Some(&b"K\r\n"[..]),
            "短写剩下的部分先发，且不与新响应混在一起"
        );

        outbox.confirm_sent(3);
        let next = spawn_one_take(&outbox);
        assert_eq!(next.borrow()[0].as_deref(), Some(&b":7\r\n"[..]));
    }

    #[test]
    fn aborting_releases_every_buffered_byte() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(4096, 2048).unwrap()));
        let outbox = outbox_sharing(1024, &global);
        outbox.reply(|encoder| encoder.bulk_string(b"in flight"));
        let in_flight = spawn_one_take(&outbox);
        outbox.reply(|encoder| encoder.bulk_string(b"pending"));

        outbox.abort();
        assert_eq!(outbox.state.borrow().buffered(), 0);
        assert_eq!(
            global.used(),
            0,
            "中止时不归还缓冲字节的额度，全局额度就随每个失效连接永久缩水"
        );

        // 在飞的那次 send 晚于中止完成，不能再归还一次。
        outbox.confirm_sent(in_flight.borrow()[0].as_ref().unwrap().len());
        assert_eq!(global.used(), 0);

        outbox.reply(|encoder| encoder.simple_string("OK"));
        assert_eq!(pending_len(&outbox), 0, "中止之后的响应无处可去");
        assert_eq!(global.used(), 0);
    }

    #[test]
    fn aborting_stops_the_writer() {
        let idle = outbox(1024, 4096);
        let taken = spawn_one_take(&idle);
        idle.abort();
        run_ready_tasks();
        assert_eq!(*taken.borrow(), [None], "等数据的写出任务必须醒来退出");

        let loaded = outbox(1024, 4096);
        loaded.reply(|encoder| encoder.simple_string("OK"));
        loaded.abort();
        assert_eq!(
            *spawn_one_take(&loaded).borrow(),
            [None],
            "中止之后缓冲的字节不再写出"
        );
    }

    #[test]
    fn a_sending_writer_is_woken_only_by_an_abort() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        let polls = Rc::new(Cell::new(0));
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let writer = Rc::clone(&outbox);
        let sending = counting_pending(&polls);
        spawn(async move {
            writer.next_to_send().await.expect("有数据可发");
            let waited = writer.unless_aborted(Side::Writer, sending).await;
            *sink.borrow_mut() = Some(waited);
        })
        .detach();
        run_ready_tasks();
        assert_eq!(polls.get(), 1);

        outbox.reply(|encoder| encoder.simple_string("OK"));
        run_ready_tasks();
        outbox.finish_reading();
        run_ready_tasks();
        assert_eq!(polls.get(), 1, "发送期间新数据与收尾都不该唤醒写出任务");
        assert!(outcome.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*outcome.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn aborting_wakes_both_sides() {
        let outbox = outbox(1024, 4096);
        let reader = spawn_abortable_wait(&outbox, Side::Reader, pending());
        let writer = spawn_abortable_wait(&outbox, Side::Writer, pending());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*reader.borrow(), Some(Err(Aborted)));
        assert_eq!(*writer.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn the_local_gate_counts_pending_and_sending_until_the_low_watermark() {
        let outbox = outbox(16, 4096);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        spawn_one_take(&outbox);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        assert_eq!(outbox.state.borrow().buffered(), 20);
        assert!(!outbox.has_room());
        let room = spawn_room_wait(&outbox);

        outbox.confirm_sent(10);
        run_ready_tasks();
        assert_eq!(outbox.state.borrow().buffered(), 10);
        assert!(!outbox.has_room());
        assert!(room.borrow().is_none());

        spawn_one_take(&outbox);
        outbox.confirm_sent(2);
        run_ready_tasks();
        assert_eq!(outbox.state.borrow().buffered(), 8);
        assert!(outbox.has_room());
        assert_eq!(*room.borrow(), Some(Ok(())));
    }
}
