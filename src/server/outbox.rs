//! 单连接的输出缓冲与收尾。

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use crate::config::Watermarks;
use crate::resp::ReplySink;
use crate::resp::wire::ResponseEncoder;
use crate::runtime::watermark_gate::WatermarkGate;

/// 读取任务与写出任务之间的响应缓冲，也是两者之间唯一的收尾通道。
///
/// # 记账
///
/// 本连接的占用就是缓冲中与交给写出任务后尚未确认的字节长度，全局占用由
/// [`WatermarkGate`] 记账。编码后增加占用，确认写出或中止作废时归还，每个字节
/// 恰好一次。两层水位共同控制读取任务开始下一项工作的时机。
///
/// # 批量合并
///
/// 写出任务一次取走全部累积字节，因此一批流水线请求的 N 条响应合并成一次
/// `send`。这是流水线吞吐的主要来源。
///
/// # 收尾
///
/// 连接有两种结束方式：
///
/// * **优雅关闭**（[`finish_reading`](Self::finish_reading)）：读取任务不再产出
///   响应，写出任务冲干剩余字节后退出。
/// * **中止**（[`abort`](Self::abort)）：收发出错，连接已经失效。剩余字节作废、
///   额度归还，两个任务停在哪个等待上都立即醒来退出。
pub struct Outbox {
    state: RefCell<State>,
    watermarks: Watermarks,
    global: Rc<WatermarkGate>,
}

/// 连接已经中止。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aborted;

/// outbox 两端的任务，各有一个 waker 槽位。
#[derive(Debug, Clone, Copy)]
pub enum Side {
    Reader,
    Writer,
}

struct State {
    /// 已编码、还没交给写出任务的响应。
    pending: BytesMut,
    /// 交给写出任务、还没确认写出的字节。短写剩下的部分留在这里，下一次先发它。
    unsent: Bytes,
    open: bool,
    phase: Phase,
    /// 正在等待的写出任务：等数据，或在发送期间等中止。每连接只有一个，所以不需要队列。
    writer: Option<Waker>,
    /// 正在等待的读取任务，本连接闸门重开或中止时唤醒它。
    reader: Option<Waker>,
}

impl State {
    fn buffered(&self) -> usize {
        self.pending.len() + self.unsent.len()
    }

    fn waker_slot(&mut self, side: Side) -> &mut Option<Waker> {
        match side {
            Side::Reader => &mut self.reader,
            Side::Writer => &mut self.writer,
        }
    }

    /// 等数据的写出任务。发送在飞时 `unsent` 非空，写出任务发完会自己回来取，不必唤醒。
    fn idle_writer(&mut self) -> Option<Waker> {
        if self.unsent.is_empty() {
            self.writer.take()
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// 读取任务仍在产出响应。
    Open,
    /// 读取任务已经收尾，写出任务冲干剩余字节后退出。
    Draining,
    /// 连接已经失效，不再有字节写出。
    Aborted,
}

impl Outbox {
    pub fn new(watermarks: Watermarks, global: Rc<WatermarkGate>) -> Self {
        Self {
            state: RefCell::new(State {
                pending: BytesMut::new(),
                unsent: Bytes::new(),
                open: true,
                phase: Phase::Open,
                writer: None,
                reader: None,
            }),
            watermarks,
            global,
        }
    }

    /// 两层闸门都开着时，读取任务可继续处理本轮的下一帧。
    pub fn is_open(&self) -> bool {
        let state = self.state.borrow();
        state.phase != Phase::Aborted && state.open && self.global.is_open()
    }

    /// 等到本连接闸门打开，并通过全局闸门的 FIFO 等待。
    ///
    /// 读取任务在取下一帧之前调用它——控制点必须在执行之前，因为已经执行过的
    /// 命令必须产出响应。
    pub async fn wait_for_room(&self) -> Result<(), Aborted> {
        self.unless_aborted(Side::Reader, async {
            // 本连接只有读取任务会增加占用，等全局闸门期间本连接闸门保持打开。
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
            self.global.wait_open().await;
        })
        .await
    }

    /// `side` 等 `future` 完成；连接先一步中止就放弃它。
    ///
    /// 两个任务可能无限期停留的等待都要经过这里——读取任务的接收与等输出空间，写出任务的
    /// 发送——否则一方判定连接失效之后，另一方会一直占着连接名额和 fd。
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

    /// 等到有字节要发，返回还没写出的那一段。
    ///
    /// 上一次短写剩下的部分优先，否则一次取走全部累积字节。返回 `None` 表示写出
    /// 任务该退出了：读取任务已经收尾且字节已冲干，或连接已经中止。
    pub fn next_to_send(&self) -> impl Future<Output = Option<Bytes>> + '_ {
        NextToSend { outbox: self }
    }

    /// `bytes` 已真正写出：推进发送进度，更新两层占用。
    pub fn confirm_sent(&self, bytes: usize) {
        let reader = {
            let mut state = self.state.borrow_mut();
            // 中止时已经连同这些字节一起归还了额度。
            if state.phase == Phase::Aborted {
                return;
            }
            // 发完时切出的是不引用原分配的空值，`pending` 因此能收回那块内存。
            state.unsent = state.unsent.slice(bytes..);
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

    /// 读取任务收尾：写出任务冲干剩余字节后退出。
    pub fn finish_reading(&self) {
        let writer = {
            let mut state = self.state.borrow_mut();
            if state.phase == Phase::Open {
                state.phase = Phase::Draining;
            }
            state.idle_writer()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    /// 连接已经失效：作废还没写出的字节并归还额度，唤醒两个任务各自退出。
    pub fn abort(&self) {
        let (discarded, wakers) = {
            let mut state = self.state.borrow_mut();
            if state.phase == Phase::Aborted {
                return;
            }
            state.phase = Phase::Aborted;
            let discarded =
                std::mem::take(&mut state.pending).len() + std::mem::take(&mut state.unsent).len();
            state.open = self.watermarks.next_open(state.open, state.buffered());
            (discarded, [state.writer.take(), state.reader.take()])
        };
        // 借用之外归还与唤醒：归还会唤醒等额度的其他连接。
        self.global.release(discarded);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }
}

impl ReplySink for Outbox {
    /// 编码一个顶层响应值，更新两层占用，并唤醒等数据的写出任务。
    ///
    /// 连接已经中止时响应无处可去，编码之后丢弃。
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
            (result, state.pending.len() - before, state.idle_writer())
        };

        self.global.charge(written);
        if let Some(writer) = writer {
            writer.wake();
        }
        result
    }
}

/// [`Outbox::next_to_send`] 的 future。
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
        if state.unsent.is_empty() && !state.pending.is_empty() {
            // `split` 把已写内容切出去，剩余容量留在 pending 里继续复用；等切出
            // 去的那段发完并释放，`reserve` 还能把原分配收回来。
            state.unsent = state.pending.split().freeze();
        }
        if !state.unsent.is_empty() {
            return Poll::Ready(Some(state.unsent.clone()));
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

    /// 尚未交给写出任务的字节数。
    fn pending_len(outbox: &Outbox) -> usize {
        outbox.state.borrow().pending.len()
    }

    /// 模拟写出任务：把每次取到的分段记下来。
    type SentChunks = Rc<RefCell<Vec<Option<Bytes>>>>;

    /// 启动一个只取一次的写出任务。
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

    /// 等待的结果：`None` 表示还在等。
    type Waited = Rc<RefCell<Option<Result<(), Aborted>>>>;

    /// 启动一个等输出空间的读取任务，返回它等到的结果。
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

    /// 启动一个任务，以 `side` 的身份在 `unless_aborted` 里等 `future`。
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

    /// 永远不完成、记下自己被轮询了几次的 future。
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
        // 三条响应合并成一次发送，这正是流水线吞吐的来源。
        assert_eq!(
            chunks.borrow()[0].as_deref(),
            Some(&b"+OK\r\n+OK\r\n+OK\r\n"[..])
        );
        assert_eq!(pending_len(&outbox), 0);
    }

    #[test]
    fn the_writer_waits_until_a_response_arrives() {
        let outbox = outbox(1024, 4096);
        let chunks = spawn_one_take(&outbox);
        assert!(chunks.borrow().is_empty(), "没有数据时应当等待");

        outbox.reply(|encoder| encoder.integer(7));
        run_ready_tasks();
        assert_eq!(chunks.borrow()[0].as_deref(), Some(&b":7\r\n"[..]));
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
    fn the_writer_stops_once_the_reader_finished_and_the_buffer_drained() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.finish_reading();

        let chunks = SentChunks::default();
        let sink = Rc::clone(&chunks);
        let writer = Rc::clone(&outbox);
        spawn(async move {
            // 一直取到 None，正是写出任务的真实循环形状。
            while let Some(chunk) = writer.next_to_send().await {
                writer.confirm_sent(chunk.len());
                sink.borrow_mut().push(Some(chunk));
            }
            sink.borrow_mut().push(None);
        })
        .detach();
        run_ready_tasks();

        let chunks = chunks.borrow();
        assert_eq!(chunks[0].as_deref(), Some(&b"+OK\r\n"[..]));
        assert!(chunks[1].is_none(), "冲干之后写出任务必须能退出");
    }

    #[test]
    fn responses_are_charged_on_write_and_released_on_send() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.bulk_string(b"hello"));

        let written = b"$5\r\nhello\r\n".len();
        assert_eq!(pending_len(&outbox), written);

        // 取走之后缓冲空了，但额度仍然占着——内核还没写完。
        let chunks = spawn_one_take(&outbox);
        assert_eq!(pending_len(&outbox), 0);
        assert_eq!(
            outbox.state.borrow().buffered(),
            written,
            "在飞字节必须继续计入额度，否则读取任务会在内核消化前又灌一批"
        );

        outbox.confirm_sent(chunks.borrow()[0].as_ref().unwrap().len());
        assert_eq!(outbox.state.borrow().buffered(), 0);
        assert_eq!(outbox.global.used(), 0);
    }

    #[test]
    fn closing_either_layer_makes_the_reader_wait() {
        let connection_saturated = outbox(8, 4096);
        connection_saturated.reply(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(!connection_saturated.is_open(), "单连接额度用满");

        let globally_saturated = outbox(4096, 8);
        globally_saturated.reply(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(!globally_saturated.is_open(), "全局额度用满");
    }

    #[test]
    fn a_paused_reader_resumes_once_the_writer_confirms() {
        let outbox = outbox(16, 4096);
        outbox.reply(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(!outbox.is_open());

        let room = spawn_room_wait(&outbox);
        assert!(room.borrow().is_none(), "额度用满时读取任务必须停下");

        let chunks = spawn_one_take(&outbox);
        outbox.confirm_sent(chunks.borrow()[0].as_ref().unwrap().len());
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Ok(())));
    }

    #[test]
    fn a_reader_queues_behind_one_already_waiting_for_the_global_gate() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(16, 8).unwrap()));
        let neighbour = outbox_sharing(1024, &global);
        neighbour.reply(|encoder| encoder.bulk_string(b"0123456789"));
        let in_flight = spawn_one_take(&neighbour);

        let first = spawn_room_wait(&outbox_sharing(1024, &global));
        assert!(first.borrow().is_none());

        // 部分写出：全局占用落在两道阈值之间，闸门保持关闭。
        neighbour.confirm_sent(5);
        run_ready_tasks();
        let second = spawn_room_wait(&outbox_sharing(1024, &global));
        assert!(
            second.borrow().is_none(),
            "有人排队时后来者也要排队，否则先等的连接会被一直插队"
        );

        let remaining = in_flight.borrow()[0].as_ref().unwrap().len() - 5;
        neighbour.confirm_sent(remaining);
        run_ready_tasks();
        assert_eq!(*first.borrow(), Some(Ok(())));
        assert_eq!(*second.borrow(), Some(Ok(())));
    }

    #[test]
    fn aborting_releases_every_unsent_byte() {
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
            "作废字节的额度不归还，全局额度就随每个失效连接永久缩水"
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
            "中止之后剩余字节作废，不再写出"
        );
    }

    #[test]
    fn aborting_releases_a_reader_stuck_behind_the_global_gate() {
        // 全局额度被别的连接占满：只归还本连接的额度唤不醒它。
        let global = Rc::new(WatermarkGate::new(Watermarks::new(16, 8).unwrap()));
        let neighbour = outbox_sharing(1024, &global);
        neighbour.reply(|encoder| encoder.bulk_string(b"0123456789"));

        let outbox = outbox_sharing(1024, &global);
        let room = spawn_room_wait(&outbox);
        assert!(room.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn aborting_the_notified_global_head_releases_the_next_reader() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(16, 8).unwrap()));
        let producer = outbox_sharing(1024, &global);
        producer.reply(|encoder| encoder.bulk_string(b"0123456789"));
        let first = outbox_sharing(1024, &global);
        let first_room = spawn_room_wait(&first);
        let second_room = spawn_room_wait(&outbox_sharing(1024, &global));
        assert!(first_room.borrow().is_none());
        assert!(second_room.borrow().is_none());

        let in_flight = spawn_one_take(&producer);
        producer.confirm_sent(in_flight.borrow()[0].as_ref().unwrap().len());
        first.abort();
        run_ready_tasks();
        assert_eq!(*first_room.borrow(), Some(Err(Aborted)));
        assert_eq!(*second_room.borrow(), Some(Ok(())));
        assert_eq!(global.used(), 0);
    }

    #[test]
    fn aborting_abandons_whatever_the_reader_waits_for() {
        let outbox = outbox(1024, 4096);
        let outcome = spawn_abortable_wait(&outbox, Side::Reader, pending());
        assert!(outcome.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*outcome.borrow(), Some(Err(Aborted)));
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
    fn the_local_gate_counts_pending_and_unsent_until_the_low_watermark() {
        let outbox = outbox(16, 4096);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        spawn_one_take(&outbox);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        assert_eq!(outbox.state.borrow().buffered(), 20);
        assert!(!outbox.is_open());
        let room = spawn_room_wait(&outbox);

        outbox.confirm_sent(10);
        run_ready_tasks();
        assert_eq!(outbox.state.borrow().buffered(), 10);
        assert!(!outbox.is_open());
        assert!(room.borrow().is_none());

        spawn_one_take(&outbox);
        outbox.confirm_sent(2);
        run_ready_tasks();
        assert_eq!(outbox.state.borrow().buffered(), 8);
        assert!(outbox.is_open());
        assert_eq!(*room.borrow(), Some(Ok(())));
    }

    #[test]
    fn the_global_gate_stays_closed_between_watermarks_without_waiters() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(16, 8).unwrap()));
        let producer = outbox_sharing(1024, &global);
        producer.reply(|encoder| encoder.simple_string("1234567890123"));
        spawn_one_take(&producer);
        producer.confirm_sent(5);
        let reader = outbox_sharing(1024, &global);
        assert!(!reader.is_open());
        let room = spawn_room_wait(&reader);
        assert!(room.borrow().is_none());
        producer.confirm_sent(3);
        run_ready_tasks();
        assert!(reader.is_open());
        assert_eq!(*room.borrow(), Some(Ok(())));
    }

    #[test]
    fn aborting_releases_a_reader_waiting_on_the_local_gate() {
        let outbox = outbox(16, 4096);
        outbox.reply(|encoder| encoder.bulk_string(b"0123456789"));
        let room = spawn_room_wait(&outbox);
        assert!(room.borrow().is_none());
        outbox.abort();
        outbox.abort();
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Err(Aborted)));
        assert_eq!(outbox.state.borrow().buffered(), 0);
        assert_eq!(outbox.global.used(), 0);
        assert!(!outbox.is_open());
    }

    #[test]
    fn a_resumed_reader_closes_the_global_gate_before_the_next_reader_runs() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(100, 50).unwrap()));
        let producer = outbox_sharing(1024, &global);
        producer.reply(|encoder| encoder.simple_string(&"x".repeat(97)));
        spawn_one_take(&producer);
        let readers = [outbox_sharing(1024, &global), outbox_sharing(1024, &global)];
        let log = Rc::new(RefCell::new(Vec::new()));
        for (index, reader) in readers.iter().enumerate() {
            let reader = Rc::clone(reader);
            let log = Rc::clone(&log);
            spawn(async move {
                reader.wait_for_room().await.unwrap();
                reader.reply(|encoder| encoder.simple_string(&"x".repeat(57)));
                log.borrow_mut().push(index);
            })
            .detach();
        }
        run_ready_tasks();
        producer.confirm_sent(60);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0]);
        assert_eq!(global.used(), 100);
        spawn_one_take(&readers[0]);
        readers[0].confirm_sent(60);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0, 1]);
        assert_eq!(global.used(), 100);
    }
}
