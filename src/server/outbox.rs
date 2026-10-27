use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use crate::redis::ReplySink;
use crate::redis::wire::ResponseEncoder;
use crate::runtime::watermark_gate::{WatermarkGate, Watermarks};

/// 读取任务与写出任务之间的响应缓冲，也是两者之间通知结束的唯一通道。
///
/// 占用包括已交给写出任务、尚未确认写出的字节。每个字节编码时计入本连接与本核的占用，
/// 确认写出或中止时归还，恰好一次。
///
/// 回复只在读取任务等待挂起单元完成期间暂存：读取任务的每次停驻都经
/// [`reader_waits`](Self::reader_waits) 声明等的是什么，停驻在依赖对端、别的连接或输出额度的
/// 等待上之前冲刷；写出任务只在冲刷请求或读取结束之后取走累积字节。
///
/// 优雅关闭（[`finish_reading`](Self::finish_reading)）时写出任务冲干剩余字节后退出；
/// 中止（[`abort`](Self::abort)）时清空响应缓冲，两个任务从各自的等待中醒来退出。
pub struct Outbox {
    state: RefCell<State>,
    watermarks: Watermarks,
    /// 本核全部连接共用的输出闸门。
    core: Rc<WatermarkGate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aborted;

#[derive(Debug, Clone, Copy)]
enum Side {
    Reader,
    Writer,
}

/// 读取任务停驻时等的是什么。此前编码的回复能不能继续暂存，由它唯一决定。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderWait {
    /// 对端的下一批字节：对端可能等回复才继续发。
    Peer,
    /// 别的连接：入队为等待者的阻塞弹出，可能一直等下去。
    OtherConnections,
    /// 本连接或本核的输出额度：暂存的字节本身计入闸门，不冲刷就自锁。
    Room,
    /// 事件循环的下一轮：轮末是连接之间的公平点，也是统一的冲刷点。
    NextRound,
    /// 不依赖任何连接的挂起单元：结果总会到齐，回复暂存到它完成。
    UnitCompletion,
}

impl ReaderWait {
    fn flushes_before_parking(self) -> bool {
        !matches!(self, Self::UnitCompletion)
    }
}

struct State {
    pending: BytesMut,
    /// 交给写出任务、还没确认写出的字节；短写的剩余留在这里先发。
    sending: Bytes,
    /// 读取任务已请求冲刷：`pending` 里的字节连同取走之前继续写入的一起交给写出任务；取走时
    /// 清零，在飞期间写入的字节要等下一次请求。
    flush_requested: bool,
    open: bool,
    phase: Phase,
    /// 写出任务在等数据或在发送期间等中止。
    writer: Option<Waker>,
    reader: Option<Waker>,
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

    /// 停驻在等数据上的写出任务；`sending` 非空时它等的是 send 完成，确认之后自己回来取。
    fn parked_writer(&mut self) -> Option<Waker> {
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
    pub fn new(watermarks: Watermarks, core: Rc<WatermarkGate>) -> Self {
        Self {
            state: RefCell::new(State {
                pending: BytesMut::new(),
                sending: Bytes::new(),
                flush_requested: false,
                open: true,
                phase: Phase::Reading,
                writer: None,
                reader: None,
            }),
            watermarks,
            core,
        }
    }

    pub fn has_room(&self) -> bool {
        let state = self.state.borrow();
        state.phase != Phase::Aborted && state.open && self.core.is_open()
    }

    /// 必须在执行下一个命令之前调用：已经执行的命令必须产出响应。
    pub async fn wait_for_room(&self) -> Result<(), Aborted> {
        self.reader_waits(ReaderWait::Room, async {
            // 只有读取任务会增加本连接占用，所以等本核闸门期间本连接闸门不会关闭。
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
            self.core.wait_for_admission().await;
        })
        .await
    }

    /// 请求把此前编码的回复交给写出任务。读取还在进行、且有回复可交时才算数：空请求如果留下
    /// 标志，之后本该暂存的回复会被无故取走。停驻一律经 [`reader_waits`](Self::reader_waits)，
    /// 这里直接调用只会把一批切小。
    pub(super) fn flush(&self) {
        let writer = {
            let mut state = self.state.borrow_mut();
            if state.phase != Phase::Reading || state.pending.is_empty() {
                return;
            }
            state.flush_requested = true;
            state.parked_writer()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    /// 读取任务的每次停驻都经这里，`on` 说明等的是什么。等待当场完成时读取任务没有停驻，回复
    /// 继续暂存；第一次返回 Pending 即将停驻，除等待单元完成之外都先冲刷。
    pub async fn reader_waits<F: Future>(
        &self,
        on: ReaderWait,
        future: F,
    ) -> Result<F::Output, Aborted> {
        let mut future = pin!(future);
        let mut parked = false;
        self.unless_aborted(
            Side::Reader,
            poll_fn(|context| {
                let polled = future.as_mut().poll(context);
                if polled.is_pending() && !parked {
                    parked = true;
                    if on.flushes_before_parking() {
                        self.flush();
                    }
                }
                polled
            }),
        )
        .await
    }

    /// 写出任务的每次停驻都经这里：发送期间被中止时放下这次 send。
    pub async fn writer_waits<F: Future>(&self, future: F) -> Result<F::Output, Aborted> {
        self.unless_aborted(Side::Writer, future).await
    }

    /// 两个任务可能无限期停留的等待都必须经过这里，否则一方判定连接失效后，另一方会一直
    /// 占着名额和 fd。
    async fn unless_aborted<F: Future>(&self, side: Side, future: F) -> Result<F::Output, Aborted> {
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

    /// 短写的剩余优先，否则在冲刷请求或读取结束之后一次取走全部累积字节，一批响应因此合并成
    /// 一次 send。`None` 表示写出任务该退出。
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
        self.core.release(bytes);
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
            state.parked_writer()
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
            state.flush_requested = false;
            state.open = self.watermarks.next_open(state.open, state.buffered());
            (buffered, [state.writer.take(), state.reader.take()])
        };
        self.core.release(buffered);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }
}

impl ReplySink for Outbox {
    // 内联进编码回复的调用方，编码时取用的单元结果不必经内存交给另一个函数。
    #[inline(always)]
    fn reply<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        let (result, written) = {
            let mut state = self.state.borrow_mut();
            let before = state.pending.len();
            let result = encode(&mut ResponseEncoder::new(&mut state.pending));
            if state.phase == Phase::Aborted {
                state.pending.truncate(before);
                return result;
            }
            state.open = self.watermarks.next_open(state.open, state.buffered());
            (result, state.pending.len() - before)
        };

        self.core.charge(written);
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
        if state.sending.is_empty()
            && !state.pending.is_empty()
            && (state.flush_requested || state.phase == Phase::Draining)
        {
            state.sending = state.pending.split().freeze();
            state.flush_requested = false;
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
    use std::future::{Future, pending, poll_fn, ready};
    use std::rc::Rc;
    use std::task::Poll;

    use bytes::Bytes;

    use super::{Aborted, Outbox, ReaderWait, ReplySink, WatermarkGate, Watermarks};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn outbox(connection_limit: usize, core_limit: usize) -> Rc<Outbox> {
        outbox_sharing(
            connection_limit,
            &Rc::new(WatermarkGate::new(
                Watermarks::new(core_limit, core_limit / 2).unwrap(),
            )),
        )
    }

    fn outbox_sharing(connection_limit: usize, core: &Rc<WatermarkGate>) -> Rc<Outbox> {
        Rc::new(Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::clone(core),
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

    fn spawn_reader_wait(
        outbox: &Rc<Outbox>,
        on: ReaderWait,
        future: impl Future<Output = ()> + 'static,
    ) -> Waited {
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let reader = Rc::clone(outbox);
        spawn(async move {
            let waited = reader.reader_waits(on, future).await;
            *sink.borrow_mut() = Some(waited);
        })
        .detach();
        run_ready_tasks();
        outcome
    }

    fn spawn_writer_wait(
        outbox: &Rc<Outbox>,
        future: impl Future<Output = ()> + 'static,
    ) -> Waited {
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let writer = Rc::clone(outbox);
        spawn(async move {
            let waited = writer.writer_waits(future).await;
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
    fn a_reply_leaves_the_writer_parked_until_a_flush() {
        let outbox = outbox(1024, 4096);
        for _ in 0..3 {
            outbox.reply(|encoder| encoder.simple_string("OK"));
        }
        let chunks = spawn_one_take(&outbox);
        assert!(chunks.borrow().is_empty(), "没有冲刷请求时回复暂存");

        outbox.flush();
        run_ready_tasks();
        assert_eq!(
            chunks.borrow()[0].as_deref(),
            Some(&b"+OK\r\n+OK\r\n+OK\r\n"[..])
        );
        assert_eq!(pending_len(&outbox), 0);
    }

    #[test]
    fn a_flush_during_a_send_is_honoured_after_confirmation() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.flush();
        let first = spawn_one_take(&outbox);
        assert_eq!(first.borrow()[0].as_deref(), Some(&b"+OK\r\n"[..]));

        outbox.reply(|encoder| encoder.integer(7));
        outbox.flush();
        outbox.confirm_sent(5);
        let flushed = spawn_one_take(&outbox);
        assert_eq!(
            flushed.borrow()[0].as_deref(),
            Some(&b":7\r\n"[..]),
            "在飞期间请求的冲刷在确认之后生效"
        );
    }

    #[test]
    fn bytes_written_during_a_send_wait_for_the_next_flush() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.flush();
        spawn_one_take(&outbox);

        outbox.reply(|encoder| encoder.integer(8));
        outbox.confirm_sent(5);
        let held = spawn_one_take(&outbox);
        assert!(
            held.borrow().is_empty(),
            "在飞期间写入、没有请求冲刷的字节等下一次请求"
        );

        outbox.flush();
        run_ready_tasks();
        assert_eq!(held.borrow()[0].as_deref(), Some(&b":8\r\n"[..]));
    }

    #[test]
    fn replies_after_a_flush_request_join_the_same_chunk() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.flush();
        outbox.reply(|encoder| encoder.integer(7));
        let chunks = spawn_one_take(&outbox);
        assert_eq!(chunks.borrow()[0].as_deref(), Some(&b"+OK\r\n:7\r\n"[..]));
    }

    #[test]
    fn a_flush_of_an_empty_outbox_does_not_release_later_replies() {
        let outbox = outbox(1024, 4096);
        outbox.flush();
        outbox.reply(|encoder| encoder.simple_string("OK"));
        let chunks = spawn_one_take(&outbox);
        assert!(chunks.borrow().is_empty(), "空请求不该留下冲刷标志");

        outbox.flush();
        run_ready_tasks();
        assert_eq!(chunks.borrow()[0].as_deref(), Some(&b"+OK\r\n"[..]));
    }

    #[test]
    fn draining_takes_unflushed_bytes() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.finish_reading();
        let last = spawn_one_take(&outbox);
        assert_eq!(
            last.borrow()[0].as_deref(),
            Some(&b"+OK\r\n"[..]),
            "读取结束即冲刷"
        );

        outbox.confirm_sent(5);
        assert_eq!(*spawn_one_take(&outbox).borrow(), [None]);
    }

    #[test]
    fn waiting_for_room_flushes_held_bytes() {
        let outbox = outbox(8, 4096);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        assert!(!outbox.has_room());
        let chunks = spawn_one_take(&outbox);
        assert!(chunks.borrow().is_empty());

        let room = spawn_room_wait(&outbox);
        assert_eq!(
            chunks.borrow()[0].as_deref(),
            Some(&b"+1234567\r\n"[..]),
            "等额度之前先冲刷，暂存的字节才有机会归还额度"
        );
        outbox.confirm_sent(10);
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Ok(())));
    }

    #[test]
    fn each_reader_wait_but_unit_completion_flushes_before_parking() {
        for on in [
            ReaderWait::Peer,
            ReaderWait::OtherConnections,
            ReaderWait::Room,
            ReaderWait::NextRound,
            ReaderWait::UnitCompletion,
        ] {
            let outbox = outbox(1024, 4096);
            outbox.reply(|encoder| encoder.simple_string("OK"));
            spawn_reader_wait(&outbox, on, pending());
            let chunks = spawn_one_take(&outbox);
            assert_eq!(
                !chunks.borrow().is_empty(),
                on != ReaderWait::UnitCompletion,
                "{on:?}"
            );
            outbox.abort();
            run_ready_tasks();
        }
    }

    #[test]
    fn a_wait_that_completes_at_once_does_not_flush() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        assert_eq!(
            *spawn_reader_wait(&outbox, ReaderWait::Peer, ready(())).borrow(),
            Some(Ok(()))
        );
        assert!(
            spawn_one_take(&outbox).borrow().is_empty(),
            "没有停驻就没有冲刷"
        );
    }

    #[test]
    fn a_short_write_resends_only_the_remainder() {
        let outbox = outbox(1024, 4096);
        outbox.reply(|encoder| encoder.simple_string("OK"));
        outbox.flush();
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
        outbox.flush();
        let next = spawn_one_take(&outbox);
        assert_eq!(next.borrow()[0].as_deref(), Some(&b":7\r\n"[..]));
    }

    #[test]
    fn aborting_releases_every_buffered_byte() {
        let core = Rc::new(WatermarkGate::new(Watermarks::new(4096, 2048).unwrap()));
        let outbox = outbox_sharing(1024, &core);
        outbox.reply(|encoder| encoder.bulk_string(b"in flight"));
        outbox.flush();
        let in_flight = spawn_one_take(&outbox);
        outbox.reply(|encoder| encoder.bulk_string(b"pending"));
        outbox.flush();

        outbox.abort();
        assert_eq!(outbox.state.borrow().buffered(), 0);
        assert!(!outbox.state.borrow().flush_requested);
        assert_eq!(
            core.used(),
            0,
            "中止时不归还缓冲字节的额度，本核额度就随每个失效连接永久缩水"
        );

        // 在飞的那次 send 晚于中止完成，不能再归还一次。
        outbox.confirm_sent(in_flight.borrow()[0].as_ref().unwrap().len());
        assert_eq!(core.used(), 0);

        outbox.reply(|encoder| encoder.simple_string("OK"));
        assert_eq!(pending_len(&outbox), 0, "中止之后的响应无处可去");
        assert_eq!(core.used(), 0);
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
        outbox.flush();
        let polls = Rc::new(Cell::new(0));
        let outcome = Waited::default();
        let sink = Rc::clone(&outcome);
        let writer = Rc::clone(&outbox);
        let sending = counting_pending(&polls);
        spawn(async move {
            writer.next_to_send().await.expect("有数据可发");
            let waited = writer.writer_waits(sending).await;
            *sink.borrow_mut() = Some(waited);
        })
        .detach();
        run_ready_tasks();
        assert_eq!(polls.get(), 1);

        outbox.reply(|encoder| encoder.simple_string("OK"));
        run_ready_tasks();
        outbox.finish_reading();
        run_ready_tasks();
        assert_eq!(polls.get(), 1, "发送期间新数据与读取结束都不该唤醒写出任务");
        assert!(outcome.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*outcome.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn aborting_wakes_both_sides() {
        let outbox = outbox(1024, 4096);
        let reader = spawn_reader_wait(&outbox, ReaderWait::UnitCompletion, pending());
        let writer = spawn_writer_wait(&outbox, pending());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*reader.borrow(), Some(Err(Aborted)));
        assert_eq!(*writer.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn the_local_gate_counts_pending_and_sending_until_the_low_watermark() {
        let outbox = outbox(16, 4096);
        outbox.reply(|encoder| encoder.simple_string("1234567"));
        outbox.flush();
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
