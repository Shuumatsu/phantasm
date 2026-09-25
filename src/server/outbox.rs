//! 单连接的输出缓冲与收尾。

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use crate::protocol::ResponseEncoder;
use crate::runtime::budget::Budget;

/// 读取任务与写出任务之间的响应缓冲，也是两者之间唯一的收尾通道。
///
/// # 记账
///
/// 还没写出的字节——缓冲里的，以及交给写出任务但还没确认写出的——都计入两层
/// [`Budget`]：每连接一层保证连接之间的公平，全局一层保证整机有界。写入时记账，
/// 确认写出或中止作废时归还，每个字节恰好一次。只看缓冲长度会在 send 在飞期间
/// 低估占用，于是读取任务会在内核尚未消化上一批时又灌进一批。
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
#[derive(Clone)]
pub struct Outbox {
    shared: Rc<RefCell<Shared>>,
    connection_budget: Rc<Budget>,
    global_budget: Rc<Budget>,
}

/// 连接已经中止。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aborted;

struct Shared {
    /// 已编码、还没交给写出任务的响应。
    pending: BytesMut,
    /// 交给写出任务、还没确认写出的字节。短写剩下的部分留在这里，下一次先发它。
    unsent: Bytes,
    phase: Phase,
    /// 等待有数据可写的写出任务。每连接只有一个，所以不需要队列。
    writer: Option<Waker>,
    /// 正在等待的读取任务，中止时唤醒它。
    reader: Option<Waker>,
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
    pub fn new(connection_budget: Rc<Budget>, global_budget: Rc<Budget>) -> Self {
        Self {
            shared: Rc::new(RefCell::new(Shared {
                pending: BytesMut::new(),
                unsent: Bytes::new(),
                phase: Phase::Open,
                writer: None,
                reader: None,
            })),
            connection_budget,
            global_budget,
        }
    }

    /// 编码一个顶层响应值，计入两层额度，并唤醒写出任务。
    ///
    /// 连接已经中止时响应无处可去，直接丢弃；`encode` 照常执行，命令的副作用不受
    /// 影响。
    pub fn write_response<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        let (result, written, writer) = {
            let mut shared = self.shared.borrow_mut();
            let before = shared.pending.len();
            let result = {
                let mut encoder = ResponseEncoder::new(&mut shared.pending);
                encode(&mut encoder)
            };
            if shared.phase == Phase::Aborted {
                shared.pending.truncate(before);
                return result;
            }
            let written = shared.pending.len() - before;
            (result, written, shared.writer.take())
        };

        self.connection_budget.charge(written);
        self.global_budget.charge(written);
        if let Some(writer) = writer {
            writer.wake();
        }
        result
    }

    /// 两层额度里有任一层用满，读取任务据此在轮询中途暂停。
    pub fn is_saturated(&self) -> bool {
        self.connection_budget.is_saturated() || self.global_budget.is_saturated()
    }

    /// 等到两层额度都获准。
    ///
    /// 读取任务在取下一帧之前调用它——控制点必须在执行之前，因为已经执行过的
    /// 命令必须产出响应。
    pub async fn wait_for_room(&self) -> Result<(), Aborted> {
        self.unless_aborted(async {
            // 两层依次各等一次即可：单连接额度只由本连接的读取任务记账，等全局额度
            // 期间不会重新用满。获准即通过：复查水位会让刚获准的读取任务重新排到
            // 队尾。
            self.connection_budget.wait_for_headroom().await;
            self.global_budget.wait_for_headroom().await;
        })
        .await
    }

    /// 等 `future` 完成；连接先一步中止就放弃它。
    ///
    /// 读取任务可能无限期停留的等待都要经过这里，否则写出侧判定连接失效之后，它会
    /// 一直占着连接名额和 fd。
    pub async fn unless_aborted<F: Future>(&self, future: F) -> Result<F::Output, Aborted> {
        let mut future = pin!(future);
        poll_fn(|context| {
            {
                let mut shared = self.shared.borrow_mut();
                if shared.phase == Phase::Aborted {
                    return Poll::Ready(Err(Aborted));
                }
                shared.reader = Some(context.waker().clone());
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

    /// `bytes` 已真正写出：推进发送进度，释放两层额度。
    pub fn confirm_sent(&self, bytes: usize) {
        {
            let mut shared = self.shared.borrow_mut();
            // 中止时已经连同这些字节一起归还了额度。
            if shared.phase == Phase::Aborted {
                return;
            }
            // 发完时切出的是不引用原分配的空值，`pending` 因此能收回那块内存。
            shared.unsent = shared.unsent.slice(bytes..);
        }
        self.release(bytes);
    }

    /// 读取任务收尾：写出任务冲干剩余字节后退出。
    pub fn finish_reading(&self) {
        let writer = {
            let mut shared = self.shared.borrow_mut();
            if shared.phase == Phase::Open {
                shared.phase = Phase::Draining;
            }
            shared.writer.take()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    /// 连接已经失效：作废还没写出的字节并归还额度，唤醒两个任务各自退出。
    pub fn abort(&self) {
        let (discarded, wakers) = {
            let mut shared = self.shared.borrow_mut();
            if shared.phase == Phase::Aborted {
                return;
            }
            shared.phase = Phase::Aborted;
            let discarded = std::mem::take(&mut shared.pending).len()
                + std::mem::take(&mut shared.unsent).len();
            (discarded, [shared.writer.take(), shared.reader.take()])
        };
        // 借用之外归还与唤醒：归还会唤醒等额度的其他连接。
        self.release(discarded);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }

    /// 尚未交给写出任务的字节数。
    pub fn buffered_bytes(&self) -> usize {
        self.shared.borrow().pending.len()
    }

    fn release(&self, bytes: usize) {
        self.connection_budget.release(bytes);
        self.global_budget.release(bytes);
    }

    /// 直接取走缓冲，不经过写出任务。仅供测试断言响应字节。
    #[cfg(test)]
    pub(crate) fn drain_for_test(&self) -> Bytes {
        self.shared.borrow_mut().pending.split().freeze()
    }
}

/// [`Outbox::next_to_send`] 的 future。
struct NextToSend<'outbox> {
    outbox: &'outbox Outbox,
}

impl Future for NextToSend<'_> {
    type Output = Option<Bytes>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut shared = self.outbox.shared.borrow_mut();

        if shared.phase == Phase::Aborted {
            return Poll::Ready(None);
        }
        if shared.unsent.is_empty() && !shared.pending.is_empty() {
            // `split` 把已写内容切出去，剩余容量留在 pending 里继续复用；等切出
            // 去的那段发完并释放，`reserve` 还能把原分配收回来。
            shared.unsent = shared.pending.split().freeze();
        }
        if !shared.unsent.is_empty() {
            return Poll::Ready(Some(shared.unsent.clone()));
        }
        if shared.phase == Phase::Draining {
            return Poll::Ready(None);
        }
        shared.writer = Some(context.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::pending;
    use std::rc::Rc;

    use bytes::Bytes;

    use super::{Aborted, Budget, Outbox};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn outbox(connection_limit: usize, global_limit: usize) -> Outbox {
        outbox_sharing(
            connection_limit,
            &Rc::new(Budget::new(global_limit, global_limit / 2)),
        )
    }

    fn outbox_sharing(connection_limit: usize, global: &Rc<Budget>) -> Outbox {
        Outbox::new(
            Rc::new(Budget::new(connection_limit, connection_limit / 2)),
            Rc::clone(global),
        )
    }

    /// 模拟写出任务：把每次取到的分段记下来。
    type SentChunks = Rc<RefCell<Vec<Option<Bytes>>>>;

    /// 启动一个只取一次的写出任务。
    fn spawn_one_take(outbox: &Outbox) -> SentChunks {
        let chunks = SentChunks::default();
        let sink = Rc::clone(&chunks);
        let outbox = outbox.clone();
        spawn(async move {
            let chunk = outbox.next_to_send().await;
            sink.borrow_mut().push(chunk);
        })
        .detach();
        run_ready_tasks();
        chunks
    }

    /// 启动一个等输出空间的读取任务，返回它等到的结果。
    fn spawn_room_wait(outbox: &Outbox) -> Rc<RefCell<Option<Result<(), Aborted>>>> {
        let outcome = Rc::new(RefCell::new(None));
        let sink = Rc::clone(&outcome);
        let reader = outbox.clone();
        spawn(async move {
            let room = reader.wait_for_room().await;
            *sink.borrow_mut() = Some(room);
        })
        .detach();
        run_ready_tasks();
        outcome
    }

    #[test]
    fn a_batch_of_responses_is_taken_as_one_chunk() {
        let outbox = outbox(1024, 4096);
        for _ in 0..3 {
            outbox.write_response(|encoder| encoder.simple_string("OK"));
        }

        let chunks = spawn_one_take(&outbox);
        // 三条响应合并成一次发送，这正是流水线吞吐的来源。
        assert_eq!(
            chunks.borrow()[0].as_deref(),
            Some(&b"+OK\r\n+OK\r\n+OK\r\n"[..])
        );
        assert_eq!(outbox.buffered_bytes(), 0);
    }

    #[test]
    fn the_writer_waits_until_a_response_arrives() {
        let outbox = outbox(1024, 4096);
        let chunks = spawn_one_take(&outbox);
        assert!(chunks.borrow().is_empty(), "没有数据时应当等待");

        outbox.write_response(|encoder| encoder.integer(7));
        run_ready_tasks();
        assert_eq!(chunks.borrow()[0].as_deref(), Some(&b":7\r\n"[..]));
    }

    #[test]
    fn a_short_write_resends_only_the_remainder() {
        let outbox = outbox(1024, 4096);
        outbox.write_response(|encoder| encoder.simple_string("OK"));
        let first = spawn_one_take(&outbox);
        assert_eq!(first.borrow()[0].as_deref(), Some(&b"+OK\r\n"[..]));

        outbox.confirm_sent(2);
        outbox.write_response(|encoder| encoder.integer(7));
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
        outbox.write_response(|encoder| encoder.simple_string("OK"));
        outbox.finish_reading();

        let chunks = SentChunks::default();
        let sink = Rc::clone(&chunks);
        let writer = outbox.clone();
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
        outbox.write_response(|encoder| encoder.bulk_string(b"hello"));

        let written = b"$5\r\nhello\r\n".len();
        assert_eq!(outbox.buffered_bytes(), written);

        // 取走之后缓冲空了，但额度仍然占着——内核还没写完。
        let chunks = spawn_one_take(&outbox);
        assert_eq!(outbox.buffered_bytes(), 0);
        assert_eq!(
            outbox.connection_budget.used(),
            written,
            "在飞字节必须继续计入额度，否则读取任务会在内核消化前又灌一批"
        );

        outbox.confirm_sent(chunks.borrow()[0].as_ref().unwrap().len());
        assert_eq!(outbox.connection_budget.used(), 0);
        assert_eq!(outbox.global_budget.used(), 0);
    }

    #[test]
    fn saturating_either_layer_makes_the_reader_wait() {
        let connection_saturated = outbox(8, 4096);
        connection_saturated.write_response(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(connection_saturated.is_saturated(), "单连接额度用满");

        let globally_saturated = outbox(4096, 8);
        globally_saturated.write_response(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(globally_saturated.is_saturated(), "全局额度用满");
    }

    #[test]
    fn a_saturated_reader_resumes_once_the_writer_confirms() {
        let outbox = outbox(16, 4096);
        outbox.write_response(|encoder| encoder.bulk_string(b"0123456789"));
        assert!(outbox.is_saturated());

        let room = spawn_room_wait(&outbox);
        assert!(room.borrow().is_none(), "额度用满时读取任务必须停下");

        let chunks = spawn_one_take(&outbox);
        outbox.confirm_sent(chunks.borrow()[0].as_ref().unwrap().len());
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Ok(())));
    }

    #[test]
    fn a_reader_queues_behind_one_already_waiting_for_the_global_budget() {
        let global = Rc::new(Budget::new(16, 8));
        let neighbour = outbox_sharing(1024, &global);
        neighbour.write_response(|encoder| encoder.bulk_string(b"0123456789"));
        let in_flight = spawn_one_take(&neighbour);

        let first = spawn_room_wait(&outbox_sharing(1024, &global));
        assert!(first.borrow().is_none());

        // 部分写出：全局水位落在两道阈值之间，没用满，但仍有人在排队。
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
    fn aborting_returns_every_unsent_byte_to_both_budgets() {
        let global = Rc::new(Budget::new(4096, 2048));
        let outbox = outbox_sharing(1024, &global);
        outbox.write_response(|encoder| encoder.bulk_string(b"in flight"));
        let in_flight = spawn_one_take(&outbox);
        outbox.write_response(|encoder| encoder.bulk_string(b"pending"));

        outbox.abort();
        assert_eq!(outbox.connection_budget.used(), 0);
        assert_eq!(
            global.used(),
            0,
            "作废字节的额度不归还，全局额度就随每个失效连接永久缩水"
        );

        // 在飞的那次 send 晚于中止完成，不能再归还一次。
        outbox.confirm_sent(in_flight.borrow()[0].as_ref().unwrap().len());
        assert_eq!(global.used(), 0);

        outbox.write_response(|encoder| encoder.simple_string("OK"));
        assert_eq!(outbox.buffered_bytes(), 0, "中止之后的响应无处可去");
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
        loaded.write_response(|encoder| encoder.simple_string("OK"));
        loaded.abort();
        assert_eq!(
            *spawn_one_take(&loaded).borrow(),
            [None],
            "中止之后剩余字节作废，不再写出"
        );
    }

    #[test]
    fn aborting_releases_a_reader_stuck_behind_the_global_budget() {
        // 全局额度被别的连接占满：只归还本连接的额度唤不醒它。
        let global = Rc::new(Budget::new(16, 8));
        let neighbour = outbox_sharing(1024, &global);
        neighbour.write_response(|encoder| encoder.bulk_string(b"0123456789"));

        let outbox = outbox_sharing(1024, &global);
        let room = spawn_room_wait(&outbox);
        assert!(room.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*room.borrow(), Some(Err(Aborted)));
    }

    #[test]
    fn aborting_abandons_whatever_the_reader_waits_for() {
        let outbox = outbox(1024, 4096);
        let outcome = Rc::new(RefCell::new(None));
        let sink = Rc::clone(&outcome);
        let reader = outbox.clone();
        spawn(async move {
            let waited = reader.unless_aborted(pending::<()>()).await;
            *sink.borrow_mut() = Some(waited);
        })
        .detach();
        run_ready_tasks();
        assert!(outcome.borrow().is_none());

        outbox.abort();
        run_ready_tasks();
        assert_eq!(*outcome.borrow(), Some(Err(Aborted)));
    }
}
