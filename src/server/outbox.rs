//! 单连接的输出缓冲。

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};

use super::backpressure::Budget;
use crate::protocol::ResponseEncoder;

/// 读取任务与写出任务之间的响应缓冲。
///
/// # 为什么记账不在这里
///
/// 待发送字节由 [`ByteBudget`] 计量，因为它要同时覆盖"还在缓冲里"和"已交给内核
/// 但还没写完"两段。只看缓冲长度会在 send 在飞期间低估占用，于是读取任务会在
/// 内核尚未消化上一批时又灌进一批。
///
/// # 批量合并
///
/// 写出任务一次取走全部累积字节，因此一批流水线请求的 N 条响应合并成一次
/// `send`。这是流水线吞吐的主要来源。
#[derive(Clone)]
pub struct Outbox {
    shared: Rc<RefCell<Shared>>,
    connection_budget: Rc<Budget>,
    global_budget: Rc<Budget>,
}

struct Shared {
    pending: BytesMut,
    /// 等待有数据可写的写出任务。每连接只有一个，所以不需要队列。
    writer: Option<Waker>,
    /// 读取任务已经收尾，写出任务冲干剩余数据后退出。
    reader_finished: bool,
}

impl Outbox {
    pub fn new(connection_budget: Rc<Budget>, global_budget: Rc<Budget>) -> Self {
        Self {
            shared: Rc::new(RefCell::new(Shared {
                pending: BytesMut::new(),
                writer: None,
                reader_finished: false,
            })),
            connection_budget,
            global_budget,
        }
    }

    /// 编码一个顶层响应值，计入两层额度，并唤醒写出任务。
    pub fn write_response<R>(&self, encode: impl FnOnce(&mut ResponseEncoder<'_>) -> R) -> R {
        let (result, written, writer) = {
            let mut shared = self.shared.borrow_mut();
            let before = shared.pending.len();
            let result = {
                let mut encoder = ResponseEncoder::new(&mut shared.pending);
                encode(&mut encoder)
            };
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

    /// 两层额度里有任一层用满。
    pub fn is_saturated(&self) -> bool {
        self.connection_budget.is_saturated() || self.global_budget.is_saturated()
    }

    /// 等到两层额度都有空间。
    ///
    /// 读取任务在取下一帧之前调用它——控制点必须在执行之前，因为已经执行过的
    /// 命令必须产出响应。
    pub async fn wait_for_room(&self) {
        while self.is_saturated() {
            self.connection_budget.wait_for_headroom().await;
            self.global_budget.wait_for_headroom().await;
        }
    }

    /// 取走累积的字节准备交给内核。
    ///
    /// 没有数据时等待。返回 `None` 表示读取任务已经收尾且缓冲已冲干，写出任务
    /// 可以退出。
    pub fn take_for_sending(&self) -> impl Future<Output = Option<Bytes>> + '_ {
        PendingBytes { outbox: self }
    }

    /// `bytes` 已真正写出，释放两层额度。
    ///
    /// 短写时按实际写出的字节数分次调用。
    pub fn confirm_sent(&self, bytes: usize) {
        self.connection_budget.release(bytes);
        self.global_budget.release(bytes);
    }

    /// 读取任务收尾：写出任务冲干剩余数据后退出。
    pub fn finish_reading(&self) {
        let writer = {
            let mut shared = self.shared.borrow_mut();
            shared.reader_finished = true;
            shared.writer.take()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    /// 尚未交给内核的字节数。
    pub fn buffered_bytes(&self) -> usize {
        self.shared.borrow().pending.len()
    }

    /// 直接取走缓冲，不经过写出任务。仅供测试断言响应字节。
    #[cfg(test)]
    pub(crate) fn drain_for_test(&self) -> Bytes {
        self.shared.borrow_mut().pending.split().freeze()
    }
}

/// [`Outbox::take_for_sending`] 的 future。
struct PendingBytes<'outbox> {
    outbox: &'outbox Outbox,
}

impl Future for PendingBytes<'_> {
    type Output = Option<Bytes>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut shared = self.outbox.shared.borrow_mut();

        if !shared.pending.is_empty() {
            // `split` 把已写内容切出去，剩余容量留在 pending 里继续复用；等切出
            // 去的那段发完并释放，`reserve` 还能把原分配收回来。
            return Poll::Ready(Some(shared.pending.split().freeze()));
        }
        if shared.reader_finished {
            return Poll::Ready(None);
        }
        shared.writer = Some(context.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use bytes::Bytes;

    use super::{Budget, Outbox};
    use crate::runtime::executor::{run_ready_tasks, spawn};

    fn outbox(connection_limit: usize, global_limit: usize) -> Outbox {
        Outbox::new(
            Rc::new(Budget::new(connection_limit, connection_limit / 2)),
            Rc::new(Budget::new(global_limit, global_limit / 2)),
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
            let chunk = outbox.take_for_sending().await;
            sink.borrow_mut().push(chunk);
        })
        .detach();
        run_ready_tasks();
        chunks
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
    fn the_writer_stops_once_the_reader_finished_and_the_buffer_drained() {
        let outbox = outbox(1024, 4096);
        outbox.write_response(|encoder| encoder.simple_string("OK"));
        outbox.finish_reading();

        let chunks = SentChunks::default();
        let sink = Rc::clone(&chunks);
        let writer = outbox.clone();
        spawn(async move {
            // 一直取到 None，正是写出任务的真实循环形状。
            while let Some(chunk) = writer.take_for_sending().await {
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

        let resumed = Rc::new(RefCell::new(false));
        let flag = Rc::clone(&resumed);
        let reader = outbox.clone();
        spawn(async move {
            reader.wait_for_room().await;
            *flag.borrow_mut() = true;
        })
        .detach();
        run_ready_tasks();
        assert!(!*resumed.borrow(), "额度用满时读取任务必须停下");

        outbox.confirm_sent(outbox.buffered_bytes());
        run_ready_tasks();
        assert!(*resumed.borrow());
    }
}
