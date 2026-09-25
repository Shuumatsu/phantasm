//! 连接的接收端。

use std::io;

use io_uring::opcode;

use super::TcpStream;
use crate::runtime::uring::{self, MultiShot, ProvidedBuffer, ResultKind};

/// 一条连接的接收端。
///
/// 一次提交持续接收：数据到达时内核从共享的 provided buffer 池里取一块写入，
/// 每块交出一份 [`ProvidedBuffer`] 租约。底层多发操作会因三种原因停下，这里都
/// 自动恢复，调用方只看到一条连续的字节流：
///
/// * 待取 buffer 达到上限（读取任务暂停期间数据仍在到达），reactor 取消了操作；
/// * 池耗尽（`ENOBUFS`），等池里攒回 buffer 再恢复，与其他连接按 FIFO 排队；
/// * 内核主动结束（例如完成队列溢出）。
///
/// 停下期间没取走的数据留在 socket 缓冲里，不会丢失或乱序。
pub struct Receiver<'stream> {
    stream: &'stream TcpStream,
    /// 待取 buffer 的上限，即这条连接最多占着多少块池内 buffer。
    pending_buffer_limit: usize,
    /// `None` 表示下次接收前要（重新）提交。
    operation: Option<MultiShot>,
}

impl<'stream> Receiver<'stream> {
    pub(super) fn new(stream: &'stream TcpStream, pending_buffer_limit: usize) -> Self {
        Self {
            stream,
            pending_buffer_limit,
            operation: None,
        }
    }

    /// 取下一块数据。`Ok(None)` 表示对端已关闭写方向。
    ///
    /// 取消安全：future 完成之前被 drop 不丢数据，到达的事件留在队列里，下次接收
    /// 照常取出。
    pub async fn receive(&mut self) -> io::Result<Option<ProvidedBuffer>> {
        loop {
            let operation = self
                .operation
                .get_or_insert_with(|| arm(self.stream, self.pending_buffer_limit));
            let Some(event) = operation.next_event().await else {
                // 操作已经结束且事件已经取尽。
                self.operation = None;
                continue;
            };

            match event.completion.to_result() {
                Ok(0) => return Ok(None),
                Ok(_) => {
                    return event.buffer.map(Some).ok_or_else(|| {
                        io::Error::other("带数据的接收完成事件没有带回 provided buffer")
                    });
                }
                Err(error) => match error.raw_os_error() {
                    // 背压取消。之前收到的数据都已取出，操作随即结束。
                    Some(libc::ECANCELED) => {}
                    Some(libc::ENOBUFS) => {
                        tracing::debug!("provided buffer 池耗尽，等待归还");
                        self.operation = None;
                        uring::wait_for_provided_buffers().await;
                    }
                    _ => return Err(error),
                },
            }
        }
    }
}

fn arm(stream: &TcpStream, pending_buffer_limit: usize) -> MultiShot {
    let entry =
        opcode::RecvMulti::new(stream.file_descriptor(), uring::PROVIDED_BUFFER_GROUP).build();
    // SAFETY: 选 buffer 的接收不引用调用方内存，数据只落进 reactor 持有的池；
    // 非负结果是字节数。
    unsafe { uring::submit_multi_shot(entry, ResultKind::ByteCount, pending_buffer_limit) }
}
