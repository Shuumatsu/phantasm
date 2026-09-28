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
/// * 池耗尽（`ENOBUFS`）；
/// * 内核主动结束（例如完成队列溢出）。
///
/// 每次提交接收前都经过池的水位闸门，按 FIFO 等待；已收到的事件照常取出。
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
            let operation = match self.operation {
                Some(ref mut operation) => operation,
                None => {
                    uring::wait_for_provided_buffers().await;
                    self.operation
                        .insert(arm(self.stream, self.pending_buffer_limit))
                }
            };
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

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use socket2::{Domain, Socket, Type};

    use super::{ProvidedBuffer, Receiver, TcpStream};
    use crate::config::IoUringConfig;
    use crate::runtime::EventLoop;
    use crate::runtime::executor::yield_now;
    use crate::runtime::uring::{provided_buffers_in_use, registered_operation_count};

    fn pair() -> (Socket, TcpStream) {
        let (peer, socket) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
        (peer, TcpStream::from_accepted(socket.into()))
    }

    fn event_loop() -> EventLoop {
        EventLoop::new(&IoUringConfig {
            provided_buffer_count: 16,
            provided_buffer_size: 1,
            ..IoUringConfig::default()
        })
        .unwrap()
    }

    fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    async fn wait_until_idle() {
        for _ in 0..10_000 {
            if registered_operation_count() == 0 {
                return;
            }
            yield_now().await;
        }
        panic!("多发接收应当结束");
    }

    async fn hold_buffers(receiver: &mut Receiver<'_>, count: usize) -> Vec<ProvidedBuffer> {
        let mut held = Vec::new();
        for _ in 0..count {
            held.push(receiver.receive().await.unwrap().unwrap());
        }
        wait_until_idle().await;
        held
    }

    #[test]
    fn a_first_submission_waits_for_the_pool_low_watermark() {
        event_loop()
            .block_on(async {
                let (peer, stream) = pair();
                assert_eq!(peer.send(&[0; 17]).unwrap(), 17);
                let mut source = stream.receiver(usize::MAX);
                let mut held = hold_buffers(&mut source, 16).await;
                drop(held.pop());
                assert_eq!(provided_buffers_in_use(), 15);

                let (_new_peer, new_stream) = pair();
                let mut newcomer = new_stream.receiver(usize::MAX);
                let mut receiving = Box::pin(newcomer.receive());
                assert!(poll(receiving.as_mut()).is_pending());
                assert_eq!(
                    registered_operation_count(),
                    0,
                    "闸门关闭时首次接收也应等待"
                );
                drop(held.pop());
                assert!(poll(receiving.as_mut()).is_pending());
                assert_eq!(registered_operation_count(), 1, "达到低水位后才提交接收");

                drop(receiving);
                drop(newcomer);
                drop(source);
                drop(held);
                wait_until_idle().await;
                assert_eq!(provided_buffers_in_use(), 0);
            })
            .unwrap();
    }

    #[test]
    fn cancelling_a_pool_wait_requeues_behind_the_surviving_waiter() {
        event_loop()
            .block_on(async {
                let (peer, stream) = pair();
                assert_eq!(peer.send(&[0; 17]).unwrap(), 17);
                let mut source = stream.receiver(usize::MAX);
                let mut held = hold_buffers(&mut source, 16).await;

                let (_older_peer, older_stream) = pair();
                let mut older = older_stream.receiver(usize::MAX);
                let mut first = Box::pin(older.receive());
                assert!(poll(first.as_mut()).is_pending());
                let mut cancelled = Box::pin(source.receive());
                assert!(poll(cancelled.as_mut()).is_pending());
                drop(cancelled);
                let mut retried = Box::pin(source.receive());
                assert!(poll(retried.as_mut()).is_pending());
                assert_eq!(registered_operation_count(), 0, "取消等待不能跳过闸门");

                drop(held.pop());
                drop(held.pop());
                assert!(poll(retried.as_mut()).is_pending());
                assert_eq!(
                    registered_operation_count(),
                    0,
                    "重试者不能抢在队首之前提交"
                );
                assert!(poll(first.as_mut()).is_pending());
                assert_eq!(registered_operation_count(), 1);
                assert!(poll(retried.as_mut()).is_pending());
                assert_eq!(registered_operation_count(), 2);

                drop(first);
                drop(retried);
                drop(older);
                drop(source);
                drop(held);
                wait_until_idle().await;
                assert_eq!(provided_buffers_in_use(), 0);
            })
            .unwrap();
    }

    #[test]
    fn a_backpressure_cancelled_receive_drains_before_waiting_to_resubmit() {
        event_loop()
            .block_on(async {
                let (peer, stream) = pair();
                let mut receiver = stream.receiver(1);
                let mut initial = Box::pin(receiver.receive());
                assert!(poll(initial.as_mut()).is_pending());
                drop(initial);
                assert_eq!(peer.send(&[1]).unwrap(), 1);
                wait_until_idle().await;
                assert_eq!(provided_buffers_in_use(), 1);

                let (source_peer, source_stream) = pair();
                assert_eq!(source_peer.send(&[0; 16]).unwrap(), 16);
                let mut source = source_stream.receiver(usize::MAX);
                let mut held = hold_buffers(&mut source, 15).await;
                assert_eq!(provided_buffers_in_use(), 16);
                let received = receiver.receive().await.unwrap().unwrap();
                assert_eq!(&*received, &[1], "已收到的事件不受提交闸门阻挡");
                drop(received);
                assert_eq!(provided_buffers_in_use(), 15);

                let mut next = Box::pin(receiver.receive());
                assert!(poll(next.as_mut()).is_pending());
                assert_eq!(
                    registered_operation_count(),
                    0,
                    "背压取消后的重提也要等低水位"
                );
                drop(held.pop());
                assert!(poll(next.as_mut()).is_pending());
                assert_eq!(registered_operation_count(), 1);

                drop(next);
                drop(receiver);
                drop(source);
                drop(held);
                wait_until_idle().await;
                assert_eq!(provided_buffers_in_use(), 0);
            })
            .unwrap();
    }
}
