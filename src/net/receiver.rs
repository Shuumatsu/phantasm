use std::io;

use io_uring::opcode;

use super::{TcpStream, file_descriptor};
use crate::runtime::uring::{self, MultiShot, ProvidedBuffer, ResultKind};

/// 多发接收因待取 buffer 达到阈值被取消、池耗尽（`ENOBUFS`）或被内核结束后，下次接收时
/// 经过池的水位闸门重新提交。停下期间的数据留在 socket 缓冲里，调用方看到的字节流连续。
pub struct Receiver<'stream> {
    stream: &'stream TcpStream,
    unclaimed_buffer_threshold: usize,
    operation: Option<MultiShot>,
}

impl<'stream> Receiver<'stream> {
    pub(super) fn new(stream: &'stream TcpStream, unclaimed_buffer_threshold: usize) -> Self {
        Self {
            stream,
            unclaimed_buffer_threshold,
            operation: None,
        }
    }

    /// `Ok(None)` 表示对端已关闭写方向。取消安全：drop 未完成的 future 不丢数据。
    pub async fn receive(&mut self) -> io::Result<Option<ProvidedBuffer>> {
        loop {
            let operation = match self.operation {
                Some(ref mut operation) => operation,
                None => {
                    uring::wait_for_provided_buffers().await;
                    self.operation
                        .insert(arm(self.stream, self.unclaimed_buffer_threshold))
                }
            };
            let Some(event) = operation.next_event().await else {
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
                    // 阈值触发的取消，下一轮重新提交。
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

fn arm(stream: &TcpStream, unclaimed_buffer_threshold: usize) -> MultiShot {
    let socket = stream.lease();
    let entry =
        opcode::RecvMulti::new(file_descriptor(&socket), uring::PROVIDED_BUFFER_GROUP).build();
    // SAFETY: 数据只落进 provided buffer 池，不引用用户内存；fd 由随操作保留的租约
    // 保持打开；非负结果是字节数。
    unsafe {
        uring::start_multi_shot(
            entry,
            ResultKind::ByteCount,
            unclaimed_buffer_threshold,
            socket,
        )
    }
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
    use crate::runtime::uring::{provided_buffers_in_use, tracked_operation_count};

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
            if tracked_operation_count() == 0 {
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
                assert_eq!(tracked_operation_count(), 0, "闸门关闭时首次接收也应等待");
                drop(held.pop());
                assert!(poll(receiving.as_mut()).is_pending());
                assert_eq!(tracked_operation_count(), 1, "达到低水位后才提交接收");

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
                assert_eq!(tracked_operation_count(), 0, "取消等待不能跳过闸门");

                drop(held.pop());
                drop(held.pop());
                assert!(poll(retried.as_mut()).is_pending());
                assert_eq!(tracked_operation_count(), 0, "重试者不能抢在队首之前提交");
                assert!(poll(first.as_mut()).is_pending());
                assert_eq!(tracked_operation_count(), 1);
                assert!(poll(retried.as_mut()).is_pending());
                assert_eq!(tracked_operation_count(), 2);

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
                assert_eq!(tracked_operation_count(), 0, "背压取消后的重提也要等低水位");
                drop(held.pop());
                assert!(poll(next.as_mut()).is_pending());
                assert_eq!(tracked_operation_count(), 1);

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
