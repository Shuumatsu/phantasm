use std::io;

use io_uring::opcode;

use super::{TcpStream, file_descriptor};
use crate::runtime::uring::{
    self, Arm, MultiShot, ProvidedBufferLease, RearmingMultiShot, ResultKind,
};

/// 多发接收停下之后（待取 buffer 到达阈值被取消、池耗尽或被内核结束），取尽已收到的 buffer 才经
/// 池的放行闸门重新提交；停下期间的数据留在 socket 缓冲里，调用方看到的字节流连续。阈值只触发
/// 停止：取消生效之前内核可能又成批交出 buffer，一条连接的占用以阈值加内核的一批为界，最坏是
/// 整个池。
pub struct Receiver<'stream> {
    receives: RearmingMultiShot<Receive<'stream>>,
}

impl<'stream> Receiver<'stream> {
    pub(super) fn new(stream: &'stream TcpStream, unclaimed_buffer_threshold: usize) -> Self {
        Self {
            receives: RearmingMultiShot::new(Receive {
                stream,
                unclaimed_buffer_threshold,
            }),
        }
    }

    /// `Ok(None)` 表示对端已关闭写方向。取消安全：drop 未完成的 future 不丢数据。
    pub async fn receive(&mut self) -> io::Result<Option<ProvidedBufferLease>> {
        let event = self.receives.next_event().await?;
        if event.completion.result == 0 {
            return Ok(None);
        }
        event
            .buffer
            .map(Some)
            .ok_or_else(|| io::Error::other("带数据的接收完成事件没有带回 provided buffer"))
    }
}

/// 一条流上的多发接收，提交之前先等 provided buffer 池放行。
struct Receive<'stream> {
    stream: &'stream TcpStream,
    unclaimed_buffer_threshold: usize,
}

impl Arm for Receive<'_> {
    async fn arm(&self) -> MultiShot {
        uring::wait_for_provided_buffer_admission().await;
        let socket = self.stream.lease();
        let entry =
            opcode::RecvMulti::new(file_descriptor(&socket), uring::PROVIDED_BUFFER_GROUP).build();
        // SAFETY: 数据只落进 provided buffer 池，不引用用户内存；fd 由随操作保留的租约
        // 保持打开；非负结果是字节数。
        unsafe {
            uring::start_multi_shot(
                entry,
                ResultKind::ByteCount,
                self.unclaimed_buffer_threshold,
                socket,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use socket2::{Domain, Socket, Type};

    use super::{ProvidedBufferLease, Receiver, TcpStream};
    use crate::runtime::EventLoop;
    use crate::runtime::executor::yield_now;
    use crate::runtime::uring::{
        IoUringConfig, leased_provided_buffer_count, tracked_operation_count,
    };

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

    async fn hold_buffers(receiver: &mut Receiver<'_>, count: usize) -> Vec<ProvidedBufferLease> {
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
                assert_eq!(leased_provided_buffer_count(), 15);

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
                assert_eq!(leased_provided_buffer_count(), 0);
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
                assert_eq!(leased_provided_buffer_count(), 1);

                let (source_peer, source_stream) = pair();
                assert_eq!(source_peer.send(&[0; 16]).unwrap(), 16);
                let mut source = source_stream.receiver(usize::MAX);
                let mut held = hold_buffers(&mut source, 15).await;
                assert_eq!(leased_provided_buffer_count(), 16);
                let received = receiver.receive().await.unwrap().unwrap();
                assert_eq!(&*received, &[1], "已收到的事件不受提交闸门阻挡");
                drop(received);
                assert_eq!(leased_provided_buffer_count(), 15);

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
                assert_eq!(leased_provided_buffer_count(), 0);
            })
            .unwrap();
    }
}
