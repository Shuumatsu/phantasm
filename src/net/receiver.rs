use std::io;
use std::rc::Rc;

use io_uring::opcode;
use socket2::Socket;

use super::file_descriptor;
use crate::runtime::uring::{
    self, Arm, MultiShot, ProvidedBufferLease, RearmingMultiShot, ResultKind,
};

/// 待取的 buffer 到达 `unclaimed_buffer_threshold` 块时触发多发接收的停止，停下对调用方透明，
/// 占用的界见 `runtime::uring::multi_shot` 的模块文档。
pub(crate) struct Receiver {
    receives: RearmingMultiShot<Receive>,
}

impl Receiver {
    pub(super) fn new(socket: Rc<Socket>, unclaimed_buffer_threshold: usize) -> Self {
        Self {
            receives: RearmingMultiShot::new(Receive {
                socket,
                unclaimed_buffer_threshold,
            }),
        }
    }

    /// `Ok(None)` 表示对端已关闭写方向。取消安全：drop 未完成的 future 不丢数据。
    pub(crate) async fn receive(&mut self) -> io::Result<Option<ProvidedBufferLease>> {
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
struct Receive {
    socket: Rc<Socket>,
    unclaimed_buffer_threshold: usize,
}

impl Arm for Receive {
    async fn arm(&self) -> MultiShot {
        uring::wait_for_provided_buffer_admission().await;
        let entry =
            opcode::RecvMulti::new(file_descriptor(&self.socket), uring::PROVIDED_BUFFER_GROUP)
                .build();
        // SAFETY: 数据只落进 provided buffer 池，不引用用户内存；fd 由随操作保留的租约
        // 保持打开；非负结果是字节数。
        unsafe {
            uring::start_multi_shot(
                entry,
                ResultKind::ByteCount,
                self.unclaimed_buffer_threshold,
                Rc::clone(&self.socket),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    use socket2::{Domain, Socket, Type};

    use super::{ProvidedBufferLease, Receiver};
    use crate::runtime::EventLoop;
    use crate::runtime::testing::spin_until;
    use crate::runtime::uring::{
        IoUringConfig, leased_provided_buffer_count, tracked_operation_count,
    };

    /// 一对相连的 socket：测试经前者发送，后者上的接收端接收。
    fn pair(unclaimed_buffer_threshold: usize) -> (Socket, Receiver) {
        let (peer, socket) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
        let receiver = Receiver::new(Rc::new(socket), unclaimed_buffer_threshold);
        (peer, receiver)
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

    async fn hold_buffers(receiver: &mut Receiver, count: usize) -> Vec<ProvidedBufferLease> {
        let mut held = Vec::new();
        for _ in 0..count {
            held.push(receiver.receive().await.unwrap().unwrap());
        }
        spin_until(|| tracked_operation_count() == 0).await;
        held
    }

    #[test]
    fn a_first_submission_waits_for_the_pool_low_watermark() {
        event_loop()
            .block_on(async {
                let (peer, mut source) = pair(usize::MAX);
                assert_eq!(peer.send(&[0; 17]).unwrap(), 17);
                let mut held = hold_buffers(&mut source, 16).await;
                drop(held.pop());
                assert_eq!(leased_provided_buffer_count(), 15);

                let (_new_peer, mut newcomer) = pair(usize::MAX);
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
                spin_until(|| tracked_operation_count() == 0).await;
                assert_eq!(leased_provided_buffer_count(), 0);
            })
            .unwrap();
    }

    #[test]
    fn a_backpressure_cancelled_receive_drains_before_waiting_to_resubmit() {
        event_loop()
            .block_on(async {
                let (peer, mut receiver) = pair(1);
                let mut initial = Box::pin(receiver.receive());
                assert!(poll(initial.as_mut()).is_pending());
                drop(initial);
                assert_eq!(peer.send(&[1]).unwrap(), 1);
                spin_until(|| tracked_operation_count() == 0).await;
                assert_eq!(leased_provided_buffer_count(), 1);

                let (source_peer, mut source) = pair(usize::MAX);
                assert_eq!(source_peer.send(&[0; 16]).unwrap(), 16);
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
                spin_until(|| tracked_operation_count() == 0).await;
                assert_eq!(leased_provided_buffer_count(), 0);
            })
            .unwrap();
    }
}
