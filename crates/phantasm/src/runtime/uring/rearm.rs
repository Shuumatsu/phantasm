//! 停下之后自动重新提交的多发操作，接收与 accept 共用：调用方只提供提交步骤，并解读成功的事件
//! （接收的 buffer 与 EOF、accept 的 fd）。
//!
//! 多发操作会停下：收割时未取事件到达阈值，reactor 请求取消，终止事件是 `ECANCELED`；多发接收取不到
//! provided buffer 时以 `ENOBUFS` 结束；内核也可能自行结束它，最后一个事件不带
//! `IORING_CQE_F_MORE`。停下对调用方透明：数据留在 socket 缓冲、连接留在 backlog，已交付的事件
//! 取尽之后重新提交，调用方看到的事件流连续。重新提交只发生在取尽之后，所以消费者不取事件时操作
//! 保持停下。别的错误交给调用方，以错误结束的操作同样在下次取事件时重新提交。
//!
//! 消费者放弃时请求的取消不再把事件交给它，所以消费者看到的 `ECANCELED` 只来自阈值。

use std::io;

use super::multi_shot::{MultiShot, MultiShotEvent};

/// 提交一个新的多发操作，可以先等提交的时机。
pub(crate) trait Arm {
    async fn arm(&self) -> MultiShot;
}

/// 一个多发操作的事件流，停下之后由 `A` 重新提交。
pub(crate) struct RearmingMultiShot<A> {
    arm: A,
    /// 停下的操作在事件取尽时放下，下次取事件时重新提交。
    operation: Option<MultiShot>,
}

impl<A: Arm> RearmingMultiShot<A> {
    /// 第一次取事件时才提交。
    pub(crate) fn new(arm: A) -> Self {
        Self {
            arm,
            operation: None,
        }
    }

    /// 下一个成功的事件。取消安全：drop 未完成的 future 不丢事件。
    pub(crate) async fn next_event(&mut self) -> io::Result<MultiShotEvent> {
        loop {
            let operation = match self.operation {
                Some(ref mut operation) => operation,
                None => self.operation.insert(self.arm.arm().await),
            };
            let Some(event) = operation.next_event().await else {
                self.operation = None;
                continue;
            };
            match event.completion.to_result() {
                Ok(_) => return Ok(event),
                Err(error) if is_stop(&error) => {
                    tracing::debug!(%error, "多发操作停下，重新提交");
                }
                Err(error) => return Err(error),
            }
        }
    }
}

/// 停下的操作的终止事件。
fn is_stop(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ECANCELED | libc::ENOBUFS))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::os::fd::AsRawFd;
    use std::rc::Rc;

    use io_uring::{opcode, types};
    use rstest::rstest;
    use socket2::{Domain, Socket, Type};

    use super::{Arm, RearmingMultiShot};
    use crate::runtime::EventLoop;
    use crate::runtime::testing::spin_until;
    use crate::runtime::uring::{
        IoUringConfig, MultiShot, PROVIDED_BUFFER_GROUP, ResultKind, leased_provided_buffer_count,
        start_multi_shot, tracked_operation_count,
    };

    /// 一个 socket 上的多发接收或 accept，记下提交的次数。
    struct Counted {
        socket: Rc<Socket>,
        result_kind: ResultKind,
        unclaimed_event_threshold: usize,
        arms: Cell<usize>,
    }

    impl Counted {
        fn new(socket: Socket, result_kind: ResultKind, unclaimed_event_threshold: usize) -> Self {
            Self {
                socket: Rc::new(socket),
                result_kind,
                unclaimed_event_threshold,
                arms: Cell::new(0),
            }
        }
    }

    impl Arm for Counted {
        async fn arm(&self) -> MultiShot {
            self.arms.set(self.arms.get() + 1);
            let socket = types::Fd(self.socket.as_raw_fd());
            let entry = match self.result_kind {
                ResultKind::ByteCount => {
                    opcode::RecvMulti::new(socket, PROVIDED_BUFFER_GROUP).build()
                }
                ResultKind::FileDescriptor => opcode::AcceptMulti::new(socket).build(),
            };
            // SAFETY: 两种操作都不引用用户内存，数据只落进 provided buffer 池；fd 由随操作保留的
            // 租约保持打开；接收的非负结果是字节数，accept 的是内核刚装入的 fd。
            unsafe {
                start_multi_shot(
                    entry,
                    self.result_kind,
                    self.unclaimed_event_threshold,
                    Rc::clone(&self.socket),
                )
            }
        }
    }

    async fn next_byte(receiving: &mut RearmingMultiShot<Counted>) -> u8 {
        let event = receiving.next_event().await.unwrap();
        let buffer = event.buffer.expect("带数据的接收事件带着 buffer");
        assert_eq!(buffer.len(), 1);
        buffer[0]
    }

    #[rstest]
    #[case::unclaimed_threshold(16, 2)]
    #[case::exhausted_pool(2, usize::MAX)]
    fn a_stop_is_not_surfaced_and_rearming_waits_for_the_drain(
        #[case] buffer_count: u16,
        #[case] unclaimed_event_threshold: usize,
    ) {
        let mut event_loop = EventLoop::new(&IoUringConfig {
            provided_buffer_count: buffer_count,
            provided_buffer_size: 1,
            ..IoUringConfig::default()
        })
        .unwrap();
        event_loop
            .block_on(async move {
                let (local, peer) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
                let mut receiving = RearmingMultiShot::new(Counted::new(
                    local,
                    ResultKind::ByteCount,
                    unclaimed_event_threshold,
                ));
                // 一块 buffer 一字节：第二个事件触发取消，或者第三个字节取不到 buffer。
                assert_eq!(peer.send(&[1, 2, 3]).unwrap(), 3);
                let mut received = vec![next_byte(&mut receiving).await];
                spin_until(|| tracked_operation_count() == 0).await;

                for _ in 0..leased_provided_buffer_count() {
                    received.push(next_byte(&mut receiving).await);
                    assert_eq!(
                        receiving.arm.arms.get(),
                        1,
                        "停下之前交付的事件取尽之后才重新提交"
                    );
                }
                assert_eq!(peer.send(&[4]).unwrap(), 1);
                while received.len() < 4 {
                    received.push(next_byte(&mut receiving).await);
                }
                assert_eq!(received, [1, 2, 3, 4], "停下对调用方透明，字节流连续");
                assert_eq!(receiving.arm.arms.get(), 2, "取尽之后重新提交一次");
                if buffer_count == 2 {
                    assert!(
                        crate::runtime::uring::snapshot().provided_buffers_enobufs_total >= 1,
                        "池耗尽停下时应当计入 ENOBUFS"
                    );
                }
            })
            .unwrap();
        assert!(event_loop.snapshot().rounds >= 1);
    }

    #[test]
    fn other_errors_reach_the_caller_and_an_ended_operation_is_rearmed() {
        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        event_loop
            .block_on(async {
                // 不在监听的 socket：每次 accept 都以 `EINVAL` 结束。
                let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
                let mut accepting =
                    RearmingMultiShot::new(Counted::new(socket, ResultKind::FileDescriptor, 1));
                for arms in 1..=2 {
                    let error = accepting
                        .next_event()
                        .await
                        .expect_err("不在监听的 socket 接受不了连接");
                    assert_eq!(error.raw_os_error(), Some(libc::EINVAL));
                    assert_eq!(
                        accepting.arm.arms.get(),
                        arms,
                        "以错误结束的操作在下次取事件时重新提交"
                    );
                }
            })
            .unwrap();
    }
}
