//! 监听套接字的接受端。

use std::io;

use io_uring::opcode;

use super::{TcpListener, TcpStream};
use crate::runtime::uring::{self, MultiShot, ResultKind};

/// 一个监听套接字的接受端。
///
/// 一次提交持续接受连接，每条连接交出一个 [`TcpStream`]。底层多发操作会因三种
/// 原因停下，这里都自动恢复：
///
/// * 待取连接达到阈值（调用方暂停取连接期间连接仍在到达），reactor 取消了操作；
/// * accept 出错（例如 fd 耗尽），错误照常返回，下次接受时重新提交；
/// * 内核主动结束（例如完成队列溢出）。
///
/// 停下期间到达的连接留在内核 backlog 里。内核每轮会把 backlog 里已有的连接
/// 一次取完，所以待取连接数可能越过阈值，越过的部分大致以一个 backlog 为限。
pub struct Acceptor<'listener> {
    listener: &'listener TcpListener,
    /// 待取连接的阈值。待取连接已经占着 fd，只是还没交给调用方。
    unclaimed_connection_threshold: usize,
    /// `None` 表示下次接受前要（重新）提交。
    operation: Option<MultiShot>,
}

impl<'listener> Acceptor<'listener> {
    pub(super) fn new(
        listener: &'listener TcpListener,
        unclaimed_connection_threshold: usize,
    ) -> Self {
        Self {
            listener,
            unclaimed_connection_threshold,
            operation: None,
        }
    }

    /// 取下一条连接。
    pub async fn accept(&mut self) -> io::Result<TcpStream> {
        loop {
            let operation = self
                .operation
                .get_or_insert_with(|| arm(self.listener, self.unclaimed_connection_threshold));
            let Some(event) = operation.next_event().await else {
                // 操作已经结束且事件已经取尽。
                self.operation = None;
                continue;
            };

            match event.completion.to_result() {
                Ok(_) => {
                    return event
                        .file_descriptor
                        .map(TcpStream::from_accepted)
                        .ok_or_else(|| io::Error::other("成功的 accept 完成事件没有带回 fd"));
                }
                Err(error) => match error.raw_os_error() {
                    // 背压取消。之前接受的连接都已取出，操作随即结束。
                    Some(libc::ECANCELED) => {}
                    _ => return Err(error),
                },
            }
        }
    }
}

fn arm(listener: &TcpListener, unclaimed_connection_threshold: usize) -> MultiShot {
    let entry = opcode::AcceptMulti::new(listener.file_descriptor()).build();
    // SAFETY: 多发 accept 不带地址输出参数，不引用调用方内存；非负结果是内核
    // 刚装入的 fd。
    unsafe {
        uring::start_multi_shot(
            entry,
            ResultKind::FileDescriptor,
            unclaimed_connection_threshold,
        )
    }
}
