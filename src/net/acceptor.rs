//! 监听套接字的接受端。

use std::io;
use std::rc::Rc;

use io_uring::opcode;
use socket2::Socket;

use super::{TcpStream, file_descriptor};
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
pub struct Acceptor {
    /// 监听 socket。每次提交把一份租约交给操作。
    socket: Rc<Socket>,
    /// 待取连接的阈值。待取连接已经占着 fd，只是还没交给调用方。
    unclaimed_connection_threshold: usize,
    /// `None` 表示下次接受前要（重新）提交。
    operation: Option<MultiShot>,
}

impl Acceptor {
    pub(super) fn new(socket: Rc<Socket>, unclaimed_connection_threshold: usize) -> Self {
        Self {
            socket,
            unclaimed_connection_threshold,
            operation: None,
        }
    }

    /// 取下一条连接。
    pub async fn accept(&mut self) -> io::Result<TcpStream> {
        loop {
            let operation = self
                .operation
                .get_or_insert_with(|| arm(&self.socket, self.unclaimed_connection_threshold));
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

fn arm(socket: &Rc<Socket>, unclaimed_connection_threshold: usize) -> MultiShot {
    let entry = opcode::AcceptMulti::new(file_descriptor(socket)).build();
    // SAFETY: 多发 accept 不带地址输出参数，不引用调用方内存；fd 由随操作保留的租约
    // 保持打开；非负结果是内核刚装入的 fd。
    unsafe {
        uring::start_multi_shot(
            entry,
            ResultKind::FileDescriptor,
            unclaimed_connection_threshold,
            Rc::clone(socket),
        )
    }
}
