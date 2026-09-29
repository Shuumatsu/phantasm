use std::io;
use std::rc::Rc;

use io_uring::opcode;
use socket2::Socket;

use super::{TcpStream, file_descriptor};
use crate::runtime::uring::{self, MultiShot, ResultKind};

/// 多发 accept 因待取连接达到阈值被取消、出错或被内核结束后，下次接受时重新提交；
/// 停下期间到达的连接留在内核 backlog 里。内核每轮把 backlog 一次取完，所以待取连接
/// 可能越过阈值，越过的部分大致以一个 backlog 为限。
pub struct Acceptor {
    socket: Rc<Socket>,
    unclaimed_connection_threshold: usize,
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

    pub async fn accept(&mut self) -> io::Result<TcpStream> {
        loop {
            let operation = self
                .operation
                .get_or_insert_with(|| arm(&self.socket, self.unclaimed_connection_threshold));
            let Some(event) = operation.next_event().await else {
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
                    // 阈值触发的取消，下一轮重新提交。
                    Some(libc::ECANCELED) => {}
                    _ => return Err(error),
                },
            }
        }
    }
}

fn arm(socket: &Rc<Socket>, unclaimed_connection_threshold: usize) -> MultiShot {
    let entry = opcode::AcceptMulti::new(file_descriptor(socket)).build();
    // SAFETY: 不带地址输出参数，不引用用户内存；fd 由随操作保留的租约保持打开；
    // 非负结果是内核刚装入的 fd。
    unsafe {
        uring::start_multi_shot(
            entry,
            ResultKind::FileDescriptor,
            unclaimed_connection_threshold,
            Rc::clone(socket),
        )
    }
}
