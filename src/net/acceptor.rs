use std::io;
use std::rc::Rc;

use io_uring::opcode;
use socket2::Socket;

use super::{TcpStream, file_descriptor};
use crate::runtime::uring::{self, Arm, MultiShot, RearmingMultiShot, ResultKind};

/// 待取的连接到达 `unclaimed_connection_threshold` 条时触发多发 accept 的停止，停下对调用方透明，
/// 占用的界见 `runtime::uring::multi_shot` 的模块文档。
pub(crate) struct Acceptor {
    accepts: RearmingMultiShot<Accept>,
}

impl Acceptor {
    pub(super) fn new(socket: Rc<Socket>, unclaimed_connection_threshold: usize) -> Self {
        Self {
            accepts: RearmingMultiShot::new(Accept {
                socket,
                unclaimed_connection_threshold,
            }),
        }
    }

    pub(crate) async fn accept(&mut self) -> io::Result<TcpStream> {
        let event = self.accepts.next_event().await?;
        event
            .file_descriptor
            .map(TcpStream::from_accepted)
            .ok_or_else(|| io::Error::other("成功的 accept 完成事件没有带回 fd"))
    }
}

/// 监听 socket 上的多发 accept。
struct Accept {
    socket: Rc<Socket>,
    unclaimed_connection_threshold: usize,
}

impl Arm for Accept {
    async fn arm(&self) -> MultiShot {
        let entry = opcode::AcceptMulti::new(file_descriptor(&self.socket)).build();
        // SAFETY: 不带地址输出参数，不引用用户内存；fd 由随操作保留的租约保持打开；
        // 非负结果是内核刚装入的 fd。
        unsafe {
            uring::start_multi_shot(
                entry,
                ResultKind::FileDescriptor,
                self.unclaimed_connection_threshold,
                Rc::clone(&self.socket),
            )
        }
    }
}
