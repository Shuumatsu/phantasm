//! # socket 租约
//!
//! SQE 只带 fd 号，内核取走 SQE 时才按号查找文件，而 SQE 可能跨轮留在 SQ 里。在那之前
//! 关闭 fd，号码可能已交给新 socket，SQE 就作用在错误的 socket 上。所以每个操作持有一份
//! `Rc<Socket>` 租约直到最终完成事件被收割，最后一份释放时 fd 才关闭。
//!
//! 这一结论对直接描述符（[`IOSQE_FIXED_FILE`]）不成立：复用槽位前必须确认槽位上没有
//! 在飞操作。
//!
//! [`IOSQE_FIXED_FILE`]: io_uring::squeue::Flags::FIXED_FILE

mod acceptor;
mod listener;
mod receiver;
mod stream;
#[cfg(test)]
mod tests;

use std::os::fd::AsRawFd;

use io_uring::types;
use socket2::Socket;

use acceptor::Acceptor;
pub(crate) use listener::TcpListener;
pub(crate) use receiver::Receiver;
pub(crate) use stream::TcpStream;

fn file_descriptor(socket: &Socket) -> types::Fd {
    types::Fd(socket.as_raw_fd())
}
