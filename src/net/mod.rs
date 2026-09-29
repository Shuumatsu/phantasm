//! 基于 io_uring 的套接字。
//!
//! 这一层把 `uring::start_single_shot` / `uring::start_multi_shot` 的 unsafe 契约
//! （SQE 里的指针必须指向随操作保留的资源，SQE 引用的 fd 必须由随操作保留的租约保持
//! 打开；多发操作则不得引用任何用户内存）收敛成若干安全接口。unsafe 只出现在这里，
//! 且每一处都紧邻它所描述的那个指针与 fd。
//!
//! # socket 租约
//!
//! SQE 里只有 fd 号，内核取走 SQE 时才按号查找文件，而已装进 SQ 的 SQE 可能跨轮留在
//! 那里。在那之前关闭 fd，号码就可能交给新 socket，SQE 随即作用在错误的 socket 上。
//! 所以 socket 由 `Rc` 共享，每个操作持有一份租约直到最终完成事件被收割，最后一份释放
//! 时 fd 才关闭；每个操作的句柄 drop 时都请求取消。
//!
//! 这些结论对**直接描述符**（`IOSQE_FIXED_FILE` 的文件表槽位）不成立——复用槽位
//! 必须先确认该槽位上没有在飞操作。启用直接描述符时要重新审视这里。
//!
//! [`IOSQE_FIXED_FILE`]: io_uring::squeue::Flags::FIXED_FILE

mod acceptor;
mod listener;
mod receiver;
mod stream;

use std::os::fd::AsRawFd;

use io_uring::types;
use socket2::Socket;

pub use acceptor::Acceptor;
pub use listener::TcpListener;
pub use receiver::Receiver;
pub use stream::TcpStream;

/// SQE 里引用 `socket` 的 fd 号。
fn file_descriptor(socket: &Socket) -> types::Fd {
    types::Fd(socket.as_raw_fd())
}
