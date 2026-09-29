//! 已连接的 TCP 流。

use std::io;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use bytes::Bytes;
use io_uring::opcode;
use socket2::Socket;

use super::{Receiver, file_descriptor};
use crate::runtime::uring;

/// 一条已连接的 TCP 流。
///
/// 发送采取"把缓冲交出去、完成时再还回来"的形式。这不是风格选择而是完成式 IO
/// 的必然：内核在操作期间持有缓冲，调用方不能同时持有它。接收则不需要调用方的
/// 缓冲，数据落进共享的 provided buffer 池（见 [`Receiver`]）。
pub struct TcpStream {
    /// 流与它的每个操作各持一份租约，见 [模块文档](super)。租约属于本线程的 runtime，
    /// 流因此不能跨线程移动。
    socket: Rc<Socket>,
}

impl TcpStream {
    /// 接管一个 accept 出来的 fd。
    pub(super) fn from_accepted(fd: OwnedFd) -> Self {
        Self {
            socket: Rc::new(Socket::from(fd)),
        }
    }

    /// 对端地址。多发 accept 不带回地址，所以每次调用都向内核查询。
    pub fn peer_address(&self) -> io::Result<SocketAddr> {
        self.socket
            .peer_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("对端地址不是 IP 套接字地址"))
    }

    /// 关掉 Nagle。响应的批量合并由 outbox 在用户态完成，内核再攒一层只会加延迟。
    pub fn disable_nagle(&self) -> io::Result<()> {
        self.socket.set_tcp_nodelay(true)
    }

    /// 开始接收。一条流同一时刻只应有一个接收端，否则数据会在两者之间随机分配。
    ///
    /// `unclaimed_buffer_threshold` 是已到达、还没取走的 provided buffer 块数阈值，见
    /// [`Receiver`]。
    pub fn receiver(&self, unclaimed_buffer_threshold: usize) -> Receiver<'_> {
        Receiver::new(self, unclaimed_buffer_threshold)
    }

    /// 发送 `payload`，返回实际写出的字节数与 payload。
    ///
    /// 可能短写：调用方必须按返回值推进自己的游标（见 crate 根文档不变量 5）。
    ///
    /// drop 即取消：尚未提交给内核的撤回，payload 一个字节也不会写出；已经提交的请求
    /// 内核取消，payload 可能已全部、部分或完全没有写出，调用方无从得知，这条流此后
    /// 只能放弃。
    pub async fn send(&self, payload: Bytes) -> (io::Result<usize>, Bytes) {
        debug_assert!(!payload.is_empty(), "空发送没有意义，且无法区分于对端关闭");

        let entry = opcode::Send::new(
            file_descriptor(&self.socket),
            payload.as_ptr(),
            payload.len() as u32,
        )
        // 对端已关闭时返回 EPIPE 而不是给进程投 SIGPIPE。
        .flags(libc::MSG_NOSIGNAL)
        .build();

        // SAFETY: 指针指向 payload 的堆缓冲，移动 `Bytes` 不移动内容；fd 由随操作保留的
        // 租约保持打开。
        let (completion, (payload, _socket)) =
            unsafe { uring::start_single_shot(entry, (payload, self.lease())) }.await;
        (completion.to_result().map(|sent| sent as usize), payload)
    }

    /// 关闭写方向，让对端读到 EOF。
    pub async fn shutdown_writes(&self) -> io::Result<()> {
        self.shutdown(libc::SHUT_WR).await
    }

    async fn shutdown(&self, how: libc::c_int) -> io::Result<()> {
        let entry = opcode::Shutdown::new(file_descriptor(&self.socket), how).build();
        // SAFETY: Shutdown 不引用任何用户内存；fd 由随操作保留的租约保持打开。
        let (completion, _socket) = unsafe { uring::start_single_shot(entry, self.lease()) }.await;
        completion.to_result().map(drop)
    }

    /// 交给一个操作的 socket 租约。
    pub(super) fn lease(&self) -> Rc<Socket> {
        Rc::clone(&self.socket)
    }
}
