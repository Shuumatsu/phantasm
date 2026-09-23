//! 已连接的 TCP 流。

use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use bytes::Bytes;
use io_uring::{opcode, types};
use socket2::Socket;

use super::Receiver;
use crate::runtime::uring;

/// 一条已连接的 TCP 流。
///
/// 发送采取"把缓冲交出去、完成时再还回来"的形式。这不是风格选择而是完成式 IO
/// 的必然：内核在操作期间持有缓冲，调用方不能同时持有它。接收则不需要调用方的
/// 缓冲，数据落进共享的 provided buffer 池（见 [`Receiver`]）。
pub struct TcpStream {
    socket: Socket,
    peer_address: SocketAddr,
}

impl TcpStream {
    /// 接管一个已经 accept 出来的 fd。
    pub(crate) fn from_accepted(fd: RawFd, peer_address: SocketAddr) -> Self {
        // SAFETY: fd 刚由 accept 产出，所有权在此转移给 socket。
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        Self {
            socket: Socket::from(owned),
            peer_address,
        }
    }

    pub fn peer_address(&self) -> SocketAddr {
        self.peer_address
    }

    /// 关掉 Nagle。响应的批量合并由 outbox 在用户态完成，内核再攒一层只会加延迟。
    pub fn disable_nagle(&self) -> io::Result<()> {
        self.socket.set_tcp_nodelay(true)
    }

    /// 开始接收。一条流同一时刻只应有一个接收端，否则数据会在两者之间随机分配。
    ///
    /// `pending_buffer_limit` 是这条连接最多占着的 provided buffer 块数，见
    /// [`Receiver`]。
    pub fn receiver(&self, pending_buffer_limit: usize) -> Receiver<'_> {
        Receiver::new(self, pending_buffer_limit)
    }

    /// 发送 `payload`，返回实际写出的字节数与 payload。
    ///
    /// 可能短写：调用方必须按返回值推进自己的游标（见 crate 根文档不变量 5）。
    pub async fn send(&self, payload: Bytes) -> (io::Result<usize>, Bytes) {
        debug_assert!(!payload.is_empty(), "空发送没有意义，且无法区分于对端关闭");

        let entry = opcode::Send::new(
            self.file_descriptor(),
            payload.as_ptr(),
            payload.len() as u32,
        )
        // 对端已关闭时返回 EPIPE 而不是给进程投 SIGPIPE。
        .flags(libc::MSG_NOSIGNAL)
        .build();

        // SAFETY: 指针指向 payload 的堆缓冲，移动 `Bytes` 不移动内容。
        let (completion, payload) = unsafe { uring::submit_single_shot(entry, payload) }.await;
        (completion.to_result().map(|sent| sent as usize), payload)
    }

    /// 关闭写方向，让对端读到 EOF。
    pub async fn shutdown_writes(&self) -> io::Result<()> {
        self.shutdown(libc::SHUT_WR).await
    }

    /// 双向关闭。
    ///
    /// 写出失败时用它：挂在 `recv` 上的读取任务会因此拿到 0 字节而收尾，否则
    /// 一个只读不写的客户端能让读取任务永久挂着。
    pub async fn shutdown_both(&self) -> io::Result<()> {
        self.shutdown(libc::SHUT_RDWR).await
    }

    async fn shutdown(&self, how: libc::c_int) -> io::Result<()> {
        let entry = opcode::Shutdown::new(self.file_descriptor(), how).build();
        // SAFETY: Shutdown 不引用任何用户内存。
        let (completion, ()) = unsafe { uring::submit_single_shot(entry, ()) }.await;
        completion.to_result().map(drop)
    }

    pub(super) fn file_descriptor(&self) -> types::Fd {
        types::Fd(self.socket.as_raw_fd())
    }
}
