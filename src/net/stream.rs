use std::io;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use bytes::Bytes;
use io_uring::opcode;
use socket2::Socket;

use super::{Receiver, file_descriptor};
use crate::runtime::uring;

pub struct TcpStream {
    socket: Rc<Socket>,
}

impl TcpStream {
    pub(super) fn from_accepted(fd: OwnedFd) -> Self {
        Self {
            socket: Rc::new(Socket::from(fd)),
        }
    }

    pub fn peer_address(&self) -> io::Result<SocketAddr> {
        self.socket
            .peer_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("对端地址不是 IP 套接字地址"))
    }

    pub fn disable_nagle(&self) -> io::Result<()> {
        self.socket.set_tcp_nodelay(true)
    }

    /// 同一时刻只能有一个接收端，否则数据会在两者之间随机分配。
    pub fn receiver(&self, unclaimed_buffer_threshold: usize) -> Receiver<'_> {
        Receiver::new(self, unclaimed_buffer_threshold)
    }

    /// 可能短写：调用方必须按返回的字节数推进自己的游标。
    ///
    /// drop 即放弃结果，未完成的发送随之取消：已发布时 payload 可能已部分写出且无从得知，
    /// 此后只能关闭这条流。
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

    pub async fn shutdown_writes(&self) -> io::Result<()> {
        self.shutdown(libc::SHUT_WR).await
    }

    async fn shutdown(&self, how: libc::c_int) -> io::Result<()> {
        let entry = opcode::Shutdown::new(file_descriptor(&self.socket), how).build();
        // SAFETY: Shutdown 不引用任何用户内存；fd 由随操作保留的租约保持打开。
        let (completion, _socket) = unsafe { uring::start_single_shot(entry, self.lease()) }.await;
        completion.to_result().map(drop)
    }

    pub(super) fn lease(&self) -> Rc<Socket> {
        Rc::clone(&self.socket)
    }
}
