//! 监听套接字。

use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;

use io_uring::types;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use super::Acceptor;

/// 监听套接字。
pub struct TcpListener {
    socket: Socket,
    local_address: SocketAddr,
}

impl TcpListener {
    pub fn bind(address: SocketAddr, backlog: i32) -> io::Result<Self> {
        let domain = Domain::for_address(address);
        let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
        // 重启服务时不必等 TIME_WAIT 结束。
        socket.set_reuse_address(true)?;
        socket.bind(&SockAddr::from(address))?;
        socket.listen(backlog)?;

        let local_address = socket
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("监听地址不是 IP 套接字地址"))?;
        Ok(Self {
            socket,
            local_address,
        })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.local_address
    }

    /// 开始接受连接。
    ///
    /// `pending_connection_limit` 是已接受、还没取走的连接数上限，见 [`Acceptor`]。
    pub fn acceptor(&self, pending_connection_limit: usize) -> Acceptor<'_> {
        Acceptor::new(self, pending_connection_limit)
    }

    pub(super) fn file_descriptor(&self) -> types::Fd {
        types::Fd(self.socket.as_raw_fd())
    }
}
