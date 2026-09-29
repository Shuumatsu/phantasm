//! 监听套接字。

use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use super::Acceptor;

/// 监听套接字。
///
/// 可以跨线程移动：服务在进入事件循环之前绑定端口。socket 在
/// [`acceptor`](Self::acceptor) 里才交给本线程的租约。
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

    /// 开始接受连接。监听 socket 随接受端与它的操作全部结束而关闭。
    ///
    /// `unclaimed_connection_threshold` 是已接受、还没取走的连接数阈值，见 [`Acceptor`]。
    pub fn acceptor(self, unclaimed_connection_threshold: usize) -> Acceptor {
        Acceptor::new(Rc::new(self.socket), unclaimed_connection_threshold)
    }
}
