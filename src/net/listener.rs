//! 监听套接字。

use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;

use io_uring::{opcode, types};
use socket2::{Domain, Protocol, SockAddr, SockAddrStorage, Socket, Type};

use super::TcpStream;
use crate::runtime::uring;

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

    /// 接受一条连接。
    pub async fn accept(&self) -> io::Result<TcpStream> {
        let mut output = Box::new(PeerAddress::empty());
        // SAFETY: `sockaddr` 是本平台的 `sockaddr_*` 变体之一，且不大于 storage。
        let storage_pointer: *mut libc::sockaddr = unsafe { output.storage.view_as() };
        let length_pointer: *mut libc::socklen_t = &raw mut output.length;

        let entry = opcode::Accept::new(
            types::Fd(self.socket.as_raw_fd()),
            storage_pointer,
            length_pointer,
        )
        .build();

        // SAFETY: 两个指针都指向 `output` 的堆分配，而 `Box` 随操作一起移动时
        // 不会移动被指向的内容。
        let (completion, output) = unsafe { uring::submit_single_shot(entry, output) }.await;
        let accepted = completion.to_result()? as i32;

        match (*output).into_socket_address() {
            Some(peer_address) => Ok(TcpStream::from_accepted(accepted, peer_address)),
            None => {
                // 地址解析不出来也要接管 fd 再释放，否则连接泄漏。
                drop(TcpStream::from_accepted(accepted, self.local_address));
                Err(io::Error::other("accept 返回了无法解析的对端地址"))
            }
        }
    }
}

/// `accept` 的输出参数。内核往这里写，所以必须在堆上且地址稳定。
struct PeerAddress {
    storage: SockAddrStorage,
    /// 入参是 storage 的容量，出参是内核实际写入的长度。
    length: libc::socklen_t,
}

impl PeerAddress {
    fn empty() -> Self {
        let storage = SockAddrStorage::zeroed();
        let length = storage.size_of();
        Self { storage, length }
    }

    fn into_socket_address(self) -> Option<SocketAddr> {
        // SAFETY: 内核刚往 storage 里写了 `length` 字节的合法 sockaddr。
        unsafe { SockAddr::new(self.storage, self.length) }.as_socket()
    }
}
