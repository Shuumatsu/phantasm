use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use super::Acceptor;

pub(crate) struct TcpListener {
    socket: Socket,
    local_address: SocketAddr,
}

impl TcpListener {
    pub(crate) fn bind(address: SocketAddr, backlog: i32) -> io::Result<Self> {
        Self::open(address, backlog, false)
    }

    /// 与本进程的其他监听共用端口：绑定之前设置 `SO_REUSEPORT`，内核按四元组哈希把新连接分给
    /// 各个监听。同一用户的其他进程也能加入这个端口。
    pub(crate) fn bind_shared(address: SocketAddr, backlog: i32) -> io::Result<Self> {
        Self::open(address, backlog, true)
    }

    fn open(address: SocketAddr, backlog: i32, share_port: bool) -> io::Result<Self> {
        let domain = Domain::for_address(address);
        let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
        // Linux 的新连接继承监听 socket 的 TCP_NODELAY。
        socket.set_tcp_nodelay(true)?;
        socket.set_reuse_address(true)?;
        if share_port {
            socket.set_reuse_port(true)?;
        }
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

    pub(crate) fn local_address(&self) -> SocketAddr {
        self.local_address
    }

    pub(crate) fn acceptor(self, unclaimed_connection_threshold: usize) -> Acceptor {
        Acceptor::new(Rc::new(self.socket), unclaimed_connection_threshold)
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::TcpStream;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::TcpListener;

    /// 取走监听上已经排队的连接，返回条数。
    fn accept_queued(listener: &TcpListener) -> usize {
        std::iter::from_fn(|| match listener.socket.accept() {
            Ok(connection) => Some(connection),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => None,
            Err(error) => panic!("accept 失败：{error}"),
        })
        .count()
    }

    #[test]
    fn accepted_connections_inherit_tcp_nodelay() {
        for bind in [TcpListener::bind, TcpListener::bind_shared] {
            for address in ["127.0.0.1:0", "[::1]:0"] {
                let listener = bind(address.parse().unwrap(), 16).unwrap();
                let _client = TcpStream::connect(listener.local_address()).unwrap();
                let (connection, _) = listener.socket.accept().unwrap();

                assert!(connection.tcp_nodelay().unwrap());
            }
        }
    }

    #[test]
    fn listeners_sharing_a_port_all_accept() {
        let first = TcpListener::bind_shared("127.0.0.1:0".parse().unwrap(), 128).unwrap();
        let address = first.local_address();
        let mut listeners = vec![first];
        for _ in 1..4 {
            listeners.push(TcpListener::bind_shared(address, 128).unwrap());
        }
        assert!(
            TcpListener::bind(address, 128).is_err(),
            "不共用端口的监听加入不了这个端口"
        );

        // 每条连接的源端口不同，四元组哈希把它们分散到各个监听；64 条连接全落在三个监听上的
        // 概率约为 1e-8。
        let _clients: Vec<_> = (0..64)
            .map(|_| TcpStream::connect(address).unwrap())
            .collect();
        for listener in &listeners {
            listener.socket.set_nonblocking(true).unwrap();
        }
        let mut accepted = vec![0; listeners.len()];
        let deadline = Instant::now() + Duration::from_secs(5);
        while accepted.iter().sum::<usize>() < 64 {
            assert!(
                Instant::now() < deadline,
                "连接没有全部排进监听：{accepted:?}"
            );
            for (count, listener) in accepted.iter_mut().zip(&listeners) {
                *count += accept_queued(listener);
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            accepted.iter().all(|&count| count > 0),
            "每个监听都分到了连接：{accepted:?}"
        );
    }
}
