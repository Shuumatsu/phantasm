use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use super::connection::{self, ConnectionPermits, ServerState};
use crate::config::{ConfigError, ServerConfig};
use crate::net::TcpListener;
use crate::runtime::{EventLoop, EventLoopError};

const LISTEN_BACKLOG: i32 = 1024;

/// 待取连接已经占着 fd，所以打开的连接 fd 可能超过 `max_connections`。
const UNCLAIMED_CONNECTION_THRESHOLD: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("配置无效：{0}")]
    Config(#[from] ConfigError),
    #[error("无法监听：{0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("无法建立事件循环：{0}")]
    Setup(io::Error),
    #[error("事件循环中止：{0}")]
    EventLoop(#[from] EventLoopError),
    #[error("accept 失败：{0}")]
    Accept(io::Error),
}

pub struct Server {
    config: ServerConfig,
    listener: TcpListener,
}

impl Server {
    pub fn bind(config: ServerConfig) -> Result<Self, BindError> {
        config.validate()?;
        let listener = TcpListener::bind(config.listen_address, LISTEN_BACKLOG)?;
        Ok(Self { config, listener })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.listener.local_address()
    }

    pub fn run(self) -> Result<Infallible, RunError> {
        let Self { config, listener } = self;
        let mut event_loop = EventLoop::new(&config.io_uring).map_err(RunError::Setup)?;
        let Err(error) = event_loop.block_on(accept_loop(listener, config))?;
        Err(RunError::Accept(error))
    }
}

async fn accept_loop(listener: TcpListener, config: ServerConfig) -> io::Result<Infallible> {
    let state = Rc::new(ServerState::new(config.limits));
    let mut connection_permits = ConnectionPermits::new(config.max_connections);
    let mut next_client_id: u64 = 1;

    tracing::info!(address = %listener.local_address(), "开始监听");
    let mut acceptor = listener.acceptor(UNCLAIMED_CONNECTION_THRESHOLD);

    loop {
        // 先占名额再取连接：名额用尽时停止取连接，背压交给 Acceptor 的阈值与内核
        // backlog。
        let permit = connection_permits.acquire().await;

        let stream = match acceptor.accept().await {
            Ok(stream) => stream,
            Err(error) if is_transient(&error) => {
                tracing::warn!(%error, "accept 暂时失败");
                continue;
            }
            Err(error) => return Err(error),
        };

        let client_id = next_client_id;
        next_client_id += 1;

        if let Err(error) = stream.disable_nagle() {
            tracing::warn!(client_id, %error, "无法关闭 Nagle");
        }
        tracing::debug!(client_id, peer = ?stream.peer_address(), "接受连接");

        connection::serve(stream, permit, client_id, &state);
    }
}

fn is_transient(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EMFILE
                | libc::ENFILE
                | libc::ENOBUFS
                | libc::ENOMEM
                | libc::ECONNABORTED
                | libc::EINTR
                | libc::EAGAIN
        )
    )
}
