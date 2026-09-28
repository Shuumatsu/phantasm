//! 监听、连接准入与服务入口。

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use super::connection::{self, ConnectionSlots, ServerState};
use crate::config::{ConfigError, ServerConfig};
use crate::net::TcpListener;
use crate::runtime::{EventLoop, EventLoopError};

/// 内核 accept 队列的长度。
///
/// 只影响"我们还没 accept 时内核愿意替我们排多少连接"，与
/// [`max_connections`](ServerConfig::max_connections) 无关。
const LISTEN_BACKLOG: i32 = 1024;

/// 已接受、还没交给连接任务的连接数阈值。
///
/// 连接名额用满时 accept 循环停止取连接，待取连接攒到这个数，多发 accept 就被
/// 取消，此后的连接留在内核 backlog 里。这些连接已经占着 fd，所以同时打开的连接
/// fd 可能超过 `max_connections`，超出量见 [`Acceptor`](crate::net::Acceptor)。
const UNCLAIMED_CONNECTION_THRESHOLD: usize = 64;

/// 服务无法启动。
#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("配置无效：{0}")]
    Config(#[from] ConfigError),
    #[error("无法监听：{0}")]
    Io(#[from] io::Error),
}

/// 服务因无法恢复的错误停止。
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("无法建立事件循环：{0}")]
    Setup(io::Error),
    #[error("事件循环中止：{0}")]
    EventLoop(#[from] EventLoopError),
    #[error("accept 失败：{0}")]
    Accept(io::Error),
}

/// 服务入口。
pub struct Server {
    config: ServerConfig,
    listener: TcpListener,
}

impl Server {
    /// 校验配置并绑定监听端口。
    ///
    /// 与 [`run`](Self::run) 分成两步，好让调用方用 0 号端口并读回内核实际分配
    /// 的地址。
    pub fn bind(config: ServerConfig) -> Result<Self, BindError> {
        config.validate()?;
        let listener = TcpListener::bind(config.listen_address, LISTEN_BACKLOG)?;
        Ok(Self { config, listener })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.listener.local_address()
    }

    /// 进入事件循环，只在出现无法恢复的错误时返回。
    pub fn run(self) -> Result<Infallible, RunError> {
        let Self { config, listener } = self;
        let mut event_loop = EventLoop::new(&config.io_uring).map_err(RunError::Setup)?;
        let Err(error) = event_loop.block_on(accept_loop(listener, config))?;
        Err(RunError::Accept(error))
    }
}

async fn accept_loop(listener: TcpListener, config: ServerConfig) -> io::Result<Infallible> {
    let state = Rc::new(ServerState::new(config.limits));
    let mut connection_slots = ConnectionSlots::new(config.max_connections);
    let mut next_client_id: u64 = 1;

    tracing::info!(address = %listener.local_address(), "开始监听");
    let mut acceptor = listener.acceptor(UNCLAIMED_CONNECTION_THRESHOLD);

    loop {
        // 连接数到顶就不再取连接。待取连接攒满后多发 accept 停下，内核的 backlog
        // 替我们排队。
        let slot = connection_slots.acquire().await;

        let stream = match acceptor.accept().await {
            Ok(stream) => stream,
            Err(error) if is_transient(&error) => {
                // 资源暂时不足，或连接在 accept 完成前就断了。都不该终止服务。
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

        connection::serve(stream, slot, client_id, &state);
    }
}

/// accept 失败是否只是暂时的。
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
