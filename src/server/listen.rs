//! 监听、连接准入与服务入口。

use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use super::connection::{self, ConnectionSetup, ConnectionSlot};
use super::outbox::Outbox;
use crate::config::ServerConfig;
use crate::engine::Engine;
use crate::net::TcpListener;
use crate::runtime::EventLoop;
use crate::runtime::budget::Budget;

/// 内核 accept 队列的长度。
///
/// 只影响"我们还没 accept 时内核愿意替我们排多少连接"，与
/// [`max_connections`](ServerConfig::max_connections) 无关。
const LISTEN_BACKLOG: i32 = 1024;

/// 已接受、还没交给连接任务的连接数上限。
///
/// 连接名额用满时 accept 循环停止取连接，待取连接攒到这个数，多发 accept 就被
/// 取消，此后的连接留在内核 backlog 里。这些连接已经占着 fd，所以同时打开的连接
/// fd 可能超过 `max_connections`，超出量见 [`Acceptor`](crate::net::Acceptor)。
const PENDING_CONNECTION_LIMIT: usize = 64;

/// 服务入口。
pub struct Server {
    config: ServerConfig,
    listener: TcpListener,
}

impl Server {
    /// 绑定监听端口。
    ///
    /// 与 [`run`](Self::run) 分成两步，好让调用方用 0 号端口并读回内核实际分配
    /// 的地址。
    pub fn bind(config: ServerConfig) -> io::Result<Self> {
        let listener = TcpListener::bind(config.listen_address, LISTEN_BACKLOG)?;
        Ok(Self { config, listener })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.listener.local_address()
    }

    /// 进入事件循环，直到出现无法恢复的错误。
    pub fn run(self) -> io::Result<()> {
        let Self { config, listener } = self;
        let mut event_loop = EventLoop::new(&config.io_uring)?;
        event_loop.block_on(accept_loop(listener, config))?
    }
}

async fn accept_loop(listener: TcpListener, config: ServerConfig) -> io::Result<()> {
    let limits = Rc::new(config.limits.clone());
    let engine = Rc::new(Engine::new());
    let connection_slots = Rc::new(Budget::new(
        config.max_connections,
        config.max_connections - 1,
    ));
    let global_output = Rc::new(Budget::new(
        limits.global_output_byte_limit,
        limits.global_output_byte_limit - limits.global_output_byte_limit / 8,
    ));
    let mut next_client_id: u64 = 1;

    tracing::info!(address = %listener.local_address(), "开始监听");
    let mut acceptor = listener.acceptor(PENDING_CONNECTION_LIMIT);

    loop {
        // 连接数到顶就不再取连接。待取连接攒满后多发 accept 停下，内核的 backlog
        // 替我们排队。
        connection_slots.wait_for_headroom().await;

        let stream = match acceptor.accept().await {
            Ok(stream) => stream,
            Err(error) if is_transient(&error) => {
                // 资源暂时不足，或连接在 accept 完成前就断了。都不该终止服务。
                tracing::warn!(%error, "accept 暂时失败");
                continue;
            }
            Err(error) => return Err(error),
        };

        connection_slots.charge(1);
        let client_id = next_client_id;
        next_client_id += 1;

        if let Err(error) = stream.disable_nagle() {
            tracing::warn!(client_id, %error, "无法关闭 Nagle");
        }
        tracing::debug!(client_id, peer = ?stream.peer_address(), "接受连接");

        connection::serve(ConnectionSetup {
            stream,
            engine: Rc::clone(&engine),
            limits: Rc::clone(&limits),
            outbox: Outbox::new(
                Rc::new(Budget::new(
                    limits.per_connection_output_high_watermark,
                    limits.per_connection_output_low_watermark,
                )),
                Rc::clone(&global_output),
            ),
            client_id,
            slot: Rc::new(ConnectionSlot::new(Rc::clone(&connection_slots))),
        });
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
