//! 监听、连接准入与服务入口。

use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use super::backpressure::Budget;
use super::connection::{self, ConnectionSetup, ConnectionSlot};
use super::execute::ExecutionContext;
use super::outbox::Outbox;
use crate::config::ServerConfig;
use crate::net::TcpListener;
use crate::runtime::EventLoop;

/// 内核 accept 队列的长度。
///
/// 只影响"我们还没 accept 时内核愿意替我们排多少连接"，与
/// [`max_connections`](ServerConfig::max_connections) 无关。
const LISTEN_BACKLOG: i32 = 1024;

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
    let limits = config.limits.clone();
    let context = Rc::new(ExecutionContext::new(limits.clone()));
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

    loop {
        // 连接数到顶就不再 accept，内核的 backlog 替我们排队。
        connection_slots.wait_for_headroom().await;

        let stream = match listener.accept().await {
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
        tracing::debug!(client_id, peer = %stream.peer_address(), "接受连接");

        connection::serve(ConnectionSetup {
            stream,
            context: Rc::clone(&context),
            outbox: Outbox::new(
                Rc::new(Budget::new(
                    limits.per_connection_output_high_watermark,
                    limits.per_connection_output_low_watermark,
                )),
                Rc::clone(&global_output),
            ),
            client_id,
            read_buffer_capacity: config.io_uring.provided_buffer_size,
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
