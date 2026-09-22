//! phantasm 的可执行入口。

use std::net::SocketAddr;

use anyhow::Result;
use clap::Parser;
use phantasm::config::{IoUringConfig, ServerConfig};

/// 单线程 io_uring 异步 KV 服务器。
#[derive(Debug, Parser)]
#[command(version, about)]
struct CommandLine {
    /// 监听地址。
    #[arg(long, default_value = "0.0.0.0:6380")]
    listen: SocketAddr,

    /// 同时允许的最大连接数。
    #[arg(long, default_value_t = 64 * 1024)]
    max_connections: usize,

    /// provided buffer 池里的 buffer 个数。
    #[arg(long, default_value_t = 2048)]
    buffer_count: u16,

    /// 每个 provided buffer 的字节数。
    #[arg(long, default_value_t = 16 * 1024)]
    buffer_size: usize,
}

impl CommandLine {
    fn into_server_config(self) -> ServerConfig {
        let defaults = IoUringConfig::default();
        ServerConfig {
            listen_address: self.listen,
            max_connections: self.max_connections,
            io_uring: IoUringConfig {
                provided_buffer_count: self.buffer_count,
                provided_buffer_size: self.buffer_size,
                ..defaults
            },
            ..ServerConfig::default()
        }
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = CommandLine::parse().into_server_config();
    run(config)
}

#[cfg(target_os = "linux")]
fn run(config: ServerConfig) -> Result<()> {
    // TODO(P1): 在这里建立 io_uring、监听 socket，进入事件循环。
    tracing::info!(
        ?config,
        "配置已就绪；serving 层（runtime/net/server）尚未实现"
    );
    anyhow::bail!("serving 层尚未实现：当前只有 protocol / command / store 三层")
}

#[cfg(not(target_os = "linux"))]
fn run(config: ServerConfig) -> Result<()> {
    tracing::info!(?config, "配置解析通过");
    anyhow::bail!(
        "phantasm 的 serving 层依赖 io_uring，只能在 Linux 上运行。\n\
         在 macOS 上开发请用 `just linux-test` / `just run` 进 OrbStack。"
    )
}
