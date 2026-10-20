use std::net::SocketAddr;

use anyhow::Result;
use clap::Parser;
use phantasm::config::ServerConfig;
use phantasm::runtime::uring::IoUringConfig;

/// 每核一线程的 io_uring 异步 KV 服务器。
#[derive(Debug, Parser)]
#[command(version, about)]
struct CommandLine {
    /// 监听地址。
    #[arg(long, default_value_t = ServerConfig::default().listen_address)]
    listen: SocketAddr,

    /// 核数：每核一个绑核的线程，各有一个监听、一个环和一个 shard。
    ///
    /// 各核依次绑在允许运行的 CPU 上，从编号最小的起。同一台机器运行多个实例，或者核数少于 CPU
    /// 数时，先用 taskset 或 cpuset 划定实例的 CPU。
    #[arg(long, default_value_t = ServerConfig::default().cores)]
    cores: usize,

    /// 全部核合计同时允许的最大连接数，均分到各核。
    #[arg(long, default_value_t = ServerConfig::default().max_connections)]
    max_connections: usize,

    /// 每个核的 provided buffer 池里的 buffer 个数（2 的幂，不超过 32768）。
    #[arg(long, default_value_t = IoUringConfig::default().provided_buffer_count)]
    buffer_count: u16,

    /// 每个 provided buffer 的字节数。
    #[arg(long, default_value_t = IoUringConfig::default().provided_buffer_size)]
    buffer_size: usize,
}

impl CommandLine {
    fn into_server_config(self) -> ServerConfig {
        let defaults = IoUringConfig::default();
        ServerConfig {
            listen_address: self.listen,
            cores: self.cores,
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
    let server = phantasm::server::Server::bind(config)?;
    tracing::info!(address = %server.local_address(), "phantasm 启动");
    let Err(error) = server.run();
    Err(error.into())
}
