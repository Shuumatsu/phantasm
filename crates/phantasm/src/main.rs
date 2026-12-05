use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use phantasm::config::ServerConfig;
use phantasm::runtime::uring::IoUringConfig;

#[derive(Debug, Parser)]
#[command(version, about)]
struct CommandLine {
    #[arg(
        long,
        default_value_t = ServerConfig::default().listen_address,
        help = "监听地址。"
    )]
    listen: SocketAddr,

    #[arg(
        long,
        default_value_t = ServerConfig::default().cores,
        help = "核数：每核一个绑核的线程，各有一个监听、一个环和一个 shard。",
        long_help = "核数：每核一个绑核的线程，各有一个监听、一个环和一个 shard。\n\n\
            在允许运行的 CPU 内优先选物理核并按 NUMA 节点聚簇排布，同时将本核的内存策略与分配器堆绑定到\
            所在节点。同一台机器运行多个实例，或者要划定 CPU 范围时，先用 taskset、cpuset 或 numactl 限制。"
    )]
    cores: usize,

    #[arg(
        long,
        default_value_t = ServerConfig::default().max_connections,
        help = "全部核合计同时允许的最大连接数，均分到各核。"
    )]
    max_connections: usize,

    #[arg(
        long,
        default_value_t = IoUringConfig::default().provided_buffer_count,
        help = "每个核的 provided buffer 池里的 buffer 个数（2 的幂，不超过 32768）。"
    )]
    buffer_count: u16,

    #[arg(
        long,
        default_value_t = IoUringConfig::default().provided_buffer_size,
        help = "每个 provided buffer 的字节数。"
    )]
    buffer_size: usize,

    #[arg(long, help = "共享内存指标表的映射文件路径（建议置于 /dev/shm 下）。")]
    metrics_path: Option<PathBuf>,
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
            metrics_path: self.metrics_path,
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
    let server = phantasm::server::Server::bind(config)?.start()?;
    tracing::info!(address = %server.local_address(), "phantasm 启动");
    let Err(error) = server.wait();
    Err(error.into())
}
