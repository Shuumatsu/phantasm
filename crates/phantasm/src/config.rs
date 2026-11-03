//! 服务的配置：按核、按连接的额度，连同 runtime、protocol 层与 VLL 各自定义的参数。只有 serving
//! 层读取，下层不依赖这里。

use std::num::NonZeroUsize;
use std::path::PathBuf;

use phantasm_core::redis::TransactionQueueLimits;
use phantasm_core::redis::wire::MAX_BULK_LENGTH;
use phantasm_core::vll::MAX_BUCKET_BITS;
use phantasm_metrics::{Deployment, MAX_CORES, has_non_empty_file_name};
use phantasm_runtime::uring::{IoUringConfig, IoUringConfigError};
use phantasm_runtime::watermark_gate::{InvertedWatermarks, Watermarks};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_address: std::net::SocketAddr,
    pub cores: usize,
    /// 全部核合计；均分到各核，余数分给编号靠前的核。
    pub max_connections: usize,
    /// 全部核合计的输出占用；均分到各核，每个核按自己的份额放行。
    pub global_output: Watermarks,
    pub limits: ConnectionLimits,
    /// 每个核的环与 provided buffer 池各按此建立。
    pub io_uring: IoUringConfig,
    /// 每个 shard 的 VLL 有 `2^vll_bucket_bits` 个桶，`vll_bucket_bits` 至多为
    /// [`MAX_BUCKET_BITS`]，桶数的取舍见 [`Vll::new`](phantasm_core::vll::Vll::new)；只有多核部署用到 VLL。
    pub vll_bucket_bits: u32,
    /// 共享内存指标文件的目标路径（建议置于 `/dev/shm`）；为 `None` 时只映射进程私有匿名页。
    pub metrics_path: Option<PathBuf>,
}

/// 按连接计的限额，各核原样使用。
#[derive(Debug, Clone, Copy)]
pub struct ConnectionLimits {
    /// 单连接已编码、还没确认写出的回复字节；它与本核合计的输出占用都放行时，连接才执行下一个
    /// 命令。
    pub output: Watermarks,
    /// 单连接未取走的 provided buffer 块数到达此值时触发接收的停止，占用的界见
    /// `phantasm_runtime::uring` 里 `multi_shot` 的模块文档。
    pub unclaimed_buffer_threshold: usize,
    /// 单连接已收到、还没处理的字节上限，超过即回一条错误后关连接。跨越多个 provided buffer 的帧
    /// 在这里攒齐，所以它也是单个请求帧的大小上限，可以设得比 `MAX_BULK_LENGTH` 小。
    pub unprocessed_input_limit: usize,
    pub transaction_queue: TransactionQueueLimits,

    /// 单次轮询最多处理的帧数，到点就让出。这是连接之间唯一的 CPU 公平机制，长流水线
    /// 不会饿死其余连接。
    pub max_frames_per_poll: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{name} 必须至少为 1")]
    Zero { name: &'static str },
    #[error("核数（{cores}）不能超过上限 {MAX_CORES}")]
    CoresTooMany { cores: usize },
    #[error(
        "max_connections（{max_connections}）不能少于核数（{cores}）：每个核至少要有一个连接名额"
    )]
    FewerConnectionsThanCores {
        max_connections: usize,
        cores: usize,
    },
    #[error("全局输出水位按 {cores} 核均分之后颠倒：{source}")]
    GlobalOutputTooSmall {
        cores: usize,
        source: InvertedWatermarks,
    },
    #[error(
        "vll_bucket_bits（{vll_bucket_bits}）不能超过 VLL 的上限 {max}",
        max = MAX_BUCKET_BITS
    )]
    VllBucketBitsTooLarge { vll_bucket_bits: u32 },
    #[error(transparent)]
    IoUring(#[from] IoUringConfigError),
    #[error("指标文件路径缺少文件名")]
    MetricsPathEmptyFileName,
}

impl ServerConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        at_least_one("max_connections", self.max_connections)?;
        at_least_one("cores", self.cores)?;
        if self.cores > MAX_CORES {
            return Err(ConfigError::CoresTooMany { cores: self.cores });
        }
        if self.max_connections < self.cores {
            return Err(ConfigError::FewerConnectionsThanCores {
                max_connections: self.max_connections,
                cores: self.cores,
            });
        }
        if self.vll_bucket_bits > MAX_BUCKET_BITS {
            return Err(ConfigError::VllBucketBitsTooLarge {
                vll_bucket_bits: self.vll_bucket_bits,
            });
        }
        self.limits.validate()?;
        self.split_global_output().map(drop)?;
        self.io_uring.validate()?;
        if let Some(path) = &self.metrics_path
            && !has_non_empty_file_name(path)
        {
            return Err(ConfigError::MetricsPathEmptyFileName);
        }
        Ok(())
    }

    /// 第 `core` 号核的连接名额。
    pub(crate) fn connection_permits(&self, core: usize) -> usize {
        self.max_connections / self.cores + usize::from(core < self.max_connections % self.cores)
    }

    /// 每个核的输出水位：全局输出水位按核数均分。校验之后不会失败。
    pub(crate) fn core_output(&self) -> Watermarks {
        self.split_global_output()
            .expect("校验时已确认均分之后不颠倒")
    }

    pub(crate) fn metrics_deployment(&self, listen_port: u16) -> Deployment {
        Deployment {
            cores: self.cores,
            listen_port,
            provided_buffers_per_core: self.io_uring.provided_buffer_count,
            provided_buffer_size_bytes: u32::try_from(self.io_uring.provided_buffer_size)
                .unwrap_or(u32::MAX),
            vll_bucket_bits: if self.cores == 1 {
                0
            } else {
                self.vll_bucket_bits
            },
            max_connections: self.max_connections as u64,
            output_high_watermark_bytes: self.global_output.high() as u64,
        }
    }

    fn split_global_output(&self) -> Result<Watermarks, ConfigError> {
        let global = self.global_output;
        Watermarks::new(global.high() / self.cores, global.low() / self.cores).map_err(|source| {
            ConfigError::GlobalOutputTooSmall {
                cores: self.cores,
                source,
            }
        })
    }
}

impl ConnectionLimits {
    fn validate(&self) -> Result<(), ConfigError> {
        at_least_one(
            "unclaimed_buffer_threshold",
            self.unclaimed_buffer_threshold,
        )?;
        at_least_one("max_frames_per_poll", self.max_frames_per_poll)
    }
}

fn at_least_one(name: &'static str, value: usize) -> Result<(), ConfigError> {
    if value == 0 {
        Err(ConfigError::Zero { name })
    } else {
        Ok(())
    }
}

/// 最大 bulk 之外还要容纳帧的其余部分：数组头、各参数的长度头与 CRLF。
const FRAME_OVERHEAD_ALLOWANCE: usize = 1024 * 1024;

impl Default for ConnectionLimits {
    fn default() -> Self {
        const OUTPUT: Watermarks = valid(Watermarks::new(256 * 1024, 64 * 1024));
        Self {
            output: OUTPUT,
            unclaimed_buffer_threshold: 8,
            unprocessed_input_limit: MAX_BULK_LENGTH + FRAME_OVERHEAD_ALLOWANCE,
            transaction_queue: TransactionQueueLimits::default(),
            max_frames_per_poll: 64,
        }
    }
}

const fn valid(watermarks: Result<Watermarks, InvertedWatermarks>) -> Watermarks {
    match watermarks {
        Ok(watermarks) => watermarks,
        Err(_) => panic!("默认水位颠倒"),
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        const GLOBAL_OUTPUT: Watermarks =
            valid(Watermarks::new(256 * 1024 * 1024, 224 * 1024 * 1024));
        Self {
            listen_address: ([0, 0, 0, 0], 6380).into(),
            cores: std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
            max_connections: 64 * 1024,
            global_output: GLOBAL_OUTPUT,
            limits: ConnectionLimits::default(),
            io_uring: IoUringConfig::default(),
            vll_bucket_bits: 16,
            metrics_path: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use phantasm_core::vll::MAX_BUCKET_BITS;
    use phantasm_metrics::MAX_CORES;
    use phantasm_runtime::uring::{
        IoUringConfig, IoUringConfigError, MAX_PROVIDED_BUFFER_COUNT, ProvidedBufferConfigError,
    };
    use phantasm_runtime::watermark_gate::{InvertedWatermarks, Watermarks};

    use super::{ConfigError, ServerConfig};

    fn config(cores: usize, max_connections: usize) -> ServerConfig {
        ServerConfig {
            cores,
            max_connections,
            ..ServerConfig::default()
        }
    }

    #[test]
    fn connection_permits_are_split_with_the_remainder_on_the_lowest_cores() {
        let config = config(4, 10);
        let permits: Vec<_> = (0..4).map(|core| config.connection_permits(core)).collect();
        assert_eq!(permits, [3, 3, 2, 2]);
    }

    #[test]
    fn fewer_connections_than_cores_is_rejected() {
        assert_eq!(
            config(4, 3).validate(),
            Err(ConfigError::FewerConnectionsThanCores {
                max_connections: 3,
                cores: 4
            })
        );
        assert_eq!(config(4, 4).validate(), Ok(()), "每个核一个名额就够");
    }

    #[test]
    fn global_output_that_inverts_when_split_is_rejected() {
        let config = ServerConfig {
            global_output: Watermarks::new(10, 8).unwrap(),
            ..config(4, 64)
        };
        assert_eq!(
            config.validate(),
            Err(ConfigError::GlobalOutputTooSmall {
                cores: 4,
                source: InvertedWatermarks { high: 2, low: 2 }
            })
        );
        assert_eq!(
            ServerConfig { cores: 1, ..config }.validate(),
            Ok(()),
            "单核时不均分"
        );
    }

    #[test]
    fn a_zero_connection_limit_is_reported_before_the_core_check() {
        assert_eq!(
            config(4, 0).validate(),
            Err(ConfigError::Zero {
                name: "max_connections"
            })
        );
        assert_eq!(
            config(0, 1).validate(),
            Err(ConfigError::Zero { name: "cores" })
        );
    }

    #[test]
    fn vll_bucket_bits_beyond_the_vll_maximum_are_rejected() {
        let with_bucket_bits = |vll_bucket_bits| ServerConfig {
            vll_bucket_bits,
            ..config(2, 2)
        };
        assert_eq!(with_bucket_bits(MAX_BUCKET_BITS).validate(), Ok(()));
        assert_eq!(
            with_bucket_bits(MAX_BUCKET_BITS + 1).validate(),
            Err(ConfigError::VllBucketBitsTooLarge {
                vll_bucket_bits: MAX_BUCKET_BITS + 1
            })
        );
        assert_eq!(
            ServerConfig::default().validate(),
            Ok(()),
            "缺省配置通过校验"
        );
    }

    #[test]
    fn each_core_admits_its_share_of_the_global_output() {
        let config = ServerConfig {
            global_output: Watermarks::new(1000, 600).unwrap(),
            ..config(3, 64)
        };
        assert_eq!(config.core_output(), Watermarks::new(333, 200).unwrap());
    }

    #[test]
    fn cores_beyond_the_maximum_are_rejected() {
        assert_eq!(config(MAX_CORES, MAX_CORES).validate(), Ok(()));
        assert_eq!(
            config(MAX_CORES + 1, MAX_CORES + 1).validate(),
            Err(ConfigError::CoresTooMany {
                cores: MAX_CORES + 1
            })
        );
    }

    #[test]
    fn invalid_io_uring_dimensions_are_rejected_by_config_validation() {
        for bad_count in [0, 3, 255, MAX_PROVIDED_BUFFER_COUNT + 1, u16::MAX] {
            let cfg = ServerConfig {
                io_uring: IoUringConfig {
                    provided_buffer_count: bad_count,
                    ..IoUringConfig::default()
                },
                ..config(1, 1)
            };
            assert_eq!(
                cfg.validate(),
                Err(ConfigError::IoUring(IoUringConfigError::ProvidedBuffers(
                    ProvidedBufferConfigError::InvalidCount { count: bad_count }
                )))
            );
        }

        for bad_size in [0, u32::MAX as usize + 1] {
            let cfg = ServerConfig {
                io_uring: IoUringConfig {
                    provided_buffer_size: bad_size,
                    ..IoUringConfig::default()
                },
                ..config(1, 1)
            };
            assert_eq!(
                cfg.validate(),
                Err(ConfigError::IoUring(IoUringConfigError::ProvidedBuffers(
                    ProvidedBufferConfigError::InvalidSize { size: bad_size }
                )))
            );
        }

        let zero_sq = ServerConfig {
            io_uring: IoUringConfig {
                submission_queue_entries: 0,
                ..IoUringConfig::default()
            },
            ..config(1, 1)
        };
        assert_eq!(
            zero_sq.validate(),
            Err(ConfigError::IoUring(IoUringConfigError::ZeroQueueEntries {
                name: "submission_queue_entries"
            }))
        );

        let zero_cq = ServerConfig {
            io_uring: IoUringConfig {
                completion_queue_entries: 0,
                ..IoUringConfig::default()
            },
            ..config(1, 1)
        };
        assert_eq!(
            zero_cq.validate(),
            Err(ConfigError::IoUring(IoUringConfigError::ZeroQueueEntries {
                name: "completion_queue_entries"
            }))
        );
    }

    #[test]
    fn metrics_path_without_file_name_is_rejected() {
        for empty in ["", "/", ".."] {
            let cfg = ServerConfig {
                metrics_path: Some(PathBuf::from(empty)),
                ..config(1, 1)
            };
            assert_eq!(cfg.validate(), Err(ConfigError::MetricsPathEmptyFileName));
        }
    }

    #[test]
    fn a_single_core_metrics_deployment_reports_no_vll_buckets() {
        let with_cores = |cores| ServerConfig {
            vll_bucket_bits: 12,
            ..config(cores, cores)
        };

        assert_eq!(with_cores(1).metrics_deployment(6380).vll_bucket_bits, 0);
        assert_eq!(with_cores(2).metrics_deployment(6380).vll_bucket_bits, 12);
        assert_eq!(with_cores(2).metrics_deployment(6380).listen_port, 6380);
    }
}
