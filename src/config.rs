//! 服务器配置与各类限额。所有上界集中在此，便于压测统一调参。

use crate::resp::wire::MAX_BULK_LENGTH;

/// 监听与连接相关的配置。
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// 监听地址。
    pub listen_address: std::net::SocketAddr,
    /// 同时允许的最大连接数；超过后停止 accept。
    pub max_connections: usize,
    /// 背压限额。
    pub limits: BackpressureLimits,
    /// io_uring 相关尺寸。
    pub io_uring: IoUringConfig,
}

/// 背压限额：每连接一层保证连接之间的公平，全局一层保证整机有界。
///
/// 输入侧的全局上限就是 provided buffer 池的容量（见 [`IoUringConfig`]）。
#[derive(Debug, Clone)]
pub struct BackpressureLimits {
    /// 单连接待发送响应字节的水位：到达高水位后停止处理该连接的新请求。
    pub per_connection_output: Watermarks,
    /// 单连接已收到、尚未处理的 provided buffer 块数上限。
    ///
    /// 读取任务暂停（输出侧背压、让出）期间内核仍在往池里取 buffer 装这条连接的
    /// 数据；到上限就停止接收，数据留在 socket 缓冲里。没有这一层，一个只发不收
    /// 的客户端就能吃光整个池，其余连接全部拿不到 buffer。
    pub per_connection_received_buffer_limit: usize,
    /// 单连接已收到、还没处理的字节上限：跨 recv 的不完整帧尾巴，以及 `BLPOP`
    /// 阻塞期间继续收下的数据。超过即按协议错误关连接。
    ///
    /// 必须大于 [`MAX_BULK_LENGTH`]：跨越多个 provided buffer 的大 `SET` 要在这里
    /// 攒齐，上限设小了会把合法请求当成滥用。
    pub per_connection_input_limit: usize,
    /// 单连接 `MULTI` 事务队列的上限（条目数 / 字节数）。
    pub per_connection_queued_command_limit: usize,
    pub per_connection_queued_byte_limit: usize,

    /// 全部连接待发送响应字节总量的水位。
    pub global_output: Watermarks,

    /// 单次任务轮询里最多处理的帧数；到点就 `yield`。
    ///
    /// 这是唯一的 CPU 维度公平机制：内存限额挡不住"一个连接发来一百万条命令的
    /// 流水线在一次轮询里跑完，其余连接全饿死"。
    pub max_frames_per_poll: usize,
}

/// 带滞回的上限：占用到达 `high` 即停止放行，降到 `low` 才恢复。
///
/// `low` 必须低于 `high`，两者之间的距离让等待者不在阈值上抖动。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermarks {
    pub high: usize,
    pub low: usize,
}

/// io_uring 的环与缓冲池尺寸。
///
/// 这些尺寸受内核约束，由 [`crate::runtime`] 在建环时校验。
#[derive(Debug, Clone)]
pub struct IoUringConfig {
    /// 提交队列深度。
    pub submission_queue_entries: u32,
    /// 完成队列深度。multishot recv + provided buffer 下 CQE 产生速率远高于
    /// SQE，必须显著大于提交队列。
    pub completion_queue_entries: u32,
    /// provided buffer 池里的 buffer 个数。内核要求是 2 的幂，且不超过 32768。
    ///
    /// 池的总大小（个数 × 大小）应当放得进 L2：buf_ring 按 FIFO 轮转，接收总是
    /// 写进最久没用过的那块 buffer，池一旦超出缓存，每次接收都落在冷内存上。池小
    /// 的代价只是更频繁地触发池耗尽、让个别连接排队等 buffer，远低于缓存未命中。
    pub provided_buffer_count: u16,
    /// 每个 provided buffer 的字节数，即单次接收最多交付的数据量。
    pub provided_buffer_size: usize,
}

/// 配置违反了约束。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{name} 必须至少为 1")]
    Zero { name: &'static str },

    #[error("{name} 的低水位 {low} 必须低于高水位 {high}")]
    InvertedWatermarks {
        name: &'static str,
        high: usize,
        low: usize,
    },

    #[error("per_connection_input_limit（{limit}）必须大于最大 bulk 长度 {MAX_BULK_LENGTH}")]
    InputLimitBelowBulk { limit: usize },
}

impl ServerConfig {
    /// 检查服务层配置的约束。io_uring 尺寸不在此列，见 [`IoUringConfig`]。
    pub fn validate(&self) -> Result<(), ConfigError> {
        at_least_one("max_connections", self.max_connections)?;
        self.limits.validate()
    }
}

impl BackpressureLimits {
    fn validate(&self) -> Result<(), ConfigError> {
        self.per_connection_output
            .validate("per_connection_output")?;
        self.global_output.validate("global_output")?;
        at_least_one(
            "per_connection_received_buffer_limit",
            self.per_connection_received_buffer_limit,
        )?;
        at_least_one("max_frames_per_poll", self.max_frames_per_poll)?;
        if self.per_connection_input_limit <= MAX_BULK_LENGTH {
            return Err(ConfigError::InputLimitBelowBulk {
                limit: self.per_connection_input_limit,
            });
        }
        Ok(())
    }
}

impl Watermarks {
    fn validate(self, name: &'static str) -> Result<(), ConfigError> {
        if self.low < self.high {
            Ok(())
        } else {
            Err(ConfigError::InvertedWatermarks {
                name,
                high: self.high,
                low: self.low,
            })
        }
    }
}

fn at_least_one(name: &'static str, value: usize) -> Result<(), ConfigError> {
    if value == 0 {
        Err(ConfigError::Zero { name })
    } else {
        Ok(())
    }
}

impl Default for BackpressureLimits {
    fn default() -> Self {
        Self {
            per_connection_output: Watermarks {
                high: 256 * 1024,
                low: 64 * 1024,
            },
            per_connection_received_buffer_limit: 8,
            per_connection_input_limit: MAX_BULK_LENGTH + 1024 * 1024,
            per_connection_queued_command_limit: 16 * 1024,
            per_connection_queued_byte_limit: 16 * 1024 * 1024,
            global_output: Watermarks {
                high: 256 * 1024 * 1024,
                low: 224 * 1024 * 1024,
            },
            max_frames_per_poll: 64,
        }
    }
}

impl Default for IoUringConfig {
    fn default() -> Self {
        Self {
            submission_queue_entries: 1024,
            completion_queue_entries: 8192,
            provided_buffer_count: 256,
            provided_buffer_size: 16 * 1024,
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_address: ([0, 0, 0, 0], 6380).into(),
            max_connections: 64 * 1024,
            limits: BackpressureLimits::default(),
            io_uring: IoUringConfig::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BackpressureLimits, ConfigError, MAX_BULK_LENGTH, ServerConfig, Watermarks};

    fn with_limits(limits: BackpressureLimits) -> ServerConfig {
        ServerConfig {
            limits,
            ..ServerConfig::default()
        }
    }

    #[test]
    fn the_defaults_are_valid() {
        let config = ServerConfig::default();
        assert_eq!(config.validate(), Ok(()));
        assert!(
            config.limits.global_output.high >= config.limits.per_connection_output.high,
            "全局额度至少容得下一个连接的高水位"
        );
    }

    #[test]
    fn counts_that_must_be_positive_reject_zero() {
        let no_connections = ServerConfig {
            max_connections: 0,
            ..ServerConfig::default()
        };
        assert_eq!(
            no_connections.validate(),
            Err(ConfigError::Zero {
                name: "max_connections"
            })
        );

        let no_frames = with_limits(BackpressureLimits {
            max_frames_per_poll: 0,
            ..BackpressureLimits::default()
        });
        assert_eq!(
            no_frames.validate(),
            Err(ConfigError::Zero {
                name: "max_frames_per_poll"
            })
        );
    }

    #[test]
    fn a_low_watermark_must_stay_below_the_high_one() {
        let equal = Watermarks { high: 8, low: 8 };
        let config = with_limits(BackpressureLimits {
            global_output: equal,
            ..BackpressureLimits::default()
        });
        assert_eq!(
            config.validate(),
            Err(ConfigError::InvertedWatermarks {
                name: "global_output",
                high: 8,
                low: 8,
            })
        );
    }

    #[test]
    fn the_input_limit_must_hold_the_largest_bulk() {
        let config = with_limits(BackpressureLimits {
            per_connection_input_limit: MAX_BULK_LENGTH,
            ..BackpressureLimits::default()
        });
        assert_eq!(
            config.validate(),
            Err(ConfigError::InputLimitBelowBulk {
                limit: MAX_BULK_LENGTH
            })
        );
    }
}
