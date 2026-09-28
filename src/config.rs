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

/// 背压限额：每连接与全局的输出水位共同控制请求处理节拍。
/// 输出在编码后记账，单条响应仍可超过高水位。
///
/// 共享接收池的容量由 [`IoUringConfig`] 配置，装配缓冲与事务队列另设单连接限额。
#[derive(Debug, Clone)]
pub struct BackpressureLimits {
    /// 单连接待发送响应字节的水位：到达高水位后停止处理该连接的新请求。
    pub per_connection_output: Watermarks,
    /// 单连接已收到、尚未处理的 provided buffer 块数阈值。
    ///
    /// 读取任务暂停（输出侧背压、让出）期间内核仍在往池里取 buffer 装这条连接的
    /// 数据；到阈值就停止接收，数据留在 socket 缓冲里。没有这一层，一个只发不收
    /// 的客户端就能吃光整个池，其余连接全部拿不到 buffer。
    pub per_connection_unclaimed_buffer_threshold: usize,
    /// 单连接已收到、还没处理的字节上限，按整帧计（含长度头），也包括 `BLPOP`
    /// 阻塞期间继续收下的数据。超过即按协议错误关连接。
    ///
    /// 跨越多个 provided buffer 的帧要在这里攒齐，所以它同时是单个请求帧的大小上限。
    /// 默认值容得下一个带最大 bulk（[`MAX_BULK_LENGTH`]）的请求。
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
    high: usize,
    low: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("低水位 {low} 必须低于高水位 {high}")]
pub struct InvertedWatermarks {
    pub high: usize,
    pub low: usize,
}

impl Watermarks {
    pub const fn new(high: usize, low: usize) -> Result<Self, InvertedWatermarks> {
        if low < high {
            Ok(Self { high, low })
        } else {
            Err(InvertedWatermarks { high, low })
        }
    }

    /// 占用变为 `used` 后，原先 `was_open` 的闸门是否开着。
    pub fn next_open(self, was_open: bool, used: usize) -> bool {
        if was_open {
            used < self.high
        } else {
            used <= self.low
        }
    }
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
        at_least_one(
            "per_connection_unclaimed_buffer_threshold",
            self.per_connection_unclaimed_buffer_threshold,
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

impl Default for BackpressureLimits {
    fn default() -> Self {
        const PER_CONNECTION_OUTPUT: Watermarks = valid(Watermarks::new(256 * 1024, 64 * 1024));
        const GLOBAL_OUTPUT: Watermarks =
            valid(Watermarks::new(256 * 1024 * 1024, 224 * 1024 * 1024));
        Self {
            per_connection_output: PER_CONNECTION_OUTPUT,
            per_connection_unclaimed_buffer_threshold: 8,
            per_connection_input_limit: MAX_BULK_LENGTH + 1024 * 1024,
            per_connection_queued_command_limit: 16 * 1024,
            per_connection_queued_byte_limit: 16 * 1024 * 1024,
            global_output: GLOBAL_OUTPUT,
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
    use super::{BackpressureLimits, ConfigError, InvertedWatermarks, ServerConfig, Watermarks};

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
        for (high, low) in [(0, 0), (8, 8), (8, 9)] {
            assert_eq!(
                Watermarks::new(high, low),
                Err(InvertedWatermarks { high, low })
            );
        }
        assert!(Watermarks::new(1, 0).is_ok());
    }

    #[test]
    fn hysteresis_uses_the_previous_gate_state() {
        let watermarks = Watermarks::new(100, 50).unwrap();
        for used in [0, 49, 50, 51, 99, 100, 101, usize::MAX] {
            assert_eq!(watermarks.next_open(true, used), used < 100);
            assert_eq!(watermarks.next_open(false, used), used <= 50);
        }
    }
}
