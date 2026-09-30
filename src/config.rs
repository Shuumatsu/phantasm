use crate::redis::wire::MAX_BULK_LENGTH;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_address: std::net::SocketAddr,
    pub max_connections: usize,
    pub limits: Limits,
    pub io_uring: IoUringConfig,
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub per_connection_output: Watermarks,
    /// 单连接未取走的 provided buffer 块数到达此值即停止接收，数据留在 socket 缓冲里。
    /// 读取任务暂停期间内核仍在从共享池取 buffer，没有这个阈值，一个只发不收的客户端
    /// 就能吃光整个池。
    pub per_connection_unclaimed_buffer_threshold: usize,
    /// 单连接已收到、还没处理的字节上限，超过即关连接。跨越多个 provided buffer 的帧
    /// 在这里攒齐，所以它也是单个请求帧的大小上限。
    pub per_connection_unprocessed_input_limit: usize,
    pub transaction_queue: TransactionQueueLimits,

    pub global_output: Watermarks,

    /// 单次轮询最多处理的帧数，到点就让出。这是连接之间唯一的 CPU 公平机制，长流水线
    /// 不会饿死其余连接。
    pub max_frames_per_poll: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionQueueLimits {
    pub commands: usize,
    pub bytes: usize,
}

/// 带滞回的上限：占用到达 `high` 即停止放行，降到 `low` 才恢复。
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

    pub fn next_open(self, was_open: bool, used: usize) -> bool {
        if was_open {
            used < self.high
        } else {
            used <= self.low
        }
    }
}

#[derive(Debug, Clone)]
pub struct IoUringConfig {
    pub submission_queue_entries: u32,
    /// 多发操作的 CQE 远多于 SQE，必须显著大于提交队列。
    pub completion_queue_entries: u32,
    /// 内核要求是 2 的幂，且不超过 32768。
    pub provided_buffer_count: u16,
    pub provided_buffer_size: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{name} 必须至少为 1")]
    Zero { name: &'static str },
}

impl ServerConfig {
    /// io_uring 尺寸在建环时校验。
    pub fn validate(&self) -> Result<(), ConfigError> {
        at_least_one("max_connections", self.max_connections)?;
        self.limits.validate()
    }
}

impl Limits {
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

impl Default for Limits {
    fn default() -> Self {
        const PER_CONNECTION_OUTPUT: Watermarks = valid(Watermarks::new(256 * 1024, 64 * 1024));
        const GLOBAL_OUTPUT: Watermarks =
            valid(Watermarks::new(256 * 1024 * 1024, 224 * 1024 * 1024));
        Self {
            per_connection_output: PER_CONNECTION_OUTPUT,
            per_connection_unclaimed_buffer_threshold: 8,
            per_connection_unprocessed_input_limit: MAX_BULK_LENGTH + 1024 * 1024,
            transaction_queue: TransactionQueueLimits {
                commands: 16 * 1024,
                bytes: 16 * 1024 * 1024,
            },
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
            limits: Limits::default(),
            io_uring: IoUringConfig::default(),
        }
    }
}
