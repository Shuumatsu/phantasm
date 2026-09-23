//! 服务器配置与各类限额。所有上界集中在此，便于压测统一调参。

use std::time::Duration;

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
    /// 单连接待发送响应的高水位：超过后停止处理该连接的新请求。
    pub per_connection_output_high_watermark: usize,
    /// 单连接待发送响应的低水位：降到此值以下才恢复处理（滞回，避免阈值抖动）。
    pub per_connection_output_low_watermark: usize,
    /// 单连接已收到、尚未处理的 provided buffer 块数上限。
    ///
    /// 读取任务暂停（输出侧背压、`BLPOP`、让出）期间内核仍在往池里取 buffer 装
    /// 这条连接的数据；到上限就停止接收，数据留在 socket 缓冲里。没有这一层，
    /// 一个只发不收的客户端就能吃光整个池，其余连接全部拿不到 buffer。
    pub per_connection_received_buffer_limit: usize,
    /// 单连接输入侧残留（跨 recv 的不完整帧尾巴）的上限。
    ///
    /// 必须大于 [`MAX_BULK_LENGTH`](crate::protocol::MAX_BULK_LENGTH)：跨越多个
    /// provided buffer 的大 `SET` 要在这里攒齐，上限设小了会把合法请求当成滥用。
    pub per_connection_input_limit: usize,
    /// 单连接 `MULTI` 事务队列的上限（条目数 / 字节数）。
    pub per_connection_queued_command_limit: usize,
    pub per_connection_queued_byte_limit: usize,

    /// 全局待发送响应字节总量上限。
    pub global_output_byte_limit: usize,

    /// 单次任务轮询里最多处理的帧数；到点就 `yield`。
    ///
    /// 这是唯一的 CPU 维度公平机制：内存限额挡不住"一个连接发来一百万条命令的
    /// 流水线在一次轮询里跑完，其余连接全饿死"。
    pub max_frames_per_poll: usize,
    /// 单次任务轮询里最多产出的响应字节数；与上一项同为 yield 触发条件。
    pub max_response_bytes_per_poll: usize,
}

/// io_uring 的环与缓冲池尺寸。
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

impl Default for BackpressureLimits {
    fn default() -> Self {
        Self {
            per_connection_output_high_watermark: 256 * 1024,
            per_connection_output_low_watermark: 64 * 1024,
            per_connection_received_buffer_limit: 8,
            per_connection_input_limit: crate::protocol::MAX_BULK_LENGTH + 1024 * 1024,
            per_connection_queued_command_limit: 16 * 1024,
            per_connection_queued_byte_limit: 16 * 1024 * 1024,
            global_output_byte_limit: 256 * 1024 * 1024,
            max_frames_per_poll: 64,
            max_response_bytes_per_poll: 256 * 1024,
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

/// `BLPOP timeout 0` 表示无限阻塞。为了避免连接被永久挂住，仍然给一个上界。
pub const MAX_BLOCKING_TIMEOUT: Duration = Duration::from_secs(60 * 60 * 24);
