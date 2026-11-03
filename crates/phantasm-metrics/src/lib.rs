//! 跨核无锁共享内存指标表与无状态只读快照读取器。
//!
//! # 布局与并发协议
//!
//! 指标段由固定 128 字节的头部（`RawHeader`）与紧随其后的 `cores` 个 384 字节核槽位
//! （`RawCoreSlot`，128 字节对齐以避免伪共享及相邻缓存行预取串扰）连续拼成：
//!
//! - 全部字段均以原子整数存储，跨进程映射时不构造非原子共享引用。
//! - 每个核槽位只由所属核在事件循环轮末写入，以单写者奇偶序号 `seq` 保护：写入前将 `seq` 置为
//!   奇数并施加 `Release` 栅栏，写完全部字段后以 `Release` 存储推进为偶数；读取端在偶数序号
//!   前后核对一致即得到同一轮内的自洽快照，不阻塞写入端。
//! - 映射到文件路径时，先在同目录建立临时文件、`ftruncate` 定长、`MAP_SHARED | MAP_POPULATE`
//!   预缺页并写好头部，再原子 `rename` 到目标路径：重启覆盖时不截断旧 inode，外部读取进程不会触发
//!   `SIGBUS`；进程异常中止后文件保留最后一轮快照供事后排障。

use std::fs::{self, File, OpenOptions};
use std::hint;
use std::io::{self, Read as _};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};
use std::time::{SystemTime, UNIX_EPOCH};

use phantasm_core::redis::CommandName;
use phantasm_cores::CoreId;

pub const MAX_CORES: usize = 4096;

const MAGIC: u64 = u64::from_le_bytes(*b"PHNTSM01");
const LAYOUT_VERSION: u32 = 2;
const MAX_SEQLOCK_RETRIES: usize = 1024;
const PID_HEADER_OFFSET: usize = 12;
const HEADER_INSPECT_BYTES: usize = PID_HEADER_OFFSET + size_of::<u32>();

/// 协议层支持的命令种类数。
pub const COMMAND_COUNT: usize = CommandName::COUNT;

/// 按命令槽位下标排列的规范命令名（小写）。
pub const COMMAND_NAMES: [&str; COMMAND_COUNT] = CommandName::NAMES;

#[repr(C, align(128))]
struct RawHeader {
    magic: AtomicU64,
    layout_version: AtomicU32,
    pid: AtomicU32,
    cores: AtomicU32,
    command_count: AtomicU32,
    listen_port: AtomicU32,
    provided_buffers_per_core: AtomicU32,
    provided_buffer_size_bytes: AtomicU32,
    vll_bucket_bits: AtomicU32,
    max_connections: AtomicU64,
    output_high_watermark_bytes: AtomicU64,
    started_unix_nanos: AtomicU64,
    _reserved: [u8; 64],
}

#[repr(C, align(128))]
struct RawCoreSlot {
    seq: AtomicU64,
    updated_elapsed_nanos: AtomicU64,
    connected_clients: AtomicU64,
    connections_accepted_total: AtomicU64,
    output_buffer_bytes: AtomicU64,
    shard_keys: AtomicU64,
    blocked_clients: AtomicU64,
    units_local_fast_total: AtomicU64,
    units_local_contended_total: AtomicU64,
    units_remote_single_shard_total: AtomicU64,
    units_multi_shard_total: AtomicU64,
    pending_units: AtomicU64,
    vll_in_flight: AtomicU64,
    vll_queued: AtomicU64,
    vll_admitted_granted_total: AtomicU64,
    vll_admitted_queued_total: AtomicU64,
    vll_anchored_total: AtomicU64,
    vll_advanced_total: AtomicU64,
    vll_realignments_total: AtomicU64,
    vll_sweeps_total: AtomicU64,
    vll_sweep_scanned_total: AtomicU64,
    vll_sweep_granted_total: AtomicU64,
    vll_sweep_budget_exhausted_total: AtomicU64,
    vll_sweep_max_scanned: AtomicU64,
    mailbox_inbound_depth: AtomicU64,
    mailbox_outbound_segments: AtomicU64,
    provided_buffers_leased: AtomicU64,
    provided_buffers_enobufs_total: AtomicU64,
    event_loop_rounds_total: AtomicU64,
    event_loop_busy_nanos_total: AtomicU64,
    event_loop_max_round_nanos: AtomicU64,
    commands_rejected_total: AtomicU64,
    wrongtype_errors_total: AtomicU64,
    commands_total: [AtomicU64; COMMAND_COUNT],
    _reserved: [u8; 16],
}

const _: () = {
    assert!(size_of::<RawHeader>() == 128);
    assert!(size_of::<RawCoreSlot>() == 384);
    assert!(std::mem::offset_of!(RawHeader, magic) == 0);
    assert!(std::mem::offset_of!(RawHeader, pid) == PID_HEADER_OFFSET);
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deployment {
    pub cores: usize,
    pub listen_port: u16,
    pub provided_buffers_per_core: u16,
    pub provided_buffer_size_bytes: u32,
    /// 单核部署不启用 VLL，记为 `0`。
    pub vll_bucket_bits: u32,
    pub max_connections: u64,
    pub output_high_watermark_bytes: u64,
}

/// 指标段的静态头部信息。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsHeader {
    pub pid: u32,
    pub started_unix_nanos: u64,
    pub deployment: Deployment,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CoreSample {
    pub updated_elapsed_nanos: u64,
    pub connected_clients: u64,
    pub connections_accepted_total: u64,
    pub output_buffer_bytes: u64,
    pub shard_keys: u64,
    pub blocked_clients: u64,
    pub units_local_fast_total: u64,
    pub units_local_contended_total: u64,
    pub units_remote_single_shard_total: u64,
    pub units_multi_shard_total: u64,
    pub pending_units: u64,
    pub vll_in_flight: u64,
    pub vll_queued: u64,
    pub vll_admitted_granted_total: u64,
    pub vll_admitted_queued_total: u64,
    pub vll_anchored_total: u64,
    pub vll_advanced_total: u64,
    pub vll_realignments_total: u64,
    pub vll_sweeps_total: u64,
    pub vll_sweep_scanned_total: u64,
    pub vll_sweep_granted_total: u64,
    pub vll_sweep_budget_exhausted_total: u64,
    pub vll_sweep_max_scanned: u64,
    pub mailbox_inbound_depth: u64,
    pub mailbox_outbound_segments: u64,
    pub provided_buffers_leased: u64,
    pub provided_buffers_enobufs_total: u64,
    pub event_loop_rounds_total: u64,
    pub event_loop_busy_nanos_total: u64,
    pub event_loop_max_round_nanos: u64,
    pub commands_rejected_total: u64,
    pub wrongtype_errors_total: u64,
    pub commands_total: [u64; COMMAND_COUNT],
}

impl CoreSample {
    pub fn commands_processed_total(&self) -> u64 {
        self.commands_total.iter().sum()
    }
}

/// 单个核在某一轮结束时的完整快照。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CoreSnapshot {
    /// 已完成的发布代数（偶数）；`0` 表示该核尚未完成首轮发布。
    pub sequence: u64,
    /// 写入端在更新中途崩溃导致序号停留在奇数时为 `true`。
    pub interrupted: bool,
    pub sample: CoreSample,
}

/// 跨全部核汇总的集群级指标。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ClusterTotals {
    pub uptime_nanos: u64,
    pub connected_clients: u64,
    pub connections_accepted_total: u64,
    pub output_buffer_bytes: u64,
    pub shard_keys: u64,
    pub blocked_clients: u64,
    pub units_local_fast_total: u64,
    pub units_local_contended_total: u64,
    pub units_remote_single_shard_total: u64,
    pub units_multi_shard_total: u64,
    pub pending_units: u64,
    pub vll_in_flight: u64,
    pub vll_queued: u64,
    pub vll_admitted_granted_total: u64,
    pub vll_admitted_queued_total: u64,
    pub vll_anchored_total: u64,
    pub vll_advanced_total: u64,
    pub vll_realignments_total: u64,
    pub vll_sweeps_total: u64,
    pub vll_sweep_scanned_total: u64,
    pub vll_sweep_granted_total: u64,
    pub vll_sweep_budget_exhausted_total: u64,
    pub vll_sweep_max_scanned: u64,
    pub mailbox_inbound_depth: u64,
    pub mailbox_outbound_segments: u64,
    pub provided_buffers_leased: u64,
    pub provided_buffers_enobufs_total: u64,
    pub event_loop_rounds_total: u64,
    pub event_loop_busy_nanos_total: u64,
    pub event_loop_max_round_nanos: u64,
    pub commands_rejected_total: u64,
    pub wrongtype_errors_total: u64,
    pub commands_total: [u64; COMMAND_COUNT],
}

impl ClusterTotals {
    pub fn commands_processed_total(&self) -> u64 {
        self.commands_total.iter().sum()
    }
}

/// 一次完整读取得到的服务指标快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSnapshot {
    pub header: MetricsHeader,
    pub process_alive: bool,
    pub cores: Vec<CoreSnapshot>,
}

impl ClusterSnapshot {
    pub fn totals(&self) -> ClusterTotals {
        let mut totals = ClusterTotals::default();
        for core in self.cores.iter().map(|core| &core.sample) {
            totals.uptime_nanos = totals.uptime_nanos.max(core.updated_elapsed_nanos);
            totals.connected_clients += core.connected_clients;
            totals.connections_accepted_total += core.connections_accepted_total;
            totals.output_buffer_bytes += core.output_buffer_bytes;
            totals.shard_keys += core.shard_keys;
            totals.blocked_clients += core.blocked_clients;
            totals.units_local_fast_total += core.units_local_fast_total;
            totals.units_local_contended_total += core.units_local_contended_total;
            totals.units_remote_single_shard_total += core.units_remote_single_shard_total;
            totals.units_multi_shard_total += core.units_multi_shard_total;
            totals.pending_units += core.pending_units;
            totals.vll_in_flight += core.vll_in_flight;
            totals.vll_queued += core.vll_queued;
            totals.vll_admitted_granted_total += core.vll_admitted_granted_total;
            totals.vll_admitted_queued_total += core.vll_admitted_queued_total;
            totals.vll_anchored_total += core.vll_anchored_total;
            totals.vll_advanced_total += core.vll_advanced_total;
            totals.vll_realignments_total += core.vll_realignments_total;
            totals.vll_sweeps_total += core.vll_sweeps_total;
            totals.vll_sweep_scanned_total += core.vll_sweep_scanned_total;
            totals.vll_sweep_granted_total += core.vll_sweep_granted_total;
            totals.vll_sweep_budget_exhausted_total += core.vll_sweep_budget_exhausted_total;
            totals.vll_sweep_max_scanned =
                totals.vll_sweep_max_scanned.max(core.vll_sweep_max_scanned);
            totals.mailbox_inbound_depth += core.mailbox_inbound_depth;
            totals.mailbox_outbound_segments += core.mailbox_outbound_segments;
            totals.provided_buffers_leased += core.provided_buffers_leased;
            totals.provided_buffers_enobufs_total += core.provided_buffers_enobufs_total;
            totals.event_loop_rounds_total += core.event_loop_rounds_total;
            totals.event_loop_busy_nanos_total += core.event_loop_busy_nanos_total;
            totals.event_loop_max_round_nanos = totals
                .event_loop_max_round_nanos
                .max(core.event_loop_max_round_nanos);
            totals.commands_rejected_total += core.commands_rejected_total;
            totals.wrongtype_errors_total += core.wrongtype_errors_total;
            for (sum, &count) in totals.commands_total.iter_mut().zip(&core.commands_total) {
                *sum += count;
            }
        }
        totals
    }
}
