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

use phantasm_core::cores::CoreId;
use phantasm_core::engine::EngineSnapshot;
use phantasm_core::redis::{CommandName, ProtocolSnapshot};

use crate::config::{MAX_CORES, ServerConfig, has_non_empty_file_name};
use crate::runtime::EventLoopSnapshot;
use crate::runtime::mailbox::MailboxSnapshot;
use crate::runtime::uring::UringSnapshot;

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

/// 指标段的静态头部信息。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsHeader {
    pub pid: u32,
    pub cores: usize,
    pub listen_port: u16,
    pub provided_buffers_per_core: u16,
    pub provided_buffer_size_bytes: u32,
    /// 单核部署不启用 VLL，记为 `0`。
    pub vll_bucket_bits: u32,
    pub max_connections: u64,
    pub output_high_watermark_bytes: u64,
    pub started_unix_nanos: u64,
}

/// 单个核在某一轮结束时的完整快照。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CoreSnapshot {
    /// 已完成的发布代数（偶数）；`0` 表示该核尚未完成首轮发布。
    pub sequence: u64,
    /// 写入端在更新中途崩溃导致序号停留在奇数时为 `true`。
    pub interrupted: bool,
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

impl CoreSnapshot {
    pub fn commands_processed_total(&self) -> u64 {
        self.commands_total.iter().sum()
    }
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
        for core in &self.cores {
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

/// 读取共享内存指标文件失败的缘由。
#[derive(Debug, thiserror::Error)]
pub enum ReadMetricsError {
    #[error("无法打开或映射指标文件：{0}")]
    Io(#[from] io::Error),
    #[error("指标文件长度（{actual} 字节）小于头部长度（{minimum} 字节）")]
    TooSmall { actual: usize, minimum: usize },
    #[error("指标文件魔数不匹配")]
    BadMagic,
    #[error("指标布局版本不受支持：文件为 {actual}，当前读取器要求 {expected}")]
    UnsupportedVersion { actual: u32, expected: u32 },
    #[error("指标头部字段非法（核数 {cores}，命令数 {command_count}）")]
    InvalidHeader { cores: u32, command_count: u32 },
    #[error("指标文件长度截断：实际 {actual} 字节，按 {cores} 个核需要至少 {expected} 字节")]
    TruncatedSlots {
        cores: usize,
        actual: usize,
        expected: usize,
    },
}

/// 从共享内存指标文件路径无状态读取一份完整快照。
pub fn read_metrics(path: &Path) -> Result<ClusterSnapshot, ReadMetricsError> {
    let file = File::open(path)?;
    let actual_len = usize::try_from(file.metadata()?.len()).unwrap_or(usize::MAX);
    if actual_len < size_of::<RawHeader>() {
        return Err(ReadMetricsError::TooSmall {
            actual: actual_len,
            minimum: size_of::<RawHeader>(),
        });
    }
    let region = MappedRegion::map_readonly(&file, actual_len)?;
    read_from_region(region.start, region.len)
}

pub(super) struct CoreMetricsInput {
    pub(super) updated_elapsed_nanos: u64,
    pub(super) connected_clients: usize,
    pub(super) connections_accepted_total: u64,
    pub(super) output_buffer_bytes: usize,
    pub(super) engine: EngineSnapshot,
    pub(super) protocol: ProtocolSnapshot,
    pub(super) mailbox: MailboxSnapshot,
    pub(super) uring: UringSnapshot,
    pub(super) event_loop: EventLoopSnapshot,
}

#[derive(Debug, thiserror::Error)]
pub enum MetricsDestinationError {
    #[error("指标文件路径缺少文件名")]
    EmptyFileName,
    #[error("无法检查指标目标路径：{0}")]
    Io(#[from] io::Error),
    #[error("指标目标路径是符号链接，拒绝覆盖")]
    Symlink,
    #[error("指标目标路径不是常规文件，拒绝覆盖")]
    NotRegularFile,
    #[error("指标目标路径已存在非 phantasm 指标文件，拒绝覆盖")]
    ForeignFile,
    #[error("指标目标路径正由运行中的 phantasm 实例（pid {pid}）使用，拒绝覆盖")]
    ActiveInstance { pid: u32 },
}

pub(super) fn check_replaceable_destination(path: &Path) -> Result<(), MetricsDestinationError> {
    if !has_non_empty_file_name(path) {
        return Err(MetricsDestinationError::EmptyFileName);
    }
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(MetricsDestinationError::Io(error)),
    };
    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return Err(MetricsDestinationError::Symlink);
    }
    if !file_type.is_file() {
        return Err(MetricsDestinationError::NotRegularFile);
    }

    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) if error.raw_os_error() == Some(libc::ELOOP) => {
            return Err(MetricsDestinationError::Symlink);
        }
        Err(error) => return Err(MetricsDestinationError::Io(error)),
    };

    if !file.metadata()?.file_type().is_file() {
        return Err(MetricsDestinationError::NotRegularFile);
    }

    let mut prefix = [0_u8; HEADER_INSPECT_BYTES];
    match file.read_exact(&mut prefix) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(MetricsDestinationError::ForeignFile);
        }
        Err(error) => return Err(MetricsDestinationError::Io(error)),
    }

    let magic = u64::from_le_bytes(
        prefix[..size_of::<u64>()]
            .try_into()
            .expect("魔数切片长度固定为 8"),
    );
    if magic != MAGIC {
        return Err(MetricsDestinationError::ForeignFile);
    }

    let pid = u32::from_le_bytes(
        prefix[PID_HEADER_OFFSET..HEADER_INSPECT_BYTES]
            .try_into()
            .expect("进程号切片长度固定为 4"),
    );

    let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if locked != 0 {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::WouldBlock
            || error.raw_os_error() == Some(libc::EWOULDBLOCK)
        {
            return Err(MetricsDestinationError::ActiveInstance { pid });
        }
        return Err(MetricsDestinationError::Io(error));
    }
    let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };

    if is_process_alive(pid) {
        return Err(MetricsDestinationError::ActiveInstance { pid });
    }
    Ok(())
}

pub(super) struct StagedMetrics {
    metrics: Arc<ClusterMetrics>,
    publication: Option<StagedPublication>,
}

struct StagedPublication {
    temp: TempFileGuard,
    destination: PathBuf,
}

impl StagedMetrics {
    pub(super) fn stage(
        config: &ServerConfig,
        listen_port: u16,
    ) -> Result<Self, MetricsDestinationError> {
        let cores = config.cores;
        let len = region_len(cores);
        let initialize = |start: NonNull<u8>| {
            let header = unsafe { &*(start.as_ptr().cast::<RawHeader>()) };
            header.magic.store(MAGIC, Ordering::Relaxed);
            header
                .layout_version
                .store(LAYOUT_VERSION, Ordering::Relaxed);
            header.pid.store(std::process::id(), Ordering::Relaxed);
            header.cores.store(cores as u32, Ordering::Relaxed);
            header
                .command_count
                .store(COMMAND_COUNT as u32, Ordering::Relaxed);
            header
                .listen_port
                .store(u32::from(listen_port), Ordering::Relaxed);
            header.provided_buffers_per_core.store(
                u32::from(config.io_uring.provided_buffer_count),
                Ordering::Relaxed,
            );
            header.provided_buffer_size_bytes.store(
                u32::try_from(config.io_uring.provided_buffer_size).unwrap_or(u32::MAX),
                Ordering::Relaxed,
            );
            let bucket_bits = if cores == 1 {
                0
            } else {
                config.vll_bucket_bits
            };
            header.vll_bucket_bits.store(bucket_bits, Ordering::Relaxed);
            header
                .max_connections
                .store(config.max_connections as u64, Ordering::Relaxed);
            header
                .output_high_watermark_bytes
                .store(config.global_output.high() as u64, Ordering::Relaxed);
            header
                .started_unix_nanos
                .store(unix_now_nanos(), Ordering::Relaxed);
            fence(Ordering::Release);
        };

        let (region, lock_file, publication) = match &config.metrics_path {
            None => {
                let region = MappedRegion::map_anonymous(len, initialize)?;
                (region, None, None)
            }
            Some(path) => {
                check_replaceable_destination(path)?;
                let (region, lock_file, temp) =
                    MappedRegion::stage_shared_file(path, len, initialize)?;
                let publication = StagedPublication {
                    temp,
                    destination: path.clone(),
                };
                (region, Some(lock_file), Some(publication))
            }
        };
        let metrics = Arc::new(ClusterMetrics {
            region,
            _lock_file: lock_file,
            cores,
        });
        Ok(Self {
            metrics,
            publication,
        })
    }

    pub(super) fn handle(&self) -> Arc<ClusterMetrics> {
        Arc::clone(&self.metrics)
    }

    pub(super) fn publish(self) -> Result<Arc<ClusterMetrics>, MetricsDestinationError> {
        let Self {
            metrics,
            publication,
        } = self;
        metrics.mark_started();
        if let Some(mut publication) = publication {
            check_replaceable_destination(&publication.destination)?;
            fs::rename(publication.temp.path(), &publication.destination)?;
            publication.temp.disarm();
        }
        Ok(metrics)
    }
}

pub(super) struct ClusterMetrics {
    region: MappedRegion,
    _lock_file: Option<File>,
    cores: usize,
}

unsafe impl Send for ClusterMetrics {}
unsafe impl Sync for ClusterMetrics {}

impl ClusterMetrics {
    #[cfg(test)]
    pub(super) fn create(
        config: &ServerConfig,
        listen_port: u16,
    ) -> Result<Arc<Self>, MetricsDestinationError> {
        StagedMetrics::stage(config, listen_port)?.publish()
    }

    fn mark_started(&self) {
        let header = self.header();
        header.pid.store(std::process::id(), Ordering::Relaxed);
        header
            .started_unix_nanos
            .store(unix_now_nanos(), Ordering::Release);
    }

    /// 仅由 `core` 号核自己的线程调用。
    pub(super) fn publish_core(&self, core: CoreId, input: &CoreMetricsInput) {
        assert!(core.index() < self.cores, "核号超出指标槽位范围");
        let slot = self.slot(core.index());
        let odd = slot.seq.load(Ordering::Relaxed).wrapping_add(1);
        debug_assert_eq!(odd & 1, 1, "单写者进入更新时序号应为奇数");

        slot.seq.store(odd, Ordering::Relaxed);
        // 阻止后续字段的 Relaxed 存储在弱内存序架构（ARM64）上重排到奇数序号之前。
        fence(Ordering::Release);

        slot.updated_elapsed_nanos
            .store(input.updated_elapsed_nanos, Ordering::Relaxed);
        slot.connected_clients
            .store(input.connected_clients as u64, Ordering::Relaxed);
        slot.connections_accepted_total
            .store(input.connections_accepted_total, Ordering::Relaxed);
        slot.output_buffer_bytes
            .store(input.output_buffer_bytes as u64, Ordering::Relaxed);
        slot.shard_keys
            .store(input.engine.keys as u64, Ordering::Relaxed);
        slot.blocked_clients
            .store(input.engine.blocked_waiters as u64, Ordering::Relaxed);
        slot.units_local_fast_total
            .store(input.engine.units_local_fast, Ordering::Relaxed);
        slot.units_local_contended_total
            .store(input.engine.units_local_contended, Ordering::Relaxed);
        slot.units_remote_single_shard_total
            .store(input.engine.units_remote_single_shard, Ordering::Relaxed);
        slot.units_multi_shard_total
            .store(input.engine.units_multi_shard, Ordering::Relaxed);
        slot.pending_units
            .store(input.engine.pending_units as u64, Ordering::Relaxed);

        let vll = &input.engine.vll;
        slot.vll_in_flight
            .store(vll.in_flight as u64, Ordering::Relaxed);
        slot.vll_queued.store(vll.queued as u64, Ordering::Relaxed);
        slot.vll_admitted_granted_total
            .store(vll.admitted_granted, Ordering::Relaxed);
        slot.vll_admitted_queued_total
            .store(vll.admitted_queued, Ordering::Relaxed);
        slot.vll_anchored_total
            .store(vll.anchored, Ordering::Relaxed);
        slot.vll_advanced_total
            .store(vll.advanced, Ordering::Relaxed);
        slot.vll_realignments_total
            .store(input.engine.vll_realignments, Ordering::Relaxed);
        slot.vll_sweeps_total.store(vll.sweeps, Ordering::Relaxed);
        slot.vll_sweep_scanned_total
            .store(vll.sweep_scanned, Ordering::Relaxed);
        slot.vll_sweep_granted_total
            .store(vll.sweep_granted, Ordering::Relaxed);
        slot.vll_sweep_budget_exhausted_total
            .store(vll.sweep_budget_exhausted, Ordering::Relaxed);
        slot.vll_sweep_max_scanned
            .store(vll.sweep_max_scanned, Ordering::Relaxed);

        slot.mailbox_inbound_depth
            .store(input.mailbox.inbound_depth as u64, Ordering::Relaxed);
        slot.mailbox_outbound_segments
            .store(input.mailbox.outbound_segments as u64, Ordering::Relaxed);
        slot.provided_buffers_leased.store(
            input.uring.provided_buffers_leased as u64,
            Ordering::Relaxed,
        );
        slot.provided_buffers_enobufs_total.store(
            input.uring.provided_buffers_enobufs_total,
            Ordering::Relaxed,
        );
        slot.event_loop_rounds_total
            .store(input.event_loop.rounds, Ordering::Relaxed);
        slot.event_loop_busy_nanos_total
            .store(input.event_loop.busy_nanos_total, Ordering::Relaxed);
        slot.event_loop_max_round_nanos
            .store(input.event_loop.max_round_nanos, Ordering::Relaxed);

        slot.commands_rejected_total
            .store(input.protocol.rejected_commands, Ordering::Relaxed);
        slot.wrongtype_errors_total
            .store(input.protocol.wrongtype_errors, Ordering::Relaxed);
        for (target, &count) in slot.commands_total.iter().zip(&input.protocol.commands) {
            target.store(count, Ordering::Relaxed);
        }

        slot.seq.store(odd.wrapping_add(1), Ordering::Release);
    }

    #[cfg(test)]
    fn snapshot(&self) -> ClusterSnapshot {
        read_from_region(self.region.start, self.region.len).expect("进程内建立的指标区总是合法")
    }

    fn header(&self) -> &RawHeader {
        // SAFETY: 映射起始地址页对齐，长度至少包含 `RawHeader`，只含原子字段。
        unsafe { &*(self.region.start.as_ptr().cast::<RawHeader>()) }
    }

    fn slot(&self, index: usize) -> &RawCoreSlot {
        debug_assert!(index < self.cores);
        // SAFETY: `region_len(self.cores)` 保证了全部槽位落在映射内且满足 128 字节对齐。
        unsafe {
            let base = self
                .region
                .start
                .as_ptr()
                .add(size_of::<RawHeader>())
                .cast::<RawCoreSlot>();
            &*base.add(index)
        }
    }
}

const fn region_len(cores: usize) -> usize {
    size_of::<RawHeader>() + cores * size_of::<RawCoreSlot>()
}

fn read_from_region(start: NonNull<u8>, len: usize) -> Result<ClusterSnapshot, ReadMetricsError> {
    // SAFETY: 调用方已核对 `len >= size_of::<RawHeader>()` 且 `start` 来自页对齐的 `mmap`；
    // `RawHeader` 只含原子类型。
    let raw_header = unsafe { &*(start.as_ptr().cast::<RawHeader>()) };
    if raw_header.magic.load(Ordering::Acquire) != MAGIC {
        return Err(ReadMetricsError::BadMagic);
    }
    let version = raw_header.layout_version.load(Ordering::Relaxed);
    if version != LAYOUT_VERSION {
        return Err(ReadMetricsError::UnsupportedVersion {
            actual: version,
            expected: LAYOUT_VERSION,
        });
    }
    let cores_raw = raw_header.cores.load(Ordering::Relaxed);
    let command_count = raw_header.command_count.load(Ordering::Relaxed);
    if cores_raw == 0 || cores_raw as usize > MAX_CORES || command_count as usize != COMMAND_COUNT {
        return Err(ReadMetricsError::InvalidHeader {
            cores: cores_raw,
            command_count,
        });
    }
    let cores = cores_raw as usize;
    let expected_len = region_len(cores);
    if len < expected_len {
        return Err(ReadMetricsError::TruncatedSlots {
            cores,
            actual: len,
            expected: expected_len,
        });
    }

    let pid = raw_header.pid.load(Ordering::Relaxed);
    let header = MetricsHeader {
        pid,
        cores,
        listen_port: raw_header.listen_port.load(Ordering::Relaxed) as u16,
        provided_buffers_per_core: raw_header.provided_buffers_per_core.load(Ordering::Relaxed)
            as u16,
        provided_buffer_size_bytes: raw_header
            .provided_buffer_size_bytes
            .load(Ordering::Relaxed),
        vll_bucket_bits: raw_header.vll_bucket_bits.load(Ordering::Relaxed),
        max_connections: raw_header.max_connections.load(Ordering::Relaxed),
        output_high_watermark_bytes: raw_header
            .output_high_watermark_bytes
            .load(Ordering::Relaxed),
        started_unix_nanos: raw_header.started_unix_nanos.load(Ordering::Relaxed),
    };

    let mut snapshots = Vec::with_capacity(cores);
    for index in 0..cores {
        // SAFETY: 上面已核对 `len >= region_len(cores)`，每个槽位满足 128 字节对齐且只含原子字段。
        let slot = unsafe {
            let base = start
                .as_ptr()
                .add(size_of::<RawHeader>())
                .cast::<RawCoreSlot>();
            &*base.add(index)
        };
        snapshots.push(read_slot(slot));
    }

    Ok(ClusterSnapshot {
        header,
        process_alive: is_process_alive(pid),
        cores: snapshots,
    })
}

fn read_slot(slot: &RawCoreSlot) -> CoreSnapshot {
    for _ in 0..MAX_SEQLOCK_RETRIES {
        let before = slot.seq.load(Ordering::Acquire);
        if before & 1 != 0 {
            hint::spin_loop();
            continue;
        }
        let snapshot = load_slot_fields(slot, before, false);
        // 阻止前面各字段的 Relaxed 读取重排到第二次 `seq` 检查之后。
        fence(Ordering::Acquire);
        if slot.seq.load(Ordering::Relaxed) == before {
            return snapshot;
        }
        hint::spin_loop();
    }
    // 超过重试上限仍无法收敛（例如写入进程在奇数序号处崩溃中止）：返回带 `interrupted` 标记的快照，
    // 绝不死循环挂死读取端。
    let sequence = slot.seq.load(Ordering::Acquire);
    load_slot_fields(slot, sequence, true)
}

fn load_slot_fields(slot: &RawCoreSlot, sequence: u64, interrupted: bool) -> CoreSnapshot {
    CoreSnapshot {
        sequence,
        interrupted,
        updated_elapsed_nanos: slot.updated_elapsed_nanos.load(Ordering::Relaxed),
        connected_clients: slot.connected_clients.load(Ordering::Relaxed),
        connections_accepted_total: slot.connections_accepted_total.load(Ordering::Relaxed),
        output_buffer_bytes: slot.output_buffer_bytes.load(Ordering::Relaxed),
        shard_keys: slot.shard_keys.load(Ordering::Relaxed),
        blocked_clients: slot.blocked_clients.load(Ordering::Relaxed),
        units_local_fast_total: slot.units_local_fast_total.load(Ordering::Relaxed),
        units_local_contended_total: slot.units_local_contended_total.load(Ordering::Relaxed),
        units_remote_single_shard_total: slot
            .units_remote_single_shard_total
            .load(Ordering::Relaxed),
        units_multi_shard_total: slot.units_multi_shard_total.load(Ordering::Relaxed),
        pending_units: slot.pending_units.load(Ordering::Relaxed),
        vll_in_flight: slot.vll_in_flight.load(Ordering::Relaxed),
        vll_queued: slot.vll_queued.load(Ordering::Relaxed),
        vll_admitted_granted_total: slot.vll_admitted_granted_total.load(Ordering::Relaxed),
        vll_admitted_queued_total: slot.vll_admitted_queued_total.load(Ordering::Relaxed),
        vll_anchored_total: slot.vll_anchored_total.load(Ordering::Relaxed),
        vll_advanced_total: slot.vll_advanced_total.load(Ordering::Relaxed),
        vll_realignments_total: slot.vll_realignments_total.load(Ordering::Relaxed),
        vll_sweeps_total: slot.vll_sweeps_total.load(Ordering::Relaxed),
        vll_sweep_scanned_total: slot.vll_sweep_scanned_total.load(Ordering::Relaxed),
        vll_sweep_granted_total: slot.vll_sweep_granted_total.load(Ordering::Relaxed),
        vll_sweep_budget_exhausted_total: slot
            .vll_sweep_budget_exhausted_total
            .load(Ordering::Relaxed),
        vll_sweep_max_scanned: slot.vll_sweep_max_scanned.load(Ordering::Relaxed),
        mailbox_inbound_depth: slot.mailbox_inbound_depth.load(Ordering::Relaxed),
        mailbox_outbound_segments: slot.mailbox_outbound_segments.load(Ordering::Relaxed),
        provided_buffers_leased: slot.provided_buffers_leased.load(Ordering::Relaxed),
        provided_buffers_enobufs_total: slot.provided_buffers_enobufs_total.load(Ordering::Relaxed),
        event_loop_rounds_total: slot.event_loop_rounds_total.load(Ordering::Relaxed),
        event_loop_busy_nanos_total: slot.event_loop_busy_nanos_total.load(Ordering::Relaxed),
        event_loop_max_round_nanos: slot.event_loop_max_round_nanos.load(Ordering::Relaxed),
        commands_rejected_total: slot.commands_rejected_total.load(Ordering::Relaxed),
        wrongtype_errors_total: slot.wrongtype_errors_total.load(Ordering::Relaxed),
        commands_total: slot
            .commands_total
            .each_ref()
            .map(|counter| counter.load(Ordering::Relaxed)),
    }
}

fn is_process_alive(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    if pid <= 0 {
        return false;
    }
    // SAFETY: `sig == 0` 只做进程存在性检查，不投递任何信号。
    let rc = unsafe { libc::kill(pid, 0) };
    rc == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn unix_now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
        })
}

struct MappedRegion {
    start: NonNull<u8>,
    len: usize,
}

impl MappedRegion {
    fn map_anonymous(len: usize, init: impl FnOnce(NonNull<u8>)) -> io::Result<Self> {
        let address = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        let region = Self::from_raw(address, len)?;
        init(region.start);
        Ok(region)
    }

    fn stage_shared_file(
        path: &Path,
        len: usize,
        init: impl FnOnce(NonNull<u8>),
    ) -> Result<(Self, File, TempFileGuard), MetricsDestinationError> {
        static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

        let stem = path
            .file_name()
            .filter(|name| !name.is_empty())
            .ok_or(MetricsDestinationError::EmptyFileName)?;
        let parent = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut temp_name = std::ffi::OsString::from(".");
        temp_name.push(stem);
        temp_name.push(format!(".tmp.{}.{nonce}", std::process::id()));
        let temp_path = parent.join(temp_name);

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&temp_path)?;
        let cleanup = TempFileGuard::armed(temp_path);

        let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if locked != 0 {
            return Err(MetricsDestinationError::Io(io::Error::last_os_error()));
        }

        let truncated = unsafe { libc::ftruncate(file.as_raw_fd(), len as libc::off_t) };
        if truncated != 0 {
            return Err(MetricsDestinationError::Io(io::Error::last_os_error()));
        }

        let address = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                file.as_raw_fd(),
                0,
            )
        };
        let region = Self::from_raw(address, len)?;
        init(region.start);
        Ok((region, file, cleanup))
    }

    fn map_readonly(file: &File, len: usize) -> io::Result<Self> {
        let address = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        Self::from_raw(address, len)
    }

    fn from_raw(address: *mut libc::c_void, len: usize) -> io::Result<Self> {
        if address == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let start =
            NonNull::new(address.cast()).ok_or_else(|| io::Error::other("mmap 返回了空地址"))?;
        Ok(Self { start, len })
    }
}

impl Drop for MappedRegion {
    fn drop(&mut self) {
        // SAFETY: 映射由 `MappedRegion` 建立，只在这里解除。
        unsafe { libc::munmap(self.start.as_ptr().cast(), self.len) };
    }
}

struct TempFileGuard {
    path: Option<std::path::PathBuf>,
}

impl TempFileGuard {
    fn armed(path: std::path::PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> &Path {
        self.path.as_deref().expect("临时文件路径仍在保护中")
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};

    use phantasm_core::cores::CoreId;
    use phantasm_core::engine::EngineSnapshot;
    use phantasm_core::redis::{CommandName, ProtocolSnapshot};
    use phantasm_core::vll::VllSnapshot;

    use super::{
        COMMAND_COUNT, ClusterMetrics, CoreMetricsInput, LAYOUT_VERSION, MetricsDestinationError,
        ReadMetricsError, StagedMetrics, check_replaceable_destination, read_metrics,
    };
    use crate::config::ServerConfig;
    use crate::runtime::EventLoopSnapshot;
    use crate::runtime::mailbox::MailboxSnapshot;
    use crate::runtime::uring::UringSnapshot;

    fn temp_metrics_path(label: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "phantasm-metrics-test-{}-{label}-{id}.shm",
            std::process::id()
        ))
    }

    fn sample_input(seed: u64) -> CoreMetricsInput {
        let mut commands = [0; COMMAND_COUNT];
        commands[CommandName::Get.index()] = seed * 10;
        commands[CommandName::Set.index()] = seed * 5;
        CoreMetricsInput {
            updated_elapsed_nanos: seed * 1_000_000,
            connected_clients: seed as usize,
            connections_accepted_total: seed * 2,
            output_buffer_bytes: (seed * 64) as usize,
            engine: EngineSnapshot {
                keys: (seed * 3) as usize,
                blocked_waiters: 1,
                pending_units: 2,
                units_local_fast: seed * 100,
                units_local_contended: seed * 4,
                units_remote_single_shard: seed * 6,
                units_multi_shard: seed * 2,
                vll_realignments: seed,
                vll: VllSnapshot {
                    in_flight: 2,
                    queued: 1,
                    admitted_granted: seed * 7,
                    admitted_queued: seed * 3,
                    anchored: seed,
                    advanced: seed,
                    sweeps: seed * 2,
                    sweep_scanned: seed * 9,
                    sweep_granted: seed,
                    sweep_budget_exhausted: 1,
                    sweep_max_scanned: 5,
                },
            },
            protocol: ProtocolSnapshot {
                commands,
                rejected_commands: seed,
                wrongtype_errors: 2,
            },
            mailbox: MailboxSnapshot {
                inbound_depth: seed as usize,
                outbound_segments: (seed * 2) as usize,
            },
            uring: UringSnapshot {
                provided_buffers_leased: (seed * 2) as usize,
                provided_buffers_enobufs_total: seed,
            },
            event_loop: EventLoopSnapshot {
                rounds: seed * 50,
                busy_nanos_total: seed * 400_000,
                max_round_nanos: seed * 25_000,
            },
        }
    }

    fn exited_pid() -> u32 {
        let mut child = Command::new("true").spawn().expect("启动短命子进程");
        let pid = child.id();
        let _ = child.wait();
        pid
    }

    #[test]
    fn shared_file_round_trips_and_atomic_replace_preserves_existing_mapping() {
        let path = temp_metrics_path("roundtrip");
        let config = ServerConfig {
            cores: 2,
            metrics_path: Some(path.clone()),
            ..ServerConfig::default()
        };
        let first = ClusterMetrics::create(&config, 6380).unwrap();
        first.publish_core(CoreId::new(0), &sample_input(1));
        first.publish_core(CoreId::new(1), &sample_input(2));

        let external = read_metrics(&path).unwrap();
        assert_eq!(external, first.snapshot());
        assert!(external.process_alive);
        assert_eq!(external.header.cores, 2);
        assert_eq!(external.header.listen_port, 6380);
        let totals = external.totals();
        assert_eq!(totals.shard_keys, 9);
        assert_eq!(totals.vll_realignments_total, 3);
        assert_eq!(totals.commands_total[CommandName::Get.index()], 30);

        let existing_reader_file = fs::File::open(&path).unwrap();
        let existing_len = usize::try_from(existing_reader_file.metadata().unwrap().len()).unwrap();
        let old_reader_mapping =
            super::MappedRegion::map_readonly(&existing_reader_file, existing_len).unwrap();
        let dead_pid = exited_pid();
        first.header().pid.store(dead_pid, Ordering::Release);
        drop(first);

        let second = ClusterMetrics::create(&config, 6381).unwrap();
        second.publish_core(CoreId::new(0), &sample_input(5));
        let old_snapshot =
            super::read_from_region(old_reader_mapping.start, old_reader_mapping.len).unwrap();
        assert_eq!(old_snapshot.header.listen_port, 6380);
        assert_eq!(read_metrics(&path).unwrap().header.listen_port, 6381);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn reader_rejects_corrupt_files_and_flags_interrupted_writes_without_spinning_forever() {
        let path = temp_metrics_path("corrupt");
        fs::write(&path, b"short").unwrap();
        assert!(matches!(
            read_metrics(&path),
            Err(ReadMetricsError::TooSmall { .. })
        ));

        fs::write(&path, [0_u8; 128]).unwrap();
        assert!(matches!(
            read_metrics(&path),
            Err(ReadMetricsError::BadMagic)
        ));
        fs::remove_file(&path).unwrap();

        let config = ServerConfig {
            cores: 1,
            metrics_path: Some(path.clone()),
            ..ServerConfig::default()
        };
        let metrics = ClusterMetrics::create(&config, 6380).unwrap();
        metrics.slot(0).seq.store(3, Ordering::Release);
        let snapshot = read_metrics(&path).unwrap();
        assert!(snapshot.cores[0].interrupted);
        assert_eq!(snapshot.cores[0].sequence, 3);

        metrics
            .header()
            .layout_version
            .store(LAYOUT_VERSION + 1, Ordering::Release);
        assert!(matches!(
            read_metrics(&path),
            Err(ReadMetricsError::UnsupportedVersion { .. })
        ));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn destination_policy_protects_foreign_files_symlinks_and_active_instances() {
        let foreign = temp_metrics_path("foreign");
        let original_bytes = b"important user content that must remain intact";
        fs::write(&foreign, original_bytes).unwrap();
        let foreign_config = ServerConfig {
            cores: 1,
            metrics_path: Some(foreign.clone()),
            ..ServerConfig::default()
        };
        assert!(matches!(
            StagedMetrics::stage(&foreign_config, 6380),
            Err(MetricsDestinationError::ForeignFile)
        ));
        assert_eq!(fs::read(&foreign).unwrap(), original_bytes);
        let _ = fs::remove_file(&foreign);

        let target = temp_metrics_path("symlink-target");
        let link = temp_metrics_path("symlink");
        fs::write(&target, b"target").unwrap();
        symlink(&target, &link).unwrap();
        assert!(matches!(
            check_replaceable_destination(&link),
            Err(MetricsDestinationError::Symlink)
        ));
        assert_eq!(fs::read(&target).unwrap(), b"target");
        let _ = fs::remove_file(&link);
        let _ = fs::remove_file(&target);

        let active_path = temp_metrics_path("active");
        let active_config = ServerConfig {
            cores: 1,
            metrics_path: Some(active_path.clone()),
            ..ServerConfig::default()
        };
        let active = ClusterMetrics::create(&active_config, 6380).unwrap();
        let this_pid = std::process::id();
        assert!(matches!(
            StagedMetrics::stage(&active_config, 6381),
            Err(MetricsDestinationError::ActiveInstance { pid }) if pid == this_pid
        ));
        assert_eq!(read_metrics(&active_path).unwrap().header.listen_port, 6380);

        let fake_dead_pid = exited_pid();
        active.header().pid.store(fake_dead_pid, Ordering::Release);
        assert!(
            matches!(
                StagedMetrics::stage(&active_config, 6382),
                Err(MetricsDestinationError::ActiveInstance { pid }) if pid == fake_dead_pid
            ),
            "持有排他文件锁时即便头部 PID 已失效仍拒绝覆盖"
        );
        drop(active);

        let replaced = ClusterMetrics::create(&active_config, 6383).unwrap();
        assert_eq!(read_metrics(&active_path).unwrap().header.listen_port, 6383);
        drop(replaced);
        let _ = fs::remove_file(&active_path);
    }

    #[test]
    fn dropping_staged_metrics_leaves_destination_untouched_and_cleans_temp_file() {
        let dir = std::env::temp_dir().join(format!(
            "phantasm-staged-cleanup-{}-{}",
            std::process::id(),
            exited_pid()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("metrics.shm");
        let config = ServerConfig {
            cores: 1,
            metrics_path: Some(path.clone()),
            ..ServerConfig::default()
        };

        let staged = StagedMetrics::stage(&config, 6380).unwrap();
        assert!(!path.exists(), "暂存阶段不创建目标路径文件");
        assert_eq!(
            fs::read_dir(&dir).unwrap().count(),
            1,
            "暂存阶段只存在一个隐藏临时文件"
        );

        drop(staged);
        assert!(!path.exists());
        assert_eq!(
            fs::read_dir(&dir).unwrap().count(),
            0,
            "放弃暂存后临时文件已清理"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
