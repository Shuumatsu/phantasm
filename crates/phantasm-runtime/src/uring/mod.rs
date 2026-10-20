//! 本线程的 io_uring reactor：环、登记的操作与 provided buffer 池，连同核间唤醒的投递。reactor 是
//! thread_local，由事件循环安装与驱动。
//!
//! 交出的接口按使用者分两组：
//!
//! - socket 操作（`net`）：单发与多发操作的提交，SQE 的安全条件由调用方担保；停下之后自动重新
//!   提交的多发事件流（`RearmingMultiShot`）；provided buffer 的租约与放行闸门。
//! - 事件循环与核组：安装与驱动 reactor，加入核组，投递唤醒。
//!
//! 对外公开环与 provided buffer 池的尺寸（[`IoUringConfig`]）、provided buffer 的租约
//! （[`ProvidedBufferLease`]）与本线程 reactor 的快照（[`snapshot`]、[`tracked_operation_count`]）。

mod completion;
mod multi_shot;
mod operation_table;
mod provided_buffers;
mod reactor;
mod rearm;
mod single_shot;
#[cfg(test)]
pub(super) mod testing;
mod wake;

pub(crate) use multi_shot::{MultiShot, ResultKind};
pub(crate) use provided_buffers::PROVIDED_BUFFER_GROUP;
pub use provided_buffers::{
    MAX_PROVIDED_BUFFER_COUNT, ProvidedBufferConfigError, ProvidedBufferLease,
};
#[cfg(test)]
pub(crate) use reactor::leased_provided_buffer_count;
pub(super) use reactor::{DriveError, ReactorGuard, Wait, drive, install, join, submit_wake};
pub use reactor::{
    IoUringConfig, IoUringConfigError, UringSnapshot, snapshot, tracked_operation_count,
};
pub(crate) use reactor::{start_multi_shot, start_single_shot, wait_for_provided_buffer_admission};
pub(crate) use rearm::{Arm, RearmingMultiShot};
pub use wake::WakeError;
pub(super) use wake::{Rings, wake_from_outside};
