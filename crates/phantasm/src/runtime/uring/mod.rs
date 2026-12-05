//! 本线程的 io_uring reactor：环、登记的操作与 provided buffer 池，连同核间唤醒的投递。reactor 是
//! thread_local，由事件循环安装与驱动。
//!
//! 交出的接口按使用者分两组：
//!
//! - socket 操作（`net`）：单发与多发操作的提交，SQE 的安全条件由调用方担保；停下之后自动重新
//!   提交的多发事件流（`RearmingMultiShot`）；provided buffer 的租约与放行闸门。
//! - 事件循环与核组（`runtime`）：安装与驱动 reactor，加入核组，投递唤醒。
//!
//! 对外只公开环与 provided buffer 池的尺寸（[`IoUringConfig`]）。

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
pub use provided_buffers::{MAX_PROVIDED_BUFFER_COUNT, ProvidedBufferConfigError};
pub(crate) use provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBufferLease};
pub(super) use reactor::{DriveError, ReactorGuard, Wait, drive, install, join, submit_wake};
pub use reactor::{IoUringConfig, IoUringConfigError};
pub(crate) use reactor::{
    UringSnapshot, snapshot, start_multi_shot, start_single_shot,
    wait_for_provided_buffer_admission,
};
#[cfg(test)]
pub(crate) use reactor::{leased_provided_buffer_count, tracked_operation_count};
pub(crate) use rearm::{Arm, RearmingMultiShot};
pub use wake::WakeError;
pub(super) use wake::{Rings, wake_from_outside};
