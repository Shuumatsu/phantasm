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
pub(crate) use provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBufferLease};
pub use reactor::IoUringConfig;
pub(super) use reactor::{DriveError, ReactorGuard, Wait, drive, install, join, submit_wake};
#[cfg(test)]
pub(crate) use reactor::{leased_provided_buffer_count, tracked_operation_count};
pub(crate) use reactor::{start_multi_shot, start_single_shot, wait_for_provided_buffer_admission};
pub(crate) use rearm::{Arm, RearmingMultiShot};
pub(super) use wake::{Rings, wake_from_outside};
