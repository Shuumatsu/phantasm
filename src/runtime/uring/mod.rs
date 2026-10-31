mod completion;
mod multi_shot;
mod operation_table;
mod provided_buffers;
mod reactor;
mod rearm;
mod single_shot;
#[cfg(test)]
pub(crate) mod testing;
mod wake;

pub use completion::Completion;
pub use multi_shot::{MultiShot, MultiShotEvent, ResultKind};
pub use provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBufferLease};
pub use reactor::IoUringConfig;
pub(crate) use reactor::{
    DriveError, ReactorGuard, Wait, drive, install, join, start_multi_shot, start_single_shot,
    submit_wake, wait_for_provided_buffer_admission,
};
#[cfg(test)]
pub(crate) use reactor::{leased_provided_buffer_count, tracked_operation_count};
pub(crate) use rearm::{Arm, RearmingMultiShot};
pub use single_shot::{SingleShot, StableResources};
pub(crate) use wake::{Rings, wake_from_outside};
