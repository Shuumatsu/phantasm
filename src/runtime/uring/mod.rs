//! io_uring 专属层。
//!
//! 模块名用 `uring` 而不是 `io_uring`，以免与同名 crate 混淆。

mod completion;
mod multi_shot;
mod operation_table;
mod provided_buffers;
mod reactor;
mod single_shot;

pub use completion::Completion;
pub use multi_shot::{MultiShot, MultiShotEvent, ResultKind};
pub use provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBuffer};
pub(crate) use reactor::{
    DriveError, ReactorGuard, Wait, drive, install, start_multi_shot, start_single_shot,
    wait_for_provided_buffers,
};
pub use reactor::{provided_buffers_in_use, tracked_operation_count};
pub use single_shot::{SingleShot, StableResources};
