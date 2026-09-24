//! io_uring 专属层。
//!
//! 模块名用 `uring` 而不是 `io_uring`，以免与同名 crate 混淆。

mod multishot;
mod operation;
mod provided_buffers;
mod reactor;

pub use multishot::{MultiShot, MultiShotEvent, ResultKind};
pub use operation::{Completion, SingleShot, StableResources};
pub use provided_buffers::{PROVIDED_BUFFER_GROUP, ProvidedBuffer};
pub(crate) use reactor::{
    Installed, install, reap_completions, submit_and_wait, submit_multishot, submit_single_shot,
    wait_for_provided_buffers,
};
pub use reactor::{in_flight_count, provided_buffers_in_use};
