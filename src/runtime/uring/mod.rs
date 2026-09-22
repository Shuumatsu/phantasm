//! io_uring 专属层。
//!
//! 模块名用 `uring` 而不是 `io_uring`，以免与同名 crate 混淆。

mod operation;
mod reactor;

pub use operation::{Completion, SingleShot, StableResources};
pub(crate) use reactor::{
    Installed, in_flight_count, install, reap_completions, submit_and_wait, submit_single_shot,
};
