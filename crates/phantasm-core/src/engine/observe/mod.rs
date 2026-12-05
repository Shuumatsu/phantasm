//! 观察：站点在状态转移的关键位置调用 [`Observer`]，每个方法对应 `EventKind` 的一个同名变体。
//! 开启 `observe` 特性或在测试构建里，观察者把事件按执行的次序写进本线程的记录器（`recording`）；
//! 否则观察者不占空间，方法都是空操作（`silent`）。

#[cfg(any(test, feature = "observe"))]
mod recording;
#[cfg(not(any(test, feature = "observe")))]
mod silent;

#[cfg(any(test, feature = "observe"))]
pub(in crate::engine) use recording::Observer;
#[cfg(any(test, feature = "observe"))]
pub use recording::{Event, EventKind, Recorder};
#[cfg(not(any(test, feature = "observe")))]
pub(in crate::engine) use silent::Observer;
