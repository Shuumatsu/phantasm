//! engine 各层共用的词汇：门面、站点与 shard 都以它们为输入或输出，它们不依赖 engine 的其他模块。
//!
//! - 操作（`operation`）：单键操作、拥有的操作与结果。
//! - 单元（`unit`）：调用方在 `Unit` 上按调用顺序记下单键操作，提交之前不触及 engine；提交时交出
//!   `Operations`，前两个操作各占一个字段，更多的放在堆上。
//! - 单元地址（`unit_address`）：待定单元在协调者表里的位置，即协调者的核号、槽位与代数。消息与
//!   shard 上的等待者都以它指向待定单元。
//! - 路由（`routing`）：`shard_of` 给出键所属的 shard；协调者据此把单元拆分成各 shard 上的部分，
//!   结果到齐之后排回调用顺序。
//! - 延后的 waker（`deferred_wakers`）：状态转移把 waker 收进 `DeferredWakers` 交回，放回借用之后
//!   再处理：经 `deferred_wakers::transition`，或者由已经持有借用的一方调用
//!   `apply_after_releasing`。

pub(super) mod deferred_wakers;
pub(super) mod operation;
pub(super) mod routing;
pub(super) mod unit;
pub(super) mod unit_address;
