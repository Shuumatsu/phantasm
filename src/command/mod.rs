//! 命令层：把请求帧变成已校验的命令。
//!
//! 只做命令名识别与参数形状校验，不碰存储也不碰连接状态，因此命令矩阵的正确性
//! 可以完全用纯函数覆盖，解析失败与执行失败在类型上也是分开的。
//!
//! 执行在 server 层：非阻塞命令同步打 [`crate::store`]，`BLPOP` 与
//! `MULTI`/`EXEC`/`DISCARD` 需要连接状态。

mod error;
mod name;
mod parsed;

pub use error::CommandError;
pub use name::CommandName;
pub use parsed::{Arguments, BlockingTimeout, Command, parse_command};
