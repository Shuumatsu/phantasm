//! 命令面：把请求参数变成已校验的请求。
//!
//! 只做命令名识别与参数形状校验，不碰存储、不碰连接状态、也不依赖 RESP 的帧
//! 类型，因此命令矩阵的正确性可以完全用纯函数覆盖，解析失败与执行失败在类型上
//! 也是分开的。

mod error;
mod name;
mod parsed;

pub use parsed::{Borrowed, Command, Owned, Payload, Request, TransactionControl, parse_request};
