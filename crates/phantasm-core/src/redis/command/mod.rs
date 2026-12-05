//! 只做命令名识别与参数形状校验：不碰存储、连接状态与 RESP 帧类型。

mod error;
mod name;
mod parsed;

pub use name::CommandName;
pub use parsed::BlockingTimeout;
pub(super) use parsed::{
    BorrowedCommand, Command, OwnedCommand, Request, TransactionControl, parse_request,
};
