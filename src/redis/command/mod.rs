//! 只做命令名识别与参数形状校验：不碰存储、连接状态与 RESP 帧类型。

mod error;
mod name;
mod parsed;

pub(crate) use name::CommandName;
pub(crate) use parsed::BlockingTimeout;
pub(super) use parsed::{
    BorrowedCommand, Command, OwnedCommand, Request, TransactionControl, parse_request,
};
