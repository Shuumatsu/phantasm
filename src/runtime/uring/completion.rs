//! 完成事件（CQE）的用户态表示，单发与多发操作共用。

use std::io;

/// 一个完成事件里我们关心的部分。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    /// 系统调用返回值，负数是 `-errno`。
    pub result: i32,
    /// `IORING_CQE_F_*` 标志位。多发操作用 `F_MORE` 表示后续还有事件，
    /// provided buffer 用高 16 位带回 buffer id。
    pub flags: u32,
}

impl Completion {
    /// 按系统调用约定解读结果。
    pub fn to_result(self) -> io::Result<u32> {
        if self.result < 0 {
            Err(io::Error::from_raw_os_error(-self.result))
        } else {
            Ok(self.result as u32)
        }
    }
}
