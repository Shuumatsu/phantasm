//! 基于 io_uring 的套接字。
//!
//! 这一层把 `uring::submit_single_shot` / `uring::submit_multi_shot` 的 unsafe 契约
//! （"SQE 里的指针必须指向随操作一起移动的资源"，多发操作则不得引用任何用户内存）
//! 收敛成若干安全接口。unsafe 只出现在这里，且每一处都紧邻它所描述的那个指针。
//!
//! # 关于关闭 fd
//!
//! 操作在飞时关闭 fd 是安全的：io_uring 在提交时就取得了 `struct file` 的引用，
//! `close(2)` 不会让内核的操作失效；而完成事件是按 `user_data` 路由的，不按 fd，
//! 所以 fd 号被新连接复用也不会串。
//!
//! 反过来，内核持有的引用也让 socket 活到操作结束为止：多发操作仍在运行时，
//! `close(2)` 不会真正关闭 socket——连接不断开，监听端口不释放。所以
//! [`Receiver`] 与 [`Acceptor`] drop 时请求取消。
//!
//! 这些结论对**直接描述符**（`IOSQE_FIXED_FILE` 的文件表槽位）不成立——复用槽位
//! 必须先确认该槽位上没有在飞操作。启用直接描述符时要重新审视这里。
//!
//! [`IOSQE_FIXED_FILE`]: io_uring::squeue::Flags::FIXED_FILE

mod acceptor;
mod listener;
mod receiver;
mod stream;

pub use acceptor::Acceptor;
pub use listener::TcpListener;
pub use receiver::Receiver;
pub use stream::TcpStream;
