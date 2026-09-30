//! 单线程 io_uring 异步 KV 服务器。
//!
//! # 跨模块不变量
//!
//! 1. 同一连接内，响应顺序 == 请求顺序：每连接只有一个读取任务，按序处理帧。
//! 2. 内核引用或交出的资源始终有拥有者：SQE 引用的缓冲与 socket 由操作持有到最终完成
//!    事件被收割；完成事件交出的 provided buffer 与 fd 在收割时立即被接管。
//! 3. 连接收尾时归还它的连接名额、阻塞登记与输出占用。

pub mod config;
pub mod engine;
pub mod net;
pub mod redis;
pub mod runtime;
pub mod server;
