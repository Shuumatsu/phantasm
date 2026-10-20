//! 每核一线程的 io_uring 异步 KV 服务器。
//!
//! # 跨模块不变量
//!
//! 1. 同一连接内，响应顺序 == 请求顺序：每连接只有一个读取任务，按序处理帧。单元没有当场
//!    完成时，读取任务等它完成之后才处理下一帧，所以每连接至多一个在途单元。
//! 2. 内核引用或交出的资源始终有拥有者：SQE 引用的缓冲与 socket 由操作持有到最终完成
//!    事件被收割，reactor 析构时则持有到全部请求取消；完成事件交出的 provided buffer 与 fd
//!    在收割时立即被接管。
//! 3. 连接收尾时归还它的连接名额与输出占用；在途单元的句柄随之析构：阻塞弹出撤销等待，
//!    其余单元的结果丢弃。
//! 4. 每个键的数据只在它所属的 shard；shard 之间只经邮箱传递消息，消息只含拥有的数据。

pub mod config;
pub mod engine;
pub mod net;
pub mod redis;
pub mod runtime;
pub mod server;

#[cfg(test)]
mod simulation;
