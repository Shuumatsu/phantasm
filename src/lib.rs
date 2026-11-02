//! 每核一线程的 io_uring 异步 KV 服务器。
//!
//! # 跨模块不变量
//!
//! 1. 同一连接内，响应顺序 == 请求顺序：每连接只有一个读取任务，经请求序列器
//!    （`redis::Sequencer`）按序处理帧。单元没有当场完成时，序列器等它完成之后才处理下一帧，
//!    所以每连接至多一个挂起的单元。
//! 2. 内核引用或交出的资源始终有拥有者：SQE 引用的缓冲与 socket 由操作持有到最终完成
//!    事件被收割，reactor 析构时则持有到全部请求取消；完成事件交出的 provided buffer 与 fd
//!    在收割时立即被接管。
//! 3. 连接结束时归还它的连接名额与输出占用；挂起单元的句柄随之析构：阻塞弹出取消等待，
//!    其余单元的结果丢弃。
//! 4. 每个核拥有一个 shard，每个键的数据只在它所属的 shard；核之间只经邮箱传递消息，消息只含
//!    拥有的数据。

pub mod config;
pub mod engine;
pub mod redis;
pub mod runtime;
pub mod server;
pub mod vll;

mod net;
mod slots;

/// 服务器、基准与测试都在进程内运行各核的线程，分配器在此选定，三者共用。键的数据在属主核
/// 分配，经邮箱传到连接所在的核之后释放；mimalloc 以每线程堆承接这种跨核释放：释放方以 CAS 把块
/// 推进所在页的跨线程链表，属主核之后收回，两边都不加锁。
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(test)]
mod simulation;
