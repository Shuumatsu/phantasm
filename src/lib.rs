//! phantasm —— 单线程 io_uring 异步 KV 服务器。
//!
//! # 平台切分
//!
//! `protocol` / `command` / `store` 不依赖任何 IO 类型，在 macOS 上即可完整
//! 测试与 fuzz；`runtime` / `net` / `server` 需要 io_uring，仅在 Linux 上编译。
//! 这条边界是刻意划死的，因此宿主机上的 `just test` 覆盖绝大部分正确性逻辑。
//!
//! # 不变量
//!
//! 破坏其中任何一条都表现为难查的协议错乱或内存问题。
//!
//! 1. 同一连接内，响应顺序 == 请求顺序。由"每连接单个读取任务顺序处理帧"
//!    结构性保证，不依赖序号或重排缓冲。
//! 2. 每个请求恰好产出一个顶层 RESP 值（`MULTI` 排队期是 `+QUEUED`，`EXEC`
//!    是一个数组）。debug 构建下由 [`protocol::ResponseEncoder`] 断言。
//! 3. 存进 [`store`] 的字节一定是新分配的副本，绝不引用 io_uring 的 provided
//!    buffer。由 `store` 的写入方法只接受 `&[u8]` 强制。
//! 4. 请求帧不逃逸出它所属的那一批处理。由 [`protocol::RequestFrame`] 的生命
//!    周期参数强制，因此参数切片是真正的零拷贝。
//! 5. 一个连接同一时刻最多一个在飞的 `send`，否则短写会导致乱序。
//! 6. 任何可能长时间阻塞的 await 之前必须先 flush 输出，否则客户端拿不到它正
//!    在等的响应，形成死锁。
//! 7. 完成事件交出的资源在收割时立即被拥有所有权的值接管：provided buffer 包成
//!    租约，drop 时回到缓冲池；accept 出的 fd 包成 `OwnedFd`，drop 时关闭。不存在
//!    游离的 buffer id 或 fd。

pub mod command;
pub mod config;
#[cfg(target_os = "linux")]
pub mod net;
pub mod protocol;
pub mod runtime;
pub mod server;
pub mod store;
