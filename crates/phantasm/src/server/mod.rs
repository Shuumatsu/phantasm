//! serving 层：每核一个绑核的线程，各自接受并服务落到本核的连接。
//!
//! # 结构
//!
//! 每个模块只依赖列表里排在它前面的模块：
//!
//! - `permits`：本核的连接名额。
//! - `outbox`：一条连接的读取与写出任务之间的响应缓冲，按本连接与本核的输出闸门记账。
//! - `sample`：本核各层的快照到共享内存指标样本（`phantasm_metrics::CoreSample`）的映射。
//! - `connection`：一条连接的读取与写出任务。读取任务管接收、帧数预算、停驻与期限，请求经
//!   protocol 层的序列器按序处理。
//! - `per_core`：一个核的服务：本核的状态、收件与扫描任务、接受循环。本核的状态归它，连接只取
//!   自己要的 engine、限额与输出闸门。
//! - `listen`：绑定各核的监听，为每个核启动线程；任何一个核退出时停下其余核。

mod connection;
mod listen;
mod outbox;
mod per_core;
mod permits;
mod placement;
mod sample;

pub use listen::{BindError, RunError, RunningServer, Server, StartError};
pub use per_core::CoreError;
