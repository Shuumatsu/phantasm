//! 事件循环。

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::time::Instant;

use crate::config::IoUringConfig;
use crate::runtime::uring::{self, DriveError, Wait};
use crate::runtime::{executor, timers};

/// 事件循环无法把 future 驱动到完成。
#[derive(Debug, thiserror::Error)]
pub enum EventLoopError {
    /// future 仍未完成，却再也没有东西能唤醒它。
    #[error("事件循环无事可等：没有待推进的任务、未结束的操作或定时器，但 future 仍未完成")]
    Stalled,
    #[error("io_uring_enter 失败：{0}")]
    Io(#[source] io::Error),
}

impl From<DriveError> for EventLoopError {
    fn from(error: DriveError) -> Self {
        match error {
            DriveError::NothingToWaitFor => Self::Stalled,
            DriveError::Io(error) => Self::Io(error),
        }
    }
}

/// 单线程事件循环。
///
/// 构造时在当前线程安装 reactor，drop 时卸载，因此 io_uring 操作只能在
/// [`block_on`](Self::block_on) 的调用栈内发起。
pub struct EventLoop {
    _reactor: uring::ReactorGuard,
}

impl EventLoop {
    pub fn new(config: &IoUringConfig) -> io::Result<Self> {
        Ok(Self {
            _reactor: uring::install(config)?,
        })
    }

    /// 驱动 `future` 直到完成，期间同时推进所有 [`spawn`] 出来的任务。
    ///
    /// # 一轮的顺序
    ///
    /// 1. 把上一轮让出的任务放回运行队列
    /// 2. 执行就绪任务，直到队列为空或用完本轮预算（见 [`run_ready_tasks`]）——这一步
    ///    登记 I/O 请求
    /// 3. 唤醒到期定时器
    /// 4. reactor 把请求装进 SQ，一次 `io_uring_enter` 提交整批，在允许时阻塞；SQ
    ///    装不下全部请求时不阻塞，剩下的下一轮接着提交
    /// 5. 收割完成事件，唤醒等待者（只入队，不执行）
    ///
    /// 第 4 步每轮只有一次系统调用，N 个连接的读写在同一次 enter 里提交。这是
    /// io_uring 在本服务里的主要收益来源，比任何零拷贝技巧都重要。
    ///
    /// 第 2 步在预算之内连同本轮新唤醒的任务一起执行，因此任务之间的唤醒（读取任务 →
    /// 写出任务）在同一轮内完成，一次请求-响应往返只需一次 enter。预算用完时剩下的
    /// 任务留在队列里，本轮的 enter 不阻塞，下一轮接着执行。
    ///
    /// [`spawn`]: executor::spawn
    /// [`run_ready_tasks`]: executor::run_ready_tasks
    pub fn block_on<F>(&mut self, future: F) -> Result<F::Output, EventLoopError>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let output = Rc::new(Cell::new(None));
        let sink = Rc::clone(&output);
        executor::spawn(async move { sink.set(Some(future.await)) }).detach();

        loop {
            executor::requeue_yielded_tasks();
            executor::run_ready_tasks();
            if let Some(output) = output.take() {
                return Ok(output);
            }

            timers::wake_expired(Instant::now());

            let permit = match (executor::has_runnable_tasks(), timers::next_deadline()) {
                (true, _) => Wait::Never,
                (false, Some(deadline)) => Wait::Until(deadline),
                (false, None) => Wait::Indefinitely,
            };
            uring::drive(permit)?;
        }
    }
}
