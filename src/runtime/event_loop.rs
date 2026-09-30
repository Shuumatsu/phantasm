use std::cell::Cell;
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::time::Instant;

use crate::config::IoUringConfig;
use crate::runtime::uring::{self, DriveError, Wait};
use crate::runtime::{executor, timers};

#[derive(Debug, thiserror::Error)]
pub enum EventLoopError {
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

pub struct EventLoop {
    _reactor: uring::ReactorGuard,
}

impl EventLoop {
    pub fn new(config: &IoUringConfig) -> io::Result<Self> {
        Ok(Self {
            _reactor: uring::install(config)?,
        })
    }

    /// 每轮只进入内核一次，本轮任务登记的 I/O 批量提交。本轮新唤醒的任务在同一轮内
    /// 执行，所以读取任务唤醒写出任务后，一次请求-响应往返只需一次 enter。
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

            let max_wait = match (
                executor::has_tasks_for_next_round(),
                timers::next_deadline(),
            ) {
                (true, _) => Wait::Never,
                (false, Some(deadline)) => Wait::Until(deadline),
                (false, None) => Wait::Indefinitely,
            };
            uring::drive(max_wait)?;
        }
    }
}
