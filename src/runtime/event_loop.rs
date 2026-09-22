//! 事件循环。

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::time::Instant;

use crate::config::IoUringConfig;
use crate::runtime::{executor, timers, uring};

/// 单线程事件循环。
///
/// 构造时在当前线程安装 reactor，drop 时卸载，因此 io_uring 操作只能在
/// [`block_on`](Self::block_on) 的调用栈内发起。
pub struct EventLoop {
    _reactor: uring::Installed,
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
    /// 1. 执行就绪任务——这一步产生 SQE
    /// 2. 唤醒到期定时器
    /// 3. 一次 `io_uring_enter` 提交整批 SQE，并在无事可做时阻塞
    /// 4. 收割完成事件，唤醒等待者（只入队，不执行）
    ///
    /// 第 3 步每轮只有一次系统调用，N 个连接的读写在同一次 enter 里提交。这是
    /// io_uring 在本服务里的主要收益来源，比任何零拷贝技巧都重要。
    ///
    /// [`spawn`]: executor::spawn
    pub fn block_on<F>(&mut self, future: F) -> io::Result<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let output = Rc::new(Cell::new(None));
        let sink = Rc::clone(&output);
        executor::spawn(async move { sink.set(Some(future.await)) }).detach();

        loop {
            executor::run_ready_tasks();
            if let Some(output) = output.take() {
                return Ok(output);
            }

            let now = Instant::now();
            timers::wake_expired(now);

            // 有就绪任务时不能阻塞：让出的任务与刚被唤醒的任务都在等这一轮结束。
            let has_work = executor::has_ready_tasks();
            let next_deadline = timers::next_deadline();
            if !has_work && next_deadline.is_none() && uring::in_flight_count() == 0 {
                return Err(io::Error::other(
                    "事件循环无事可等：没有就绪任务、没有在飞操作、也没有定时器，\
                     但 future 仍未完成",
                ));
            }

            let wait_for = usize::from(!has_work);
            let timeout = next_deadline.map(|deadline| deadline.saturating_duration_since(now));
            uring::submit_and_wait(wait_for, timeout)?;
            uring::reap_completions();
        }
    }
}
