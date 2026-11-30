use std::cell::Cell;
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::time::Instant;

use crate::runtime::cores::{CoreId, WakeError};
use crate::runtime::group::Member;
use crate::runtime::uring::{self, DriveError, IoUringConfig, Wait};
use crate::runtime::{executor, timers};

#[derive(Debug, thiserror::Error)]
pub enum EventLoopError {
    #[error("事件循环无事可等：没有待推进的任务、未结束的操作或定时器，但 future 仍未完成")]
    Stalled,
    #[error("io_uring_enter 失败：{0}")]
    Io(#[source] io::Error),
    #[error(transparent)]
    Wake(#[from] WakeError),
    #[error("核组要求全部核停下")]
    Stopped,
}

impl From<DriveError> for EventLoopError {
    fn from(error: DriveError) -> Self {
        match error {
            DriveError::NothingToWaitFor => Self::Stalled,
            DriveError::Io(error) => Self::Io(error),
            DriveError::Wake(error) => Self::Wake(error),
        }
    }
}

/// 别的核经共享内存交来的工作：没有完成事件报告它，事件循环每轮轮询。
pub(super) trait Poller {
    /// 每轮开头：把交来的工作转给等着它的任务，把本核积压的写进共享内存。
    fn poll(&self);

    /// 轮末：本轮写进共享内存、别的核要看见的，先过一道 SeqCst 栅栏，再把那些核逐个交给 `wake`。
    fn wake_peers(&self, wake: &mut dyn FnMut(CoreId));

    /// 本核即将阻塞，停泊标志已经置位：有没有工作。只读。
    fn has_work(&self) -> bool;
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EventLoopSnapshot {
    pub(crate) rounds: u64,
    pub(crate) busy_nanos_total: u64,
    pub(crate) max_round_nanos: u64,
}

type RoundObserver = Box<dyn Fn(Instant, EventLoopSnapshot)>;

pub struct EventLoop {
    /// 卸载时最先放下，见 [`EventLoop`] 的 `Drop`。
    reactor: Option<uring::ReactorGuard>,
    member: Member,
    pollers: Vec<Rc<dyn Poller>>,
    rounds: u64,
    busy_nanos_total: u64,
    max_round_nanos: u64,
    round_observer: Option<RoundObserver>,
}

impl Drop for EventLoop {
    /// 卸载 reactor 同步取消全部请求，登记表放下的 waker 让等着它们的任务排进运行队列；随后在线程
    /// 局部存储还在时取消排队的任务。任务析构时唤醒的别的任务也在这里取消，不留到线程退出时
    /// 访问已经析构的队列。
    fn drop(&mut self) {
        drop(self.reactor.take());
        executor::cancel_queued_tasks();
    }
}

impl EventLoop {
    /// 不在任何核组里的事件循环：别的线程唤醒不了它，无事可等时以 [`EventLoopError::Stalled`]
    /// 结束。
    #[cfg(test)]
    pub(crate) fn new(config: &IoUringConfig) -> io::Result<Self> {
        Self::with_member(config, Member::alone())
    }

    /// 作为 `member` 那个核的事件循环：发布本核的环供同组的核唤醒，进入内核等待之前停泊并复查。
    pub fn join(config: &IoUringConfig, member: Member) -> io::Result<Self> {
        let event_loop = Self::with_member(config, member)?;
        event_loop.member.publish_ring()?;
        Ok(event_loop)
    }

    fn with_member(config: &IoUringConfig, member: Member) -> io::Result<Self> {
        Ok(Self {
            reactor: Some(uring::install(config)?),
            member,
            pollers: Vec::new(),
            rounds: 0,
            busy_nanos_total: 0,
            max_round_nanos: 0,
            round_observer: None,
        })
    }

    /// 注册每轮用户态任务执行完毕、进入内核之前的观察回调。
    pub(crate) fn set_round_observer(
        &mut self,
        observer: impl Fn(Instant, EventLoopSnapshot) + 'static,
    ) {
        self.round_observer = Some(Box::new(observer));
    }

    pub(crate) fn snapshot(&self) -> EventLoopSnapshot {
        EventLoopSnapshot {
            rounds: self.rounds,
            busy_nanos_total: self.busy_nanos_total,
            max_round_nanos: self.max_round_nanos,
        }
    }

    pub(super) fn core(&self) -> CoreId {
        self.member.core()
    }

    pub(super) fn cores(&self) -> usize {
        self.member.cores()
    }

    pub(super) fn add_poller(&mut self, poller: Rc<dyn Poller>) {
        self.pollers.push(poller);
    }

    /// 每轮只进入内核一次，本轮任务登记的 I/O 与发往别的核的唤醒批量提交。本轮新唤醒的任务
    /// 在同一轮内执行，所以读取任务唤醒写出任务后，一次请求-响应往返只需一次 enter。
    ///
    /// 有 poller 时，根 future 完成的那一轮也照常结束：本轮写进共享内存的数据的唤醒提交之后才
    /// 返回，poller 积压的工作留到下一次 `block_on`。停止标志置位之后，从内核返回时以
    /// [`EventLoopError::Stopped`] 结束。
    pub fn block_on<F>(&mut self, future: F) -> Result<F::Output, EventLoopError>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let output = Rc::new(Cell::new(None));
        let sink = Rc::clone(&output);
        executor::spawn(async move { sink.set(Some(future.await)) }).detach();

        loop {
            let round_start = Instant::now();
            for poller in &self.pollers {
                poller.poll();
            }
            executor::requeue_yielded_tasks();
            executor::run_ready_tasks();
            let round_end = Instant::now();
            let round_nanos =
                u64::try_from(round_end.saturating_duration_since(round_start).as_nanos())
                    .unwrap_or(u64::MAX);
            self.rounds += 1;
            self.busy_nanos_total = self.busy_nanos_total.saturating_add(round_nanos);
            self.max_round_nanos = self.max_round_nanos.max(round_nanos);
            if let Some(observer) = &self.round_observer {
                observer(round_end, self.snapshot());
            }
            if let Some(output) = output.take() {
                if !self.pollers.is_empty() {
                    self.enter_kernel(Wait::Never)?;
                }
                return Ok(output);
            }

            timers::wake_expired(round_end);
            let max_wait = match (
                executor::has_tasks_for_next_round(),
                timers::next_deadline(),
            ) {
                (true, _) => Wait::Never,
                (false, Some(deadline)) => Wait::Until(deadline),
                (false, None) => Wait::Indefinitely,
            };
            self.enter_kernel(max_wait)?;
            if self.member.stopping() {
                return Err(EventLoopError::Stopped);
            }
        }
    }

    /// 轮末进入内核，至多等 `max_wait`：先认领 poller 交出的核；要阻塞时先停泊并复查，停止标志
    /// 已经置位或者 poller 有工作时不阻塞。
    fn enter_kernel(&self, max_wait: Wait) -> Result<(), EventLoopError> {
        for poller in &self.pollers {
            poller.wake_peers(&mut |peer| self.member.claim(peer));
        }
        let blocks = !matches!(max_wait, Wait::Never);
        let max_wait = if blocks
            && !self
                .member
                .park(|| self.pollers.iter().any(|poller| poller.has_work()))
        {
            Wait::Never
        } else {
            max_wait
        };
        let driven = uring::drive(max_wait);
        self.member.unpark();
        Ok(driven?)
    }
}
