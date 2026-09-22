//! 单线程任务执行器。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_task::Runnable;

pub use async_task::Task;

thread_local! {
    /// 本线程的运行队列。
    ///
    /// 队列只能放 thread_local：`async_task::spawn_local` 要求 schedule 函数是
    /// `Send + Sync`，因此它无法捕获 `Rc`。这个约束正好契合将来的 thread-per-core
    /// ——每个线程自然拥有独立队列，且不需要任何原子操作。
    ///
    /// 万一 waker 被跨线程唤醒，`Runnable` 会在错误的线程上 run/drop，async-task
    /// 会 panic 而不是静默 UB。
    static RUN_QUEUE: RefCell<VecDeque<Runnable>> = const { RefCell::new(VecDeque::new()) };
}

fn schedule(runnable: Runnable) {
    RUN_QUEUE.with_borrow_mut(|queue| queue.push_back(runnable));
}

/// 在当前线程上启动一个任务。
///
/// 返回的 [`Task`] 在 drop 时会**取消**该任务，fire-and-forget 需要
/// [`Task::detach`]。连接任务应当把句柄留在注册表里，好让关机时能主动取消。
pub fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let (runnable, task) = async_task::spawn_local(future, schedule);
    runnable.schedule();
    task
}

/// 是否还有就绪任务。事件循环据此决定能不能睡。
pub fn has_ready_tasks() -> bool {
    RUN_QUEUE.with_borrow(|queue| !queue.is_empty())
}

pub fn ready_task_count() -> usize {
    RUN_QUEUE.with_borrow(VecDeque::len)
}

/// 执行本轮开始时已经就绪的任务，返回执行次数。
///
/// 只跑一个快照数量，而不是"跑到队列为空"。轮询期间被唤醒的任务（[`yield_now`]
/// 的自我唤醒是典型）留到下一轮，好让 reactor 有机会收割完成事件、推进 IO。
/// 不这么做的话，一个反复 `yield_now` 的任务会把事件循环彻底卡死在这一步。
pub fn run_ready_tasks() -> usize {
    let mut remaining = ready_task_count();
    let mut executed = 0;

    while remaining > 0 {
        // 借用必须在 `run()` 之前结束：任务体会 spawn 或唤醒别的任务，那都要
        // 重新可变借用同一个队列。
        let Some(runnable) = RUN_QUEUE.with_borrow_mut(VecDeque::pop_front) else {
            break;
        };
        runnable.run();
        executed += 1;
        remaining -= 1;
    }
    executed
}

/// 让出一次，把当前任务放回运行队列尾部。
///
/// 连接任务用它兑现 [`max_frames_per_poll`] 预算——这是连接之间唯一的 CPU 公平
/// 机制。
///
/// [`max_frames_per_poll`]: crate::config::BackpressureLimits::max_frames_per_poll
pub async fn yield_now() {
    /// 第一次 poll 唤醒自己并返回 `Pending`，第二次直接完成。
    struct YieldOnce {
        yielded: bool,
    }

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
            if self.yielded {
                return Poll::Ready(());
            }
            self.yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }

    YieldOnce { yielded: false }.await
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::{has_ready_tasks, run_ready_tasks, spawn, yield_now};

    /// 记录执行顺序的共享日志。用 `Rc` 顺带验证任务不要求 `Send`。
    type EventLog = Rc<RefCell<Vec<&'static str>>>;

    fn event_log() -> EventLog {
        Rc::new(RefCell::new(Vec::new()))
    }

    #[test]
    fn runs_spawned_tasks_in_spawn_order() {
        let log = event_log();
        for name in ["first", "second", "third"] {
            let log = log.clone();
            spawn(async move { log.borrow_mut().push(name) }).detach();
        }

        assert_eq!(run_ready_tasks(), 3);
        assert_eq!(*log.borrow(), ["first", "second", "third"]);
        assert!(!has_ready_tasks());
    }

    #[test]
    fn a_task_woken_during_the_round_runs_in_the_next_round() {
        let log = event_log();

        let yielding = log.clone();
        spawn(async move {
            yielding.borrow_mut().push("yielding:before");
            yield_now().await;
            yielding.borrow_mut().push("yielding:after");
        })
        .detach();

        let other = log.clone();
        spawn(async move { other.borrow_mut().push("other") }).detach();

        assert_eq!(run_ready_tasks(), 2);
        assert_eq!(
            *log.borrow(),
            ["yielding:before", "other"],
            "让出的任务必须排到队尾，让别的连接先跑"
        );

        assert!(has_ready_tasks());
        assert_eq!(run_ready_tasks(), 1);
        assert_eq!(
            *log.borrow(),
            ["yielding:before", "other", "yielding:after"]
        );
    }

    #[test]
    fn repeated_yielding_does_not_starve_the_event_loop() {
        // 无限 yield 的任务不能把 `run_ready_tasks` 卡住——否则 reactor 永远
        // 收不到完成事件。
        spawn(async {
            loop {
                yield_now().await;
            }
        })
        .detach();

        for _ in 0..100 {
            assert_eq!(run_ready_tasks(), 1, "每轮只跑一次，然后交还控制权");
        }
    }

    #[test]
    fn tasks_spawned_from_within_a_task_run_in_the_next_round() {
        let log = event_log();

        let outer = log.clone();
        spawn(async move {
            outer.borrow_mut().push("outer");
            let inner = outer.clone();
            spawn(async move { inner.borrow_mut().push("inner") }).detach();
        })
        .detach();

        assert_eq!(run_ready_tasks(), 1);
        assert_eq!(*log.borrow(), ["outer"]);
        assert_eq!(run_ready_tasks(), 1);
        assert_eq!(*log.borrow(), ["outer", "inner"]);
    }

    #[test]
    fn task_output_is_observable_through_the_handle() {
        let task = spawn(async { 7_u32 });
        run_ready_tasks();
        assert_eq!(poll_once(task), Some(7));
    }

    /// 轮询一次已经完成的 `Task`，取出它的输出。
    fn poll_once<T>(task: super::Task<T>) -> Option<T> {
        use std::task::{Context, Poll, Waker};

        let mut task = Box::pin(task);
        match task.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        }
    }
}
