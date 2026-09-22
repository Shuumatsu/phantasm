//! 单线程任务执行器。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_task::Runnable;
use std::task::Waker;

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

    /// 主动让出的任务。
    ///
    /// 让出的任务不立刻回到运行队列，而是在这里等事件循环开启下一轮
    /// （见 [`requeue_yielded_tasks`]）。这样 [`run_ready_tasks`] 就可以放心地
    /// 跑到运行队列为空——否则一个反复 `yield_now` 的任务会把它卡死。
    ///
    /// "跑到为空"是有实际收益的：连接的读取任务唤醒写出任务之后，写出任务能在
    /// **同一轮**里提交 send，于是一次请求-响应往返只花一次 `io_uring_enter`。
    static YIELDED: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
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

/// 单轮最多执行多少次任务。
///
/// 这是任务与 IO 之间的公平上限：就绪任务极多时截断本轮，让事件循环有机会提交
/// 并收割完成事件，剩下的任务下一轮继续。顺带也挡住了"某个 future 反复自我唤醒"
/// 造成的活锁。
const MAX_TASK_RUNS_PER_ROUND: usize = 8192;

/// 是否还有待推进的任务。事件循环据此决定能不能阻塞。
pub fn has_pending_tasks() -> bool {
    RUN_QUEUE.with_borrow(|queue| !queue.is_empty())
        || YIELDED.with_borrow(|yielded| !yielded.is_empty())
}

pub fn ready_task_count() -> usize {
    RUN_QUEUE.with_borrow(VecDeque::len)
}

/// 把上一轮让出的任务放回运行队列，返回放回的数量。
pub fn requeue_yielded_tasks() -> usize {
    let yielded = YIELDED.with_borrow_mut(std::mem::take);
    let count = yielded.len();
    for waker in yielded {
        waker.wake();
    }
    count
}

/// 执行就绪任务直到运行队列为空（或达到 [`MAX_TASK_RUNS_PER_ROUND`]），返回执行次数。
pub fn run_ready_tasks() -> usize {
    let mut executed = 0;

    while executed < MAX_TASK_RUNS_PER_ROUND {
        // 借用必须在 `run()` 之前结束：任务体会 spawn 或唤醒别的任务，那都要
        // 重新可变借用同一个队列。
        let Some(runnable) = RUN_QUEUE.with_borrow_mut(VecDeque::pop_front) else {
            break;
        };
        runnable.run();
        executed += 1;
    }
    executed
}

/// 让出，等事件循环开启下一轮再继续。
///
/// 连接任务用它兑现 [`max_frames_per_poll`] 预算——这是连接之间唯一的 CPU 公平
/// 机制。
///
/// [`max_frames_per_poll`]: crate::config::BackpressureLimits::max_frames_per_poll
pub async fn yield_now() {
    /// 第一次 poll 把 waker 交给 [`YIELDED`]，第二次直接完成。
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
            YIELDED.with_borrow_mut(|yielded| yielded.push(context.waker().clone()));
            Poll::Pending
        }
    }

    YieldOnce { yielded: false }.await
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::{has_pending_tasks, requeue_yielded_tasks, run_ready_tasks, spawn, yield_now};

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
        assert!(!has_pending_tasks());
    }

    #[test]
    fn a_yielding_task_lets_the_others_finish_the_round_first() {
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
            "让出之后本轮不再轮询它，别的连接先跑完"
        );

        assert!(has_pending_tasks(), "让出的任务仍待推进，事件循环不能阻塞");
        assert_eq!(requeue_yielded_tasks(), 1);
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
            assert_eq!(run_ready_tasks(), 1, "让出之后运行队列即为空，控制权交还");
            assert_eq!(requeue_yielded_tasks(), 1);
        }
    }

    #[test]
    fn tasks_spawned_from_within_a_task_run_in_the_same_round() {
        let log = event_log();

        let outer = log.clone();
        spawn(async move {
            outer.borrow_mut().push("outer");
            let inner = outer.clone();
            spawn(async move { inner.borrow_mut().push("inner") }).detach();
        })
        .detach();

        // 同一轮里跑完：连接的读取任务唤醒写出任务后，send 能与 recv 一起
        // 在本轮的那次 `io_uring_enter` 提交。
        assert_eq!(run_ready_tasks(), 2);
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
