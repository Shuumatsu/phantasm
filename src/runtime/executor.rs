use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_task::Runnable;
use std::task::Waker;

pub use async_task::Task;

thread_local! {
    static RUN_QUEUE: RefCell<VecDeque<Runnable>> = const { RefCell::new(VecDeque::new()) };

    /// 让出的任务在这里等到下一轮才回到运行队列，[`run_ready_tasks`] 因此可以跑到
    /// 队列为空，不被反复让出的任务卡住。
    static YIELDED: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
}

fn schedule(runnable: Runnable) {
    RUN_QUEUE.with_borrow_mut(|queue| queue.push_back(runnable));
}

/// 返回的 [`Task`] drop 时取消任务，fire-and-forget 需要 [`Task::detach`]。
pub fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let (runnable, task) = async_task::spawn_local(future, schedule);
    runnable.schedule();
    task
}

/// 截断就绪任务极多或反复自我唤醒的一轮，让事件循环及时提交并收割 I/O。
const MAX_TASK_RUNS_PER_ROUND: usize = 8192;

/// 含主动让出的任务。
pub fn has_runnable_tasks() -> bool {
    RUN_QUEUE.with_borrow(|queue| !queue.is_empty())
        || YIELDED.with_borrow(|yielded| !yielded.is_empty())
}

pub fn requeue_yielded_tasks() -> usize {
    let yielded = YIELDED.with_borrow_mut(std::mem::take);
    let count = yielded.len();
    for waker in yielded {
        waker.wake();
    }
    count
}

pub fn run_ready_tasks() -> usize {
    let mut executed = 0;

    while executed < MAX_TASK_RUNS_PER_ROUND {
        // 借用必须在 `run()` 之前结束：任务体 spawn 或唤醒任务时会重新借用队列。
        let Some(runnable) = RUN_QUEUE.with_borrow_mut(VecDeque::pop_front) else {
            break;
        };
        runnable.run();
        executed += 1;
    }
    executed
}

/// 让出到事件循环的下一轮。
pub async fn yield_now() {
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

    use super::{has_runnable_tasks, requeue_yielded_tasks, run_ready_tasks, spawn, yield_now};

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
        assert!(!has_runnable_tasks());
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

        assert!(has_runnable_tasks(), "让出的任务仍待推进，事件循环不能阻塞");
        assert_eq!(requeue_yielded_tasks(), 1);
        assert_eq!(run_ready_tasks(), 1);
        assert_eq!(
            *log.borrow(),
            ["yielding:before", "other", "yielding:after"]
        );
    }

    #[test]
    fn repeated_yielding_does_not_starve_the_event_loop() {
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

        assert_eq!(run_ready_tasks(), 2);
        assert_eq!(*log.borrow(), ["outer", "inner"]);
    }

    #[test]
    fn task_output_is_observable_through_the_handle() {
        let task = spawn(async { 7_u32 });
        run_ready_tasks();
        assert_eq!(poll_once(task), Some(7));
    }

    fn poll_once<T>(task: super::Task<T>) -> Option<T> {
        use std::task::{Context, Poll, Waker};

        let mut task = Box::pin(task);
        match task.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        }
    }
}
