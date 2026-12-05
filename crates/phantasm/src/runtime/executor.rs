use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::mem;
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
    // 线程局部存储析构期间排进来的任务随闭包析构而取消。
    let _ = RUN_QUEUE.try_with(move |queue| queue.borrow_mut().push_back(runnable));
}

/// 取消本线程排队的全部任务：反复取空让出队列与运行队列，在借用之外析构，析构中再排进来的任务
/// 下一轮取走。放下 waker 可能让任务最后一次排进运行队列；放下 `Runnable` 即取消任务，析构它的
/// future。事件循环卸载时调用，此后线程退出时不再从队列里析构任务。
pub(super) fn cancel_queued_tasks() {
    loop {
        let yielded = YIELDED.with_borrow_mut(mem::take);
        let queued = RUN_QUEUE.with_borrow_mut(mem::take);
        if yielded.is_empty() && queued.is_empty() {
            return;
        }
        drop(yielded);
        drop(queued);
    }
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

const MAX_TASK_RUNS_PER_ROUND: usize = 8192;

pub(crate) fn has_ready_tasks() -> bool {
    RUN_QUEUE.with_borrow(|queue| !queue.is_empty())
}

pub(super) fn has_tasks_for_next_round() -> bool {
    has_ready_tasks() || YIELDED.with_borrow(|yielded| !yielded.is_empty())
}

pub(super) fn requeue_yielded_tasks() -> usize {
    let yielded = YIELDED.with_borrow_mut(std::mem::take);
    let count = yielded.len();
    for waker in yielded {
        waker.wake();
    }
    count
}

pub(crate) fn run_ready_tasks() -> usize {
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

    use super::{
        has_tasks_for_next_round, requeue_yielded_tasks, run_ready_tasks, spawn, yield_now,
    };

    type EventLog = Rc<RefCell<Vec<&'static str>>>;

    fn event_log() -> EventLog {
        Rc::new(RefCell::new(Vec::new()))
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

        assert!(
            has_tasks_for_next_round(),
            "让出的任务仍待推进，事件循环不能阻塞"
        );
        assert_eq!(requeue_yielded_tasks(), 1);
        assert_eq!(run_ready_tasks(), 1);
        assert_eq!(
            *log.borrow(),
            ["yielding:before", "other", "yielding:after"]
        );
    }
}
