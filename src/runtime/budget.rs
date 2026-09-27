//! 带 FIFO 等待与滞回的计数资源池。

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// 一个计数资源池，额度耗尽时让等待者按 FIFO 排队。
///
/// 单位由调用方决定，用到三种：
///
/// * **待发送字节**，分每连接与全局两层——前者保证连接之间的内存公平，后者保证
///   整机内存有界。输出侧的资源就是缓冲的容量：一万条 `+PONG\r\n` 与一条 70 KiB
///   的响应占用相同，条数不构成独立资源。
/// * **连接名额**，用于 accept 的准入控制。
/// * **租出的 provided buffer**，池耗尽时连接在这里等 buffer 归还。
///
/// # 额度可以超支
///
/// [`charge`](Self::charge) 从不拒绝：它记录的是已经发生的占用——执行过的命令
/// 必须产出响应，内核写入过的 buffer 也收不回来。所以控制点在**占用之前**：
/// 使用方先 [`wait_for_headroom`] 再占用。对输出字节而言，读取任务每处理完一帧
/// 就检查一次是否用满，超支上限因此是一条响应。
///
/// [`wait_for_headroom`]: Self::wait_for_headroom
#[derive(Debug)]
pub struct Budget {
    limit: usize,
    /// 降到这个水位才唤醒等待者。
    ///
    /// 严格小于 `limit`。两者相等的话，读取任务会"处理一帧、阻塞、被唤醒、
    /// 再处理一帧"地抖动。
    resume_at: usize,
    used: Cell<usize>,
    /// 等待额度的任务，按阻塞先后排队。
    ///
    /// FIFO 是公平性的来源：额度长期紧张时，LIFO 或随机唤醒会让一部分连接饿死。
    waiters: RefCell<VecDeque<Rc<Waiter>>>,
}

#[derive(Debug)]
struct Waiter {
    waker: RefCell<Option<Waker>>,
    /// 额度已经让给这位等待者。
    granted: Cell<bool>,
    /// future 被 drop（通常是连接关闭）后置位，唤醒时跳过。
    abandoned: Cell<bool>,
}

impl Budget {
    /// `resume_at` 必须严格小于 `limit`，见字段文档。
    pub fn new(limit: usize, resume_at: usize) -> Self {
        assert!(
            resume_at < limit,
            "恢复水位必须低于上限，否则读取任务会在阈值上抖动"
        );
        Self {
            limit,
            resume_at,
            used: Cell::new(0),
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    pub fn used(&self) -> usize {
        self.used.get()
    }

    /// 额度是否已经用满，读取任务据此在轮询中途暂停。
    ///
    /// 只反映容量，不代表准入：新的占用是否放行由 [`wait_for_headroom`] 裁决。
    ///
    /// [`wait_for_headroom`]: Self::wait_for_headroom
    pub fn is_saturated(&self) -> bool {
        self.used.get() >= self.limit
    }

    /// 记账：又占用了 `amount`。
    pub fn charge(&self, amount: usize) {
        self.used.set(self.used.get() + amount);
    }

    /// 记账：`amount` 已经归还。
    pub fn release(&self, amount: usize) {
        let used = self.used.get();
        debug_assert!(used >= amount, "归还的额度多于占用的，记账已经错位");
        self.used.set(used.saturating_sub(amount));
        self.grant_to_next_waiter();
    }

    /// 等到获准占用。
    ///
    /// 额度没用满且无人排队时立即就绪；否则排到队尾，水位降到 `resume_at` 后按
    /// 先后放行。
    pub fn wait_for_headroom(&self) -> impl Future<Output = ()> + '_ {
        HeadroomWait {
            budget: self,
            waiter: None,
        }
    }

    /// 把通行权交给队首的等待者。
    ///
    /// 每次只放行一位，且只在水位足够低时放行。通行权随后由拿到它的那位在自己
    /// 就绪时继续往下传（见 [`HeadroomWait::poll`]），因此即使被唤醒的连接无事
    /// 可做，队列也不会卡住。
    fn grant_to_next_waiter(&self) {
        if self.used.get() > self.resume_at {
            return;
        }
        let waker = {
            let mut waiters = self.waiters.borrow_mut();
            discard_abandoned(&mut waiters);
            waiters.pop_front().and_then(|waiter| {
                waiter.granted.set(true);
                waiter.waker.borrow_mut().take()
            })
        };
        // 借用之外唤醒：wake 会推动运行队列，不该在持有等待者队列时发生。
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn has_waiters(&self) -> bool {
        let mut waiters = self.waiters.borrow_mut();
        discard_abandoned(&mut waiters);
        !waiters.is_empty()
    }
}

/// 弹出队首已经放弃的等待者。
fn discard_abandoned(waiters: &mut VecDeque<Rc<Waiter>>) {
    while waiters.front().is_some_and(|waiter| waiter.abandoned.get()) {
        waiters.pop_front();
    }
}

/// [`Budget::wait_for_headroom`] 的 future。
struct HeadroomWait<'budget> {
    budget: &'budget Budget,
    /// 首次 poll 不能直接通过时才入队。
    waiter: Option<Rc<Waiter>>,
}

impl Future for HeadroomWait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let budget = self.budget;

        match &self.waiter {
            // 已经排上队，等通行权。
            Some(waiter) if !waiter.granted.get() => {
                waiter.waker.replace(Some(context.waker().clone()));
                Poll::Pending
            }
            Some(_) => {
                self.waiter = None;
                // 拿到通行权就往下传，否则后面的等待者要等到下一次 release 才
                // 有机会——而放行它的那次 release 可能就是最后一次。
                budget.grant_to_next_waiter();
                Poll::Ready(())
            }
            None => {
                // 有人排队时，额度没用满也要排到队尾：排队者要等水位降到
                // `resume_at` 才放行，水位停在两道阈值之间时，后来者直接通过会让
                // 队列一直饿着。
                if !budget.is_saturated() && !budget.has_waiters() {
                    return Poll::Ready(());
                }
                let waiter = Rc::new(Waiter {
                    waker: RefCell::new(Some(context.waker().clone())),
                    granted: Cell::new(false),
                    abandoned: Cell::new(false),
                });
                budget.waiters.borrow_mut().push_back(Rc::clone(&waiter));
                self.waiter = Some(waiter);
                Poll::Pending
            }
        }
    }
}

impl Drop for HeadroomWait<'_> {
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        // 队列里按身份移除是 O(n)，等待者可能多达连接数，所以只打标记、
        // 出队时跳过。
        waiter.abandoned.set(true);
        if waiter.granted.get() {
            // 通行权不能随连接一起消失，否则队列永久停滞。
            self.budget.grant_to_next_waiter();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::Budget;
    use crate::runtime::executor::{run_ready_tasks, spawn};

    /// 记录各连接恢复顺序的共享日志。
    type ResumeLog = Rc<RefCell<Vec<usize>>>;

    /// 启动一个任务，等额度并在恢复时记下 `index`。
    fn park_waiter(budget: &Rc<Budget>, log: &ResumeLog, index: usize) {
        let budget = Rc::clone(budget);
        let log = Rc::clone(log);
        spawn(async move {
            budget.wait_for_headroom().await;
            log.borrow_mut().push(index);
        })
        .detach();
        run_ready_tasks();
    }

    /// 依次启动编号为 `0..count` 的等待者。
    fn park_waiters(budget: &Rc<Budget>, log: &ResumeLog, count: usize) {
        for index in 0..count {
            park_waiter(budget, log, index);
        }
    }

    #[test]
    fn accounts_charges_and_releases() {
        let budget = Budget::new(100, 50);
        assert_eq!(budget.used(), 0);
        assert!(!budget.is_saturated());

        budget.charge(60);
        assert_eq!(budget.used(), 60);
        assert!(!budget.is_saturated());

        budget.charge(40);
        assert!(budget.is_saturated(), "达到上限即视为用满");

        budget.release(100);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charging_past_the_limit_is_allowed() {
        // 已经执行过的命令必须产出响应，不能事后丢弃，所以 charge 从不拒绝。
        let budget = Budget::new(10, 5);
        budget.charge(1000);
        assert_eq!(budget.used(), 1000);
        assert!(budget.is_saturated());
    }

    #[test]
    fn headroom_is_granted_immediately_when_not_saturated() {
        let budget = Rc::new(Budget::new(100, 50));
        let log = ResumeLog::default();
        park_waiters(&budget, &log, 1);
        assert_eq!(*log.borrow(), [0], "有额度时不该阻塞");
    }

    #[test]
    fn saturation_blocks_until_the_resume_watermark_is_crossed() {
        let budget = Rc::new(Budget::new(100, 50));
        budget.charge(100);

        let log = ResumeLog::default();
        park_waiters(&budget, &log, 1);
        assert!(log.borrow().is_empty(), "用满时必须阻塞");

        // 只降到 60：仍高于恢复水位 50，不能唤醒——否则读取任务会在阈值上抖动。
        budget.release(40);
        run_ready_tasks();
        assert!(log.borrow().is_empty(), "未降到恢复水位就不该唤醒");

        budget.release(15);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0]);
    }

    #[test]
    fn waiters_resume_in_arrival_order() {
        let budget = Rc::new(Budget::new(100, 50));
        budget.charge(100);

        let log = ResumeLog::default();
        park_waiters(&budget, &log, 4);
        assert!(log.borrow().is_empty());

        budget.release(60);
        // 通行权在等待者之间自行传递，因此一次 release 之后所有人都能恢复。
        run_ready_tasks();
        assert_eq!(
            *log.borrow(),
            [0, 1, 2, 3],
            "FIFO 是公平性的来源：额度紧张时乱序会让部分连接饿死"
        );
    }

    #[test]
    fn a_newcomer_queues_behind_earlier_waiters() {
        let budget = Rc::new(Budget::new(100, 50));
        budget.charge(100);

        let log = ResumeLog::default();
        park_waiter(&budget, &log, 0);

        // 降到 80：额度没用满，但队首的等待者要等水位降到 50。
        budget.release(20);
        run_ready_tasks();
        park_waiter(&budget, &log, 1);
        assert!(log.borrow().is_empty(), "后来者必须排在已有的等待者之后");

        budget.release(30);
        run_ready_tasks();
        assert_eq!(*log.borrow(), [0, 1]);
    }

    #[test]
    fn abandoned_waiters_do_not_hold_back_newcomers() {
        let budget = Rc::new(Budget::new(100, 50));
        budget.charge(100);

        let cancelled = {
            let budget = Rc::clone(&budget);
            spawn(async move { budget.wait_for_headroom().await })
        };
        run_ready_tasks();
        drop(cancelled);
        run_ready_tasks();

        budget.release(20);
        let log = ResumeLog::default();
        park_waiter(&budget, &log, 0);
        assert_eq!(*log.borrow(), [0], "队列里只剩放弃的等待者，等于无人排队");
    }

    #[test]
    fn a_single_release_does_not_strand_the_rest_of_the_queue() {
        // 通行权必须由拿到它的等待者继续往下传。否则放行第一位的那次 release
        // 可能就是最后一次，后面的连接会在有额度的情况下永久停滞。
        let budget = Rc::new(Budget::new(1000, 100));
        budget.charge(1000);

        let log = ResumeLog::default();
        park_waiters(&budget, &log, 16);

        budget.release(1000);
        run_ready_tasks();
        assert_eq!(log.borrow().len(), 16);
    }

    #[test]
    fn an_abandoned_waiter_is_skipped_and_passes_its_turn_on() {
        let budget = Rc::new(Budget::new(100, 50));
        budget.charge(100);

        let log = ResumeLog::default();
        // 这个任务等额度，但我们在它恢复之前就把它取消掉（模拟连接关闭）。
        let cancelled = {
            let budget = Rc::clone(&budget);
            spawn(async move { budget.wait_for_headroom().await })
        };
        run_ready_tasks();
        park_waiters(&budget, &log, 1);
        drop(cancelled);

        budget.release(60);
        run_ready_tasks();
        assert_eq!(
            *log.borrow(),
            [0],
            "被取消的等待者不能吞掉通行权，否则后面的连接永久停滞"
        );
    }
}
