//! 本核的连接名额：同时服务的连接数到达上限时，接受循环停下等名额归还。

use std::cell::Cell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

pub(super) struct ConnectionPermits {
    shared: Rc<PermitState>,
}

struct PermitState {
    free: Cell<usize>,
    waker: Cell<Option<Waker>>,
}

impl ConnectionPermits {
    pub(super) fn new(permits: usize) -> Self {
        Self {
            shared: Rc::new(PermitState {
                free: Cell::new(permits),
                waker: Cell::new(None),
            }),
        }
    }

    /// `&mut self` 保证最多一位等待者，所以只需一个 waker 槽位。
    pub(super) async fn acquire(&mut self) -> ConnectionPermit {
        poll_fn(|context| {
            let free = self.shared.free.get();
            if free == 0 {
                self.shared.waker.set(Some(context.waker().clone()));
                return Poll::Pending;
            }
            self.shared.free.set(free - 1);
            self.shared.waker.take();
            Poll::Ready(ConnectionPermit {
                shared: Rc::clone(&self.shared),
            })
        })
        .await
    }
}

/// 析构时归还名额。
pub(super) struct ConnectionPermit {
    shared: Rc<PermitState>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.shared.free.set(
            self.shared
                .free
                .get()
                .checked_add(1)
                .expect("连接名额计数溢出"),
        );
        if let Some(waker) = self.shared.waker.take() {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::ConnectionPermits;

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_returned_permit_wakes_the_waiting_acquirer() {
        let wakes = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut context = Context::from_waker(&waker);
        let mut permits = ConnectionPermits::new(1);
        let Poll::Ready(held) = pin!(permits.acquire()).poll(&mut context) else {
            panic!("应当有空闲连接名额");
        };

        let mut waiting = pin!(permits.acquire());
        assert!(
            waiting.as_mut().poll(&mut context).is_pending(),
            "名额用尽时等待"
        );
        drop(held);
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1, "归还名额唤醒等待者");
        assert!(waiting.as_mut().poll(&mut context).is_ready());
    }
}
