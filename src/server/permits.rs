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
    connected: Cell<usize>,
    waker: Cell<Option<Waker>>,
}

#[derive(Clone)]
pub(super) struct PermitsMonitor {
    shared: Rc<PermitState>,
}

impl PermitsMonitor {
    pub(super) fn connected(&self) -> usize {
        self.shared.connected.get()
    }
}

impl ConnectionPermits {
    pub(super) fn new(permits: usize) -> Self {
        Self {
            shared: Rc::new(PermitState {
                free: Cell::new(permits),
                connected: Cell::new(0),
                waker: Cell::new(None),
            }),
        }
    }

    pub(super) fn monitor(&self) -> PermitsMonitor {
        PermitsMonitor {
            shared: Rc::clone(&self.shared),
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
                connected: false,
            })
        })
        .await
    }
}

/// 析构时归还名额；已绑定到实际连接时一并扣减活跃连接计数。
pub(super) struct ConnectionPermit {
    shared: Rc<PermitState>,
    connected: bool,
}

impl ConnectionPermit {
    pub(super) fn into_connected(mut self) -> Self {
        if !self.connected {
            self.connected = true;
            self.shared.connected.set(
                self.shared
                    .connected
                    .get()
                    .checked_add(1)
                    .expect("活跃连接计数溢出"),
            );
        }
        self
    }
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        if self.connected {
            self.shared.connected.set(
                self.shared
                    .connected
                    .get()
                    .checked_sub(1)
                    .expect("活跃连接计数下溢"),
            );
        }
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
