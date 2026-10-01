use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};

use phantasm::config::Watermarks;
use phantasm::runtime::watermark_gate::WatermarkGate;
use proptest::prelude::*;

const WAITERS: usize = 8;

#[derive(Debug, Clone)]
enum Action {
    Charge(usize),
    Release(usize),
    Start(usize),
    Poll(usize),
    Abandon(usize),
}

fn actions() -> impl Strategy<Value = Vec<Action>> {
    prop::collection::vec(
        prop_oneof![
            (0..=100usize).prop_map(Action::Charge),
            (0..=100usize).prop_map(Action::Release),
            (0..WAITERS).prop_map(Action::Start),
            (0..WAITERS).prop_map(Action::Poll),
            (0..WAITERS).prop_map(Action::Abandon),
        ],
        1..512,
    )
}

#[derive(Default)]
struct Notifications {
    calls: AtomicUsize,
    ready: AtomicUsize,
}

struct WaiterWake {
    id: usize,
    notifications: Arc<Notifications>,
}

impl Wake for WaiterWake {
    fn wake(self: Arc<Self>) {
        self.notifications.calls.fetch_add(1, Ordering::Relaxed);
        self.notifications
            .ready
            .fetch_or(1 << self.id, Ordering::Relaxed);
    }
}

type Wait<'gate> = Pin<Box<dyn Future<Output = ()> + 'gate>>;

proptest! {
    #[test]
    fn interleaved_waits_preserve_fifo_accounting_and_notifications(actions in actions()) {
        let gate = WatermarkGate::new(Watermarks::new(100, 50).unwrap());
        let notifications = Arc::new(Notifications::default());
        let wakers: Vec<_> = (0..WAITERS).map(|id| Waker::from(Arc::new(WaiterWake {
            id,
            notifications: Arc::clone(&notifications),
        }))).collect();
        let mut waits: Vec<Option<Wait<'_>>> = (0..WAITERS).map(|_| None).collect();
        let mut registered = [false; WAITERS];
        let mut queue = VecDeque::new();
        let mut used = 0;
        let mut closed = false;
        let mut epoch_start = 0;
        let mut admissions = 0;
        let mut abandonments = 0;

        for action in actions {
            match action {
                Action::Charge(amount) => {
                    used += amount;
                    if used >= 100 {
                        closed = true;
                    }
                    gate.charge(amount);
                }
                Action::Release(amount) => {
                    let amount = amount.min(used);
                    used -= amount;
                    if closed && used <= 50 {
                        closed = false;
                        epoch_start = notifications.calls.load(Ordering::Relaxed);
                        admissions = 0;
                        abandonments = 0;
                    }
                    gate.release(amount);
                }
                Action::Start(id) if waits[id].is_none() => {
                    notifications.ready.fetch_and(!(1 << id), Ordering::Relaxed);
                    waits[id] = Some(Box::pin(gate.wait_for_admission()));
                }
                Action::Poll(id) if waits[id].is_some() => {
                    notifications.ready.fetch_and(!(1 << id), Ordering::Relaxed);
                    let allowed = !closed && (queue.front() == Some(&id)
                        || (!registered[id] && queue.is_empty()));
                    let result = waits[id].as_mut().unwrap().as_mut()
                        .poll(&mut Context::from_waker(&wakers[id]));
                    prop_assert_eq!(result.is_ready(), allowed);
                    if allowed {
                        admissions += 1;
                        if registered[id] {
                            prop_assert_eq!(queue.pop_front(), Some(id));
                        }
                        registered[id] = false;
                        waits[id] = None;
                    } else if !registered[id] {
                        registered[id] = true;
                        queue.push_back(id);
                    }
                }
                Action::Abandon(id) if waits[id].is_some() => {
                    if !closed && queue.front() == Some(&id) {
                        abandonments += 1;
                    }
                    queue.retain(|&entry| entry != id);
                    registered[id] = false;
                    notifications.ready.fetch_and(!(1 << id), Ordering::Relaxed);
                    waits[id] = None;
                }
                _ => {}
            }

            prop_assert_eq!(gate.used(), used);
            prop_assert_eq!(gate.is_open(), !closed);
            prop_assert!(notifications.calls.load(Ordering::Relaxed) - epoch_start
                <= admissions + abandonments + 1);
            if !closed && let Some(&head) = queue.front() {
                prop_assert_ne!(notifications.ready.load(Ordering::Relaxed) & (1 << head), 0);
            }
        }
    }
}
