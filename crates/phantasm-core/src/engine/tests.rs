//! 门面层面的测试：经公开接口与测试支持驱动 engine。单元的操作以 engine 内部的 `Operation`
//! 列出，由 `testing::unit_of` 经公开接口记下到单元。

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Waker};

use crate::engine::testing::{
    Cores, MessageKind, blocking_pop, completed, pending, popped, set_operation, unit_of,
};
use crate::engine::vocabulary::operation::Operation;
use crate::engine::{Elements, key_on};

/// 两个核：单元由 0 号核协调，键落在 1 号 shard 上。
fn remote_list(cores: &Cores) -> String {
    key_on(cores.count(), 1, "list")
}

/// 三个核，扫描任务以 `sweeper` 等待 0 号核需要扫描时，在 0 号核上依次：
/// 1. 只读的多 shard 单元在锁点定下结果，本核的部分随即离开，离开之后没有排队的登记；
/// 2. 队首的多 shard 单元锁住 `held`，远端部分在 2 号 shard 上，测试推迟它的锁点；
/// 3. 阻塞弹出 `held`，在 VLL 里排在队首之后，随后调用 `after_pop`；
/// 4. 又一个多 shard 单元越过锁点，它的登记在队首之后离开，留下排队的读，随后调用
///    `after_departure`；
/// 5. 扫描授予那个读，再投递到全部完成。
fn sweep_around_a_queued_blocking_pop(
    cores: &Cores,
    sweeper: &Waker,
    after_pop: impl FnOnce(),
    after_departure: impl FnOnce(),
) {
    let engine = cores.engine(0);
    let (read, held, behind) = (
        key_on(cores.count(), 0, "read"),
        key_on(cores.count(), 0, "held"),
        key_on(cores.count(), 0, "behind"),
    );
    let (near, far) = (
        key_on(cores.count(), 1, "near"),
        key_on(cores.count(), 2, "far"),
    );
    let mut read_only = pending(engine.submit(unit_of(&[
        Operation::Get {
            key: read.as_bytes(),
        },
        Operation::Get {
            key: near.as_bytes(),
        },
    ])));
    cores.settle();
    let mut outcomes = completed(&mut read_only);
    assert_eq!(outcomes.got(), Ok(None));
    assert_eq!(outcomes.got(), Ok(None));
    drop(outcomes);

    let mut first = pending(engine.submit(unit_of(&[
        Operation::PushBack {
            key: held.as_bytes(),
            elements: Elements::Slices(&[b"x"]),
        },
        set_operation(&far, b"first"),
    ])));
    let mut until_sweep_needed = pin!(engine.until_sweep_needed());
    assert!(
        until_sweep_needed
            .as_mut()
            .poll(&mut Context::from_waker(sweeper))
            .is_pending()
    );
    let mut waiter = blocking_pop(engine, held.as_bytes());
    assert!(!waiter.is_waiter(), "阻塞弹出在 VLL 里排在队首之后");
    after_pop();

    let mut second = pending(engine.submit(unit_of(&[
        set_operation(&behind, b"second"),
        set_operation(&near, b"second"),
    ])));
    let mut queued = pending(engine.submit(unit_of(&[Operation::Get {
        key: behind.as_bytes(),
    }])));
    assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
    assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
    after_departure();

    engine.sweep();
    assert_eq!(completed(&mut queued).got(), Ok(Some(&b"second"[..])));
    cores.settle();
    assert_eq!(
        popped(&mut waiter).as_deref(),
        Some(&b"x"[..]),
        "队首离开时授予排队的阻塞弹出"
    );
    let mut outcomes = completed(&mut first);
    assert_eq!(outcomes.pushed(), Ok(1));
    outcomes.stored();
    drop(outcomes);
    let mut outcomes = completed(&mut second);
    outcomes.stored();
    outcomes.stored();
    drop(outcomes);
    assert!(cores.are_quiescent());
}

/// 键都在本核的单元。
mod local_unit {
    use std::task::Waker;

    use rstest::rstest;

    use crate::engine::testing::{Cores, blocking_pop, flagged, get, poll, popped, ready, unit_of};
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, Engine, key_on};

    #[test]
    fn a_unit_pops_its_own_push_before_waiters_do() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"list");
        let flag = flagged(&mut waiter);

        let unit = unit_of(&[
            Operation::PushBack {
                key: b"list",
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::PopFront { key: b"list" },
        ]);
        let mut outcomes = ready(engine.submit(unit));
        assert_eq!(outcomes.pushed(), Ok(1));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        drop(outcomes);

        assert!(!flag.is_set());
        assert!(
            poll(&mut waiter, Waker::noop()).is_pending(),
            "单元自己取走了元素，等待者仍在等"
        );
    }

    #[test]
    fn a_list_recreated_within_one_unit_still_reaches_the_waiter() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"list");

        let unit = unit_of(&[
            Operation::PushBack {
                key: b"list",
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::PopFront { key: b"list" },
            Operation::PushBack {
                key: b"list",
                elements: Elements::Slices(&[b"b"]),
            },
        ]);
        let mut outcomes = ready(engine.submit(unit));
        assert_eq!(outcomes.pushed(), Ok(1));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"b"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_unit_executes_and_hands_off_even_if_no_outcome_is_taken() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"list");

        let unit = unit_of(&[
            Operation::Set {
                key: b"key",
                value: b"value",
            },
            Operation::PushBack {
                key: b"list",
                elements: Elements::Slices(&[b"a"]),
            },
        ]);
        drop(engine.submit(unit));

        assert_eq!(get(&engine, b"key").as_deref(), Some(&b"value"[..]));
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
    }

    #[rstest]
    #[case::single_core(1)]
    #[case::two_cores(2)]
    fn a_unit_with_every_key_local_sends_nothing(#[case] count: usize) {
        let cores = Cores::new(count);
        let engine = cores.engine(0);
        let (key, list) = (
            key_on(cores.count(), 0, "key"),
            key_on(cores.count(), 0, "list"),
        );
        let unit = unit_of(&[
            Operation::Set {
                key: key.as_bytes(),
                value: b"value",
            },
            Operation::PushBack {
                key: list.as_bytes(),
                elements: Elements::Slices(&[b"a"]),
            },
        ]);
        let mut outcomes = ready(engine.submit(unit));
        outcomes.stored();
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        let mut waiter = blocking_pop(engine, key_on(cores.count(), 0, "empty").as_bytes());
        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.network().is_empty(), "键都在本核的单元不发消息");
        assert!(cores.are_quiescent());
        assert!(!engine.needs_sweep(), "没有登记，也就不需要扫描");
    }
}

/// 键在本核的阻塞弹出。
mod local_blocking_pop {
    use std::sync::Arc;
    use std::task::Waker;

    use crate::engine::testing::{blocking_pop, flagged, poll, pop, popped, push, ready, unit_of};
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, Engine, WrongType};

    #[test]
    fn a_handoff_follows_enqueue_order_and_leaves_the_rest_waiting() {
        let engine = Engine::new();
        let mut waiters: Vec<_> = (0..3).map(|_| blocking_pop(&engine, b"list")).collect();
        let flags: Vec<_> = waiters.iter_mut().map(flagged).collect();

        push(&engine, b"list", &[b"a", b"b"]);
        assert!(flags[0].is_set() && flags[1].is_set());
        assert!(!flags[2].is_set(), "元素只够前两个等待者");
        assert_eq!(popped(&mut waiters[0]).as_deref(), Some(&b"a"[..]));
        assert_eq!(popped(&mut waiters[1]).as_deref(), Some(&b"b"[..]));
        assert!(poll(&mut waiters[2], &Waker::from(Arc::clone(&flags[2]))).is_pending());

        push(&engine, b"list", &[b"c", b"d"]);
        assert!(flags[2].is_set());
        assert_eq!(popped(&mut waiters[2]).as_deref(), Some(&b"c"[..]));
        assert_eq!(pop(&engine, b"list").unwrap().as_deref(), Some(&b"d"[..]));
        drop(waiters);
        assert!(engine.is_quiescent());
    }

    #[test]
    fn an_immediate_pop_inserts_no_pending_unit() {
        let engine = Engine::new();
        push(&engine, b"list", &[b"a"]);
        let mut outcomes = ready(engine.pop_front_or_wait(b"list"));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        drop(outcomes);
        assert!(engine.is_quiescent(), "当场弹出不插入待定单元");

        let mut waiter = blocking_pop(&engine, b"list");
        push(&engine, b"list", &[b"b", b"c"]);
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"b"[..]));
        assert_eq!(pop(&engine, b"list").unwrap().as_deref(), Some(&b"c"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_waiter_keeps_waiting_when_the_key_is_no_longer_a_list() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"key");

        let unit = unit_of(&[
            Operation::PushBack {
                key: b"key",
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::Set {
                key: b"key",
                value: b"string",
            },
        ]);
        drop(engine.submit(unit));

        assert!(poll(&mut waiter, Waker::noop()).is_pending());
        let mut outcomes = ready(engine.pop_front_or_wait(b"key"));
        assert_eq!(outcomes.popped(), Err(WrongType));
    }

    #[test]
    fn a_cancel_after_the_handoff_still_yields_the_element() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"list");
        push(&engine, b"list", &[b"a"]);

        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_cancelled_wait_completes_empty() {
        let engine = Engine::new();
        let mut waiter = blocking_pop(&engine, b"list");
        let flag = flagged(&mut waiter);

        waiter.cancel_wait();
        assert!(flag.is_set(), "本核的取消当场定下结果，唤醒句柄");
        assert_eq!(popped(&mut waiter), None);
        assert!(engine.is_quiescent());

        push(&engine, b"list", &[b"a"]);
        assert_eq!(
            pop(&engine, b"list").unwrap().as_deref(),
            Some(&b"a"[..]),
            "取消之后的元素留在列表里"
        );
    }

    #[test]
    fn dropping_a_handle_cancels_its_waiter_or_abandons_its_element() {
        let engine = Engine::new();
        let abandoned = blocking_pop(&engine, b"list");
        let mut waiter = blocking_pop(&engine, b"list");
        drop(abandoned);

        push(&engine, b"list", &[b"a"]);
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());

        let handed_off = blocking_pop(&engine, b"list");
        push(&engine, b"list", &[b"b"]);
        drop(handed_off);
        assert!(engine.is_quiescent(), "交接之后析构句柄，元素随之丢弃");
        assert_eq!(pop(&engine, b"list"), Ok(None));
    }
}

/// 有操作落在别的 shard 上的单元：单 shard 单元经 `Execute` 往返；多 shard 单元先在各部分上
/// 准入，锁点之后再执行。
mod unit_across_shards {
    use std::task::{Poll, Waker};

    use crate::engine::key_on;
    use crate::engine::testing::{
        Cores, EventKind, MessageKind, Recorder, flagged, get, pending, poll, ready, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;

    #[test]
    fn a_remote_unit_completes_when_its_executed_report_arrives() {
        let cores = Cores::new(2);
        let key = key_on(cores.count(), 1, "key");
        let unit = unit_of(&[Operation::Set {
            key: key.as_bytes(),
            value: b"value",
        }]);
        let mut handle = pending(cores.engine(0).submit(unit));
        let flag = flagged(&mut handle);

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Execute]);
        assert!(!flag.is_set(), "结果随 Executed 回到协调者");
        assert_eq!(
            get(cores.engine(1), key.as_bytes()).as_deref(),
            Some(&b"value"[..])
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        assert!(flag.is_set());
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("Executed 到达之后句柄完成")
        };
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_unit_across_shards_admits_each_part_once_and_writes_only_after_the_lock_point() {
        let cores = Cores::new(3);
        let recorder = Recorder::install();
        let executed_shards = || -> Vec<usize> {
            recorder
                .take()
                .into_iter()
                .filter(|event| matches!(event.kind, EventKind::Executed))
                .map(|event| event.shard.index())
                .collect()
        };
        let keys = [
            key_on(cores.count(), 1, "a"),
            key_on(cores.count(), 2, "b"),
            key_on(cores.count(), 1, "c"),
            key_on(cores.count(), 0, "d"),
            key_on(cores.count(), 2, "e"),
        ];
        let operations: Vec<_> = keys
            .iter()
            .map(|key| Operation::Set {
                key: key.as_bytes(),
                value: key.as_bytes(),
            })
            .collect();
        let mut handle = pending(cores.engine(0).submit(unit_of(&operations)));
        assert!(
            executed_shards().is_empty(),
            "本核的部分在提交时只获得授予，锁点之前不写"
        );

        let one = cores.deliver(0, 1).expect("发往 1 号 shard 的 Admit");
        let two = cores.deliver(0, 2).expect("发往 2 号 shard 的 Admit");
        assert_eq!(
            (one.kind, two.kind),
            (MessageKind::Admit, MessageKind::Admit)
        );
        assert_eq!(one.unit, two.unit, "各部分属于同一个单元");
        assert!(
            cores.deliver(0, 1).is_none() && cores.deliver(0, 2).is_none(),
            "每个 shard 的操作合成一条 Admit"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(executed_shards().is_empty(), "还差 2 号 shard 的授予");
        assert_eq!(cores.deliver_kinds(2, 0), [MessageKind::VerdictGranted]);
        assert_eq!(executed_shards(), [0], "锁点之后本核的部分随 Proceed 执行");

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Proceed]);
        assert_eq!(executed_shards(), [1, 2]);
        cores.deliver_all();
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("各部分的 Executed 都已到达")
        };
        for _ in &keys {
            outcomes.stored();
        }
        drop(outcomes);
        for (key, shard) in keys.iter().zip([1, 2, 1, 0, 2]) {
            assert_eq!(
                get(cores.engine(shard), key.as_bytes()).as_deref(),
                Some(key.as_bytes())
            );
        }
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_unit_across_shards_reassembles_outcomes_in_call_order() {
        let cores = Cores::new(3);
        let keys: Vec<String> = (0..3)
            .map(|shard| key_on(cores.count(), shard, "key"))
            .collect();
        for (shard, key) in keys.iter().enumerate() {
            let unit = unit_of(&[Operation::Set {
                key: key.as_bytes(),
                value: key.as_bytes(),
            }]);
            ready(cores.engine(shard).submit(unit)).stored();
        }

        let [zero, one, two] = [0, 1, 2].map(|shard| keys[shard].as_bytes());
        let unit = unit_of(&[
            Operation::Get { key: two },
            Operation::Get { key: zero },
            Operation::Get { key: one },
            Operation::Delete { key: one },
            Operation::Get { key: two },
            Operation::Get { key: one },
        ]);
        let mut handle = pending(cores.engine(0).submit(unit));
        let flag = flagged(&mut handle);

        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(2, 0), [MessageKind::VerdictGranted]);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(!flag.is_set(), "1 号 shard 的部分含写，锁点之后才执行");
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        assert_eq!(
            cores.deliver_kinds(0, 2),
            [MessageKind::Depart],
            "只读的部分单向离开"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        assert!(flag.is_set());

        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("各部分的 Executed 都已到达")
        };
        assert_eq!(outcomes.got(), Ok(Some(two)));
        assert_eq!(outcomes.got(), Ok(Some(zero)));
        assert_eq!(outcomes.got(), Ok(Some(one)));
        assert!(outcomes.deleted());
        assert_eq!(outcomes.got(), Ok(Some(two)));
        assert_eq!(outcomes.got(), Ok(None), "同一部分里的操作按调用顺序执行");
        drop(outcomes);
        assert!(cores.are_quiescent());
    }
}

/// 键在别的 shard 上的阻塞弹出。
mod remote_blocking_pop {
    use std::task::{Poll, Waker};

    use super::remote_list;
    use crate::engine::testing::{
        Cores, MessageKind, blocking_pop, flagged, pending, poll, pop, popped, push, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, key_on};

    #[test]
    fn a_remote_blocking_pop_pops_on_the_shard_when_the_list_has_elements() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);

        let mut handle = blocking_pop(cores.engine(0), list.as_bytes());
        handle.cancel_wait();
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::PopFrontOrWait]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Pop]);
        assert_eq!(
            popped(&mut handle).as_deref(),
            Some(&b"a"[..]),
            "当场的弹出先于取消意图"
        );
        assert!(
            cores.are_quiescent(),
            "当场弹出定下了结果，没有等待者可取消"
        );
    }

    #[test]
    fn a_remote_blocking_pop_is_a_waiter_once_it_is_enqueued() {
        let cores = Cores::new(2);
        let local = blocking_pop(
            cores.engine(0),
            key_on(cores.count(), 0, "local").as_bytes(),
        );
        assert!(local.is_waiter(), "本核的阻塞弹出当场入队等待者");

        let list = remote_list(&cores);
        let mut remote = blocking_pop(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut remote);
        assert!(!remote.is_waiter(), "Pop 到达之前只等一次往返");
        cores.deliver_all();
        assert!(flag.is_set(), "入队等待者时唤醒句柄");
        assert!(remote.is_waiter());

        drop((local, remote));
        cores.deliver_all();
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_handoff_to_a_remote_waiter_crosses_to_its_coordinator() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);
        cores.deliver_all();
        assert!(flag.take(), "入队 1 号 shard 上的等待者时唤醒句柄");
        let flag = flagged(&mut waiter);

        push(cores.engine(1), list.as_bytes(), &[b"a", b"b"]);
        assert!(!flag.is_set(), "交接经消息送到等待者的协调者");
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::HandedOff]);
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert_eq!(pop(cores.engine(1), list.as_bytes()), Ok(Some("b".into())));

        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let unit = unit_of(&[Operation::PushBack {
            key: list.as_bytes(),
            elements: Elements::Slices(&[b"c"]),
        }]);
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Execute]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::HandedOff, MessageKind::Executed],
            "shard 先交接，再回复追加的结果"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"c"[..]));
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("Executed 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_cancel_before_the_waiter_id_arrives_is_sent_once_it_arrives() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);

        waiter.cancel_wait();
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::PopFrontOrWait],
            "编号未到，取消只记下意图"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Pop]);
        assert!(flag.take(), "入队等待者时唤醒句柄");
        let flag = flagged(&mut waiter);
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Cancel],
            "编号一到就发出取消"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.are_quiescent());

        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(Some("a".into())),
            "取消之后的元素留在列表里"
        );
    }

    #[test]
    fn a_cancel_reaching_the_shard_after_the_handed_off_element_was_taken_sends_no_reply() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let flag = flagged(&mut waiter);

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::HandedOff],
            "交接的 HandedOff 在 Cancel 到达 shard 之前就已到达"
        );
        assert!(flag.is_set());
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "已发出、还没到 shard 的取消不改写交接定下的结果"
        );
        assert!(
            cores.engine(0).is_quiescent(),
            "Cancel 还在路上，待定单元已经回收"
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert!(cores.are_quiescent(), "取消落空不回复");
    }

    #[test]
    fn a_cancel_crossing_a_handoff_reclaims_the_detached_unit_when_handed_off_arrives() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        drop(waiter);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert!(
            !cores.engine(0).is_quiescent(),
            "脱离句柄的待定单元等交接的 HandedOff"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::HandedOff]);
        assert!(
            cores.are_quiescent(),
            "HandedOff 到达即回收，落空的取消没有回复"
        );
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "交接给脱离句柄的待定单元的元素随之丢弃"
        );
    }

    #[test]
    fn a_handle_dropped_after_a_crossing_handoff_reclaims_its_unit_at_once() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert_eq!(
            cores.deliver(1, 0).map(|observed| observed.kind),
            Some(MessageKind::HandedOff)
        );
        drop(waiter);
        assert!(
            cores.are_quiescent(),
            "结果已定、没有待回复，脱离句柄即回收"
        );
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "交接给脱离句柄的待定单元的元素随之丢弃"
        );
    }

    #[test]
    fn a_cancel_reaching_the_shard_first_completes_empty() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert_eq!(popped(&mut waiter), None);
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(Some("a".into())),
            "取消先生效，元素留在列表里"
        );
        assert!(cores.are_quiescent());
    }
}

/// 单 shard 单元的准入：与在途的登记冲突时排队，离开与扫描授予排队的登记。
mod admission {
    use std::future::Future;
    use std::pin::pin;
    use std::slice;
    use std::sync::Arc;
    use std::task::{Context, Waker};

    use crate::engine::testing::Flag;
    use crate::engine::testing::{
        Cores, MessageKind, completed, flagged, get, pending, pop, ready, set_operation, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, Engine, Handle, key_on};

    #[test]
    fn a_local_unit_runs_at_once_beside_a_registration_and_queues_behind_a_conflicting_one() {
        let cores = Cores::new(2);
        let engine = cores.engine(0);
        let (locked, free, remote) = (
            key_on(cores.count(), 0, "locked"),
            key_on(cores.count(), 0, "free"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(engine.submit(unit_of(&[
            set_operation(&locked, b"across"),
            set_operation(&remote, b"across"),
        ])));

        ready(engine.submit(unit_of(&[set_operation(&free, b"local")]))).stored();
        assert_eq!(
            get(engine, free.as_bytes()).as_deref(),
            Some(&b"local"[..]),
            "与登记不冲突的本核单元当场执行"
        );
        let mut queued = pending(engine.submit(unit_of(&[Operation::Get {
            key: locked.as_bytes(),
        }])));
        let flag = flagged(&mut queued);
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Admit],
            "排队的本核单元不发消息"
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(
            flag.is_set(),
            "本核的部分随 Proceed 执行并离开，级联完成排队的单元"
        );
        assert_eq!(
            completed(&mut queued).got(),
            Ok(Some(&b"across"[..])),
            "排队的单元排在多 shard 单元之后"
        );

        cores.settle();
        let mut outcomes = completed(&mut across);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_single_shard_unit_queues_behind_a_part_and_runs_when_the_part_departs() {
        let cores = Cores::new(2);
        let (local, remote) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            set_operation(&local, b"across"),
            set_operation(&remote, b"across"),
        ])));
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);

        let mut queued = pending(cores.engine(0).submit(unit_of(&[Operation::Get {
            key: remote.as_bytes(),
        }])));
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Execute],
            "单 shard 单元仍以 Execute 交给所属的 shard"
        );
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::VerdictGranted],
            "与登记冲突的 Execute 排队，不回复"
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        let replies: Vec<_> = std::iter::from_fn(|| cores.deliver(1, 0))
            .map(|observed| (observed.kind, observed.unit))
            .collect();
        assert_eq!(
            replies,
            [
                (MessageKind::Executed, across.unit_tag()),
                (MessageKind::Executed, queued.unit_tag()),
            ],
            "部分离开之后级联执行排队的单元"
        );
        assert_eq!(completed(&mut queued).got(), Ok(Some(&b"across"[..])));
        let mut outcomes = completed(&mut across);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn registrations_list_each_shard_queue_in_key_order() {
        let cores = Cores::new(2);
        let (local, remote) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            set_operation(&local, b"across"),
            set_operation(&remote, b"across"),
        ])));
        let mut queued = pending(cores.engine(0).submit(unit_of(&[Operation::Get {
            key: remote.as_bytes(),
        }])));
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Admit, MessageKind::Execute]
        );

        let here: Vec<_> = cores
            .engine(0)
            .registrations()
            .into_iter()
            .map(|registered| (registered.unit, registered.is_granted))
            .collect();
        assert_eq!(here, [(across.unit_tag(), true)], "本核的部分也登记");
        let there = cores.engine(1).registrations();
        let listed: Vec<_> = there
            .iter()
            .map(|registered| (registered.unit, registered.is_granted))
            .collect();
        assert_eq!(
            listed,
            [(across.unit_tag(), true), (queued.unit_tag(), false)],
            "与部分冲突的单元排在它之后"
        );
        assert!(there[0].key < there[1].key, "按排序键升序");

        cores.settle();
        assert!(cores.engine(0).registrations().is_empty());
        assert!(cores.engine(1).registrations().is_empty());
        assert_eq!(completed(&mut queued).got(), Ok(Some(&b"across"[..])));
        let mut outcomes = completed(&mut across);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_cascade_runs_queued_single_shard_units_in_key_order() {
        const ELEMENTS: [&[u8]; 3] = [b"1", b"2", b"3"];
        let cores = Cores::new(2);
        let engine = cores.engine(0);
        let (list, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(engine.submit(unit_of(&[
            Operation::PushBack {
                key: list.as_bytes(),
                elements: Elements::Slices(&[b"m"]),
            },
            set_operation(&remote, b"across"),
        ])));
        let mut queued: Vec<Handle<'_>> = ELEMENTS
            .iter()
            .map(|element| {
                pending(engine.submit(unit_of(&[Operation::PushBack {
                    key: list.as_bytes(),
                    elements: Elements::Slices(slice::from_ref(element)),
                }])))
            })
            .collect();

        cores.settle();
        for (handle, length) in queued.iter_mut().zip([2, 3, 4]) {
            assert_eq!(
                completed(handle).pushed(),
                Ok(length),
                "离开授予新队首，排队的单元按排序键依次执行"
            );
        }
        let mut outcomes = completed(&mut across);
        assert_eq!(outcomes.pushed(), Ok(1));
        outcomes.stored();
        drop(outcomes);
        let drained: Vec<_> =
            std::iter::from_fn(|| pop(engine, list.as_bytes()).unwrap()).collect();
        assert_eq!(drained, ["m", "1", "2", "3"]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_sweep_grants_a_queued_registration_that_a_departure_behind_the_head_unblocked() {
        let cores = Cores::new(3);
        let engine = cores.engine(0);
        let (head, behind) = (
            key_on(cores.count(), 0, "head"),
            key_on(cores.count(), 0, "behind"),
        );
        let (far, near) = (
            key_on(cores.count(), 2, "far"),
            key_on(cores.count(), 1, "near"),
        );
        // 队首单元的远端部分在 2 号 shard 上：测试推迟它的锁点，它的登记一直留在队首。
        let mut first = pending(engine.submit(unit_of(&[
            set_operation(&head, b"first"),
            set_operation(&far, b"first"),
        ])));
        let mut second = pending(engine.submit(unit_of(&[
            set_operation(&behind, b"second"),
            set_operation(&near, b"second"),
        ])));
        let mut queued = pending(engine.submit(unit_of(&[Operation::Get {
            key: behind.as_bytes(),
        }])));
        let flag = flagged(&mut queued);
        let sweeper = Arc::new(Flag::default());
        let mut until_sweep_needed = pin!(engine.until_sweep_needed());
        let waker = Waker::from(Arc::clone(&sweeper));
        let mut context = Context::from_waker(&waker);
        assert!(until_sweep_needed.as_mut().poll(&mut context).is_pending());

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(
            !flag.is_set(),
            "离开的登记不在队首，队首已获授予，离开不授予排队的登记"
        );
        assert!(sweeper.is_set(), "离开之后需要扫描，唤醒扫描任务");
        assert!(until_sweep_needed.as_mut().poll(&mut context).is_ready());
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        let mut outcomes = completed(&mut second);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(!flag.is_set(), "只靠授予队首等不到它");

        engine.sweep();
        assert!(flag.is_set(), "扫描授予排队的登记，在同一步执行");
        assert!(!engine.needs_sweep());
        assert_eq!(completed(&mut queued).got(), Ok(Some(&b"second"[..])));
        cores.settle();
        let mut outcomes = completed(&mut first);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_blocking_pop_queued_after_a_departure_that_left_nothing_queued_keeps_the_sweeper_waiting()
    {
        let cores = Cores::new(3);
        let flag = Arc::new(Flag::default());
        super::sweep_around_a_queued_blocking_pop(
            &cores,
            &Waker::from(Arc::clone(&flag)),
            || {
                assert!(
                    !flag.is_set() && !cores.engine(0).needs_sweep(),
                    "离开时没有排队的登记，此后排队的阻塞弹出已按当时的状态判定，不需要扫描"
                );
            },
            || {
                assert!(
                    flag.is_set(),
                    "扫描任务留下的 waker 没有丢失：此后的离开留下排队的登记时唤醒它"
                );
            },
        );
    }

    #[test]
    fn a_single_core_never_needs_a_sweep_and_sweeping_does_nothing() {
        let engine = Engine::new();
        let mut until_sweep_needed = pin!(engine.until_sweep_needed());
        assert!(
            until_sweep_needed
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        engine.sweep();
        assert!(engine.is_quiescent());
    }
}

/// 锁点：各部分都获得授予之后，只读的部分离开，含写的部分执行、收尾、离开。
mod lock_point {
    use crate::engine::testing::{
        Cores, Event, EventKind, MessageKind, Recorder, blocking_pop, completed, flagged, pending,
        popped, push, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, key_on};

    #[test]
    fn a_read_only_unit_settles_after_one_round_trip_before_its_departs_arrive() {
        let cores = Cores::new(2);
        let (local, remote) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
        );
        push(cores.engine(1), remote.as_bytes(), &[b"x"]);
        let mut handle = pending(cores.engine(0).submit(unit_of(&[
            Operation::Get {
                key: remote.as_bytes(),
            },
            Operation::Get {
                key: local.as_bytes(),
            },
        ])));
        let flag = flagged(&mut handle);

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(flag.is_set(), "读随授予带回，一个往返之后在锁点定下结果");
        let mut outcomes = completed(&mut handle);
        assert!(outcomes.got().is_err(), "远端的键是列表");
        assert_eq!(outcomes.got(), Ok(None));
        drop(outcomes);
        assert!(
            !cores.are_quiescent(),
            "单向的 Depart 还没送达，远端的登记还在"
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Depart]);
        assert!(cores.network().is_empty(), "Depart 不回复");
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_proceeding_part_hands_off_to_a_waiter_before_its_executed_and_before_departing() {
        let cores = Cores::new(2);
        let recorder = Recorder::install();
        let (list, local) = (
            key_on(cores.count(), 1, "list"),
            key_on(cores.count(), 0, "local"),
        );
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.settle();
        assert!(waiter.is_waiter());
        let mut pusher = pending(cores.engine(0).submit(unit_of(&[
            Operation::PushBack {
                key: list.as_bytes(),
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::Set {
                key: local.as_bytes(),
                value: b"value",
            },
        ])));
        recorder.take();

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        let granted = recorder.take();
        let [
            Event {
                kind: EventKind::Granted { key: granted_key },
                ..
            },
        ] = granted.as_slice()
        else {
            panic!("1 号 shard 上的部分获得授予：{granted:?}")
        };
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        recorder.take();
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        let events = recorder.take();
        let [executed, handed_off, departed] = events.as_slice() else {
            panic!("执行、交接、离开各一件：{events:?}")
        };
        assert!(
            matches!(executed.kind, EventKind::Executed)
                && executed.unit == Some(pusher.unit_tag())
        );
        assert!(
            matches!(&handed_off.kind, EventKind::HandedOff { element } if element == "a")
                && handed_off.unit == Some(waiter.unit_tag()),
            "收尾先把新建的列表交接给等待者"
        );
        assert!(
            matches!(departed.kind, EventKind::Departed { key } if key == *granted_key)
                && departed.unit == Some(pusher.unit_tag()),
            "交接之后登记才离开"
        );
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::HandedOff, MessageKind::Executed],
            "交接的 HandedOff 先于部分的 Executed"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        let mut outcomes = completed(&mut pusher);
        assert_eq!(outcomes.pushed(), Ok(1));
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }
}

/// 拒绝与新一轮：排序键乱序到达，遇到排序键更大、已授予并且冲突的登记时遭到拒绝。
mod rounds {
    use crate::engine::key_on;
    use crate::engine::testing::{
        Cores, MessageKind, completed, get, pending, set_operation, unit_of,
    };

    #[test]
    fn an_anchored_unit_advances_its_queued_part_once_and_drops_the_superseded_grant() {
        let cores = Cores::new(3);
        let (x, y) = (key_on(cores.count(), 1, "x"), key_on(cores.count(), 2, "y"));
        let (w, u) = (key_on(cores.count(), 0, "w"), key_on(cores.count(), 0, "u"));
        cores.clock(1).set(1_000);
        let mut c = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&y, b"c"), set_operation(&w, b"c")])),
        );
        let mut a = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&x, b"a"), set_operation(&y, b"a")])),
        );
        let mut b = pending(
            cores
                .engine(1)
                .submit(unit_of(&[set_operation(&x, b"b"), set_operation(&u, b"b")])),
        );

        assert_eq!(
            cores.deliver_kinds(0, 2),
            [MessageKind::Admit, MessageKind::Admit]
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(
            cores.deliver_kinds(2, 0),
            [MessageKind::VerdictGranted, MessageKind::VerdictQueued],
            "A 在 2 号 shard 上排在排序键更小的 C 之后"
        );
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::Admit, MessageKind::VerdictQueued],
            "1 号 shard 上已授予冲突的 B 排序键更大，A 当场顺延锚定在队尾排队"
        );
        assert_eq!(
            cores.deliver_kinds(0, 2),
            [MessageKind::Proceed, MessageKind::Advance],
            "C 越过锁点；A 收齐锚定裁决后向落后部分发送单次 Advance"
        );
        assert_eq!(
            cores.deliver_kinds(2, 0),
            [
                MessageKind::Executed,
                MessageKind::Granted,
                MessageKind::VerdictGranted,
            ],
            "C 离开授予 A 在旧键排队的登记，那条 Granted 先于 Advance 的裁决到达，A 丢弃它"
        );
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::VerdictGranted],
            "1 号 shard 已锚定在最大键 K*，无需重复发送操作载荷"
        );
        cores.settle();
        for handle in [&mut c, &mut a, &mut b] {
            let mut outcomes = completed(handle);
            outcomes.stored();
            outcomes.stored();
        }
        for (shard, key, value) in [(1, &x, "a"), (2, &y, "a"), (0, &w, "c"), (0, &u, "b")] {
            assert_eq!(
                get(cores.engine(shard), key.as_bytes()).as_deref(),
                Some(value.as_bytes()),
                "各 shard 上按排序键 C、B、A 的次序写入"
            );
        }
        assert!(cores.are_quiescent());
    }

    #[test]
    fn multiple_out_of_order_shards_converge_to_the_maximum_anchor_in_one_advance() {
        let cores = Cores::new(3);
        let (x, y) = (key_on(cores.count(), 1, "x"), key_on(cores.count(), 2, "y"));
        let (b0, d0) = (key_on(cores.count(), 0, "b"), key_on(cores.count(), 0, "d"));
        cores.clock(1).set(1_000);
        cores.clock(2).set(2_000);
        let mut b = pending(cores.engine(1).submit(unit_of(&[
            set_operation(&x, b"b"),
            set_operation(&b0, b"b"),
        ])));
        let mut d = pending(cores.engine(2).submit(unit_of(&[
            set_operation(&y, b"d"),
            set_operation(&d0, b"d"),
        ])));
        let mut a = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&x, b"a"), set_operation(&y, b"a")])),
        );

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::Admit, MessageKind::VerdictQueued],
            "A 在 1 号 shard 上顺延锚定于 >1000 的键，等待 2 号 shard 裁决后统一收敛"
        );
        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Admit]);
        assert_eq!(
            cores.deliver_kinds(2, 0),
            [MessageKind::Admit, MessageKind::VerdictQueued],
            "A 在 2 号 shard 上顺延锚定于 >2000 的最大键 K*"
        );
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::VerdictGranted, MessageKind::Advance],
            "收齐全部锚定裁决后仅向 1 号 shard 发一次 Advance(K*)"
        );
        assert_eq!(
            cores.deliver_kinds(0, 2),
            [MessageKind::VerdictGranted],
            "2 号 shard 已在 K*，不发送多余请求"
        );
        cores.settle();
        for handle in [&mut b, &mut d, &mut a] {
            let mut outcomes = completed(handle);
            outcomes.stored();
            outcomes.stored();
        }
        for (shard, key, value) in [(1, &x, "a"), (2, &y, "a"), (0, &b0, "b"), (0, &d0, "d")] {
            assert_eq!(
                get(cores.engine(shard), key.as_bytes()).as_deref(),
                Some(value.as_bytes())
            );
        }
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_advance_unblocks_single_shard_units_queued_behind_the_old_key_first() {
        let cores = Cores::new(3);
        let (x, y, z) = (
            key_on(cores.count(), 1, "x"),
            key_on(cores.count(), 2, "y"),
            key_on(cores.count(), 0, "z"),
        );
        cores.clock(2).set(1_000);
        let mut b = pending(
            cores
                .engine(2)
                .submit(unit_of(&[set_operation(&y, b"b"), set_operation(&z, b"b")])),
        );
        let mut a = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&x, b"a"), set_operation(&y, b"a")])),
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        let mut queued = pending(
            cores
                .engine(1)
                .submit(unit_of(&[set_operation(&x, b"queued")])),
        );

        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Admit]);
        assert_eq!(
            cores.deliver_kinds(2, 0),
            [MessageKind::Admit, MessageKind::VerdictQueued]
        );
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted],);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Advance]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::VerdictGranted],
            "A 前移到 K* 时让出队首，排在旧键后的单 shard 单元当场执行离开，A 随即在 K* 获得授予"
        );
        completed(&mut queued).stored();
        cores.settle();
        for handle in [&mut b, &mut a] {
            let mut outcomes = completed(handle);
            outcomes.stored();
            outcomes.stored();
        }
        assert_eq!(
            get(cores.engine(1), x.as_bytes()).as_deref(),
            Some(&b"a"[..]),
            "排队的单元先于前移后的 A 写入"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_older_cross_shard_unit_completes_under_sustained_local_contention_without_starving() {
        let cores = Cores::new(3);
        let (x, y, z) = (
            key_on(cores.count(), 0, "x"),
            key_on(cores.count(), 1, "y"),
            key_on(cores.count(), 2, "z"),
        );
        cores.clock(1).set(1_000);

        let mut blocker = pending(cores.engine(1).submit(unit_of(&[
            set_operation(&y, b"b0"),
            set_operation(&z, b"b0"),
        ])));
        let mut early = pending(cores.engine(0).submit(unit_of(&[
            set_operation(&x, b"early"),
            set_operation(&y, b"early"),
        ])));

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::VerdictQueued],
            "early 在分片 1 遇到 blocker 顺延锚定并排队，在分片 0 本地发起单次 Advance"
        );

        let mut later_units = Vec::new();
        for wave in 1..=32u32 {
            cores.clock(1).advance(100);
            let value = format!("wave:{wave}");
            later_units.push(pending(cores.engine(1).submit(unit_of(&[
                set_operation(&x, value.as_bytes()),
                set_operation(&y, value.as_bytes()),
            ]))));
            assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Admit]);
            assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::VerdictQueued]);
        }

        assert_eq!(cores.deliver_kinds(1, 2), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(2, 1), [MessageKind::VerdictGranted]);
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::Granted],
            "blocker 到达锁点在分片 1 释放后，锚定在位的 early 越过全部 32 波竞争直接获得授予"
        );
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Proceed, MessageKind::Granted],
            "early 在分片 0 立即完成并释放，唤醒身后第 1 波竞争单元，并向分片 1 发送 Proceed"
        );
        assert_eq!(
            cores.deliver_kinds(1, 0),
            [MessageKind::Executed, MessageKind::Proceed]
        );

        let mut early_outcomes = completed(&mut early);
        early_outcomes.stored();
        early_outcomes.stored();
        drop(early_outcomes);
        assert_eq!(cores.engine(0).snapshot().vll_realignments, 1);

        cores.settle();
        let mut blocker_outcomes = completed(&mut blocker);
        blocker_outcomes.stored();
        blocker_outcomes.stored();
        drop(blocker_outcomes);
        for mut handle in later_units {
            let mut outcomes = completed(&mut handle);
            outcomes.stored();
            outcomes.stored();
        }
        assert!(cores.are_quiescent());
    }
}

/// 等准入的阻塞弹出：键在本核、与在途的登记冲突时也交给协调者，授予时才弹出或入队等待者。
mod admitted_blocking_pop {
    use crate::engine::testing::{
        Cores, EventKind, Recorder, blocking_pop, completed, flagged, pending, popped, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, key_on};

    /// 只记下阻塞弹出与取消在 shard 上的事件种类。
    fn waiting_events(recorder: &Recorder) -> Vec<&'static str> {
        recorder
            .take()
            .into_iter()
            .filter_map(|event| match event.kind {
                EventKind::Popped => Some("Popped"),
                EventKind::Enqueued => Some("Enqueued"),
                EventKind::HandedOff { .. } => Some("HandedOff"),
                EventKind::Cancelled => Some("Cancelled"),
                EventKind::CancelMissed => Some("CancelMissed"),
                EventKind::Executed
                | EventKind::Granted { .. }
                | EventKind::Departed { .. }
                | EventKind::Pending => None,
            })
            .collect()
    }

    #[test]
    fn a_deadline_while_waiting_for_admission_cancels_once_the_granted_pop_enqueues() {
        let cores = Cores::new(2);
        let recorder = Recorder::install();
        let (list, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            Operation::Delete {
                key: list.as_bytes(),
            },
            Operation::Set {
                key: remote.as_bytes(),
                value: b"value",
            },
        ])));
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        assert!(!waiter.is_waiter(), "在 VLL 里等准入，还不是等待者");
        waiter.cancel_wait();
        let flag = flagged(&mut waiter);
        assert!(!flag.is_set(), "编号未到，取消只记下意图");
        recorder.take();

        cores.settle();
        assert_eq!(
            waiting_events(&recorder),
            ["Enqueued", "Cancelled"],
            "授予之后入队，记下的取消随即发出并生效"
        );
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter), None);
        let mut outcomes = completed(&mut across);
        assert!(!outcomes.deleted());
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_granted_pop_that_finds_an_element_wins_over_the_cancel_intent() {
        let cores = Cores::new(2);
        let recorder = Recorder::install();
        let (list, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            Operation::PushBack {
                key: list.as_bytes(),
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::Set {
                key: remote.as_bytes(),
                value: b"value",
            },
        ])));
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        waiter.cancel_wait();
        recorder.take();

        cores.settle();
        assert_eq!(waiting_events(&recorder), ["Popped"]);
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "授予时列表有元素，弹出先于取消意图"
        );
        let mut outcomes = completed(&mut across);
        assert_eq!(outcomes.pushed(), Ok(1));
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_local_cancel_overtaken_by_a_handoff_misses_and_the_element_stays_with_the_waiter() {
        let cores = Cores::new(2);
        let recorder = Recorder::install();
        let (list, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            Operation::Delete {
                key: list.as_bytes(),
            },
            Operation::Set {
                key: remote.as_bytes(),
                value: b"value",
            },
        ])));
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        waiter.cancel_wait();
        let mut pusher = pending(cores.engine(0).submit(unit_of(&[Operation::PushBack {
            key: list.as_bytes(),
            elements: Elements::Slices(&[b"a"]),
        }])));
        recorder.take();

        cores.settle();
        assert_eq!(
            waiting_events(&recorder),
            ["Enqueued", "HandedOff", "CancelMissed"],
            "等待者离开授予排队的追加，追加交接给刚入队的等待者，取消随后落空"
        );
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "交接先于本核的取消，结果是元素而不是空"
        );
        assert_eq!(completed(&mut pusher).pushed(), Ok(1));
        let mut outcomes = completed(&mut across);
        assert!(!outcomes.deleted());
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }
}

/// 句柄在完成之前析构：待定单元在每个阶段脱离句柄，待回复到齐时回收。
mod abandon {
    use super::remote_list;
    use crate::engine::key_on;
    use crate::engine::testing::{
        Cores, MessageKind, blocking_pop, get, pending, pop, push, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;

    #[test]
    fn while_admitting_with_parts_outstanding() {
        let cores = Cores::new(3);
        let keys = [0, 1, 2].map(|shard| key_on(cores.count(), shard, "key"));
        let operations: Vec<_> = keys
            .iter()
            .map(|key| Operation::Set {
                key: key.as_bytes(),
                value: b"value",
            })
            .collect();
        drop(pending(cores.engine(0).submit(unit_of(&operations))));

        assert!(!cores.engine(0).is_quiescent(), "两个远端部分的裁决还没到");
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert!(!cores.engine(0).is_quiescent(), "还差一个部分的裁决");
        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(2, 0), [MessageKind::VerdictGranted]);
        assert!(
            !cores.engine(0).is_quiescent(),
            "句柄析构不放弃准入：越过锁点，等两个远端部分的 Executed"
        );
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Proceed]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        assert_eq!(cores.deliver_kinds(0, 2), [MessageKind::Proceed]);
        assert_eq!(cores.deliver_kinds(2, 0), [MessageKind::Executed]);
        assert!(cores.are_quiescent());
        for (shard, key) in keys.iter().enumerate() {
            assert_eq!(
                get(cores.engine(shard), key.as_bytes()),
                Some(b"value".to_vec()),
                "提交之后单元执行到底，与句柄还在不在无关"
            );
        }
    }

    #[test]
    fn while_the_pop_request_is_out_and_the_shard_enqueues_a_waiter() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        drop(blocking_pop(cores.engine(0), list.as_bytes()));

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::PopFrontOrWait]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Pop]);
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Cancel],
            "等待者编号一到就发出取消"
        );
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn while_the_pop_request_is_out_and_the_shard_pops() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        drop(blocking_pop(cores.engine(0), list.as_bytes()));

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::PopFrontOrWait]);
        assert!(!cores.engine(0).is_quiescent(), "等 Pop");
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Pop]);
        assert!(
            cores.are_quiescent(),
            "当场弹出定下了结果，没有等待者可取消"
        );
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "弹出的元素随脱离句柄的待定单元丢弃"
        );
    }

    #[test]
    fn as_a_local_waiter() {
        let cores = Cores::new(2);
        drop(blocking_pop(
            cores.engine(0),
            key_on(cores.count(), 0, "list").as_bytes(),
        ));
        assert!(cores.are_quiescent(), "本核的等待者当场取消，不发消息");
    }

    #[test]
    fn as_a_remote_waiter_before_a_cancel_was_sent() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        drop(waiter);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn as_a_remote_waiter_after_a_cancel_was_sent() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        drop(waiter);
        assert_eq!(
            cores.deliver_kinds(0, 1),
            [MessageKind::Cancel],
            "取消只发一次"
        );
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }
}

/// waker 在借用之外唤醒与析构：重入的 waker 再次借用 engine。
mod wakers {
    use std::rc::Rc;
    use std::task::{Poll, Waker};

    use super::remote_list;
    use crate::engine::testing::{
        Cores, MessageKind, Reentry, blocking_pop, completed, pending, poll, popped, push,
        reentering, unit_of,
    };
    use crate::engine::vocabulary::operation::Operation;
    use crate::engine::{Elements, Engine, key_on};

    #[test]
    fn a_handoff_wakes_the_waiter_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = blocking_pop(&engine, b"list");

        assert!(poll(&mut waiter, &reentering()).is_pending());
        assert!(poll(&mut waiter, &reentering()).is_pending());
        assert_eq!(reentry.count(), 1, "换下的 waker 在借用之外析构");

        push(&engine, b"list", &[b"a"]);
        assert_eq!(reentry.count(), 3, "交接完成的 waker 在借用之外唤醒并析构");
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
    }

    #[test]
    fn a_local_cancel_wakes_the_waiter_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = blocking_pop(&engine, b"list");
        assert!(poll(&mut waiter, &reentering()).is_pending());

        waiter.cancel_wait();
        assert_eq!(
            reentry.count(),
            2,
            "本核的取消当场定下结果，留下的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter), None);
        assert_eq!(reentry.count(), 2, "取走结果时已没有 waker 可析构");
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_dropped_local_waiter_drops_its_waker_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = blocking_pop(&engine, b"list");
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时留下的 waker 在借用之外析构");
        assert!(engine.is_quiescent());
    }

    #[test]
    fn an_executed_report_wakes_the_remote_unit_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let key = key_on(cores.count(), 1, "key");
        let unit = unit_of(&[Operation::Get {
            key: key.as_bytes(),
        }]);
        let mut handle = pending(cores.engine(0).submit(unit));
        assert!(poll(&mut handle, &reentering()).is_pending());

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Execute]);
        assert_eq!(reentry.count(), 0);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        assert_eq!(
            reentry.count(),
            2,
            "Executed 完成的 waker 在借用之外唤醒并析构"
        );
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("Executed 到达之后句柄完成")
        };
        assert_eq!(outcomes.got(), Ok(None));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_handoff_crossing_a_cancel_wakes_the_waiter_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert_eq!(
            cores.deliver(1, 0).map(|observed| observed.kind),
            Some(MessageKind::HandedOff)
        );
        assert_eq!(reentry.count(), 2, "交接完成的 waker 在借用之外唤醒并析构");
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(cores.are_quiescent(), "取消落空不回复，取走结果即回收");
        assert_eq!(reentry.count(), 2);
    }

    #[test]
    fn a_unit_across_shards_wakes_a_local_waiter_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let (list, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 1, "key"),
        );
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let unit = unit_of(&[
            Operation::PushBack {
                key: list.as_bytes(),
                elements: Elements::Slices(&[b"a"]),
            },
            Operation::Set {
                key: remote.as_bytes(),
                value: b"value",
            },
        ]);
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(reentry.count(), 0, "锁点之前本核的部分不执行");
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert_eq!(
            reentry.count(),
            2,
            "本核的部分随 Proceed 交接，完成的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));

        cores.deliver_all();
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("远端部分的 Executed 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_executed_part_wakes_a_waiter_on_its_shard_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 1);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(1), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let unit = unit_of(&[Operation::PushBack {
            key: list.as_bytes(),
            elements: Elements::Slices(&[b"a"]),
        }]);
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Execute]);
        assert_eq!(
            reentry.count(),
            2,
            "收到的部分交接完成的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));

        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Executed]);
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("Executed 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_dropped_remote_waiter_drops_its_waker_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let list = remote_list(&cores);
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时留下的 waker 在借用之外析构");
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Cancel]);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::Cancelled]);
        assert!(
            cores.are_quiescent(),
            "取消的回复到达时回收脱离句柄的待定单元"
        );
        assert_eq!(reentry.count(), 1);
    }

    #[test]
    fn a_cascade_wakes_a_queued_local_unit_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let (locked, remote) = (
            key_on(cores.count(), 0, "locked"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut across = pending(cores.engine(0).submit(unit_of(&[
            Operation::Set {
                key: locked.as_bytes(),
                value: b"value",
            },
            Operation::Set {
                key: remote.as_bytes(),
                value: b"value",
            },
        ])));
        let mut queued = pending(cores.engine(0).submit(unit_of(&[Operation::Get {
            key: locked.as_bytes(),
        }])));
        assert!(poll(&mut queued, &reentering()).is_pending());

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(reentry.count(), 0);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert_eq!(
            reentry.count(),
            2,
            "级联完成排队单元的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(completed(&mut queued).got(), Ok(Some(&b"value"[..])));
        cores.settle();
        let mut outcomes = completed(&mut across);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_read_only_unit_settled_at_the_lock_point_wakes_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let (local, remote) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
        );
        let mut handle = pending(cores.engine(0).submit(unit_of(&[
            Operation::Get {
                key: local.as_bytes(),
            },
            Operation::Get {
                key: remote.as_bytes(),
            },
        ])));
        assert!(poll(&mut handle, &reentering()).is_pending());

        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Admit]);
        assert_eq!(reentry.count(), 0);
        assert_eq!(cores.deliver_kinds(1, 0), [MessageKind::VerdictGranted]);
        assert_eq!(
            reentry.count(),
            2,
            "锁点定下结果的 waker 在借用之外唤醒并析构"
        );
        let mut outcomes = completed(&mut handle);
        assert_eq!(outcomes.got(), Ok(None));
        assert_eq!(outcomes.got(), Ok(None));
        drop(outcomes);
        assert_eq!(cores.deliver_kinds(0, 1), [MessageKind::Depart]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_sweeper_waker_kept_through_a_queued_blocking_pop_wakes_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(3));
        let reentry = Reentry::core(&cores, 0);
        super::sweep_around_a_queued_blocking_pop(
            &cores,
            &reentering(),
            || assert_eq!(reentry.count(), 0, "排队的阻塞弹出不唤醒扫描任务"),
            || assert_eq!(reentry.count(), 1, "扫描任务的 waker 在借用之外唤醒"),
        );
        assert_eq!(reentry.count(), 2, "最后一份 waker 在借用之外析构");
    }
}

/// 记录器收下的事件：本核当场完成的单元没有待定单元，事件的单元为 `None`；协调者插入待定单元时
/// 在本核记下 `Pending`，先于这个单元一切带地址的事件。模拟凭此从事件学到待定单元的地址。
mod observe {
    use crate::engine::key_on;
    use crate::engine::testing::{
        Cores, Event, EventKind, Recorder, blocking_pop, completed, pending, popped, push, ready,
        set_operation, unit_of,
    };

    #[test]
    fn units_completing_at_once_record_their_events_without_a_unit() {
        let cores = Cores::new(2);
        let engine = cores.engine(0);
        let recorder = Recorder::install();
        let (key, list) = (
            key_on(cores.count(), 0, "key"),
            key_on(cores.count(), 0, "list"),
        );

        ready(engine.submit(unit_of(&[set_operation(&key, b"value")]))).stored();
        let events = recorder.take();
        assert!(
            matches!(
                events.as_slice(),
                [Event { shard, unit: None, kind: EventKind::Executed }] if shard.index() == 0
            ),
            "本核当场执行的单元只记下执行：{events:?}"
        );

        push(engine, list.as_bytes(), &[b"a"]);
        recorder.take();
        let element = ready(engine.pop_front_or_wait(list.as_bytes())).popped();
        assert_eq!(element.unwrap().as_deref(), Some(&b"a"[..]));
        let events = recorder.take();
        assert!(
            matches!(
                events.as_slice(),
                [Event { shard, unit: None, kind: EventKind::Popped }] if shard.index() == 0
            ),
            "本核当场弹出不插入待定单元：{events:?}"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_pending_unit_records_pending_on_its_coordinator_before_its_other_events() {
        let cores = Cores::new(2);
        let recorder = Recorder::install();
        let (list, local, remote) = (
            key_on(cores.count(), 0, "list"),
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
        );

        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        let events = recorder.take();
        let [
            Event {
                shard,
                unit: inserted,
                kind: EventKind::Pending,
            },
            Event {
                unit: enqueued,
                kind: EventKind::Enqueued,
                ..
            },
        ] = events.as_slice()
        else {
            panic!("本核入队等待者之前插入待定单元：{events:?}")
        };
        assert_eq!(shard.index(), 0);
        assert_eq!(*inserted, Some(waiter.unit_tag()));
        assert_eq!(*enqueued, Some(waiter.unit_tag()));

        let mut across = pending(cores.engine(0).submit(unit_of(&[
            set_operation(&local, b"value"),
            set_operation(&remote, b"value"),
        ])));
        let events = recorder.take();
        let [
            Event {
                shard,
                unit: inserted,
                kind: EventKind::Pending,
            },
            Event {
                unit: granted,
                kind: EventKind::Granted { .. },
                ..
            },
        ] = events.as_slice()
        else {
            panic!("本核的部分获得授予之前插入待定单元：{events:?}")
        };
        assert_eq!(shard.index(), 0, "待定单元在协调者的核上插入");
        assert_eq!(*inserted, Some(across.unit_tag()));
        assert_eq!(*granted, Some(across.unit_tag()));

        cores.settle();
        let mut outcomes = completed(&mut across);
        outcomes.stored();
        outcomes.stored();
        drop(outcomes);
        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn snapshot_classifies_unit_paths_restarts_and_shard_state() {
        // 1 个桶：同 shard 上的写与一切后续访问冲突，便于构造本核冲突排队与跨核拒绝重启。
        let cores = Cores::with_bucket_bits(2, 0);
        let (local, remote, list) = (
            key_on(cores.count(), 0, "local"),
            key_on(cores.count(), 1, "remote"),
            key_on(cores.count(), 0, "list"),
        );

        // 1. 本核当场准入：写 local + 本核空列表阻塞弹出入队等待者。
        ready(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&local, b"v0")])),
        )
        .stored();
        let mut waiter = blocking_pop(cores.engine(0), list.as_bytes());
        assert_eq!(cores.engine(0).snapshot().keys, 1);
        assert_eq!(cores.engine(0).snapshot().blocked_waiters, 1);
        assert_eq!(cores.engine(0).snapshot().units_local_fast, 2);

        // 2. 远端单 shard 单元。
        let mut remote_set = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&remote, b"v0")])),
        );
        cores.settle();
        completed(&mut remote_set).stored();
        assert_eq!(cores.engine(0).snapshot().units_remote_single_shard, 1);

        // 3. 多 shard 单元占据核 0 的 VLL 授予之后，核 0 上的本核单 shard 写进入冲突排队。
        cores.clock(0).set(10);
        cores.clock(1).set(20);
        let mut first_multi = pending(cores.engine(0).submit(unit_of(&[
            set_operation(&local, b"v1"),
            set_operation(&remote, b"v1"),
        ])));
        // 核 1 上排序键更大的多 shard 单元先在核 1 获得授予，随后让核 0 的 `Admit` 在核 1 遭拒并开启新一轮。
        let mut second_multi = pending(cores.engine(1).submit(unit_of(&[
            set_operation(&local, b"v2"),
            set_operation(&remote, b"v2"),
        ])));
        let mut contended_local = pending(
            cores
                .engine(0)
                .submit(unit_of(&[set_operation(&local, b"v3")])),
        );
        assert_eq!(cores.engine(0).snapshot().units_local_contended, 1);
        assert_eq!(cores.engine(0).snapshot().units_multi_shard, 1);
        assert!(cores.engine(0).snapshot().pending_units >= 3);

        cores.settle();
        let mut out1 = completed(&mut first_multi);
        out1.stored();
        out1.stored();
        drop(out1);
        let mut out2 = completed(&mut second_multi);
        out2.stored();
        out2.stored();
        drop(out2);
        completed(&mut contended_local).stored();

        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.are_quiescent());

        let core0 = cores.engine(0).snapshot();
        let core1 = cores.engine(1).snapshot();
        assert_eq!(core0.blocked_waiters, 0);
        assert_eq!(core0.pending_units, 0);
        assert!(
            core0.vll_realignments + core1.vll_realignments >= 1,
            "乱序的多 shard 竞争应当触发至少一次单次对齐前移"
        );
        assert!(core0.vll.anchored + core1.vll.anchored >= 1);
    }
}
