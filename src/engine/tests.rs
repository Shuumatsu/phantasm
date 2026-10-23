//! 门面层面的测试：只经公开接口与测试支持驱动 engine。

use crate::engine::testing::{Cores, MessageKind};

/// 两个核：单元由 0 号核协调，键落在 1 号 shard 上。
fn remote_list(cores: &Cores) -> String {
    cores.key_on(1, "list")
}

#[track_caller]
fn kinds(cores: &Cores, from: usize, to: usize) -> Vec<MessageKind> {
    std::iter::from_fn(|| cores.deliver(from, to))
        .map(|observed| observed.kind)
        .collect()
}

/// 访问集之外的操作。
mod access {
    use crate::engine::{AccessError, AccessSet, Engine, OperationSink, Submitted, Unit};

    #[test]
    fn a_rejected_operation_is_not_executed() {
        let engine = Engine::new();
        let mut access = AccessSet::default();
        access.write(b"declared");
        let mut unit = Unit::new(access);
        assert_eq!(unit.set(b"declared", b"1"), Ok(()));
        assert_eq!(unit.set(b"undeclared", b"2"), Err(AccessError::Undeclared));
        let Submitted::Ready(mut outcomes) = engine.submit(unit) else {
            panic!("本核的单元当场完成")
        };
        outcomes.stored();
        drop(outcomes);

        let mut access = AccessSet::default();
        access.read(b"declared");
        access.read(b"undeclared");
        let mut unit = Unit::new(access);
        unit.get(b"declared").unwrap();
        unit.get(b"undeclared").unwrap();
        let Submitted::Ready(mut outcomes) = engine.submit(unit) else {
            panic!("本核的单元当场完成")
        };
        assert_eq!(outcomes.got(), Ok(Some(&b"1"[..])));
        assert_eq!(outcomes.got(), Ok(None), "单元只记下并执行访问集允许的操作");
    }
}

/// 键都在本核的单元。
mod local {
    use std::task::Waker;

    use crate::engine::testing::{flagged, get, poll, popped, ready, wait};
    use crate::engine::{AccessSet, Elements, Engine, OperationSink, Unit};

    #[test]
    fn a_unit_pops_its_own_push_before_waiters_do() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
        let flag = flagged(&mut waiter);

        let mut access = AccessSet::default();
        access.write(b"list");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.push_back(b"list", Elements::Slices(&[b"a"])).unwrap();
        unit.pop_front(b"list").unwrap();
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
        let mut waiter = wait(&engine, b"list");

        let mut access = AccessSet::default();
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.push_back(b"list", Elements::Slices(&[b"a"])).unwrap();
        unit.pop_front(b"list").unwrap();
        unit.push_back(b"list", Elements::Slices(&[b"b"])).unwrap();
        let mut outcomes = ready(engine.submit(unit));
        assert_eq!(outcomes.pushed(), Ok(1));
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"b"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_unit_dropped_before_submission_executes_nothing() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");

        let mut access = AccessSet::default();
        access.write(b"key");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.set(b"key", b"value").unwrap();
        unit.push_back(b"list", Elements::Slices(&[b"a"])).unwrap();
        drop(unit);

        assert_eq!(get(&engine, b"key"), None);
        assert!(poll(&mut waiter, Waker::noop()).is_pending());
    }

    #[test]
    fn unread_operations_still_execute_and_hand_off() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");

        let mut access = AccessSet::default();
        access.write(b"key");
        access.write(b"list");
        let mut unit = Unit::new(access);
        unit.set(b"key", b"value").unwrap();
        unit.push_back(b"list", Elements::Slices(&[b"a"])).unwrap();
        drop(engine.submit(unit));

        assert_eq!(get(&engine, b"key").as_deref(), Some(&b"value"[..]));
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
    }
}

/// 键在本核的阻塞弹出。
mod blocking_pop {
    use std::sync::Arc;
    use std::task::Waker;

    use crate::engine::testing::{flagged, poll, pop, popped, push, wait};
    use crate::engine::{AccessSet, Elements, Engine, OperationSink, Submitted, Unit, WrongType};

    #[test]
    fn a_hand_off_follows_enqueue_order_and_leaves_the_rest_waiting() {
        let engine = Engine::new();
        let mut waiters: Vec<_> = (0..3).map(|_| wait(&engine, b"list")).collect();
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
        let Submitted::Ready(mut outcomes) = engine.pop_front_or_wait(b"list") else {
            panic!("列表有元素时当场弹出")
        };
        assert_eq!(outcomes.popped().unwrap().as_deref(), Some(&b"a"[..]));
        drop(outcomes);
        assert!(engine.is_quiescent(), "当场弹出不插入待定单元");

        let mut waiter = wait(&engine, b"list");
        push(&engine, b"list", &[b"b", b"c"]);
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"b"[..]));
        assert_eq!(pop(&engine, b"list").unwrap().as_deref(), Some(&b"c"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_waiter_keeps_waiting_when_the_key_is_no_longer_a_list() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"key");

        let mut access = AccessSet::default();
        access.write(b"key");
        let mut unit = Unit::new(access);
        unit.push_back(b"key", Elements::Slices(&[b"a"])).unwrap();
        unit.set(b"key", b"string").unwrap();
        drop(engine.submit(unit));

        assert!(poll(&mut waiter, Waker::noop()).is_pending());
        let Submitted::Ready(mut outcomes) = engine.pop_front_or_wait(b"key") else {
            panic!("键不是列表时不入队等待者")
        };
        assert_eq!(outcomes.popped(), Err(WrongType));
    }

    #[test]
    fn a_cancel_after_the_hand_off_still_yields_the_element() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
        push(&engine, b"list", &[b"a"]);

        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());
    }

    #[test]
    fn a_cancelled_wait_completes_empty() {
        let engine = Engine::new();
        let mut waiter = wait(&engine, b"list");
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
        let abandoned = wait(&engine, b"list");
        let mut waiter = wait(&engine, b"list");
        drop(abandoned);

        push(&engine, b"list", &[b"a"]);
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(engine.is_quiescent());

        let handed_off = wait(&engine, b"list");
        push(&engine, b"list", &[b"b"]);
        drop(handed_off);
        assert!(engine.is_quiescent(), "交接之后析构句柄，元素随之丢弃");
        assert_eq!(pop(&engine, b"list"), Ok(None));
    }
}

/// 多核部署中的单元：键在别的 shard 上的部分经消息往返。
mod across_cores {
    use std::task::{Poll, Waker};

    use super::kinds;
    use crate::engine::testing::{
        Cores, MessageKind, flagged, get, pending, poll, popped, ready, wait,
    };
    use crate::engine::{AccessSet, Elements, OperationSink, Unit};

    #[test]
    fn a_unit_with_every_key_local_sends_nothing() {
        let cores = Cores::new(2);
        let engine = cores.engine(0);
        let (key, list) = (cores.key_on(0, "key"), cores.key_on(0, "list"));
        let mut access = AccessSet::default();
        access.write(key.as_bytes());
        access.write(list.as_bytes());
        let mut unit = Unit::new(access);
        unit.set(key.as_bytes(), b"value").unwrap();
        unit.push_back(list.as_bytes(), Elements::Slices(&[b"a"]))
            .unwrap();
        let mut outcomes = ready(engine.submit(unit));
        outcomes.stored();
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        let mut waiter = wait(engine, cores.key_on(0, "empty").as_bytes());
        waiter.cancel_wait();
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.network().is_empty(), "键都在本核的单元不发消息");
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_unit_completes_when_its_executed_report_arrives() {
        let cores = Cores::new(2);
        let key = cores.key_on(1, "key");
        let mut access = AccessSet::default();
        access.write(key.as_bytes());
        let mut unit = Unit::new(access);
        unit.set(key.as_bytes(), b"value").unwrap();
        let mut handle = pending(cores.engine(0).submit(unit));
        let flag = flagged(&mut handle);

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert!(!flag.is_set(), "结果随 Executed 回到协调者");
        assert_eq!(
            get(cores.engine(1), key.as_bytes()).as_deref(),
            Some(&b"value"[..])
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
        assert!(flag.is_set());
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("Executed 到达之后句柄完成")
        };
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_unit_across_shards_sends_one_execute_per_remote_shard() {
        let cores = Cores::new(3);
        let keys = [
            cores.key_on(1, "a"),
            cores.key_on(2, "b"),
            cores.key_on(1, "c"),
            cores.key_on(0, "d"),
            cores.key_on(2, "e"),
        ];
        let mut access = AccessSet::default();
        for key in &keys {
            access.write(key.as_bytes());
        }
        let mut unit = Unit::new(access);
        for key in &keys {
            unit.set(key.as_bytes(), key.as_bytes()).unwrap();
        }
        let mut handle = pending(cores.engine(0).submit(unit));
        assert_eq!(
            get(cores.engine(0), keys[3].as_bytes()).as_deref(),
            Some(keys[3].as_bytes()),
            "本核的部分在提交时当场执行"
        );

        let one = cores.deliver(0, 1).expect("发往 1 号 shard 的 Execute");
        let two = cores.deliver(0, 2).expect("发往 2 号 shard 的 Execute");
        assert_eq!(
            (one.kind, two.kind),
            (MessageKind::Execute, MessageKind::Execute)
        );
        assert_eq!(one.unit, two.unit, "各部分属于同一个单元");
        assert!(
            cores.deliver(0, 1).is_none() && cores.deliver(0, 2).is_none(),
            "每个远端 shard 的操作合成一条 Execute"
        );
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
        let keys: Vec<String> = (0..3).map(|shard| cores.key_on(shard, "key")).collect();
        for (shard, key) in keys.iter().enumerate() {
            let mut access = AccessSet::default();
            access.write(key.as_bytes());
            let mut unit = Unit::new(access);
            unit.set(key.as_bytes(), key.as_bytes()).unwrap();
            ready(cores.engine(shard).submit(unit)).stored();
        }

        let [zero, one, two] = [0, 1, 2].map(|shard| keys[shard].as_bytes());
        let mut access = AccessSet::default();
        for key in [two, zero, one] {
            access.write(key);
        }
        let mut unit = Unit::new(access);
        unit.get(two).unwrap();
        unit.get(zero).unwrap();
        unit.get(one).unwrap();
        unit.delete(one).unwrap();
        unit.get(two).unwrap();
        unit.get(one).unwrap();
        let mut handle = pending(cores.engine(0).submit(unit));
        let flag = flagged(&mut handle);

        assert_eq!(kinds(&cores, 0, 2), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 2, 0), [MessageKind::Executed]);
        assert!(!flag.is_set(), "还差 1 号 shard 的结果");
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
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

    #[test]
    fn a_detached_unit_is_reclaimed_after_its_last_executed_report() {
        let cores = Cores::new(3);
        let (one, two) = (cores.key_on(1, "one"), cores.key_on(2, "two"));
        let mut access = AccessSet::default();
        access.write(one.as_bytes());
        access.write(two.as_bytes());
        let mut unit = Unit::new(access);
        unit.set(one.as_bytes(), b"1").unwrap();
        unit.set(two.as_bytes(), b"2").unwrap();
        drop(pending(cores.engine(0).submit(unit)));

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
        assert!(!cores.engine(0).is_quiescent(), "还差一个部分的 Executed");
        assert_eq!(kinds(&cores, 0, 2), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 2, 0), [MessageKind::Executed]);
        assert!(cores.are_quiescent());
        assert_eq!(
            [
                get(cores.engine(1), one.as_bytes()),
                get(cores.engine(2), two.as_bytes())
            ],
            [Some(b"1".to_vec()), Some(b"2".to_vec())],
            "提交之后单元执行到底，与句柄还在不在无关"
        );
    }
}

/// 键在别的 shard 上的阻塞弹出。
mod remote_blocking_pop {
    use std::task::{Poll, Waker};

    use super::{kinds, remote_list};
    use crate::engine::testing::{
        Cores, MessageKind, flagged, pending, poll, pop, popped, push, wait,
    };
    use crate::engine::{AccessSet, Elements, OperationSink, Unit};

    #[test]
    fn a_remote_blocking_pop_pops_on_the_shard_when_the_list_has_elements() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);

        let mut waiter = wait(cores.engine(0), list.as_bytes());
        waiter.cancel_wait();
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::PopOrWait]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Pop]);
        assert_eq!(
            popped(&mut waiter).as_deref(),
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
        let local = wait(cores.engine(0), cores.key_on(0, "local").as_bytes());
        assert!(local.is_waiter(), "本核的阻塞弹出当场入队等待者");

        let list = remote_list(&cores);
        let mut remote = wait(cores.engine(0), list.as_bytes());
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
    fn a_push_on_one_core_hands_off_to_a_waiter_on_another() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);
        cores.deliver_all();
        assert!(flag.take(), "入队 1 号 shard 上的等待者时唤醒句柄");
        let flag = flagged(&mut waiter);

        push(cores.engine(1), list.as_bytes(), &[b"a", b"b"]);
        assert!(!flag.is_set(), "交接经消息送到等待者所在的核");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::HandedOff]);
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert_eq!(pop(cores.engine(1), list.as_bytes()), Ok(Some("b".into())));

        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let mut access = AccessSet::default();
        access.write(list.as_bytes());
        let mut unit = Unit::new(access);
        unit.push_back(list.as_bytes(), Elements::Slices(&[b"c"]))
            .unwrap();
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(
            kinds(&cores, 1, 0),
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
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);

        waiter.cancel_wait();
        assert_eq!(
            kinds(&cores, 0, 1),
            [MessageKind::PopOrWait],
            "编号未到，取消只记下意图"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Pop]);
        assert!(flag.take(), "入队等待者时唤醒句柄");
        let flag = flagged(&mut waiter);
        assert_eq!(
            kinds(&cores, 0, 1),
            [MessageKind::Cancel],
            "编号一到就发出取消"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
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
    fn a_handoff_crossing_a_cancel_completes_with_the_element() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert_eq!(
            kinds(&cores, 1, 0),
            [MessageKind::HandedOff],
            "取消落空不回复，只有交接的 HandedOff"
        );
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "交接先到，结果就是元素"
        );
        assert!(cores.are_quiescent(), "没有待回复，取走结果即回收");
    }

    #[test]
    fn a_cancel_reaching_the_shard_after_the_handed_off_element_was_taken_sends_no_reply() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let flag = flagged(&mut waiter);

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(
            kinds(&cores, 1, 0),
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
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert!(cores.are_quiescent(), "取消落空不回复");
    }

    #[test]
    fn a_cancel_crossing_a_handoff_reclaims_the_detached_unit_when_handed_off_arrives() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        drop(waiter);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert!(
            !cores.engine(0).is_quiescent(),
            "脱离句柄的待定单元等交接的 HandedOff"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::HandedOff]);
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
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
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
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert_eq!(popped(&mut waiter), None);
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(Some("a".into())),
            "取消先生效，元素留在列表里"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_detached_blocking_pop_is_reclaimed_once_no_replies_are_due() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);

        drop(wait(cores.engine(0), list.as_bytes()));
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::PopOrWait]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Pop]);
        assert!(
            !cores.engine(0).is_quiescent(),
            "脱离句柄的待定单元等取消的回复"
        );
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());

        let waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        drop(waiter);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert_eq!(
            kinds(&cores, 1, 0),
            [MessageKind::HandedOff],
            "取消落空不回复"
        );
        assert!(cores.are_quiescent());
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "交接给脱离句柄的待定单元的元素随之丢弃"
        );

        push(cores.engine(1), list.as_bytes(), &[b"b"]);
        drop(wait(cores.engine(0), list.as_bytes()));
        cores.deliver_all();
        assert!(cores.are_quiescent());
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "当场弹出的元素随脱离句柄的待定单元丢弃"
        );
    }
}

/// 句柄在完成之前析构：待定单元在每个阶段脱离句柄，待回复到齐时回收。
mod abandon {
    use super::{kinds, remote_list};
    use crate::engine::testing::{Cores, MessageKind, pending, pop, push, wait};
    use crate::engine::{AccessSet, OperationSink, Unit};

    #[test]
    fn while_gathering_with_parts_outstanding() {
        let cores = Cores::new(3);
        let keys = [0, 1, 2].map(|shard| cores.key_on(shard, "key"));
        let mut access = AccessSet::default();
        for key in &keys {
            access.write(key.as_bytes());
        }
        let mut unit = Unit::new(access);
        for key in &keys {
            unit.set(key.as_bytes(), b"value").unwrap();
        }
        drop(pending(cores.engine(0).submit(unit)));

        assert!(
            !cores.engine(0).is_quiescent(),
            "两个远端部分的 Executed 还没到"
        );
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
        assert!(!cores.engine(0).is_quiescent(), "还差一个部分的 Executed");
        assert_eq!(kinds(&cores, 0, 2), [MessageKind::Execute]);
        assert_eq!(kinds(&cores, 2, 0), [MessageKind::Executed]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn while_the_pop_request_is_out_and_the_shard_enqueues_a_waiter() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        drop(wait(cores.engine(0), list.as_bytes()));

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::PopOrWait]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Pop]);
        assert_eq!(
            kinds(&cores, 0, 1),
            [MessageKind::Cancel],
            "等待者编号一到就发出取消"
        );
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn while_the_pop_request_is_out_and_the_shard_pops() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        drop(wait(cores.engine(0), list.as_bytes()));

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::PopOrWait]);
        assert!(!cores.engine(0).is_quiescent(), "等 Pop");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Pop]);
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
        drop(wait(cores.engine(0), cores.key_on(0, "list").as_bytes()));
        assert!(cores.are_quiescent(), "本核的等待者当场取消，不发消息");
    }

    #[test]
    fn as_a_remote_waiter_before_a_cancel_was_sent() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        drop(waiter);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn as_a_remote_waiter_after_a_cancel_was_sent() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.cancel_wait();
        drop(waiter);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel], "取消只发一次");
        assert!(!cores.engine(0).is_quiescent(), "等取消的回复");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert!(cores.are_quiescent());
    }
}

/// waker 在借用之外唤醒与析构：重入的 waker 再次借用 engine。
mod wakers {
    use std::rc::Rc;
    use std::task::{Poll, Waker};

    use super::{kinds, remote_list};
    use crate::engine::testing::{
        Cores, MessageKind, Reentry, pending, poll, popped, push, reentering, wait,
    };
    use crate::engine::{AccessSet, Elements, Engine, OperationSink, Unit};

    #[test]
    fn a_hand_off_wakes_the_waiter_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = wait(&engine, b"list");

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
        let mut waiter = wait(&engine, b"list");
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
    fn a_dropped_local_waiter_releases_its_waker_after_releasing_the_engine() {
        let engine = Rc::new(Engine::new());
        let reentry = Reentry::engine(&engine);
        let mut waiter = wait(&engine, b"list");
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时留下的 waker 在借用之外析构");
        assert!(engine.is_quiescent());
    }

    #[test]
    fn an_executed_report_wakes_the_remote_unit_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let key = cores.key_on(1, "key");
        let mut access = AccessSet::default();
        access.read(key.as_bytes());
        let mut unit = Unit::new(access);
        unit.get(key.as_bytes()).unwrap();
        let mut handle = pending(cores.engine(0).submit(unit));
        assert!(poll(&mut handle, &reentering()).is_pending());

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(reentry.count(), 0);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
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
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        waiter.cancel_wait();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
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
        let (list, remote) = (cores.key_on(0, "list"), cores.key_on(1, "key"));
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let mut access = AccessSet::default();
        access.write(list.as_bytes());
        access.write(remote.as_bytes());
        let mut unit = Unit::new(access);
        unit.push_back(list.as_bytes(), Elements::Slices(&[b"a"]))
            .unwrap();
        unit.set(remote.as_bytes(), b"value").unwrap();
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(
            reentry.count(),
            2,
            "本核的部分交接完成的 waker 在借用之外唤醒并析构"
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
        let mut waiter = wait(cores.engine(1), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let mut access = AccessSet::default();
        access.write(list.as_bytes());
        let mut unit = Unit::new(access);
        unit.push_back(list.as_bytes(), Elements::Slices(&[b"a"]))
            .unwrap();
        let mut pusher = pending(cores.engine(0).submit(unit));
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Execute]);
        assert_eq!(
            reentry.count(),
            2,
            "收到的部分交接完成的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));

        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Executed]);
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("Executed 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_dropped_remote_waiter_releases_its_waker_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时留下的 waker 在借用之外析构");
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Cancel]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Cancelled]);
        assert!(
            cores.are_quiescent(),
            "取消的回复到达时回收脱离句柄的待定单元"
        );
        assert_eq!(reentry.count(), 1);
    }
}
