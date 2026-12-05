//! 多核部署的 TCP 集成测试。连接所在的核是 `HELLO` 给出的客户端编号对核数取模，测试据此把连接
//! 摆到需要的核上；键由 `key_on` 摆到需要的 shard 上。

pub mod common;

use std::collections::HashSet;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Reply, ok, start_server};
use phantasm::config::{ConnectionLimits, ServerConfig};
use phantasm::runtime::uring::IoUringConfig;
use phantasm_core::engine::key_on;
use phantasm_core::redis::wire::encode_request;

const CORES: usize = 4;

/// 各测试共享这一个服务实例且并行执行，用例之间必须使用互不相同的键名。
fn shared_server() -> SocketAddr {
    static ADDRESS: OnceLock<SocketAddr> = OnceLock::new();
    *ADDRESS.get_or_init(|| {
        start_server(ServerConfig {
            cores: CORES,
            ..ServerConfig::default()
        })
    })
}

impl Client {
    /// 共享服务上的连接。
    fn connect() -> Self {
        Self::connect_to(shared_server())
    }

    /// 共享服务上落在 `core` 号核上的连接。
    fn connect_on(core: usize) -> Self {
        Self::connect_to_core(shared_server(), core)
    }

    /// 落在 `core` 号核上的连接，服务有 [`CORES`] 个核：内核按四元组把连接分给各核的监听，不对
    /// 就重连。
    fn connect_to_core(address: SocketAddr, core: usize) -> Self {
        for _ in 0..1000 {
            let mut client = Self::connect_to(address);
            if client.hello() % CORES as u64 == core as u64 {
                return client;
            }
        }
        panic!("一千次连接都没有落在核 {core} 上");
    }
}

/// 未处理输入的上限容得下几个 provided buffer，却远小于测试里的整条流水线。
fn throttling_limits() -> ConnectionLimits {
    ConnectionLimits {
        unprocessed_input_limit: 4 * IoUringConfig::default().provided_buffer_size,
        ..ConnectionLimits::default()
    }
}

#[test]
fn a_handoff_crosses_cores_and_replies_once() {
    let list = key_on(CORES, 1, "handoff");
    let mut waiter = Client::connect_on(0);
    waiter.send(&["BLPOP", &list, "0"]);
    waiter.expect_silence();

    let mut pusher = Client::connect_on(2);
    pusher.expect_reply_to(&["RPUSH", &list, "x"], Reply::Integer(1));
    waiter.expect(Reply::popped(&list, "x"));
    waiter.expect_reply_to(&["PING"], Reply::simple("PONG"));
    pusher.expect_reply_to(&["LPOP", &list], Reply::Null);
}

#[test]
fn blocking_order_holds_for_clients_on_different_cores() {
    let list = key_on(CORES, 1, "fairness");
    let mut waiters = Vec::new();
    // 等待者的连接依次落在别的核与 shard 所在的核上，阻塞先后就是入队的先后。
    for core in [0, 2, 1, 3] {
        let mut waiter = Client::connect_on(core);
        waiter.send(&["BLPOP", &list, "0"]);
        waiter.expect_silence();
        waiters.push(waiter);
    }

    let mut pusher = Client::connect_on(3);
    pusher.expect_reply_to(&["RPUSH", &list, "a", "b", "c", "d"], Reply::Integer(4));
    for (waiter, element) in waiters.iter_mut().zip(["a", "b", "c", "d"]) {
        waiter.expect(Reply::popped(&list, element));
    }
}

#[test]
fn a_remote_blocking_pop_times_out_with_null() {
    let list = key_on(CORES, 3, "timeout");
    let mut waiter = Client::connect_on(0);
    let started = Instant::now();
    waiter.expect_reply_to(&["BLPOP", &list, "0.2"], Reply::Null);
    assert!(started.elapsed() >= Duration::from_millis(200));
}

/// xorshift64：各线程以不同的种子取随机数，结果可复现。
struct Random(u64);

impl Random {
    fn seeded(seed: usize) -> Self {
        Self(0x9e37_79b9_7f4a_7c15 ^ (seed as u64 + 1))
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

#[test]
fn timeouts_racing_pushes_reply_exactly_once_and_conserve_elements() {
    const WAITERS: usize = 64;
    const PUSHERS: usize = 4;
    let list = Arc::new(key_on(CORES, 2, "race"));
    let stop = Arc::new(AtomicBool::new(false));

    let waiters: Vec<_> = (0..WAITERS)
        .map(|index| {
            let (list, stop) = (Arc::clone(&list), Arc::clone(&stop));
            thread::spawn(move || {
                let mut random = Random::seeded(index);
                let mut client = Client::connect();
                let mut popped = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let timeout = format!("0.{:03}", 50 + random.below(150));
                    match client.call(&["BLPOP", &list, &timeout]) {
                        Reply::Null => {}
                        Reply::Array(mut key_and_element) => {
                            let Some(Reply::Bulk(element)) = key_and_element.pop() else {
                                panic!("弹出的元素随键回复");
                            };
                            popped.push(String::from_utf8(element).unwrap());
                        }
                        other => panic!("BLPOP 的回复：{other:?}"),
                    }
                }
                // 每个 BLPOP 恰好一个回复：最后一个回复之后紧接着就是这条 PONG。
                client.expect_reply_to(&["PING"], Reply::simple("PONG"));
                popped
            })
        })
        .collect();
    let pushers: Vec<_> = (0..PUSHERS)
        .map(|index| {
            let (list, stop) = (Arc::clone(&list), Arc::clone(&stop));
            thread::spawn(move || {
                let mut random = Random::seeded(WAITERS + index);
                let mut client = Client::connect();
                let mut pushed = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let element = format!("{index}:{}", pushed.len());
                    let Reply::Integer(_) = client.call(&["RPUSH", &list, &element]) else {
                        panic!("RPUSH 回复列表长度");
                    };
                    pushed.push(element);
                    thread::sleep(Duration::from_micros(random.below(3000)));
                }
                pushed
            })
        })
        .collect();

    thread::sleep(Duration::from_secs(2));
    stop.store(true, Ordering::Relaxed);
    let mut pushed: Vec<String> = pushers
        .into_iter()
        .flat_map(|pusher| pusher.join().expect("推送线程"))
        .collect();
    let mut received: Vec<String> = waiters
        .into_iter()
        .flat_map(|waiter| waiter.join().expect("等待线程"))
        .collect();
    let popped_by_waiters = received.len();

    let mut drainer = Client::connect();
    while let Reply::Bulk(element) = drainer.call(&["LPOP", &list]) {
        received.push(String::from_utf8(element).unwrap());
    }
    pushed.sort_unstable();
    received.sort_unstable();
    assert!(popped_by_waiters > 0, "等待者弹出过元素");
    assert_eq!(
        received, pushed,
        "每个元素恰好交出一次：被等待者弹出，或者留在列表里"
    );
}

#[test]
fn a_disconnected_client_on_another_core_leaves_the_queue() {
    let list = key_on(CORES, 1, "disconnected");
    let mut disconnected = Client::connect_on(0);
    disconnected.send(&["BLPOP", &list, "0"]);
    disconnected.expect_silence();
    drop(disconnected);

    let mut waiter = Client::connect_on(2);
    waiter.send(&["BLPOP", &list, "0"]);
    waiter.expect_silence();

    let mut pusher = Client::connect_on(3);
    pusher.expect_reply_to(&["RPUSH", &list, "x"], Reply::Integer(1));
    waiter.expect(Reply::popped(&list, "x"));
}

#[test]
fn a_deep_pipeline_of_local_tiny_responses_survives_many_yields() {
    // 响应极小，输出额度用不满；键在连接所在的核上，每条都当场完成，压低条数预算之后只能靠
    // 反复让出与恢复推进。
    let address = start_server(ServerConfig {
        cores: CORES,
        limits: ConnectionLimits {
            max_frames_per_poll: 4,
            ..ConnectionLimits::default()
        },
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let key = key_on(CORES, 2, "tiny:absent");
    let mut client = Client::connect_to_core(address, 2);
    let get: &[&str] = &["GET", &key];
    client.send_pipeline(&vec![get; COUNT]);
    for _ in 0..COUNT {
        client.expect(Reply::Null);
    }
}

#[test]
fn a_deep_pipeline_of_remote_units_is_throttled_instead_of_disconnected() {
    // 键都在别的核上，每条都要等一次跨核往返；等待期间停止接收，未处理的输入不超过一个
    // provided buffer。
    let address = start_server(ServerConfig {
        cores: CORES,
        limits: throttling_limits(),
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let key = key_on(CORES, 1, "throttled:absent");
    let mut client = Client::connect_to_core(address, 0);
    let get: &[&str] = &["GET", &key];
    client.send_pipeline(&vec![get; COUNT]);
    for _ in 0..COUNT {
        client.expect(Reply::Null);
    }
}

#[test]
fn a_deep_pipeline_of_remote_pops_that_find_elements_is_throttled_instead_of_disconnected() {
    // 列表里元素充足，每条 BLPOP 在所属的 shard 上当场弹出，只等一次跨核往返，不入队等待者，
    // 等待期间同样停止接收。回复比请求大，发送放在另一个线程，免得两端都卡在写上。
    let address = start_server(ServerConfig {
        cores: CORES,
        limits: throttling_limits(),
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let list = key_on(CORES, 1, "throttled:list");
    let elements: Vec<String> = (0..COUNT).map(|index| index.to_string()).collect();
    let mut pusher = Client::connect_to(address);
    for batch in elements.chunks(1_000) {
        let mut arguments = vec!["RPUSH", list.as_str()];
        arguments.extend(batch.iter().map(String::as_str));
        pusher.call(&arguments);
    }

    let mut client = Client::connect_to_core(address, 0);
    let mut writer = client.writer();
    let mut wire = Vec::new();
    for _ in 0..COUNT {
        encode_request(&mut wire, &["BLPOP", &list, "0"]);
    }
    let sending = thread::spawn(move || writer.write_all(&wire).expect("发送请求"));
    for element in &elements {
        client.expect(Reply::popped(&list, element));
    }
    sending.join().expect("发送线程正常结束");
}

#[test]
fn multi_shard_commands_reply_in_call_order() {
    let keys: Vec<String> = (0..CORES)
        .map(|shard| key_on(CORES, shard, "multi"))
        .collect();
    let [k0, k1, k2, k3] = [&keys[0], &keys[1], &keys[2], &keys[3]].map(String::as_str);
    let missing = key_on(CORES, 1, "multi:missing");
    let mut client = Client::connect();

    client.expect_reply_to(&["MSET", k0, "v0", k1, "v1", k2, "v2", k3, "v3"], ok());
    client.expect_reply_to(
        &["MGET", k3, k1, &missing, k0, k2],
        Reply::Array(vec![
            Reply::bulk("v3"),
            Reply::bulk("v1"),
            Reply::Null,
            Reply::bulk("v0"),
            Reply::bulk("v2"),
        ]),
    );
    client.expect_reply_to(&["DEL", k2, k0, &missing], Reply::Integer(2));

    assert_eq!(
        client.transaction(&[
            &["SET", k1, "new"],
            &["GET", k3],
            &["GET", k1],
            &["DEL", k1, k3, k0],
            &["MGET", k0, k1, k2, k3],
        ]),
        [
            ok(),
            Reply::bulk("v3"),
            Reply::bulk("new"),
            Reply::Integer(2),
            Reply::Array(vec![Reply::Null; CORES]),
        ]
    );
}

/// 写入者与读者在各自的线程上同时开始。写入者跑完各自的写入；读者在写入期间反复调用自己的闭包，
/// 读到的累积在各自的 `T` 里，按读者的次序返回。
fn read_while_writing<T: Default + Send>(
    writers: Vec<impl FnOnce() + Send>,
    readers: Vec<impl FnMut(&mut T) + Send>,
) -> Vec<T> {
    let start = Barrier::new(writers.len() + readers.len());
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let (start, writing) = (&start, &writing);
        let reading: Vec<_> = readers
            .into_iter()
            .map(|mut read| {
                scope.spawn(move || {
                    start.wait();
                    let mut accumulated = T::default();
                    while writing.load(Ordering::Relaxed) {
                        read(&mut accumulated);
                    }
                    accumulated
                })
            })
            .collect();
        let writing_threads: Vec<_> = writers
            .into_iter()
            .map(|write| {
                scope.spawn(move || {
                    start.wait();
                    write();
                })
            })
            .collect();
        // 写入线程失败时也先让读者停下：作用域要等读取线程结束才返回。
        let written: Vec<_> = writing_threads
            .into_iter()
            .map(|writer| writer.join())
            .collect();
        writing.store(false, Ordering::Relaxed);
        for outcome in written {
            outcome.expect("写入线程");
        }
        reading
            .into_iter()
            .map(|reader| reader.join().expect("读取线程"))
            .collect()
    })
}

/// 读者与写入者并发的测试里，每个写入者的写入次数。
const WRITES: usize = 1_000;

/// 第 `writer` 个写入者第 `index` 次写入的值，各次写入的值互不相同。
fn value_written(writer: usize, index: usize) -> String {
    format!("{writer}:{index}")
}

/// 值出自哪个写入者的第几次写入，与 [`value_written`] 互逆。
fn write_of(value: &[u8]) -> (usize, usize) {
    let text = std::str::from_utf8(value).expect("写入的值是 UTF-8");
    let (writer, index) = text.split_once(':').expect("写入的值带着写入者与序号");
    (
        writer.parse().expect("写入者是数字"),
        index.parse().expect("序号是数字"),
    )
}

#[test]
fn multi_shard_sets_and_deletes_are_never_partially_visible() {
    // 写入者与读者各占两个核，其中一个有部分落在本核，另一个的部分全在远端。写入者交替 MSET 与
    // DEL，每个单元都整体写入或删除这两个键。
    let keys = [key_on(CORES, 1, "atomic:a"), key_on(CORES, 2, "atomic:b")];
    let writers = [0, 1]
        .map(Client::connect_on)
        .into_iter()
        .enumerate()
        .map(|(writer, mut client)| {
            let keys = &keys;
            move || {
                for index in 0..WRITES {
                    if index % 2 == 0 {
                        client.set_all(keys, &value_written(writer, index));
                        continue;
                    }
                    let deleted = client.delete_all(keys);
                    assert!(
                        matches!(deleted, 0 | 2),
                        "跨 shard 的 DEL 原子：两个键同时存在或同时不存在，删除 0 个或 2 个，实际 {deleted} 个"
                    );
                }
            }
        })
        .collect();
    let readers = [2, 3]
        .map(Client::connect_on)
        .into_iter()
        .map(|mut client| {
            let keys = &keys;
            move |observed: &mut usize| {
                let values = client.get_all(keys);
                assert_eq!(
                    values[0], values[1],
                    "多 shard 写入对读者原子：两个值出自同一次 MSET，或者两个键都不存在"
                );
                *observed += usize::from(values[0] != Reply::Null);
            }
        })
        .collect();

    let observed: usize = read_while_writing(writers, readers).into_iter().sum();
    assert!(observed > 0, "读者读到过写入的值");
}

#[test]
fn single_shard_reads_see_a_multi_shard_write_as_a_whole() {
    // 写入者的核上有 `b`：锁点之后 `b` 先于 `a` 写入。读者在第三个核上，先读 `b` 再读 `a`，两条都是
    // 远端的单 shard 单元：读 `a` 时，写下所读 `b` 的 MSET 要么已经写入 `a`，要么还持有 `a` 上的
    // 登记，读排在它后面。
    let keys = [
        key_on(CORES, 1, "fastpath:a"),
        key_on(CORES, 2, "fastpath:b"),
    ];
    let [a, b] = [&keys[0], &keys[1]].map(String::as_str);
    let keys = &keys;
    let mut writer = Client::connect_on(2);
    let write = move || {
        for index in 0..WRITES {
            writer.set_all(keys, &value_written(0, index));
        }
    };
    let mut reader = Client::connect_on(0);
    let read = move |observed: &mut usize| {
        // 连接等前一个单元完成才处理下一条命令，读 `a` 的单元在读 `b` 的单元完成之后提交。
        reader.send_pipeline(&[&["GET", b], &["GET", a]]);
        let (read_b, read_a) = (reader.read_reply(), reader.read_reply());
        let index = |value: &Reply| match value {
            Reply::Bulk(value) => Some(write_of(value).1),
            Reply::Null => None,
            other => panic!("GET 回复字符串或 null：{other:?}"),
        };
        assert!(
            index(&read_a) >= index(&read_b),
            "多 shard 写入对单 shard 读原子：先读 b、再读 a，a 不早于 b 的那次写入：a {read_a:?}，b {read_b:?}"
        );
        *observed += usize::from(index(&read_b).is_some());
    };

    let observed: usize = read_while_writing(vec![write], vec![read])
        .into_iter()
        .sum();
    assert!(observed > 0, "读者读到过写入的值");
}

#[test]
fn concurrent_multi_shard_writes_take_effect_in_one_order() {
    const ROUNDS: usize = 100;
    // 每个 shard 一个键，每个写入者都有一个部分落在本核：本核的部分最先到达，各 shard 上写入到达
    // 的次序因此互不相同。每轮各写入者同时发出一条 MSET。
    let keys: Vec<String> = (0..CORES)
        .map(|shard| key_on(CORES, shard, "ordered"))
        .collect();
    let mut writers = [1, 2, 3].map(Client::connect_on);
    let mut checker = Client::connect();

    for round in 0..ROUNDS {
        let values: Vec<String> = (0..writers.len())
            .map(|writer| value_written(writer, round))
            .collect();
        let start = Barrier::new(writers.len());
        thread::scope(|scope| {
            for (client, value) in writers.iter_mut().zip(&values) {
                let (keys, start) = (&keys, &start);
                scope.spawn(move || {
                    start.wait();
                    client.set_all(keys, value);
                });
            }
        });

        let read = checker.get_all(&keys);
        assert!(
            read.iter().all(|value| *value == read[0]),
            "并发的多 shard 写入按同一个次序生效：第 {round} 轮之后各键的值出自同一次 MSET：{read:?}"
        );
        assert!(
            values.iter().any(|value| read[0] == Reply::bulk(value)),
            "各键的值是第 {round} 轮的某次写入：{read:?}"
        );
    }
}

#[test]
fn cross_shard_transactions_are_isolated_and_conserve_elements() {
    // 两个字符串与一个列表各在一个 shard 上。读者的事务带着 LPOP：只读的部分与含写的部分在同一个
    // 单元里。
    let (a, b, list) = (
        key_on(CORES, 1, "isolated:a"),
        key_on(CORES, 2, "isolated:b"),
        key_on(CORES, 3, "isolated:list"),
    );
    let writers: Vec<_> = [2, 3]
        .map(Client::connect_on)
        .into_iter()
        .enumerate()
        .map(|(writer, mut client)| {
            let (a, b, list) = (&a, &b, &list);
            move || {
                for index in 0..WRITES {
                    let value = value_written(writer, index);
                    let results = client.transaction(&[
                        &["SET", a, &value],
                        &["SET", b, &value],
                        &["RPUSH", list, &value],
                    ]);
                    assert!(
                        matches!(
                            &results[..],
                            [Reply::Simple(first), Reply::Simple(second), Reply::Integer(_)]
                                if first == "OK" && second == "OK"
                        ),
                        "两个 SET 回复 OK，RPUSH 回复列表长度：{results:?}"
                    );
                }
            }
        })
        .collect();
    let writer_count = writers.len();
    let readers = [0, 1]
        .map(Client::connect_on)
        .into_iter()
        .map(|mut client| {
            let (a, b, list) = (&a, &b, &list);
            move |popped: &mut Vec<(usize, usize)>| {
                let results = client.transaction(&[&["GET", a], &["GET", b], &["LPOP", list]]);
                let [value, other, element] = &results[..] else {
                    panic!("EXEC 回复三条命令的结果：{results:?}");
                };
                assert_eq!(
                    value, other,
                    "跨 shard 事务隔离：两个值出自同一个事务，或者两个键都不存在"
                );
                if let Reply::Bulk(element) = element {
                    let pushed = write_of(element);
                    let read = match value {
                        Reply::Bulk(value) => Some(write_of(value)),
                        _ => None,
                    };
                    // 推入元素的事务排在弹出它的事务之前，同一个写入者的事务按先后排列。
                    assert!(
                        read.is_some_and(|(writer, index)| writer != pushed.0 || index >= pushed.1),
                        "跨 shard 事务可串行化：弹出元素的事务读到的值不早于推入它的事务：读到 {read:?}，弹出 {pushed:?}"
                    );
                    popped.push(pushed);
                }
            }
        })
        .collect();

    let mut received: Vec<(usize, usize)> = read_while_writing(writers, readers)
        .into_iter()
        .flatten()
        .collect();
    assert!(!received.is_empty(), "读者的事务弹出过元素");
    let mut drainer = Client::connect();
    while let Reply::Bulk(element) = drainer.call(&["LPOP", &list]) {
        received.push(write_of(&element));
    }
    received.sort_unstable();
    let pushed: Vec<(usize, usize)> = (0..writer_count)
        .flat_map(|writer| (0..WRITES).map(move |index| (writer, index)))
        .collect();
    assert_eq!(
        received, pushed,
        "每个元素恰好交出一次：被读者的事务弹出，或者留在列表里"
    );
}

#[test]
fn a_half_closed_client_still_receives_replies_of_remote_units() {
    let key = key_on(CORES, 1, "halfclosed");
    Client::connect().expect_reply_to(&["SET", &key, "value"], ok());

    let mut client = Client::connect_on(0);
    client.send_pipeline(&[&["GET", &key], &["PING"]]);
    client.close_writes();
    assert_eq!(
        String::from_utf8_lossy(&client.read_until_closed()),
        "$5\r\nvalue\r\n+PONG\r\n",
        "远端单元总会完成，回复照常写出，之后收到的请求照常处理"
    );
}

#[test]
fn a_half_close_cancels_a_remote_blocking_pop_and_drops_its_reply() {
    let list = key_on(CORES, 1, "halfclosedpop");
    let mut client = Client::connect_on(0);
    client.send_pipeline(&[&["BLPOP", &list, "0"], &["PING"]]);
    client.close_writes();
    assert!(
        client.read_until_closed().is_empty(),
        "对端关闭写方向取消了阻塞弹出，它的回复丢弃，此后的请求也不再处理"
    );

    let mut pusher = Client::connect_on(2);
    pusher.expect_reply_to(&["RPUSH", &list, "x"], Reply::Integer(1));
    pusher.expect_reply_to(&["LPOP", &list], Reply::bulk("x"));
}

/// 下一条得到服务的连接与它的客户端编号。先看已经发出 `HELLO`、还在等的连接，都没有回复时再连
/// 一条；没有回复的连接留在 `waiting` 里，名额空出时服务端按接受的先后服务它们。
fn next_served(address: SocketAddr, waiting: &mut Vec<Client>) -> (Client, u64) {
    for _ in 0..100 {
        let replied = waiting
            .iter_mut()
            .position(|client| client.peek(Duration::from_millis(20)).is_ok());
        if let Some(position) = replied {
            let mut client = waiting.swap_remove(position);
            let id = client.read_client_id();
            return (client, id);
        }
        let mut client = Client::connect_to(address);
        client.send(&["HELLO", "3"]);
        waiting.push(client);
    }
    panic!("一百条连接都没有得到服务");
}

#[test]
fn a_client_id_names_the_core_that_serves_the_connection() {
    // 两个核各一个连接名额：一个核的名额被占着时，得到服务的连接都在另一个核上。
    let address = start_server(ServerConfig {
        cores: 2,
        max_connections: 2,
        ..ServerConfig::default()
    });
    let mut waiting = Vec::new();

    let (first, first_id) = next_served(address, &mut waiting);
    let (second, second_id) = next_served(address, &mut waiting);
    assert_ne!(
        second_id % 2,
        first_id % 2,
        "第一条连接占着它的核，第二条在另一个核上：{first_id}、{second_id}"
    );

    // 同一个核接连服务两条连接，编号对核数取模仍相同：编号不是全局的连续计数。
    drop(second);
    let (_third, third_id) = next_served(address, &mut waiting);
    assert_eq!(
        third_id % 2,
        second_id % 2,
        "第一条连接仍占着它的核，第三条与第二条同核：{second_id}、{third_id}"
    );

    drop(first);
    let (_fourth, fourth_id) = next_served(address, &mut waiting);
    assert_eq!(
        fourth_id % 2,
        first_id % 2,
        "第三条占着另一个核，第四条与第一条同核：{first_id}、{fourth_id}"
    );
}

#[test]
fn client_ids_are_unique_across_cores() {
    let mut clients = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..64 {
        let mut client = Client::connect();
        ids.push(client.hello());
        clients.push(client);
    }

    assert_eq!(
        ids.iter().collect::<HashSet<_>>().len(),
        ids.len(),
        "{ids:?}"
    );
    assert!(
        ids.iter().all(|&id| id >= CORES as u64),
        "本核计数从 1 开始：{ids:?}"
    );
    for core in 0..CORES as u64 {
        let on_core: Vec<_> = ids
            .iter()
            .filter(|&&id| id % CORES as u64 == core)
            .collect();
        assert!(!on_core.is_empty(), "连接分到了核 {core}：{ids:?}");
        assert!(
            on_core.is_sorted(),
            "同一个核按接受的先后分配编号：{on_core:?}"
        );
    }
}

#[test]
fn shared_memory_metrics_track_multi_core_unit_paths_and_vll() {
    let metrics_path = std::env::temp_dir().join(format!(
        "phantasm-kv-cores-metrics-{}.shm",
        std::process::id()
    ));
    let cores = 2;
    let address = start_server(ServerConfig {
        cores,
        vll_bucket_bits: 0,
        metrics_path: Some(metrics_path.clone()),
        ..ServerConfig::default()
    });

    let mut client = Client::connect_to(address);
    let core = (client.hello() % cores as u64) as usize;
    let local_key = phantasm_core::engine::key_on(cores, core, "m_local");
    let remote_key = phantasm_core::engine::key_on(cores, 1 - core, "m_remote");

    client.expect_reply_to(&["SET", &local_key, "1"], ok());
    client.expect_reply_to(&["SET", &remote_key, "2"], ok());
    client.expect_reply_to(&["MSET", &local_key, "3", &remote_key, "4"], ok());
    // 让对端核也有一轮机会完成轮末发布：连接并向两个核各发一次请求。
    let mut second = Client::connect_to(address);
    second.expect_reply_to(&["GET", &local_key], Reply::bulk("3"));
    second.expect_reply_to(&["GET", &remote_key], Reply::bulk("4"));

    let deadline = Instant::now() + Duration::from_secs(2);
    let snapshot = loop {
        let snap = phantasm::server::metrics::read_metrics(&metrics_path).expect("读取多核指标");
        let totals = snap.totals();
        if totals.shard_keys == 2
            && totals.units_local_fast_total >= 1
            && totals.units_remote_single_shard_total >= 1
            && totals.units_multi_shard_total >= 1
        {
            break snap;
        }
        assert!(Instant::now() < deadline, "多核指标未及时收敛: {snap:?}");
        thread::sleep(Duration::from_millis(5));
    };

    let totals = snapshot.totals();
    assert_eq!(totals.shard_keys, 2);
    assert!(
        totals.vll_admitted_granted_total + totals.vll_admitted_queued_total >= 2,
        "{totals:?}"
    );
    assert!(totals.mailbox_outbound_segments >= 2, "{totals:?}");
    assert!(snapshot.cores.iter().all(|c| c.shard_keys == 1));

    let _ = std::fs::remove_file(&metrics_path);
}
