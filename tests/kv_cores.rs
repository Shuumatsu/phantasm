//! 多核部署的 TCP 集成测试。连接所在的核是 `HELLO` 给出的客户端编号对核数取模，键所在的 shard
//! 由 `shard_of` 算出，测试据此把连接与键摆到需要的核上。

use std::collections::HashSet;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use phantasm::config::{ConfigError, Limits, ServerConfig};
use phantasm::engine::shard_of;
use phantasm::runtime::uring::IoUringConfig;
use phantasm::server::{BindError, Server};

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

fn start_server(config: ServerConfig) -> SocketAddr {
    let server = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        ..config
    })
    .expect("绑定监听端口");
    let address = server.local_address();
    thread::spawn(move || {
        let Err(error) = server.run();
        eprintln!("服务退出: {error}");
    });
    address
}

/// 落在 `shard` 号 shard 上的键：`name` 后面接编号，取第一个落点相符的。
fn key_on(shard: usize, name: &str) -> String {
    (0u32..)
        .map(|index| format!("{name}:{index}"))
        .find(|key| shard_of(key.as_bytes(), CORES).index() == shard)
        .expect("编号足够多时每个 shard 都有键")
}

#[derive(Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
}

/// 字符串按文本显示，断言失败时读得出值。
impl fmt::Debug for Reply {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Simple(text) => formatter.debug_tuple("Simple").field(text).finish(),
            Self::Error(text) => formatter.debug_tuple("Error").field(text).finish(),
            Self::Integer(number) => formatter.debug_tuple("Integer").field(number).finish(),
            Self::Bulk(bytes) => formatter
                .debug_tuple("Bulk")
                .field(&String::from_utf8_lossy(bytes))
                .finish(),
            Self::Null => formatter.write_str("Null"),
            Self::Array(items) => formatter.debug_tuple("Array").field(items).finish(),
            Self::Map(entries) => formatter.debug_tuple("Map").field(entries).finish(),
        }
    }
}

impl Reply {
    fn bulk(bytes: &str) -> Self {
        Self::Bulk(bytes.as_bytes().to_vec())
    }

    /// `BLPOP` 弹出元素时的回复：元素随键回复。
    fn popped(key: &str, element: &str) -> Self {
        Self::Array(vec![Self::bulk(key), Self::bulk(element)])
    }
}

struct Client {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn connect() -> Self {
        Self::connect_to(shared_server())
    }

    fn connect_to(address: SocketAddr) -> Self {
        let socket = TcpStream::connect(address).expect("连接服务");
        socket.set_nodelay(true).expect("关闭 Nagle");
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("设置读超时");
        Self {
            reader: BufReader::new(socket.try_clone().expect("复制套接字")),
            writer: socket,
        }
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

    /// 客户端编号。
    fn hello(&mut self) -> u64 {
        self.send(&["HELLO", "3"]);
        self.read_client_id()
    }

    /// `HELLO` 回复里的客户端编号。
    fn read_client_id(&mut self) -> u64 {
        let Reply::Map(fields) = self.read_reply() else {
            panic!("HELLO 回复映射");
        };
        fields
            .into_iter()
            .find_map(|(field, value)| match (field, value) {
                (Reply::Bulk(field), Reply::Integer(id)) if field == b"id" => Some(id as u64),
                _ => None,
            })
            .expect("HELLO 的回复带着客户端编号")
    }

    fn send(&mut self, arguments: &[&str]) {
        self.send_pipeline(&[arguments]);
    }

    fn send_pipeline(&mut self, commands: &[&[&str]]) {
        self.writer.write_all(&encode(commands)).expect("发送请求");
    }

    #[track_caller]
    fn expect(&mut self, expected: Reply) {
        assert_eq!(self.read_reply(), expected);
    }

    #[track_caller]
    fn call(&mut self, arguments: &[&str]) -> Reply {
        self.send(arguments);
        self.read_reply()
    }

    #[track_caller]
    fn expect_reply_to(&mut self, arguments: &[&str], expected: Reply) {
        assert_eq!(self.call(arguments), expected, "{arguments:?}");
    }

    /// `MSET`：`keys` 都设为 `value`。
    #[track_caller]
    fn set_all(&mut self, keys: &[String], value: &str) {
        let mut arguments = vec!["MSET"];
        for key in keys {
            arguments.extend([key.as_str(), value]);
        }
        self.expect_reply_to(&arguments, ok());
    }

    /// `MGET` 读到的值，按 `keys` 的次序。
    #[track_caller]
    fn get_all(&mut self, keys: &[String]) -> Vec<Reply> {
        let mut arguments = vec!["MGET"];
        arguments.extend(keys.iter().map(String::as_str));
        match self.call(&arguments) {
            Reply::Array(values) => values,
            other => panic!("MGET 回复数组：{other:?}"),
        }
    }

    /// `DEL`：删除 `keys`，返回删除的个数。
    #[track_caller]
    fn delete_all(&mut self, keys: &[String]) -> i64 {
        let mut arguments = vec!["DEL"];
        arguments.extend(keys.iter().map(String::as_str));
        match self.call(&arguments) {
            Reply::Integer(deleted) => deleted,
            other => panic!("DEL 回复整数：{other:?}"),
        }
    }

    /// 以一条流水线发出 `MULTI`、`commands` 与 `EXEC`，返回 `EXEC` 回复里各条命令的结果。
    #[track_caller]
    fn transaction(&mut self, commands: &[&[&str]]) -> Vec<Reply> {
        let mut pipeline = vec![&["MULTI"][..]];
        pipeline.extend_from_slice(commands);
        pipeline.push(&["EXEC"]);
        self.send_pipeline(&pipeline);
        self.expect(ok());
        for _ in commands {
            self.expect(Reply::Simple("QUEUED".to_owned()));
        }
        match self.read_reply() {
            Reply::Array(results) => results,
            other => panic!("EXEC 回复数组：{other:?}"),
        }
    }

    fn read_line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).expect("读取回复");
        assert!(line.ends_with("\r\n"), "回复行不完整：{line:?}");
        line.truncate(line.len() - 2);
        line
    }

    fn read_reply(&mut self) -> Reply {
        let line = self.read_line();
        let (kind, rest) = line.split_at(1);
        let number = || rest.parse::<i64>().expect("回复里的数字");
        match kind {
            "+" => Reply::Simple(rest.to_owned()),
            "-" => Reply::Error(rest.to_owned()),
            ":" => Reply::Integer(number()),
            "_" => Reply::Null,
            "$" => {
                let mut bulk = vec![0; number() as usize + 2];
                self.reader.read_exact(&mut bulk).expect("读取字符串");
                bulk.truncate(bulk.len() - 2);
                Reply::Bulk(bulk)
            }
            "*" => Reply::Array((0..number()).map(|_| self.read_reply()).collect()),
            "%" => Reply::Map(
                (0..number())
                    .map(|_| (self.read_reply(), self.read_reply()))
                    .collect(),
            ),
            _ => panic!("无法识别的回复：{line:?}"),
        }
    }

    /// 至多等 `wait`，取已经到达、还没读走的字节。
    fn peek(&mut self, wait: Duration) -> io::Result<Vec<u8>> {
        self.reader
            .get_ref()
            .set_read_timeout(Some(wait))
            .expect("设置读超时");
        let arrived = self.reader.fill_buf().map(<[u8]>::to_vec);
        self.reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("恢复读超时");
        arrived
    }

    fn expect_silence(&mut self) {
        let outcome = self.peek(Duration::from_millis(150));
        assert!(outcome.is_err(), "本该还在阻塞，却收到了 {outcome:?}");
    }

    fn close_writes(&mut self) {
        self.writer.shutdown(Shutdown::Write).expect("关闭写方向");
    }

    fn read_until_closed(&mut self) -> Vec<u8> {
        let mut received = Vec::new();
        self.reader
            .read_to_end(&mut received)
            .expect("读到连接关闭");
        received
    }
}

fn ok() -> Reply {
    Reply::Simple("OK".to_owned())
}

fn encode(commands: &[&[&str]]) -> Vec<u8> {
    let mut wire = Vec::new();
    for arguments in commands {
        wire.extend(format!("*{}\r\n", arguments.len()).bytes());
        for argument in *arguments {
            wire.extend(format!("${}\r\n{argument}\r\n", argument.len()).bytes());
        }
    }
    wire
}

/// 未处理输入的上限容得下几个 provided buffer，却远小于测试里的整条流水线。
fn throttling_limits() -> Limits {
    Limits {
        per_connection_unprocessed_input_limit: 4 * IoUringConfig::default().provided_buffer_size,
        ..Limits::default()
    }
}

#[test]
fn a_handoff_crosses_cores_and_replies_once() {
    let list = key_on(1, "handoff");
    let mut waiter = Client::connect_on(0);
    waiter.send(&["BLPOP", &list, "0"]);
    waiter.expect_silence();

    let mut pusher = Client::connect_on(2);
    pusher.expect_reply_to(&["RPUSH", &list, "x"], Reply::Integer(1));
    waiter.expect(Reply::popped(&list, "x"));
    waiter.expect_reply_to(&["PING"], Reply::Simple("PONG".to_owned()));
    pusher.expect_reply_to(&["LPOP", &list], Reply::Null);
}

#[test]
fn blocking_order_holds_for_clients_on_different_cores() {
    let list = key_on(1, "fairness");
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
    let list = key_on(3, "timeout");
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
    let list = Arc::new(key_on(2, "race"));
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
                client.expect_reply_to(&["PING"], Reply::Simple("PONG".to_owned()));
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
    let list = key_on(1, "disconnected");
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
        limits: Limits {
            max_frames_per_poll: 4,
            ..Limits::default()
        },
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let key = key_on(2, "tiny:absent");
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
    let key = key_on(1, "throttled:absent");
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
    let list = key_on(1, "throttled:list");
    let elements: Vec<String> = (0..COUNT).map(|index| index.to_string()).collect();
    let mut pusher = Client::connect_to(address);
    for batch in elements.chunks(1_000) {
        let mut arguments = vec!["RPUSH", list.as_str()];
        arguments.extend(batch.iter().map(String::as_str));
        pusher.call(&arguments);
    }

    let mut client = Client::connect_to_core(address, 0);
    let mut writer = client.writer.try_clone().expect("复制套接字");
    let pop: &[&str] = &["BLPOP", &list, "0"];
    let wire = encode(&vec![pop; COUNT]);
    let sending = thread::spawn(move || writer.write_all(&wire).expect("发送请求"));
    for element in &elements {
        client.expect(Reply::popped(&list, element));
    }
    sending.join().expect("发送线程正常结束");
}

#[test]
fn multi_shard_commands_reply_in_call_order() {
    let keys: Vec<String> = (0..CORES).map(|shard| key_on(shard, "multi")).collect();
    let [k0, k1, k2, k3] = [&keys[0], &keys[1], &keys[2], &keys[3]].map(String::as_str);
    let missing = key_on(1, "multi:missing");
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
    let keys = [key_on(1, "atomic:a"), key_on(2, "atomic:b")];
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
    let keys = [key_on(1, "fastpath:a"), key_on(2, "fastpath:b")];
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
    let keys: Vec<String> = (0..CORES).map(|shard| key_on(shard, "ordered")).collect();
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
        key_on(1, "isolated:a"),
        key_on(2, "isolated:b"),
        key_on(3, "isolated:list"),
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
    let key = key_on(1, "halfclosed");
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
    let list = key_on(1, "halfclosedpop");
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
fn fewer_connections_than_cores_is_rejected_before_listening() {
    let bound = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        cores: CORES,
        max_connections: CORES - 1,
        ..ServerConfig::default()
    });
    assert!(matches!(
        bound,
        Err(BindError::Config(ConfigError::FewerConnectionsThanCores {
            max_connections: 3,
            cores: CORES
        }))
    ));
}
