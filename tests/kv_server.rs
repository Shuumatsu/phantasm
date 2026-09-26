//! 端到端测试：启动真实服务，用裸 socket 按线上字节交互。
//!
//! 客户端一侧刻意不引第三方 redis 客户端——那会把 `url`/IDNA 一整棵依赖树拖进
//! dev-dependencies。协议级断言用裸字节更精确，互操作性另有一项用真实
//! `redis-cli` 验证（见文件末尾）。

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::Command;
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use phantasm::config::{BackpressureLimits, IoUringConfig, ServerConfig};
use phantasm::server::Server;

/// 所有测试共享的服务实例。
///
/// 事件循环是线程私有且永久运行的，所以服务跑在自己的线程上，随测试进程一起
/// 结束。测试并行执行，因此各用例必须用互不相同的键名。
fn shared_server() -> SocketAddr {
    static ADDRESS: OnceLock<SocketAddr> = OnceLock::new();
    *ADDRESS.get_or_init(|| start_server(ServerConfig::default()))
}

fn start_server(config: ServerConfig) -> SocketAddr {
    let server = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        ..config
    })
    .expect("绑定监听端口");
    let address = server.local_address();
    std::thread::spawn(move || {
        if let Err(error) = server.run() {
            eprintln!("服务退出: {error}");
        }
    });
    address
}

/// 一条测试用的客户端连接。
struct Client {
    socket: TcpStream,
}

impl Client {
    fn connect() -> Self {
        Self::connect_to(shared_server())
    }

    fn connect_to(address: SocketAddr) -> Self {
        let socket = TcpStream::connect(address).expect("连接服务");
        socket.set_nodelay(true).expect("关闭 Nagle");
        // 设了超时，行为不对时测试会明确失败而不是永久挂住。
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("设置读超时");
        Self { socket }
    }

    /// 把一条命令编码成 RESP 并发出。
    fn send(&mut self, arguments: &[&[u8]]) {
        self.send_raw(&encode_request(arguments));
    }

    /// 一次发出多条命令（流水线）。
    fn send_pipeline(&mut self, commands: &[&[&[u8]]]) {
        let mut wire = Vec::new();
        for arguments in commands {
            wire.extend(encode_request(arguments));
        }
        self.send_raw(&wire);
    }

    fn send_raw(&mut self, bytes: &[u8]) {
        self.socket.write_all(bytes).expect("发送请求");
    }

    /// 读取恰好 `expected.len()` 个字节并断言相等。
    #[track_caller]
    fn expect(&mut self, expected: &[u8]) {
        let mut actual = vec![0; expected.len()];
        self.socket.read_exact(&mut actual).expect("读取响应");
        assert_eq!(
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(expected)
        );
    }

    fn read_available(&mut self) -> Vec<u8> {
        let mut received = vec![0; 1 << 16];
        let read = self.socket.read(&mut received).expect("读取响应");
        received.truncate(read);
        received
    }

    /// 读到对端关闭为止。
    fn read_until_closed(&mut self) -> Vec<u8> {
        let mut received = Vec::new();
        self.socket
            .read_to_end(&mut received)
            .expect("读到连接关闭");
        received
    }

    /// 确认对端没有立刻发来数据。
    fn expect_silence(&mut self) {
        self.socket
            .set_read_timeout(Some(Duration::from_millis(150)))
            .expect("设置读超时");
        let outcome = self.socket.read(&mut [0; 64]);
        self.socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("恢复读超时");
        assert!(outcome.is_err(), "本该还在阻塞，却收到了 {outcome:?}");
    }
}

/// `BLPOP` 成功时的回复：`[键, 元素]`。
fn encode_popped(key: &[u8], element: &[u8]) -> Vec<u8> {
    let mut encoded = b"*2\r\n".to_vec();
    for part in [key, element] {
        encoded.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        encoded.extend_from_slice(part);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

fn encode_request(arguments: &[&[u8]]) -> Vec<u8> {
    let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        encoded.extend_from_slice(argument);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

// --- 握手与基本命令 -------------------------------------------------------

#[test]
fn hello_reports_protocol_three() {
    let mut client = Client::connect();
    client.send(&[b"HELLO", b"3"]);

    let reply = client.read_available();
    assert!(reply.starts_with(b"%7\r\n"), "RESP3 映射: {reply:?}");
    assert!(reply.windows(9).any(|window| window == b"$5\r\nproto"));
    assert!(reply.windows(4).any(|window| window == b":3\r\n"));
}

#[test]
fn hello_rejects_other_protocol_versions() {
    let mut client = Client::connect();
    client.send(&[b"HELLO", b"2"]);
    client.expect(b"-NOPROTO unsupported protocol version\r\n");
}

#[test]
fn string_commands_round_trip() {
    let mut client = Client::connect();
    client.send(&[b"SET", b"string:key", b"value"]);
    client.expect(b"+OK\r\n");
    client.send(&[b"GET", b"string:key"]);
    client.expect(b"$5\r\nvalue\r\n");
    client.send(&[b"GET", b"string:absent"]);
    client.expect(b"_\r\n");
    client.send(&[b"DEL", b"string:key", b"string:absent"]);
    client.expect(b":1\r\n");
}

#[test]
fn wrongly_typed_access_is_reported() {
    let mut client = Client::connect();
    client.send(&[b"RPUSH", b"wrongtype:list", b"a"]);
    client.expect(b":1\r\n");
    client.send(&[b"GET", b"wrongtype:list"]);
    client.expect(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
}

#[test]
fn a_value_spanning_many_reads_round_trips() {
    // 远大于单次 recv 缓冲，走的是跨缓冲拼接的慢路径。
    let value = vec![b'x'; 512 * 1024];
    let mut client = Client::connect();
    client.send(&[b"SET", b"big:key", &value]);
    client.expect(b"+OK\r\n");

    client.send(&[b"GET", b"big:key"]);
    let mut expected = format!("${}\r\n", value.len()).into_bytes();
    expected.extend_from_slice(&value);
    expected.extend_from_slice(b"\r\n");
    client.expect(&expected);
}

// --- 顺序与流水线 ---------------------------------------------------------

#[test]
fn pipelined_requests_are_answered_in_order() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"SET", b"pipeline:key", b"1"],
        &[b"GET", b"pipeline:key"],
        &[b"PING"],
        &[b"GET", b"pipeline:absent"],
    ]);
    client.expect(b"+OK\r\n$1\r\n1\r\n+PONG\r\n_\r\n");
}

#[test]
fn a_deep_pipeline_is_answered_completely_and_in_order() {
    const COUNT: usize = 5000;
    let mut client = Client::connect();

    let requests: Vec<Vec<Vec<u8>>> = (0..COUNT)
        .map(|index| {
            vec![
                b"SET".to_vec(),
                format!("deep:{index}").into_bytes(),
                format!("{index}").into_bytes(),
            ]
        })
        .collect();
    let mut wire = Vec::new();
    for request in &requests {
        let arguments: Vec<&[u8]> = request.iter().map(Vec::as_slice).collect();
        wire.extend(encode_request(&arguments));
    }
    client.send_raw(&wire);

    let mut expected = Vec::new();
    for _ in 0..COUNT {
        expected.extend_from_slice(b"+OK\r\n");
    }
    client.expect(&expected);
}

#[test]
fn a_deep_pipeline_of_tiny_responses_survives_many_yields() {
    // 每条响应只有 3 字节，字节预算几乎不触发；推进靠的是条数预算反复让出。
    // 把条数预算压到 4，强制走满让出-恢复路径。
    let address = start_server(ServerConfig {
        limits: BackpressureLimits {
            max_frames_per_poll: 4,
            ..BackpressureLimits::default()
        },
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let mut client = Client::connect_to(address);
    let request = encode_request(&[b"GET", b"tiny:absent"]);
    client.send_raw(&request.repeat(COUNT));

    let mut expected = Vec::with_capacity(COUNT * 3);
    for _ in 0..COUNT {
        expected.extend_from_slice(b"_\r\n");
    }
    client.expect(&expected);
}

#[test]
fn a_tiny_buffer_pool_serves_many_pipelining_connections() {
    // 池远小于并发需求，连接之间反复经历池耗尽、按 FIFO 等 buffer、重新提交；
    // 每条请求又比一块 buffer 大，走跨 buffer 的残留拼接路径。
    let address = start_server(ServerConfig {
        io_uring: IoUringConfig {
            provided_buffer_count: 8,
            provided_buffer_size: 64,
            ..IoUringConfig::default()
        },
        limits: BackpressureLimits {
            per_connection_received_buffer_limit: 2,
            ..BackpressureLimits::default()
        },
        ..ServerConfig::default()
    });

    const CONNECTION_COUNT: usize = 16;
    const ROUND_COUNT: usize = 200;
    let clients: Vec<_> = (0..CONNECTION_COUNT)
        .map(|connection| {
            thread::spawn(move || {
                let mut wire = Vec::new();
                let mut expected = Vec::new();
                for round in 0..ROUND_COUNT {
                    let key = format!("tinypool:{connection}:{round}");
                    let value = format!("{round:0>100}");
                    wire.extend(encode_request(&[b"SET", key.as_bytes(), value.as_bytes()]));
                    wire.extend(encode_request(&[b"GET", key.as_bytes()]));
                    expected.extend_from_slice(b"+OK\r\n");
                    expected.extend(format!("${}\r\n{value}\r\n", value.len()).bytes());
                }

                let mut client = Client::connect_to(address);
                client.send_raw(&wire);
                client.expect(&expected);
            })
        })
        .collect();

    for client in clients {
        client.join().expect("每条连接的响应都完整且有序");
    }
}

#[test]
fn empty_frames_produce_no_reply() {
    let mut client = Client::connect();
    client.send_raw(b"*0\r\n*-1\r\n");
    client.send(&[b"PING"]);
    // 恰好一个响应：空帧不能让响应比请求多。
    client.expect(b"+PONG\r\n");
}

// --- 阻塞 -----------------------------------------------------------------

#[test]
fn a_blocked_pop_receives_an_element_pushed_by_another_connection() {
    let mut blocked = Client::connect();
    blocked.send(&[b"BLPOP", b"block:handoff", b"0"]);
    blocked.expect_silence();

    let mut pusher = Client::connect();
    pusher.send(&[b"RPUSH", b"block:handoff", b"delivered"]);
    pusher.expect(b":1\r\n");

    blocked.expect(&encode_popped(b"block:handoff", b"delivered"));
}

#[test]
fn a_blocked_pop_times_out_with_null() {
    let mut client = Client::connect();
    let started = Instant::now();
    client.send(&[b"BLPOP", b"block:timeout", b"0.3"]);
    client.expect(b"_\r\n");
    assert!(started.elapsed() >= Duration::from_millis(300));
}

#[test]
fn elements_reach_blocked_connections_in_blocking_order() {
    let mut waiters: Vec<Client> = Vec::new();
    for _ in 0..3 {
        let mut waiter = Client::connect();
        waiter.send(&[b"BLPOP", b"block:fair", b"0"]);
        waiter.expect_silence();
        waiters.push(waiter);
    }

    let mut pusher = Client::connect();
    pusher.send(&[b"RPUSH", b"block:fair", b"first", b"second", b"third"]);
    pusher.expect(b":3\r\n");

    for (waiter, element) in waiters.iter_mut().zip([&b"first"[..], b"second", b"third"]) {
        waiter.expect(&encode_popped(b"block:fair", element));
    }
}

#[test]
fn a_blocked_connection_answers_its_later_pipelined_requests_afterwards() {
    // 阻塞挂起的是这条连接，不是整个服务；而该连接后续的流水线命令必须等
    // BLPOP 解除之后才执行（crate 根文档不变量 1）。
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"BLPOP", b"block:ordered", b"0"],
        &[b"PING"],
        &[b"SET", b"block:after", b"1"],
    ]);
    client.expect_silence();

    let mut pusher = Client::connect();
    pusher.send(&[b"RPUSH", b"block:ordered", b"x"]);
    pusher.expect(b":1\r\n");

    let mut expected = encode_popped(b"block:ordered", b"x");
    expected.extend_from_slice(b"+PONG\r\n+OK\r\n");
    client.expect(&expected);
}

#[test]
fn requests_arriving_while_blocked_are_answered_after_the_pop() {
    // 阻塞期间照常接收，但收到的请求要等阻塞解除才执行（crate 根文档不变量 1）。
    let mut client = Client::connect();
    client.send(&[b"BLPOP", b"block:arriving", b"0"]);
    client.expect_silence();
    client.send(&[b"PING"]);
    client.expect_silence();

    let mut pusher = Client::connect();
    pusher.send(&[b"RPUSH", b"block:arriving", b"x"]);
    pusher.expect(b":1\r\n");

    let mut expected = encode_popped(b"block:arriving", b"x");
    expected.extend_from_slice(b"+PONG\r\n");
    client.expect(&expected);
}

#[test]
fn a_blocked_client_that_disconnects_leaves_the_queue() {
    // 断开的等待者若还排在队首，下一个元素就会交给它然后丢掉。
    let mut departed = Client::connect();
    departed.send(&[b"BLPOP", b"block:departed", b"0"]);
    departed.expect_silence();
    drop(departed);

    let mut waiting = Client::connect();
    waiting.send(&[b"BLPOP", b"block:departed", b"0"]);
    waiting.expect_silence();

    let mut pusher = Client::connect();
    pusher.send(&[b"RPUSH", b"block:departed", b"x"]);
    pusher.expect(b":1\r\n");

    waiting.expect(&encode_popped(b"block:departed", b"x"));
}

// --- 事务 -----------------------------------------------------------------

#[test]
fn a_transaction_replays_in_order() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"MULTI"],
        &[b"SET", b"tx:key", b"1"],
        &[b"GET", b"tx:key"],
        &[b"EXEC"],
    ]);
    client.expect(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n$1\r\n1\r\n");
}

#[test]
fn a_queueing_error_aborts_the_transaction() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"MULTI"],
        &[b"SET", b"txabort:key", b"1"],
        &[b"NOSUCHCOMMAND"],
        &[b"EXEC"],
    ]);
    client.expect(b"+OK\r\n+QUEUED\r\n-ERR unknown command 'NOSUCHCOMMAND'\r\n");
    client.expect(b"-EXECABORT Transaction discarded because of previous errors.\r\n");

    // 事务被拒，SET 不该生效。
    client.send(&[b"GET", b"txabort:key"]);
    client.expect(b"_\r\n");
}

#[test]
fn discard_drops_the_queue() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"MULTI"],
        &[b"SET", b"txdiscard:key", b"1"],
        &[b"DISCARD"],
        &[b"EXEC"],
    ]);
    client.expect(b"+OK\r\n+QUEUED\r\n+OK\r\n-ERR EXEC without MULTI\r\n");
}

#[test]
fn a_blocking_pop_inside_a_transaction_does_not_block() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &[b"MULTI"],
        &[b"BLPOP", b"txblpop:absent", b"0"],
        &[b"EXEC"],
    ]);
    client.expect(b"+OK\r\n+QUEUED\r\n*1\r\n_\r\n");
}

// --- 协议错误 -------------------------------------------------------------

#[test]
fn protocol_errors_are_reported_then_the_connection_closes() {
    for (payload, expected) in [
        (&b"GET key\r\n"[..], "expected '*', got 'G'"),
        (b"*x\r\n", "invalid multibulk length"),
        (b"*1\r\n$-5\r\n", "invalid bulk length"),
        (b"*1\r\n+OK\r\n", "expected '$', got '+'"),
        (b"*1\r\n$3\r\nabcXX", "missing CRLF after bulk payload"),
    ] {
        let mut client = Client::connect();
        client.send_raw(payload);

        let received = String::from_utf8(client.read_until_closed()).expect("错误文本是 UTF-8");
        assert!(
            received.contains(expected),
            "{payload:?} 应当报 {expected:?}，实际 {received:?}"
        );
        assert!(
            received.ends_with("\r\n"),
            "错误回复必须完整发出再关连接: {received:?}"
        );
    }
}

// --- 准入控制 -------------------------------------------------------------

#[test]
fn connections_beyond_the_limit_wait_instead_of_being_dropped() {
    let address = start_server(ServerConfig {
        max_connections: 2,
        ..ServerConfig::default()
    });

    let mut first = Client::connect_to(address);
    let mut second = Client::connect_to(address);
    first.send(&[b"PING"]);
    first.expect(b"+PONG\r\n");
    second.send(&[b"PING"]);
    second.expect(b"+PONG\r\n");

    // 第三条连接在内核 backlog 里排队，服务此时不再 accept。
    let mut third = Client::connect_to(address);
    third.send(&[b"PING"]);
    third.expect_silence();

    // 腾出一个名额，排队的连接随即被接受。
    drop(first);
    third.expect(b"+PONG\r\n");
}

#[test]
fn a_blocked_client_that_disconnects_frees_its_connection_slot() {
    let address = start_server(ServerConfig {
        max_connections: 1,
        ..ServerConfig::default()
    });

    let mut blocked = Client::connect_to(address);
    blocked.send(&[b"BLPOP", b"slot:blocked", b"0"]);
    blocked.expect_silence();
    drop(blocked);

    // 名额只有一个：它不归还，这条连接就永远排在 backlog 里。
    let mut next = Client::connect_to(address);
    next.send(&[b"PING"]);
    next.expect(b"+PONG\r\n");
}

#[test]
fn a_client_that_vanishes_under_output_backpressure_frees_its_connection_slot() {
    let address = start_server(ServerConfig {
        max_connections: 1,
        ..ServerConfig::default()
    });

    // 响应总量远超输出水位加上两端的 socket 缓冲，读取任务停在等输出空间上，
    // 写出任务的 send 挂在内核里。
    let value = vec![b'v'; 1 << 20];
    let mut flooding = Client::connect_to(address);
    flooding.send(&[b"SET", b"vanish:key", &value]);
    flooding.send_raw(&encode_request(&[b"GET", b"vanish:key"]).repeat(64));
    thread::sleep(Duration::from_millis(200));
    // 带着没读的数据关闭，内核回 RST，服务端的 send 随之失败。
    drop(flooding);

    let mut next = Client::connect_to(address);
    next.send(&[b"PING"]);
    next.expect(b"+PONG\r\n");
}

// --- 互操作性 -------------------------------------------------------------

#[test]
fn redis_cli_can_talk_to_the_server() {
    // 用一个独立实现验证"真实客户端读得懂我们的 RESP3"。自己写的字节断言
    // 覆盖不了这一点。
    let address = shared_server();
    let port = address.port().to_string();

    let outcome = Command::new("redis-cli")
        .args(["-3", "-p", &port, "SET", "interop:key", "interop-value"])
        .output();
    let Ok(output) = outcome else {
        eprintln!("跳过互操作性测试：未找到 redis-cli（`pacman -S redis` 可安装）");
        return;
    };
    assert!(
        output.status.success(),
        "redis-cli 失败: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "OK");

    let output = Command::new("redis-cli")
        .args(["-3", "-p", &port, "GET", "interop:key"])
        .output()
        .expect("redis-cli 可执行");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "interop-value"
    );

    // HELLO 的映射回复也要能被解析。
    let output = Command::new("redis-cli")
        .args(["-3", "-p", &port, "HELLO", "3"])
        .output()
        .expect("redis-cli 可执行");
    let rendered = String::from_utf8_lossy(&output.stdout);
    assert!(rendered.contains("proto"), "{rendered}");
    assert!(rendered.contains('3'), "{rendered}");
}

/// `BackpressureLimits` 的默认值必须自洽，否则服务起不来就会 panic。
#[test]
fn default_limits_are_self_consistent() {
    let limits = BackpressureLimits::default();
    assert!(
        limits.per_connection_output_low_watermark < limits.per_connection_output_high_watermark
    );
    assert!(limits.per_connection_input_limit > phantasm::resp::wire::MAX_BULK_LENGTH);
    assert!(limits.per_connection_received_buffer_limit > 0);
    assert!(limits.global_output_byte_limit >= limits.per_connection_output_high_watermark);
}
