pub mod common;

use std::net::SocketAddr;
use std::process::Command;
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Reply, ok, start_server};
use phantasm::config::{ConfigError, ConnectionLimits, ServerConfig};
use phantasm::runtime::uring::IoUringConfig;
use phantasm::server::{BindError, Server, StartError};
use phantasm_core::redis::wire::encode_request;

/// 各测试共享这一个服务实例且并行执行，用例之间必须使用互不相同的键名。
fn shared_server() -> SocketAddr {
    static ADDRESS: OnceLock<SocketAddr> = OnceLock::new();
    *ADDRESS.get_or_init(|| start_server(ServerConfig::default()))
}

impl Client {
    /// 共享服务上的连接。
    fn connect() -> Self {
        Self::connect_to(shared_server())
    }
}

#[test]
fn string_commands_round_trip() {
    let mut client = Client::connect();
    client.expect_reply_to(&["SET", "string:key", "value"], ok());
    client.expect_reply_to(&["GET", "string:key"], Reply::bulk("value"));
    client.expect_reply_to(&["GET", "string:absent"], Reply::Null);
    client.expect_reply_to(&["DEL", "string:key", "string:absent"], Reply::Integer(1));
}

#[test]
fn wrongly_typed_access_is_reported() {
    let mut client = Client::connect();
    client.expect_reply_to(&["RPUSH", "wrongtype:list", "a"], Reply::Integer(1));
    client.expect_reply_to(
        &["GET", "wrongtype:list"],
        Reply::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
    );
}

#[test]
fn a_value_spanning_many_reads_round_trips() {
    // 远大于单块 provided buffer，走跨 buffer 拼接路径。
    let value = "x".repeat(512 * 1024);
    let mut client = Client::connect();
    client.send(&["SET", "big:key", &value]);
    client.expect(ok());

    client.send(&["GET", "big:key"]);
    client.expect(Reply::bulk(&value));
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &["SET", "pipeline:key", "1"],
        &["GET", "pipeline:key"],
        &["PING"],
        &["GET", "pipeline:absent"],
    ]);
    for expected in [ok(), Reply::bulk("1"), Reply::simple("PONG"), Reply::Null] {
        client.expect(expected);
    }
}

#[test]
fn a_deep_pipeline_of_tiny_responses_survives_many_yields() {
    // 响应极小，输出额度用不满；单核上每条都当场完成，压低条数预算之后只能靠反复让出与恢复推进。
    let address = start_server(ServerConfig {
        cores: 1,
        limits: ConnectionLimits {
            max_frames_per_poll: 4,
            ..ConnectionLimits::default()
        },
        ..ServerConfig::default()
    });

    const COUNT: usize = 20_000;
    let mut client = Client::connect_to(address);
    let get: &[&str] = &["GET", "tiny:absent"];
    client.send_pipeline(&vec![get; COUNT]);
    for _ in 0..COUNT {
        client.expect(Reply::Null);
    }
}

#[test]
fn a_tiny_buffer_pool_serves_many_pipelining_connections() {
    // 池远小于并发需求，连接反复经历池耗尽与等待；每条请求都大于一块 buffer。
    let address = start_server(ServerConfig {
        io_uring: IoUringConfig {
            provided_buffer_count: 8,
            provided_buffer_size: 64,
            ..IoUringConfig::default()
        },
        limits: ConnectionLimits {
            unclaimed_buffer_threshold: 2,
            ..ConnectionLimits::default()
        },
        ..ServerConfig::default()
    });

    const CONNECTION_COUNT: usize = 16;
    const ROUND_COUNT: usize = 200;
    let clients: Vec<_> = (0..CONNECTION_COUNT)
        .map(|connection| {
            thread::spawn(move || {
                let value = |round: usize| format!("{round:0>100}");
                let mut wire = Vec::new();
                for round in 0..ROUND_COUNT {
                    let key = format!("tinypool:{connection}:{round}");
                    encode_request(&mut wire, &["SET", &key, &value(round)]);
                    encode_request(&mut wire, &["GET", &key]);
                }

                let mut client = Client::connect_to(address);
                client.send_raw(&wire);
                for round in 0..ROUND_COUNT {
                    client.expect(ok());
                    client.expect(Reply::bulk(&value(round)));
                }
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
    client.expect_reply_to(&["PING"], Reply::simple("PONG"));
}

#[test]
fn a_blocked_pop_times_out_with_null() {
    let mut client = Client::connect();
    let started = Instant::now();
    client.expect_reply_to(&["BLPOP", "block:timeout", "0.3"], Reply::Null);
    assert!(started.elapsed() >= Duration::from_millis(300));
}

#[test]
fn elements_reach_blocked_connections_in_blocking_order() {
    let mut waiters: Vec<Client> = Vec::new();
    for _ in 0..3 {
        let mut waiter = Client::connect();
        waiter.send(&["BLPOP", "block:fair", "0"]);
        waiter.expect_silence();
        waiters.push(waiter);
    }

    let mut pusher = Client::connect();
    pusher.expect_reply_to(
        &["RPUSH", "block:fair", "first", "second", "third"],
        Reply::Integer(3),
    );

    for (waiter, element) in waiters.iter_mut().zip(["first", "second", "third"]) {
        waiter.expect(Reply::popped("block:fair", element));
    }
}

#[test]
fn a_blocked_connection_answers_its_later_pipelined_requests_afterwards() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &["BLPOP", "block:ordered", "0"],
        &["PING"],
        &["SET", "block:after", "1"],
    ]);
    client.expect_silence();

    let mut pusher = Client::connect();
    pusher.expect_reply_to(&["RPUSH", "block:ordered", "x"], Reply::Integer(1));

    client.expect(Reply::popped("block:ordered", "x"));
    client.expect(Reply::simple("PONG"));
    client.expect(ok());
}

#[test]
fn requests_arriving_while_blocked_are_answered_after_the_pop() {
    let mut client = Client::connect();
    client.send(&["BLPOP", "block:arriving", "0"]);
    client.expect_silence();
    client.send(&["PING"]);
    client.expect_silence();

    let mut pusher = Client::connect();
    pusher.expect_reply_to(&["RPUSH", "block:arriving", "x"], Reply::Integer(1));

    client.expect(Reply::popped("block:arriving", "x"));
    client.expect(Reply::simple("PONG"));
}

#[test]
fn a_blocked_client_that_disconnects_leaves_the_queue() {
    let mut disconnected = Client::connect();
    disconnected.send(&["BLPOP", "block:disconnected", "0"]);
    disconnected.expect_silence();
    drop(disconnected);

    let mut waiter = Client::connect();
    waiter.send(&["BLPOP", "block:disconnected", "0"]);
    waiter.expect_silence();

    let mut pusher = Client::connect();
    pusher.expect_reply_to(&["RPUSH", "block:disconnected", "x"], Reply::Integer(1));

    waiter.expect(Reply::popped("block:disconnected", "x"));
}

#[test]
fn a_transaction_replays_in_order() {
    let mut client = Client::connect();
    assert_eq!(
        client.transaction(&[&["SET", "tx:key", "1"], &["GET", "tx:key"]]),
        [ok(), Reply::bulk("1")]
    );
}

#[test]
fn a_queueing_error_aborts_the_transaction() {
    let mut client = Client::connect();
    client.send_pipeline(&[
        &["MULTI"],
        &["SET", "txabort:key", "1"],
        &["NOSUCHCOMMAND"],
        &["EXEC"],
    ]);
    client.expect(ok());
    client.expect(Reply::simple("QUEUED"));
    client.expect(Reply::error("ERR unknown command 'NOSUCHCOMMAND'"));
    client.expect(Reply::error(
        "EXECABORT Transaction discarded because of previous errors.",
    ));

    client.expect_reply_to(&["GET", "txabort:key"], Reply::Null);
}

#[test]
fn a_blocking_pop_inside_a_transaction_does_not_block() {
    let mut client = Client::connect();
    assert_eq!(
        client.transaction(&[&["BLPOP", "txblpop:absent", "0"]]),
        [Reply::Null]
    );
}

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

#[test]
fn connections_beyond_the_limit_wait_instead_of_being_dropped() {
    let address = start_server(ServerConfig {
        cores: 1,
        max_connections: 2,
        ..ServerConfig::default()
    });

    let mut first = Client::connect_to(address);
    let mut second = Client::connect_to(address);
    first.expect_reply_to(&["PING"], Reply::simple("PONG"));
    second.expect_reply_to(&["PING"], Reply::simple("PONG"));

    let mut third = Client::connect_to(address);
    third.send(&["PING"]);
    third.expect_silence();

    drop(first);
    third.expect(Reply::simple("PONG"));
}

#[test]
fn a_blocked_client_that_disconnects_frees_its_connection_slot() {
    let address = start_server(ServerConfig {
        cores: 1,
        max_connections: 1,
        ..ServerConfig::default()
    });

    let mut blocked = Client::connect_to(address);
    blocked.send(&["BLPOP", "slot:blocked", "0"]);
    blocked.expect_silence();
    drop(blocked);

    let mut next = Client::connect_to(address);
    next.expect_reply_to(&["PING"], Reply::simple("PONG"));
}

#[test]
fn a_client_that_vanishes_under_output_backpressure_frees_its_connection_slot() {
    let address = start_server(ServerConfig {
        cores: 1,
        max_connections: 1,
        ..ServerConfig::default()
    });

    // 响应总量远超输出水位与两端 socket 缓冲：读取任务停在等输出空间上，send 挂在内核里。
    let value = "v".repeat(1 << 20);
    let mut flooding = Client::connect_to(address);
    flooding.send(&["SET", "vanish:key", &value]);
    let get: &[&str] = &["GET", "vanish:key"];
    flooding.send_pipeline(&vec![get; 64]);
    thread::sleep(Duration::from_millis(200));
    // 带着没读的数据关闭，内核回 RST，服务端的 send 随之失败。
    drop(flooding);

    let mut next = Client::connect_to(address);
    next.expect_reply_to(&["PING"], Reply::simple("PONG"));
}

#[test]
fn an_invalid_config_is_rejected_before_listening() {
    let bound = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        max_connections: 0,
        ..ServerConfig::default()
    });
    assert!(matches!(
        bound,
        Err(BindError::Config(ConfigError::Zero {
            name: "max_connections"
        }))
    ));
}

#[test]
fn redis_cli_can_talk_to_the_server() {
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

    let output = Command::new("redis-cli")
        .args(["-3", "-p", &port, "HELLO", "3"])
        .output()
        .expect("redis-cli 可执行");
    let rendered = String::from_utf8_lossy(&output.stdout);
    let mut tokens = rendered.split_whitespace();
    assert!(
        tokens.any(|token| token == "proto") && tokens.next() == Some("3"),
        "{rendered}"
    );
}

#[test]
fn shared_memory_metrics_and_stat_binary_observe_requests_and_errors() {
    let metrics_path = std::env::temp_dir().join(format!(
        "phantasm-kv-server-metrics-{}.shm",
        std::process::id()
    ));
    let address = start_server(ServerConfig {
        cores: 1,
        metrics_path: Some(metrics_path.clone()),
        ..ServerConfig::default()
    });

    let mut client = Client::connect_to(address);
    client.expect_reply_to(&["SET", "m:str", "val"], ok());
    client.expect_reply_to(&["GET", "m:str"], Reply::bulk("val"));
    client.expect_reply_to(
        &["LPOP", "m:str"],
        Reply::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
    );
    client.expect_reply_to(&["NOPE"], Reply::error("ERR unknown command 'NOPE'"));
    // 再走一轮 PING，确保前一轮末已发布上面的全部计数。
    client.expect_reply_to(&["PING"], Reply::simple("PONG"));

    let snapshot =
        phantasm::server::metrics::read_metrics(&metrics_path).expect("读取共享内存指标");
    assert!(snapshot.process_alive);
    assert_eq!(snapshot.header.listen_port, address.port());
    assert_eq!(snapshot.header.vll_bucket_bits, 0, "单核不启用 VLL");

    let totals = snapshot.totals();
    assert_eq!(totals.connected_clients, 1);
    assert_eq!(totals.connections_accepted_total, 1);
    assert_eq!(totals.shard_keys, 1);
    assert_eq!(totals.commands_rejected_total, 1);
    assert_eq!(totals.wrongtype_errors_total, 1);
    assert!(totals.commands_processed_total() >= 4);
    assert!(totals.event_loop_rounds_total >= 1);

    let bin = env!("CARGO_BIN_EXE_phantasm-stat");
    let table = Command::new(bin)
        .arg(&metrics_path)
        .output()
        .expect("执行 phantasm-stat");
    assert!(
        table.status.success(),
        "{}",
        String::from_utf8_lossy(&table.stderr)
    );
    let table_stdout = String::from_utf8_lossy(&table.stdout);
    assert!(table_stdout.contains("status=live"), "{table_stdout}");
    assert!(table_stdout.contains("set=1"), "{table_stdout}");

    let json = Command::new(bin)
        .arg("--json")
        .arg(&metrics_path)
        .output()
        .expect("执行 phantasm-stat --json");
    assert!(
        json.status.success(),
        "{}",
        String::from_utf8_lossy(&json.stderr)
    );
    let json_stdout = String::from_utf8_lossy(&json.stdout);
    assert!(json_stdout.contains("\"shard_keys\":1"), "{json_stdout}");
    assert!(
        json_stdout.contains("\"wrongtype_errors_total\":1"),
        "{json_stdout}"
    );

    let _ = std::fs::remove_file(&metrics_path);
}

#[test]
fn failed_startup_leaves_no_success_log_and_preserves_existing_metrics_file() {
    let dir = std::env::temp_dir().join(format!("phantasm-cli-fail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let existing = dir.join("metrics.shm");
    let sentinel = b"pre-existing content that must remain untouched";
    std::fs::write(&existing, sentinel).unwrap();

    let bin = env!("CARGO_BIN_EXE_phantasm");
    let output = Command::new(bin)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--cores")
        .arg("1")
        .arg("--buffer-count")
        .arg("3")
        .arg("--metrics-path")
        .arg(&existing)
        .output()
        .expect("执行 phantasm");

    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains("phantasm 启动"), "{stdout}");
    assert!(!stderr.contains("phantasm 启动"), "{stderr}");
    assert_eq!(std::fs::read(&existing).unwrap(), sentinel);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);

    let fresh = dir.join("fresh.shm");
    let output_fresh = Command::new(bin)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--cores")
        .arg("1")
        .arg("--buffer-count")
        .arg("3")
        .arg("--metrics-path")
        .arg(&fresh)
        .output()
        .expect("执行 phantasm");
    assert!(!output_fresh.status.success());
    assert!(!fresh.exists());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn worker_ring_setup_failure_rolls_back_without_publishing_metrics() {
    let dir = std::env::temp_dir().join(format!("phantasm-worker-fail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let metrics_path = dir.join("metrics.shm");

    let bound = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        cores: 2,
        io_uring: IoUringConfig {
            submission_queue_entries: u32::MAX,
            completion_queue_entries: u32::MAX,
            ..IoUringConfig::default()
        },
        metrics_path: Some(metrics_path.clone()),
        ..ServerConfig::default()
    })
    .expect("静态校验通过并完成监听绑定");
    assert!(!metrics_path.exists(), "bind 阶段不发布指标文件");

    let started = bound.start();
    assert!(matches!(started, Err(StartError::CoreSetup { .. })));
    assert!(
        !metrics_path.exists(),
        "核初始化失败时不发布共享内存指标文件"
    );
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        0,
        "核初始化失败后清理暂存文件"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
