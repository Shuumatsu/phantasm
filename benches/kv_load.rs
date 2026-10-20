//! 单 shard 负载的吞吐与批次往返延迟。
//!
//! 每条连接一个客户端线程，反复写入深度为 D 的流水线批次，再读回恰好 D 条响应。

use std::env;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use phantasm::config::ServerConfig;
use phantasm::engine::shard_of;
use phantasm::server::Server;

const KEY_COUNT: usize = 10_000;
const VALUE: &[u8; 16] = b"0123456789abcdef";
const WARM_UP: Duration = Duration::from_millis(500);
const MEASUREMENT: Duration = Duration::from_secs(3);
const REPETITIONS: usize = 3;
const CONNECTIONS: [usize; 2] = [1, 32];
const PIPELINE_DEPTHS: [usize; 2] = [1, 32];
const WORKLOADS: [Workload; 2] = [Workload::Set, Workload::Get];

/// 服务端的部署形态：核数取自 `PHANTASM_CORES`，键的放置取自 `PHANTASM_KEYS`（random 或 local），
/// 缺省为单核、随机键。
#[derive(Debug, Clone, Copy)]
struct Deployment {
    cores: usize,
    keys: KeyPlacement,
}

#[derive(Debug, Clone, Copy)]
enum KeyPlacement {
    /// 每条连接在全部键里取键。
    Random,
    /// 每条连接只取落在自己所在核上的键：单元都在本核完成，没有核间消息。
    Local,
}

#[derive(Debug, thiserror::Error)]
enum DeploymentError {
    #[error("PHANTASM_CORES 必须是正整数，实际为 {0:?}")]
    Cores(String),
    #[error("PHANTASM_KEYS 只能是 random 或 local，实际为 {0:?}")]
    Keys(String),
}

impl Deployment {
    fn current() -> Result<Self, DeploymentError> {
        let cores = match env::var("PHANTASM_CORES") {
            Err(_) => 1,
            Ok(text) => match text.parse() {
                Ok(cores) if cores > 0 => cores,
                _ => return Err(DeploymentError::Cores(text)),
            },
        };
        let keys = match env::var("PHANTASM_KEYS").as_deref() {
            Err(_) | Ok("random") => KeyPlacement::Random,
            Ok("local") => KeyPlacement::Local,
            Ok(other) => return Err(DeploymentError::Keys(other.to_owned())),
        };
        Ok(Self { cores, keys })
    }

    fn server_config(self) -> ServerConfig {
        ServerConfig {
            listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
            cores: self.cores,
            ..ServerConfig::default()
        }
    }

    /// 在后台线程上启动服务端，返回它的监听地址。
    fn start(self) -> SocketAddr {
        let server = Server::bind(self.server_config()).expect("绑定监听端口");
        let address = server.local_address();
        thread::spawn(move || {
            let Err(error) = server.run();
            eprintln!("服务退出: {error}");
        });
        address
    }

    /// `connection` 取键的范围。
    fn keys_for(self, connection: &mut Connection) -> Vec<usize> {
        match self.keys {
            KeyPlacement::Random => (0..KEY_COUNT).collect(),
            KeyPlacement::Local => {
                let id = connection.client_id().expect("取客户端编号");
                let core = (id % self.cores as u64) as usize;
                (0..KEY_COUNT)
                    .filter(|&key| shard_of(key_name(key).as_bytes(), self.cores).index() == core)
                    .collect()
            }
        }
    }
}

impl KeyPlacement {
    fn name(self) -> &'static str {
        match self {
            Self::Random => "random",
            Self::Local => "local",
        }
    }
}

fn key_name(key: usize) -> String {
    format!("key:{key:05}")
}

#[derive(Debug, Clone, Copy)]
enum Workload {
    Set,
    Get,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::Set => "SET",
            Self::Get => "GET",
        }
    }

    fn encode(self, key: usize, wire: &mut Vec<u8>) {
        let key = key_name(key);
        match self {
            Self::Set => encode_request(&[b"SET", key.as_bytes(), VALUE], wire),
            Self::Get => encode_request(&[b"GET", key.as_bytes()], wire),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Shape {
    connections: usize,
    pipeline_depth: usize,
}

fn encode_request(arguments: &[&[u8]], wire: &mut Vec<u8>) {
    wire.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for argument in arguments {
        wire.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(b"\r\n");
    }
}

#[derive(Debug, thiserror::Error)]
enum ReplyError {
    #[error("响应类型字节 {0:#04x} 无法识别")]
    UnknownType(u8),
    #[error("响应长度字段无法解析")]
    InvalidLength,
    #[error("服务器返回错误: {0}")]
    Server(String),
    #[error("HELLO 的回复里没有客户端编号")]
    MissingClientId,
}

/// 从 `input` 开头解析一条完整响应，返回其字节数；数据还不完整时返回 `None`。
fn parse_reply(input: &[u8]) -> Result<Option<usize>, ReplyError> {
    let Some(line_end) = memchr::memmem::find(input, b"\r\n") else {
        return Ok(None);
    };
    let line = &input[1..line_end];
    let header = line_end + 2;
    match input[0] {
        b'+' | b':' | b'_' => Ok(Some(header)),
        b'-' => Err(ReplyError::Server(
            String::from_utf8_lossy(line).into_owned(),
        )),
        b'$' => match parse_length(line)? {
            None => Ok(Some(header)),
            Some(length) => {
                let total = header + length + 2;
                Ok((input.len() >= total).then_some(total))
            }
        },
        b'*' | b'%' => {
            let Some(count) = parse_length(line)? else {
                return Ok(Some(header));
            };
            // 映射的每一项是键与值两条。
            let elements = if input[0] == b'%' { count * 2 } else { count };
            let mut consumed = header;
            for _ in 0..elements {
                match parse_reply(&input[consumed..])? {
                    Some(element) => consumed += element,
                    None => return Ok(None),
                }
            }
            Ok(Some(consumed))
        }
        other => Err(ReplyError::UnknownType(other)),
    }
}

/// `-1` 表示 RESP2 的空值。
fn parse_length(line: &[u8]) -> Result<Option<usize>, ReplyError> {
    if line == b"-1" {
        return Ok(None);
    }
    std::str::from_utf8(line)
        .ok()
        .and_then(|text| text.parse().ok())
        .map(Some)
        .ok_or(ReplyError::InvalidLength)
}

#[derive(Debug, thiserror::Error)]
enum RoundTripError {
    #[error("套接字读写失败: {0}")]
    Io(#[from] io::Error),
    #[error("服务器关闭了连接")]
    Closed,
    #[error(transparent)]
    Reply(#[from] ReplyError),
    #[error("{0} 条响应之后还有多余字节")]
    TrailingBytes(usize),
}

struct Connection {
    socket: TcpStream,
    request: Vec<u8>,
    inbound: Vec<u8>,
}

impl Connection {
    fn open(address: SocketAddr) -> io::Result<Self> {
        let socket = TcpStream::connect(address)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        Ok(Self {
            socket,
            request: Vec::new(),
            inbound: vec![0; 64 * 1024],
        })
    }

    fn round_trip(
        &mut self,
        workload: Workload,
        keys: impl Iterator<Item = usize>,
    ) -> Result<(), RoundTripError> {
        self.request.clear();
        let mut expected = 0;
        for key in keys {
            workload.encode(key, &mut self.request);
            expected += 1;
        }
        self.socket.write_all(&self.request)?;
        self.read_replies(expected).map(drop)
    }

    /// 以 `HELLO 3` 取本连接的客户端编号。
    fn client_id(&mut self) -> Result<u64, RoundTripError> {
        self.request.clear();
        encode_request(&[b"HELLO", b"3"], &mut self.request);
        self.socket.write_all(&self.request)?;
        let length = self.read_replies(1)?;
        client_id(&self.inbound[..length]).ok_or_else(|| ReplyError::MissingClientId.into())
    }

    /// 读回恰好 `expected` 条响应，返回它们的总字节数。
    fn read_replies(&mut self, expected: usize) -> Result<usize, RoundTripError> {
        let mut filled = 0;
        let mut parsed = 0;
        let mut replies = 0;
        while replies < expected {
            match parse_reply(&self.inbound[parsed..filled])? {
                Some(length) => {
                    parsed += length;
                    replies += 1;
                }
                None => {
                    if filled == self.inbound.len() {
                        self.inbound.resize(filled * 2, 0);
                    }
                    match self.socket.read(&mut self.inbound[filled..])? {
                        0 => return Err(RoundTripError::Closed),
                        received => filled += received,
                    }
                }
            }
        }
        if parsed == filled {
            Ok(filled)
        } else {
            Err(RoundTripError::TrailingBytes(expected))
        }
    }
}

/// `HELLO` 回复的映射里 `id` 一项的值。
fn client_id(reply: &[u8]) -> Option<u64> {
    const FIELD: &[u8] = b"$2\r\nid\r\n:";
    let start = memchr::memmem::find(reply, FIELD)? + FIELD.len();
    let digits = &reply[start..];
    let end = memchr::memchr(b'\r', digits)?;
    std::str::from_utf8(&digits[..end]).ok()?.parse().ok()
}

/// 确定性的键序列，各连接用不同的种子，在 `keys` 里取键。
struct KeyStream {
    state: u64,
    keys: Vec<usize>,
}

impl KeyStream {
    fn seeded(seed: usize, keys: Vec<usize>) -> Self {
        Self {
            state: 0x9e37_79b9_7f4a_7c15 ^ (seed as u64 + 1),
            keys,
        }
    }
}

impl Iterator for KeyStream {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        // xorshift64*
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        let mixed = self.state.wrapping_mul(0x2545_f491_4f6c_dd1d);
        Some(self.keys[(mixed >> 32) as usize % self.keys.len()])
    }
}

fn populate(address: SocketAddr) {
    let mut connection = Connection::open(address).expect("连接服务");
    for chunk in (0..KEY_COUNT).collect::<Vec<_>>().chunks(256) {
        connection
            .round_trip(Workload::Set, chunk.iter().copied())
            .expect("预先写入键");
    }
}

/// 一条连接在测量窗口内完成的批次往返延迟。
fn drive_connection(
    address: SocketAddr,
    deployment: Deployment,
    workload: Workload,
    pipeline_depth: usize,
    seed: usize,
    start: &Barrier,
) -> Vec<Duration> {
    let mut connection = Connection::open(address).expect("连接服务");
    let mut keys = KeyStream::seeded(seed, deployment.keys_for(&mut connection));
    let mut latencies = Vec::new();
    start.wait();
    let measurement_start = Instant::now() + WARM_UP;
    let measurement_end = measurement_start + MEASUREMENT;
    loop {
        let sent = Instant::now();
        connection
            .round_trip(workload, keys.by_ref().take(pipeline_depth))
            .expect("批次往返");
        let completed = Instant::now();
        if completed >= measurement_end {
            return latencies;
        }
        if sent >= measurement_start {
            latencies.push(completed - sent);
        }
    }
}

struct Repetition {
    ops_per_sec: f64,
    p50: Duration,
    p99: Duration,
}

fn run_repetition(
    address: SocketAddr,
    deployment: Deployment,
    workload: Workload,
    shape: Shape,
    repetition: usize,
) -> Repetition {
    let start = Arc::new(Barrier::new(shape.connections));
    let clients: Vec<_> = (0..shape.connections)
        .map(|connection| {
            let start = Arc::clone(&start);
            let seed = repetition * shape.connections + connection;
            thread::spawn(move || {
                drive_connection(
                    address,
                    deployment,
                    workload,
                    shape.pipeline_depth,
                    seed,
                    &start,
                )
            })
        })
        .collect();
    let mut latencies: Vec<Duration> = clients
        .into_iter()
        .flat_map(|client| client.join().expect("客户端线程"))
        .collect();
    latencies.sort_unstable();
    let operations = latencies.len() * shape.pipeline_depth;
    Repetition {
        ops_per_sec: operations as f64 / MEASUREMENT.as_secs_f64(),
        p50: percentile(&latencies, 0.50),
        p99: percentile(&latencies, 0.99),
    }
}

/// 最近秩百分位，`sorted` 必须已升序且非空。
fn percentile(sorted: &[Duration], quantile: f64) -> Duration {
    let rank = (quantile * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn median(values: impl IntoIterator<Item = f64>) -> f64 {
    let mut values: Vec<f64> = values.into_iter().collect();
    values.sort_unstable_by(f64::total_cmp);
    values[values.len() / 2]
}

struct Row {
    workload: Workload,
    shape: Shape,
    ops_per_sec: f64,
    p50_us: f64,
    p99_us: f64,
    spread_percent: f64,
}

fn summarize(workload: Workload, shape: Shape, runs: &[Repetition]) -> Row {
    let micros = |duration: Duration| duration.as_secs_f64() * 1e6;
    let ops_per_sec = median(runs.iter().map(|run| run.ops_per_sec));
    let fastest = runs
        .iter()
        .map(|run| run.ops_per_sec)
        .fold(f64::MIN, f64::max);
    let slowest = runs
        .iter()
        .map(|run| run.ops_per_sec)
        .fold(f64::MAX, f64::min);
    Row {
        workload,
        shape,
        ops_per_sec,
        p50_us: median(runs.iter().map(|run| micros(run.p50))),
        p99_us: median(runs.iter().map(|run| micros(run.p99))),
        spread_percent: (fastest - slowest) / ops_per_sec * 100.0,
    }
}

fn print_header() {
    println!(
        "{:<8} {:>11} {:>8} {:>14} {:>10} {:>10} {:>8} {:>6} {:>7}",
        "workload",
        "connections",
        "pipeline",
        "ops/s",
        "p50 us",
        "p99 us",
        "spread%",
        "cores",
        "keys"
    );
}

fn print_row(deployment: Deployment, row: &Row) {
    println!(
        "{:<8} {:>11} {:>8} {:>14.0} {:>10.1} {:>10.1} {:>8.2} {:>6} {:>7}",
        row.workload.name(),
        row.shape.connections,
        row.shape.pipeline_depth,
        row.ops_per_sec,
        row.p50_us,
        row.p99_us,
        row.spread_percent,
        deployment.cores,
        deployment.keys.name(),
    );
}

fn main() {
    let deployment = match Deployment::current() {
        Ok(deployment) => deployment,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let address = deployment.start();
    populate(address);

    print_header();
    for workload in WORKLOADS {
        for connections in CONNECTIONS {
            for pipeline_depth in PIPELINE_DEPTHS {
                let shape = Shape {
                    connections,
                    pipeline_depth,
                };
                let runs: Vec<Repetition> = (0..REPETITIONS)
                    .map(|repetition| {
                        run_repetition(address, deployment, workload, shape, repetition)
                    })
                    .collect();
                print_row(deployment, &summarize(workload, shape, &runs));
            }
        }
    }
}
