//! 确定性模拟：同一线程上的 N 个核各有一个 engine，连接经与读取任务共用的序列器
//! （`redis::Sequencer`）把流水线请求送进所在核的 engine，消息按生成的次序逐条投递，每条通道
//! 保持 FIFO。连接像读取任务一样在单元挂起时与自己取消之后立即轮询一次，此后只在被唤醒之后
//! 轮询；轮询本身也是生成的一步，期限、对端关闭与断开因此可以落在已经完成、还没轮询的单元上。
//! 扫描与拨快一个核的物理时钟也是生成的步骤，各核的物理时钟起点不同：排序键的大小与到达次序
//! 因此多样地交错。半数部署的 VLL 只有几个桶：不同的键常常落进同一个桶，准入因假冲突更保守。
//!
//! - `driver`：按生成的步骤驱动各核与连接，最后排空并检查回复与静止。每次与 engine 交互之后，
//!   各核的 VLL 不变量成立。
//! - `model`：独立的模型。engine 按执行的次序记下各 shard 上的事件，模型按这个次序在自己的
//!   存储上重放，结果由模型自己算出，回复的字节也由模型自己编码。
//! - `admission`：只凭事件检查准入：锁、两阶段加锁、含写的部分只执行一次、可串行化。

mod admission;
mod driver;
mod model;

use std::borrow::Cow;

use proptest::prelude::*;
use proptest::sample::Index;

use crate::engine::testing::{BUCKET_BITS, Cores};
use driver::Simulation;

const KEYS: usize = 6;
/// 列表命令只用 `driver::keys` 里的前几个键：阻塞弹出与追加常常落在同一个键上，取消与交接因此
/// 常常交错。
const LIST_KEYS: usize = 4;
/// 各核物理时钟起点的上限，单位微秒。
const SKEW: u64 = 256;
/// 一次拨快物理时钟的上限，单位微秒。
const TICK: u64 = 128;
/// 少桶部署的 VLL 至多有 `2^FEW_BUCKET_BITS` 个桶。
const FEW_BUCKET_BITS: u32 = 2;

/// 键的字节。
type Key = Vec<u8>;
/// 单元在模型里的编号，按提交次序。
type UnitId = usize;

/// 生成的命令。键是 `driver::keys` 里的下标；值与元素在请求发出时编号，各不相同。
#[derive(Debug, Clone)]
enum Command {
    Get(usize),
    Set(usize),
    Delete(Vec<usize>),
    GetMany(Vec<usize>),
    SetMany(Vec<usize>),
    PushBack { key: usize, elements: usize },
    PopFront(usize),
    PopFrontBlocking { key: usize, timeout: bool },
    Ping { message: bool },
}

/// 连接发出的一条请求：单独的命令，或者整条事务。
#[derive(Debug, Clone)]
enum Request {
    Command(Command),
    /// `MULTI`、排队的命令与 `EXEC` 一起发出。
    Transaction(Vec<Command>),
}

#[derive(Debug, Clone)]
enum Step {
    /// 请求追加进连接的输入；连接没有挂起的单元时随即处理。对端已经关闭写方向的连接不再发送：
    /// 读取任务还在等挂起的单元时什么也不做，否则同一个核上换一条新连接发出请求。
    Request { connection: Index, request: Request },
    /// 投递一条有消息的通道里最早的消息。
    Deliver { channel: Index },
    /// 一条被唤醒的连接轮询挂起的单元，完成时接着处理暂存的输入。
    Poll { woken: Index },
    /// 一个带期限、还没取消过的阻塞弹出到期。
    TimeOut { expiring: Index },
    /// 对端关闭写方向，仍然接收回复。
    HalfClose { connection: Index },
    /// 一条有挂起单元的连接断开，同一个核上随即换一条新连接。
    Disconnect { pending: Index },
    /// 一条被唤醒、还没轮询的连接断开：单元的结果已经定下、没有取走，或者远端的阻塞弹出刚成为
    /// 等待者。
    DisconnectWoken { woken: Index },
    /// 扫描一个核的 VLL：在需要扫描的核里选，没有这样的核时任选一个。
    Sweep { core: Index },
    /// 拨快一个核的物理时钟：物理时间领先这个核的逻辑时间时，它此后取的排序键随之变大。
    Tick { core: Index, micros: u64 },
}

/// 排空：此后不再有新的请求、期限与时钟的拨动。
#[derive(Debug, Clone)]
struct Drain {
    order: DrainOrder,
    /// 排空时扫描需要扫描的核。否则排空时从不扫描，只靠离开对队首的授予收敛。
    sweeping: bool,
}

#[derive(Debug, Clone)]
enum DrainOrder {
    /// 先投递到网络为空，再轮询：完成的单元在轮询之前还会收到迟到的消息。
    DeliverBeforePolling,
    /// 按生成的次序投递、轮询、断开与扫描。
    Scheduled(Vec<Step>),
}

/// 部署：核数、各核 VLL 的桶数、各核物理时钟的起点与每条连接所在的核。
#[derive(Debug, Clone)]
struct Deployment {
    cores: usize,
    /// 各核的 VLL 有 `2^bucket_bits` 个桶。
    bucket_bits: u32,
    /// 各核物理时钟的起点，单位微秒。
    skews: Vec<u64>,
    homes: Vec<usize>,
}

fn command() -> impl Strategy<Value = Command> {
    let key = || 0..KEYS;
    let keys = || prop::collection::vec(0..KEYS, 1..=3);
    let list = || 0..LIST_KEYS;
    prop_oneof![
        1 => key().prop_map(Command::Get),
        1 => key().prop_map(Command::Set),
        // 多键的命令常常跨 shard。
        2 => keys().prop_map(Command::Delete),
        2 => keys().prop_map(Command::GetMany),
        2 => keys().prop_map(Command::SetMany),
        // 每次追加的元素少：列表常常弹空，阻塞弹出因此常常入队等待者。
        3 => (list(), 1..=2usize).prop_map(|(key, elements)| Command::PushBack { key, elements }),
        1 => list().prop_map(Command::PopFront),
        // 阻塞弹出多数带期限：期限引起的取消与交接交错时，句柄还在等结果。
        4 => (list(), prop::bool::weighted(0.75))
            .prop_map(|(key, timeout)| Command::PopFrontBlocking { key, timeout }),
        1 => any::<bool>().prop_map(|message| Command::Ping { message }),
    ]
}

/// 只读的命令。
fn read() -> impl Strategy<Value = Command> {
    prop_oneof![
        (0..KEYS).prop_map(Command::Get),
        prop::collection::vec(0..KEYS, 1..=3).prop_map(Command::GetMany),
    ]
}

fn request() -> impl Strategy<Value = Request> {
    prop_oneof![
        // 单独的命令占多数：只有单独的阻塞弹出会等待，取消与交接的交错因此常见。
        8 => command().prop_map(Request::Command),
        2 => prop::collection::vec(command(), 1..=4).prop_map(Request::Transaction),
        // 只读的事务跨 shard 时在锁点定下结果。
        1 => prop::collection::vec(read(), 2..=3).prop_map(Request::Transaction),
        // 追加与另一个键上的读：跨 shard 时只读的部分在锁点离开，追加的部分在 `Proceed` 时执行，
        // 交接先于离开。
        2 => (0..LIST_KEYS, 1..=2usize, 0..KEYS).prop_map(|(list, elements, other)| {
            Request::Transaction(vec![
                Command::PushBack { key: list, elements },
                Command::Get(other),
            ])
        }),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    // 轮询远少于投递，断开多半选被唤醒、还没轮询的连接：迟到的消息与断开常常落在已经完成、还没
    // 取走结果的单元上。
    prop_oneof![
        12 => (any::<Index>(), request())
            .prop_map(|(connection, request)| Step::Request { connection, request }),
        12 => any::<Index>().prop_map(|channel| Step::Deliver { channel }),
        3 => any::<Index>().prop_map(|woken| Step::Poll { woken }),
        4 => any::<Index>().prop_map(|expiring| Step::TimeOut { expiring }),
        1 => any::<Index>().prop_map(|connection| Step::HalfClose { connection }),
        1 => any::<Index>().prop_map(|pending| Step::Disconnect { pending }),
        3 => any::<Index>().prop_map(|woken| Step::DisconnectWoken { woken }),
        2 => any::<Index>().prop_map(|core| Step::Sweep { core }),
        2 => (any::<Index>(), 1..=TICK).prop_map(|(core, micros)| Step::Tick { core, micros }),
    ]
}

fn drain() -> impl Strategy<Value = Drain> {
    let step = prop_oneof![
        6 => any::<Index>().prop_map(|channel| Step::Deliver { channel }),
        3 => any::<Index>().prop_map(|woken| Step::Poll { woken }),
        2 => any::<Index>().prop_map(|pending| Step::Disconnect { pending }),
        2 => any::<Index>().prop_map(|woken| Step::DisconnectWoken { woken }),
        2 => any::<Index>().prop_map(|core| Step::Sweep { core }),
    ];
    let order = prop_oneof![
        1 => Just(DrainOrder::DeliverBeforePolling),
        2 => prop::collection::vec(step, 0..=100).prop_map(DrainOrder::Scheduled),
    ];
    (order, prop::bool::weighted(0.75)).prop_map(|(order, sweeping)| Drain { order, sweeping })
}

fn deployment() -> impl Strategy<Value = Deployment> {
    // 半数部署的 VLL 只有几个桶：不同的键常常落进同一个桶，假冲突让单元排队、遭到拒绝与重新
    // 准入；其余部署取测试部署的桶数，假冲突几乎没有。
    let bucket_bits = prop_oneof![0..=FEW_BUCKET_BITS, Just(BUCKET_BITS)];
    (2..=4usize, bucket_bits).prop_flat_map(|(cores, bucket_bits)| {
        (
            prop::collection::vec(0..=SKEW, cores),
            prop::collection::vec(0..cores, 1..=8),
        )
            .prop_map(move |(skews, homes)| Deployment {
                cores,
                bucket_bits,
                skews,
                homes,
            })
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn simulated_cores_serialize_units_and_reply_like_a_replay_of_each_shard(
        deployment in deployment(),
        steps in prop::collection::vec(step(), 1..=200),
        drain in drain(),
    ) {
        let cores = Cores::with_bucket_bits(deployment.cores, deployment.bucket_bits);
        let mut simulation = Simulation::new(&cores, &deployment);
        for step in steps {
            simulation.step(step);
        }
        simulation.drain(drain);
        simulation.check();
    }
}

/// 字节串按 UTF-8 显示，用于断言消息。
fn show(bytes: &[u8]) -> Cow<'_, str> {
    String::from_utf8_lossy(bytes)
}
