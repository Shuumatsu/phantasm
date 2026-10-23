//! 确定性模拟：同一线程上的 N 个核各有一个 engine，连接把流水线请求经 `handle_request` 送进
//! 所在核的 engine，消息按生成的次序逐条投递，每条通道保持 FIFO。连接像读取任务一样在单元挂起
//! 时与自己取消之后立即轮询一次，此后只在被唤醒之后轮询；轮询本身也是生成的一步，期限、对端
//! 关闭与断开因此可以落在已经完成、还没轮询的单元上。期望的回复来自独立的模型：每个 shard 按
//! engine 实际执行的次序串行重放各部分，交接与取消也在它们生效的那一步重放；回复的字节由模型
//! 自己编码。

use std::collections::{HashMap, VecDeque};
use std::mem;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use proptest::prelude::*;
use proptest::sample::Index;

use crate::config::Limits;
use crate::engine::shard_of;
use crate::engine::testing::{Cores, Flag, MessageKind, Observed, UnitTag};
use crate::redis::wire::RequestAssembler;
use crate::redis::{Handled, Pending, Replies, ReplyDropped, Session, handle_request};

const KEYS: usize = 6;
/// 列表命令只用 [`keys`] 里的前几个键：阻塞弹出与追加常常落在同一个键上，取消与交接因此常常
/// 交错。
const LIST_KEYS: usize = 4;

/// 生成的命令。键是 [`keys`] 里的下标；值与元素在请求发出时编号，各不相同。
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

#[derive(Debug, Clone)]
enum Unit {
    Command(Command),
    /// `MULTI`、排队的命令与 `EXEC` 一起发出。
    Transaction(Vec<Command>),
}

#[derive(Debug, Clone)]
enum Step {
    /// 请求追加进连接的输入；连接没有挂起的单元时随即处理。对端已经关闭写方向的连接不再发送：
    /// 读取任务还在等挂起的单元时什么也不做，否则同一个核上换一条新连接发出请求。
    Request { connection: Index, unit: Unit },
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
}

/// 排空的次序：此后不再有新的请求与期限。
#[derive(Debug, Clone)]
enum Drain {
    /// 先投递到网络为空，再轮询：完成的单元在轮询之前还会收到迟到的消息。
    DeliverBeforePolling,
    /// 按生成的次序投递、轮询与断开。
    Scheduled(Vec<Step>),
}

fn command() -> impl Strategy<Value = Command> {
    let key = || 0..KEYS;
    let keys = || prop::collection::vec(0..KEYS, 1..=3);
    let list = || 0..LIST_KEYS;
    prop_oneof![
        1 => key().prop_map(Command::Get),
        1 => key().prop_map(Command::Set),
        1 => keys().prop_map(Command::Delete),
        1 => keys().prop_map(Command::GetMany),
        1 => keys().prop_map(Command::SetMany),
        3 => (list(), 1..=3usize).prop_map(|(key, elements)| Command::PushBack { key, elements }),
        1 => list().prop_map(Command::PopFront),
        // 阻塞弹出多数带期限：期限引起的取消与交接交错时，句柄还在等结果。
        3 => (list(), prop::bool::weighted(0.75))
            .prop_map(|(key, timeout)| Command::PopFrontBlocking { key, timeout }),
        1 => any::<bool>().prop_map(|message| Command::Ping { message }),
    ]
}

fn unit() -> impl Strategy<Value = Unit> {
    prop_oneof![
        4 => command().prop_map(Unit::Command),
        1 => prop::collection::vec(command(), 1..=4).prop_map(Unit::Transaction),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    // 轮询远少于投递，断开多半选被唤醒、还没轮询的连接：迟到的消息与断开常常落在已经完成、还没
    // 取走结果的单元上。
    prop_oneof![
        12 => (any::<Index>(), unit()).prop_map(|(connection, unit)| Step::Request { connection, unit }),
        12 => any::<Index>().prop_map(|channel| Step::Deliver { channel }),
        3 => any::<Index>().prop_map(|woken| Step::Poll { woken }),
        4 => any::<Index>().prop_map(|expiring| Step::TimeOut { expiring }),
        1 => any::<Index>().prop_map(|connection| Step::HalfClose { connection }),
        1 => any::<Index>().prop_map(|pending| Step::Disconnect { pending }),
        3 => any::<Index>().prop_map(|woken| Step::DisconnectWoken { woken }),
    ]
}

fn drain() -> impl Strategy<Value = Drain> {
    let step = prop_oneof![
        6 => any::<Index>().prop_map(|channel| Step::Deliver { channel }),
        3 => any::<Index>().prop_map(|woken| Step::Poll { woken }),
        2 => any::<Index>().prop_map(|pending| Step::Disconnect { pending }),
        2 => any::<Index>().prop_map(|woken| Step::DisconnectWoken { woken }),
    ];
    prop_oneof![
        1 => Just(Drain::DeliverBeforePolling),
        2 => prop::collection::vec(step, 0..=100).prop_map(Drain::Scheduled),
    ]
}

/// 核数与每条连接所在的核。
fn deployment() -> impl Strategy<Value = (usize, Vec<usize>)> {
    (2..=4usize).prop_flat_map(|cores| (Just(cores), prop::collection::vec(0..cores, 1..=8)))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn simulated_cores_reply_like_a_serial_replay_of_each_shard(
        (cores, homes) in deployment(),
        steps in prop::collection::vec(step(), 1..=200),
        drain in drain(),
    ) {
        let cores = Cores::new(cores);
        let mut simulation = Simulation::new(&cores, &homes);
        for step in steps {
            simulation.step(step);
        }
        simulation.drain(drain);
        simulation.check();
    }
}

type Key = Vec<u8>;

/// 两个共用 hash tag 的键落在同一个 shard 上，其余的键依次落在各个 shard 上：单元常常跨
/// shard，也常常在同一个 shard 上相撞。
fn keys(cores: &Cores) -> Vec<Key> {
    let mut keys = vec![b"{tag}:a".to_vec(), b"{tag}:b".to_vec()];
    keys.extend((0..KEYS - 2).map(|index| {
        cores
            .key_on(index % cores.count(), &format!("key:{index}"))
            .into_bytes()
    }));
    keys
}

/// 发出的命令：键与值都已定下。
#[derive(Debug, Clone)]
enum Planned {
    Get(Key),
    Set(Key, Vec<u8>),
    Delete(Vec<Key>),
    GetMany(Vec<Key>),
    SetMany(Vec<(Key, Vec<u8>)>),
    PushBack(Key, Vec<Vec<u8>>),
    PopFront(Key),
    PopFrontBlocking { key: Key, timeout: bool },
    Ping(Option<Vec<u8>>),
}

impl Planned {
    fn arguments(&self) -> Vec<Vec<u8>> {
        let named = |name: &str, rest: &[Vec<u8>]| {
            std::iter::once(name.as_bytes().to_vec())
                .chain(rest.iter().cloned())
                .collect()
        };
        match self {
            Self::Get(key) => named("GET", std::slice::from_ref(key)),
            Self::Set(key, value) => named("SET", &[key.clone(), value.clone()]),
            Self::Delete(keys) => named("DEL", keys),
            Self::GetMany(keys) => named("MGET", keys),
            Self::SetMany(pairs) => {
                let flat: Vec<_> = pairs
                    .iter()
                    .flat_map(|(key, value)| [key.clone(), value.clone()])
                    .collect();
                named("MSET", &flat)
            }
            Self::PushBack(key, elements) => {
                named("RPUSH", &[vec![key.clone()], elements.clone()].concat())
            }
            Self::PopFront(key) => named("LPOP", std::slice::from_ref(key)),
            Self::PopFrontBlocking { key, timeout } => {
                let timeout = if *timeout {
                    b"1".to_vec()
                } else {
                    b"0".to_vec()
                };
                named("BLPOP", &[key.clone(), timeout])
            }
            Self::Ping(message) => named("PING", message.as_slice()),
        }
    }

    /// 命令在单元上的操作，按调用顺序；单独的 `BLPOP` 是它唯一的弹出。
    fn operations(&self) -> Vec<Operation> {
        match self {
            Self::Get(key) => vec![Operation::Get(key.clone())],
            Self::Set(key, value) => vec![Operation::Set(key.clone(), value.clone())],
            Self::Delete(keys) => keys.iter().cloned().map(Operation::Delete).collect(),
            Self::GetMany(keys) => keys.iter().cloned().map(Operation::Get).collect(),
            Self::SetMany(pairs) => pairs
                .iter()
                .map(|(key, value)| Operation::Set(key.clone(), value.clone()))
                .collect(),
            Self::PushBack(key, elements) => {
                vec![Operation::PushBack(key.clone(), elements.clone())]
            }
            Self::PopFront(key) | Self::PopFrontBlocking { key, .. } => {
                vec![Operation::PopFront(key.clone())]
            }
            Self::Ping(_) => Vec::new(),
        }
    }

    fn shape(&self) -> Shape {
        match self {
            Self::Get(_) => Shape::Get,
            Self::Set(..) => Shape::Set,
            Self::Delete(keys) => Shape::Delete(keys.len()),
            Self::GetMany(keys) => Shape::GetMany(keys.len()),
            Self::SetMany(pairs) => Shape::SetMany(pairs.len()),
            Self::PushBack(..) => Shape::PushBack,
            Self::PopFront(_) => Shape::PopFront,
            Self::PopFrontBlocking { key, .. } => Shape::PopFrontBlocking(key.clone()),
            Self::Ping(message) => Shape::Ping(message.clone()),
        }
    }
}

fn encode_request(wire: &mut Vec<u8>, arguments: &[Vec<u8>]) {
    wire.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for argument in arguments {
        wire.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(b"\r\n");
    }
}

#[derive(Debug, Clone)]
enum Operation {
    Get(Key),
    Set(Key, Vec<u8>),
    Delete(Key),
    PushBack(Key, Vec<Vec<u8>>),
    PopFront(Key),
}

impl Operation {
    fn key(&self) -> &[u8] {
        match self {
            Self::Get(key)
            | Self::Set(key, _)
            | Self::Delete(key)
            | Self::PushBack(key, _)
            | Self::PopFront(key) => key,
        }
    }
}

#[derive(Debug, Clone)]
enum Outcome {
    Got(Option<Vec<u8>>),
    Stored,
    Deleted(bool),
    Pushed(usize),
    Popped(Option<Vec<u8>>),
    WrongType,
}

enum Value {
    ByteString(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

type UnitId = usize;

/// 一个 shard 的模型：键值与每个键上按入队先后排列的等待者。
#[derive(Default)]
struct ShardModel {
    store: HashMap<Key, Value>,
    waiters: HashMap<Key, VecDeque<UnitId>>,
}

impl ShardModel {
    /// 新建的列表记进 `created`，这个部分执行完毕时交接。
    fn execute(&mut self, operation: &Operation, created: &mut Vec<Key>) -> Outcome {
        match operation {
            Operation::Get(key) => match self.store.get(key) {
                None => Outcome::Got(None),
                Some(Value::ByteString(value)) => Outcome::Got(Some(value.clone())),
                Some(Value::List(_)) => Outcome::WrongType,
            },
            Operation::Set(key, value) => {
                self.store
                    .insert(key.clone(), Value::ByteString(value.clone()));
                Outcome::Stored
            }
            Operation::Delete(key) => Outcome::Deleted(self.store.remove(key).is_some()),
            Operation::PushBack(key, elements) => match self.store.get_mut(key) {
                Some(Value::ByteString(_)) => Outcome::WrongType,
                Some(Value::List(list)) => {
                    list.extend(elements.iter().cloned());
                    Outcome::Pushed(list.len())
                }
                None => {
                    created.push(key.clone());
                    self.store
                        .insert(key.clone(), Value::List(elements.iter().cloned().collect()));
                    Outcome::Pushed(elements.len())
                }
            },
            Operation::PopFront(key) => self.pop(key),
        }
    }

    fn pop(&mut self, key: &[u8]) -> Outcome {
        match self.store.get_mut(key) {
            None => Outcome::Popped(None),
            Some(Value::ByteString(_)) => Outcome::WrongType,
            Some(Value::List(list)) => {
                let element = list.pop_front();
                if list.is_empty() {
                    self.store.remove(key);
                }
                Outcome::Popped(element)
            }
        }
    }

    /// 一个部分新建的列表按新建的次序交接给等待者，队首先得；键不再是列表或者弹空时停下。
    fn hand_off(&mut self, created: Vec<Key>) -> Vec<(UnitId, Vec<u8>)> {
        let mut handoffs = Vec::new();
        for key in created {
            while let Some(&waiter) = self.waiters.get(&key).and_then(VecDeque::front) {
                let Outcome::Popped(Some(element)) = self.pop(&key) else {
                    break;
                };
                self.dequeue(&key, waiter);
                handoffs.push((waiter, element));
            }
        }
        handoffs
    }

    /// 阻塞弹出：有元素时弹出，键不是列表时报错，否则入队等待者，结果留到交接或取消。
    fn pop_or_wait(&mut self, key: &[u8], unit: UnitId) -> Option<Outcome> {
        match self.pop(key) {
            Outcome::Popped(None) => {
                self.waiters
                    .entry(key.to_vec())
                    .or_default()
                    .push_back(unit);
                None
            }
            outcome => Some(outcome),
        }
    }

    /// 把还在等的等待者移出队列；交接已经结束了它时返回 `false`。
    fn dequeue(&mut self, key: &[u8], unit: UnitId) -> bool {
        let Some(queue) = self.waiters.get_mut(key) else {
            return false;
        };
        let Some(position) = queue.iter().position(|&waiter| waiter == unit) else {
            return false;
        };
        queue.remove(position);
        if queue.is_empty() {
            self.waiters.remove(key);
        }
        true
    }
}

/// 回复除结果之外还需要的内容。
enum Shape {
    Get,
    Set,
    Delete(usize),
    GetMany(usize),
    SetMany(usize),
    PushBack,
    PopFront,
    PopFrontBlocking(Key),
    Ping(Option<Vec<u8>>),
}

enum UnitReply {
    Command(Shape),
    Transaction(Vec<Shape>),
}

struct UnitModel {
    reply: UnitReply,
    operations: Vec<Operation>,
    /// 各操作的结果，在部分执行、交接或取消生效的那一步定下。
    outcomes: Vec<Option<Outcome>>,
    /// 阻塞弹出第一次取消的缘由是对端关闭写方向：取消先生效时回复丢弃。
    peer_closed_first: bool,
}

/// 提交时按路由记下的远端部分与阻塞弹出，等着对应通道上的 `Execute` 或 `PopOrWait`。
enum ExpectedRequest {
    Execute { unit: UnitId, positions: Vec<usize> },
    PopOrWait(UnitId),
}

struct Model {
    cores: usize,
    shards: Vec<ShardModel>,
    units: Vec<UnitModel>,
    /// 每条（协调者，shard）通道上还没投递的 `Execute` 与 `PopOrWait`，按发出的次序。
    requests: HashMap<(usize, usize), VecDeque<ExpectedRequest>>,
    /// 投递过的请求带着的单元地址。
    tags: HashMap<UnitTag, UnitId>,
}

impl Model {
    fn new(cores: usize) -> Self {
        Self {
            cores,
            shards: (0..cores).map(|_| ShardModel::default()).collect(),
            units: Vec::new(),
            requests: HashMap::new(),
            tags: HashMap::new(),
        }
    }

    fn shard_of(&self, key: &[u8]) -> usize {
        shard_of(key, self.cores).index()
    }

    /// 单元在 `home` 号核上提交：本核的部分当场执行，远端的部分记作对应通道上还没投递的
    /// `Execute`；键在远端的阻塞弹出记作还没投递的 `PopOrWait`。
    fn submit(&mut self, home: usize, commands: &[Planned], transaction: bool) -> UnitId {
        let unit = self.units.len();
        let operations: Vec<Operation> = commands.iter().flat_map(Planned::operations).collect();
        let reply = if transaction {
            UnitReply::Transaction(commands.iter().map(Planned::shape).collect())
        } else {
            UnitReply::Command(commands[0].shape())
        };
        self.units.push(UnitModel {
            reply,
            outcomes: vec![None; operations.len()],
            operations,
            peer_closed_first: false,
        });

        if let ([Planned::PopFrontBlocking { key, .. }], false) = (commands, transaction) {
            let shard = self.shard_of(key);
            if shard == home {
                self.pop_or_wait(shard, unit);
            } else {
                self.expect_request(home, shard, ExpectedRequest::PopOrWait(unit));
            }
            return unit;
        }

        let mut parts: Vec<(usize, Vec<usize>)> = Vec::new();
        for (position, operation) in self.units[unit].operations.iter().enumerate() {
            let shard = self.shard_of(operation.key());
            match parts.iter_mut().find(|(known, _)| *known == shard) {
                Some((_, part)) => part.push(position),
                None => parts.push((shard, vec![position])),
            }
        }
        for (shard, positions) in parts {
            if shard == home {
                self.run_part(shard, unit, &positions);
            } else {
                self.expect_request(home, shard, ExpectedRequest::Execute { unit, positions });
            }
        }
        unit
    }

    fn expect_request(&mut self, from: usize, to: usize, expected: ExpectedRequest) {
        self.requests
            .entry((from, to))
            .or_default()
            .push_back(expected);
    }

    /// 单元在 `shard` 上的部分：逐个执行，再把新建的列表交接给等待者。
    fn run_part(&mut self, shard: usize, unit: UnitId, positions: &[usize]) {
        let mut created = Vec::new();
        for &position in positions {
            let outcome =
                self.shards[shard].execute(&self.units[unit].operations[position], &mut created);
            self.units[unit].outcomes[position] = Some(outcome);
        }
        for (waiter, element) in self.shards[shard].hand_off(created) {
            self.settle_blocking_pop(waiter, Outcome::Popped(Some(element)));
        }
    }

    fn pop_or_wait(&mut self, shard: usize, unit: UnitId) {
        let key = self.units[unit].operations[0].key().to_vec();
        if let Some(outcome) = self.shards[shard].pop_or_wait(&key, unit) {
            self.settle_blocking_pop(unit, outcome);
        }
    }

    /// 取消在 `shard` 上生效：等待者还在等时结果为空。
    fn cancel(&mut self, shard: usize, unit: UnitId) {
        let key = self.units[unit].operations[0].key().to_vec();
        if self.shards[shard].dequeue(&key, unit) {
            self.settle_blocking_pop(unit, Outcome::Popped(None));
        }
    }

    /// 阻塞弹出的取消从 `home` 号核发出：键在本核时当场生效，在远端时等 `Cancel` 投递到所属的
    /// shard 才生效。
    fn cancel_from(&mut self, home: usize, unit: UnitId) {
        let shard = self.shard_of(self.units[unit].operations[0].key());
        if shard == home {
            self.cancel(shard, unit);
        }
    }

    fn settle_blocking_pop(&mut self, unit: UnitId, outcome: Outcome) {
        let slot = &mut self.units[unit].outcomes[0];
        assert!(slot.is_none(), "阻塞弹出恰好有一个结果");
        *slot = Some(outcome);
    }

    /// 单独发出的 `BLPOP`：事务里的按立即语义执行，不阻塞。
    fn is_blocking_pop(&self, unit: UnitId) -> bool {
        matches!(
            self.units[unit].reply,
            UnitReply::Command(Shape::PopFrontBlocking(_))
        )
    }

    /// 阻塞弹出第一次取消的缘由是对端关闭写方向。
    fn record_peer_close(&mut self, unit: UnitId) {
        self.units[unit].peer_closed_first = true;
    }

    /// 在模型上重放投递的消息：`Execute`、`PopOrWait` 与 `Cancel` 改变模型，`Cancelled` 与
    /// `HandedOff` 对照模型定下的结果。
    fn deliver(&mut self, from: usize, to: usize, observed: Observed) {
        match observed.kind {
            MessageKind::Execute | MessageKind::PopOrWait => {
                let expected = self
                    .requests
                    .get_mut(&(from, to))
                    .and_then(VecDeque::pop_front)
                    .expect("每条请求对应提交时按路由记下的一个部分或阻塞弹出");
                match (observed.kind, expected) {
                    (MessageKind::Execute, ExpectedRequest::Execute { unit, positions }) => {
                        self.learn(observed.unit, unit);
                        self.run_part(to, unit, &positions);
                    }
                    (MessageKind::PopOrWait, ExpectedRequest::PopOrWait(unit)) => {
                        self.learn(observed.unit, unit);
                        self.pop_or_wait(to, unit);
                    }
                    _ => panic!("请求的种类与提交时记下的不符"),
                }
            }
            MessageKind::Cancel => {
                let unit = self.tags[&observed.unit];
                self.cancel(to, unit);
                assert!(
                    self.units[unit].outcomes[0].is_some(),
                    "取消落空只因交接已经结束了等待者"
                );
            }
            MessageKind::Cancelled => {
                assert!(
                    matches!(
                        self.blocking_outcome(observed.unit),
                        Some(Outcome::Popped(None))
                    ),
                    "取消在模型里也已生效"
                );
            }
            MessageKind::HandedOff => {
                assert!(
                    matches!(
                        self.blocking_outcome(observed.unit),
                        Some(Outcome::Popped(Some(_)))
                    ),
                    "交接在模型里也已把元素交给这个等待者"
                );
            }
            MessageKind::Executed | MessageKind::Pop => {}
        }
    }

    fn learn(&mut self, tag: UnitTag, unit: UnitId) {
        let known = *self.tags.entry(tag).or_insert(unit);
        assert_eq!(
            known, unit,
            "一个单元的各部分带着同一个单元地址，单元之间互不相同"
        );
    }

    fn blocking_outcome(&self, tag: UnitTag) -> Option<&Outcome> {
        self.units[self.tags[&tag]].outcomes[0].as_ref()
    }

    fn reply(&self, unit: UnitId) -> Vec<u8> {
        let model = &self.units[unit];
        if model.peer_closed_first && matches!(model.outcomes[0], Some(Outcome::Popped(None))) {
            return Vec::new();
        }
        let mut outcomes = model
            .outcomes
            .iter()
            .map(|outcome| outcome.as_ref().expect("回复之前单元的每个操作都已执行"));
        let mut wire = Vec::new();
        match &model.reply {
            UnitReply::Command(shape) => shape.encode(&mut outcomes, &mut wire),
            UnitReply::Transaction(shapes) => {
                array(&mut wire, shapes.len());
                for shape in shapes {
                    shape.encode(&mut outcomes, &mut wire);
                }
            }
        }
        assert!(outcomes.next().is_none(), "形状与操作一一对应");
        wire
    }
}

impl Shape {
    fn encode<'o>(&self, outcomes: &mut impl Iterator<Item = &'o Outcome>, wire: &mut Vec<u8>) {
        let mut next = || outcomes.next().expect("形状与操作一一对应");
        match self {
            Self::Get => match next() {
                Outcome::Got(Some(value)) => bulk(wire, value),
                Outcome::Got(None) => null(wire),
                Outcome::WrongType => wrong_type(wire),
                other => unexpected(other),
            },
            Self::Set => {
                stored(next());
                simple(wire, "OK");
            }
            Self::Delete(count) => {
                let deleted = (0..*count)
                    .filter(|_| match next() {
                        Outcome::Deleted(deleted) => *deleted,
                        other => unexpected(other),
                    })
                    .count();
                integer(wire, deleted);
            }
            Self::GetMany(count) => {
                array(wire, *count);
                for _ in 0..*count {
                    match next() {
                        Outcome::Got(Some(value)) => bulk(wire, value),
                        Outcome::Got(None) | Outcome::WrongType => null(wire),
                        other => unexpected(other),
                    }
                }
            }
            Self::SetMany(count) => {
                for _ in 0..*count {
                    stored(next());
                }
                simple(wire, "OK");
            }
            Self::PushBack => match next() {
                Outcome::Pushed(length) => integer(wire, *length),
                Outcome::WrongType => wrong_type(wire),
                other => unexpected(other),
            },
            Self::PopFront => match next() {
                Outcome::Popped(Some(element)) => bulk(wire, element),
                Outcome::Popped(None) => null(wire),
                Outcome::WrongType => wrong_type(wire),
                other => unexpected(other),
            },
            Self::PopFrontBlocking(key) => match next() {
                Outcome::Popped(Some(element)) => {
                    array(wire, 2);
                    bulk(wire, key);
                    bulk(wire, element);
                }
                Outcome::Popped(None) => null(wire),
                Outcome::WrongType => wrong_type(wire),
                other => unexpected(other),
            },
            Self::Ping(None) => simple(wire, "PONG"),
            Self::Ping(Some(message)) => bulk(wire, message),
        }
    }
}

fn stored(outcome: &Outcome) {
    if !matches!(outcome, Outcome::Stored) {
        unexpected(outcome);
    }
}

#[track_caller]
fn unexpected(outcome: &Outcome) -> ! {
    panic!("结果 {outcome:?} 与回复的形状不符")
}

fn simple(wire: &mut Vec<u8>, text: &str) {
    wire.extend_from_slice(format!("+{text}\r\n").as_bytes());
}

fn bulk(wire: &mut Vec<u8>, bytes: &[u8]) {
    wire.extend_from_slice(format!("${}\r\n", bytes.len()).as_bytes());
    wire.extend_from_slice(bytes);
    wire.extend_from_slice(b"\r\n");
}

fn null(wire: &mut Vec<u8>) {
    wire.extend_from_slice(b"_\r\n");
}

fn integer(wire: &mut Vec<u8>, value: usize) {
    wire.extend_from_slice(format!(":{value}\r\n").as_bytes());
}

fn array(wire: &mut Vec<u8>, length: usize) {
    wire.extend_from_slice(format!("*{length}\r\n").as_bytes());
}

fn wrong_type(wire: &mut Vec<u8>) {
    wire.extend_from_slice(
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    );
}

/// 输入里的一帧在模型里的样子。
enum Frame {
    /// `MULTI` 与排队的命令：回复与 engine 无关。
    Fixed(&'static [u8]),
    /// 单独执行的命令，或者 `EXEC`。
    Unit {
        commands: Vec<Planned>,
        transaction: bool,
    },
}

enum Expected {
    Fixed(&'static [u8]),
    Unit(UnitId),
}

struct Connection<'e> {
    core: usize,
    live: Live<'e>,
}

/// 一条连接的会话、输入与回复。连接结束时收到的回复连同期望的回复留到最后检查，其余随之丢弃。
struct Live<'e> {
    /// 挂起的单元唤醒句柄时置位：结果定下，或者远端的阻塞弹出成为等待者。每条连接各有一个：
    /// 断开的连接收到的唤醒落不到新连接上。
    flag: Arc<Flag>,
    waker: Waker,
    session: Session,
    assembler: RequestAssembler,
    output: Replies,
    pending: Option<Pending<'e>>,
    /// 挂起的阻塞弹出已经取消过：期限到达，或者对端关闭了写方向。
    cancelled: bool,
    /// 对端已经关闭写方向：此后不再有新的请求。
    peer_closed: bool,
    /// 输入里还没处理的帧，依次对应。
    frames: VecDeque<Frame>,
    /// 处理过的帧的期望回复，按处理次序。
    expected: Vec<Expected>,
    /// 最近处理的单元：挂起的单元总是它。
    last: Option<UnitId>,
}

impl Live<'_> {
    fn new(client_id: u64) -> Self {
        let limits = Limits::default();
        let flag = Arc::new(Flag::default());
        Self {
            waker: Waker::from(Arc::clone(&flag)),
            flag,
            session: Session::new(client_id, limits.transaction_queue),
            assembler: RequestAssembler::new(limits.per_connection_unprocessed_input_limit),
            output: Replies::default(),
            pending: None,
            cancelled: false,
            peer_closed: false,
            frames: VecDeque::new(),
            expected: Vec::new(),
            last: None,
        }
    }

    /// 挂起的是带期限、还没取消过的阻塞弹出。
    fn is_expiring(&self) -> bool {
        !self.cancelled
            && self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.deadline().is_some())
    }

    /// 读取任务结束：暂存的请求不再处理，也就没有回复。
    fn stop_reading(&mut self) {
        self.frames.clear();
        self.assembler =
            RequestAssembler::new(Limits::default().per_connection_unprocessed_input_limit);
    }
}

/// 已经结束的连接收到的回复与期望的回复，留到最后检查。
struct Ended {
    index: usize,
    output: Vec<u8>,
    expected: Vec<Expected>,
}

/// 一次轮询看到的挂起单元。
enum Polled {
    Pending,
    Replied,
    /// 对端关闭写方向引起的取消先生效：回复丢弃，读取任务随之结束。
    ReplyDropped,
}

struct Simulation<'e> {
    cores: &'e Cores,
    keys: Vec<Key>,
    connections: Vec<Connection<'e>>,
    ended: Vec<Ended>,
    model: Model,
    next_value: usize,
    next_client: u64,
}

impl<'e> Simulation<'e> {
    fn new(cores: &'e Cores, homes: &[usize]) -> Self {
        let mut simulation = Self {
            cores,
            keys: keys(cores),
            connections: Vec::new(),
            ended: Vec::new(),
            model: Model::new(cores.count()),
            next_value: 0,
            next_client: 0,
        };
        for &core in homes {
            let live = Live::new(simulation.client_id());
            simulation.connections.push(Connection { core, live });
        }
        simulation
    }

    fn client_id(&mut self) -> u64 {
        self.next_client += 1;
        self.next_client
    }

    fn value(&mut self) -> Vec<u8> {
        self.next_value += 1;
        format!("v{}", self.next_value).into_bytes()
    }

    fn step(&mut self, step: Step) {
        let connections = self.connections.len();
        match step {
            Step::Request { connection, unit } => {
                self.request(connection.index(connections), &unit)
            }
            Step::Deliver { channel } => {
                self.deliver(Some(channel));
            }
            Step::Poll { woken } => {
                if let Some(index) = self.choose(woken, |live| live.flag.is_set()) {
                    self.connections[index].live.flag.take();
                    self.resume(index);
                }
            }
            Step::TimeOut { expiring } => {
                if let Some(index) = self.choose(expiring, Live::is_expiring) {
                    self.expire(index);
                }
            }
            Step::HalfClose { connection } => self.half_close(connection.index(connections)),
            Step::Disconnect { pending } => {
                if let Some(index) = self.choose(pending, |live| live.pending.is_some()) {
                    self.disconnect(index);
                }
            }
            Step::DisconnectWoken { woken } => {
                if let Some(index) = self.choose(woken, |live| live.flag.is_set()) {
                    self.disconnect(index);
                }
            }
        }
    }

    /// 满足 `eligible` 的连接里按 `choice` 选一条；没有这样的连接时返回 `None`。
    fn choose(&self, choice: Index, eligible: impl Fn(&Live<'e>) -> bool) -> Option<usize> {
        let candidates: Vec<usize> = (0..self.connections.len())
            .filter(|&index| eligible(&self.connections[index].live))
            .collect();
        (!candidates.is_empty()).then(|| *choice.get(&candidates))
    }

    fn plan(&mut self, command: &Command) -> Planned {
        match command {
            Command::Get(key) => Planned::Get(self.keys[*key].clone()),
            Command::Set(key) => Planned::Set(self.keys[*key].clone(), self.value()),
            Command::Delete(keys) => {
                Planned::Delete(keys.iter().map(|&key| self.keys[key].clone()).collect())
            }
            Command::GetMany(keys) => {
                Planned::GetMany(keys.iter().map(|&key| self.keys[key].clone()).collect())
            }
            Command::SetMany(keys) => Planned::SetMany(
                keys.iter()
                    .map(|&key| (self.keys[key].clone(), self.value()))
                    .collect(),
            ),
            Command::PushBack { key, elements } => Planned::PushBack(
                self.keys[*key].clone(),
                (0..*elements).map(|_| self.value()).collect(),
            ),
            Command::PopFront(key) => Planned::PopFront(self.keys[*key].clone()),
            Command::PopFrontBlocking { key, timeout } => Planned::PopFrontBlocking {
                key: self.keys[*key].clone(),
                timeout: *timeout,
            },
            Command::Ping { message } => Planned::Ping(message.then(|| b"hello".to_vec())),
        }
    }

    fn request(&mut self, index: usize, unit: &Unit) {
        let live = &self.connections[index].live;
        if live.peer_closed {
            if live.pending.is_some() {
                return;
            }
            self.reopen(index);
        }
        let (commands, transaction) = match unit {
            Unit::Command(command) => (vec![self.plan(command)], false),
            Unit::Transaction(commands) => (
                commands.iter().map(|command| self.plan(command)).collect(),
                true,
            ),
        };
        let live = &mut self.connections[index].live;
        let mut wire = Vec::new();
        if transaction {
            encode_request(&mut wire, &[b"MULTI".to_vec()]);
            live.frames.push_back(Frame::Fixed(b"+OK\r\n"));
            for command in &commands {
                encode_request(&mut wire, &command.arguments());
                live.frames.push_back(Frame::Fixed(b"+QUEUED\r\n"));
            }
            encode_request(&mut wire, &[b"EXEC".to_vec()]);
        } else {
            encode_request(&mut wire, &commands[0].arguments());
        }
        live.frames.push_back(Frame::Unit {
            commands,
            transaction,
        });
        if live.pending.is_some() {
            live.assembler.stash(&wire).expect("输入不超过上限");
        } else {
            self.feed(index, &wire);
        }
    }

    /// 连接结束，同一个核上换一条新连接。结束的连接收到的回复留到最后检查；挂起的单元随之
    /// 析构，回复放弃，不在期望的回复之列。
    fn reopen(&mut self, index: usize) {
        let client_id = self.client_id();
        let mut ended = mem::replace(&mut self.connections[index].live, Live::new(client_id));
        if ended.pending.take().is_some() {
            let abandoned = ended.expected.pop();
            assert!(
                matches!(abandoned, Some(Expected::Unit(unit)) if ended.last == Some(unit)),
                "挂起的单元是最近处理的单元"
            );
        }
        self.ended.push(Ended {
            index,
            output: ended.output.take(),
            expected: ended.expected,
        });
    }

    /// 像读取任务一样处理输入里的帧，直到有单元挂起或者输入用完。
    fn feed(&mut self, index: usize, input: &[u8]) {
        let mut input = input;
        loop {
            let Connection { core, live } = &mut self.connections[index];
            let core = *core;
            let engine = self.cores.engine(core);
            let Live {
                session,
                assembler,
                output,
                frames,
                expected,
                last,
                ..
            } = live;
            let model = &mut self.model;
            let flow = assembler
                .feed(input, |frame| {
                    let handled = handle_request(&frame, session, engine, &*output);
                    match frames
                        .pop_front()
                        .expect("输入里的帧与模型记下的帧一一对应")
                    {
                        Frame::Fixed(reply) => expected.push(Expected::Fixed(reply)),
                        Frame::Unit {
                            commands,
                            transaction,
                        } => {
                            let unit = model.submit(core, &commands, transaction);
                            expected.push(Expected::Unit(unit));
                            *last = Some(unit);
                        }
                    }
                    match handled {
                        Handled::Replied => ControlFlow::Continue(()),
                        Handled::Pending(pending) => ControlFlow::Break(pending),
                    }
                })
                .expect("生成的请求都合法");
            let ControlFlow::Break(pending) = flow else {
                return;
            };
            live.pending = Some(pending);
            live.cancelled = false;
            // 对端已经关闭写方向时，读取任务开始等待之前单元就不再等别的连接。
            if live.peer_closed {
                self.cancel_for_peer_close(index);
            }
            if !matches!(self.poll(index), Polled::Replied) {
                return;
            }
            input = &[];
        }
    }

    /// 轮询挂起的单元：完成时回复已经写入，回复丢弃时读取任务随之结束。
    fn poll(&mut self, index: usize) -> Polled {
        let live = &mut self.connections[index].live;
        let Some(pending) = &mut live.pending else {
            return Polled::Pending;
        };
        let Poll::Ready(completed) =
            pending.poll_reply(&mut Context::from_waker(&live.waker), &live.output)
        else {
            return Polled::Pending;
        };
        live.pending = None;
        match completed {
            Ok(()) => Polled::Replied,
            Err(ReplyDropped) => {
                assert!(live.peer_closed, "只有对端关闭写方向之后回复才会丢弃");
                live.stop_reading();
                Polled::ReplyDropped
            }
        }
    }

    /// 读取任务被唤醒才会轮询：单元完成时唤醒必须已经发出，否则读取任务等不到这次轮询。
    fn poll_awake(&mut self, index: usize) -> Polled {
        let woken = self.connections[index].live.flag.take();
        let polled = self.poll(index);
        assert!(
            matches!(polled, Polled::Pending) || woken,
            "连接 {index} 的单元已经完成却没有唤醒"
        );
        polled
    }

    /// 单元完成之后接着处理暂存的输入。
    fn resume(&mut self, index: usize) {
        if matches!(self.poll(index), Polled::Replied) {
            self.feed(index, &[]);
        }
    }

    /// 取消让单元完成时同样要唤醒读取任务：唤醒必须已经发出，完成之后接着处理暂存的输入。
    fn resume_awake(&mut self, index: usize) {
        if matches!(self.poll_awake(index), Polled::Replied) {
            self.feed(index, &[]);
        }
    }

    /// 轮询被唤醒的连接，直到没有连接被唤醒。
    fn poll_woken(&mut self) {
        loop {
            let woken: Vec<usize> = (0..self.connections.len())
                .filter(|&index| self.connections[index].live.flag.take())
                .collect();
            if woken.is_empty() {
                return;
            }
            for index in woken {
                self.resume(index);
            }
        }
    }

    /// 投递一条消息，再在模型上重放它：`channel` 选出有消息的通道，缺省时取第一条。
    /// 网络为空时返回 `false`。
    fn deliver(&mut self, channel: Option<Index>) -> bool {
        let busy = self.cores.network().busy_channels();
        if busy.is_empty() {
            return false;
        }
        let (from, to) = busy[channel.map_or(0, |channel| channel.index(busy.len()))];
        let observed = self
            .cores
            .deliver(from.index(), to.index())
            .expect("通道里有消息");
        self.model.deliver(from.index(), to.index(), observed);
        true
    }

    /// 连接挂起的单元是单独的阻塞弹出时，它在模型里的编号。
    fn pending_blocking_pop(&self, index: usize) -> Option<UnitId> {
        let live = &self.connections[index].live;
        live.pending.as_ref()?;
        let unit = live.last.expect("挂起的单元是最近处理的单元");
        self.model.is_blocking_pop(unit).then_some(unit)
    }

    /// 期限到达：读取任务在同一次轮询里先看单元有没有完成，没有完成才取消等待并随即再轮询。
    fn expire(&mut self, index: usize) {
        match self.poll_awake(index) {
            Polled::Replied => {
                self.feed(index, &[]);
                return;
            }
            Polled::ReplyDropped => return,
            Polled::Pending => {}
        }
        let unit = self
            .pending_blocking_pop(index)
            .expect("取消的是挂起的阻塞弹出");
        self.model.cancel_from(self.connections[index].core, unit);
        let live = &mut self.connections[index].live;
        live.pending
            .as_mut()
            .expect("取消的是挂起的阻塞弹出")
            .expire();
        live.cancelled = true;
        self.resume_awake(index);
    }

    /// 对端关闭写方向：读取任务在同一次轮询里先看单元有没有完成，没有完成时单元不再等别的
    /// 连接，随即再轮询。
    fn half_close(&mut self, index: usize) {
        let live = &mut self.connections[index].live;
        if live.peer_closed {
            return;
        }
        live.peer_closed = true;
        if live.pending.is_none() {
            return;
        }
        match self.poll_awake(index) {
            Polled::Replied => self.feed(index, &[]),
            Polled::ReplyDropped => unreachable!("对端关闭写方向之前回复不会丢弃"),
            Polled::Pending => {
                self.cancel_for_peer_close(index);
                self.resume_awake(index);
            }
        }
    }

    /// 对端关闭了写方向，挂起的单元不再等别的连接：还没取消过的阻塞弹出随之取消。
    fn cancel_for_peer_close(&mut self, index: usize) {
        if !self.connections[index].live.cancelled
            && let Some(unit) = self.pending_blocking_pop(index)
        {
            self.model.cancel_from(self.connections[index].core, unit);
            self.model.record_peer_close(unit);
            self.connections[index].live.cancelled = true;
        }
        self.connections[index]
            .live
            .pending
            .as_mut()
            .expect("不再等别的连接的是挂起的单元")
            .cancel_for_peer_close();
    }

    /// 连接断开：挂起的阻塞弹出随之取消，会话与暂存的输入随之丢弃。
    fn disconnect(&mut self, index: usize) {
        if let Some(unit) = self.pending_blocking_pop(index) {
            self.model.cancel_from(self.connections[index].core, unit);
        }
        self.reopen(index);
    }

    /// 排空：取消挂起的阻塞弹出，按给定的次序推进；再兜底轮询被唤醒的连接，取消此后挂起的
    /// 阻塞弹出，逐条投递到网络为空。兜底的每一轮至少取消或投递一次，否则停下。
    fn drain(&mut self, drain: Drain) {
        self.cancel_blocking();
        match drain {
            Drain::DeliverBeforePolling => while self.deliver(None) {},
            Drain::Scheduled(steps) => {
                for step in steps {
                    self.step(step);
                }
            }
        }
        loop {
            self.poll_woken();
            let cancelled = self.cancel_blocking();
            let delivered = self.deliver(None);
            if !cancelled && !delivered {
                return;
            }
        }
    }

    fn cancel_blocking(&mut self) -> bool {
        let blocking: Vec<usize> = (0..self.connections.len())
            .filter(|&index| {
                !self.connections[index].live.cancelled
                    && self.pending_blocking_pop(index).is_some()
            })
            .collect();
        for &index in &blocking {
            self.expire(index);
        }
        !blocking.is_empty()
    }

    /// 处理过的帧按处理次序应得的回复。
    fn expected_output(&self, expected: &[Expected]) -> Vec<u8> {
        expected
            .iter()
            .flat_map(|expected| match expected {
                Expected::Fixed(reply) => reply.to_vec(),
                Expected::Unit(unit) => self.model.reply(*unit),
            })
            .collect()
    }

    fn check(&self) {
        for ended in &self.ended {
            assert_eq!(
                String::from_utf8_lossy(&ended.output),
                String::from_utf8_lossy(&self.expected_output(&ended.expected)),
                "连接 {} 上已经结束的一条连接收到的回复与按请求次序重放的不符",
                ended.index
            );
        }
        for (index, connection) in self.connections.iter().enumerate() {
            let live = &connection.live;
            assert!(
                live.pending.is_none(),
                "连接 {index} 挂起的单元等不到推进：唤醒或消息丢失"
            );
            assert!(live.frames.is_empty(), "连接 {index} 还有没处理的请求");
            assert_eq!(
                String::from_utf8_lossy(&live.output.take()),
                String::from_utf8_lossy(&self.expected_output(&live.expected)),
                "连接 {index} 的回复与按请求次序重放的不符"
            );
        }
        for core in 0..self.cores.count() {
            assert!(
                self.cores.engine(core).is_quiescent(),
                "{core} 号核还有待定单元或等待者"
            );
        }
        assert!(self.cores.network().is_empty(), "网络上还有消息");
        assert!(
            self.model
                .shards
                .iter()
                .all(|shard| shard.waiters.is_empty()),
            "模型里也没有等待者"
        );
    }
}
