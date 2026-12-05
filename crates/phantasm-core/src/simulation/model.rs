//! 回复与存储的模型：每个 shard 的键值与等待者，每个单元的操作、结果与回复的形状。engine 按执行
//! 的次序记下待定单元的插入、各 shard 上执行的部分、阻塞弹出的弹出与入队、交接与取消，模型按
//! 这个次序在自己的存储上重放，结果由模型自己算出，交接与 engine 记下的逐一对照；回复的字节也由
//! 模型自己编码。
//! 与准入有关的事件同时交给 [`AdmissionChecker`]。

use std::collections::{BTreeMap, HashMap, VecDeque};

use bytes::Bytes;

use super::admission::{Accesses, AdmissionChecker, Mode};
use super::{Key, UnitId, show};
use crate::engine::shard_of;
use crate::engine::testing::{Event, EventKind, UnitTag};

/// 发出的命令：键与值都已定下。
#[derive(Debug, Clone)]
pub(super) enum Planned {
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
    pub(super) fn arguments(&self) -> Vec<Vec<u8>> {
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

    /// 发出的命令本身，用于断言消息。
    fn describe(&self) -> String {
        let arguments: Vec<_> = self
            .arguments()
            .iter()
            .map(|argument| show(argument).into_owned())
            .collect();
        arguments.join(" ")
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

/// 事务里 `EXEC` 之前的帧：`MULTI` 与排队的命令，回复与 engine 无关、当场定下。
#[derive(Clone, Copy)]
pub(super) enum Preamble {
    Multi,
    Queued,
}

impl Preamble {
    pub(super) fn reply(self) -> Vec<u8> {
        let mut wire = Vec::new();
        simple(
            &mut wire,
            match self {
                Self::Multi => "OK",
                Self::Queued => "QUEUED",
            },
        );
        wire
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

    fn mode(&self) -> Mode {
        match self {
            Self::Get(_) => Mode::Read,
            Self::Set(..) | Self::Delete(_) | Self::PushBack(..) | Self::PopFront(_) => Mode::Write,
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
    fn pop_front_or_wait(&mut self, key: &[u8], unit: UnitId) -> Option<Outcome> {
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

/// 单元回复的形状：单条命令一个形状；事务按排队次序每条命令一个形状，回复是它们组成的数组。
enum ExpectedReply {
    Command(Shape),
    Transaction(Vec<Shape>),
}

/// 取消阻塞弹出的缘由。
#[derive(Clone, Copy)]
pub(super) enum CancelCause {
    Expired,
    /// 对端关闭写方向：取消先生效时回复丢弃。
    PeerClosed,
    /// 连接断开，句柄随之析构：回复放弃。
    Disconnected,
}

/// 单独的阻塞弹出在 shard 上的等待者：入队了没有，发往它的 `Cancel` 有没有回音。
enum Waiting {
    /// 还没在 shard 上执行，或者当场有了结果。
    NotEnqueued,
    Enqueued,
    /// 发往等待者的 `Cancel` 在 shard 上生效或者落空了。
    CancelAnswered,
}

struct UnitModel {
    reply: ExpectedReply,
    operations: Vec<Operation>,
    /// 各操作的结果，在重放部分的执行、阻塞弹出的弹出、交接或取消时定下。
    outcomes: Vec<Option<Outcome>>,
    /// 第一次取消阻塞弹出的缘由。取消时单元还没完成：阻塞弹出入队了等待者时，协调者恰好发往
    /// 它一条 `Cancel`。
    first_cancel: Option<CancelCause>,
    waiting: Waiting,
}

pub(super) struct Model {
    cores: usize,
    shards: Vec<ShardModel>,
    units: Vec<UnitModel>,
    /// 待定单元在协调者上的地址，由 engine 记下的 `Pending` 事件给出。
    tags: HashMap<UnitTag, UnitId>,
    checker: AdmissionChecker,
}

impl Model {
    pub(super) fn new(cores: usize) -> Self {
        Self {
            cores,
            shards: (0..cores).map(|_| ShardModel::default()).collect(),
            units: Vec::new(),
            tags: HashMap::new(),
            checker: AdmissionChecker::new(cores),
        }
    }

    fn shard_of(&self, key: &[u8]) -> usize {
        shard_of(key, self.cores).index()
    }

    /// 记下提交的单元：操作与回复的形状，以及交给准入检查的描述与各 shard 上的访问。什么时候在
    /// 哪个 shard 上执行，由 engine 记下的事件决定。
    pub(super) fn submit(&mut self, commands: &[Planned], transaction: bool) -> UnitId {
        let unit = self.units.len();
        let operations: Vec<Operation> = commands.iter().flat_map(Planned::operations).collect();
        let reply = if transaction {
            ExpectedReply::Transaction(commands.iter().map(Planned::shape).collect())
        } else {
            ExpectedReply::Command(commands[0].shape())
        };
        let mut accesses: BTreeMap<usize, Accesses> = BTreeMap::new();
        for operation in &operations {
            let mode = accesses
                .entry(self.shard_of(operation.key()))
                .or_default()
                .entry(operation.key().to_vec())
                .or_insert(Mode::Read);
            *mode = (*mode).max(operation.mode());
        }
        let description: Vec<String> = commands.iter().map(Planned::describe).collect();
        self.checker.submit(unit, description.join("; "), accesses);
        self.units.push(UnitModel {
            reply,
            outcomes: vec![None; operations.len()],
            operations,
            first_cancel: None,
            waiting: Waiting::NotEnqueued,
        });
        unit
    }

    /// engine 为单元插入了待定单元：此后的事件凭它的地址找到单元。
    fn learn(&mut self, tag: UnitTag, unit: UnitId) {
        let known = self.tags.insert(tag, unit);
        assert!(known.is_none(), "单元之间的地址互不相同");
    }

    /// 按执行的次序重放 engine 记下的事件，与准入有关的同时交给准入检查。`submitted` 给出提交
    /// 单元的核与刚提交的单元：`Pending` 事件与单元地址缺省的事件都属于这个单元，两者每次提交
    /// 合起来至多一个。
    pub(super) fn replay(&mut self, events: Vec<Event>, mut submitted: Option<(usize, UnitId)>) {
        // 刚重放的部分在模型里引起、还没与 engine 记下的对照的交接，以及这个部分的单元：交接
        // 是它执行的一部分。
        let mut handoffs = VecDeque::new();
        let mut creator = None;
        for Event { shard, unit, kind } in events {
            let shard = shard.index();
            let unit = match (unit, &kind) {
                (Some(tag), EventKind::Pending) => {
                    let (core, unit) = submitted
                        .take()
                        .expect("待定单元只为刚提交的单元插入，每次提交至多一个");
                    assert_eq!(shard, core, "待定单元在提交单元的核上插入");
                    self.learn(tag, unit);
                    continue;
                }
                (Some(tag), _) => *self.tags.get(&tag).expect("事件带着的地址属于挂起过的单元"),
                (None, _) => {
                    let (core, unit) = submitted
                        .take()
                        .expect("单元地址缺省的事件只来自刚提交的单元，每次提交至多一个");
                    assert_eq!(shard, core, "单元地址缺省的事件来自提交单元的核");
                    unit
                }
            };
            assert!(
                matches!(kind, EventKind::HandedOff { .. }) || handoffs.is_empty(),
                "部分引起的交接紧随它的执行"
            );
            match kind {
                EventKind::Executed => {
                    self.checker.executed(shard, unit);
                    handoffs.extend(self.run_part(shard, unit));
                    creator = Some(unit);
                }
                EventKind::Granted { key } => self.checker.granted(shard, unit, key),
                EventKind::Departed { key } => self.checker.departed(shard, unit, key),
                EventKind::Popped => {
                    self.checker.popped(shard, unit);
                    let enqueued = self.pop_front_or_wait(shard, unit);
                    assert!(!enqueued, "阻塞弹出在模型里也当场有结果");
                }
                EventKind::Enqueued => {
                    self.checker.enqueued(shard, unit);
                    let enqueued = self.pop_front_or_wait(shard, unit);
                    assert!(enqueued, "阻塞弹出在模型里也入队等待者");
                }
                EventKind::HandedOff { element } => {
                    assert_eq!(
                        handoffs.pop_front(),
                        Some((shard, unit, element)),
                        "交接与模型里刚执行的部分引起的交接逐一相符"
                    );
                    let creator = creator.expect("交接紧随引起它的执行");
                    self.checker.handed_off(shard, creator, unit);
                }
                EventKind::Cancelled => self.cancel(shard, unit),
                EventKind::CancelMissed => self.cancel_missed(unit),
                EventKind::Pending => unreachable!("待定单元的插入已在解析单元时处理"),
            }
        }
        assert!(handoffs.is_empty(), "模型里引起的交接 engine 都已记下");
    }

    /// 单元在 `shard` 上的部分：落在 `shard` 上的操作按调用顺序逐个执行，再把新建的列表交接
    /// 给等待者。返回模型里的交接：shard、等待者与元素，按交接先后。多 shard 单元只读的部分每次
    /// 授予都执行，最后一次的读算数；其余部分恰好执行一次。
    fn run_part(&mut self, shard: usize, unit: UnitId) -> Vec<(usize, UnitId, Bytes)> {
        assert!(!self.is_blocking_pop(unit), "阻塞弹出不作为部分执行");
        let part = self.part(shard, unit);
        let operations = &self.units[unit].operations;
        let repeatable = part
            .iter()
            .all(|&position| matches!(operations[position], Operation::Get(_)))
            && part.len() < operations.len();
        let mut created = Vec::new();
        for position in part {
            assert!(
                repeatable || self.units[unit].outcomes[position].is_none(),
                "单 shard 单元与含写的部分恰好执行一次"
            );
            let outcome =
                self.shards[shard].execute(&self.units[unit].operations[position], &mut created);
            self.units[unit].outcomes[position] = Some(outcome);
        }
        let mut handoffs = Vec::new();
        for (waiter, element) in self.shards[shard].hand_off(created) {
            handoffs.push((shard, waiter, Bytes::copy_from_slice(&element)));
            self.settle_blocking_pop(waiter, Outcome::Popped(Some(element)));
        }
        handoffs
    }

    /// 单元落在 `shard` 上的操作的位置，按调用顺序。
    fn part(&self, shard: usize, unit: UnitId) -> Vec<usize> {
        let operations = &self.units[unit].operations;
        (0..operations.len())
            .filter(|&position| self.shard_of(operations[position].key()) == shard)
            .collect()
    }

    /// 阻塞弹出在 `shard` 上弹出，或者入队等待者；入队时返回 `true`。
    fn pop_front_or_wait(&mut self, shard: usize, unit: UnitId) -> bool {
        assert!(
            self.is_blocking_pop(unit),
            "只有单独的阻塞弹出弹出或入队等待者"
        );
        let key = self.units[unit].operations[0].key().to_vec();
        assert_eq!(
            self.shard_of(&key),
            shard,
            "阻塞弹出在键所属的 shard 上执行"
        );
        match self.shards[shard].pop_front_or_wait(&key, unit) {
            Some(outcome) => {
                self.settle_blocking_pop(unit, outcome);
                false
            }
            None => {
                self.units[unit].waiting = Waiting::Enqueued;
                true
            }
        }
    }

    /// 取消在 `shard` 上生效：等待者在模型里也还在等，结果为空。
    fn cancel(&mut self, shard: usize, unit: UnitId) {
        self.answer_cancel(unit);
        let key = self.units[unit].operations[0].key().to_vec();
        let dequeued = self.shards[shard].dequeue(&key, unit);
        assert!(dequeued, "取消生效时等待者在模型里也还在等");
        self.settle_blocking_pop(unit, Outcome::Popped(None));
    }

    /// 取消在 shard 上落空。`Cancel` 只在等待者入队之后发出，所以此前必有交接结束了等待者。
    fn cancel_missed(&mut self, unit: UnitId) {
        self.answer_cancel(unit);
        assert!(
            matches!(self.units[unit].outcomes[0], Some(Outcome::Popped(Some(_)))),
            "取消落空只因交接已经结束了等待者"
        );
    }

    /// 发往等待者的 `Cancel` 在 shard 上有了回音。只有 `pop_front_or_wait` 入队的等待者会收到
    /// `Cancel`，每个至多一条；阻塞弹出以外的单元从不入队。
    fn answer_cancel(&mut self, unit: UnitId) {
        let waiting = &mut self.units[unit].waiting;
        assert!(
            matches!(waiting, Waiting::Enqueued),
            "取消只发往入队了的等待者，每个至多一条"
        );
        *waiting = Waiting::CancelAnswered;
    }

    fn settle_blocking_pop(&mut self, unit: UnitId, outcome: Outcome) {
        let slot = &mut self.units[unit].outcomes[0];
        assert!(slot.is_none(), "阻塞弹出恰好有一个结果");
        *slot = Some(outcome);
    }

    /// 单独发出的 `BLPOP`：事务里的按立即语义执行，不阻塞。
    pub(super) fn is_blocking_pop(&self, unit: UnitId) -> bool {
        matches!(
            self.units[unit].reply,
            ExpectedReply::Command(Shape::PopFrontBlocking(_))
        )
    }

    /// 读取任务第一次取消阻塞弹出，单元还没完成。
    pub(super) fn request_cancel(&mut self, unit: UnitId, cause: CancelCause) {
        let first = &mut self.units[unit].first_cancel;
        assert!(first.is_none(), "读取任务至多取消一次");
        *first = Some(cause);
    }

    /// 连接断开，挂起的阻塞弹出随句柄析构取消等待。只在 shard 上还没有结果时记作第一次取消：
    /// 那时协调者必定还没完成，入队的等待者必定收到 `Cancel`。
    pub(super) fn disconnect(&mut self, unit: UnitId) {
        let model = &mut self.units[unit];
        if model.first_cancel.is_none() && model.outcomes[0].is_none() {
            model.first_cancel = Some(CancelCause::Disconnected);
        }
    }

    pub(super) fn reply(&self, unit: UnitId) -> Vec<u8> {
        let model = &self.units[unit];
        if matches!(model.first_cancel, Some(CancelCause::PeerClosed))
            && matches!(model.outcomes[0], Some(Outcome::Popped(None)))
        {
            return Vec::new();
        }
        let mut outcomes = model
            .outcomes
            .iter()
            .map(|outcome| outcome.as_ref().expect("回复之前单元的每个操作都已执行"));
        let mut wire = Vec::new();
        match &model.reply {
            ExpectedReply::Command(shape) => shape.encode(&mut outcomes, &mut wire),
            ExpectedReply::Transaction(shapes) => {
                array(&mut wire, shapes.len());
                for shape in shapes {
                    shape.encode(&mut outcomes, &mut wire);
                }
            }
        }
        assert!(outcomes.next().is_none(), "形状与操作一一对应");
        wire
    }

    /// 结束时模型里也没有等待者；每个单元都执行完毕，入队之后取消的等待者都有回音；准入的检查
    /// 见 [`AdmissionChecker::check`]。
    pub(super) fn check(&self) {
        assert!(
            self.shards.iter().all(|shard| shard.waiters.is_empty()),
            "模型里也没有等待者"
        );
        for (unit, model) in self.units.iter().enumerate() {
            assert!(
                model.outcomes.iter().all(Option::is_some),
                "单元 {unit} 执行完毕：句柄析构了也要执行到底"
            );
            assert!(
                model.first_cancel.is_none() || !matches!(model.waiting, Waiting::Enqueued),
                "单元 {unit} 入队之后取消，`Cancel` 在 shard 上生效或者落空"
            );
        }
        self.checker.check();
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
    panic!("结果的种类与回复的形状相符：{outcome:?}")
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
