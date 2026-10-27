//! 驱动：每个核一个 engine，连接像读取任务一样处理流水线请求，生成的步骤投递消息、轮询、取消、
//! 断开、扫描与拨动时钟。每次与 engine 交互之后取出记录器记下的事件交给模型重放，并检查各核的
//! VLL 不变量；最后排空，检查回复、各核的静止与模型的检查。

use std::collections::VecDeque;
use std::mem;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use proptest::sample::Index;

use super::model::{CancelCause, Key, Model, Planned, UnitId};
use super::{Command, Deployment, Drain, DrainOrder, KEYS, Step, Unit, show};
use crate::config::Limits;
use crate::engine::testing::{Cores, Flag, Recorder};
use crate::redis::wire::RequestAssembler;
use crate::redis::{Handled, Pending, Replies, ReplyDropped, Session, handle_request};

/// 排空的轮数上限：到上限仍有进展时判定活锁。
const DRAIN_ROUNDS: usize = 100_000;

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

fn encode_request(wire: &mut Vec<u8>, arguments: &[Vec<u8>]) {
    wire.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for argument in arguments {
        wire.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(b"\r\n");
    }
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

pub(super) struct Simulation<'e> {
    cores: &'e Cores,
    /// engine 按执行的次序记下的事件，每次与 engine 交互之后取出重放。
    recorder: Recorder,
    keys: Vec<Key>,
    connections: Vec<Connection<'e>>,
    ended: Vec<Ended>,
    model: Model,
    next_value: usize,
    next_client: u64,
}

impl<'e> Simulation<'e> {
    pub(super) fn new(cores: &'e Cores, deployment: &Deployment) -> Self {
        for (core, &skew) in deployment.skews.iter().enumerate() {
            cores.clock(core).set(skew);
        }
        let mut simulation = Self {
            cores,
            recorder: Recorder::install(),
            keys: keys(cores),
            connections: Vec::new(),
            ended: Vec::new(),
            model: Model::new(cores.count()),
            next_value: 0,
            next_client: 0,
        };
        for &core in &deployment.homes {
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

    pub(super) fn step(&mut self, step: Step) {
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
                    self.reopen(index);
                }
            }
            Step::DisconnectWoken { woken } => {
                if let Some(index) = self.choose(woken, |live| live.flag.is_set()) {
                    self.reopen(index);
                }
            }
            Step::Sweep { core } => self.sweep(core),
            Step::Tick { core, micros } => {
                self.cores
                    .clock(core.index(self.cores.count()))
                    .advance(micros);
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
    /// 析构：回复放弃，不在期望的回复之列，阻塞弹出随之取消等待。会话与暂存的输入随之丢弃。
    fn reopen(&mut self, index: usize) {
        if let Some(unit) = self.pending_blocking_pop(index) {
            self.model.disconnect(unit);
        }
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
        self.replay();
    }

    /// 像读取任务一样处理输入里的帧，直到有单元挂起或者输入用完。每帧处理之后重放 engine
    /// 记下的事件，检查各核的 VLL 不变量。
    fn feed(&mut self, index: usize, input: &[u8]) {
        let mut input = input;
        loop {
            let Connection { core, live } = &mut self.connections[index];
            let core = *core;
            let cores = self.cores;
            let engine = cores.engine(core);
            let Live {
                session,
                assembler,
                output,
                frames,
                expected,
                last,
                ..
            } = live;
            let (model, recorder) = (&mut self.model, &self.recorder);
            let flow = assembler
                .feed(input, |frame| {
                    let handled = handle_request(&frame, session, engine, &*output);
                    let submitted = match frames
                        .pop_front()
                        .expect("输入里的帧与模型记下的帧一一对应")
                    {
                        Frame::Fixed(reply) => {
                            expected.push(Expected::Fixed(reply));
                            None
                        }
                        Frame::Unit {
                            commands,
                            transaction,
                        } => {
                            let unit = model.submit(&commands, transaction);
                            expected.push(Expected::Unit(unit));
                            *last = Some(unit);
                            Some(unit)
                        }
                    };
                    if let Handled::Pending(pending) = &handled {
                        model.learn(pending.unit_tag(), submitted.expect("挂起的是刚提交的单元"));
                    }
                    model.replay(recorder.take(), submitted.map(|unit| (core, unit)));
                    cores.check_invariants();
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
        let polled = match pending.poll_reply(&mut Context::from_waker(&live.waker), &live.output) {
            Poll::Pending => Polled::Pending,
            Poll::Ready(completed) => {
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
        };
        self.replay();
        polled
    }

    /// 读取任务被唤醒才会轮询：单元完成时唤醒必须已经发出，否则读取任务等不到这次轮询。
    fn poll_awake(&mut self, index: usize) -> Polled {
        let woken = self.connections[index].live.flag.take();
        let polled = self.poll(index);
        assert!(
            matches!(polled, Polled::Pending) || woken,
            "连接 {index} 的单元完成时已经唤醒读取任务"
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
        self.until_quiet(|simulation| {
            let woken: Vec<usize> = (0..simulation.connections.len())
                .filter(|&index| simulation.connections[index].live.flag.take())
                .collect();
            for &index in &woken {
                simulation.resume(index);
            }
            !woken.is_empty()
        });
    }

    /// 投递一条消息：`channel` 选出有消息的通道，缺省时取第一条。网络为空时返回 `false`。
    fn deliver(&mut self, channel: Option<Index>) -> bool {
        let busy = self.cores.network().busy_channels();
        if busy.is_empty() {
            return false;
        }
        let (from, to) = busy[channel.map_or(0, |channel| channel.index(busy.len()))];
        self.cores
            .deliver(from.index(), to.index())
            .expect("通道里有消息");
        self.replay();
        true
    }

    /// 需要扫描的核。
    fn cores_needing_sweep(&self) -> Vec<usize> {
        (0..self.cores.count())
            .filter(|&core| self.cores.engine(core).needs_sweep())
            .collect()
    }

    /// 扫描一个核：在需要扫描的核里按 `choice` 选，没有这样的核时任选一个。扫描授予的单元可能
    /// 随即完成，唤醒连接。
    fn sweep(&mut self, choice: Index) {
        let needing = self.cores_needing_sweep();
        let core = if needing.is_empty() {
            choice.index(self.cores.count())
        } else {
            *choice.get(&needing)
        };
        self.cores.engine(core).sweep();
        self.replay();
    }

    /// 扫描每个需要扫描的核；没有这样的核时返回 `false`。
    fn sweep_needing(&mut self) -> bool {
        let needing = self.cores_needing_sweep();
        for &core in &needing {
            self.cores.engine(core).sweep();
            self.replay();
        }
        !needing.is_empty()
    }

    /// 重放上次取出以来 engine 记下的事件，检查各核的 VLL 不变量。
    fn replay(&mut self) {
        self.model.replay(self.recorder.take(), None);
        self.cores.check_invariants();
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
        self.model.request_cancel(unit, CancelCause::Expired);
        let live = &mut self.connections[index].live;
        live.pending
            .as_mut()
            .expect("取消的是挂起的阻塞弹出")
            .expire();
        live.cancelled = true;
        self.replay();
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
            self.model.request_cancel(unit, CancelCause::PeerClosed);
            self.connections[index].live.cancelled = true;
        }
        self.connections[index]
            .live
            .pending
            .as_mut()
            .expect("不再等别的连接的是挂起的单元")
            .cancel_for_peer_close();
        self.replay();
    }

    /// 排空：取消挂起的阻塞弹出，按给定的次序推进；再兜底轮询被唤醒的连接，取消此后挂起的
    /// 阻塞弹出，逐条投递到网络为空，最后扫描需要扫描的核：扫描与扫描任务一样排在一轮的其余
    /// 工作之后。兜底的每一轮至少取消、投递或扫描一次，否则停下。不扫描时跳过排定的扫描，只靠
    /// 离开对队首的授予收敛，最终同样每个 VLL 都为空。
    pub(super) fn drain(&mut self, Drain { order, sweeping }: Drain) {
        self.cancel_blocking();
        match order {
            DrainOrder::DeliverBeforePolling => {
                self.until_quiet(|simulation| simulation.deliver(None))
            }
            DrainOrder::Scheduled(steps) => {
                for step in steps {
                    if sweeping || !matches!(step, Step::Sweep { .. }) {
                        self.step(step);
                    }
                }
            }
        }
        self.until_quiet(|simulation| {
            simulation.poll_woken();
            let cancelled = simulation.cancel_blocking();
            let delivered = simulation.deliver(None);
            cancelled || delivered || (sweeping && simulation.sweep_needing())
        });
    }

    /// 反复推进一轮，直到一轮没有进展；轮数到上限仍有进展时判定活锁，不再等下去。
    fn until_quiet(&mut self, mut round: impl FnMut(&mut Self) -> bool) {
        for _ in 0..DRAIN_ROUNDS {
            if !round(self) {
                return;
            }
        }
        panic!("排空在 {DRAIN_ROUNDS} 轮之内收敛");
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

    /// 排空之后：每条连接收到的回复与按请求次序重放的相符，各核与网络都静止，再做模型的检查。
    pub(super) fn check(&self) {
        for ended in &self.ended {
            assert_eq!(
                show(&ended.output),
                show(&self.expected_output(&ended.expected)),
                "连接 {} 上已经结束的一条连接收到的回复与按请求次序重放的相符",
                ended.index
            );
        }
        for (index, connection) in self.connections.iter().enumerate() {
            let live = &connection.live;
            assert!(
                live.pending.is_none(),
                "连接 {index} 挂起的单元都推进到完成：唤醒与消息都不丢失"
            );
            assert!(live.frames.is_empty(), "连接 {index} 的请求都已处理");
            assert_eq!(
                show(&live.output.take()),
                show(&self.expected_output(&live.expected)),
                "连接 {index} 的回复与按请求次序重放的相符"
            );
        }
        for core in 0..self.cores.count() {
            assert!(
                self.cores.engine(core).is_quiescent(),
                "{core} 号核的队列为空，没有待定单元、等待者与登记"
            );
        }
        assert!(self.cores.network().is_empty(), "网络上没有消息");
        self.model.check();
    }
}
