//! 驱动：每个核一个 engine，连接经与读取任务共用的序列器处理流水线请求，生成的步骤投递消息、
//! 轮询、取消、断开、扫描与拨动时钟。每次与 engine 交互之后取出记录器记下的事件交给模型重放，
//! 并检查各核的 VLL 不变量；最后排空，检查回复、各核的静止与模型的检查。序列器每次只处理一帧，
//! 模型因此能把事件归到刚处理的帧上。

use std::collections::VecDeque;
use std::mem;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use proptest::sample::Index;

use super::model::{CancelCause, Model, Planned, Preamble};
use super::{Command, Deployment, Drain, DrainOrder, KEYS, Key, Request, Step, UnitId, show};
use crate::engine::testing::{Cores, Recorder};
use crate::engine::{Engine, key_on};
use crate::redis::testing::Replies;
use crate::redis::wire::encode_request;
use crate::redis::{
    BlockingTimeout, Cancellation, Processed, ProtocolStats, ReplyFate, Sequencer,
    TransactionQueueLimits,
};
use crate::runtime::testing::Flag;

/// 排空的轮数上限：到上限仍有进展时判定活锁。
const DRAIN_ROUNDS: usize = 100_000;
/// 暂存输入的上限：全部生成的请求都暂存在同一条连接上也放得下。
const INPUT_LIMIT: usize = 1 << 20;

/// 两个共用 hash tag 的键落在同一个 shard 上，其余的键依次落在各个 shard 上：单元常常跨
/// shard，也常常在同一个 shard 上相撞。
fn keys(cores: &Cores) -> Vec<Key> {
    let count = cores.count();
    let mut keys = vec![b"{tag}:a".to_vec(), b"{tag}:b".to_vec()];
    keys.extend(
        (0..KEYS - 2)
            .map(|index| key_on(count, index % count, &format!("key:{index}")).into_bytes()),
    );
    keys
}

/// 输入里的一帧在模型里的样子。
enum Frame {
    /// 事务里 `EXEC` 之前的帧：回复由模型当场给出。
    Preamble(Preamble),
    /// 单独执行的命令，或者 `EXEC`：提交给 engine 的单元。
    Unit {
        commands: Vec<Planned>,
        transaction: bool,
    },
}

/// 处理过的一帧应得的回复。
enum Expected {
    Preamble(Preamble),
    Unit(UnitId),
}

struct Connection<'e> {
    core: usize,
    live: Live<'e>,
}

/// 一条连接的序列器、回复与模型里的帧。连接结束时收到的回复连同期望的回复留到最后检查，其余
/// 随之丢弃。
struct Live<'e> {
    /// 挂起的单元唤醒句柄时置位：结果定下，或者远端的阻塞弹出成为等待者。每条连接各有一个：
    /// 断开的连接收到的唤醒落不到新连接上。
    flag: Arc<Flag>,
    waker: Waker,
    sequencer: Sequencer<'e>,
    output: Replies,
    /// 输入里还没处理的帧，依次对应。
    frames: VecDeque<Frame>,
    /// 处理过的帧的期望回复，按处理次序。
    expected: Vec<Expected>,
    /// 最近处理的单元：挂起的单元总是它。
    last: Option<UnitId>,
}

impl<'e> Live<'e> {
    fn new(engine: &'e Engine, client_id: u64) -> Self {
        let flag = Arc::new(Flag::default());
        Self {
            waker: Waker::from(Arc::clone(&flag)),
            flag,
            sequencer: Sequencer::new(
                engine,
                Rc::new(ProtocolStats::new()),
                client_id,
                TransactionQueueLimits::default(),
                INPUT_LIMIT,
            ),
            output: Replies::default(),
            frames: VecDeque::new(),
            expected: Vec::new(),
            last: None,
        }
    }

    /// 挂起的是带期限、还没取消过的阻塞弹出。
    fn is_expiring(&self) -> bool {
        matches!(
            self.sequencer.wait_timeout(),
            Some(BlockingTimeout::After(_))
        )
    }
}

/// 已经结束的连接收到的回复与期望的回复，留到最后检查。
struct Ended {
    index: usize,
    output: Vec<u8>,
    expected: Vec<Expected>,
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
            let live = Live::new(cores.engine(core), simulation.client_id());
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
            Step::Request {
                connection,
                request,
            } => self.request(connection.index(connections), &request),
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
                if let Some(index) = self.choose(pending, |live| live.sequencer.has_pending()) {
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

    fn request(&mut self, index: usize, request: &Request) {
        let sequencer = self.sequencer(index);
        if sequencer.is_half_closed() {
            if sequencer.has_pending() {
                return;
            }
            self.reopen(index);
        }
        let (commands, transaction) = match request {
            Request::Command(command) => (vec![self.plan(command)], false),
            Request::Transaction(commands) => (
                commands.iter().map(|command| self.plan(command)).collect(),
                true,
            ),
        };
        let live = &mut self.connections[index].live;
        let mut wire = Vec::new();
        if transaction {
            encode_request(&mut wire, &["MULTI"]);
            live.frames.push_back(Frame::Preamble(Preamble::Multi));
            for command in &commands {
                encode_request(&mut wire, &command.arguments());
                live.frames.push_back(Frame::Preamble(Preamble::Queued));
            }
            encode_request(&mut wire, &["EXEC"]);
        } else {
            encode_request(&mut wire, &commands[0].arguments());
        }
        live.frames.push_back(Frame::Unit {
            commands,
            transaction,
        });
        if live.sequencer.has_pending() {
            live.sequencer.stash(&wire).expect("输入不超过上限");
        } else {
            self.feed(index, &wire);
        }
    }

    fn sequencer(&self, index: usize) -> &Sequencer<'e> {
        &self.connections[index].live.sequencer
    }

    fn sequencer_mut(&mut self, index: usize) -> &mut Sequencer<'e> {
        &mut self.connections[index].live.sequencer
    }

    /// 连接结束，同一个核上换一条新连接。结束的连接收到的回复留到最后检查；挂起的单元随序列器
    /// 析构：回复放弃，不在期望的回复之列，阻塞弹出随之取消等待。会话与暂存的输入随之丢弃。
    fn reopen(&mut self, index: usize) {
        if let Some(unit) = self.pending_blocking_pop(index) {
            self.model.disconnect(unit);
        }
        let client_id = self.client_id();
        let engine = self.cores.engine(self.connections[index].core);
        let Live {
            sequencer,
            output,
            mut expected,
            last,
            ..
        } = mem::replace(
            &mut self.connections[index].live,
            Live::new(engine, client_id),
        );
        if sequencer.has_pending() {
            let abandoned = expected.pop();
            assert!(
                matches!(abandoned, Some(Expected::Unit(unit)) if last == Some(unit)),
                "挂起的单元是最近处理的单元"
            );
        }
        // 句柄的析构记下的事件在下面一并重放。
        drop(sequencer);
        self.ended.push(Ended {
            index,
            output: output.take(),
            expected,
        });
        self.replay();
    }

    /// 像读取任务一样处理输入里的帧，直到有单元挂起或者输入用完。序列器每次只处理一帧，模型随即
    /// 记下这一帧，重放 engine 记下的事件，检查各核的 VLL 不变量。
    fn feed(&mut self, index: usize, input: &[u8]) {
        let mut input = input;
        loop {
            let live = &mut self.connections[index].live;
            let processed = live
                .sequencer
                .feed(input, &live.output, || ControlFlow::Break(()))
                .expect("生成的请求都合法");
            input = &[];
            match processed {
                Processed::Exhausted => return,
                Processed::Paused(()) => {
                    self.account_frame(index);
                }
                Processed::Awaiting => {
                    let unit = self.account_frame(index).expect("挂起的帧是单元");
                    if self.model.is_blocking_pop(unit) {
                        // 对端已经关闭写方向时，单元一挂起序列器就让它不再等别的连接：阻塞弹出
                        // 的等待随之取消，模型同样记下这第一次取消。
                        let sequencer = self.sequencer(index);
                        let cancelled = sequencer.wait_timeout().is_none();
                        assert_eq!(
                            cancelled,
                            sequencer.is_half_closed(),
                            "刚挂起的阻塞弹出恰在对端已经关闭写方向时取消了等待"
                        );
                        if cancelled {
                            // engine 记下的 `Cancelled` 可能已随 `account_frame` 先行重放，模型到
                            // 这里才记下取消：单元的编号要等 `account_frame` 给出。
                            self.model.request_cancel(unit, CancelCause::PeerClosed);
                        }
                    }
                    if self.poll(index) != Poll::Ready(ReplyFate::Replied) {
                        return;
                    }
                }
            }
        }
    }

    /// 序列器刚处理的一帧：模型记下它应得的回复，单元交给模型；随后重放 engine 记下的事件，检查
    /// 各核的 VLL 不变量。返回交给模型的单元。
    fn account_frame(&mut self, index: usize) -> Option<UnitId> {
        let Connection { core, live } = &mut self.connections[index];
        let submitted = match live
            .frames
            .pop_front()
            .expect("输入里的帧与模型记下的帧一一对应")
        {
            Frame::Preamble(preamble) => {
                live.expected.push(Expected::Preamble(preamble));
                None
            }
            Frame::Unit {
                commands,
                transaction,
            } => {
                let unit = self.model.submit(&commands, transaction);
                live.expected.push(Expected::Unit(unit));
                live.last = Some(unit);
                Some(unit)
            }
        };
        self.model
            .replay(self.recorder.take(), submitted.map(|unit| (*core, unit)));
        self.cores.check_invariants();
        submitted
    }

    /// 轮询挂起的单元：完成时回复已经写入；回复丢弃时读取任务随之结束，暂存的请求不再处理，也就
    /// 没有回复。
    fn poll(&mut self, index: usize) -> Poll<ReplyFate> {
        let live = &mut self.connections[index].live;
        let polled = live
            .sequencer
            .poll_reply(&mut Context::from_waker(&live.waker), &live.output);
        if polled == Poll::Ready(ReplyFate::Dropped) {
            assert!(
                live.sequencer.is_half_closed(),
                "只有对端关闭写方向之后回复才会丢弃"
            );
            live.frames.clear();
        }
        self.replay();
        polled
    }

    /// 读取任务被唤醒才会轮询：单元完成时唤醒必须已经发出，否则读取任务等不到这次轮询。
    fn poll_awake(&mut self, index: usize) -> Poll<ReplyFate> {
        let woken = self.connections[index].live.flag.take();
        let polled = self.poll(index);
        assert!(
            polled.is_pending() || woken,
            "连接 {index} 的单元完成时已经唤醒读取任务"
        );
        polled
    }

    /// 单元完成之后接着处理暂存的输入。
    fn resume(&mut self, index: usize) {
        if self.poll(index) == Poll::Ready(ReplyFate::Replied) {
            self.feed(index, &[]);
        }
    }

    /// 取消让单元完成时同样要唤醒读取任务：唤醒必须已经发出，完成之后接着处理暂存的输入。
    fn resume_awake(&mut self, index: usize) {
        if self.poll_awake(index) == Poll::Ready(ReplyFate::Replied) {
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
        if !live.sequencer.has_pending() {
            return None;
        }
        let unit = live.last.expect("挂起的单元是最近处理的单元");
        self.model.is_blocking_pop(unit).then_some(unit)
    }

    /// 期限到达：读取任务在同一次轮询里先看单元有没有完成，没有完成才取消等待并随即再轮询。
    fn expire(&mut self, index: usize) {
        match self.poll_awake(index) {
            Poll::Ready(ReplyFate::Replied) => {
                self.feed(index, &[]);
                return;
            }
            Poll::Ready(ReplyFate::Dropped) => return,
            Poll::Pending => {}
        }
        let unit = self
            .pending_blocking_pop(index)
            .expect("取消的是挂起的阻塞弹出");
        assert_eq!(
            self.sequencer_mut(index).expire(),
            Cancellation::Issued,
            "到期的阻塞弹出还没取消过等待"
        );
        self.model.request_cancel(unit, CancelCause::Expired);
        self.replay();
        self.resume_awake(index);
    }

    /// 对端关闭写方向：读取任务在同一次轮询里先看单元有没有完成，没有完成时单元不再等别的
    /// 连接，随即再轮询；已经完成的接着处理暂存的输入。
    fn half_close(&mut self, index: usize) {
        if self.sequencer(index).is_half_closed() {
            return;
        }
        if !self.sequencer(index).has_pending() {
            self.close_peer(index);
            return;
        }
        match self.poll_awake(index) {
            Poll::Ready(ReplyFate::Replied) => {
                self.close_peer(index);
                self.feed(index, &[]);
            }
            Poll::Ready(ReplyFate::Dropped) => unreachable!("对端关闭写方向之前回复不会丢弃"),
            Poll::Pending => {
                self.close_peer(index);
                self.resume_awake(index);
            }
        }
    }

    /// 序列器得知对端关闭了写方向；它取消了挂起的阻塞弹出的等待时，模型同样记下这第一次取消。
    fn close_peer(&mut self, index: usize) {
        if self.sequencer_mut(index).half_close() == Cancellation::Issued {
            let unit = self
                .pending_blocking_pop(index)
                .expect("取消的是挂起的阻塞弹出");
            self.model.request_cancel(unit, CancelCause::PeerClosed);
        }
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

    /// 期限到达，取消每个还没取消过的阻塞弹出的等待；没有这样的阻塞弹出时返回 `false`。
    fn cancel_blocking(&mut self) -> bool {
        let blocking: Vec<usize> = (0..self.connections.len())
            .filter(|&index| self.sequencer(index).wait_timeout().is_some())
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
                Expected::Preamble(preamble) => preamble.reply(),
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
                !live.sequencer.has_pending(),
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
