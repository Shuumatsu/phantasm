//! 同一线程上模拟的多核部署：N 个核共用一个模拟的网络，每核一个 engine 与一个手动的物理时钟，
//! 消息由驱动方逐条投递。测试构建里每次投递之后检查接收方的 VLL 不变量。

use std::rc::Rc;

use phantasm_cores::{CoreId, SimulatedNetwork};

#[cfg(test)]
use super::site::MessageKind;
use super::site::{ManualClock, Observed};
use super::{Elements, Engine, Message, Submitted, Unit};

/// 模拟部署默认的桶数，多到键几乎不落进同一个桶；少桶的部署经 [`Cores::with_bucket_bits`]
/// 建立。
pub const BUCKET_BITS: u32 = 16;

/// 同一线程上模拟的一组核。
pub struct Cores {
    network: Rc<SimulatedNetwork<Message>>,
    clocks: Box<[Rc<ManualClock>]>,
    engines: Box<[Engine]>,
}

impl Cores {
    /// 各核的物理时钟都从 0 起，由驱动方拨动；VLL 取默认的桶数。
    pub fn new(count: usize) -> Self {
        Self::with_bucket_bits(count, BUCKET_BITS)
    }

    /// 同 [`Self::new`]，各核的 VLL 有 `2^bucket_bits` 个桶，桶数的影响见
    /// [`Vll::new`](crate::vll::Vll::new)。
    pub fn with_bucket_bits(count: usize, bucket_bits: u32) -> Self {
        let network = SimulatedNetwork::new(count);
        let clocks: Box<[Rc<ManualClock>]> = (0..count)
            .map(|_| Rc::new(ManualClock::default()))
            .collect();
        let engines = clocks
            .iter()
            .enumerate()
            .map(|(core, clock)| engine_with(&network, core, Rc::clone(clock), bucket_bits))
            .collect();
        Self {
            network,
            clocks,
            engines,
        }
    }

    pub fn count(&self) -> usize {
        self.engines.len()
    }

    pub fn engine(&self, core: usize) -> &Engine {
        &self.engines[core]
    }

    /// `core` 号核的物理时钟：拨动它决定这个核此后取的排序键。
    pub fn clock(&self, core: usize) -> &ManualClock {
        &self.clocks[core]
    }

    pub fn network(&self) -> &SimulatedNetwork<Message> {
        &self.network
    }

    /// 投递 `from` 发往 `to` 的下一条消息，见 [`deliver`]。
    pub fn deliver(&self, from: usize, to: usize) -> Option<Observed> {
        deliver(&self.network, from, to, &self.engines[to])
    }

    /// 投递 `from` 发往 `to` 的全部消息，按投递的次序返回它们的种类。
    #[cfg(test)]
    pub(in crate::engine) fn deliver_kinds(&self, from: usize, to: usize) -> Vec<MessageKind> {
        std::iter::from_fn(|| Some(self.deliver(from, to)?.kind)).collect()
    }

    /// 逐条投递到网络上没有消息为止，投递引发的消息也一并投递。
    pub fn deliver_all(&self) {
        while let Some(&(from, to)) = self.network.busy_channels().first() {
            self.deliver(from.index(), to.index());
        }
    }

    /// 投递全部消息、扫描需要扫描的核，直到网络上没有消息，也没有核需要扫描。每次投递与扫描
    /// 之后检查接收方或扫描的核的 VLL 不变量。
    #[cfg(test)]
    pub(in crate::engine) fn settle(&self) {
        loop {
            self.deliver_all();
            let sweeping: Vec<&Engine> = self
                .engines
                .iter()
                .filter(|engine| engine.needs_sweep())
                .collect();
            if sweeping.is_empty() {
                return;
            }
            for engine in sweeping {
                engine.sweep();
                engine.check_invariants();
            }
        }
    }

    /// 网络上没有消息，每个核的队列为空，也没有待定单元、等待者与登记。
    pub fn are_quiescent(&self) -> bool {
        self.network.is_empty() && self.engines.iter().all(Engine::is_quiescent)
    }

    /// 每个核的 VLL 不变量都成立。
    #[cfg(test)]
    pub(crate) fn check_invariants(&self) {
        for engine in &self.engines {
            engine.check_invariants();
        }
    }
}

/// `network` 上 `core` 号核的 engine，物理时钟从 0 起，VLL 取默认的桶数。
pub fn engine_on(network: &Rc<SimulatedNetwork<Message>>, core: usize) -> Engine {
    engine_with(network, core, Rc::new(ManualClock::default()), BUCKET_BITS)
}

/// `network` 上 `core` 号核的 engine，物理时钟取 `clock`，VLL 有 `2^bucket_bits` 个桶。
fn engine_with(
    network: &Rc<SimulatedNetwork<Message>>,
    core: usize,
    clock: Rc<ManualClock>,
    bucket_bits: u32,
) -> Engine {
    Engine::with_mailbox(
        Rc::new(network.mailbox(CoreId::new(core))),
        clock,
        bucket_bits,
    )
}

/// 把 `from` 发往 `to` 的下一条消息交给 `to` 号核的 `engine`，测试构建里再检查它的 VLL 不变量：
/// 不变量定义在入口的边界上，投递是一次完整的入口。返回投递之前看到的种类与单元；通道为空时
/// 返回 `None`。
pub fn deliver(
    network: &SimulatedNetwork<Message>,
    from: usize,
    to: usize,
    engine: &Engine,
) -> Option<Observed> {
    let (from, to) = (CoreId::new(from), CoreId::new(to));
    let message = network.take(from, to)?;
    let observed = message.observe();
    engine.receive(from, message);
    #[cfg(test)]
    engine.check_invariants();
    Some(observed)
}

/// 向本核的列表 `key` 追加 `elements`：单元的键在本核，当场完成。
#[track_caller]
pub fn push(engine: &Engine, key: &[u8], elements: &[&[u8]]) {
    let mut unit = Unit::with_capacity(1);
    unit.push_back(key, Elements::Slices(elements));
    let Submitted::Ready(mut outcomes) = engine.submit(unit) else {
        panic!("应当当场给出结果")
    };
    outcomes.pushed().unwrap();
}
