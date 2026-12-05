//! 一个核的服务：绑核的线程上，本核的事件循环、engine、输出闸门、连接名额与监听。

use std::cell::Cell;
use std::convert::Infallible;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use phantasm_core::cores::CoreId;
use phantasm_core::engine::{Engine, Message, PhysicalClock};
use phantasm_core::redis::ProtocolStats;

use super::connection;
use super::metrics::{ClusterMetrics, CoreMetricsInput};
use super::permits::ConnectionPermits;
use super::placement::CorePlacement;
use crate::config::{ConnectionLimits, ServerConfig};
use crate::net::TcpListener;
use crate::runtime::executor::{has_ready_tasks, spawn, yield_now};
use crate::runtime::group::Member;
use crate::runtime::mailbox::{CoreMailbox, Inbox, MailboxMonitor, MailboxSnapshot};
use crate::runtime::uring;
use crate::runtime::watermark_gate::WatermarkGate;
use crate::runtime::{EventLoop, EventLoopError};

const UNCLAIMED_CONNECTION_THRESHOLD: usize = 64;
const DELIVERY_CLOCK_STRIDE: usize = 32;
const DELIVERY_CONTENDED_QUOTA: Duration = Duration::from_micros(50);

/// 一个核停止服务的缘由。
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("无法建立事件循环：{0}")]
    Setup(#[source] io::Error),
    #[error("事件循环中止：{0}")]
    EventLoop(#[source] EventLoopError),
    #[error("accept 失败：{0}")]
    Accept(#[source] io::Error),
}

pub(super) struct CoreSetup {
    pub(super) placement: Option<CorePlacement>,
    pub(super) member: Member,
    pub(super) listener: TcpListener,
    pub(super) mailbox: Option<CoreMailbox<Message>>,
    pub(super) epoch: Instant,
    pub(super) config: Arc<ServerConfig>,
    pub(super) metrics: Arc<ClusterMetrics>,
}

/// 本核的状态，只在本核的线程上：engine 由收件、扫描任务与本核的连接共用，限额与输出闸门交给
/// 本核的每个连接。
struct CoreState {
    engine: Rc<Engine>,
    protocol_stats: Rc<ProtocolStats>,
    /// 本核的每个连接原样使用。
    limits: ConnectionLimits,
    /// 本核全部连接合计的输出占用，按均分到本核的份额放行。
    output: Rc<WatermarkGate>,
}

pub(super) fn run(setup: CoreSetup) -> Result<Infallible, CoreError> {
    let CoreSetup {
        placement,
        member,
        listener,
        mailbox,
        epoch,
        config,
        metrics,
    } = setup;
    let core = member.core();
    let _heap_guard = placement.and_then(|target| target.apply(core));

    let mut event_loop = EventLoop::join(&config.io_uring, member).map_err(CoreError::Setup)?;
    let (engine, inbox, mailbox_monitor) = match mailbox {
        None => (Engine::new(), None, None),
        Some(mailbox) => {
            let (mailbox, inbox) = mailbox.attach(&mut event_loop);
            let monitor = inbox.monitor();
            let clock = Rc::new(MonotonicClock { epoch });
            (
                Engine::with_mailbox(mailbox, clock, config.vll_bucket_bits),
                Some(inbox),
                Some(monitor),
            )
        }
    };
    let state = CoreState {
        engine: Rc::new(engine),
        protocol_stats: Rc::new(ProtocolStats::new()),
        limits: config.limits,
        output: Rc::new(WatermarkGate::new(config.core_output())),
    };
    let permits = ConnectionPermits::new(config.connection_permits(core.index()));
    let client_ids = Rc::new(ClientIds::new(core, config.cores));

    event_loop.set_round_observer({
        let engine = Rc::clone(&state.engine);
        let protocol_stats = Rc::clone(&state.protocol_stats);
        let output = Rc::clone(&state.output);
        let permits_monitor = permits.monitor();
        let client_ids = Rc::clone(&client_ids);
        move |now, event_loop_snapshot| {
            let updated_elapsed_nanos =
                u64::try_from(now.saturating_duration_since(epoch).as_nanos()).unwrap_or(u64::MAX);
            let mailbox_snapshot = mailbox_monitor
                .as_ref()
                .map_or_else(MailboxSnapshot::default, MailboxMonitor::snapshot);
            metrics.publish_core(
                core,
                &CoreMetricsInput {
                    updated_elapsed_nanos,
                    connected_clients: permits_monitor.connected(),
                    connections_accepted_total: client_ids.accepted(),
                    output_buffer_bytes: output.used(),
                    engine: engine.snapshot(),
                    protocol: protocol_stats.snapshot(),
                    mailbox: mailbox_snapshot,
                    uring: uring::snapshot(),
                    event_loop: event_loop_snapshot,
                },
            );
        }
    });

    let served = event_loop.block_on(serve(listener, state, permits, client_ids, inbox));
    let Err(error) = served.map_err(CoreError::EventLoop)?;
    Err(CoreError::Accept(error))
}

/// 收件任务把别的核的消息交给本核的 engine，扫描任务扫描本 shard 的 VLL，接受循环为本核接受
/// 连接。单核部署没有收件与扫描任务。
async fn serve(
    listener: TcpListener,
    state: CoreState,
    permits: ConnectionPermits,
    client_ids: Rc<ClientIds>,
    inbox: Option<Inbox<Message>>,
) -> io::Result<Infallible> {
    if let Some(inbox) = inbox {
        spawn(deliver_messages(Rc::clone(&state.engine), inbox)).detach();
        spawn(sweep_registrations(Rc::clone(&state.engine))).detach();
    }
    accept_loop(listener, state, permits, client_ids).await
}

async fn deliver_messages(engine: Rc<Engine>, mut inbox: Inbox<Message>) {
    loop {
        let mut stride = 0;
        let mut slice_start: Option<Instant> = None;
        while let Some((from, message)) = inbox.try_receive() {
            engine.receive(from, message);
            stride += 1;
            if stride == DELIVERY_CLOCK_STRIDE {
                stride = 0;
                if has_ready_tasks() {
                    let started = *slice_start.get_or_insert_with(Instant::now);
                    if started.elapsed() >= DELIVERY_CONTENDED_QUOTA {
                        slice_start = None;
                        yield_now().await;
                    }
                } else {
                    slice_start = None;
                }
            }
        }
        inbox.ready().await;
    }
}

/// 扫描任务：本 shard 需要扫描时，等这一轮其余的任务跑完再扫描一次，每轮至多一次。
async fn sweep_registrations(engine: Rc<Engine>) {
    loop {
        engine.until_sweep_needed().await;
        yield_now().await;
        engine.sweep();
    }
}

async fn accept_loop(
    listener: TcpListener,
    state: CoreState,
    mut connection_permits: ConnectionPermits,
    client_ids: Rc<ClientIds>,
) -> io::Result<Infallible> {
    tracing::info!(address = %listener.local_address(), "开始监听");
    let mut acceptor = listener.acceptor(UNCLAIMED_CONNECTION_THRESHOLD);

    loop {
        // 先占名额再取连接：名额用尽时停止取连接，背压交给 Acceptor 的阈值与内核
        // backlog。
        let permit = connection_permits.acquire().await;

        let stream = match acceptor.accept().await {
            Ok(stream) => stream,
            Err(error) if is_transient(&error) => {
                tracing::warn!(%error, "accept 暂时失败");
                continue;
            }
            Err(error) => return Err(error),
        };

        let client_id = client_ids.allocate();
        tracing::debug!(client_id, peer = ?stream.peer_address(), "接受连接");

        connection::serve(
            stream,
            permit,
            client_id,
            &state.engine,
            &state.protocol_stats,
            state.limits,
            &state.output,
        );
    }
}

fn is_transient(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EMFILE
                | libc::ENFILE
                | libc::ENOMEM
                | libc::ECONNABORTED
                | libc::EINTR
                | libc::EAGAIN
        )
    )
}

/// 排序键的物理时间：自各核共用的 `epoch` 起的微秒数。
struct MonotonicClock {
    epoch: Instant,
}

impl PhysicalClock for MonotonicClock {
    fn micros(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX)
    }
}

/// 客户端编号取“本核计数 × 核数 + 核号”：各核独立分配，全局不重复；单核时与连续计数一致。
struct ClientIds {
    /// 本核累计已分配的连接数。
    accepted: Cell<u64>,
    core: u64,
    cores: u64,
}

impl ClientIds {
    fn new(core: CoreId, cores: usize) -> Self {
        Self {
            accepted: Cell::new(0),
            core: core.index() as u64,
            cores: cores as u64,
        }
    }

    fn allocate(&self) -> u64 {
        let ordinal = self.accepted.get() + 1;
        self.accepted.set(ordinal);
        ordinal * self.cores + self.core
    }

    fn accepted(&self) -> u64 {
        self.accepted.get()
    }
}

#[cfg(test)]
mod tests {
    use phantasm_core::cores::CoreId;

    use super::ClientIds;

    #[test]
    fn client_ids_interleave_the_core_number() {
        let cores: Vec<_> = (0..3)
            .map(|core| ClientIds::new(CoreId::new(core), 3))
            .collect();
        let ids: Vec<u64> = (0..2)
            .flat_map(|_| cores.iter().map(ClientIds::allocate).collect::<Vec<_>>())
            .collect();
        assert_eq!(ids, [3, 4, 5, 6, 7, 8], "编号对核数取模即核号");
        assert!(cores.iter().all(|ids| ids.accepted() == 2));

        let single = ClientIds::new(CoreId::new(0), 1);
        assert_eq!(
            [single.allocate(), single.allocate()],
            [1, 2],
            "单核时与连续计数一致"
        );
        assert_eq!(single.accepted(), 2);
    }
}
