//! 一个核的服务：绑核的线程上，本核的事件循环、engine、输出闸门、连接名额与监听。

use std::convert::Infallible;
use std::io;
use std::mem;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use super::connection;
use super::permits::ConnectionPermits;
use crate::config::{ConnectionLimits, ServerConfig};
use crate::engine::{Engine, Message, PhysicalClock};
use crate::net::TcpListener;
use crate::runtime::cores::CoreId;
use crate::runtime::executor::{spawn, yield_now};
use crate::runtime::group::Member;
use crate::runtime::mailbox::{CoreMailbox, Inbox};
use crate::runtime::watermark_gate::WatermarkGate;
use crate::runtime::{EventLoop, EventLoopError};

/// 每个核的多发 accept 在待取连接到达此值时被取消，取尽之后才重新提交，其余连接留在 backlog。它只
/// 触发停止：取消生效之前内核一次进入就可能取完 backlog，待取连接以此值加一个 backlog 为界。待取
/// 连接已经占着 fd，所以一个核打开的连接 fd 可能超过它的连接名额。
const UNCLAIMED_CONNECTION_THRESHOLD: usize = 64;

/// 收件任务每次轮询至多交给 engine 的消息数。
const MESSAGES_PER_POLL: usize = 256;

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

/// 一个核启动所需的一切：在启动服务的线程上备好，移到这个核的线程上。
pub(super) struct CoreSetup {
    /// 绑定的 CPU；取不到可用的 CPU 时不绑。
    pub(super) cpu: Option<usize>,
    pub(super) member: Member,
    pub(super) listener: TcpListener,
    /// 单核部署没有邮箱。
    pub(super) mailbox: Option<CoreMailbox<Message>>,
    /// 各核排序键的物理时间共用的起点。
    pub(super) epoch: Instant,
    pub(super) config: Arc<ServerConfig>,
}

/// 本核的状态，只在本核的线程上：engine 由收件、扫描任务与本核的连接共用，限额与输出闸门交给
/// 本核的每个连接。
struct CoreState {
    engine: Rc<Engine>,
    /// 本核的每个连接原样使用。
    limits: ConnectionLimits,
    /// 本核全部连接合计的输出占用，按均分到本核的份额放行。
    output: Rc<WatermarkGate>,
}

/// 在当前线程上运行一个核，直到出错。
pub(super) fn run(setup: CoreSetup) -> Result<Infallible, CoreError> {
    let CoreSetup {
        cpu,
        member,
        listener,
        mailbox,
        epoch,
        config,
    } = setup;
    let core = member.core();
    if let Some(cpu) = cpu
        && let Err(error) = pin_current_thread(cpu)
    {
        tracing::warn!(%core, cpu, %error, "无法绑核");
    }

    let mut event_loop = EventLoop::join(&config.io_uring, member).map_err(CoreError::Setup)?;
    let (engine, inbox) = match mailbox {
        None => (Engine::new(), None),
        Some(mailbox) => {
            let (mailbox, inbox) = mailbox.attach(&mut event_loop);
            let clock = Rc::new(MonotonicClock { epoch });
            (
                Engine::with_mailbox(mailbox, clock, config.vll_bucket_bits),
                Some(inbox),
            )
        }
    };
    let state = CoreState {
        engine: Rc::new(engine),
        limits: config.limits,
        output: Rc::new(WatermarkGate::new(config.core_output())),
    };
    let permits = ConnectionPermits::new(config.connection_permits(core.index()));
    let client_ids = ClientIds::new(core, config.cores);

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
    client_ids: ClientIds,
    inbox: Option<Inbox<Message>>,
) -> io::Result<Infallible> {
    if let Some(inbox) = inbox {
        spawn(deliver_messages(Rc::clone(&state.engine), inbox)).detach();
        spawn(sweep_registrations(Rc::clone(&state.engine))).detach();
    }
    accept_loop(listener, state, permits, client_ids).await
}

/// 收件任务：把别的核发来的消息逐条交给本核的 engine；每次轮询至多一批，其余让到下一轮，不饿死
/// 连接任务。
async fn deliver_messages(engine: Rc<Engine>, mut inbox: Inbox<Message>) {
    // 计数只在让出时清零：有消息时 `ready` 当场完成，不结束这次轮询。
    let mut taken = 0;
    loop {
        while let Some((from, message)) = inbox.try_receive() {
            engine.receive(from, message);
            taken += 1;
            if taken == MESSAGES_PER_POLL {
                taken = 0;
                yield_now().await;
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
    mut client_ids: ClientIds,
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
    /// 本核下一个连接的计数，从 1 开始。
    next: u64,
    core: u64,
    cores: u64,
}

impl ClientIds {
    fn new(core: CoreId, cores: usize) -> Self {
        Self {
            next: 1,
            core: core.index() as u64,
            cores: cores as u64,
        }
    }

    fn allocate(&mut self) -> u64 {
        let id = self.next * self.cores + self.core;
        self.next += 1;
        id
    }
}

/// 调用线程允许运行的 CPU，按编号升序：各核的线程由它创建，继承这个范围。取不到时为空，各核的
/// 线程不绑核。
pub(super) fn allowed_cpus() -> Vec<usize> {
    let mut set = empty_cpu_set();
    // SAFETY: 传入的大小就是 `set` 的大小，内核只写这块内存；0 表示当前线程。
    if unsafe { libc::sched_getaffinity(0, mem::size_of_val(&set), &mut set) } != 0 {
        tracing::warn!(error = %io::Error::last_os_error(), "取不到可用的 CPU，各核不绑核");
        return Vec::new();
    }
    (0..libc::CPU_SETSIZE as usize)
        // SAFETY: 下标在位图的范围之内。
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect()
}

fn pin_current_thread(cpu: usize) -> io::Result<()> {
    let mut set = empty_cpu_set();
    // SAFETY: `cpu` 取自 `allowed_cpus`，在位图的范围之内。
    unsafe { libc::CPU_SET(cpu, &mut set) };
    // SAFETY: 传入的大小就是 `set` 的大小；0 表示当前线程。
    if unsafe { libc::sched_setaffinity(0, mem::size_of_val(&set), &set) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn empty_cpu_set() -> libc::cpu_set_t {
    // SAFETY: `cpu_set_t` 是位图，全零就是空集。
    unsafe { mem::zeroed() }
}

#[cfg(test)]
mod tests {
    use super::ClientIds;
    use crate::runtime::cores::CoreId;

    #[test]
    fn client_ids_interleave_the_core_number() {
        let mut cores: Vec<_> = (0..3)
            .map(|core| ClientIds::new(CoreId::new(core), 3))
            .collect();
        let ids: Vec<u64> = (0..2)
            .flat_map(|_| {
                cores
                    .iter_mut()
                    .map(ClientIds::allocate)
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, [3, 4, 5, 6, 7, 8], "编号对核数取模即核号");

        let mut single = ClientIds::new(CoreId::new(0), 1);
        assert_eq!(
            [single.allocate(), single.allocate()],
            [1, 2],
            "单核时与连续计数一致"
        );
    }
}
