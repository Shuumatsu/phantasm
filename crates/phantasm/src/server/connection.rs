//! 一条连接的读取与写出任务：读取任务接收请求交给序列器，管帧数预算、停驻与期限；写出任务把
//! 回复写进 socket。

use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::io;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

use phantasm_core::engine::Engine;
use phantasm_core::redis::wire::AssemblyError;
use phantasm_core::redis::{
    Cancellation, Processed, ProtocolStats, ReplyFate, Sequencer, write_error,
};
use phantasm_runtime::executor::{spawn, yield_now};
use phantasm_runtime::net::{Receiver, TcpStream};
use phantasm_runtime::timers::sleep_until;
use phantasm_runtime::uring::ProvidedBufferLease;
use phantasm_runtime::watermark_gate::WatermarkGate;

use super::outbox::{Aborted, HoldPolicy, Outbox};
use super::permits::ConnectionPermit;
use crate::config::ConnectionLimits;

/// 读取与写出任务共同持有；最后一个任务退出时归还名额，fd 在连接与它的全部操作结束后
/// 关闭。
struct Connection {
    client_id: u64,
    stream: TcpStream,
    outbox: Outbox,
    _permit: ConnectionPermit,
}

/// 写出必须独立于读取：读取任务会在输出空间、挂起的单元、接收上等待任意久，已产出的响应
/// 不能被这些等待拖住，否则客户端等响应、服务端等请求，形成死锁。`core_output` 是本核全部
/// 连接共用的输出闸门。
pub(super) fn serve(
    stream: TcpStream,
    permit: ConnectionPermit,
    client_id: u64,
    engine: &Rc<Engine>,
    protocol_stats: &Rc<ProtocolStats>,
    limits: ConnectionLimits,
    core_output: &Rc<WatermarkGate>,
) {
    let connection = Rc::new(Connection {
        client_id,
        stream,
        outbox: Outbox::new(limits.output, Rc::clone(core_output)),
        _permit: permit.into_connected(),
    });

    spawn(write_loop(Rc::clone(&connection))).detach();
    spawn(read_loop(
        connection,
        Rc::clone(engine),
        Rc::clone(protocol_stats),
        limits,
    ))
    .detach();
}

/// 读取任务停驻时等的是什么，据此选出交给 outbox 的 [`HoldPolicy`]：此前编码的回复先冲刷还是
/// 继续暂存。等输出额度的停驻归 [`Outbox::wait_for_room`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderWait {
    /// 对端的下一批字节：对端可能等回复才继续发。
    Peer,
    /// 别的连接：入队为等待者的阻塞弹出，可能一直等下去。
    OtherConnections,
    /// 事件循环的下一轮：轮末是连接之间的公平点，也是统一的冲刷点。
    NextRound,
    /// 不依赖任何连接的挂起单元：结果总会到齐，回复暂存到它完成。
    UnitCompletion,
}

impl ReaderWait {
    fn hold_policy(self) -> HoldPolicy {
        match self {
            Self::Peer | Self::OtherConnections | Self::NextRound => HoldPolicy::FlushBeforeParking,
            Self::UnitCompletion => HoldPolicy::HoldUntilCompletion,
        }
    }
}

/// 一帧当场回复之后，读取任务为什么不接着处理下一帧。
#[derive(Debug, PartialEq, Eq)]
enum Pause {
    /// 本轮的帧数预算用完：让出到事件循环的下一轮。
    Yield,
    /// 输出没有空间：等闸门放行。
    NoRoom,
}

enum PendingWake {
    Completed(ReplyFate),
    Expired,
    Received(io::Result<Option<ProvidedBufferLease>>),
    /// 单元入队成了等待者：下一次循环以等待者的身份停驻。
    BecameWaiter,
}

enum ReadEnd {
    PeerClosed,
    Rejected(AssemblyError),
    ReceiveFailed(io::Error),
    Aborted,
}

impl From<AssemblyError> for ReadEnd {
    fn from(error: AssemblyError) -> Self {
        Self::Rejected(error)
    }
}

impl From<Aborted> for ReadEnd {
    fn from(_: Aborted) -> Self {
        Self::Aborted
    }
}

async fn read_loop(
    connection: Rc<Connection>,
    engine: Rc<Engine>,
    protocol_stats: Rc<ProtocolStats>,
    limits: ConnectionLimits,
) {
    let Err(end) = Reader::new(&connection, &engine, protocol_stats, &limits)
        .run()
        .await;
    let Connection {
        client_id, outbox, ..
    } = &*connection;
    match end {
        ReadEnd::PeerClosed => outbox.finish_reading(),
        ReadEnd::Rejected(error) => {
            tracing::debug!(client_id, %error, "请求被拒，回复后关闭连接");
            write_error(outbox, &error);
            outbox.finish_reading();
        }
        ReadEnd::ReceiveFailed(error) => {
            tracing::debug!(client_id, %error, "接收失败，中止连接");
            outbox.abort();
        }
        ReadEnd::Aborted => {}
    }
}

struct Reader<'connection> {
    receiver: Receiver,
    sequencer: Sequencer<'connection>,
    outbox: &'connection Outbox,
    frames_per_poll: usize,
}

impl<'connection> Reader<'connection> {
    fn new(
        connection: &'connection Connection,
        engine: &'connection Engine,
        protocol_stats: Rc<ProtocolStats>,
        limits: &ConnectionLimits,
    ) -> Self {
        Self {
            receiver: connection
                .stream
                .receiver(limits.unclaimed_buffer_threshold),
            sequencer: Sequencer::new(
                engine,
                protocol_stats,
                connection.client_id,
                limits.transaction_queue,
                limits.unprocessed_input_limit,
            ),
            outbox: &connection.outbox,
            frames_per_poll: limits.max_frames_per_poll,
        }
    }

    async fn run(&mut self) -> Result<Infallible, ReadEnd> {
        loop {
            // 先等输出空间再取数据：不取则待取 buffer 到阈值后接收停止，TCP 窗口关闭，
            // 背压传到客户端。
            self.outbox.wait_for_room().await?;
            let buffer = self.receive().await?;

            // 装配器拷走未消费的字节，buffer 立即归还池，不在后面的等待期间被钉住。
            let mut processed = self.feed(&buffer)?;
            drop(buffer);

            loop {
                match processed {
                    Processed::Exhausted => break,
                    Processed::Paused(Pause::Yield) => {
                        self.outbox
                            .reader_waits(ReaderWait::NextRound.hold_policy(), yield_now())
                            .await?;
                    }
                    Processed::Paused(Pause::NoRoom) => {}
                    Processed::Awaiting => self.wait_for_reply().await?,
                }
                self.outbox.wait_for_room().await?;
                processed = self.feed(&[])?;
            }
        }
    }

    async fn receive(&mut self) -> Result<ProvidedBufferLease, ReadEnd> {
        if self.sequencer.is_half_closed() {
            return Err(ReadEnd::PeerClosed);
        }
        received(
            self.outbox
                .reader_waits(ReaderWait::Peer.hold_policy(), self.receiver.receive())
                .await?,
        )
    }

    fn feed(&mut self, input: &[u8]) -> Result<Processed<Pause>, AssemblyError> {
        let outbox = self.outbox;
        let mut frames_left = self.frames_per_poll;
        self.sequencer
            .feed(input, outbox, || pace(outbox, &mut frames_left))
    }

    /// 单元完成、期限到达、接收结束以任何次序就绪；同一次轮询先看单元有没有完成，完成先于取消。
    /// 期限与对端关闭只交给序列器取消等待，回复仍等句柄完成时写入。
    ///
    /// 只有入队了等待者的阻塞弹出在等待期间继续接收并暂存字节：它在等别的连接，可能一直等下去，
    /// 不接收就看不到对端关闭，断开的客户端会一直占着等待者与名额。其余单元的结果总会到齐，等待
    /// 期间停止接收，背压传到客户端。没有当场定下的阻塞弹出在入队等待者时唤醒读取任务，所以每次
    /// 循环都重新判定等的是什么：等待不依赖别的连接的单元完成期间此前的回复暂存，成为等待者之后
    /// 以等待者的身份停驻，此前的回复先冲刷。对端关闭写方向之后不再接收。
    async fn wait_for_reply(&mut self) -> Result<(), ReadEnd> {
        let mut timer = self
            .sequencer
            .wait_timeout()
            .and_then(|timeout| timeout.deadline_from(Instant::now()))
            .map(sleep_until);
        loop {
            let waits_for = if self.sequencer.waits_for_other_connections() {
                ReaderWait::OtherConnections
            } else {
                ReaderWait::UnitCompletion
            };
            let wake = {
                let outbox = self.outbox;
                let sequencer = &mut self.sequencer;
                let mut receiving = pin!(self.receiver.receive());
                let waiting = poll_fn(|context| {
                    if let Poll::Ready(fate) = sequencer.poll_reply(context, outbox) {
                        return Poll::Ready(PendingWake::Completed(fate));
                    }
                    if let Some(timer) = &mut timer
                        && Pin::new(timer).poll(context).is_ready()
                    {
                        return Poll::Ready(PendingWake::Expired);
                    }
                    match waits_for {
                        ReaderWait::UnitCompletion if sequencer.waits_for_other_connections() => {
                            Poll::Ready(PendingWake::BecameWaiter)
                        }
                        ReaderWait::OtherConnections if !sequencer.is_half_closed() => {
                            receiving.as_mut().poll(context).map(PendingWake::Received)
                        }
                        _ => Poll::Pending,
                    }
                });
                outbox
                    .reader_waits(waits_for.hold_policy(), waiting)
                    .await?
            };
            match wake {
                PendingWake::Completed(ReplyFate::Replied) => return Ok(()),
                PendingWake::Completed(ReplyFate::Dropped) => {
                    return Err(ReadEnd::PeerClosed);
                }
                PendingWake::BecameWaiter => {}
                PendingWake::Expired => {
                    timer = None;
                    // 取消算不算数由序列器记着，读取任务接下来照样等回复。
                    let _ = self.sequencer.expire();
                }
                PendingWake::Received(result) => match received(result) {
                    Ok(buffer) => self.sequencer.stash(&buffer)?,
                    Err(ReadEnd::PeerClosed) => {
                        if self.sequencer.half_close() == Cancellation::Issued {
                            timer = None;
                        }
                    }
                    Err(end) => return Err(end),
                },
            }
        }
    }
}

fn received(
    result: io::Result<Option<ProvidedBufferLease>>,
) -> Result<ProvidedBufferLease, ReadEnd> {
    match result {
        Ok(Some(buffer)) => Ok(buffer),
        Ok(None) => Err(ReadEnd::PeerClosed),
        Err(error) => Err(ReadEnd::ReceiveFailed(error)),
    }
}

/// 一帧当场回复之后：输出没有空间就停下，否则扣一帧预算，预算用完就让出。
fn pace(outbox: &Outbox, frames_left: &mut usize) -> ControlFlow<Pause> {
    if !outbox.has_room() {
        return ControlFlow::Break(Pause::NoRoom);
    }
    *frames_left -= 1;
    if *frames_left == 0 {
        return ControlFlow::Break(Pause::Yield);
    }
    ControlFlow::Continue(())
}

async fn write_loop(connection: Rc<Connection>) {
    let Connection {
        client_id,
        stream,
        outbox,
        ..
    } = &*connection;
    if let Err(error) = write_responses(stream, outbox).await {
        tracing::debug!(client_id, %error, "发送失败，中止连接");
        outbox.abort();
    }
}

async fn write_responses(stream: &TcpStream, outbox: &Outbox) -> io::Result<()> {
    while let Some(chunk) = outbox.next_to_send().await {
        // 同一时刻至多一个在飞的 send，否则短写会让字节乱序。中止时 drop 这次 send，
        // 未完成的发送随之取消。
        let Ok((sent, _)) = outbox.writer_waits(stream.send(chunk)).await else {
            return Ok(());
        };
        match sent? {
            // 不当作失败会死循环。
            0 => return Err(io::ErrorKind::WriteZero.into()),
            sent => outbox.confirm_sent(sent),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io::{Read, Write};
    use std::net::{Shutdown, SocketAddr};
    use std::pin::pin;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use phantasm_core::engine::simulated::{deliver, engine_on, push};
    use phantasm_core::engine::{MessageKind, key_on};
    use phantasm_core::redis::ReplySink;
    use phantasm_cores::SimulatedNetwork;
    use phantasm_runtime::EventLoop;
    use phantasm_runtime::executor::spawn;
    use phantasm_runtime::net::{TcpListener, TcpStream};
    use phantasm_runtime::testing::{eventually, spin_until};
    use phantasm_runtime::timers::sleep_until;
    use phantasm_runtime::uring::{IoUringConfig, tracked_operation_count};
    use phantasm_runtime::watermark_gate::{WatermarkGate, Watermarks};
    use socket2::{Domain, Socket, Type};

    use super::{
        Connection, Engine, HoldPolicy, Outbox, Pause, Processed, ProtocolStats, Reader,
        ReaderWait, Sequencer, pace, serve, write_responses,
    };
    use crate::config::{ConnectionLimits, ServerConfig};
    use crate::server::permits::{ConnectionPermit, ConnectionPermits};

    const BLOCKING_POP: &[u8] = b"*3\r\n$5\r\nBLPOP\r\n$4\r\nlist\r\n$1\r\n0\r\n";

    fn outbox(connection_limit: usize) -> Outbox {
        Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::new(WatermarkGate::new(
                Watermarks::new(1 << 24, 1 << 23).unwrap(),
            )),
        )
    }

    /// 默认配置下单核服务里连接取用的一切。
    struct Core {
        engine: Rc<Engine>,
        protocol_stats: Rc<ProtocolStats>,
        limits: ConnectionLimits,
        output: Rc<WatermarkGate>,
    }

    impl Core {
        fn new(engine: Engine) -> Self {
            let config = ServerConfig {
                cores: 1,
                ..ServerConfig::default()
            };
            Self {
                engine: Rc::new(engine),
                protocol_stats: Rc::new(ProtocolStats::new()),
                limits: config.limits,
                output: Rc::new(WatermarkGate::new(config.core_output())),
            }
        }

        fn serve(&self, stream: TcpStream, permit: ConnectionPermit) {
            serve(
                stream,
                permit,
                1,
                &self.engine,
                &self.protocol_stats,
                self.limits,
                &self.output,
            );
        }
    }

    /// 已经写进 `outbox`、还没交给写出任务的回复，不论有没有请求冲刷。
    fn unsent(outbox: &Outbox) -> Vec<u8> {
        outbox.flush();
        taken(outbox).unwrap_or_default()
    }

    /// 写出任务此刻能取走的回复；没有冲刷请求时为 `None`。
    fn taken(outbox: &Outbox) -> Option<Vec<u8>> {
        match pin!(outbox.next_to_send()).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Some(chunk)) => Some(chunk.to_vec()),
            Poll::Ready(None) => panic!("outbox 不该已经结束"),
            Poll::Pending => None,
        }
    }

    /// 只有读取任务的连接：回复留在 outbox 里由测试取走。
    fn spawn_reader_only(stream: TcpStream, core: &Core) -> Rc<Connection> {
        let connection = Rc::new(Connection {
            client_id: 1,
            stream,
            outbox: Outbox::new(
                Watermarks::new(1 << 20, 1 << 19).unwrap(),
                Rc::clone(&core.output),
            ),
            _permit: acquire_now(&mut ConnectionPermits::new(1)),
        });
        spawn({
            let connection = Rc::clone(&connection);
            let engine = Rc::clone(&core.engine);
            let protocol_stats = Rc::clone(&core.protocol_stats);
            let limits = core.limits;
            async move {
                let Err(_end) = Reader::new(&connection, &engine, protocol_stats, &limits)
                    .run()
                    .await;
            }
        })
        .detach();
        connection
    }

    /// 发出 `pipeline` 之后保持连接，直到测试放行：读取任务不能靠对端关闭来冲刷。
    fn spawn_holding_client(
        address: SocketAddr,
        pipeline: Vec<u8>,
    ) -> (mpsc::Receiver<()>, mpsc::Sender<()>, thread::JoinHandle<()>) {
        let (written, pipeline_written) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let client = thread::spawn(move || {
            let mut connection = std::net::TcpStream::connect(address).unwrap();
            connection.write_all(&pipeline).unwrap();
            written.send(()).unwrap();
            released.recv().unwrap();
        });
        (pipeline_written, release, client)
    }

    #[test]
    fn a_non_waiter_pending_holds_earlier_replies_for_one_send() {
        let network = SimulatedNetwork::new(2);
        let remote = engine_on(&network, 1);
        let key = key_on(2, 1, "key");

        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let pipeline = [
            b"*1\r\n$4\r\nPING\r\n".to_vec(),
            format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).into_bytes(),
            b"*1\r\n$4\r\nPING\r\n".to_vec(),
        ]
        .concat();
        let (pipeline_written, release, client) =
            spawn_holding_client(listener.local_address(), pipeline);

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        event_loop
            .block_on(async move {
                let core = Core::new(engine_on(&network, 0));
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &core);
                eventually(|| pipeline_written.try_recv().is_ok()).await;
                spin_until(|| !network.is_empty()).await;

                assert_eq!(
                    taken(&connection.outbox),
                    None,
                    "等远端单元完成期间，此前的回复暂存"
                );
                assert_eq!(core.output.used(), b"+PONG\r\n".len());

                assert_eq!(
                    deliver(&network, 0, 1, &remote).map(|observed| observed.kind),
                    Some(MessageKind::Execute)
                );
                assert_eq!(
                    deliver(&network, 1, 0, &core.engine).map(|observed| observed.kind),
                    Some(MessageKind::Executed)
                );
                spin_until(|| taken(&connection.outbox).is_some()).await;
                assert_eq!(
                    taken(&connection.outbox).as_deref(),
                    Some(&b"+PONG\r\n_\r\n+PONG\r\n"[..]),
                    "远端回复与其前后的本地回复合成一次 send"
                );

                release.send(()).unwrap();
                spin_until(|| tracked_operation_count() == 0).await;
            })
            .unwrap();
        client.join().unwrap();
    }

    #[test]
    fn a_waiter_flushes_earlier_replies_before_waiting() {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let pipeline = [&b"*1\r\n$4\r\nPING\r\n"[..], BLOCKING_POP].concat();
        let (_pipeline_written, release, client) =
            spawn_holding_client(listener.local_address(), pipeline);

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        event_loop
            .block_on(async move {
                let core = Core::new(Engine::new());
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &core);
                spin_until(|| taken(&connection.outbox).is_some()).await;
                assert_eq!(
                    taken(&connection.outbox).as_deref(),
                    Some(&b"+PONG\r\n"[..]),
                    "等待者可能一直等下去，此前的回复先走"
                );
                assert!(!core.engine.is_quiescent(), "阻塞弹出仍在等待");

                release.send(()).unwrap();
                spin_until(|| tracked_operation_count() == 0).await;
            })
            .unwrap();
        client.join().unwrap();
    }

    #[test]
    fn exhausted_input_flushes_before_receiving() {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let pipeline = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI".to_vec();
        let (_pipeline_written, release, client) =
            spawn_holding_client(listener.local_address(), pipeline);

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        event_loop
            .block_on(async move {
                let core = Core::new(Engine::new());
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &core);
                spin_until(|| taken(&connection.outbox).is_some()).await;
                assert_eq!(
                    taken(&connection.outbox).as_deref(),
                    Some(&b"+PONG\r\n"[..]),
                    "装配缓冲里的半个帧只是提示，等对端之前先冲刷"
                );

                release.send(()).unwrap();
                spin_until(|| tracked_operation_count() == 0).await;
            })
            .unwrap();
        client.join().unwrap();
    }

    /// 像读取任务一样处理 `pipeline`：每帧当场回复之后按 [`pace`] 决定是否接着处理。返回当场
    /// 回复的帧数与停下的缘由。
    fn process(
        engine: &Engine,
        pipeline: &[u8],
        outbox: &Outbox,
        frames_per_poll: usize,
    ) -> (usize, Processed<Pause>) {
        let limits = ConnectionLimits::default();
        let mut sequencer = Sequencer::new(
            engine,
            Rc::new(ProtocolStats::new()),
            1,
            limits.transaction_queue,
            limits.unprocessed_input_limit,
        );
        let mut frames_left = frames_per_poll;
        let mut replied = 0;
        let processed = sequencer
            .feed(pipeline, outbox, || {
                replied += 1;
                pace(outbox, &mut frames_left)
            })
            .unwrap();
        (replied, processed)
    }

    #[test]
    fn every_reader_wait_but_unit_completion_flushes_before_parking() {
        for on in [
            ReaderWait::Peer,
            ReaderWait::OtherConnections,
            ReaderWait::NextRound,
            ReaderWait::UnitCompletion,
        ] {
            assert_eq!(
                on.hold_policy() == HoldPolicy::FlushBeforeParking,
                on != ReaderWait::UnitCompletion,
                "{on:?}"
            );
        }
    }

    #[test]
    fn the_frame_budget_yields_after_a_fixed_number_of_frames() {
        let pipeline = b"*2\r\n$3\r\nGET\r\n$6\r\nabsent\r\n".repeat(10);
        let engine = Engine::new();
        assert_eq!(
            process(&engine, &pipeline, &outbox(1 << 20), 4),
            (4, Processed::Paused(Pause::Yield))
        );
    }

    #[test]
    fn a_full_outbox_stops_before_the_next_frame() {
        // 每条 `+PONG\r\n` 7 字节，第二条就越过 8 字节的额度。
        let pipeline = b"*1\r\n$4\r\nPING\r\n".repeat(10);
        let engine = Engine::new();
        assert_eq!(
            process(&engine, &pipeline, &outbox(8), 64),
            (2, Processed::Paused(Pause::NoRoom))
        );
    }

    fn acquire_now(permits: &mut ConnectionPermits) -> ConnectionPermit {
        let Poll::Ready(permit) = Box::pin(permits.acquire())
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("应当有空闲连接名额");
        };
        permit
    }

    fn spawn_stalled_client(address: SocketAddr) -> (mpsc::Sender<()>, thread::JoinHandle<usize>) {
        let (start_reading, reading_started) = mpsc::channel::<()>();
        let client = thread::spawn(move || {
            let socket = Socket::new(Domain::for_address(address), Type::STREAM, None).unwrap();
            socket.set_recv_buffer_size(4096).unwrap();
            socket.connect(&address.into()).unwrap();
            let mut connection = std::net::TcpStream::from(socket);
            reading_started.recv().unwrap();
            connection
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut received = Vec::new();
            connection
                .read_to_end(&mut received)
                .expect("服务端应当关闭连接而不是让客户端超时");
            received.len()
        });
        (start_reading, client)
    }

    #[test]
    fn aborting_releases_a_writer_stuck_on_a_send() {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let (start_reading, client) = spawn_stalled_client(listener.local_address());

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        let response_length = event_loop
            .block_on(async move {
                let stream = listener.acceptor(1).accept().await.unwrap();
                spin_until(|| tracked_operation_count() == 0).await;
                let core_output = Rc::new(WatermarkGate::new(
                    Watermarks::new(1 << 30, 1 << 29).unwrap(),
                ));
                let connection = Rc::new(Connection {
                    client_id: 1,
                    stream,
                    outbox: Outbox::new(
                        Watermarks::new(1 << 30, 1 << 29).unwrap(),
                        Rc::clone(&core_output),
                    ),
                    _permit: acquire_now(&mut ConnectionPermits::new(1)),
                });
                connection
                    .outbox
                    .reply(|encoder| encoder.bulk_string(&vec![b'x'; 16 << 20]));
                connection.outbox.flush();
                let response_length = core_output.used();

                let writer = spawn({
                    let connection = Rc::clone(&connection);
                    async move { write_responses(&connection.stream, &connection.outbox).await }
                });
                sleep_until(Instant::now() + Duration::from_millis(200)).await;
                assert!(!writer.is_finished(), "客户端不读，发送卡在内核里");
                assert_eq!(tracked_operation_count(), 1);

                connection.outbox.abort();
                spin_until(|| writer.is_finished()).await;
                assert!(writer.await.is_ok(), "中止之后写出任务正常退出");

                drop(connection);
                spin_until(|| tracked_operation_count() == 0).await;
                assert_eq!(core_output.used(), 0);
                start_reading.send(()).unwrap();
                response_length
            })
            .unwrap();

        assert!(
            client.join().unwrap() < response_length,
            "中止之后剩余的响应不再写出"
        );
    }

    #[test]
    fn a_half_close_cancels_a_blocking_pop_and_drops_its_reply() {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let address = listener.local_address();
        let client = thread::spawn(move || {
            let mut connection = std::net::TcpStream::connect(address).unwrap();
            connection
                .write_all(&[BLOCKING_POP, b"*1\r\n$4\r\nPING\r\n"].concat())
                .unwrap();
            connection.shutdown(Shutdown::Write).unwrap();
            connection
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut received = Vec::new();
            connection
                .read_to_end(&mut received)
                .expect("服务端应当关闭连接而不是让客户端超时");
            received
        });

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        let after_disconnect = event_loop
            .block_on(async move {
                let core = Core::new(Engine::new());
                let mut permits = ConnectionPermits::new(1);
                let permit = permits.acquire().await;
                let stream = listener.acceptor(1).accept().await.unwrap();
                core.serve(stream, permit);
                // 读取与写出任务都退出、连接析构之后，名额才归还。
                drop(permits.acquire().await);
                spin_until(|| tracked_operation_count() == 0).await;

                let pipeline = [
                    &b"*3\r\n$5\r\nRPUSH\r\n$4\r\nlist\r\n$1\r\nx\r\n"[..],
                    b"*2\r\n$4\r\nLPOP\r\n$4\r\nlist\r\n",
                ]
                .concat();
                let outbox = outbox(1 << 20);
                assert_eq!(
                    process(&core.engine, &pipeline, &outbox, 64),
                    (2, Processed::Exhausted)
                );
                unsent(&outbox)
            })
            .unwrap();

        assert!(
            client.join().unwrap().is_empty(),
            "对端关闭写方向取消了阻塞弹出，它的回复丢弃，此后的请求也不再处理"
        );
        assert_eq!(
            after_disconnect, b":1\r\n$1\r\nx\r\n",
            "取消的等待者已经出队，元素留在列表里"
        );
    }

    #[test]
    fn a_remote_blocking_pop_that_pops_on_its_shard_replies_to_a_half_closed_peer() {
        let network = SimulatedNetwork::new(2);
        let remote = engine_on(&network, 1);
        let list = key_on(2, 1, "list");
        push(&remote, list.as_bytes(), &[b"x"]);

        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let address = listener.local_address();
        let pipeline = [
            format!(
                "*3\r\n$5\r\nBLPOP\r\n${}\r\n{list}\r\n$1\r\n0\r\n",
                list.len()
            )
            .into_bytes(),
            b"*1\r\n$4\r\nPING\r\n".to_vec(),
        ]
        .concat();
        let (closed, half_closed) = mpsc::channel();
        let client = thread::spawn(move || {
            let mut connection = std::net::TcpStream::connect(address).unwrap();
            connection.write_all(&pipeline).unwrap();
            connection.shutdown(Shutdown::Write).unwrap();
            closed.send(()).unwrap();
            connection
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut received = Vec::new();
            connection
                .read_to_end(&mut received)
                .expect("服务端应当关闭连接而不是让客户端超时");
            received
        });

        let mut event_loop = EventLoop::new(&IoUringConfig::default()).unwrap();
        event_loop
            .block_on(async move {
                let core = Core::new(engine_on(&network, 0));
                let mut permits = ConnectionPermits::new(1);
                let permit = permits.acquire().await;
                let stream = listener.acceptor(1).accept().await.unwrap();
                core.serve(stream, permit);
                eventually(|| half_closed.try_recv().is_ok()).await;
                // 接收结束之后读取任务先于本任务被调度：它已经看到对端关闭，Pop 才到。
                spin_until(|| !network.is_empty() && tracked_operation_count() == 0).await;

                assert_eq!(
                    deliver(&network, 0, 1, &remote).map(|observed| observed.kind),
                    Some(MessageKind::PopFrontOrWait)
                );
                assert_eq!(
                    deliver(&network, 1, 0, &core.engine).map(|observed| observed.kind),
                    Some(MessageKind::Pop)
                );
                drop(permits.acquire().await);
                assert!(network.is_empty() && core.engine.is_quiescent());
            })
            .unwrap();

        assert_eq!(
            String::from_utf8_lossy(&client.join().unwrap()),
            format!("*2\r\n${}\r\n{list}\r\n$1\r\nx\r\n+PONG\r\n", list.len()),
            "shard 上当场弹出的元素照常回复，之后的请求照常处理，与键在本核时一样"
        );
    }
}
