use std::cell::Cell;
use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::io;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Instant;

use super::outbox::{Aborted, Outbox, ReaderWait};
use crate::config::Limits;
use crate::engine::Engine;
use crate::net::{Receiver, TcpStream};
use crate::redis::wire::{AssemblyError, RequestAssembler, RequestFrame};
use crate::redis::{Completion, Handled, PendingReply, Session, handle_request, write_error};
use crate::runtime::executor::{spawn, yield_now};
use crate::runtime::timers::sleep_until;
use crate::runtime::uring::ProvidedBufferLease;
use crate::runtime::watermark_gate::{WatermarkGate, Watermarks};

pub struct ServerState {
    engine: Engine,
    limits: Limits,
    /// 本核全部连接合计的输出占用，按均分到本核的份额放行。
    core_output: Rc<WatermarkGate>,
}

impl ServerState {
    pub fn new(limits: Limits, core_output: Watermarks, engine: Engine) -> Self {
        Self {
            engine,
            limits,
            core_output: Rc::new(WatermarkGate::new(core_output)),
        }
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }
}

pub struct ConnectionPermits {
    shared: Rc<PermitState>,
}

struct PermitState {
    free: Cell<usize>,
    waker: Cell<Option<Waker>>,
}

impl ConnectionPermits {
    pub fn new(permits: usize) -> Self {
        Self {
            shared: Rc::new(PermitState {
                free: Cell::new(permits),
                waker: Cell::new(None),
            }),
        }
    }

    /// `&mut self` 保证最多一位等待者，所以只需一个 waker 槽位。
    pub async fn acquire(&mut self) -> ConnectionPermit {
        poll_fn(|context| {
            let free = self.shared.free.get();
            if free == 0 {
                self.shared.waker.set(Some(context.waker().clone()));
                return Poll::Pending;
            }
            self.shared.free.set(free - 1);
            self.shared.waker.take();
            Poll::Ready(ConnectionPermit {
                shared: Rc::clone(&self.shared),
            })
        })
        .await
    }
}

pub struct ConnectionPermit {
    shared: Rc<PermitState>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.shared.free.set(
            self.shared
                .free
                .get()
                .checked_add(1)
                .expect("连接名额计数溢出"),
        );
        if let Some(waker) = self.shared.waker.take() {
            waker.wake();
        }
    }
}

/// 读取与写出任务共同持有；最后一个任务退出时归还名额，fd 在连接与它的全部操作结束后
/// 关闭。
struct Connection {
    client_id: u64,
    stream: TcpStream,
    outbox: Outbox,
    _permit: ConnectionPermit,
}

/// 写出必须独立于读取：读取任务会在输出空间、挂起的单元、接收上等待任意久，已产出的响应
/// 不能被这些等待拖住，否则客户端等响应、服务端等请求，形成死锁。
pub fn serve(stream: TcpStream, permit: ConnectionPermit, client_id: u64, state: &Rc<ServerState>) {
    let output = state.limits.per_connection_output;
    let connection = Rc::new(Connection {
        client_id,
        stream,
        outbox: Outbox::new(output, Rc::clone(&state.core_output)),
        _permit: permit,
    });

    spawn(write_loop(Rc::clone(&connection))).detach();
    spawn(read_loop(connection, Rc::clone(state))).detach();
}

enum Pause<'engine> {
    Yield,
    NoRoom,
    Awaiting(PendingReply<'engine>),
}

enum PendingWake {
    Completed(Completion),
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

async fn read_loop(connection: Rc<Connection>, state: Rc<ServerState>) {
    let Err(end) = Reader::new(&connection, &state).run().await;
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
    receiver: Receiver<'connection>,
    assembler: RequestAssembler,
    session: Session,
    engine: &'connection Engine,
    outbox: &'connection Outbox,
    frames_per_poll: usize,
    /// 对端已关闭写方向：此后不再接收。
    peer_closed: bool,
}

impl<'connection> Reader<'connection> {
    fn new(connection: &'connection Connection, state: &'connection ServerState) -> Self {
        let limits = &state.limits;
        Self {
            receiver: connection
                .stream
                .receiver(limits.per_connection_unclaimed_buffer_threshold),
            assembler: RequestAssembler::new(limits.per_connection_unprocessed_input_limit),
            session: Session::new(connection.client_id, limits.transaction_queue),
            engine: &state.engine,
            outbox: &connection.outbox,
            frames_per_poll: limits.max_frames_per_poll,
            peer_closed: false,
        }
    }

    async fn run(&mut self) -> Result<Infallible, ReadEnd> {
        loop {
            // 先等输出空间再取数据：不取则待取 buffer 到阈值后接收停止，TCP 窗口关闭，
            // 背压传到客户端。
            self.outbox.wait_for_room().await?;
            let buffer = self.receive().await?;

            // 装配器拷走未消费的字节，buffer 立即归还池，不在后面的等待期间被钉住。
            let mut flow = self.process_frames(&buffer)?;
            drop(buffer);

            while let ControlFlow::Break(pause) = flow {
                match pause {
                    Pause::Yield => {
                        self.outbox
                            .reader_waits(ReaderWait::NextRound, yield_now())
                            .await?;
                    }
                    Pause::NoRoom => {}
                    Pause::Awaiting(pending) => self.wait_for_reply(pending).await?,
                }
                self.outbox.wait_for_room().await?;
                flow = self.process_frames(&[])?;
            }
        }
    }

    async fn receive(&mut self) -> Result<ProvidedBufferLease, ReadEnd> {
        if self.peer_closed {
            return Err(ReadEnd::PeerClosed);
        }
        received(
            self.outbox
                .reader_waits(ReaderWait::Peer, self.receiver.receive())
                .await?,
        )
    }

    fn process_frames(
        &mut self,
        input: &[u8],
    ) -> Result<ControlFlow<Pause<'connection>>, AssemblyError> {
        let Self {
            assembler,
            session,
            engine,
            outbox,
            frames_per_poll,
            ..
        } = self;
        let engine: &'connection Engine = engine;
        let mut frames_left = *frames_per_poll;
        assembler.feed(input, |frame| {
            handle_frame(frame, session, engine, outbox, &mut frames_left)
        })
    }

    /// 单元完成、期限到达、接收结束以任何次序就绪。期限只取消等待，回复仍等句柄完成时写入。
    ///
    /// 只有入队了等待者的阻塞弹出在等待期间继续接收并暂存字节：它在等别的连接，可能一直等下去，
    /// 不接收就看不到对端关闭，断开的客户端会一直占着等待者与名额。其余单元的结果总会到齐，等待
    /// 期间停止接收，背压传到客户端。没有当场定下的阻塞弹出在入队等待者时唤醒读取任务，所以每次
    /// 循环都重新判定等的是什么：等待不依赖别的连接的单元完成期间此前的回复暂存，成为等待者之后
    /// 以等待者的身份停驻，此前的回复先冲刷。
    ///
    /// 对端关闭写方向之后单元不再等别的连接，阻塞弹出随之取消等待，结果见 [`PendingReply`]：回复
    /// 丢弃时已收到的请求也不再处理；其余结果与键在本核时一样，回复照常写出，已收到的请求照常处理。
    async fn wait_for_reply(
        &mut self,
        mut pending: PendingReply<'connection>,
    ) -> Result<(), ReadEnd> {
        if self.peer_closed {
            pending.cancel_for_peer_close();
        }
        let mut timer = pending
            .timeout()
            .and_then(|timeout| timeout.deadline_from(Instant::now()))
            .map(sleep_until);
        loop {
            let waits_for = if pending.waits_for_other_connections() {
                ReaderWait::OtherConnections
            } else {
                ReaderWait::UnitCompletion
            };
            let wake = {
                let outbox = self.outbox;
                let peer_closed = self.peer_closed;
                let mut receiving = pin!(self.receiver.receive());
                let waiting = poll_fn(|context| {
                    if let Poll::Ready(completed) = pending.poll_reply(context, outbox) {
                        return Poll::Ready(PendingWake::Completed(completed));
                    }
                    if let Some(timer) = &mut timer
                        && Pin::new(timer).poll(context).is_ready()
                    {
                        return Poll::Ready(PendingWake::Expired);
                    }
                    match waits_for {
                        ReaderWait::UnitCompletion if pending.waits_for_other_connections() => {
                            Poll::Ready(PendingWake::BecameWaiter)
                        }
                        ReaderWait::OtherConnections if !peer_closed => {
                            receiving.as_mut().poll(context).map(PendingWake::Received)
                        }
                        _ => Poll::Pending,
                    }
                });
                outbox.reader_waits(waits_for, waiting).await?
            };
            match wake {
                PendingWake::Completed(Completion::Replied) => return Ok(()),
                PendingWake::Completed(Completion::ReplyDropped) => {
                    return Err(ReadEnd::PeerClosed);
                }
                PendingWake::BecameWaiter => {}
                PendingWake::Expired => {
                    timer = None;
                    pending.expire();
                }
                PendingWake::Received(result) => match received(result) {
                    Ok(buffer) => self.assembler.stash(&buffer)?,
                    Err(ReadEnd::PeerClosed) => {
                        self.peer_closed = true;
                        pending.cancel_for_peer_close();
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

fn handle_frame<'engine>(
    frame: RequestFrame<'_>,
    session: &mut Session,
    engine: &'engine Engine,
    outbox: &Outbox,
    frames_left: &mut usize,
) -> ControlFlow<Pause<'engine>> {
    if let Handled::Awaiting(pending) = handle_request(&frame, session, engine, outbox) {
        return ControlFlow::Break(Pause::Awaiting(pending));
    }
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
    use std::ops::ControlFlow;
    use std::pin::pin;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use socket2::{Domain, Socket, Type};

    use super::{
        Connection, ConnectionPermit, ConnectionPermits, Engine, Outbox, Pause, Reader,
        ServerState, Session, handle_frame, serve, write_responses,
    };
    use crate::config::{Limits, ServerConfig};
    use crate::engine::testing::{MessageKind, deliver, engine_on, key_on, push};
    use crate::net::{TcpListener, TcpStream};
    use crate::redis::ReplySink;
    use crate::redis::wire::RequestAssembler;
    use crate::runtime::EventLoop;
    use crate::runtime::executor::{spawn, yield_now};
    use crate::runtime::mailbox::SimulatedNetwork;
    use crate::runtime::timers::sleep_until;
    use crate::runtime::uring::{IoUringConfig, tracked_operation_count};
    use crate::runtime::watermark_gate::{WatermarkGate, Watermarks};

    const BLOCKING_POP: &[u8] = b"*3\r\n$5\r\nBLPOP\r\n$4\r\nlist\r\n$1\r\n0\r\n";

    fn outbox(connection_limit: usize) -> Outbox {
        Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::new(WatermarkGate::new(
                Watermarks::new(1 << 24, 1 << 23).unwrap(),
            )),
        )
    }

    /// 默认配置下单核服务的状态。
    fn serving_state(engine: Engine) -> Rc<ServerState> {
        let config = ServerConfig {
            cores: 1,
            ..ServerConfig::default()
        };
        Rc::new(ServerState::new(
            config.limits.clone(),
            config.core_output(),
            engine,
        ))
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
    fn spawn_reader_only(stream: TcpStream, state: &Rc<ServerState>) -> Rc<Connection> {
        let connection = Rc::new(Connection {
            client_id: 1,
            stream,
            outbox: Outbox::new(
                Watermarks::new(1 << 20, 1 << 19).unwrap(),
                Rc::clone(&state.core_output),
            ),
            _permit: acquire_now(&mut ConnectionPermits::new(1)),
        });
        spawn({
            let connection = Rc::clone(&connection);
            let state = Rc::clone(state);
            async move {
                let Err(_end) = Reader::new(&connection, &state).run().await;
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
                let state = serving_state(engine_on(&network, 0));
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &state);
                eventually(|| pipeline_written.try_recv().is_ok()).await;
                spin_until(|| !network.is_empty()).await;

                assert_eq!(
                    taken(&connection.outbox),
                    None,
                    "等远端单元完成期间，此前的回复暂存"
                );
                assert_eq!(state.core_output.used(), b"+PONG\r\n".len());

                assert_eq!(
                    deliver(&network, 0, 1, &remote).map(|observed| observed.kind),
                    Some(MessageKind::Execute)
                );
                assert_eq!(
                    deliver(&network, 1, 0, &state.engine).map(|observed| observed.kind),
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
                let state = serving_state(Engine::new());
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &state);
                spin_until(|| taken(&connection.outbox).is_some()).await;
                assert_eq!(
                    taken(&connection.outbox).as_deref(),
                    Some(&b"+PONG\r\n"[..]),
                    "等待者可能一直等下去，此前的回复先走"
                );
                assert!(!state.engine.is_quiescent(), "阻塞弹出仍在等待");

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
                let state = serving_state(Engine::new());
                let stream = listener.acceptor(1).accept().await.unwrap();
                let connection = spawn_reader_only(stream, &state);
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

    fn process<'engine>(
        engine: &'engine Engine,
        pipeline: &[u8],
        outbox: &Outbox,
        frames_per_poll: usize,
    ) -> (usize, ControlFlow<Pause<'engine>>) {
        let limits = Limits::default();
        let mut session = Session::new(1, limits.transaction_queue);
        let mut frames_left = frames_per_poll;
        let mut handled = 0;
        let flow = RequestAssembler::new(limits.per_connection_unprocessed_input_limit)
            .feed(pipeline, |frame| {
                handled += 1;
                handle_frame(frame, &mut session, engine, outbox, &mut frames_left)
            })
            .unwrap();
        (handled, flow)
    }

    #[test]
    fn the_frame_budget_yields_after_a_fixed_number_of_frames() {
        let pipeline = b"*2\r\n$3\r\nGET\r\n$6\r\nabsent\r\n".repeat(10);
        let engine = Engine::new();
        let (handled, flow) = process(&engine, &pipeline, &outbox(1 << 20), 4);
        assert_eq!(handled, 4);
        assert!(matches!(flow, ControlFlow::Break(Pause::Yield)));
    }

    #[test]
    fn a_full_outbox_stops_before_the_next_frame() {
        // 每条 `+PONG\r\n` 7 字节，第二条就越过 8 字节的额度。
        let pipeline = b"*1\r\n$4\r\nPING\r\n".repeat(10);
        let engine = Engine::new();
        let (handled, flow) = process(&engine, &pipeline, &outbox(8), 64);
        assert_eq!(handled, 2);
        assert!(matches!(flow, ControlFlow::Break(Pause::NoRoom)));
    }

    #[test]
    fn a_pending_unit_pauses_frame_processing() {
        let pipeline = [BLOCKING_POP, b"*1\r\n$4\r\nPING\r\n"].concat();
        let engine = Engine::new();
        let outbox = outbox(1 << 20);
        let (handled, flow) = process(&engine, &pipeline, &outbox, 64);
        assert_eq!(handled, 1, "挂起的单元之后的帧要等它写入回复");
        assert!(matches!(flow, ControlFlow::Break(Pause::Awaiting(_))));
        assert!(unsent(&outbox).is_empty(), "挂起时不写回复");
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

    async fn spin_until(condition: impl Fn() -> bool) {
        for _ in 0..10_000 {
            if condition() {
                return;
            }
            yield_now().await;
        }
        panic!("等待的条件始终没有成立");
    }

    /// 等别的线程：每毫秒查一次，至多五秒。
    async fn eventually(condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !condition() {
            assert!(Instant::now() < deadline, "等待的条件始终没有成立");
            sleep_until(Instant::now() + Duration::from_millis(1)).await;
        }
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
                let state = serving_state(Engine::new());
                let mut permits = ConnectionPermits::new(1);
                let permit = permits.acquire().await;
                let stream = listener.acceptor(1).accept().await.unwrap();
                serve(stream, permit, 1, &state);
                // 读取与写出任务都退出、连接析构之后，名额才归还。
                drop(permits.acquire().await);
                spin_until(|| tracked_operation_count() == 0).await;

                let pipeline = [
                    &b"*3\r\n$5\r\nRPUSH\r\n$4\r\nlist\r\n$1\r\nx\r\n"[..],
                    b"*2\r\n$4\r\nLPOP\r\n$4\r\nlist\r\n",
                ]
                .concat();
                let outbox = outbox(1 << 20);
                let (handled, flow) = process(&state.engine, &pipeline, &outbox, 64);
                assert_eq!(handled, 2);
                assert!(flow.is_continue());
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
                let state = serving_state(engine_on(&network, 0));
                let mut permits = ConnectionPermits::new(1);
                let permit = permits.acquire().await;
                let stream = listener.acceptor(1).accept().await.unwrap();
                serve(stream, permit, 1, &state);
                eventually(|| half_closed.try_recv().is_ok()).await;
                // 接收结束之后读取任务先于本任务被调度：它已经看到对端关闭，Pop 才到。
                spin_until(|| !network.is_empty() && tracked_operation_count() == 0).await;

                assert_eq!(
                    deliver(&network, 0, 1, &remote).map(|observed| observed.kind),
                    Some(MessageKind::PopFrontOrWait)
                );
                assert_eq!(
                    deliver(&network, 1, 0, &state.engine).map(|observed| observed.kind),
                    Some(MessageKind::Pop)
                );
                drop(permits.acquire().await);
                assert!(network.is_empty() && state.engine.is_quiescent());
            })
            .unwrap();

        assert_eq!(
            String::from_utf8_lossy(&client.join().unwrap()),
            format!("*2\r\n${}\r\n{list}\r\n$1\r\nx\r\n+PONG\r\n", list.len()),
            "shard 上当场弹出的元素照常回复，之后的请求照常处理，与键在本核时一样"
        );
    }
}
