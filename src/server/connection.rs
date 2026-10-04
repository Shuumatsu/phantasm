use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::io;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::outbox::{Aborted, BlockedReply, Outbox, Side};
use crate::config::Limits;
use crate::engine::Engine;
use crate::net::{Receiver, TcpStream};
use crate::redis::wire::{ProtocolError, RequestAssembler, RequestFrame};
use crate::redis::{BlockedCommand, Handled, Session, handle_request, write_error};
use crate::runtime::executor::{spawn, yield_now};
use crate::runtime::timers::sleep_until;
use crate::runtime::uring::ProvidedBufferLease;
use crate::runtime::watermark_gate::WatermarkGate;

type SharedEngine = RefCell<Engine<BlockedReply>>;

pub struct ServerState {
    engine: SharedEngine,
    limits: Limits,
    global_output: Rc<WatermarkGate>,
}

impl ServerState {
    pub fn new(limits: Limits) -> Self {
        let global_output = Rc::new(WatermarkGate::new(limits.global_output));
        Self {
            engine: RefCell::new(Engine::new()),
            limits,
            global_output,
        }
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
    pub fn new(max_connections: usize) -> Self {
        Self {
            shared: Rc::new(PermitState {
                free: Cell::new(max_connections),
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
    outbox: Rc<Outbox>,
    _permit: ConnectionPermit,
}

/// 写出必须独立于读取：读取任务会在输出空间、`BLPOP`、接收上等待任意久，已产出的响应
/// 不能被这些等待拖住，否则客户端等响应、服务端等请求，形成死锁。
pub fn serve(stream: TcpStream, permit: ConnectionPermit, client_id: u64, state: &Rc<ServerState>) {
    let output = state.limits.per_connection_output;
    let connection = Rc::new(Connection {
        client_id,
        stream,
        outbox: Rc::new(Outbox::new(output, Rc::clone(&state.global_output))),
        _permit: permit,
    });

    spawn(write_loop(Rc::clone(&connection))).detach();
    spawn(read_loop(connection, Rc::clone(state))).detach();
}

enum Pause<'engine> {
    Yield,
    NoRoom,
    Blocked(BlockedCommand<'engine, BlockedReply>),
}

enum BlockedWake {
    Answered,
    Expired,
    Received(io::Result<Option<ProvidedBufferLease>>),
}

enum ReadEnd {
    PeerClosed,
    Protocol(ProtocolError),
    ReceiveFailed(io::Error),
    Aborted,
}

impl From<ProtocolError> for ReadEnd {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol(error)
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
        ReadEnd::Protocol(error) => {
            tracing::debug!(client_id, %error, "协议错误，回复后关闭连接");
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
    engine: &'connection SharedEngine,
    outbox: &'connection Rc<Outbox>,
    frames_per_poll: usize,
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
                    Pause::Yield => yield_now().await,
                    Pause::NoRoom => {}
                    Pause::Blocked(blocked) => self.wait_for_reply(blocked).await?,
                }
                self.outbox.wait_for_room().await?;
                flow = self.process_frames(&[])?;
            }
        }
    }

    async fn receive(&mut self) -> Result<ProvidedBufferLease, ReadEnd> {
        received(
            self.outbox
                .unless_aborted(Side::Reader, self.receiver.receive())
                .await?,
        )
    }

    fn process_frames(
        &mut self,
        input: &[u8],
    ) -> Result<ControlFlow<Pause<'connection>>, ProtocolError> {
        let Self {
            assembler,
            session,
            engine,
            outbox,
            frames_per_poll,
            ..
        } = self;
        let engine: &'connection SharedEngine = engine;
        let mut frames_left = *frames_per_poll;
        assembler.feed(input, |frame| {
            handle_frame(frame, session, engine, outbox, &mut frames_left)
        })
    }

    /// 回复写入、定时器到期、对端离开，三者以任何次序就绪，结局都由登记方最先的摘除决定。
    ///
    /// 等待期间继续接收并暂存字节：不接收就看不到对端关闭，离开的客户端会一直占着登记与
    /// 名额。
    async fn wait_for_reply(
        &mut self,
        blocked: BlockedCommand<'connection, BlockedReply>,
    ) -> Result<(), ReadEnd> {
        let mut timer = blocked.deadline().map(sleep_until);
        loop {
            let wake = {
                let outbox = self.outbox;
                let mut receiving = pin!(self.receiver.receive());
                let waiting = poll_fn(|context| {
                    if outbox.poll_blocked_answered(context).is_ready() {
                        return Poll::Ready(BlockedWake::Answered);
                    }
                    if let Some(timer) = &mut timer
                        && Pin::new(timer).poll(context).is_ready()
                    {
                        return Poll::Ready(BlockedWake::Expired);
                    }
                    receiving.as_mut().poll(context).map(BlockedWake::Received)
                });
                outbox.unless_aborted(Side::Reader, waiting).await?
            };
            match wake {
                BlockedWake::Answered => return Ok(()),
                BlockedWake::Expired => {
                    blocked.time_out();
                    return Ok(());
                }
                BlockedWake::Received(result) => self.assembler.stash(&received(result)?)?,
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
    engine: &'engine SharedEngine,
    outbox: &Rc<Outbox>,
    frames_left: &mut usize,
) -> ControlFlow<Pause<'engine>> {
    if let Handled::Blocked(blocked) = handle_request(&frame, session, engine, outbox) {
        return ControlFlow::Break(Pause::Blocked(blocked));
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
        let Ok((sent, _)) = outbox
            .unless_aborted(Side::Writer, stream.send(chunk))
            .await
        else {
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
    use std::io::Read;
    use std::net::SocketAddr;
    use std::ops::ControlFlow;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use socket2::{Domain, Socket, Type};

    use super::{
        Connection, ConnectionPermit, ConnectionPermits, Outbox, Pause, Session, SharedEngine,
        handle_frame, write_responses,
    };
    use crate::config::{IoUringConfig, Limits, Watermarks};
    use crate::net::TcpListener;
    use crate::redis::ReplySink;
    use crate::redis::wire::RequestAssembler;
    use crate::runtime::EventLoop;
    use crate::runtime::executor::{spawn, yield_now};
    use crate::runtime::timers::sleep_until;
    use crate::runtime::uring::tracked_operation_count;
    use crate::runtime::watermark_gate::WatermarkGate;

    fn outbox(connection_limit: usize) -> Rc<Outbox> {
        Rc::new(Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::new(WatermarkGate::new(
                Watermarks::new(1 << 24, 1 << 23).unwrap(),
            )),
        ))
    }

    fn process<'engine>(
        engine: &'engine SharedEngine,
        pipeline: &[u8],
        outbox: &Rc<Outbox>,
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
        let engine = SharedEngine::default();
        let (handled, flow) = process(&engine, &pipeline, &outbox(1 << 20), 4);
        assert_eq!(handled, 4);
        assert!(matches!(flow, ControlFlow::Break(Pause::Yield)));
    }

    #[test]
    fn a_full_outbox_stops_before_the_next_frame() {
        // 每条 `+PONG\r\n` 7 字节，第二条就越过 8 字节的额度。
        let pipeline = b"*1\r\n$4\r\nPING\r\n".repeat(10);
        let engine = SharedEngine::default();
        let (handled, flow) = process(&engine, &pipeline, &outbox(8), 64);
        assert_eq!(handled, 2);
        assert!(matches!(flow, ControlFlow::Break(Pause::NoRoom)));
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
                let global = Rc::new(WatermarkGate::new(
                    Watermarks::new(1 << 30, 1 << 29).unwrap(),
                ));
                let connection = Rc::new(Connection {
                    client_id: 1,
                    stream,
                    outbox: Rc::new(Outbox::new(
                        Watermarks::new(1 << 30, 1 << 29).unwrap(),
                        Rc::clone(&global),
                    )),
                    _permit: acquire_now(&mut ConnectionPermits::new(1)),
                });
                connection
                    .outbox
                    .reply(|encoder| encoder.bulk_string(&vec![b'x'; 16 << 20]));
                let response_length = global.used();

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
                assert_eq!(global.used(), 0);
                start_reading.send(()).unwrap();
                response_length
            })
            .unwrap();

        assert!(
            client.join().unwrap() < response_length,
            "中止之后剩余的响应不再写出"
        );
    }
}
