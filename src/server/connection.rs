use std::cell::Cell;
use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::io;
use std::ops::ControlFlow;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::outbox::{Aborted, Outbox, Side};
use crate::config::BackpressureLimits;
use crate::engine::Engine;
use crate::net::{Receiver, TcpStream};
use crate::resp::wire::{ProtocolError, RequestAssembler, RequestFrame};
use crate::resp::{Handled, Session, Suspended, handle_request, write_error};
use crate::runtime::executor::{spawn, yield_now};
use crate::runtime::uring::ProvidedBuffer;
use crate::runtime::watermark_gate::WatermarkGate;

pub struct ServerState {
    engine: Engine,
    limits: BackpressureLimits,
    global_output: Rc<WatermarkGate>,
}

impl ServerState {
    pub fn new(limits: BackpressureLimits) -> Self {
        let global_output = Rc::new(WatermarkGate::new(limits.global_output));
        Self {
            engine: Engine::new(),
            limits,
            global_output,
        }
    }
}

pub struct ConnectionSlots {
    shared: Rc<SlotState>,
}

struct SlotState {
    free: Cell<usize>,
    acceptor: Cell<Option<Waker>>,
}

impl ConnectionSlots {
    pub fn new(max_connections: usize) -> Self {
        Self {
            shared: Rc::new(SlotState {
                free: Cell::new(max_connections),
                acceptor: Cell::new(None),
            }),
        }
    }

    /// `&mut self` 保证最多一位等待者，所以只需一个 waker 槽位。
    pub async fn acquire(&mut self) -> ConnectionSlot {
        poll_fn(|context| {
            let free = self.shared.free.get();
            if free == 0 {
                self.shared.acceptor.set(Some(context.waker().clone()));
                return Poll::Pending;
            }
            self.shared.free.set(free - 1);
            self.shared.acceptor.take();
            Poll::Ready(ConnectionSlot {
                shared: Rc::clone(&self.shared),
            })
        })
        .await
    }
}

pub struct ConnectionSlot {
    shared: Rc<SlotState>,
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.shared.free.set(
            self.shared
                .free
                .get()
                .checked_add(1)
                .expect("连接名额计数溢出"),
        );
        if let Some(acceptor) = self.shared.acceptor.take() {
            acceptor.wake();
        }
    }
}

/// 读取与写出任务共同持有；最后一个任务退出时归还名额，fd 在连接与它的全部操作结束后
/// 关闭。
struct Connection {
    client_id: u64,
    stream: TcpStream,
    outbox: Outbox,
    _slot: ConnectionSlot,
}

/// 写出必须独立于读取：读取任务会在输出空间、`BLPOP`、接收上等待任意久，已产出的响应
/// 不能被这些等待拖住，否则客户端等响应、服务端等请求，形成死锁。
pub fn serve(stream: TcpStream, slot: ConnectionSlot, client_id: u64, state: &Rc<ServerState>) {
    let output = state.limits.per_connection_output;
    let connection = Rc::new(Connection {
        client_id,
        stream,
        outbox: Outbox::new(output, Rc::clone(&state.global_output)),
        _slot: slot,
    });

    spawn(write_loop(Rc::clone(&connection))).detach();
    spawn(read_loop(connection, Rc::clone(state))).detach();
}

enum Pause {
    Yield,
    Closed,
    Suspended(Suspended),
}

enum ReadEnd {
    PeerClosed,
    Malformed(ProtocolError),
    ReceiveFailed(io::Error),
    Aborted,
}

impl From<ProtocolError> for ReadEnd {
    fn from(error: ProtocolError) -> Self {
        Self::Malformed(error)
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
        ReadEnd::Malformed(error) => {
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
    engine: &'connection Engine,
    outbox: &'connection Outbox,
    frames_per_poll: usize,
}

impl<'connection> Reader<'connection> {
    fn new(connection: &'connection Connection, state: &'connection ServerState) -> Self {
        let limits = &state.limits;
        Self {
            receiver: connection
                .stream
                .receiver(limits.per_connection_unclaimed_buffer_threshold),
            assembler: RequestAssembler::new(limits.per_connection_input_limit),
            session: Session::new(connection.client_id, limits),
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
                    Pause::Closed => {}
                    Pause::Suspended(suspended) => self.resume(suspended).await?,
                }
                self.outbox.wait_for_room().await?;
                flow = self.process_frames(&[])?;
            }
        }
    }

    async fn receive(&mut self) -> Result<ProvidedBuffer, ReadEnd> {
        match self
            .outbox
            .unless_aborted(Side::Reader, self.receiver.receive())
            .await?
        {
            Ok(Some(buffer)) => Ok(buffer),
            Ok(None) => Err(ReadEnd::PeerClosed),
            Err(error) => Err(ReadEnd::ReceiveFailed(error)),
        }
    }

    fn process_frames(&mut self, input: &[u8]) -> Result<ControlFlow<Pause>, ProtocolError> {
        let Self {
            assembler,
            session,
            engine,
            outbox,
            frames_per_poll,
            ..
        } = self;
        let mut frames_left = *frames_per_poll;
        assembler.accept(input, |frame| {
            handle_frame(frame, session, engine, outbox, &mut frames_left)
        })
    }

    async fn resume(&mut self, suspended: Suspended) -> Result<(), ReadEnd> {
        let reply = self.stash_until(suspended).await?;
        reply.write(self.outbox);
        Ok(())
    }

    /// 等待期间继续接收并暂存字节：不接收就看不到对端关闭，断开的客户端会一直排在等待
    /// 队首吞掉交给它的元素，名额也不归还。
    async fn stash_until<F: Future>(&mut self, waited: F) -> Result<F::Output, ReadEnd> {
        let mut waited = pin!(waited);
        loop {
            let step = {
                let mut receiving = pin!(self.receive());
                poll_fn(|context| {
                    // 先看等待的结果：两者同时就绪时，已经交接出来的元素不能丢。
                    if let Poll::Ready(output) = waited.as_mut().poll(context) {
                        return Poll::Ready(ControlFlow::Break(output));
                    }
                    receiving.as_mut().poll(context).map(ControlFlow::Continue)
                })
                .await
            };
            let buffer = match step {
                ControlFlow::Break(output) => return Ok(output),
                ControlFlow::Continue(received) => received?,
            };
            self.assembler.stash(&buffer)?;
        }
    }
}

fn handle_frame(
    frame: RequestFrame<'_>,
    session: &mut Session,
    engine: &Engine,
    outbox: &Outbox,
    frames_left: &mut usize,
) -> ControlFlow<Pause> {
    if let Handled::Suspended(suspended) = handle_request(&frame, session, engine, outbox) {
        return ControlFlow::Break(Pause::Suspended(suspended));
    }
    if !outbox.is_open() {
        return ControlFlow::Break(Pause::Closed);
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
    while let Some(unsent) = outbox.next_to_send().await {
        // 同一时刻至多一个在飞的 send，否则短写会让字节乱序。中止时丢弃 send 即取消它。
        let Ok((sent, _)) = outbox
            .unless_aborted(Side::Writer, stream.send(unsent))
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
    use std::cell::RefCell;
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
        Connection, ConnectionSlot, ConnectionSlots, Outbox, Pause, Session, handle_frame,
        write_responses,
    };
    use crate::config::{BackpressureLimits, IoUringConfig, Watermarks};
    use crate::engine::Engine;
    use crate::net::TcpListener;
    use crate::resp::ReplySink;
    use crate::resp::wire::RequestAssembler;
    use crate::runtime::EventLoop;
    use crate::runtime::executor::{run_ready_tasks, spawn, yield_now};
    use crate::runtime::timers::sleep_until;
    use crate::runtime::uring::tracked_operation_count;
    use crate::runtime::watermark_gate::WatermarkGate;

    fn outbox(connection_limit: usize) -> Outbox {
        Outbox::new(
            Watermarks::new(connection_limit, connection_limit / 2).unwrap(),
            Rc::new(WatermarkGate::new(
                Watermarks::new(1 << 24, 1 << 23).unwrap(),
            )),
        )
    }

    fn process(
        pipeline: &[u8],
        outbox: &Outbox,
        frames_per_poll: usize,
    ) -> (usize, ControlFlow<Pause>) {
        let limits = BackpressureLimits::default();
        let engine = Engine::new();
        let mut session = Session::new(1, &limits);
        let mut frames_left = frames_per_poll;
        let mut handled = 0;
        let flow = RequestAssembler::new(limits.per_connection_input_limit)
            .accept(pipeline, |frame| {
                handled += 1;
                handle_frame(frame, &mut session, &engine, outbox, &mut frames_left)
            })
            .unwrap();
        (handled, flow)
    }

    #[test]
    fn the_frame_budget_yields_after_a_fixed_number_of_frames() {
        let pipeline = b"*2\r\n$3\r\nGET\r\n$6\r\nabsent\r\n".repeat(10);
        let (handled, flow) = process(&pipeline, &outbox(1 << 20), 4);
        assert_eq!(handled, 4);
        assert!(matches!(flow, ControlFlow::Break(Pause::Yield)));
    }

    #[test]
    fn a_closed_outbox_stops_before_the_next_frame() {
        // 每条 `+PONG\r\n` 7 字节，第二条就越过 8 字节的额度。
        let pipeline = b"*1\r\n$4\r\nPING\r\n".repeat(10);
        let (handled, flow) = process(&pipeline, &outbox(8), 64);
        assert_eq!(handled, 2);
        assert!(matches!(flow, ControlFlow::Break(Pause::Closed)));
    }

    #[test]
    fn a_suspended_request_holds_back_the_frames_behind_it() {
        let mut pipeline = b"*3\r\n$5\r\nBLPOP\r\n$4\r\nlist\r\n$1\r\n0\r\n".to_vec();
        pipeline.extend(b"*1\r\n$4\r\nPING\r\n");
        let (handled, flow) = process(&pipeline, &outbox(1 << 20), 64);
        assert_eq!(handled, 1, "挂起的请求之后的帧必须等它的回复写出");
        assert!(matches!(flow, ControlFlow::Break(Pause::Suspended(_))));
    }

    fn acquire_now(slots: &mut ConnectionSlots) -> ConnectionSlot {
        let Poll::Ready(slot) = Box::pin(slots.acquire())
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("应当有空闲连接名额");
        };
        slot
    }

    #[test]
    fn dropping_one_slot_resumes_the_acceptor_at_capacity() {
        let mut slots = ConnectionSlots::new(2);
        let first = acquire_now(&mut slots);
        let second = acquire_now(&mut slots);
        let acquired = Rc::new(RefCell::new(None));
        let result = Rc::clone(&acquired);
        spawn(async move {
            *result.borrow_mut() = Some(slots.acquire().await);
        })
        .detach();
        run_ready_tasks();
        assert!(acquired.borrow().is_none());
        drop(first);
        run_ready_tasks();
        assert!(acquired.borrow().is_some());
        drop(second);
    }

    #[test]
    fn cancelling_an_acquisition_preserves_the_available_slots() {
        let mut slots = ConnectionSlots::new(1);
        drop(slots.acquire());
        let first = acquire_now(&mut slots);
        let mut waiting = Box::pin(slots.acquire());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(waiting);
        drop(first);
        let second = acquire_now(&mut slots);
        let mut waiting = Box::pin(slots.acquire());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(waiting);
        drop(second);
    }

    #[test]
    fn a_pool_without_slots_keeps_the_acceptor_waiting() {
        let mut slots = ConnectionSlots::new(0);
        assert!(
            Box::pin(slots.acquire())
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }

    #[test]
    fn a_global_gate_between_watermarks_stops_after_the_current_frame() {
        let global = Rc::new(WatermarkGate::new(Watermarks::new(100, 50).unwrap()));
        global.charge(100);
        global.release(30);
        let outbox = Outbox::new(Watermarks::new(1024, 512).unwrap(), global);
        let pipeline = b"*1\r\n$4\r\nPING\r\n".repeat(10);
        let (handled, flow) = process(&pipeline, &outbox, 64);
        assert_eq!(handled, 1);
        assert!(matches!(flow, ControlFlow::Break(Pause::Closed)));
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
                    outbox: Outbox::new(
                        Watermarks::new(1 << 30, 1 << 29).unwrap(),
                        Rc::clone(&global),
                    ),
                    _slot: acquire_now(&mut ConnectionSlots::new(1)),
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
