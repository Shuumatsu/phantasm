//! 连接的读取与写出任务。

use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::io;
use std::ops::ControlFlow;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

use bytes::Bytes;

use super::execute::{
    Dispatched, ExecutionContext, dispatch, write_blocking_pop_reply, write_error,
};
use super::list_waiters::ListWaiterRegistry;
use super::outbox::{Aborted, Outbox};
use super::session::Session;
use crate::command::{BlockingTimeout, parse_command};
use crate::config::BackpressureLimits;
use crate::net::{Receiver, TcpStream};
use crate::protocol::{AfterFrame, ProtocolError, RequestAssembler, RequestFrame};
use crate::runtime::budget::Budget;
use crate::runtime::executor::{spawn, yield_now};
use crate::runtime::uring::ProvidedBuffer;

/// 一条连接的运行参数。
pub struct ConnectionSetup {
    pub stream: TcpStream,
    pub context: Rc<ExecutionContext>,
    pub outbox: Outbox,
    pub client_id: u64,
    /// 连接名额，两个任务都持有，最后一个退出时归还。
    pub slot: Rc<ConnectionSlot>,
}

/// 连接占用的准入名额。
pub struct ConnectionSlot {
    slots: Rc<Budget>,
}

impl ConnectionSlot {
    pub fn new(slots: Rc<Budget>) -> Self {
        Self { slots }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.slots.release(1);
    }
}

/// 为一条连接启动读取与写出两个任务。
///
/// # 为什么是两个任务
///
/// `BLPOP` 会让请求处理长时间挂起。单任务设计下，挂起期间已经生成的响应就冲
/// 不出去，而客户端可能正等着那些响应才继续发送——直接死锁（crate 根文档不变量
/// 6）。分成两个任务之后，读取侧可以放心地等任意久，写出侧照常排空。
///
/// 代价是每连接多一个任务分配，以及每个 flush 批次一次 waker 往返。因为
/// [`run_ready_tasks`] 会把运行队列跑干，写出任务在**同一轮**里就能提交 send，
/// 所以一次请求-响应往返仍然只有一次 `io_uring_enter`。
///
/// # 收尾
///
/// 连接有两种结束方式，都经由 [`Outbox`] 通知另一个任务：对端关闭或请求字节流
/// 错位时优雅关闭，冲干已有响应再断开；收发出错时中止，剩余响应作废（见
/// [`ReadEnd`]）。两个任务都退出后，名额随最后一个引用归还，fd 随之关闭。
///
/// [`run_ready_tasks`]: crate::runtime::executor::run_ready_tasks
pub fn serve(setup: ConnectionSetup) {
    let ConnectionSetup {
        stream,
        context,
        outbox,
        client_id,
        slot,
    } = setup;
    let stream = Rc::new(stream);

    spawn(write_loop(
        Rc::clone(&stream),
        outbox.clone(),
        Rc::clone(&slot),
    ))
    .detach();
    spawn(read_loop(stream, context, outbox, client_id, slot)).detach();
}

/// 单轮轮询内的处理预算。
///
/// 两个单位都必需：只看字节挡不住"一百万条 `GET absent`"（每条响应 3 字节，
/// 256 KiB 的字节预算要到八万多帧才触发），只看条数挡不住"一条 64 MiB 的 `GET`"。
struct PollBudget {
    frames_remaining: usize,
    response_byte_limit: usize,
}

impl PollBudget {
    fn new(limits: &BackpressureLimits) -> Self {
        Self {
            frames_remaining: limits.max_frames_per_poll,
            response_byte_limit: limits.max_response_bytes_per_poll,
        }
    }

    /// 记入一帧，返回本轮是否该停下来。`buffered_bytes` 是当前待发送字节数。
    fn consume_frame(&mut self, buffered_bytes: usize) -> bool {
        self.frames_remaining = self.frames_remaining.saturating_sub(1);
        self.frames_remaining == 0 || buffered_bytes >= self.response_byte_limit
    }
}

/// 帧处理为什么停下来。
enum Pause {
    /// 单轮预算用完。让出 CPU 是连接之间唯一的公平机制——内存限额挡不住
    /// "一个连接的百万条流水线在一次轮询里跑完"。
    Budget,
    /// `BLPOP` 需要等待。同步的帧处理回调没法 await，所以交回这里。
    Blocking {
        key: Bytes,
        timeout: BlockingTimeout,
    },
}

/// 读取任务为什么停下。
enum ReadEnd {
    /// 对端关闭了写方向：不会再有请求，冲干已有响应后优雅关闭。
    PeerClosed,
    /// 请求字节流错位或超限：回一条错误，冲干后关闭。
    Malformed(ProtocolError),
    /// 接收出错，连接已经失效。
    ReceiveFailed(io::Error),
    /// 写出侧已经判定连接失效。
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

/// 读取并执行，停下后按原因收尾。
async fn read_loop(
    stream: Rc<TcpStream>,
    context: Rc<ExecutionContext>,
    outbox: Outbox,
    client_id: u64,
    _slot: Rc<ConnectionSlot>,
) {
    let Err(end) = Reader::new(&stream, &context, &outbox, client_id)
        .run()
        .await;
    match end {
        ReadEnd::PeerClosed => outbox.finish_reading(),
        ReadEnd::Malformed(error) => {
            tracing::debug!(client_id, %error, "协议错误，回复后关闭连接");
            // 字节流已经错位，回一条错误就必须关连接。
            outbox.write_response(|encoder| encoder.error("ERR", &error.to_string()));
            outbox.finish_reading();
        }
        ReadEnd::ReceiveFailed(error) => {
            tracing::debug!(client_id, %error, "接收失败，中止连接");
            outbox.abort();
        }
        ReadEnd::Aborted => {}
    }
}

/// 读取任务的状态：接收请求，按到达顺序执行。
struct Reader<'connection> {
    receiver: Receiver<'connection>,
    assembler: RequestAssembler,
    session: Session,
    context: &'connection ExecutionContext,
    outbox: &'connection Outbox,
}

impl<'connection> Reader<'connection> {
    fn new(
        stream: &'connection TcpStream,
        context: &'connection ExecutionContext,
        outbox: &'connection Outbox,
        client_id: u64,
    ) -> Self {
        let limits = context.limits();
        Self {
            receiver: stream.receiver(limits.per_connection_received_buffer_limit),
            assembler: RequestAssembler::new(limits.per_connection_input_limit),
            session: Session::new(client_id),
            context,
            outbox,
        }
    }

    /// 接收并执行请求，直到连接因某种原因停下。
    async fn run(&mut self) -> Result<Infallible, ReadEnd> {
        loop {
            // 取数据之前先看输出侧有没有空间。不取就不收：待取 buffer 到上限后
            // 接收停止，TCP 窗口随之关闭，背压因此端到端传到客户端。
            self.outbox.wait_for_room().await?;
            let buffer = self.receive().await?;

            // 装配器会把没消费完的字节拷进自己的缓冲，所以 buffer 喂一次就能归还
            // 缓冲池，不随后面的让出或阻塞一起被钉住。
            let mut pause = self.process_frames(&buffer)?;
            drop(buffer);

            // 这一批里的帧要处理干净，期间可能多次让出或阻塞。
            while let Some(reason) = pause {
                match reason {
                    Pause::Budget => yield_now().await,
                    Pause::Blocking { key, timeout } => {
                        self.wait_for_element(key, timeout).await?;
                    }
                }
                self.outbox.wait_for_room().await?;
                // 后续轮次只消化装配器里还没处理的字节，不取新数据。
                pause = self.process_frames(&[])?;
            }
        }
    }

    /// 取下一块数据。
    async fn receive(&mut self) -> Result<ProvidedBuffer, ReadEnd> {
        match self.outbox.unless_aborted(self.receiver.receive()).await? {
            Ok(Some(buffer)) => Ok(buffer),
            Ok(None) => Err(ReadEnd::PeerClosed),
            Err(error) => Err(ReadEnd::ReceiveFailed(error)),
        }
    }

    /// 把 `input`（接在装配器里还没处理的字节之后）里的帧逐个处理，直到数据耗尽
    /// 或需要停下。
    fn process_frames(&mut self, input: &[u8]) -> Result<Option<Pause>, ProtocolError> {
        let Self {
            assembler,
            session,
            context,
            outbox,
            ..
        } = self;
        let mut budget = PollBudget::new(context.limits());
        let mut pause = None;
        assembler.accept(input, |frame| {
            handle_frame(frame, session, context, outbox, &mut budget, &mut pause)
        })?;
        Ok(pause)
    }

    /// `BLPOP`：等元素或等超时，然后写回复。
    async fn wait_for_element(
        &mut self,
        key: Bytes,
        timeout: BlockingTimeout,
    ) -> Result<(), ReadEnd> {
        let deadline = match timeout {
            // `timeout 0` 一直等。不登记定时器，因此不占定时器堆的槽位；连接总数
            // 上限已经约束了永久阻塞的客户端数量。
            BlockingTimeout::Forever => None,
            BlockingTimeout::After(duration) => Some(Instant::now() + duration),
        };
        let blocking =
            ListWaiterRegistry::block_on_key(self.context.list_waiters(), &key, deadline);
        let element = self.stash_until(blocking).await?;
        write_blocking_pop_reply(self.outbox, &key, element.as_deref());
        Ok(())
    }

    /// 等 `waited` 完成，期间照常接收：到达的字节只收下、不处理。
    ///
    /// 不接收就看不到对端关闭：断开的客户端会作为等待者一直排在队首、吞掉交给它
    /// 的元素，连接名额也永不归还。Redis 同样在客户端阻塞期间继续读 socket。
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

/// 处理一帧：解析、分发、决定要不要停下来。
fn handle_frame(
    frame: RequestFrame<'_>,
    session: &mut Session,
    context: &ExecutionContext,
    outbox: &Outbox,
    budget: &mut PollBudget,
    pause: &mut Option<Pause>,
) -> AfterFrame {
    let arguments = frame.arguments();

    match parse_command(arguments) {
        // 装配器已经过滤掉空帧，这里只是把类型对齐。
        Ok(None) => return AfterFrame::Continue,
        Err(error) => {
            write_error(outbox, &error);
            // 排队期出错必须让 `EXEC` 整体拒绝，而不是执行剩下那些。
            session.note_queueing_error();
        }
        Ok(Some(command)) => {
            let dispatched = dispatch(&command, arguments, session, context, outbox);
            // 交接放在命令执行完之后，`EXEC` 因此是整个事务结束才交接。
            context.signal_ready_keys();

            if let Dispatched::MustBlock { key, timeout } = dispatched {
                *pause = Some(Pause::Blocking { key, timeout });
                return AfterFrame::Pause;
            }
        }
    }

    // 出错的帧同样计入：一百万条未知命令也能独占 CPU。
    if budget.consume_frame(outbox.buffered_bytes()) || outbox.is_saturated() {
        *pause = Some(Pause::Budget);
        return AfterFrame::Pause;
    }
    AfterFrame::Continue
}

/// 把累积的响应冲出去；发送失败就中止连接。
async fn write_loop(stream: Rc<TcpStream>, outbox: Outbox, _slot: Rc<ConnectionSlot>) {
    if let Err(error) = write_responses(&stream, &outbox).await {
        tracing::debug!(%error, "发送失败，中止连接");
        outbox.abort();
    }
}

/// 一直发送，直到读取任务收尾且响应冲干，或连接已经中止。
async fn write_responses(stream: &TcpStream, outbox: &Outbox) -> io::Result<()> {
    // 同一时刻只有一个在飞的 send（crate 根文档不变量 5）：这个任务顺序地 await
    // 每一次发送，结构上就不可能并发。
    while let Some(unsent) = outbox.next_to_send().await {
        let (sent, _) = stream.send(unsent).await;
        match sent? {
            // 不该发生；不当作失败会变成死循环。
            0 => return Err(io::ErrorKind::WriteZero.into()),
            // 短写时 outbox 只推进实际写出的部分，剩下的下一轮接着发。
            sent => outbox.confirm_sent(sent),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::{ExecutionContext, Outbox, Pause, PollBudget, Session, handle_frame};
    use crate::config::BackpressureLimits;
    use crate::protocol::RequestAssembler;
    use crate::runtime::budget::Budget;

    fn limits(max_frames: usize, max_bytes: usize) -> BackpressureLimits {
        BackpressureLimits {
            max_frames_per_poll: max_frames,
            max_response_bytes_per_poll: max_bytes,
            ..BackpressureLimits::default()
        }
    }

    #[test]
    fn the_frame_count_stops_a_flood_of_tiny_responses() {
        // 字节预算对每条 3 字节的响应几乎永不触发，条数预算才是这里的闸门。
        let mut budget = PollBudget::new(&limits(4, 1 << 20));
        for expected_frames in [3, 2, 1] {
            assert!(!budget.consume_frame(3));
            assert_eq!(budget.frames_remaining, expected_frames);
        }
        assert!(budget.consume_frame(3), "第四帧用完条数预算");
    }

    #[test]
    fn the_byte_count_stops_a_single_huge_response() {
        // 反过来：一条 64 MiB 的响应必须在条数预算耗尽之前就让出。
        let mut budget = PollBudget::new(&limits(64, 256 * 1024));
        assert!(budget.consume_frame(64 * 1024 * 1024));
    }

    #[test]
    fn successfully_executed_frames_consume_the_frame_budget() {
        let limits = limits(4, 1 << 20);
        let context = ExecutionContext::new(limits.clone());
        let outbox = Outbox::new(
            Rc::new(Budget::new(1 << 20, 1 << 19)),
            Rc::new(Budget::new(1 << 24, 1 << 23)),
        );
        let mut session = Session::new(1);
        let mut assembler = RequestAssembler::new(limits.per_connection_input_limit);
        let mut budget = PollBudget::new(&limits);
        let mut pause = None;

        let pipeline = b"*2\r\n$3\r\nGET\r\n$6\r\nabsent\r\n".repeat(10);
        let handled = assembler
            .accept(&pipeline, |frame| {
                handle_frame(
                    frame,
                    &mut session,
                    &context,
                    &outbox,
                    &mut budget,
                    &mut pause,
                )
            })
            .unwrap();

        assert_eq!(handled, 4, "第四帧用完条数预算后必须停下");
        assert!(matches!(pause, Some(Pause::Budget)));
    }

    #[test]
    fn the_budget_does_not_underflow_when_reused() {
        let mut budget = PollBudget::new(&limits(1, 1 << 20));
        assert!(budget.consume_frame(0));
        // 到点之后继续调用不能回绕。
        assert!(budget.consume_frame(0));
        assert_eq!(budget.frames_remaining, 0);
    }
}
