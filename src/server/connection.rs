//! 连接的读取与写出任务。

use std::rc::Rc;
use std::time::Instant;

use bytes::{Bytes, BytesMut};

use super::backpressure::Budget;
use super::execute::{
    Dispatched, ExecutionContext, dispatch, write_blocking_pop_reply, write_error,
};
use super::list_waiters::ListWaiterRegistry;
use super::outbox::Outbox;
use super::session::Session;
use crate::command::{BlockingTimeout, parse_command};
use crate::config::BackpressureLimits;
use crate::net::TcpStream;
use crate::protocol::{AfterFrame, ProtocolError, RequestAssembler, RequestFrame};
use crate::runtime::executor::{spawn, yield_now};

/// 一条连接的运行参数。
pub struct ConnectionSetup {
    pub stream: TcpStream,
    pub context: Rc<ExecutionContext>,
    pub outbox: Outbox,
    pub client_id: u64,
    /// 单次 `recv` 的缓冲容量。
    pub read_buffer_capacity: usize,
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
/// `BLPOP` 会让读取侧长时间挂起。单任务设计下，挂起期间已经生成的响应就冲不
/// 出去，而客户端可能正等着那些响应才继续发送——直接死锁（crate 根文档不变量
/// 6）。分成两个任务之后，读取侧可以放心地等任意久，写出侧照常排空。
///
/// 代价是每连接多一个任务分配，以及每个 flush 批次一次 waker 往返。因为
/// [`run_ready_tasks`] 会把运行队列跑干，写出任务在**同一轮**里就能提交 send，
/// 所以一次请求-响应往返仍然只有一次 `io_uring_enter`。
///
/// [`run_ready_tasks`]: crate::runtime::executor::run_ready_tasks
pub fn serve(setup: ConnectionSetup) {
    let ConnectionSetup {
        stream,
        context,
        outbox,
        client_id,
        read_buffer_capacity,
        slot,
    } = setup;
    let stream = Rc::new(stream);

    spawn(write_loop(
        Rc::clone(&stream),
        outbox.clone(),
        Rc::clone(&slot),
    ))
    .detach();
    spawn(read_loop(
        stream,
        context,
        outbox,
        client_id,
        read_buffer_capacity,
        slot,
    ))
    .detach();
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

/// 读取并执行。
async fn read_loop(
    stream: Rc<TcpStream>,
    context: Rc<ExecutionContext>,
    outbox: Outbox,
    client_id: u64,
    read_buffer_capacity: usize,
    _slot: Rc<ConnectionSlot>,
) {
    let mut session = Session::new(client_id);
    let mut assembler = RequestAssembler::new(context.limits().per_connection_input_limit);
    let mut buffer = BytesMut::with_capacity(read_buffer_capacity);

    loop {
        // 读之前先看输出侧有没有空间。不读就是不收，TCP 窗口随之关闭，背压
        // 因此端到端传到客户端。
        outbox.wait_for_room().await;

        buffer.clear();
        buffer.reserve(read_buffer_capacity);
        let (received, returned) = stream.receive(buffer).await;
        buffer = returned;

        match received {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                tracing::debug!(client_id, %error, "读取失败，关闭连接");
                break;
            }
        }

        // 这一批（连同上一轮的残留）里的帧要处理干净，期间可能多次让出或阻塞。
        let mut unprocessed: &[u8] = &buffer;
        loop {
            outbox.wait_for_room().await;

            let mut budget = PollBudget::new(context.limits());
            let mut pause = None;
            let outcome = assembler.accept(unprocessed, |frame| {
                handle_frame(
                    frame,
                    &mut session,
                    &context,
                    &outbox,
                    &mut budget,
                    &mut pause,
                )
            });
            // 后续轮次只消化装配器里的残留，不再有新数据。
            unprocessed = &[];

            if let Err(error) = outcome {
                report_protocol_error(&outbox, client_id, &error);
                outbox.finish_reading();
                return;
            }

            match pause {
                None => break,
                Some(Pause::Budget) => yield_now().await,
                Some(Pause::Blocking { key, timeout }) => {
                    wait_for_element(&context, &outbox, key, timeout).await;
                }
            }
        }
    }

    outbox.finish_reading();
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
        Ok(None) => AfterFrame::Continue,
        Err(error) => {
            write_error(outbox, &error);
            // 排队期出错必须让 `EXEC` 整体拒绝，而不是执行剩下那些。
            session.note_queueing_error();
            // 错误也要计入预算：一百万条未知命令同样能独占 CPU。
            if budget.consume_frame(outbox.buffered_bytes()) {
                *pause = Some(Pause::Budget);
                return AfterFrame::Pause;
            }
            AfterFrame::Continue
        }
        Ok(Some(command)) => {
            let dispatched = dispatch(&command, arguments, session, context, outbox);
            // 交接放在命令执行完之后，`EXEC` 因此是整个事务结束才交接。
            context.signal_ready_keys();

            if let Dispatched::MustBlock { key, timeout } = dispatched {
                *pause = Some(Pause::Blocking { key, timeout });
                return AfterFrame::Pause;
            }

            let limits = context.limits();
            if outbox.buffered_bytes() >= limits.max_response_bytes_per_poll
                || outbox.is_saturated()
            {
                *pause = Some(Pause::Budget);
                return AfterFrame::Pause;
            }
            AfterFrame::Continue
        }
    }
}

/// `BLPOP`：等元素或等超时，然后写回复。
async fn wait_for_element(
    context: &ExecutionContext,
    outbox: &Outbox,
    key: Bytes,
    timeout: BlockingTimeout,
) {
    let deadline = match timeout {
        // `timeout 0` 一直等。不登记定时器，因此不占定时器堆的槽位；连接总数
        // 上限已经约束了永久阻塞的客户端数量。
        BlockingTimeout::Forever => None,
        BlockingTimeout::After(duration) => Some(Instant::now() + duration),
    };
    let blocking = ListWaiterRegistry::block_on_key(context.list_waiters(), &key, deadline);
    let element = blocking.await;
    write_blocking_pop_reply(outbox, &key, element.as_deref());
}

fn report_protocol_error(outbox: &Outbox, client_id: u64, error: &ProtocolError) {
    tracing::debug!(client_id, %error, "协议错误，回复后关闭连接");
    // 协议错误意味着字节流已经错位，回一条错误就必须关连接。
    outbox.write_response(|encoder| encoder.error("ERR", &error.to_string()));
}

/// 把累积的响应冲出去。
async fn write_loop(stream: Rc<TcpStream>, outbox: Outbox, _slot: Rc<ConnectionSlot>) {
    while let Some(chunk) = outbox.take_for_sending().await {
        let mut remaining = chunk;
        // 同一时刻只有一个在飞的 send（crate 根文档不变量 5）：这个任务顺序
        // 地 await 每一次发送，结构上就不可能并发。
        while !remaining.is_empty() {
            let (sent, returned) = stream.send(remaining).await;
            match sent {
                Ok(0) => {
                    // 不该发生；不作处理会变成死循环。
                    tracing::debug!("发送返回 0 字节，关闭连接");
                    let _ = stream.shutdown_both().await;
                    return;
                }
                Ok(sent) => {
                    outbox.confirm_sent(sent);
                    // 短写：按实际写出的字节数推进，剩下的继续发。
                    remaining = returned.slice(sent..);
                }
                Err(error) => {
                    tracing::debug!(%error, "发送失败，关闭连接");
                    // 双向关闭，好让挂在 recv 上的读取任务收尾。
                    let _ = stream.shutdown_both().await;
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PollBudget;
    use crate::config::BackpressureLimits;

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
    fn the_budget_does_not_underflow_when_reused() {
        let mut budget = PollBudget::new(&limits(1, 1 << 20));
        assert!(budget.consume_frame(0));
        // 到点之后继续调用不能回绕。
        assert!(budget.consume_frame(0));
        assert_eq!(budget.frames_remaining, 0);
    }
}
