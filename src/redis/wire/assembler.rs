use std::ops::ControlFlow;

use super::error::ProtocolError;
use super::request::{RequestFrame, RequestFrameScanner, ScanOutcome};
use super::unprocessed::UnprocessedInput;

#[derive(Debug)]
pub struct RequestAssembler {
    scanner: RequestFrameScanner,
    unprocessed: UnprocessedInput,
}

impl RequestAssembler {
    pub fn new(unprocessed_limit: usize) -> Self {
        Self {
            scanner: RequestFrameScanner::new(),
            unprocessed: UnprocessedInput::new(unprocessed_limit),
        }
    }

    /// `handle` 返回 `Break` 时停下并原样交回，剩余字节留到下次。
    pub fn feed<B, Handle>(
        &mut self,
        arrived: &[u8],
        handle: Handle,
    ) -> Result<ControlFlow<B>, ProtocolError>
    where
        Handle: FnMut(RequestFrame<'_>) -> ControlFlow<B>,
    {
        if self.unprocessed.is_empty() {
            let (flow, consumed) = drive_scanner(&mut self.scanner, arrived, handle)?;
            // 没消费完的尾巴必须拷走：`arrived` 是借来的 provided buffer，马上要归还。
            self.unprocessed.append(&arrived[consumed..])?;
            Ok(flow)
        } else {
            self.unprocessed.append(arrived)?;
            let (flow, consumed) =
                drive_scanner(&mut self.scanner, self.unprocessed.bytes(), handle)?;
            self.unprocessed.consume(consumed);
            Ok(flow)
        }
    }

    pub fn stash(&mut self, arrived: &[u8]) -> Result<(), ProtocolError> {
        self.unprocessed.append(arrived)
    }
}

fn drive_scanner<B, Handle>(
    scanner: &mut RequestFrameScanner,
    input: &[u8],
    mut handle: Handle,
) -> Result<(ControlFlow<B>, usize), ProtocolError>
where
    Handle: FnMut(RequestFrame<'_>) -> ControlFlow<B>,
{
    let mut consumed = 0;
    loop {
        match scanner.scan(&input[consumed..])? {
            ScanOutcome::NeedMoreData => return Ok((ControlFlow::Continue(()), consumed)),
            ScanOutcome::Empty { frame_len } => consumed += frame_len,
            ScanOutcome::Frame { frame, frame_len } => {
                consumed += frame_len;
                if let ControlFlow::Break(stop) = handle(frame) {
                    return Ok((ControlFlow::Break(stop), consumed));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use super::RequestAssembler;

    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    const PROVIDED_BUFFER_SIZE: usize = 16 * 1024;
    const FRAMES_PER_BATCH: usize = 64;

    /// 与读取任务一样：每批至多 64 帧，批与批之间不追加输入，直到装配器需要更多数据。
    fn feed_in_batches(assembler: &mut RequestAssembler, arrived: &[u8]) -> usize {
        let mut handled = 0;
        let mut input = arrived;
        loop {
            let mut frames_left = FRAMES_PER_BATCH;
            let flow = assembler
                .feed(input, |_| {
                    handled += 1;
                    frames_left -= 1;
                    if frames_left == 0 {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                })
                .unwrap();
            if flow.is_continue() {
                return handled;
            }
            input = &[];
        }
    }

    #[test]
    fn a_pipeline_spanning_many_buffers_relocates_linearly() {
        let frames = 1 << 16;
        let wire = PING.repeat(frames);
        let mut assembler = RequestAssembler::new(1 << 20);

        let handled: usize = wire
            .chunks(PROVIDED_BUFFER_SIZE)
            .map(|buffer| feed_in_batches(&mut assembler, buffer))
            .sum();
        assert_eq!(handled, frames);
        assert!(assembler.unprocessed.relocated() <= 3 * wire.len());
    }

    #[test]
    fn a_backlog_drained_over_many_batches_relocates_linearly() {
        let frames = 1 << 16;
        let backlog = PING.repeat(frames);
        let mut assembler = RequestAssembler::new(1 << 20);

        for buffer in backlog.chunks(PROVIDED_BUFFER_SIZE) {
            assembler.stash(buffer).unwrap();
        }
        assert_eq!(feed_in_batches(&mut assembler, &[]), frames);
        assert!(assembler.unprocessed.relocated() <= 3 * backlog.len());
    }

    #[test]
    fn sliding_input_near_the_limit_relocates_linearly() {
        // 有效字节贴着上限：每次消费一帧、补回一帧，有效区间持续滑动。
        let limit = 64 * 1024;
        let backlog = PING.repeat((limit - PING.len()) / PING.len());
        let rounds = 10_000;
        let mut assembler = RequestAssembler::new(limit);

        assembler.stash(&backlog).unwrap();
        for _ in 0..rounds {
            let flow = assembler.feed(PING, |_| ControlFlow::Break(())).unwrap();
            assert!(flow.is_break());
        }
        let input = backlog.len() + rounds * PING.len();
        assert!(assembler.unprocessed.relocated() <= 3 * input);
    }
}
