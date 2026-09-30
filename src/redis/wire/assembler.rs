use std::ops::ControlFlow;

use bytes::BytesMut;

use super::error::ProtocolError;
use super::request::{RequestFrame, RequestFrameScanner, ScanOutcome};

#[derive(Debug)]
pub struct RequestAssembler {
    scanner: RequestFrameScanner,
    unprocessed: BytesMut,
    unprocessed_limit: usize,
}

impl RequestAssembler {
    pub fn new(unprocessed_limit: usize) -> Self {
        Self {
            scanner: RequestFrameScanner::new(),
            unprocessed: BytesMut::new(),
            unprocessed_limit,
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
            self.stash(&arrived[consumed..])?;
            Ok(flow)
        } else {
            self.stash(arrived)?;
            let (flow, consumed) = drive_scanner(&mut self.scanner, &self.unprocessed, handle)?;
            self.compact_unprocessed(consumed);
            Ok(flow)
        }
    }

    pub fn stash(&mut self, arrived: &[u8]) -> Result<(), ProtocolError> {
        if self.unprocessed.len() + arrived.len() > self.unprocessed_limit {
            return Err(ProtocolError::UnprocessedInputLimitExceeded);
        }
        self.unprocessed.extend_from_slice(arrived);
        Ok(())
    }

    /// 显式挪动而非 `Buf::advance`：容量行为不依赖 `bytes` 内部的 reclaim 策略。
    fn compact_unprocessed(&mut self, consumed: usize) {
        if consumed == 0 {
            return;
        }
        let leftover_len = self.unprocessed.len() - consumed;
        if leftover_len > 0 {
            self.unprocessed.copy_within(consumed.., 0);
        }
        self.unprocessed.truncate(leftover_len);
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
