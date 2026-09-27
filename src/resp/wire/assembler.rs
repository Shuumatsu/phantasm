//! 把陆续到达的字节拼装成请求帧。

use std::ops::ControlFlow;

use bytes::BytesMut;

use super::error::ProtocolError;
use super::request::{RequestFrame, RequestFrameScanner, ScanOutcome, split_frame};

/// 每个连接一个：持有帧定界器和已到达、还没处理的字节。
///
/// 两条路径：
///
/// * 没有未处理字节（绝大多数情况）时帧直接借用 `arrived`，即直接借用 io_uring 的
///   provided buffer，零拷贝。成立的前提是 [`RequestFrame`] 的生命周期参数——
///   帧不可能比 `arrived` 活得更久，buffer 处理完即可归还缓冲池。
/// * 有未处理字节时，先把 `arrived` 拼到它们后面再解析。
#[derive(Debug)]
pub struct RequestAssembler {
    scanner: RequestFrameScanner,
    /// 已到达、还没处理的字节：不完整的帧尾、暂停后剩下的帧、[`stash`](Self::stash)
    /// 收下的数据。通常为空。
    unprocessed: BytesMut,
    /// `unprocessed` 允许涨到多大；超过就判定客户端在滥用，关连接。
    unprocessed_limit: usize,
}

impl RequestAssembler {
    /// `unprocessed_limit` 必须大于 [`MAX_BULK_LENGTH`](super::MAX_BULK_LENGTH)：
    /// 跨越多个 provided buffer 的大 bulk 要在这里攒齐。
    pub fn new(unprocessed_limit: usize) -> Self {
        debug_assert!(
            unprocessed_limit > super::MAX_BULK_LENGTH,
            "未处理字节的上限必须容得下一个最大的 bulk，否则合法请求会被当成滥用"
        );
        Self {
            scanner: RequestFrameScanner::new(),
            unprocessed: BytesMut::new(),
            unprocessed_limit,
        }
    }

    /// 当前攒着的未处理字节数。
    pub fn buffered_bytes(&self) -> usize {
        self.unprocessed.len()
    }

    /// 是否停在帧边界上（没有半个帧悬着）。
    pub fn is_at_frame_boundary(&self) -> bool {
        self.unprocessed.is_empty() && self.scanner.is_at_frame_boundary()
    }

    /// 喂入一段新到达的字节，对其中每个完整帧调用 `handle`，直到完整帧耗尽或
    /// `handle` 要求停下。
    ///
    /// `handle` 返回 `Break` 时原样交回调用方，剩余字节留到下次；返回 `Continue`
    /// 表示完整帧已全部处理。空帧（`*0\r\n`）静默消费，不调用 `handle`：Redis 对它
    /// 不执行也不回复，照做才能守住「每请求恰好一个响应」。
    pub fn accept<B, Handle>(
        &mut self,
        arrived: &[u8],
        handle: Handle,
    ) -> Result<ControlFlow<B>, ProtocolError>
    where
        Handle: FnMut(RequestFrame<'_>) -> ControlFlow<B>,
    {
        if self.unprocessed.is_empty() {
            let (flow, consumed) = drive_scanner(&mut self.scanner, arrived, handle)?;
            // 没消费完的尾巴必须拷走：`arrived` 是借来的 provided buffer，马上要
            // 归还缓冲池。正常情况下尾巴只有几十字节。
            self.stash(&arrived[consumed..])?;
            Ok(flow)
        } else {
            self.stash(arrived)?;
            let (flow, consumed) = drive_scanner(&mut self.scanner, &self.unprocessed, handle)?;
            self.compact_unprocessed(consumed);
            Ok(flow)
        }
    }

    /// 收下一段新到达的字节，不定界也不处理，留到下次 [`accept`](Self::accept)。
    ///
    /// 连接的请求处理挂起期间（`BLPOP`）仍要接收，否则看不到对端关闭；但后面的帧
    /// 必须等挂起解除才能处理。
    pub fn stash(&mut self, arrived: &[u8]) -> Result<(), ProtocolError> {
        if self.unprocessed.len() + arrived.len() > self.unprocessed_limit {
            return Err(ProtocolError::InputBufferLimitExceeded);
        }
        self.unprocessed.extend_from_slice(arrived);
        Ok(())
    }

    /// 把未消费的尾巴挪到缓冲开头，复用同一块分配。
    ///
    /// 显式挪动而非 `Buf::advance`：后者让起始指针一路向前、可用容量随之缩小，
    /// 何时回收取决于 `bytes` 内部的 reclaim 策略。尾巴通常极小，挪一次的代价
    /// 换来完全可预测的容量行为。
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

/// 在一段连续输入上反复定界 + 拆分，直到数据不够或 `handle` 要求停下。
///
/// 返回 `(handle 的决定, 已消费字节数)`。
fn drive_scanner<B, Handle>(
    scanner: &mut RequestFrameScanner,
    input: &[u8],
    mut handle: Handle,
) -> Result<(ControlFlow<B>, usize), ProtocolError>
where
    Handle: FnMut(RequestFrame<'_>) -> ControlFlow<B>,
{
    let mut consumed = 0;

    while let ScanOutcome::Complete { frame_len } = scanner.scan(&input[consumed..])? {
        let frame_bytes = &input[consumed..consumed + frame_len];
        consumed += frame_len;

        let Some(frame) = split_frame(frame_bytes)? else {
            continue;
        };

        if let ControlFlow::Break(stop) = handle(frame) {
            return Ok((ControlFlow::Break(stop), consumed));
        }
    }

    Ok((ControlFlow::Continue(()), consumed))
}
