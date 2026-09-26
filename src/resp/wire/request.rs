//! 请求帧的定界与拆分。
//!
//! 两步分开是为了复杂度：定界器跨多次 `recv` 记住进度，只走长度头、用算术跳过
//! bulk 内容，因此 N 字节输入的总扫描代价是 O(N)。合成一步（每来一点数据就从头
//! 重解析）在客户端逐字节发送时是 O(N²)。

use smallvec::SmallVec;

use super::error::ProtocolError;
use super::integer::parse_decimal;

/// 一个请求帧里最多允许的参数个数。与 Redis 的 `1024 * 1024` 一致。
pub const MAX_ARGUMENT_COUNT: usize = 1024 * 1024;

/// 单个 bulk string 的最大长度。对应 Redis 的 `proto-max-bulk-len`，
/// 这里取比 Redis 默认值（512 MiB）保守得多的 64 MiB。
pub const MAX_BULK_LENGTH: usize = 64 * 1024 * 1024;

/// 栈上内联存放的参数个数。`SET key value` 是 3 个，超出才退化成堆分配。
const INLINE_ARGUMENT_CAPACITY: usize = 4;

/// `*` 或 `$` + 最多 20 位数字 + CRLF，留余量。在此长度内找不到 CRLF 即非法输入。
const MAX_HEADER_LINE_LENGTH: usize = 32;

/// 一个请求帧：一串指向输入缓冲的参数切片，至少一个。
///
/// 生命周期 `'input` 绑定到承载字节的缓冲（io_uring 的 provided buffer，或连接
/// 的残留拼接缓冲）。编译器因此保证帧不会被存进 [`crate::engine`]——需要长期持有
/// 就必须显式拷贝（crate 根文档不变量 3、4）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame<'input> {
    arguments: SmallVec<[&'input [u8]; INLINE_ARGUMENT_CAPACITY]>,
}

impl<'input> RequestFrame<'input> {
    /// 参数个数。含命令名本身，所以 `GET key` 是 2。
    pub fn argument_count(&self) -> usize {
        self.arguments.len()
    }

    /// 取第 `index` 个参数；越界返回 `None`。
    pub fn argument(&self, index: usize) -> Option<&'input [u8]> {
        self.arguments.get(index).copied()
    }

    /// 全部参数。
    pub fn arguments(&self) -> &[&'input [u8]] {
        &self.arguments
    }

    /// 第一个参数（命令名）与其余参数。
    pub fn split_first(&self) -> (&'input [u8], &[&'input [u8]]) {
        let (first, rest) = self
            .arguments
            .split_first()
            .expect("空帧不构造 RequestFrame");
        (*first, rest)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanOutcome {
    /// 输入的前 `frame_len` 个字节构成一个完整帧。
    Complete { frame_len: usize },
    /// 还没凑出完整帧；进度已记在扫描器里。
    NeedMoreData,
}

/// 增量帧定界器。
///
/// 调用约定：每次 [`scan`](Self::scan) 传入的切片必须从"下一个待定界帧"的起点
/// 开始。进度相对于当前帧起点记录，所以调用方把残留尾巴拷到别的缓冲时无需做
/// 偏移换算。
#[derive(Debug, Default)]
pub(crate) struct RequestFrameScanner {
    state: ScanState,
    /// 未完成帧里已定界的字节数，相对于 `scan` 入参的起点。
    scanned: usize,
}

#[derive(Debug, Default, Clone, Copy)]
enum ScanState {
    /// 等 `*<n>\r\n`。
    #[default]
    AwaitingArrayHeader,
    /// 数组头已读到，还有 `arguments_remaining` 个参数要定界（含即将读头的这个）。
    AwaitingBulkHeader { arguments_remaining: usize },
    /// bulk 头已读到，还要跳过 `body_bytes_remaining` 个字节（内容 + 尾部 CRLF）。
    SkippingBulkBody {
        arguments_remaining: usize,
        body_bytes_remaining: usize,
    },
}

impl RequestFrameScanner {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// 是否停在帧边界上（没有半个帧悬着）。
    pub(crate) fn is_at_frame_boundary(&self) -> bool {
        matches!(self.state, ScanState::AwaitingArrayHeader) && self.scanned == 0
    }

    pub(crate) fn scan(&mut self, input: &[u8]) -> Result<ScanOutcome, ProtocolError> {
        loop {
            match self.state {
                ScanState::AwaitingArrayHeader => {
                    let Some(line) = read_header_line(input, self.scanned)? else {
                        return Ok(ScanOutcome::NeedMoreData);
                    };
                    let argument_count = parse_array_header(line.content)?;
                    self.scanned = line.end;

                    if argument_count == 0 {
                        // `*0` / `*-1`：Redis 视为空指令，消费掉即可。
                        return Ok(self.finish_frame());
                    }
                    self.state = ScanState::AwaitingBulkHeader {
                        arguments_remaining: argument_count,
                    };
                }

                ScanState::AwaitingBulkHeader {
                    arguments_remaining,
                } => {
                    let Some(line) = read_header_line(input, self.scanned)? else {
                        return Ok(ScanOutcome::NeedMoreData);
                    };
                    let body_length = parse_bulk_header(line.content)?;
                    self.scanned = line.end;
                    self.state = ScanState::SkippingBulkBody {
                        arguments_remaining,
                        // +2 是内容后面的 CRLF。
                        body_bytes_remaining: body_length + super::CRLF.len(),
                    };
                }

                ScanState::SkippingBulkBody {
                    arguments_remaining,
                    body_bytes_remaining,
                } => {
                    let available = input.len() - self.scanned;
                    if available < body_bytes_remaining {
                        // 记下进度，下次不重扫已跳过的内容。
                        self.scanned += available;
                        self.state = ScanState::SkippingBulkBody {
                            arguments_remaining,
                            body_bytes_remaining: body_bytes_remaining - available,
                        };
                        return Ok(ScanOutcome::NeedMoreData);
                    }

                    let crlf_at = self.scanned + body_bytes_remaining - super::CRLF.len();
                    if &input[crlf_at..crlf_at + super::CRLF.len()] != super::CRLF {
                        return Err(ProtocolError::MissingCrlfAfterBulk);
                    }
                    self.scanned += body_bytes_remaining;

                    if arguments_remaining == 1 {
                        return Ok(self.finish_frame());
                    }
                    self.state = ScanState::AwaitingBulkHeader {
                        arguments_remaining: arguments_remaining - 1,
                    };
                }
            }
        }
    }

    /// 帧定界完成：复位状态，准备定界下一帧。
    fn finish_frame(&mut self) -> ScanOutcome {
        let frame_len = self.scanned;
        self.state = ScanState::AwaitingArrayHeader;
        self.scanned = 0;
        ScanOutcome::Complete { frame_len }
    }
}

/// 把一个已定界的完整帧拆成参数切片。
///
/// `*0\r\n` 这种空帧返回 `None`：Redis 消费掉、不执行、不回复，本服务照做。
///
/// `frame_bytes` 必须恰好是 [`RequestFrameScanner::scan`] 报告的
/// `Complete { frame_len }` 那一段。不是则返回
/// [`ProtocolError::TruncatedFrame`]——定界器与拆分器不一致属于 bug，但返回
/// 错误而不是 panic，以免成为可被触发的崩溃点。
pub(crate) fn split_frame(frame_bytes: &[u8]) -> Result<Option<RequestFrame<'_>>, ProtocolError> {
    let mut cursor = 0;

    let header = read_header_line(frame_bytes, cursor)?.ok_or(ProtocolError::TruncatedFrame)?;
    let argument_count = parse_array_header(header.content)?;
    cursor = header.end;

    // 容量按实际解析出的参数自然增长。`with_capacity(argument_count)` 会让一个
    // 10 字节的 `*1048576\r\n` 撬动 16 MiB 分配。
    let mut arguments = SmallVec::new();

    for _ in 0..argument_count {
        let header = read_header_line(frame_bytes, cursor)?.ok_or(ProtocolError::TruncatedFrame)?;
        let body_length = parse_bulk_header(header.content)?;
        cursor = header.end;

        let body_end = cursor
            .checked_add(body_length)
            .ok_or(ProtocolError::InvalidBulkLength)?;
        let frame_end = body_end
            .checked_add(super::CRLF.len())
            .ok_or(ProtocolError::InvalidBulkLength)?;
        if frame_bytes.len() < frame_end {
            return Err(ProtocolError::TruncatedFrame);
        }
        if &frame_bytes[body_end..frame_end] != super::CRLF {
            return Err(ProtocolError::MissingCrlfAfterBulk);
        }

        arguments.push(&frame_bytes[cursor..body_end]);
        cursor = frame_end;
    }

    if cursor != frame_bytes.len() {
        // 定界器给的长度和拆分器走出来的长度不一致。
        return Err(ProtocolError::TruncatedFrame);
    }
    Ok((!arguments.is_empty()).then_some(RequestFrame { arguments }))
}

struct HeaderLine<'input> {
    /// 不含 CRLF 的行内容，例如 `*3` 或 `$5`。
    content: &'input [u8],
    /// CRLF 之后在 `input` 里的偏移。
    end: usize,
}

/// 从 `input[from..]` 读一行以 CRLF 结尾的长度头。
///
/// `Ok(None)` 表示数据还不够；只在"合法头部不可能这么长"时报错。
fn read_header_line(input: &[u8], from: usize) -> Result<Option<HeaderLine<'_>>, ProtocolError> {
    let window = &input[from..];
    let searchable = window.len().min(MAX_HEADER_LINE_LENGTH);

    let Some(carriage_return_at) = memchr::memchr(b'\r', &window[..searchable]) else {
        return if window.len() >= MAX_HEADER_LINE_LENGTH {
            Err(ProtocolError::HeaderLineTooLong)
        } else {
            Ok(None)
        };
    };

    let line_feed_at = carriage_return_at + 1;
    if line_feed_at >= window.len() {
        // 只收到了 `\r`，等 `\n`。
        return Ok(None);
    }
    if window[line_feed_at] != b'\n' {
        return Err(ProtocolError::UnterminatedHeaderLine);
    }

    Ok(Some(HeaderLine {
        content: &window[..carriage_return_at],
        end: from + line_feed_at + 1,
    }))
}

/// 解析 `*<n>`。返回 0 表示空指令——`*0` 与任何 `*<负数>` 都消费掉、不执行、不回复。
fn parse_array_header(line: &[u8]) -> Result<usize, ProtocolError> {
    let Some((&marker, digits)) = line.split_first() else {
        return Err(ProtocolError::EmptyHeaderLine);
    };
    if marker != b'*' {
        return Err(ProtocolError::ExpectedArrayHeader { found: marker });
    }

    let count = parse_decimal(digits).ok_or(ProtocolError::InvalidMultibulkLength)?;
    if count <= 0 {
        return Ok(0);
    }
    if count as u64 > MAX_ARGUMENT_COUNT as u64 {
        return Err(ProtocolError::InvalidMultibulkLength);
    }
    Ok(count as usize)
}

/// 解析 `$<len>`。负长度非法：null bulk 只能出现在响应里。
fn parse_bulk_header(line: &[u8]) -> Result<usize, ProtocolError> {
    let Some((&marker, digits)) = line.split_first() else {
        return Err(ProtocolError::EmptyHeaderLine);
    };
    if marker != b'$' {
        return Err(ProtocolError::ExpectedBulkHeader { found: marker });
    }

    let length = parse_decimal(digits).ok_or(ProtocolError::InvalidBulkLength)?;
    if length < 0 || length as u64 > MAX_BULK_LENGTH as u64 {
        return Err(ProtocolError::InvalidBulkLength);
    }
    Ok(length as usize)
}

#[cfg(test)]
mod tests {
    use super::{RequestFrameScanner, ScanOutcome, split_frame};
    use crate::resp::wire::error::ProtocolError;
    use crate::resp::wire::{MAX_ARGUMENT_COUNT, MAX_BULK_LENGTH};

    fn encode(arguments: &[&[u8]]) -> Vec<u8> {
        let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
        for argument in arguments {
            encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
            encoded.extend_from_slice(argument);
            encoded.extend_from_slice(b"\r\n");
        }
        encoded
    }

    #[track_caller]
    fn scan_error(input: &[u8]) -> ProtocolError {
        RequestFrameScanner::new()
            .scan(input)
            .expect_err("应当被判为协议错误")
    }

    // --- 定界器 -----------------------------------------------------------

    #[test]
    fn reports_exact_frame_length_then_resets() {
        let wire = encode(&[b"GET", b"key"]);
        let mut scanner = RequestFrameScanner::new();

        assert_eq!(
            scanner.scan(&wire).unwrap(),
            ScanOutcome::Complete {
                frame_len: wire.len()
            }
        );
        assert_eq!(scanner.scan(&[]).unwrap(), ScanOutcome::NeedMoreData);
        assert!(scanner.is_at_frame_boundary());
    }

    #[test]
    fn resumes_from_recorded_progress_at_every_split_point() {
        let wire = encode(&[b"SET", b"key", b"value"]);

        for split_at in 0..=wire.len() {
            let mut scanner = RequestFrameScanner::new();
            assert_eq!(
                scanner.scan(&wire[..split_at]).unwrap(),
                if split_at == wire.len() {
                    ScanOutcome::Complete {
                        frame_len: wire.len(),
                    }
                } else {
                    ScanOutcome::NeedMoreData
                },
                "在第 {split_at} 字节处切断时结论不对"
            );
            // 定界器要求入参始终从当前帧起点开始，所以补齐后从头再喂一次。
            if split_at < wire.len() {
                assert_eq!(
                    scanner.scan(&wire).unwrap(),
                    ScanOutcome::Complete {
                        frame_len: wire.len()
                    }
                );
            }
        }
    }

    #[test]
    fn tracks_progress_through_a_bulk_body_larger_than_one_delivery() {
        let body = vec![b'x'; 100_000];
        let wire = encode(&[b"SET", b"k", &body]);
        let mut scanner = RequestFrameScanner::new();

        // 逐段喂入，每次都从帧起点开始（模拟残留缓冲不断变长）。
        for end in (4096..wire.len()).step_by(4096) {
            assert_eq!(
                scanner.scan(&wire[..end]).unwrap(),
                ScanOutcome::NeedMoreData
            );
        }
        assert_eq!(
            scanner.scan(&wire).unwrap(),
            ScanOutcome::Complete {
                frame_len: wire.len()
            }
        );
    }

    #[test]
    fn frame_boundary_is_false_while_a_frame_is_pending() {
        let wire = encode(&[b"GET", b"key"]);
        let mut scanner = RequestFrameScanner::new();
        assert!(scanner.is_at_frame_boundary());

        assert_eq!(scanner.scan(&wire[..5]).unwrap(), ScanOutcome::NeedMoreData);
        assert!(!scanner.is_at_frame_boundary());
    }

    #[test]
    fn treats_empty_and_negative_array_headers_as_empty_frames() {
        let mut scanner = RequestFrameScanner::new();
        assert_eq!(
            scanner.scan(b"*0\r\n").unwrap(),
            ScanOutcome::Complete { frame_len: 4 }
        );
        assert_eq!(
            scanner.scan(b"*-1\r\n").unwrap(),
            ScanOutcome::Complete { frame_len: 5 }
        );
    }

    // --- 畸形输入 ---------------------------------------------------------

    #[test]
    fn rejects_inline_commands() {
        assert_eq!(
            scan_error(b"GET key\r\n"),
            ProtocolError::ExpectedArrayHeader { found: b'G' }
        );
    }

    #[test]
    fn rejects_malformed_headers() {
        assert_eq!(
            scan_error(b"*1\r\n+OK\r\n"),
            ProtocolError::ExpectedBulkHeader { found: b'+' }
        );
        assert_eq!(scan_error(b"*x\r\n"), ProtocolError::InvalidMultibulkLength);
        assert_eq!(
            scan_error(b"*1\r\n$x\r\n"),
            ProtocolError::InvalidBulkLength
        );
        assert_eq!(
            scan_error(b"*1\r\n$-1\r\n"),
            ProtocolError::InvalidBulkLength,
            "null bulk 只能出现在响应里"
        );
        assert_eq!(scan_error(b"*1\rX"), ProtocolError::UnterminatedHeaderLine);
        assert_eq!(scan_error(b"\r\n"), ProtocolError::EmptyHeaderLine);
    }

    #[test]
    fn rejects_bulk_payload_not_followed_by_crlf() {
        assert_eq!(
            scan_error(b"*1\r\n$3\r\nabcXX"),
            ProtocolError::MissingCrlfAfterBulk
        );
    }

    #[test]
    fn rejects_counts_and_lengths_beyond_limits() {
        let too_many = format!("*{}\r\n", MAX_ARGUMENT_COUNT + 1);
        assert_eq!(
            scan_error(too_many.as_bytes()),
            ProtocolError::InvalidMultibulkLength
        );
        let too_big = format!("*1\r\n${}\r\n", MAX_BULK_LENGTH + 1);
        assert_eq!(
            scan_error(too_big.as_bytes()),
            ProtocolError::InvalidBulkLength
        );
    }

    #[test]
    fn rejects_garbage_without_crlf_before_buffering_it_all() {
        assert_eq!(scan_error(&[b'*'; 128]), ProtocolError::HeaderLineTooLong);
    }

    // --- 拆分器 -----------------------------------------------------------

    #[test]
    fn splits_arguments_as_borrowed_slices() {
        let wire = encode(&[b"MSET", b"a", b"1"]);
        let frame = split_frame(&wire).unwrap().unwrap();

        assert_eq!(frame.argument_count(), 3);
        assert_eq!(frame.arguments(), [&b"MSET"[..], b"a", b"1"]);
        assert_eq!(frame.argument(0), Some(&b"MSET"[..]));
        assert_eq!(frame.argument(3), None);
        assert_eq!(frame.split_first(), (&b"MSET"[..], &[&b"a"[..], b"1"][..]));
    }

    #[test]
    fn splits_arguments_containing_arbitrary_bytes() {
        let payload: &[u8] = b"we\r\n ird\x00";
        let wire = encode(&[b"SET", payload, b""]);
        let frame = split_frame(&wire).unwrap().unwrap();
        assert_eq!(frame.arguments(), [&b"SET"[..], payload, b""]);
    }

    #[test]
    fn empty_array_header_splits_into_no_frame() {
        assert!(split_frame(b"*0\r\n").unwrap().is_none());
        assert!(split_frame(b"*-1\r\n").unwrap().is_none());
    }

    #[test]
    fn rejects_a_frame_that_is_not_exactly_one_frame() {
        let wire = encode(&[b"GET", b"key"]);
        assert_eq!(
            split_frame(&wire[..wire.len() - 1]),
            Err(ProtocolError::TruncatedFrame)
        );
        assert_eq!(split_frame(&[]), Err(ProtocolError::TruncatedFrame));

        let mut two_frames = wire.clone();
        two_frames.extend(&wire);
        assert_eq!(
            split_frame(&two_frames),
            Err(ProtocolError::TruncatedFrame),
            "多出一帧说明定界长度不对，必须报错"
        );
    }
}
