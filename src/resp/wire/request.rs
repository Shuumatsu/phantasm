//! 请求帧的增量定界。
//!
//! 定界器跨多次 `recv` 记住进度：只读长度头、用算术跳过 bulk 内容，同时记下每个
//! 参数在帧内的位置。帧完整时按位置直接切出参数，因此 N 字节输入的总扫描代价是
//! O(N)，参数零拷贝借用输入。

use std::ops::Range;

use smallvec::SmallVec;

use super::error::ProtocolError;
use super::integer::parse_decimal;

/// 一个请求帧里最多允许的参数个数。与 Redis 的 `1024 * 1024` 一致。
const MAX_ARGUMENT_COUNT: usize = 1024 * 1024;

/// 单个 bulk string 的最大长度。对应 Redis 的 `proto-max-bulk-len`，
/// 这里取比 Redis 默认值（512 MiB）保守得多的 64 MiB。
pub const MAX_BULK_LENGTH: usize = 64 * 1024 * 1024;

/// 栈上内联存放的参数个数。`SET key value` 连同命令名是 3 个，超出才退化成堆分配。
const INLINE_ARGUMENT_CAPACITY: usize = 4;

/// `*` 或 `$` + 最多 20 位数字 + CRLF，留余量。在此长度内找不到 CRLF 即非法输入。
const MAX_HEADER_LINE_LENGTH: usize = 32;

/// 一个请求帧：命令名与其余参数，都是指向输入缓冲的切片。
///
/// 生命周期 `'input` 绑定到承载字节的缓冲（io_uring 的 provided buffer，或装配器里
/// 未处理的字节）。编译器因此保证帧不逃逸出它所属的那一批处理，需要长期持有就必须
/// 显式拷贝（crate 根文档不变量 4）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame<'input> {
    name: &'input [u8],
    arguments: SmallVec<[&'input [u8]; INLINE_ARGUMENT_CAPACITY]>,
}

impl<'input> RequestFrame<'input> {
    /// 命令名，即帧里的第一个参数。
    pub fn name(&self) -> &'input [u8] {
        self.name
    }

    /// 命令名之后的参数。
    pub fn arguments(&self) -> &[&'input [u8]] {
        &self.arguments
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ScanOutcome<'input> {
    /// 输入的前 `frame_len` 个字节构成一个请求帧。
    Frame {
        frame: RequestFrame<'input>,
        frame_len: usize,
    },
    /// 输入的前 `frame_len` 个字节是空帧（`*0` 或 `*<负数>`）。Redis 消费掉、不执行、
    /// 不回复，照做才能守住「每请求恰好一个响应」。
    Empty { frame_len: usize },
    /// 还没凑出完整帧；进度已记在定界器里。
    NeedMoreData,
}

/// 增量帧定界器。
///
/// 调用约定：每次 [`scan`](Self::scan) 传入的切片必须从"下一个待定界帧"的起点
/// 开始。进度与参数位置都相对于当前帧起点记录，所以调用方把未消费的尾巴拷到别的
/// 缓冲时无需做偏移换算。
#[derive(Debug, Default)]
pub(super) struct RequestFrameScanner {
    state: ScanState,
    /// 未完成帧里已定界的字节数，相对于当前帧起点。
    scanned: usize,
    /// 已定界参数在帧内的位置，相对于当前帧起点。
    ///
    /// 按实际定界出的参数增长，不按数组头声明的个数预留：否则 10 字节的
    /// `*1048576\r\n` 就能撬动 16 MiB 分配。
    arguments: SmallVec<[Range<usize>; INLINE_ARGUMENT_CAPACITY]>,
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
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn scan<'input>(
        &mut self,
        input: &'input [u8],
    ) -> Result<ScanOutcome<'input>, ProtocolError> {
        loop {
            match self.state {
                ScanState::AwaitingArrayHeader => {
                    let Some(line) = read_header_line(input, self.scanned)? else {
                        return Ok(ScanOutcome::NeedMoreData);
                    };
                    let argument_count = parse_array_header(line.content)?;
                    self.scanned = line.end;

                    if argument_count == 0 {
                        return Ok(self.finish_frame(input));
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
                    self.arguments.push(line.end..line.end + body_length);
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
                        return Ok(self.finish_frame(input));
                    }
                    self.state = ScanState::AwaitingBulkHeader {
                        arguments_remaining: arguments_remaining - 1,
                    };
                }
            }
        }
    }

    /// 帧定界完成：按记下的位置切出参数，复位状态，准备定界下一帧。
    fn finish_frame<'input>(&mut self, input: &'input [u8]) -> ScanOutcome<'input> {
        let frame_len = self.scanned;
        self.state = ScanState::AwaitingArrayHeader;
        self.scanned = 0;
        // 取走而不是清空：参数多的帧撑大的容量不随连接一直留着。
        let arguments = std::mem::take(&mut self.arguments);

        match arguments.split_first() {
            None => ScanOutcome::Empty { frame_len },
            Some((name, rest)) => ScanOutcome::Frame {
                frame: RequestFrame {
                    name: &input[name.clone()],
                    arguments: rest.iter().map(|range| &input[range.clone()]).collect(),
                },
                frame_len,
            },
        }
    }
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

/// 解析 `*<n>`。`*0` 与任何 `*<负数>` 都返回 0，即空帧。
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
    use smallvec::SmallVec;

    use super::{
        MAX_ARGUMENT_COUNT, MAX_BULK_LENGTH, RequestFrame, RequestFrameScanner, ScanOutcome,
    };
    use crate::resp::wire::error::ProtocolError;

    fn encode(arguments: &[&[u8]]) -> Vec<u8> {
        let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
        for argument in arguments {
            encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
            encoded.extend_from_slice(argument);
            encoded.extend_from_slice(b"\r\n");
        }
        encoded
    }

    /// `arguments` 编码成的那一帧定界完成时的结果。
    fn complete<'a>(arguments: &[&'a [u8]]) -> ScanOutcome<'a> {
        let (&name, rest) = arguments.split_first().expect("请求至少要有命令名");
        ScanOutcome::Frame {
            frame: RequestFrame {
                name,
                arguments: SmallVec::from_slice(rest),
            },
            frame_len: encode(arguments).len(),
        }
    }

    #[track_caller]
    fn scan_error(input: &[u8]) -> ProtocolError {
        RequestFrameScanner::new()
            .scan(input)
            .expect_err("应当被判为协议错误")
    }

    // --- 定界 -------------------------------------------------------------

    #[test]
    fn splits_a_frame_into_name_and_borrowed_arguments() {
        let arguments: [&[u8]; 3] = [b"MSET", b"a", b"1"];
        let wire = encode(&arguments);
        let outcome = RequestFrameScanner::new().scan(&wire).unwrap();

        assert_eq!(outcome, complete(&arguments));
        let ScanOutcome::Frame { frame, .. } = outcome else {
            unreachable!()
        };
        assert_eq!(frame.name(), b"MSET");
        assert_eq!(frame.arguments(), [&b"a"[..], b"1"]);
    }

    #[test]
    fn arguments_may_contain_arbitrary_bytes() {
        let arguments: [&[u8]; 3] = [b"SET", b"we\r\n ird\x00", b""];
        let wire = encode(&arguments);
        assert_eq!(
            RequestFrameScanner::new().scan(&wire).unwrap(),
            complete(&arguments)
        );
    }

    #[test]
    fn reports_only_the_first_of_back_to_back_frames_then_resets() {
        let first: [&[u8]; 2] = [b"GET", b"key"];
        let second: [&[u8]; 1] = [b"PING"];
        let mut wire = encode(&first);
        wire.extend(encode(&second));
        let mut scanner = RequestFrameScanner::new();

        assert_eq!(scanner.scan(&wire).unwrap(), complete(&first));
        let rest = &wire[encode(&first).len()..];
        assert_eq!(scanner.scan(rest).unwrap(), complete(&second));
        assert_eq!(scanner.scan(&[]).unwrap(), ScanOutcome::NeedMoreData);
    }

    #[test]
    fn resumes_from_recorded_progress_at_every_split_point() {
        let arguments: [&[u8]; 3] = [b"SET", b"key", b"value"];
        let wire = encode(&arguments);

        for split_at in 0..wire.len() {
            let mut scanner = RequestFrameScanner::new();
            assert_eq!(
                scanner.scan(&wire[..split_at]).unwrap(),
                ScanOutcome::NeedMoreData,
                "在第 {split_at} 字节处切断时结论不对"
            );
            // 定界器要求入参始终从当前帧起点开始，所以补齐后从头再喂一次。
            assert_eq!(
                scanner.scan(&wire).unwrap(),
                complete(&arguments),
                "在第 {split_at} 字节处切断后续扫的结果不对"
            );
        }
    }

    #[test]
    fn tracks_progress_through_a_bulk_body_larger_than_one_delivery() {
        let body = vec![b'x'; 100_000];
        let arguments: [&[u8]; 3] = [b"SET", b"k", &body];
        let wire = encode(&arguments);
        let mut scanner = RequestFrameScanner::new();

        // 逐段喂入，每次都从帧起点开始（模拟未处理字节不断变长）。
        for end in (4096..wire.len()).step_by(4096) {
            assert_eq!(
                scanner.scan(&wire[..end]).unwrap(),
                ScanOutcome::NeedMoreData
            );
        }
        assert_eq!(scanner.scan(&wire).unwrap(), complete(&arguments));
    }

    #[test]
    fn empty_and_negative_array_headers_are_empty_frames() {
        let mut scanner = RequestFrameScanner::new();
        assert_eq!(
            scanner.scan(b"*0\r\n").unwrap(),
            ScanOutcome::Empty { frame_len: 4 }
        );
        assert_eq!(
            scanner.scan(b"*-1\r\n").unwrap(),
            ScanOutcome::Empty { frame_len: 5 }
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
}
