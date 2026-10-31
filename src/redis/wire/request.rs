use std::ops::Range;

use smallvec::SmallVec;

use super::error::ProtocolError;

const MAX_ARGUMENT_COUNT: usize = 1024 * 1024;

/// 对应 Redis 的 `proto-max-bulk-len`，有意比其默认值（512 MiB）保守。
pub const MAX_BULK_LENGTH: usize = 64 * 1024 * 1024;

const INLINE_ARGUMENT_CAPACITY: usize = 4;

/// `*`/`$` + 至多 20 位数字 + CRLF，再留余量。
const MAX_HEADER_LINE_LENGTH: usize = 32;

#[derive(Debug)]
pub struct RequestFrame<'input> {
    name: &'input [u8],
    arguments: SmallVec<[&'input [u8]; INLINE_ARGUMENT_CAPACITY]>,
}

impl<'input> RequestFrame<'input> {
    pub fn name(&self) -> &'input [u8] {
        self.name
    }

    pub fn arguments(&self) -> &[&'input [u8]] {
        &self.arguments
    }
}

/// 把 `arguments` 编码成一帧请求接在 `wire` 后面：bulk string 数组，请求唯一的形式。
pub fn encode_request(wire: &mut Vec<u8>, arguments: &[impl AsRef<[u8]>]) {
    write_header_line(wire, b'*', arguments.len());
    for argument in arguments {
        let argument = argument.as_ref();
        write_header_line(wire, b'$', argument.len());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(super::CRLF);
    }
}

fn write_header_line(wire: &mut Vec<u8>, marker: u8, count: usize) {
    wire.push(marker);
    wire.extend_from_slice(itoa::Buffer::new().format(count).as_bytes());
    wire.extend_from_slice(super::CRLF);
}

#[derive(Debug)]
pub(super) enum ScanOutcome<'input> {
    Frame {
        frame: RequestFrame<'input>,
        len: usize,
    },
    /// `*0` 或 `*<负数>`：与 Redis 一样消费掉、不执行、不回复。
    Empty {
        len: usize,
    },
    NeedMoreData,
}

/// 每次 [`scan`](Self::scan) 的入参必须从当前帧起点开始：进度与参数位置都相对它记录。
#[derive(Debug, Default)]
pub(super) struct RequestFrameScanner {
    state: ScanState,
    scanned: usize,
    /// 按实际定界出的参数增长，不按数组头声明的个数预留：否则 10 字节的
    /// `*1048576\r\n` 就能撬动 16 MiB 分配。
    arguments: SmallVec<[Range<usize>; INLINE_ARGUMENT_CAPACITY]>,
}

#[derive(Debug, Default, Clone, Copy)]
enum ScanState {
    #[default]
    AwaitingArrayHeader,
    AwaitingBulkHeader {
        arguments_remaining: usize,
    },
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
                    let Some(line) = read_header_line(input, self.scanned, HeaderKind::Array)?
                    else {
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
                    let Some(line) = read_header_line(input, self.scanned, HeaderKind::Bulk)?
                    else {
                        return Ok(ScanOutcome::NeedMoreData);
                    };
                    let body_length = parse_bulk_header(line.content)?;
                    self.scanned = line.end;
                    self.arguments.push(line.end..line.end + body_length);
                    self.state = ScanState::SkippingBulkBody {
                        arguments_remaining,
                        body_bytes_remaining: body_length + super::CRLF.len(),
                    };
                }

                ScanState::SkippingBulkBody {
                    arguments_remaining,
                    body_bytes_remaining,
                } => {
                    let available = input.len() - self.scanned;
                    if available < body_bytes_remaining {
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

    fn finish_frame<'input>(&mut self, input: &'input [u8]) -> ScanOutcome<'input> {
        let len = self.scanned;
        self.state = ScanState::AwaitingArrayHeader;
        self.scanned = 0;
        // 取走而非清空：参数多的帧撑大的容量不随连接一直留着。
        let arguments = std::mem::take(&mut self.arguments);

        match arguments.split_first() {
            None => ScanOutcome::Empty { len },
            Some((name, rest)) => ScanOutcome::Frame {
                frame: RequestFrame {
                    name: &input[name.clone()],
                    arguments: rest.iter().map(|range| &input[range.clone()]).collect(),
                },
                len,
            },
        }
    }
}

struct HeaderLine<'input> {
    content: &'input [u8],
    end: usize,
}

/// 头部行是数组头还是 bulk 头：两者过长时 Redis 的措辞不同。
enum HeaderKind {
    Array,
    Bulk,
}

impl HeaderKind {
    fn too_long(self) -> ProtocolError {
        match self {
            Self::Array => ProtocolError::MultibulkCountTooLong,
            Self::Bulk => ProtocolError::BulkCountTooLong,
        }
    }
}

fn read_header_line(
    input: &[u8],
    from: usize,
    kind: HeaderKind,
) -> Result<Option<HeaderLine<'_>>, ProtocolError> {
    let window = &input[from..];
    let searchable = window.len().min(MAX_HEADER_LINE_LENGTH);

    let Some(carriage_return_at) = memchr::memchr(b'\r', &window[..searchable]) else {
        return if window.len() >= MAX_HEADER_LINE_LENGTH {
            Err(kind.too_long())
        } else {
            Ok(None)
        };
    };

    let line_feed_at = carriage_return_at + 1;
    if line_feed_at >= window.len() {
        return Ok(None);
    }
    let found = window[line_feed_at];
    if found != b'\n' {
        return Err(ProtocolError::ExpectedLineFeed { found });
    }

    Ok(Some(HeaderLine {
        content: &window[..carriage_return_at],
        end: from + line_feed_at + 1,
    }))
}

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

/// 负长度非法：null bulk 只出现在响应里。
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

/// 严格按 RESP 的 `-?[0-9]+` 解析（前导零合法，与 Redis 一致），溢出判为非法。
fn parse_decimal(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    if digits.is_empty() {
        return None;
    }

    let mut magnitude: i64 = 0;
    for &byte in digits {
        let digit = byte.checked_sub(b'0').filter(|digit| *digit <= 9)?;
        magnitude = magnitude.checked_mul(10)?.checked_add(i64::from(digit))?;
    }

    Some(if negative { -magnitude } else { magnitude })
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_ARGUMENT_COUNT, MAX_BULK_LENGTH, MAX_HEADER_LINE_LENGTH, RequestFrameScanner,
        ScanOutcome, encode_request, parse_decimal,
    };
    use crate::redis::wire::error::ProtocolError;

    #[track_caller]
    fn scan_error(input: &[u8]) -> ProtocolError {
        RequestFrameScanner::new()
            .scan(input)
            .expect_err("应当被判为协议错误")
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
        assert_eq!(
            scan_error(b"*1\rX"),
            ProtocolError::ExpectedLineFeed { found: b'X' }
        );
        assert_eq!(scan_error(b"\r\n"), ProtocolError::EmptyHeaderLine);
    }

    #[test]
    fn rejects_a_bulk_body_not_followed_by_crlf() {
        assert_eq!(
            scan_error(b"*1\r\n$4\r\nPINGXX"),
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
        assert_eq!(
            scan_error(&[b'*'; 128]),
            ProtocolError::MultibulkCountTooLong
        );
    }

    #[test]
    fn a_header_line_is_rejected_once_it_reaches_the_length_limit() {
        let shorter = [b'*'; MAX_HEADER_LINE_LENGTH - 1];
        assert!(
            matches!(
                RequestFrameScanner::new().scan(&shorter).unwrap(),
                ScanOutcome::NeedMoreData
            ),
            "差一个字节到上限时还要等 CR"
        );
        assert_eq!(
            scan_error(&[b'*'; MAX_HEADER_LINE_LENGTH]),
            ProtocolError::MultibulkCountTooLong
        );

        let mut bulk = b"*1\r\n".to_vec();
        bulk.extend([b'$'; MAX_HEADER_LINE_LENGTH]);
        assert_eq!(scan_error(&bulk), ProtocolError::BulkCountTooLong);
    }

    #[test]
    fn empty_and_null_arrays_are_consumed_without_a_frame() {
        let mut scanner = RequestFrameScanner::new();
        assert!(matches!(
            scanner.scan(b"*0\r\n").unwrap(),
            ScanOutcome::Empty { len: 4 }
        ));
        assert!(matches!(
            scanner.scan(b"*-1\r\n").unwrap(),
            ScanOutcome::Empty { len: 5 }
        ));

        let ScanOutcome::Frame { frame, .. } = scanner.scan(b"*1\r\n$4\r\nPING\r\n").unwrap()
        else {
            panic!("空数组之后应当扫出下一帧")
        };
        assert_eq!(frame.name(), b"PING");
    }

    #[test]
    fn rejects_non_canonical_forms() {
        assert_eq!(parse_decimal(b""), None);
        assert_eq!(parse_decimal(b"-"), None);
        assert_eq!(parse_decimal(b"+5"), None, "RESP 不允许前导加号");
        assert_eq!(parse_decimal(b" 5"), None);
        assert_eq!(parse_decimal(b"5 "), None);
        assert_eq!(parse_decimal(b"5x"), None);
        assert_eq!(parse_decimal(b"1.5"), None);
        assert_eq!(parse_decimal(b"1-2"), None);
    }

    #[test]
    fn leading_zeros_and_negative_zero_are_valid() {
        assert_eq!(parse_decimal(b"007"), Some(7), "前导零合法，与 Redis 一致");
        assert_eq!(parse_decimal(b"-0"), Some(0));
    }

    #[test]
    fn rejects_overflow_instead_of_wrapping() {
        assert_eq!(parse_decimal(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_decimal(b"9223372036854775808"), None);
        assert_eq!(parse_decimal(b"99999999999999999999999999"), None);
    }

    #[test]
    fn encoding_appends_a_request_as_an_array_of_bulk_strings() {
        let mut wire = b"*1\r\n$4\r\nPING\r\n".to_vec();
        encode_request(&mut wire, &["SET", "key", ""]);
        assert_eq!(
            wire.escape_ascii().to_string(),
            r"*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n"
        );
    }
}
