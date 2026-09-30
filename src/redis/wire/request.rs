use std::ops::Range;

use smallvec::SmallVec;

use super::error::ProtocolError;
use super::integer::parse_decimal;

const MAX_ARGUMENT_COUNT: usize = 1024 * 1024;

/// 对应 Redis 的 `proto-max-bulk-len`，有意比其默认值（512 MiB）保守。
pub const MAX_BULK_LENGTH: usize = 64 * 1024 * 1024;

const INLINE_ARGUMENT_CAPACITY: usize = 4;

/// `*`/`$` + 至多 20 位数字 + CRLF，再留余量。
const MAX_HEADER_LINE_LENGTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ScanOutcome<'input> {
    Frame {
        frame: RequestFrame<'input>,
        frame_len: usize,
    },
    /// `*0` 或 `*<负数>`：与 Redis 一样消费掉、不执行、不回复。
    Empty {
        frame_len: usize,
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
        let frame_len = self.scanned;
        self.state = ScanState::AwaitingArrayHeader;
        self.scanned = 0;
        // 取走而非清空：参数多的帧撑大的容量不随连接一直留着。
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
    content: &'input [u8],
    end: usize,
}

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

#[cfg(test)]
mod tests {
    use super::{MAX_ARGUMENT_COUNT, MAX_BULK_LENGTH, RequestFrameScanner};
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
        assert_eq!(scan_error(b"*1\rX"), ProtocolError::UnterminatedHeaderLine);
        assert_eq!(scan_error(b"\r\n"), ProtocolError::EmptyHeaderLine);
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
