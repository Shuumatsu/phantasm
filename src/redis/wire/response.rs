use std::fmt;
use std::fmt::Write;

use bytes::{BufMut, BytesMut};

use super::CRLF;

/// 写成 `-<code> <message>\r\n` 的错误：`message` 取 [`fmt::Display`]，措辞与 Redis 一致，有些客户端会匹配
/// 错误字符串。
pub(crate) trait ErrorReply: fmt::Display {
    fn code(&self) -> &'static str;
}

/// 编码恰好一个顶层 RESP3 值；容器先写头、再写元素。
///
/// 少写的元素会让客户端把下一个响应误读进当前容器，流从此错位。debug 构建下记账：
/// 顶层值多于一个、容器元素数不符、`Drop` 时响应不完整都立即 panic。
pub(crate) struct ResponseEncoder<'output> {
    output: &'output mut BytesMut,
    accounting: ValueAccounting,
}

impl<'output> ResponseEncoder<'output> {
    pub(crate) fn new(output: &'output mut BytesMut) -> Self {
        Self {
            output,
            accounting: ValueAccounting::top_level(),
        }
    }

    pub(crate) fn simple_string(&mut self, text: &str) {
        debug_assert!(
            !text.bytes().any(|byte| byte == b'\r' || byte == b'\n'),
            "简单字符串含 CRLF 会让协议错位: {text:?}"
        );
        self.accounting.value_written();
        self.write_marked_line(b'+', text.as_bytes());
    }

    pub(in crate::redis) fn error(&mut self, error: &impl ErrorReply) {
        self.accounting.value_written();
        let start = self.output.len();
        self.output.put_u8(b'-');
        self.output.put_slice(error.code().as_bytes());
        self.output.put_u8(b' ');
        write!(self.output, "{error}")
            .expect("BytesMut 的 fmt::Write 只在长度超出 isize::MAX 时失败");
        debug_assert!(
            !self.output[start..]
                .iter()
                .any(|&byte| byte == b'\r' || byte == b'\n'),
            "错误文本含 CRLF 会让协议错位: {}",
            self.output[start..].escape_ascii()
        );
        self.output.put_slice(CRLF);
    }

    pub(crate) fn integer(&mut self, value: i64) {
        self.accounting.value_written();
        self.write_marked_integer(b':', value);
    }

    pub(crate) fn bulk_string(&mut self, bytes: &[u8]) {
        self.accounting.value_written();
        let mut length_digits = itoa::Buffer::new();
        let length_digits = length_digits.format(bytes.len()).as_bytes();

        self.output
            .reserve(1 + length_digits.len() + CRLF.len() + bytes.len() + CRLF.len());
        self.output.put_u8(b'$');
        self.output.put_slice(length_digits);
        self.output.put_slice(CRLF);
        self.output.put_slice(bytes);
        self.output.put_slice(CRLF);
    }

    pub(in crate::redis) fn null(&mut self) {
        self.accounting.value_written();
        self.output.reserve(1 + CRLF.len());
        self.output.put_u8(b'_');
        self.output.put_slice(CRLF);
    }

    pub(in crate::redis) fn array_header(&mut self, element_count: usize) {
        self.accounting.value_written();
        self.accounting.container_opened(element_count);
        self.write_marked_integer(b'*', element_count as i64);
    }

    /// `pair_count` 是键值对数：随后紧跟 `2 * pair_count` 个值。
    pub(in crate::redis) fn map_header(&mut self, pair_count: usize) {
        self.accounting.value_written();
        self.accounting.container_opened(pair_count * 2);
        self.write_marked_integer(b'%', pair_count as i64);
    }

    fn write_marked_line(&mut self, marker: u8, body: &[u8]) {
        self.output.reserve(1 + body.len() + CRLF.len());
        self.output.put_u8(marker);
        self.output.put_slice(body);
        self.output.put_slice(CRLF);
    }

    fn write_marked_integer(&mut self, marker: u8, value: i64) {
        let mut digits = itoa::Buffer::new();
        self.write_marked_line(marker, digits.format(value).as_bytes());
    }
}

/// debug 构建里记账每层容器还差的元素数，栈底是顶层，空栈表示响应已完整；生产构建里是零尺寸的
/// 空操作。
struct ValueAccounting {
    #[cfg(debug_assertions)]
    expected: Vec<usize>,
}

#[cfg(debug_assertions)]
impl ValueAccounting {
    fn top_level() -> Self {
        Self { expected: vec![1] }
    }

    fn value_written(&mut self) {
        let Some(remaining) = self.expected.last_mut() else {
            panic!("写入了多于一个顶层 RESP 值，违反「每请求恰好一个响应」不变量");
        };
        debug_assert!(*remaining > 0);
        *remaining -= 1;
        while self.expected.last() == Some(&0) {
            self.expected.pop();
        }
    }

    fn container_opened(&mut self, count: usize) {
        if count > 0 {
            self.expected.push(count);
        }
    }
}

#[cfg(not(debug_assertions))]
impl ValueAccounting {
    #[inline(always)]
    fn top_level() -> Self {
        Self {}
    }

    #[inline(always)]
    fn value_written(&mut self) {}

    #[inline(always)]
    fn container_opened(&mut self, _count: usize) {}
}

#[cfg(debug_assertions)]
impl Drop for ValueAccounting {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        assert!(
            self.expected.is_empty(),
            "响应不完整：各层容器还差 {:?} 个元素未写",
            self.expected
        );
    }
}
