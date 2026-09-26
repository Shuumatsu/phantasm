//! RESP3 响应编码。
//!
//! 编码器直接往连接的输出缓冲追加，不产生中间表示（没有 `ResponseValue` 这类
//! 枚举）。命令执行时边算边编码，数据还在 L1 里就写成了线上字节。

use bytes::{BufMut, BytesMut};

use super::CRLF;

/// 往输出缓冲里编码**恰好一个**顶层 RESP3 值。
///
/// 容器类型（数组 / 映射 / push）用「先写头、再写元素」的方式发出：
///
/// ```
/// # use bytes::BytesMut;
/// # use phantasm::resp::wire::ResponseEncoder;
/// let mut output = BytesMut::new();
/// let mut encoder = ResponseEncoder::new(&mut output);
/// encoder.array_header(2);
/// encoder.bulk_string(b"first");
/// encoder.null();
/// drop(encoder);
/// assert_eq!(&output[..], b"*2\r\n$5\r\nfirst\r\n_\r\n");
/// ```
///
/// # debug 构建下的自检
///
/// 「声明 N 个元素却只写了 N-1 个」不会当场报错，而是让客户端把下一个响应的
/// 开头误读成当前数组的最后一个元素——流从此错位，现场离 bug 很远。debug 构建
/// 下编码器记账：顶层值多于一个、容器元素数不符、`Drop` 时响应不完整，都立即
/// panic。release 构建下记账完全消失。
pub struct ResponseEncoder<'output> {
    output: &'output mut BytesMut,
    #[cfg(debug_assertions)]
    /// 每层容器里还差多少个元素；栈底是顶层，初值 `[1]`。空栈表示响应已完整。
    elements_still_expected: Vec<usize>,
}

impl<'output> ResponseEncoder<'output> {
    pub fn new(output: &'output mut BytesMut) -> Self {
        Self {
            output,
            #[cfg(debug_assertions)]
            elements_still_expected: vec![1],
        }
    }

    // --- 标量 ---------------------------------------------------------------

    /// `+OK\r\n` 这类简单字符串。`text` 不得含 CR 或 LF。
    pub fn simple_string(&mut self, text: &str) {
        debug_assert!(
            !text.bytes().any(|byte| byte == b'\r' || byte == b'\n'),
            "简单字符串含 CRLF 会让协议错位: {text:?}"
        );
        self.account_for_one_value();
        self.write_marked_line(b'+', text.as_bytes());
    }

    /// `-WRONGTYPE Operation against ...\r\n` 这类错误。
    ///
    /// `code` 是客户端库用于分类的大写错误类别（`ERR`、`WRONGTYPE`、`NOPROTO`、
    /// `EXECABORT`…）。两个参数都不得含 CR 或 LF。
    pub fn error(&mut self, code: &str, message: &str) {
        debug_assert!(
            !code
                .bytes()
                .chain(message.bytes())
                .any(|byte| byte == b'\r' || byte == b'\n'),
            "错误文本含 CRLF 会让协议错位: {code} {message}"
        );
        self.account_for_one_value();
        self.output
            .reserve(1 + code.len() + 1 + message.len() + CRLF.len());
        self.output.put_u8(b'-');
        self.output.put_slice(code.as_bytes());
        self.output.put_u8(b' ');
        self.output.put_slice(message.as_bytes());
        self.output.put_slice(CRLF);
    }

    /// `:42\r\n`。
    pub fn integer(&mut self, value: i64) {
        self.account_for_one_value();
        self.write_marked_integer(b':', value);
    }

    /// `#t\r\n` / `#f\r\n`。RESP3 专有。
    pub fn boolean(&mut self, value: bool) {
        self.account_for_one_value();
        self.output.reserve(2 + CRLF.len());
        self.output.put_u8(b'#');
        self.output.put_u8(if value { b't' } else { b'f' });
        self.output.put_slice(CRLF);
    }

    /// `$5\r\nhello\r\n`。
    pub fn bulk_string(&mut self, bytes: &[u8]) {
        self.account_for_one_value();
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

    /// `_\r\n`——RESP3 的 null，与 RESP2 的 `$-1\r\n` / `*-1\r\n` 不同编码。
    /// 客户端必须先 `HELLO 3`。
    pub fn null(&mut self) {
        self.account_for_one_value();
        self.output.reserve(1 + CRLF.len());
        self.output.put_u8(b'_');
        self.output.put_slice(CRLF);
    }

    // --- 容器（先写头，随后写元素）------------------------------------------

    /// `*<n>\r\n`。随后必须紧跟恰好 `element_count` 个值。
    pub fn array_header(&mut self, element_count: usize) {
        self.account_for_one_value();
        self.expect_nested_elements(element_count);
        self.write_marked_integer(b'*', element_count as i64);
    }

    /// `%<n>\r\n`。`pair_count` 是键值**对数**，随后必须紧跟 `2 * pair_count`
    /// 个值（键、值交替）。
    pub fn map_header(&mut self, pair_count: usize) {
        self.account_for_one_value();
        self.expect_nested_elements(pair_count * 2);
        self.write_marked_integer(b'%', pair_count as i64);
    }

    /// `><n>\r\n`——RESP3 的 out-of-band push 帧。
    ///
    /// push 帧不是对请求的回复，只能注入在完整帧的边界上（crate 根文档不变量
    /// 1、2）。
    pub fn push_header(&mut self, element_count: usize) {
        self.account_for_one_value();
        self.expect_nested_elements(element_count);
        self.write_marked_integer(b'>', element_count as i64);
    }

    // --- 内部 ---------------------------------------------------------------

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

    #[cfg(debug_assertions)]
    fn account_for_one_value(&mut self) {
        let Some(remaining) = self.elements_still_expected.last_mut() else {
            panic!("写入了多于一个顶层 RESP 值，违反「每请求恰好一个响应」不变量");
        };
        debug_assert!(*remaining > 0);
        *remaining -= 1;
        // 内层写满的同时可能把外层也写满，逐层收敛。
        while self.elements_still_expected.last() == Some(&0) {
            self.elements_still_expected.pop();
        }
    }

    #[cfg(not(debug_assertions))]
    #[inline(always)]
    fn account_for_one_value(&mut self) {}

    #[cfg(debug_assertions)]
    fn expect_nested_elements(&mut self, count: usize) {
        if count > 0 {
            self.elements_still_expected.push(count);
        }
    }

    #[cfg(not(debug_assertions))]
    #[inline(always)]
    fn expect_nested_elements(&mut self, _count: usize) {}
}

#[cfg(debug_assertions)]
impl Drop for ResponseEncoder<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        assert!(
            self.elements_still_expected.is_empty(),
            "响应不完整：各层容器还差 {:?} 个元素未写",
            self.elements_still_expected
        );
    }
}

#[cfg(test)]
mod tests {
    use super::ResponseEncoder;
    use bytes::BytesMut;

    fn encode(build: impl FnOnce(&mut ResponseEncoder<'_>)) -> Vec<u8> {
        let mut output = BytesMut::new();
        let mut encoder = ResponseEncoder::new(&mut output);
        build(&mut encoder);
        drop(encoder);
        output.to_vec()
    }

    #[test]
    fn encodes_scalars() {
        assert_eq!(encode(|e| e.simple_string("OK")), b"+OK\r\n");
        assert_eq!(encode(|e| e.integer(-3)), b":-3\r\n");
        assert_eq!(
            encode(|e| e.integer(i64::MIN)),
            b":-9223372036854775808\r\n"
        );
        assert_eq!(encode(|e| e.bulk_string(b"")), b"$0\r\n\r\n");
        assert_eq!(encode(|e| e.bulk_string(b"hello")), b"$5\r\nhello\r\n");
        assert_eq!(encode(|e| e.null()), b"_\r\n");
        assert_eq!(encode(|e| e.boolean(true)), b"#t\r\n");
        assert_eq!(encode(|e| e.boolean(false)), b"#f\r\n");
    }

    #[test]
    fn encodes_error_in_redis_shape() {
        assert_eq!(
            encode(|e| e.error(
                "WRONGTYPE",
                "Operation against a key holding the wrong kind of value"
            )),
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
    }

    #[test]
    fn encodes_empty_and_nested_containers() {
        assert_eq!(encode(|e| e.array_header(0)), b"*0\r\n");
        assert_eq!(
            encode(|encoder| {
                encoder.array_header(2);
                encoder.bulk_string(b"a");
                encoder.array_header(2);
                encoder.integer(1);
                encoder.null();
            }),
            b"*2\r\n$1\r\na\r\n*2\r\n:1\r\n_\r\n"
        );
    }

    #[test]
    fn encodes_map_with_pair_count() {
        assert_eq!(
            encode(|encoder| {
                encoder.map_header(1);
                encoder.bulk_string(b"proto");
                encoder.integer(3);
            }),
            b"%1\r\n$5\r\nproto\r\n:3\r\n"
        );
    }

    #[test]
    #[should_panic(expected = "响应不完整")]
    fn debug_build_catches_missing_array_elements() {
        encode(|encoder| {
            encoder.array_header(2);
            encoder.integer(1); // 少写了一个
        });
    }

    #[test]
    #[should_panic(expected = "多于一个顶层")]
    fn debug_build_catches_extra_top_level_value() {
        encode(|encoder| {
            encoder.simple_string("OK");
            encoder.simple_string("OK");
        });
    }
}
