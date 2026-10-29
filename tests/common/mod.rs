//! 集成测试共用的请求编码。集成测试看不到 crate 的 `cfg(test)` 项，所以这里另有一份与
//! `redis::testing` 相同的编码。

/// 把 `arguments` 编码成一帧 RESP 请求，接在 `wire` 后面。
pub fn encode_request(wire: &mut Vec<u8>, arguments: &[impl AsRef<[u8]>]) {
    wire.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for argument in arguments {
        let argument = argument.as_ref();
        wire.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        wire.extend_from_slice(argument);
        wire.extend_from_slice(b"\r\n");
    }
}
