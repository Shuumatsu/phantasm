//! 帧装配的属性测试。
//!
//! 单元测试覆盖的是我想到的切分点；这里让 proptest 去找我想不到的。三条性质：
//!
//! 1. **切分无关性**：同一串字节无论怎么切成块喂进来，产出的帧序列完全相同。
//! 2. **不丢不重**：帧的数量与顺序与编码时一致，参数字节逐一相等。
//! 3. **永不 panic**：任意字节序列只能得到「帧」或「协议错误」，不能崩。

use std::convert::Infallible;
use std::ops::ControlFlow;

use phantasm::resp::wire::{MAX_BULK_LENGTH, RequestAssembler};
use proptest::prelude::*;

fn encode_request(arguments: &[Vec<u8>]) -> Vec<u8> {
    let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        encoded.extend_from_slice(argument);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

/// 按 `chunk_sizes` 循环切分 `bytes`，逐块喂给装配器。
fn assemble_in_chunks(bytes: &[u8], chunk_sizes: &[usize]) -> Result<Vec<Vec<Vec<u8>>>, String> {
    let mut assembler = RequestAssembler::new(MAX_BULK_LENGTH + 1024);
    let mut collected = Vec::new();
    let mut offset = 0;
    let mut size_index = 0;

    while offset < bytes.len() {
        let size = chunk_sizes[size_index % chunk_sizes.len()].max(1);
        let end = (offset + size).min(bytes.len());
        let ControlFlow::Continue(()) = assembler
            .accept(&bytes[offset..end], |frame| {
                collected.push(
                    std::iter::once(frame.name())
                        .chain(frame.arguments().iter().copied())
                        .map(<[u8]>::to_vec)
                        .collect(),
                );
                ControlFlow::<Infallible>::Continue(())
            })
            .map_err(|error| error.to_string())?;
        offset = end;
        size_index += 1;
    }
    Ok(collected)
}

/// 一条命令：1..=6 个参数，每个参数 0..=64 字节任意内容（含 CR、LF、NUL）。
fn arbitrary_command() -> impl Strategy<Value = Vec<Vec<u8>>> {
    prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..6)
}

proptest! {
    /// 性质 1 + 2：切分方式不影响结果，且帧序列与编码输入逐一对应。
    #[test]
    fn chunking_does_not_affect_the_frame_sequence(
        commands in prop::collection::vec(arbitrary_command(), 1..8),
        chunk_sizes in prop::collection::vec(1usize..64, 1..8),
    ) {
        let mut wire = Vec::new();
        for command in &commands {
            wire.extend(encode_request(command));
        }

        let assembled = assemble_in_chunks(&wire, &chunk_sizes)
            .expect("合法编码不该产生协议错误");
        prop_assert_eq!(&assembled, &commands);

        // 再跟"一次性喂入"对比一遍，确认快路径与慢路径等价。
        let all_at_once = assemble_in_chunks(&wire, &[wire.len().max(1)]).unwrap();
        prop_assert_eq!(assembled, all_at_once);
    }

    /// 性质 3：任意字节都不能让装配器 panic。
    ///
    /// proptest 的纯随机字节几乎命中不了合法帧，所以这里主要在防"崩"，
    /// 也就是在防 panic-based DoS。
    #[test]
    fn arbitrary_bytes_never_panic(
        noise in prop::collection::vec(any::<u8>(), 0..512),
        chunk_sizes in prop::collection::vec(1usize..32, 1..5),
    ) {
        let _ = assemble_in_chunks(&noise, &chunk_sizes);
    }

    /// 性质 3 的加强版：在合法帧里注入随机字节，更容易走到深层解析分支。
    #[test]
    fn corrupted_valid_frames_never_panic(
        command in arbitrary_command(),
        corruption_at in any::<prop::sample::Index>(),
        corruption_byte in any::<u8>(),
    ) {
        let mut wire = encode_request(&command);
        if !wire.is_empty() {
            let index = corruption_at.index(wire.len());
            wire[index] = corruption_byte;
        }
        let _ = assemble_in_chunks(&wire, &[1, 3, 7]);
    }
}
