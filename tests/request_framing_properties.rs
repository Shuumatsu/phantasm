mod common;

use std::convert::Infallible;
use std::ops::ControlFlow;

use phantasm::redis::wire::{MAX_BULK_LENGTH, RequestAssembler};
use proptest::prelude::*;

fn assemble_in_chunks(bytes: &[u8], chunk_sizes: &[usize]) -> Result<Vec<Vec<Vec<u8>>>, String> {
    let mut assembler = RequestAssembler::new(MAX_BULK_LENGTH + 1024);
    let mut collected = Vec::new();
    let mut offset = 0;
    let mut size_index = 0;

    while offset < bytes.len() {
        let size = chunk_sizes[size_index % chunk_sizes.len()].max(1);
        let end = (offset + size).min(bytes.len());
        let ControlFlow::Continue(()) = assembler
            .feed(&bytes[offset..end], |frame| {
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

fn arbitrary_command() -> impl Strategy<Value = Vec<Vec<u8>>> {
    prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..6)
}

proptest! {
    #[test]
    fn chunking_does_not_affect_the_frame_sequence(
        commands in prop::collection::vec(arbitrary_command(), 1..8),
        chunk_sizes in prop::collection::vec(1usize..64, 1..8),
    ) {
        let mut wire = Vec::new();
        for command in &commands {
            common::encode_request(&mut wire, command);
        }

        let assembled = assemble_in_chunks(&wire, &chunk_sizes)
            .expect("合法编码不该产生协议错误");
        prop_assert_eq!(&assembled, &commands);

        // 一次性喂入走快路径，分块喂入走拼接路径。
        let all_at_once = assemble_in_chunks(&wire, &[wire.len().max(1)]).unwrap();
        prop_assert_eq!(assembled, all_at_once);
    }

    #[test]
    fn bulk_bodies_spanning_many_chunks_assemble_intact(
        commands in prop::collection::vec(
            prop::collection::vec(prop::collection::vec(any::<u8>(), 200..600), 1..4),
            1..4,
        ),
    ) {
        let mut wire = Vec::new();
        for command in &commands {
            common::encode_request(&mut wire, command);
        }

        // 7 字节一块：每个 bulk 体都跨越几十次喂入，跳过 bulk 体的进度在调用之间延续。
        let assembled = assemble_in_chunks(&wire, &[7]).expect("合法编码不该产生协议错误");
        prop_assert_eq!(assembled, commands);
    }

    #[test]
    fn arbitrary_bytes_never_panic(
        noise in prop::collection::vec(any::<u8>(), 0..512),
        chunk_sizes in prop::collection::vec(1usize..32, 1..5),
    ) {
        let _ = assemble_in_chunks(&noise, &chunk_sizes);
    }

    #[test]
    fn corrupted_valid_frames_never_panic(
        command in arbitrary_command(),
        corruption_at in any::<prop::sample::Index>(),
        corruption_byte in any::<u8>(),
    ) {
        let mut wire = Vec::new();
        common::encode_request(&mut wire, &command);
        if !wire.is_empty() {
            let index = corruption_at.index(wire.len());
            wire[index] = corruption_byte;
        }
        let _ = assemble_in_chunks(&wire, &[1, 3, 7]);
    }
}
