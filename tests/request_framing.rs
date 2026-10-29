mod common;

use std::convert::Infallible;
use std::ops::ControlFlow;

use phantasm::redis::wire::{AssemblyError, MAX_BULK_LENGTH, RequestAssembler, RequestFrame};

const CONTINUE: ControlFlow<Infallible> = ControlFlow::Continue(());
const STOP: ControlFlow<()> = ControlFlow::Break(());

fn assembler() -> RequestAssembler {
    RequestAssembler::new(MAX_BULK_LENGTH + 1024)
}

fn words(frame: &RequestFrame<'_>) -> Vec<Vec<u8>> {
    std::iter::once(frame.name())
        .chain(frame.arguments().iter().copied())
        .map(<[u8]>::to_vec)
        .collect()
}

fn assemble(chunks: &[&[u8]]) -> Result<Vec<Vec<Vec<u8>>>, AssemblyError> {
    let mut assembler = assembler();
    let mut collected = Vec::new();
    for chunk in chunks {
        let ControlFlow::Continue(()) = assembler.feed(chunk, |frame| {
            collected.push(words(&frame));
            CONTINUE
        })?;
    }
    Ok(collected)
}

fn fed_frame_names(assembler: &mut RequestAssembler, chunk: &[u8]) -> Vec<Vec<u8>> {
    let mut names = Vec::new();
    let ControlFlow::Continue(()) = assembler
        .feed(chunk, |frame| {
            names.push(frame.name().to_vec());
            CONTINUE
        })
        .unwrap();
    names
}

#[track_caller]
fn assert_at_frame_boundary(assembler: &mut RequestAssembler) {
    let mut ping = Vec::new();
    common::encode_request(&mut ping, &["PING"]);
    assert_eq!(
        fed_frame_names(assembler, &ping),
        [b"PING".to_vec()],
        "不能有悬着的字节"
    );
}

#[test]
fn every_split_point_yields_the_same_frames() {
    let mut wire = Vec::new();
    common::encode_request(&mut wire, &["SET", "key", "value"]);
    common::encode_request(&mut wire, &["GET", "key"]);
    let expected = assemble(&[&wire]).unwrap();

    for split_at in 0..=wire.len() {
        let (head, tail) = wire.split_at(split_at);
        assert_eq!(
            assemble(&[head, tail]).unwrap(),
            expected,
            "在第 {split_at} 字节切开时结果不一致"
        );
    }
}

#[test]
fn pause_retains_unconsumed_bytes_for_the_next_call() {
    let mut wire = Vec::new();
    common::encode_request(&mut wire, &["PING"]);
    common::encode_request(&mut wire, &["GET", "a"]);
    common::encode_request(&mut wire, &["GET", "b"]);

    let mut assembler = assembler();
    let mut seen = Vec::new();

    let flow = assembler
        .feed(&wire, |frame| {
            seen.push(frame.name().to_vec());
            STOP
        })
        .unwrap();
    assert_eq!(flow, STOP, "停下的决定原样交回调用方");
    assert_eq!(seen, [b"PING".to_vec()]);

    seen.extend(fed_frame_names(&mut assembler, &[]));
    assert_eq!(seen, [b"PING".to_vec(), b"GET".to_vec(), b"GET".to_vec()]);
    assert_at_frame_boundary(&mut assembler);
}

#[test]
fn stashed_bytes_wait_behind_the_paused_frame() {
    let mut wire = Vec::new();
    common::encode_request(&mut wire, &["BLPOP", "list", "0"]);
    common::encode_request(&mut wire, &["GET", "a"]);
    let mut arriving = Vec::new();
    common::encode_request(&mut arriving, &["PING"]);

    let mut assembler = assembler();
    let mut seen = Vec::new();
    let flow = assembler
        .feed(&wire[..wire.len() - 3], |frame| {
            seen.push(frame.name().to_vec());
            STOP
        })
        .unwrap();
    assert_eq!(flow, STOP);

    // 暂存只收下字节不定界，被截断的半个帧也接得上。
    assembler.stash(&wire[wire.len() - 3..]).unwrap();
    assembler.stash(&arriving).unwrap();
    assert_eq!(seen, [b"BLPOP".to_vec()]);

    seen.extend(fed_frame_names(&mut assembler, &[]));
    assert_eq!(seen, [b"BLPOP".to_vec(), b"GET".to_vec(), b"PING".to_vec()]);
    assert_at_frame_boundary(&mut assembler);
}

#[test]
fn stashing_counts_against_the_input_buffer_limit() {
    let mut assembler = RequestAssembler::new(64);
    assembler.stash(&[b'x'; 64]).unwrap();
    assert_eq!(
        assembler.stash(b"x"),
        Err(AssemblyError::InputLimitExceeded),
        "阻塞中的客户端不能借收下的数据绕过输入上限"
    );
}

#[test]
fn processed_bytes_do_not_accumulate() {
    // 每帧都被切开，走拼接路径；上限只容得下两帧，处理过的字节不释放就会触顶。
    let mut frame = Vec::new();
    common::encode_request(&mut frame, &["SET", "key", "value"]);
    let stream = frame.repeat(1000);
    let mut assembler = RequestAssembler::new(2 * frame.len());

    let handled: usize = stream
        .chunks(7)
        .map(|chunk| fed_frame_names(&mut assembler, chunk).len())
        .sum();
    assert_eq!(handled, 1000);
}

#[test]
fn rejects_requests_beyond_the_input_buffer_limit() {
    let mut wire = Vec::new();
    common::encode_request(&mut wire, &["SET", "k", &"x".repeat(100)]);
    let mut assembler = RequestAssembler::new(64);

    let error = wire
        .chunks(16)
        .find_map(|chunk| assembler.feed(chunk, |_| CONTINUE).err());
    assert_eq!(error, Some(AssemblyError::InputLimitExceeded));
}
