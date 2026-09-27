//! `RequestAssembler` 的行为测试，走的是 server 层会用的公开接口。

use std::convert::Infallible;
use std::ops::ControlFlow;

use phantasm::resp::wire::{MAX_BULK_LENGTH, ProtocolError, RequestAssembler};

/// 处理完一帧后继续；类型保证从不停下。
const CONTINUE: ControlFlow<Infallible> = ControlFlow::Continue(());
/// 处理完一帧后停下，模拟 yield 预算耗尽、输出额度用满或请求挂起。
const STOP: ControlFlow<()> = ControlFlow::Break(());

fn encode(arguments: &[&[u8]]) -> Vec<u8> {
    let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        encoded.extend_from_slice(argument);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

fn assembler() -> RequestAssembler {
    RequestAssembler::new(MAX_BULK_LENGTH + 1024)
}

/// 把 `chunks` 依次喂给装配器，收集所有帧的参数。
fn assemble(chunks: &[&[u8]]) -> Result<Vec<Vec<Vec<u8>>>, ProtocolError> {
    let mut assembler = assembler();
    let mut collected = Vec::new();
    for chunk in chunks {
        let ControlFlow::Continue(()) = assembler.accept(chunk, |frame| {
            collected.push(frame.arguments().iter().map(|a| a.to_vec()).collect());
            CONTINUE
        })?;
    }
    Ok(collected)
}

#[test]
fn assembles_a_pipelined_batch_in_order() {
    let mut wire = encode(&[b"SET", b"a", b"1"]);
    wire.extend(encode(&[b"GET", b"a"]));
    wire.extend(encode(&[b"PING"]));

    assert_eq!(
        assemble(&[&wire]).unwrap(),
        vec![
            vec![b"SET".to_vec(), b"a".to_vec(), b"1".to_vec()],
            vec![b"GET".to_vec(), b"a".to_vec()],
            vec![b"PING".to_vec()],
        ],
        "流水线里的帧必须按到达顺序产出"
    );
}

#[test]
fn every_split_point_yields_the_same_frames() {
    let mut wire = encode(&[b"SET", b"key", b"value"]);
    wire.extend(encode(&[b"GET", b"key"]));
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
fn handles_byte_at_a_time_delivery() {
    let wire = encode(&[b"MSET", b"a", b"1", b"b", b"2"]);
    let chunks: Vec<&[u8]> = wire.chunks(1).collect();

    let frames = assemble(&chunks).unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].len(), 5);
}

#[test]
fn handles_a_bulk_spanning_many_provided_buffers() {
    let big_value = vec![b'x'; 200 * 1024];
    let wire = encode(&[b"SET", b"key", &big_value]);
    let chunks: Vec<&[u8]> = wire.chunks(16 * 1024).collect();

    let frames = assemble(&chunks).unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0][2], big_value);
}

#[test]
fn empty_frames_produce_no_response() {
    let mut wire = b"*0\r\n*-1\r\n".to_vec();
    wire.extend(encode(&[b"PING"]));

    assert_eq!(
        assemble(&[&wire]).unwrap(),
        vec![vec![b"PING".to_vec()]],
        "空帧不能产出帧，否则响应会比请求多"
    );
}

#[test]
fn pause_retains_unconsumed_bytes_for_the_next_call() {
    let mut wire = encode(&[b"PING"]);
    wire.extend(encode(&[b"GET", b"a"]));
    wire.extend(encode(&[b"GET", b"b"]));

    let mut assembler = assembler();
    let mut seen = Vec::new();

    // 只处理一帧就停下。
    let flow = assembler
        .accept(&wire, |frame| {
            seen.push(frame.argument(0).unwrap().to_vec());
            STOP
        })
        .unwrap();
    assert_eq!(flow, STOP, "停下的决定原样交回调用方");
    assert_eq!(seen, [b"PING".to_vec()]);
    assert!(assembler.buffered_bytes() > 0, "剩余字节必须被保留");

    // 恢复后剩下的帧照样按顺序出来，一个不丢。
    let ControlFlow::Continue(()) = assembler
        .accept(&[], |frame| {
            seen.push(frame.argument(0).unwrap().to_vec());
            CONTINUE
        })
        .unwrap();
    assert_eq!(seen, [b"PING".to_vec(), b"GET".to_vec(), b"GET".to_vec()]);
    assert_eq!(assembler.buffered_bytes(), 0);
    assert!(assembler.is_at_frame_boundary());
}

#[test]
fn stashed_bytes_wait_behind_the_paused_frame() {
    let mut wire = encode(&[b"BLPOP", b"list", b"0"]);
    wire.extend(encode(&[b"GET", b"a"]));
    let arriving = encode(&[b"PING"]);

    let mut assembler = assembler();
    let mut seen = Vec::new();
    let flow = assembler
        .accept(&wire[..wire.len() - 3], |frame| {
            seen.push(frame.argument(0).unwrap().to_vec());
            STOP
        })
        .unwrap();
    assert_eq!(flow, STOP);

    // 挂起期间到达的字节只收下，不定界；半个帧也照样接得上。
    assembler.stash(&wire[wire.len() - 3..]).unwrap();
    assembler.stash(&arriving).unwrap();
    assert_eq!(seen, [b"BLPOP".to_vec()]);

    let ControlFlow::Continue(()) = assembler
        .accept(&[], |frame| {
            seen.push(frame.argument(0).unwrap().to_vec());
            CONTINUE
        })
        .unwrap();
    assert_eq!(seen, [b"BLPOP".to_vec(), b"GET".to_vec(), b"PING".to_vec()]);
    assert!(assembler.is_at_frame_boundary());
}

#[test]
fn stashing_counts_against_the_input_buffer_limit() {
    let limit = MAX_BULK_LENGTH + 1024;
    let mut assembler = RequestAssembler::new(limit);
    assembler.stash(&vec![b'x'; limit]).unwrap();
    assert_eq!(
        assembler.stash(b"x"),
        Err(ProtocolError::InputBufferLimitExceeded),
        "阻塞中的客户端不能借收下的数据绕过输入上限"
    );
}

#[test]
fn frame_boundary_distinguishes_clean_from_truncated() {
    let mut assembler = assembler();
    assert!(assembler.is_at_frame_boundary());

    let wire = encode(&[b"GET", b"key"]);
    let ControlFlow::Continue(()) = assembler.accept(&wire[..5], |_| CONTINUE).unwrap();
    assert!(!assembler.is_at_frame_boundary(), "半个帧悬着");

    let ControlFlow::Continue(()) = assembler.accept(&wire[5..], |_| CONTINUE).unwrap();
    assert!(assembler.is_at_frame_boundary());
}

#[test]
fn protocol_errors_surface_to_the_caller_for_connection_teardown() {
    assert_eq!(
        assemble(&[b"GET key\r\n"]).unwrap_err(),
        ProtocolError::ExpectedArrayHeader { found: b'G' },
        "inline 命令不支持"
    );
}

#[test]
fn rejects_requests_beyond_the_input_buffer_limit() {
    let mut assembler = RequestAssembler::new(MAX_BULK_LENGTH + 1024);
    let header = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", MAX_BULK_LENGTH);
    let ControlFlow::Continue(()) = assembler.accept(header.as_bytes(), |_| CONTINUE).unwrap();

    let error = loop {
        match assembler.accept(&vec![b'x'; 1024 * 1024], |_| CONTINUE) {
            Ok(_) => continue,
            Err(error) => break error,
        }
    };
    assert_eq!(error, ProtocolError::InputBufferLimitExceeded);
}
