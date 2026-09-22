//! `net` 层在真实 io_uring 上的端到端测试。
//!
//! 客户端一侧用 `std::net` 的阻塞套接字跑在单独的 OS 线程上——被测的是服务端
//! 路径，客户端越简单越好。

#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::thread;

use bytes::{Bytes, BytesMut};
use phantasm::config::IoUringConfig;
use phantasm::net::TcpListener;
use phantasm::runtime::EventLoop;
use phantasm::runtime::executor::spawn;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().expect("字面量地址")
}

fn event_loop() -> EventLoop {
    EventLoop::new(&IoUringConfig::default()).expect("内核需要 SINGLE_ISSUER + DEFER_TASKRUN")
}

#[test]
fn accepts_a_connection_then_receives_and_sends() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        connection.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
        let mut reply = [0_u8; 7];
        connection.read_exact(&mut reply).unwrap();
        reply
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            stream.disable_nagle().unwrap();
            assert!(stream.peer_address().ip().is_loopback());

            let (received, buffer) = stream.receive(BytesMut::with_capacity(1024)).await;
            assert_eq!(received.unwrap(), 14);
            assert_eq!(&buffer[..], b"*1\r\n$4\r\nPING\r\n");

            let (sent, payload) = stream.send(Bytes::from_static(b"+PONG\r\n")).await;
            assert_eq!(sent.unwrap(), payload.len());
        })
        .unwrap();

    assert_eq!(&client.join().unwrap(), b"+PONG\r\n");
}

#[test]
fn a_closed_peer_reads_as_zero_bytes() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let connection = std::net::TcpStream::connect(address).unwrap();
        drop(connection);
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let (received, _) = stream.receive(BytesMut::with_capacity(64)).await;
            assert_eq!(
                received.unwrap(),
                0,
                "对端关闭必须表现为读到 0 字节，而不是错误"
            );
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn shutting_down_writes_gives_the_peer_an_eof() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        let mut received = Vec::new();
        connection.read_to_end(&mut received).unwrap();
        received
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let (sent, _) = stream.send(Bytes::from_static(b"+OK\r\n")).await;
            sent.unwrap();
            stream.shutdown_writes().await.unwrap();
        })
        .unwrap();

    assert_eq!(client.join().unwrap(), b"+OK\r\n");
}

#[test]
fn connections_are_served_concurrently_by_separate_tasks() {
    const CONNECTION_COUNT: usize = 8;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    // 所有客户端先全部写完再全部读，因此服务端必须真正并发——顺序处理会死锁在
    // 第一个连接上等一份永不到来的数据。
    let clients: Vec<_> = (0..CONNECTION_COUNT)
        .map(|index| {
            thread::spawn(move || {
                let mut connection = std::net::TcpStream::connect(address).unwrap();
                let request = format!("request-{index}");
                connection.write_all(request.as_bytes()).unwrap();
                let mut reply = vec![0_u8; request.len() + 6];
                connection.read_exact(&mut reply).unwrap();
                String::from_utf8(reply).unwrap()
            })
        })
        .collect();

    event_loop()
        .block_on(async move {
            let mut handlers = Vec::new();
            for _ in 0..CONNECTION_COUNT {
                let stream = listener.accept().await.unwrap();
                handlers.push(spawn(async move {
                    let (received, buffer) = stream.receive(BytesMut::with_capacity(64)).await;
                    received.unwrap();
                    let mut echo = BytesMut::from(&b"echo: "[..]);
                    echo.extend_from_slice(&buffer);
                    let (sent, _) = stream.send(echo.freeze()).await;
                    sent.unwrap();
                }));
            }
            for handler in handlers {
                handler.await;
            }
        })
        .unwrap();

    for (index, client) in clients.into_iter().enumerate() {
        assert_eq!(client.join().unwrap(), format!("echo: request-{index}"));
    }
}
