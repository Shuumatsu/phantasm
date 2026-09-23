//! `net` 层在真实 io_uring 上的端到端测试。
//!
//! 客户端一侧用 `std::net` 的阻塞套接字跑在单独的 OS 线程上——被测的是服务端
//! 路径，客户端越简单越好。

#![cfg(target_os = "linux")]

use std::future::{Future, poll_fn};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::pin::pin;
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use phantasm::config::IoUringConfig;
use phantasm::net::{Receiver, TcpListener};
use phantasm::runtime::EventLoop;
use phantasm::runtime::executor::{spawn, yield_now};
use phantasm::runtime::timers::sleep_until;
use phantasm::runtime::uring::{in_flight_count, provided_buffers_in_use};

/// 测试里不关心背压时给的待取上限。
const UNBOUNDED: usize = usize::MAX;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().expect("字面量地址")
}

fn event_loop() -> EventLoop {
    EventLoop::new(&IoUringConfig::default()).expect("内核需要 SINGLE_ISSUER + DEFER_TASKRUN")
}

/// 用一个小缓冲池建事件循环，好让池耗尽、跨 buffer 这些路径容易触发。
fn event_loop_with_pool(buffer_count: u16, buffer_size: usize) -> EventLoop {
    EventLoop::new(&IoUringConfig {
        provided_buffer_count: buffer_count,
        provided_buffer_size: buffer_size,
        ..IoUringConfig::default()
    })
    .expect("合法的缓冲池尺寸")
}

/// 周期取素数，数据在 buffer 边界处错位或乱序都能被比对出来。
fn patterned(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

/// 连上 `address`，写完 `payload` 后关闭写方向，再一直读到服务端关闭。
fn send_then_await_close(address: SocketAddr, payload: Vec<u8>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        connection.write_all(&payload).unwrap();
        connection.shutdown(Shutdown::Write).unwrap();
        connection
            .read_to_end(&mut Vec::new())
            .expect("服务端应当关闭连接而不是让客户端超时");
    })
}

/// 收到对端关闭为止，把所有数据拼起来。
async fn receive_to_end(receiver: &mut Receiver<'_>, collected: &mut Vec<u8>) {
    while let Some(buffer) = receiver.receive().await.unwrap() {
        collected.extend_from_slice(&buffer);
    }
}

/// 反复让出直到 `condition` 成立，超过轮数上限就失败。
async fn spin_until(condition: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        yield_now().await;
    }
    panic!("等待的条件始终没有成立");
}

async fn sleep_for(duration: Duration) {
    sleep_until(Instant::now() + duration).await;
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

            let mut receiver = stream.receiver(UNBOUNDED);
            let buffer = receiver.receive().await.unwrap().expect("对端还没关闭");
            assert_eq!(&buffer[..], b"*1\r\n$4\r\nPING\r\n");
            assert_eq!(provided_buffers_in_use(), 1, "租约在手，buffer 不能回池");
            drop(buffer);
            assert_eq!(provided_buffers_in_use(), 0, "租约一 drop 就回池");

            let (sent, payload) = stream.send(Bytes::from_static(b"+PONG\r\n")).await;
            assert_eq!(sent.unwrap(), payload.len());
        })
        .unwrap();

    assert_eq!(&client.join().unwrap(), b"+PONG\r\n");
}

#[test]
fn one_submission_keeps_receiving() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        connection.write_all(b"first").unwrap();
        // 等服务端确认收到之后再发第二段，保证两段是两次独立的投递。
        connection.read_exact(&mut [0_u8; 1]).unwrap();
        connection.write_all(b"second").unwrap();
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let mut receiver = stream.receiver(UNBOUNDED);

            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"first");
            assert_eq!(in_flight_count(), 1, "多发接收交付数据之后仍然在飞");

            let (sent, _) = stream.send(Bytes::from_static(b"!")).await;
            sent.unwrap();
            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"second");
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn a_closed_peer_reads_as_end_of_stream() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let connection = std::net::TcpStream::connect(address).unwrap();
        drop(connection);
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let received = stream.receiver(UNBOUNDED).receive().await;
            assert!(
                received.unwrap().is_none(),
                "对端关闭必须表现为流结束，而不是错误"
            );
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn dropping_a_receiver_cancels_its_operation_and_releases_the_socket() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    // 客户端不关闭写方向，所以多发接收不会因为读到 EOF 而自行结束。
    let client = thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        connection.write_all(b"hello").unwrap();
        connection
            .read_to_end(&mut Vec::new())
            .expect("服务端应当关闭连接而不是让客户端超时");
    });

    event_loop()
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let mut receiver = stream.receiver(UNBOUNDED);
            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"hello");
            assert_eq!(in_flight_count(), 1);

            // 多发接收在飞时内核持有 socket 的引用，不取消的话 close 不会真正
            // 关闭连接，客户端会一直等下去。
            drop(receiver);
            drop(stream);
            spin_until(|| in_flight_count() == 0).await;
            assert_eq!(provided_buffers_in_use(), 0);
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn a_lagging_reader_stops_receiving_at_its_buffer_limit() {
    const BUFFER_COUNT: u16 = 256;
    const PENDING_LIMIT: usize = 2;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    // 远超整个池能装下的量：没有单连接上限的话，这一条连接会把池吃光。
    let payload = patterned(1 << 20);
    let client = send_then_await_close(address, payload.clone());

    let received = event_loop_with_pool(BUFFER_COUNT, 256)
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let mut receiver = stream.receiver(PENDING_LIMIT);
            let mut collected = Vec::new();
            collected.extend_from_slice(&receiver.receive().await.unwrap().unwrap());

            // 读取任务"暂停"一段时间，数据仍在不断到达。
            sleep_for(Duration::from_millis(100)).await;
            let held = provided_buffers_in_use();
            assert!(
                (PENDING_LIMIT..usize::from(BUFFER_COUNT) / 2).contains(&held),
                "单连接占用应当停在上限附近，实际占用 {held} 块"
            );

            receive_to_end(&mut receiver, &mut collected).await;
            assert_eq!(provided_buffers_in_use(), 0, "租约全部释放后池必须满员");
            collected
        })
        .unwrap();

    client.join().unwrap();
    assert!(
        received == payload,
        "反复取消与重新提交之后数据必须完整且有序"
    );
}

#[test]
fn an_exhausted_pool_parks_the_receiver_until_buffers_return() {
    const BUFFER_COUNT: u16 = 4;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    let payload = patterned(1024);
    let client = send_then_await_close(address, payload.clone());

    let received = event_loop_with_pool(BUFFER_COUNT, 64)
        .block_on(async move {
            let stream = listener.accept().await.unwrap();
            let mut receiver = stream.receiver(UNBOUNDED);

            // 租走整个池。之后到达的数据让内核回 ENOBUFS，多发接收随之终止。
            let mut held = Vec::new();
            for _ in 0..BUFFER_COUNT {
                held.push(receiver.receive().await.unwrap().unwrap());
            }
            let mut collected: Vec<u8> = held.iter().flat_map(|buffer| buffer.to_vec()).collect();

            let resumed = {
                let mut next = pin!(receiver.receive());
                for _ in 0..2 {
                    let parked =
                        poll_fn(|context| Poll::Ready(next.as_mut().poll(context).is_pending()))
                            .await;
                    assert!(parked, "池耗尽时接收必须等待，而不是报错或返回");
                    sleep_for(Duration::from_millis(50)).await;
                }
                drop(held);
                next.await.unwrap().expect("归还 buffer 之后接收自动恢复")
            };
            collected.extend_from_slice(&resumed);
            drop(resumed);

            receive_to_end(&mut receiver, &mut collected).await;
            assert_eq!(provided_buffers_in_use(), 0, "租约全部释放后池必须满员");
            collected
        })
        .unwrap();

    client.join().unwrap();
    assert_eq!(received, payload);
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
                    let buffer = stream.receiver(UNBOUNDED).receive().await.unwrap().unwrap();
                    let mut echo = BytesMut::from(&b"echo: "[..]);
                    echo.extend_from_slice(&buffer);
                    drop(buffer);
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
