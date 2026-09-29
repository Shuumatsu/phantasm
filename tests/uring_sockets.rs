//! `net` 层在真实 io_uring 上的端到端测试。
//!
//! 客户端一侧用 `std::net` 的阻塞套接字跑在单独的 OS 线程上——被测的是服务端
//! 路径，客户端越简单越好。

use std::future::{Future, poll_fn};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::pin::pin;
use std::sync::mpsc;
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use phantasm::config::IoUringConfig;
use phantasm::net::{Receiver, TcpListener, TcpStream};
use phantasm::runtime::EventLoop;
use phantasm::runtime::executor::{spawn, yield_now};
use phantasm::runtime::timers::sleep_until;
use phantasm::runtime::uring::{provided_buffers_in_use, tracked_operation_count};
use socket2::{Domain, Socket, Type};

/// 测试里不关心背压时给的待取阈值。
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

/// 接受一条连接，撤掉接受端并等它的多发 accept 退场，此后登记的操作只属于这条
/// 连接。
async fn accept_one(listener: TcpListener) -> TcpStream {
    let stream = listener.acceptor(UNBOUNDED).accept().await.unwrap();
    spin_until(|| tracked_operation_count() == 0).await;
    stream
}

/// 依次连上 `address`，第 `index` 条连接发出一个字节 `index`。连接在返回前都已
/// 进入 backlog。
fn connect_numbered(address: SocketAddr, count: u8) -> Vec<std::net::TcpStream> {
    (0..count)
        .map(|index| {
            let mut connection = std::net::TcpStream::connect(address).unwrap();
            connection.write_all(&[index]).unwrap();
            connection
        })
        .collect()
}

/// 读出客户端在连接上发来的编号。
async fn read_number(stream: &TcpStream) -> u8 {
    let buffer = stream.receiver(UNBOUNDED).receive().await.unwrap().unwrap();
    assert_eq!(buffer.len(), 1);
    buffer[0]
}

async fn sleep_for(duration: Duration) {
    sleep_until(Instant::now() + duration).await;
}

/// 以 4 KiB 的接收缓冲连上 `address`：不读的话，服务端的发送很快就会卡住。
fn connect_with_a_small_receive_buffer(address: SocketAddr) -> std::net::TcpStream {
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.connect(&address.into()).unwrap();
    socket.into()
}

/// 读到服务端关闭为止，返回读到的全部字节。
fn read_until_closed(connection: &mut std::net::TcpStream) -> Vec<u8> {
    connection
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut received = Vec::new();
    connection
        .read_to_end(&mut received)
        .expect("服务端应当关闭连接而不是让客户端超时");
    received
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
            let stream = accept_one(listener).await;
            stream.disable_nagle().unwrap();
            assert!(stream.peer_address().unwrap().ip().is_loopback());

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
            let stream = accept_one(listener).await;
            let mut receiver = stream.receiver(UNBOUNDED);

            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"first");
            assert_eq!(tracked_operation_count(), 1, "多发接收交付数据之后仍未结束");

            let (sent, _) = stream.send(Bytes::from_static(b"!")).await;
            sent.unwrap();
            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"second");
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn one_submission_keeps_accepting_in_arrival_order() {
    const CONNECTION_COUNT: u8 = 4;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let clients = connect_numbered(listener.local_address(), CONNECTION_COUNT);

    let numbers = event_loop()
        .block_on(async move {
            let mut acceptor = listener.acceptor(UNBOUNDED);
            let mut streams = Vec::new();
            for _ in 0..CONNECTION_COUNT {
                streams.push(acceptor.accept().await.unwrap());
            }
            assert_eq!(
                tracked_operation_count(),
                1,
                "多发 accept 交出连接之后仍未结束"
            );

            let mut numbers = Vec::new();
            for stream in &streams {
                numbers.push(read_number(stream).await);
            }
            numbers
        })
        .unwrap();

    drop(clients);
    assert_eq!(numbers, (0..CONNECTION_COUNT).collect::<Vec<_>>());
}

#[test]
fn a_stalled_acceptor_stops_accepting_at_its_unclaimed_threshold() {
    const UNCLAIMED_THRESHOLD: usize = 2;
    const LATE_COUNT: u8 = 8;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    let first = std::net::TcpStream::connect(address).unwrap();

    // 调用方停止取连接之后，连接一条一条地到达。
    let late_clients = thread::spawn(move || {
        (0..LATE_COUNT)
            .map(|index| {
                thread::sleep(Duration::from_millis(10));
                let mut connection = std::net::TcpStream::connect(address).unwrap();
                connection.write_all(&[index]).unwrap();
                connection
            })
            .collect::<Vec<_>>()
    });

    let numbers = event_loop()
        .block_on(async move {
            let mut acceptor = listener.acceptor(UNCLAIMED_THRESHOLD);
            let _first = acceptor.accept().await.unwrap();

            sleep_for(Duration::from_millis(200)).await;
            assert_eq!(
                tracked_operation_count(),
                0,
                "待取连接到阈值后多发 accept 必须停下，其余连接留在 backlog"
            );

            let mut numbers = Vec::new();
            for _ in 0..LATE_COUNT {
                let stream = acceptor.accept().await.unwrap();
                numbers.push(read_number(&stream).await);
            }
            numbers
        })
        .unwrap();

    drop((first, late_clients.join().unwrap()));
    assert_eq!(
        numbers,
        (0..LATE_COUNT).collect::<Vec<_>>(),
        "取消与重新提交之后连接一条不少、顺序不变"
    );
}

#[test]
fn dropping_an_acceptor_closes_connections_it_has_not_handed_out() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    // 客户端不发数据：关闭时接收缓冲里有未读数据的话，内核发的是 RST 而不是 FIN。
    let mut clients: Vec<_> = (0..2)
        .map(|_| std::net::TcpStream::connect(address).unwrap())
        .collect();

    // 监听套接字随接受端关闭。已接受、留在待取队列的连接，客户端读到 FIN；仍在
    // backlog 的连接收到 RST。
    event_loop()
        .block_on(async move {
            let mut acceptor = listener.acceptor(UNBOUNDED);
            let _handed_out = acceptor.accept().await.unwrap();
            // 让第二条连接的完成事件落进待取队列。
            sleep_for(Duration::from_millis(50)).await;

            drop(acceptor);
            spin_until(|| tracked_operation_count() == 0).await;
        })
        .unwrap();

    let unclaimed = &mut clients[1];
    unclaimed
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(
        unclaimed
            .read(&mut [0_u8; 1])
            .expect("连接应当被关闭而不是超时"),
        0,
        "已接受但没交出的连接随接受端一起关闭，fd 不泄漏"
    );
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
            let stream = accept_one(listener).await;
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
            let stream = accept_one(listener).await;
            let mut receiver = stream.receiver(UNBOUNDED);
            assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"hello");
            assert_eq!(tracked_operation_count(), 1);

            // 多发接收在飞时内核持有 socket 的引用，不取消的话 close 不会真正
            // 关闭连接，客户端会一直等下去。
            drop(receiver);
            drop(stream);
            spin_until(|| tracked_operation_count() == 0).await;
            assert_eq!(provided_buffers_in_use(), 0);
        })
        .unwrap();

    client.join().unwrap();
}

#[test]
fn a_lagging_reader_stops_receiving_at_its_unclaimed_threshold() {
    const BUFFER_COUNT: u16 = 256;
    const UNCLAIMED_THRESHOLD: usize = 2;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    // 远超整个池能装下的量：没有单连接阈值的话，这一条连接会把池吃光。
    let payload = patterned(1 << 20);
    let client = send_then_await_close(address, payload.clone());

    let received = event_loop_with_pool(BUFFER_COUNT, 256)
        .block_on(async move {
            let stream = accept_one(listener).await;
            let mut receiver = stream.receiver(UNCLAIMED_THRESHOLD);
            let mut collected = Vec::new();
            collected.extend_from_slice(&receiver.receive().await.unwrap().unwrap());

            // 读取任务"暂停"一段时间，数据仍在不断到达。
            sleep_for(Duration::from_millis(100)).await;
            let held = provided_buffers_in_use();
            assert!(
                (UNCLAIMED_THRESHOLD..usize::from(BUFFER_COUNT) / 2).contains(&held),
                "单连接占用应当停在阈值附近，实际占用 {held} 块"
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
            let stream = accept_one(listener).await;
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
            let stream = accept_one(listener).await;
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
            let mut acceptor = listener.acceptor(UNBOUNDED);
            let mut handlers = Vec::new();
            for _ in 0..CONNECTION_COUNT {
                let stream = acceptor.accept().await.unwrap();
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

#[test]
fn dropping_an_unsubmitted_send_withdraws_it() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    let client = thread::spawn(move || {
        read_until_closed(&mut std::net::TcpStream::connect(address).unwrap())
    });

    event_loop()
        .block_on(async move {
            let stream = accept_one(listener).await;
            let mut sending = Box::pin(stream.send(Bytes::from_static(b"withdrawn")));
            let pending =
                poll_fn(|context| Poll::Ready(sending.as_mut().poll(context).is_pending())).await;
            assert!(pending, "还没经过 enter，发送不可能完成");

            drop(sending);
            assert_eq!(tracked_operation_count(), 0, "未提交的发送在用户态直接撤回");
        })
        .unwrap();

    assert!(
        client.join().unwrap().is_empty(),
        "被撤回的发送一个字节也没有写出"
    );
}

#[test]
fn dropping_a_send_stuck_in_the_kernel_writes_nothing_more() {
    const CHUNK_LENGTH: usize = 1 << 20;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    let (start_reading, reading_started) = mpsc::channel::<()>();
    let client = thread::spawn(move || {
        let mut connection = connect_with_a_small_receive_buffer(address);
        reading_started.recv().unwrap();
        read_until_closed(&mut connection).len()
    });

    let sent = event_loop()
        .block_on(async move {
            let stream = accept_one(listener).await;
            let chunk = Bytes::from(vec![0_u8; CHUNK_LENGTH]);
            let mut sent = 0;
            // 客户端不读，发送迟早卡在内核里等缓冲空间。
            let stuck = loop {
                let mut sending = Box::pin(stream.send(chunk.clone()));
                let mut timeout = Box::pin(sleep_for(Duration::from_millis(200)));
                let completed = poll_fn(|context| {
                    if let Poll::Ready((result, _)) = sending.as_mut().poll(context) {
                        return Poll::Ready(Some(result));
                    }
                    timeout.as_mut().poll(context).map(|()| None)
                })
                .await;
                match completed {
                    Some(result) => sent += result.unwrap(),
                    None => break sending,
                }
            };

            drop(stuck);
            spin_until(|| tracked_operation_count() == 0).await;
            drop(stream);
            start_reading.send(()).unwrap();
            sent
        })
        .unwrap();

    assert_eq!(
        client.join().unwrap(),
        sent,
        "被取消的发送一个字节也没有写出，客户端读到的恰好是完成的发送写出的字节"
    );
}
