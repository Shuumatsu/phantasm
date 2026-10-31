use std::future::{Future, poll_fn};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::pin::pin;
use std::sync::mpsc;
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use phantasm::net::{Receiver, TcpListener, TcpStream};
use phantasm::runtime::EventLoop;
use phantasm::runtime::executor::yield_now;
use phantasm::runtime::timers::sleep_until;
use phantasm::runtime::uring::{
    IoUringConfig, leased_provided_buffer_count, tracked_operation_count,
};
use socket2::{Domain, Socket, Type};

const UNBOUNDED: usize = usize::MAX;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().expect("字面量地址")
}

fn event_loop() -> EventLoop {
    EventLoop::new(&IoUringConfig::default()).expect("内核需要 SINGLE_ISSUER + DEFER_TASKRUN")
}

fn event_loop_with_pool(buffer_count: u16, buffer_size: usize) -> EventLoop {
    EventLoop::new(&IoUringConfig {
        provided_buffer_count: buffer_count,
        provided_buffer_size: buffer_size,
        ..IoUringConfig::default()
    })
    .expect("合法的缓冲池尺寸")
}

/// 周期取素数，跨 buffer 的错位或乱序都能比对出来。
fn patterned(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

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

async fn receive_to_end(receiver: &mut Receiver<'_>, collected: &mut Vec<u8>) {
    while let Some(buffer) = receiver.receive().await.unwrap() {
        collected.extend_from_slice(&buffer);
    }
}

async fn spin_until(condition: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        yield_now().await;
    }
    panic!("等待的条件始终没有成立");
}

/// 等别的线程：每毫秒查一次，至多五秒。
async fn eventually(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "等待的条件始终没有成立");
        sleep_for(Duration::from_millis(1)).await;
    }
}

/// 接受一条连接并等多发 accept 退场，此后登记的操作只属于这条连接。
async fn accept_one(listener: TcpListener) -> TcpStream {
    let stream = listener.acceptor(UNBOUNDED).accept().await.unwrap();
    spin_until(|| tracked_operation_count() == 0).await;
    stream
}

fn connect_numbered(address: SocketAddr, count: u8) -> Vec<std::net::TcpStream> {
    (0..count)
        .map(|index| {
            let mut connection = std::net::TcpStream::connect(address).unwrap();
            connection.write_all(&[index]).unwrap();
            connection
        })
        .collect()
}

async fn read_number(stream: &TcpStream) -> u8 {
    let buffer = stream.receiver(UNBOUNDED).receive().await.unwrap().unwrap();
    assert_eq!(buffer.len(), 1);
    buffer[0]
}

async fn sleep_for(duration: Duration) {
    sleep_until(Instant::now() + duration).await;
}

/// 客户端不读时，服务端的发送很快卡在内核里。
fn connect_with_a_small_receive_buffer(address: SocketAddr) -> std::net::TcpStream {
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.connect(&address.into()).unwrap();
    socket.into()
}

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
fn one_submission_keeps_receiving() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();

    let client = thread::spawn(move || {
        let mut connection = std::net::TcpStream::connect(address).unwrap();
        connection.write_all(b"first").unwrap();
        // 等服务端确认后再发第二段，保证是两次独立的投递。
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

    // 连接在接受端停止取用之后逐条到达。断言只看终止与顺序：内核一次进入可能交出多条连接，停下
    // 之前待取连接可能已经越过阈值。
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

            // 待取连接到达阈值之后多发 accept 被取消，其余连接留在 backlog。
            eventually(|| tracked_operation_count() == 0).await;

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
        "停下与重新提交之后连接一条不少、顺序不变"
    );
}

#[test]
fn a_lagging_reader_stops_receiving_within_the_pool_and_resumes_without_loss() {
    const BUFFER_COUNT: u16 = 256;
    const UNCLAIMED_THRESHOLD: usize = 2;

    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    // 远超整个池的容量：接收必然在中途停下，其余数据留在 socket 缓冲里。
    let payload = patterned(1 << 20);
    let client = send_then_await_close(address, payload.clone());

    let received = event_loop_with_pool(BUFFER_COUNT, 256)
        .block_on(async move {
            let stream = accept_one(listener).await;
            let mut receiver = stream.receiver(UNCLAIMED_THRESHOLD);
            let mut collected = Vec::new();
            collected.extend_from_slice(&receiver.receive().await.unwrap().unwrap());

            // 不再取用：多发接收因阈值被取消，或者因池耗尽结束。内核成批交付，结束之前交出的
            // buffer 可能远超阈值，以整个池为界。
            spin_until(|| {
                let held = leased_provided_buffer_count();
                assert!(
                    held <= usize::from(BUFFER_COUNT),
                    "占用 {held} 块，超过了整个池"
                );
                tracked_operation_count() == 0
            })
            .await;

            for _ in 0..leased_provided_buffer_count() {
                collected.extend_from_slice(&receiver.receive().await.unwrap().unwrap());
            }
            assert_eq!(
                tracked_operation_count(),
                0,
                "停下之前交出的 buffer 取尽之后才重新提交"
            );

            receive_to_end(&mut receiver, &mut collected).await;
            assert_eq!(
                leased_provided_buffer_count(),
                0,
                "租约全部释放后池必须满员"
            );
            collected
        })
        .unwrap();

    client.join().unwrap();
    assert!(
        received == payload,
        "反复停下与重新提交之后数据必须完整且有序"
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

            // 租走整个池：之后到达的数据让内核回 ENOBUFS，多发接收随之结束。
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
            assert_eq!(
                leased_provided_buffer_count(),
                0,
                "租约全部释放后池必须满员"
            );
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
fn dropping_an_unpublished_send_cancels_it_in_user_space() {
    let listener = TcpListener::bind(loopback(), 128).unwrap();
    let address = listener.local_address();
    let client = thread::spawn(move || {
        read_until_closed(&mut std::net::TcpStream::connect(address).unwrap())
    });

    event_loop()
        .block_on(async move {
            let stream = accept_one(listener).await;
            let mut sending = Box::pin(stream.send(Bytes::from_static(b"cancelled")));
            let pending =
                poll_fn(|context| Poll::Ready(sending.as_mut().poll(context).is_pending())).await;
            assert!(pending, "还没经过 enter，发送不可能完成");

            drop(sending);
            assert_eq!(tracked_operation_count(), 0, "未发布的发送在用户态直接取消");
        })
        .unwrap();

    assert!(
        client.join().unwrap().is_empty(),
        "未发布时取消的发送一个字节也没有写出"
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
