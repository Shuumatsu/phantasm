//! kv 集成测试与负载基准共用的手段：在后台线程上启动服务，经 TCP 以 RESP 与它对话的客户端。
//!
//! 引入它的二进制都写 `pub mod common;`：各自只用到其中一部分，模块公开时其余的项才不算死代码。

use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::thread;
use std::time::Duration;

use phantasm::config::ServerConfig;
use phantasm::server::Server;
use phantasm_core::redis::wire::encode_request;

/// 以 `config` 在后台线程上启动服务，监听本机的任意空闲端口，返回监听地址。
pub fn start_server(config: ServerConfig) -> SocketAddr {
    let server = Server::bind(ServerConfig {
        listen_address: "127.0.0.1:0".parse().expect("字面量地址"),
        ..config
    })
    .expect("绑定监听端口");
    let address = server.local_address();
    thread::spawn(move || {
        let Err(error) = server.run();
        eprintln!("服务退出: {error}");
    });
    address
}

#[derive(Clone, PartialEq, Eq)]
pub enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
}

/// 字符串按文本显示，断言失败时读得出值。
impl fmt::Debug for Reply {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Simple(text) => formatter.debug_tuple("Simple").field(text).finish(),
            Self::Error(text) => formatter.debug_tuple("Error").field(text).finish(),
            Self::Integer(number) => formatter.debug_tuple("Integer").field(number).finish(),
            Self::Bulk(bytes) => formatter
                .debug_tuple("Bulk")
                .field(&String::from_utf8_lossy(bytes))
                .finish(),
            Self::Null => formatter.write_str("Null"),
            Self::Array(items) => formatter.debug_tuple("Array").field(items).finish(),
            Self::Map(entries) => formatter.debug_tuple("Map").field(entries).finish(),
        }
    }
}

impl Reply {
    pub fn simple(text: &str) -> Self {
        Self::Simple(text.to_owned())
    }

    pub fn error(text: &str) -> Self {
        Self::Error(text.to_owned())
    }

    pub fn bulk(bytes: &str) -> Self {
        Self::Bulk(bytes.as_bytes().to_vec())
    }

    /// `BLPOP` 弹出元素时的回复：元素随键回复。
    pub fn popped(key: &str, element: &str) -> Self {
        Self::Array(vec![Self::bulk(key), Self::bulk(element)])
    }
}

pub fn ok() -> Reply {
    Reply::simple("OK")
}

pub struct Client {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    pub fn connect_to(address: SocketAddr) -> Self {
        let socket = TcpStream::connect(address).expect("连接服务");
        socket.set_nodelay(true).expect("关闭 Nagle");
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("设置读超时");
        Self {
            reader: BufReader::new(socket.try_clone().expect("复制套接字")),
            writer: socket,
        }
    }

    /// 客户端编号。
    pub fn hello(&mut self) -> u64 {
        self.send(&["HELLO", "3"]);
        self.read_client_id()
    }

    /// `HELLO` 回复里的客户端编号。
    pub fn read_client_id(&mut self) -> u64 {
        let Reply::Map(fields) = self.read_reply() else {
            panic!("HELLO 回复映射");
        };
        fields
            .into_iter()
            .find_map(|(field, value)| match (field, value) {
                (Reply::Bulk(field), Reply::Integer(id)) if field == b"id" => Some(id as u64),
                _ => None,
            })
            .expect("HELLO 的回复带着客户端编号")
    }

    pub fn send(&mut self, arguments: &[&str]) {
        self.send_pipeline(&[arguments]);
    }

    pub fn send_pipeline(&mut self, commands: &[&[&str]]) {
        let mut wire = Vec::new();
        for arguments in commands {
            encode_request(&mut wire, arguments);
        }
        self.send_raw(&wire);
    }

    pub fn send_raw(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).expect("发送请求");
    }

    /// 写方向的另一个句柄：回复读完之前写不完的请求从别的线程写，免得两端都卡在写上。
    pub fn writer(&self) -> TcpStream {
        self.writer.try_clone().expect("复制套接字")
    }

    #[track_caller]
    pub fn expect(&mut self, expected: Reply) {
        assert_eq!(self.read_reply(), expected);
    }

    #[track_caller]
    pub fn call(&mut self, arguments: &[&str]) -> Reply {
        self.send(arguments);
        self.read_reply()
    }

    #[track_caller]
    pub fn expect_reply_to(&mut self, arguments: &[&str], expected: Reply) {
        assert_eq!(self.call(arguments), expected, "{arguments:?}");
    }

    /// `MSET`：`keys` 都设为 `value`。
    #[track_caller]
    pub fn set_all(&mut self, keys: &[String], value: &str) {
        let mut arguments = vec!["MSET"];
        for key in keys {
            arguments.extend([key.as_str(), value]);
        }
        self.expect_reply_to(&arguments, ok());
    }

    /// `MGET` 读到的值，按 `keys` 的次序。
    #[track_caller]
    pub fn get_all(&mut self, keys: &[String]) -> Vec<Reply> {
        let mut arguments = vec!["MGET"];
        arguments.extend(keys.iter().map(String::as_str));
        match self.call(&arguments) {
            Reply::Array(values) => values,
            other => panic!("MGET 回复数组：{other:?}"),
        }
    }

    /// `DEL`：删除 `keys`，返回删除的个数。
    #[track_caller]
    pub fn delete_all(&mut self, keys: &[String]) -> i64 {
        let mut arguments = vec!["DEL"];
        arguments.extend(keys.iter().map(String::as_str));
        match self.call(&arguments) {
            Reply::Integer(deleted) => deleted,
            other => panic!("DEL 回复整数：{other:?}"),
        }
    }

    /// 以一条流水线发出 `MULTI`、`commands` 与 `EXEC`，返回 `EXEC` 回复里各条命令的结果。
    #[track_caller]
    pub fn transaction(&mut self, commands: &[&[&str]]) -> Vec<Reply> {
        let mut pipeline = vec![&["MULTI"][..]];
        pipeline.extend_from_slice(commands);
        pipeline.push(&["EXEC"]);
        self.send_pipeline(&pipeline);
        self.expect(ok());
        for _ in commands {
            self.expect(Reply::simple("QUEUED"));
        }
        match self.read_reply() {
            Reply::Array(results) => results,
            other => panic!("EXEC 回复数组：{other:?}"),
        }
    }

    fn read_line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).expect("读取回复");
        assert!(line.ends_with("\r\n"), "回复行不完整：{line:?}");
        line.truncate(line.len() - 2);
        line
    }

    pub fn read_reply(&mut self) -> Reply {
        let line = self.read_line();
        let (kind, rest) = line.split_at(1);
        let number = || rest.parse::<i64>().expect("回复里的数字");
        let length = || usize::try_from(number()).expect("回复里的长度不为负");
        match kind {
            "+" => Reply::Simple(rest.to_owned()),
            "-" => Reply::Error(rest.to_owned()),
            ":" => Reply::Integer(number()),
            "_" => Reply::Null,
            "$" => {
                let mut bulk = vec![0; length() + 2];
                self.reader.read_exact(&mut bulk).expect("读取字符串");
                let terminator = bulk.split_off(bulk.len() - 2);
                assert_eq!(terminator, b"\r\n", "字符串之后不是 CRLF");
                Reply::Bulk(bulk)
            }
            "*" => Reply::Array((0..length()).map(|_| self.read_reply()).collect()),
            "%" => Reply::Map(
                (0..length())
                    .map(|_| (self.read_reply(), self.read_reply()))
                    .collect(),
            ),
            _ => panic!("无法识别的回复：{line:?}"),
        }
    }

    /// 至多等 `wait`，取已经到达、还没读走的字节。
    pub fn peek(&mut self, wait: Duration) -> io::Result<Vec<u8>> {
        self.reader
            .get_ref()
            .set_read_timeout(Some(wait))
            .expect("设置读超时");
        let arrived = self.reader.fill_buf().map(<[u8]>::to_vec);
        self.reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("恢复读超时");
        arrived
    }

    pub fn expect_silence(&mut self) {
        let outcome = self.peek(Duration::from_millis(150));
        assert!(outcome.is_err(), "本该还在阻塞，却收到了 {outcome:?}");
    }

    pub fn close_writes(&mut self) {
        self.writer.shutdown(Shutdown::Write).expect("关闭写方向");
    }

    pub fn read_until_closed(&mut self) -> Vec<u8> {
        let mut received = Vec::new();
        self.reader
            .read_to_end(&mut received)
            .expect("读到连接关闭");
        received
    }
}
