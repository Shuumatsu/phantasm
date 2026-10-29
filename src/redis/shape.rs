//! 命令与 engine 之间的映射：按调用顺序把命令的操作记到单元上并给出回复的形状；单元完成后按形状
//! 把结果编码成回复。

use std::fmt;

use bytes::Bytes;

use super::command::{Command, OwnedCommand};
use super::wire::{ErrorReply, ResponseEncoder};
use crate::engine::{Elements, Outcomes, Unit, WrongType};

/// `RPUSH` 的元素按请求帧或事务队列的存放方式交给 engine，不拷贝。
pub(super) trait ElementList {
    fn elements(&self) -> Elements<'_>;
}

impl ElementList for &[&[u8]] {
    fn elements(&self) -> Elements<'_> {
        Elements::Slices(self)
    }
}

impl ElementList for Box<[Bytes]> {
    fn elements(&self) -> Elements<'_> {
        Elements::Bytes(self)
    }
}

/// 形状里保留的字节：借自请求帧的拷贝一份，事务队列里拥有的只加引用计数。
pub(super) trait ShapeBytes {
    fn to_bytes(&self) -> Bytes;
}

impl ShapeBytes for &[u8] {
    fn to_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

impl ShapeBytes for Bytes {
    fn to_bytes(&self) -> Bytes {
        self.clone()
    }
}

/// 回复除操作结果之外还需要的内容。
pub(super) enum Shape {
    Get,
    Set,
    GetMany(usize),
    SetMany(usize),
    Delete(usize),
    PushBack,
    PopFront,
    /// `BLPOP`：弹出的元素随键回复。
    PopFrontBlocking {
        key: Bytes,
    },
    Ping {
        message: Option<Bytes>,
    },
    Hello {
        client_id: u64,
    },
}

/// 单条命令一个形状；事务按排队次序每条命令一个形状，回复是它们组成的数组。
pub(super) enum UnitReply {
    Command(Shape),
    Transaction(Vec<Shape>),
}

impl UnitReply {
    pub(super) fn write(&self, outcomes: &mut Outcomes<'_, '_>, encoder: &mut ResponseEncoder<'_>) {
        match self {
            Self::Command(shape) => write(shape, outcomes, encoder),
            Self::Transaction(shapes) => {
                encoder.array_header(shapes.len());
                for shape in shapes {
                    write(shape, outcomes, encoder);
                }
            }
        }
    }
}

/// 命令的单元与回复形状；单元按操作数预分配。
// 内联进命令的处理，单元才能留在寄存器里，不经内存搬动。
#[inline(always)]
pub(super) fn unit_for<'c, B, L>(command: &'c Command<B, L>, client_id: u64) -> (Unit<'c>, Shape)
where
    B: AsRef<[u8]> + ShapeBytes,
    L: AsRef<[B]> + ElementList,
{
    let mut unit = Unit::with_capacity(operation_count(command));
    let shape = issue(command, &mut unit, client_id);
    (unit, shape)
}

/// 队列里的全部命令在同一个单元里按排队次序执行。
pub(super) fn unit_for_transaction(
    queued: &[OwnedCommand],
    client_id: u64,
) -> (Unit<'_>, Vec<Shape>) {
    let mut unit = Unit::with_capacity(queued.iter().map(operation_count).sum());
    let shapes = queued
        .iter()
        .map(|command| issue(command, &mut unit, client_id))
        .collect();
    (unit, shapes)
}

/// 命令记到单元上的操作数，与 [`issue`] 记下的一一对应；`PING` 与 `HELLO` 不记操作。
fn operation_count<B, L: AsRef<[B]>>(command: &Command<B, L>) -> usize {
    match command {
        Command::Get { .. }
        | Command::Set { .. }
        | Command::PushBack { .. }
        | Command::PopFront { .. }
        | Command::PopFrontBlocking { .. } => 1,
        Command::GetMany { keys } | Command::Delete { keys } => keys.as_ref().len(),
        Command::SetMany { pairs } => pairs.as_ref().len() / 2,
        Command::Ping { .. } | Command::Hello => 0,
    }
}

/// 按调用顺序把命令的操作记到 `unit` 上，返回回复的形状。
#[inline(always)]
fn issue<'c, B, L>(command: &'c Command<B, L>, unit: &mut Unit<'c>, client_id: u64) -> Shape
where
    B: AsRef<[u8]> + ShapeBytes,
    L: AsRef<[B]> + ElementList,
{
    match command {
        Command::Get { key } => {
            unit.get(key.as_ref());
            Shape::Get
        }
        Command::Set { key, value } => {
            unit.set(key.as_ref(), value.as_ref());
            Shape::Set
        }
        Command::GetMany { keys } => {
            let keys = keys.as_ref();
            for key in keys {
                unit.get(key.as_ref());
            }
            Shape::GetMany(keys.len())
        }
        Command::SetMany { pairs } => {
            let (pairs, _) = pairs.as_ref().as_chunks::<2>();
            for [key, value] in pairs {
                unit.set(key.as_ref(), value.as_ref());
            }
            Shape::SetMany(pairs.len())
        }
        Command::Delete { keys } => {
            let keys = keys.as_ref();
            for key in keys {
                unit.delete(key.as_ref());
            }
            Shape::Delete(keys.len())
        }
        Command::PushBack { key, elements } => {
            unit.push_back(key.as_ref(), elements.elements());
            Shape::PushBack
        }
        Command::PopFront { key } => {
            unit.pop_front(key.as_ref());
            Shape::PopFront
        }
        // 单独的 `BLPOP` 不经过这里；事务里的按立即语义执行（空列表回 null）：Redis 规定事务内
        // 不阻塞。
        Command::PopFrontBlocking { key, .. } => {
            unit.pop_front(key.as_ref());
            Shape::PopFrontBlocking {
                key: key.to_bytes(),
            }
        }
        Command::Ping { message } => Shape::Ping {
            message: message.as_ref().map(ShapeBytes::to_bytes),
        },
        Command::Hello => Shape::Hello { client_id },
    }
}

fn write(shape: &Shape, outcomes: &mut Outcomes<'_, '_>, encoder: &mut ResponseEncoder<'_>) {
    match shape {
        Shape::Get => match outcomes.got() {
            Ok(Some(value)) => encoder.bulk_string(value),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder),
        },

        Shape::Set => {
            outcomes.stored();
            encoder.simple_string("OK");
        }

        Shape::GetMany(count) => {
            encoder.array_header(*count);
            for _ in 0..*count {
                // Redis 的 `MGET` 对类型不符的键回 null 而不是报错。
                match outcomes.got() {
                    Ok(Some(value)) => encoder.bulk_string(value),
                    Ok(None) | Err(_) => encoder.null(),
                }
            }
        }

        Shape::SetMany(count) => {
            for _ in 0..*count {
                outcomes.stored();
            }
            encoder.simple_string("OK");
        }

        Shape::Delete(count) => {
            let mut removed = 0;
            for _ in 0..*count {
                if outcomes.deleted() {
                    removed += 1;
                }
            }
            encoder.integer(removed);
        }

        Shape::PushBack => match outcomes.pushed() {
            Ok(length) => encoder.integer(length as i64),
            Err(_) => write_wrong_type(encoder),
        },

        Shape::PopFront => match outcomes.popped() {
            Ok(Some(element)) => encoder.bulk_string(&element),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder),
        },

        Shape::PopFrontBlocking { key } => write_blocking_pop(encoder, key, outcomes.popped()),

        Shape::Ping { message } => write_pong(encoder, message.as_deref()),

        Shape::Hello { client_id } => write_hello(encoder, *client_id),
    }
}

/// `BLPOP` 的回复：弹出的元素随键回复；没有元素时为 null，即事务里列表为空，或者等待已取消。
pub(super) fn write_blocking_pop(
    encoder: &mut ResponseEncoder<'_>,
    key: &[u8],
    popped: Result<Option<Bytes>, WrongType>,
) {
    match popped {
        Ok(Some(element)) => write_popped(encoder, key, &element),
        Ok(None) => encoder.null(),
        Err(_) => write_wrong_type(encoder),
    }
}

fn write_popped(encoder: &mut ResponseEncoder<'_>, key: &[u8], element: &[u8]) {
    encoder.array_header(2);
    encoder.bulk_string(key);
    encoder.bulk_string(element);
}

pub(super) fn write_pong(encoder: &mut ResponseEncoder<'_>, message: Option<&[u8]>) {
    match message {
        None => encoder.simple_string("PONG"),
        Some(message) => encoder.bulk_string(message),
    }
}

pub(super) fn write_hello(encoder: &mut ResponseEncoder<'_>, client_id: u64) {
    encoder.map_header(7);
    encoder.bulk_string(b"server");
    encoder.bulk_string(b"phantasm");
    encoder.bulk_string(b"version");
    encoder.bulk_string(env!("CARGO_PKG_VERSION").as_bytes());
    encoder.bulk_string(b"proto");
    encoder.integer(ResponseEncoder::PROTOCOL_VERSION);
    encoder.bulk_string(b"id");
    encoder.integer(client_id as i64);
    encoder.bulk_string(b"mode");
    encoder.bulk_string(b"standalone");
    encoder.bulk_string(b"role");
    encoder.bulk_string(b"master");
    encoder.bulk_string(b"modules");
    encoder.array_header(0);
}

fn write_wrong_type(encoder: &mut ResponseEncoder<'_>) {
    encoder.error(&WrongTypeReply);
}

/// Redis 对类型不符的措辞。engine 的 `WrongType` 只表示事实，措辞属于协议层。
struct WrongTypeReply;

impl fmt::Display for WrongTypeReply {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Operation against a key holding the wrong kind of value")
    }
}

impl ErrorReply for WrongTypeReply {
    fn code(&self) -> &'static str {
        "WRONGTYPE"
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{issue, operation_count};
    use crate::engine::Unit;
    use crate::redis::command::{Request, parse_request};

    /// 预分配按 `operation_count` 备好空间，它与 `issue` 实际记下的操作数一致。
    #[rstest]
    #[case::get("GET k")]
    #[case::set("SET k v")]
    #[case::get_many("MGET a b c")]
    #[case::set_many("MSET a 1 b 2")]
    #[case::delete("DEL a b")]
    #[case::push_back("RPUSH l x y")]
    #[case::pop_front("LPOP l")]
    #[case::pop_front_blocking("BLPOP l 0")]
    #[case::ping("PING")]
    #[case::hello("HELLO")]
    fn a_command_records_as_many_operations_as_it_counts(#[case] request: &str) {
        let words: Vec<&[u8]> = request.split(' ').map(str::as_bytes).collect();
        let Ok(Request::Command(command)) = parse_request(words[0], &words[1..]) else {
            panic!("{request:?} 是一条命令")
        };
        let mut unit = Unit::with_capacity(0);
        issue(&command, &mut unit, 0);
        assert_eq!(unit.len(), operation_count(&command));
    }
}
