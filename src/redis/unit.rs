//! 命令到单元：同一段遍历先给出访问集，再在单元上发出同样的操作并给出回复的形状；回复按
//! 形状从结果编码。

use std::convert::Infallible;

use bytes::Bytes;

use super::command::{Command, Storage};
use super::wire::{ResponseEncoder, SUPPORTED_PROTOCOL_VERSION};
use crate::engine::{AccessSet, Elements, OperationSink, Outcomes, WrongType};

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

/// 回复除操作结果之外还需要的内容。
pub(super) enum Shape<B> {
    Get,
    Set,
    GetMany(usize),
    SetMany(usize),
    Delete(usize),
    PushBack,
    PopFront,
    /// `BLPOP`：弹出的元素随键回复。
    PopFrontBlocking {
        key: B,
    },
    Ping {
        message: Option<B>,
    },
    Hello,
}

/// 单条命令一个形状；事务按排队次序每条命令一个形状，回复是它们组成的数组。
pub(super) enum UnitReply<B> {
    Command(Shape<B>),
    Transaction(Vec<Shape<B>>),
}

impl Shape<&[u8]> {
    pub(super) fn copied(&self) -> Shape<Bytes> {
        match *self {
            Self::Get => Shape::Get,
            Self::Set => Shape::Set,
            Self::GetMany(count) => Shape::GetMany(count),
            Self::SetMany(count) => Shape::SetMany(count),
            Self::Delete(count) => Shape::Delete(count),
            Self::PushBack => Shape::PushBack,
            Self::PopFront => Shape::PopFront,
            Self::PopFrontBlocking { key } => Shape::PopFrontBlocking {
                key: Bytes::copy_from_slice(key),
            },
            Self::Ping { message } => Shape::Ping {
                message: message.map(Bytes::copy_from_slice),
            },
            Self::Hello => Shape::Hello,
        }
    }
}

impl UnitReply<&[u8]> {
    pub(super) fn copied(&self) -> UnitReply<Bytes> {
        match self {
            Self::Command(shape) => UnitReply::Command(shape.copied()),
            Self::Transaction(shapes) => {
                UnitReply::Transaction(shapes.iter().map(Shape::copied).collect())
            }
        }
    }
}

impl<B: AsRef<[u8]>> UnitReply<B> {
    pub(super) fn write(
        &self,
        outcomes: &mut Outcomes<'_, '_>,
        client_id: u64,
        encoder: &mut ResponseEncoder<'_>,
    ) {
        match self {
            Self::Command(shape) => write(shape, outcomes, client_id, encoder),
            Self::Transaction(shapes) => {
                encoder.array_header(shapes.len());
                for shape in shapes {
                    write(shape, outcomes, client_id, encoder);
                }
            }
        }
    }
}

/// 按调用顺序在 `operations` 上发出命令的操作，返回回复的形状。
// 内联进命令的处理，访问集与单元才能留在寄存器里，不经内存搬动。
#[inline(always)]
pub(super) fn issue<'c, S, O>(
    command: &'c Command<S>,
    operations: &mut O,
) -> Result<Shape<&'c [u8]>, O::Error>
where
    S: Storage,
    S::List: ElementList,
    O: OperationSink<'c>,
{
    Ok(match command {
        Command::Get { key } => {
            operations.get(key.as_ref())?;
            Shape::Get
        }
        Command::Set { key, value } => {
            operations.set(key.as_ref(), value.as_ref())?;
            Shape::Set
        }
        Command::GetMany { keys } => {
            let keys = keys.as_ref();
            for key in keys {
                operations.get(key.as_ref())?;
            }
            Shape::GetMany(keys.len())
        }
        Command::SetMany { pairs } => {
            let (pairs, _) = pairs.as_ref().as_chunks::<2>();
            for [key, value] in pairs {
                operations.set(key.as_ref(), value.as_ref())?;
            }
            Shape::SetMany(pairs.len())
        }
        Command::Delete { keys } => {
            let keys = keys.as_ref();
            for key in keys {
                operations.delete(key.as_ref())?;
            }
            Shape::Delete(keys.len())
        }
        Command::PushBack { key, elements } => {
            operations.push_back(key.as_ref(), elements.elements())?;
            Shape::PushBack
        }
        Command::PopFront { key } => {
            operations.pop_front(key.as_ref())?;
            Shape::PopFront
        }
        // 单独的 `BLPOP` 不经过这里；事务里的按立即语义执行（空列表回 null）：Redis 规定事务内
        // 不阻塞。
        Command::PopFrontBlocking { key, .. } => {
            operations.pop_front(key.as_ref())?;
            Shape::PopFrontBlocking { key: key.as_ref() }
        }
        Command::Ping { message } => Shape::Ping {
            message: message.as_ref().map(|message| message.as_ref()),
        },
        Command::Hello => Shape::Hello,
    })
}

/// 按命令发出的操作总数一次备好空间，再依次声明访问集；单元随后按访问集备好。
#[inline(always)]
pub(super) fn declare<'c, S>(commands: &'c [Command<S>]) -> AccessSet<'c>
where
    S: Storage,
    S::List: ElementList,
{
    let mut access = AccessSet::default();
    access.reserve(count_operations(commands));
    for command in commands {
        let Ok(_) = issue(command, &mut access);
    }
    access
}

/// 命令依次经 [`issue`] 发出的操作总数。
#[inline(always)]
fn count_operations<S>(commands: &[Command<S>]) -> usize
where
    S: Storage,
    S::List: ElementList,
{
    let mut counted = Counted(0);
    for command in commands {
        let Ok(_) = issue(command, &mut counted);
    }
    counted.0
}

/// 只数发出的操作，不记下它们。
struct Counted(usize);

impl Counted {
    fn one(&mut self) -> Result<(), Infallible> {
        self.0 += 1;
        Ok(())
    }
}

impl<'c> OperationSink<'c> for Counted {
    type Error = Infallible;

    fn get(&mut self, _: &'c [u8]) -> Result<(), Infallible> {
        self.one()
    }

    fn set(&mut self, _: &'c [u8], _: &'c [u8]) -> Result<(), Infallible> {
        self.one()
    }

    fn delete(&mut self, _: &'c [u8]) -> Result<(), Infallible> {
        self.one()
    }

    fn push_back(&mut self, _: &'c [u8], _: Elements<'c>) -> Result<(), Infallible> {
        self.one()
    }

    fn pop_front(&mut self, _: &'c [u8]) -> Result<(), Infallible> {
        self.one()
    }
}

fn write<B: AsRef<[u8]>>(
    shape: &Shape<B>,
    outcomes: &mut Outcomes<'_, '_>,
    client_id: u64,
    encoder: &mut ResponseEncoder<'_>,
) {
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

        Shape::PopFrontBlocking { key } => {
            write_blocking_pop(encoder, key.as_ref(), outcomes.popped());
        }

        Shape::Ping { message } => write_pong(encoder, message.as_ref().map(AsRef::as_ref)),

        Shape::Hello => write_hello(encoder, client_id),
    }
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
    encoder.integer(SUPPORTED_PROTOCOL_VERSION);
    encoder.bulk_string(b"id");
    encoder.integer(client_id as i64);
    encoder.bulk_string(b"mode");
    encoder.bulk_string(b"standalone");
    encoder.bulk_string(b"role");
    encoder.bulk_string(b"master");
    encoder.bulk_string(b"modules");
    encoder.array_header(0);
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

fn write_wrong_type(encoder: &mut ResponseEncoder<'_>) {
    encoder.error(
        "WRONGTYPE",
        "Operation against a key holding the wrong kind of value",
    );
}
