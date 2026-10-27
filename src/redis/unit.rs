//! 命令到单元：按调用顺序把命令的操作记到单元上并给出回复的形状；回复按形状从结果编码。

use bytes::Bytes;

use super::command::{Command, Storage};
use super::reply::{write_blocking_pop, write_hello, write_pong, write_wrong_type};
use super::wire::ResponseEncoder;
use crate::engine::{Elements, Outcomes, Unit};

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
    pub(super) fn into_owned(self) -> Shape<Bytes> {
        match self {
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
    pub(super) fn into_owned(self) -> UnitReply<Bytes> {
        match self {
            Self::Command(shape) => UnitReply::Command(shape.into_owned()),
            Self::Transaction(shapes) => {
                UnitReply::Transaction(shapes.into_iter().map(Shape::into_owned).collect())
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

/// 按调用顺序把命令的操作记到 `unit` 上，返回回复的形状。
// 内联进命令的处理，单元才能留在寄存器里，不经内存搬动。
#[inline(always)]
pub(super) fn issue<'c, S>(command: &'c Command<S>, unit: &mut Unit<'c>) -> Shape<&'c [u8]>
where
    S: Storage,
    S::List: ElementList,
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
            Shape::PopFrontBlocking { key: key.as_ref() }
        }
        Command::Ping { message } => Shape::Ping {
            message: message.as_ref().map(|message| message.as_ref()),
        },
        Command::Hello => Shape::Hello,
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

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::issue;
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
        issue(&command, &mut unit);
        assert_eq!(unit.len(), command.operation_count());
    }
}
