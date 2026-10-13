//! 命令到 engine 单元的翻译：按调用顺序把命令的操作记到单元上，并给出回复的形状。单独执行的
//! 命令交不交给 engine、怎样交，只由 [`plan`] 决定。

use bytes::Bytes;

use super::command::{BlockingTimeout, BorrowedCommand, Command, OwnedCommand};
use crate::engine::{Elements, Unit};

/// `RPUSH` 的元素按请求帧或事务队列的存放方式交给 engine，不拷贝。
trait ElementList {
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
trait ShapeBytes {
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
    /// 不记操作的命令：回复不取结果。
    EngineFree(EngineFree),
}

/// 不记操作的命令：回复只取决于命令与会话。
pub(super) enum EngineFree {
    Ping { message: Option<Bytes> },
    Hello { client_id: u64 },
}

/// 单条命令一个形状；事务按排队次序每条命令一个形状，回复是它们组成的数组。
pub(super) enum UnitReply {
    Command(Shape),
    Transaction(Vec<Shape>),
}

/// 单独执行的命令怎样执行。
pub(super) enum Plan<'c> {
    /// 不记操作：不经过 engine，当场回复。
    EngineFree(EngineFree),
    /// 记下的操作作为单元交给 engine，结果按回复的形状编码。
    Unit(Unit<'c>, UnitReply),
    /// 单独的 `BLPOP`：列表为空时等别的连接追加元素。
    BlockingPop {
        key: &'c [u8],
        timeout: BlockingTimeout,
    },
}

/// 单独执行的命令记下操作时交给 engine，单元按操作数预分配；不记操作时不经过 engine。
///
/// `BLPOP` 是唯一的例外，只在这里分出：单独执行时列表为空就阻塞，等别的连接追加元素；事务里的
/// 经 [`issue`] 按立即语义弹出，空列表回 null，因为 Redis 规定事务内不阻塞。
// 内联进命令的处理，单元才能留在寄存器里，不经内存搬动。
#[inline(always)]
pub(super) fn plan<'c>(command: &'c BorrowedCommand<'_>, client_id: u64) -> Plan<'c> {
    if let Command::PopFrontBlocking { key, timeout } = *command {
        return Plan::BlockingPop { key, timeout };
    }
    let mut unit = Unit::with_capacity(operation_count(command));
    match issue(command, &mut unit, client_id) {
        Shape::EngineFree(reply) if unit.is_empty() => Plan::EngineFree(reply),
        shape => Plan::Unit(unit, UnitReply::Command(shape)),
    }
}

/// 队列里的全部命令在同一个单元里按排队次序执行。
pub(super) fn unit_for_transaction(
    queued: &[OwnedCommand],
    client_id: u64,
) -> (Unit<'_>, UnitReply) {
    let mut unit = Unit::with_capacity(queued.iter().map(operation_count).sum());
    let shapes = queued
        .iter()
        .map(|command| issue(command, &mut unit, client_id))
        .collect();
    (unit, UnitReply::Transaction(shapes))
}

/// 命令记到单元上的操作数，与 [`issue`] 记下的一一对应。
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

/// 按调用顺序把命令的操作记到 `unit` 上，返回回复的形状。恰好不记操作的命令得到
/// [`Shape::EngineFree`]。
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
        Command::PopFrontBlocking { key, .. } => {
            unit.pop_front(key.as_ref());
            Shape::PopFrontBlocking {
                key: key.to_bytes(),
            }
        }
        Command::Ping { message } => Shape::EngineFree(EngineFree::Ping {
            message: message.as_ref().map(ShapeBytes::to_bytes),
        }),
        Command::Hello => Shape::EngineFree(EngineFree::Hello { client_id }),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rstest::rstest;

    use super::{EngineFree, Plan, Shape, UnitReply, issue, operation_count, plan};
    use crate::engine::Unit;
    use crate::redis::command::{BlockingTimeout, BorrowedCommand, Request, parse_request};

    fn parsed<'a>(words: &'a [&'a [u8]]) -> BorrowedCommand<'a> {
        let Ok(Request::Command(command)) = parse_request(words[0], &words[1..]) else {
            panic!("{words:?} 是一条命令")
        };
        command
    }

    fn words(request: &str) -> Vec<&[u8]> {
        request.split(' ').map(str::as_bytes).collect()
    }

    /// 预分配按 `operation_count` 备好空间，它与 `issue` 实际记下的操作数一致；不记操作的命令
    /// 恰好是回复不取结果的命令。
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
        let words = words(request);
        let command = parsed(&words);
        let mut unit = Unit::with_capacity(0);
        let shape = issue(&command, &mut unit, 0);
        assert_eq!(unit.len(), operation_count(&command));
        assert_eq!(
            matches!(shape, Shape::EngineFree(_)),
            unit.is_empty(),
            "{request:?} 不记操作当且仅当回复不取结果"
        );
    }

    #[test]
    fn a_standalone_blpop_blocks_and_commands_without_operations_skip_the_engine() {
        let blocking = words("BLPOP list 1.5");
        assert!(matches!(
            plan(&parsed(&blocking), 7),
            Plan::BlockingPop {
                key: b"list",
                timeout: BlockingTimeout::After(timeout),
            } if timeout == Duration::from_millis(1500)
        ));

        let ping = words("PING message");
        assert!(matches!(
            plan(&parsed(&ping), 7),
            Plan::EngineFree(EngineFree::Ping { message: Some(message) }) if message == "message"
        ));
        let hello = words("HELLO");
        assert!(matches!(
            plan(&parsed(&hello), 7),
            Plan::EngineFree(EngineFree::Hello { client_id: 7 })
        ));

        let pop = words("LPOP list");
        assert!(matches!(
            plan(&parsed(&pop), 7),
            Plan::Unit(_, UnitReply::Command(Shape::PopFront))
        ));
    }
}
