//! 按回复的形状编码回复：逐个取单元的结果写成 RESP；不记操作的命令只按形状写。

use std::fmt;

use bytes::Bytes;

use super::stats::ProtocolStats;
use super::translate::{EngineFree, Shape, UnitReply};
use super::wire::{ErrorReply, PROTOCOL_VERSION, ResponseEncoder};
use crate::engine::{Outcomes, WrongType};

/// 按形状逐个取单元的结果，写成恰好一个回复。
pub(super) fn write_outcomes(
    encoder: &mut ResponseEncoder<'_>,
    reply: &UnitReply,
    outcomes: &mut Outcomes<'_, '_>,
    stats: &ProtocolStats,
) {
    match reply {
        UnitReply::Command(shape) => write_shape(encoder, shape, outcomes, stats),
        UnitReply::Transaction(shapes) => {
            encoder.array_header(shapes.len());
            for shape in shapes {
                write_shape(encoder, shape, outcomes, stats);
            }
        }
    }
}

fn write_shape(
    encoder: &mut ResponseEncoder<'_>,
    shape: &Shape,
    outcomes: &mut Outcomes<'_, '_>,
    stats: &ProtocolStats,
) {
    match shape {
        Shape::Get => match outcomes.got() {
            Ok(Some(value)) => encoder.bulk_string(value),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder, stats),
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
            Err(_) => write_wrong_type(encoder, stats),
        },

        Shape::PopFront => match outcomes.popped() {
            Ok(Some(element)) => encoder.bulk_string(&element),
            Ok(None) => encoder.null(),
            Err(_) => write_wrong_type(encoder, stats),
        },

        Shape::PopFrontBlocking { key } => {
            write_blocking_pop(encoder, key, outcomes.popped(), stats);
        }

        Shape::EngineFree(reply) => write_engine_free(encoder, reply),
    }
}

/// 不记操作的命令的回复。
pub(super) fn write_engine_free(encoder: &mut ResponseEncoder<'_>, reply: &EngineFree) {
    match reply {
        EngineFree::Ping { message: None } => encoder.simple_string("PONG"),
        EngineFree::Ping {
            message: Some(message),
        } => encoder.bulk_string(message),
        EngineFree::Hello { client_id } => write_hello(encoder, *client_id),
    }
}

/// `BLPOP` 的回复：弹出的元素随键回复；没有元素时为 null，即事务里列表为空，或者等待已取消。
pub(super) fn write_blocking_pop(
    encoder: &mut ResponseEncoder<'_>,
    key: &[u8],
    popped: Result<Option<Bytes>, WrongType>,
    stats: &ProtocolStats,
) {
    match popped {
        Ok(Some(element)) => {
            encoder.array_header(2);
            encoder.bulk_string(key);
            encoder.bulk_string(&element);
        }
        Ok(None) => encoder.null(),
        Err(_) => write_wrong_type(encoder, stats),
    }
}

fn write_hello(encoder: &mut ResponseEncoder<'_>, client_id: u64) {
    encoder.map_header(7);
    encoder.bulk_string(b"server");
    encoder.bulk_string(b"phantasm");
    encoder.bulk_string(b"version");
    encoder.bulk_string(env!("CARGO_PKG_VERSION").as_bytes());
    encoder.bulk_string(b"proto");
    encoder.integer(PROTOCOL_VERSION);
    encoder.bulk_string(b"id");
    encoder.integer(client_id as i64);
    encoder.bulk_string(b"mode");
    encoder.bulk_string(b"standalone");
    encoder.bulk_string(b"role");
    encoder.bulk_string(b"master");
    encoder.bulk_string(b"modules");
    encoder.array_header(0);
}

fn write_wrong_type(encoder: &mut ResponseEncoder<'_>, stats: &ProtocolStats) {
    stats.record_wrongtype();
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
