//! 单连接的会话状态。

use super::command::{Borrowed, Command, Owned};
use super::reply::ErrorReply;
use crate::config::BackpressureLimits;

/// 事务状态错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransactionError {
    /// `EXEC` 或 `DISCARD` 时并不在事务里。
    #[error("{command} without MULTI")]
    NotInTransaction { command: &'static str },

    /// 事务里又发了 `MULTI`。
    #[error("MULTI calls can not be nested")]
    Nested,

    /// 事务排队期间有命令出错，`EXEC` 因此被拒绝。
    #[error("Transaction discarded because of previous errors.")]
    Aborted,

    /// 事务队列超过 [`BackpressureLimits`] 的上限。
    #[error("transaction queue limit reached")]
    QueueFull,
}

impl ErrorReply for TransactionError {
    fn code(&self) -> &'static str {
        match self {
            Self::Aborted => "EXECABORT",
            _ => "ERR",
        }
    }
}

/// 单连接的会话状态。
///
/// 不记录握手状态：本服务始终讲 RESP3，`HELLO` 只是一条返回服务端信息的普通
/// 命令。客户端必须自己先发 `HELLO 3`（`redis-cli -3`），否则会按 RESP3 收到
/// `_\r\n` 这类它读不懂的 null。
#[derive(Debug)]
pub struct Session {
    /// 分配给这条连接的编号，`HELLO` 要回给客户端。
    client_id: u64,
    /// 事务队列的上限（条目数 / 字节数）。
    queued_command_limit: usize,
    queued_byte_limit: usize,
    transaction: Transaction,
}

#[derive(Debug, Default)]
enum Transaction {
    /// 不在事务里：命令立即执行。
    #[default]
    Inactive,
    /// `MULTI` 之后：命令排队并回 `+QUEUED`。
    Queuing {
        commands: Vec<Command<Owned>>,
        queued_bytes: usize,
        /// 排队期间有命令出错，`EXEC` 必须整体拒绝。
        aborted: bool,
    },
}

impl Session {
    pub fn new(client_id: u64, limits: &BackpressureLimits) -> Self {
        Self {
            client_id,
            queued_command_limit: limits.per_connection_queued_command_limit,
            queued_byte_limit: limits.per_connection_queued_byte_limit,
            transaction: Transaction::default(),
        }
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    /// 命令是否应当排队而不是立即执行。
    pub fn is_queuing(&self) -> bool {
        matches!(self.transaction, Transaction::Queuing { .. })
    }

    /// `MULTI`
    pub fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        if self.is_queuing() {
            return Err(TransactionError::Nested);
        }
        self.transaction = Transaction::Queuing {
            commands: Vec::new(),
            queued_bytes: 0,
            aborted: false,
        };
        Ok(())
    }

    /// 把一条命令排进事务队列。
    ///
    /// 命令拷贝成拥有所有权的形式：请求帧借用的是输入缓冲，而排队的命令要活到
    /// `EXEC`，那时缓冲早已归还（crate 根文档不变量 4）。超限时标记中止而不只是
    /// 回错误：截断的事务比拒绝执行的事务危险得多。
    pub fn enqueue(&mut self, command: Command<Borrowed<'_>>) -> Result<(), TransactionError> {
        let Transaction::Queuing {
            commands,
            queued_bytes,
            aborted,
        } = &mut self.transaction
        else {
            debug_assert!(false, "不在事务里却要求排队");
            return Err(TransactionError::NotInTransaction { command: "MULTI" });
        };

        let size = command.payload_len();
        if commands.len() >= self.queued_command_limit
            || *queued_bytes + size > self.queued_byte_limit
        {
            *aborted = true;
            return Err(TransactionError::QueueFull);
        }

        commands.push(command.into_owned());
        *queued_bytes += size;
        Ok(())
    }

    /// 排队期间有命令没通过校验，`EXEC` 必须整体拒绝。
    pub fn note_queueing_error(&mut self) {
        if let Transaction::Queuing { aborted, .. } = &mut self.transaction {
            *aborted = true;
        }
    }

    /// `EXEC`：取出排队的命令，会话回到非事务状态。
    pub fn commit_transaction(&mut self) -> Result<Vec<Command<Owned>>, TransactionError> {
        let taken = std::mem::take(&mut self.transaction);
        match taken {
            Transaction::Inactive => Err(TransactionError::NotInTransaction { command: "EXEC" }),
            Transaction::Queuing { aborted: true, .. } => Err(TransactionError::Aborted),
            Transaction::Queuing { commands, .. } => Ok(commands),
        }
    }

    /// `DISCARD`
    pub fn discard_transaction(&mut self) -> Result<(), TransactionError> {
        if !self.is_queuing() {
            return Err(TransactionError::NotInTransaction { command: "DISCARD" });
        }
        self.transaction = Transaction::Inactive;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{Session, TransactionError};
    use crate::config::BackpressureLimits;
    use crate::resp::ErrorReply;
    use crate::resp::command::{Borrowed, Command};

    const PING: Command<Borrowed<'static>> = Command::Ping { message: None };

    fn session() -> Session {
        Session::new(1, &BackpressureLimits::default())
    }

    #[test]
    fn commands_execute_immediately_outside_a_transaction() {
        let session = session();
        assert!(!session.is_queuing());
    }

    #[test]
    fn multi_then_exec_replays_the_queue_in_order() {
        let mut session = session();
        session.begin_transaction().unwrap();
        assert!(session.is_queuing());

        session
            .enqueue(Command::Set {
                key: b"a",
                value: b"1",
            })
            .unwrap();
        session.enqueue(Command::Get { key: b"a" }).unwrap();

        assert_eq!(
            session.commit_transaction().unwrap(),
            [
                Command::Set {
                    key: Bytes::from_static(b"a"),
                    value: Bytes::from_static(b"1"),
                },
                Command::Get {
                    key: Bytes::from_static(b"a"),
                },
            ]
        );
        assert!(!session.is_queuing(), "EXEC 之后回到非事务状态");
    }

    #[test]
    fn exec_with_an_empty_queue_succeeds() {
        let mut session = session();
        session.begin_transaction().unwrap();
        assert!(session.commit_transaction().unwrap().is_empty());
    }

    #[test]
    fn nested_multi_is_rejected() {
        let mut session = session();
        session.begin_transaction().unwrap();
        assert_eq!(session.begin_transaction(), Err(TransactionError::Nested));
        assert!(session.is_queuing(), "被拒的 MULTI 不能破坏已有事务");
    }

    #[test]
    fn exec_and_discard_outside_a_transaction_are_rejected() {
        let mut session = session();
        assert_eq!(
            session.commit_transaction(),
            Err(TransactionError::NotInTransaction { command: "EXEC" })
        );
        assert_eq!(
            session.discard_transaction(),
            Err(TransactionError::NotInTransaction { command: "DISCARD" })
        );
    }

    #[test]
    fn discard_drops_the_queue() {
        let mut session = session();
        session.begin_transaction().unwrap();
        session.enqueue(PING).unwrap();
        session.discard_transaction().unwrap();

        assert!(!session.is_queuing());
        assert_eq!(
            session.commit_transaction(),
            Err(TransactionError::NotInTransaction { command: "EXEC" })
        );
    }

    #[test]
    fn a_queueing_error_aborts_the_whole_transaction() {
        // Redis 语义：排队期出过错的事务必须整体拒绝，而不是执行剩下那些。
        let mut session = session();
        session.begin_transaction().unwrap();
        session.enqueue(PING).unwrap();
        session.note_queueing_error();

        let error = session.commit_transaction().unwrap_err();
        assert_eq!(error, TransactionError::Aborted);
        assert_eq!(error.code(), "EXECABORT");
        assert!(!session.is_queuing(), "被拒的 EXEC 同样结束事务");
    }

    #[test]
    fn exceeding_the_queue_limit_aborts_rather_than_truncates() {
        let limits = BackpressureLimits {
            per_connection_queued_command_limit: 2,
            ..BackpressureLimits::default()
        };
        let mut session = Session::new(1, &limits);
        session.begin_transaction().unwrap();
        session.enqueue(PING).unwrap();
        session.enqueue(PING).unwrap();
        assert_eq!(session.enqueue(PING), Err(TransactionError::QueueFull));

        assert_eq!(
            session.commit_transaction(),
            Err(TransactionError::Aborted),
            "截断的事务比拒绝执行的事务危险得多"
        );
    }

    #[test]
    fn the_byte_limit_also_aborts() {
        let limits = BackpressureLimits {
            per_connection_queued_byte_limit: 8,
            ..BackpressureLimits::default()
        };
        let mut session = Session::new(1, &limits);
        session.begin_transaction().unwrap();
        assert_eq!(
            session.enqueue(Command::Set {
                key: b"key",
                value: b"a-long-enough-value",
            }),
            Err(TransactionError::QueueFull)
        );
    }

    #[test]
    fn queued_commands_are_owned_copies() {
        // 请求帧借用的是输入缓冲，排队的命令必须活到 EXEC。
        let mut session = session();
        session.begin_transaction().unwrap();
        {
            let scratch = b"keyvalue".to_vec();
            session
                .enqueue(Command::Set {
                    key: &scratch[..3],
                    value: &scratch[3..],
                })
                .unwrap();
        }
        assert_eq!(
            session.commit_transaction().unwrap(),
            [Command::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            }]
        );
    }
}
