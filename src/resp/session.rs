use super::command::{Borrowed, Command, Owned};
use super::reply::ErrorReply;
use crate::config::BackpressureLimits;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransactionError {
    #[error("{command} without MULTI")]
    NotInTransaction { command: &'static str },

    #[error("MULTI calls can not be nested")]
    Nested,

    #[error("Transaction discarded because of previous errors.")]
    Aborted,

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

#[derive(Debug)]
pub struct Session {
    client_id: u64,
    queue_limits: QueueLimits,
    transaction: Option<TransactionQueue>,
}

#[derive(Debug, Clone, Copy)]
struct QueueLimits {
    commands: usize,
    bytes: usize,
}

#[derive(Debug)]
pub struct TransactionQueue {
    commands: Vec<Command<Owned>>,
    queued_bytes: usize,
    limits: QueueLimits,
    aborted: bool,
}

impl Session {
    pub fn new(client_id: u64, limits: &BackpressureLimits) -> Self {
        Self {
            client_id,
            queue_limits: QueueLimits {
                commands: limits.per_connection_queued_command_limit,
                bytes: limits.per_connection_queued_byte_limit,
            },
            transaction: None,
        }
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn queue(&mut self) -> Option<&mut TransactionQueue> {
        self.transaction.as_mut()
    }

    pub fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        if self.transaction.is_some() {
            return Err(TransactionError::Nested);
        }
        self.transaction = Some(TransactionQueue {
            commands: Vec::new(),
            queued_bytes: 0,
            limits: self.queue_limits,
            aborted: false,
        });
        Ok(())
    }

    pub fn commit_transaction(&mut self) -> Result<Vec<Command<Owned>>, TransactionError> {
        match self.transaction.take() {
            None => Err(TransactionError::NotInTransaction { command: "EXEC" }),
            Some(TransactionQueue { aborted: true, .. }) => Err(TransactionError::Aborted),
            Some(TransactionQueue { commands, .. }) => Ok(commands),
        }
    }

    pub fn discard_transaction(&mut self) -> Result<(), TransactionError> {
        match self.transaction.take() {
            None => Err(TransactionError::NotInTransaction { command: "DISCARD" }),
            Some(_) => Ok(()),
        }
    }
}

impl TransactionQueue {
    /// 超限时中止整个事务：截断执行比整体拒绝危险得多。
    pub fn push(&mut self, command: Command<Borrowed<'_>>) -> Result<(), TransactionError> {
        let size = command.payload_len();
        if self.commands.len() >= self.limits.commands
            || self.queued_bytes + size > self.limits.bytes
        {
            self.abort();
            return Err(TransactionError::QueueFull);
        }

        self.commands.push(command.into_owned());
        self.queued_bytes += size;
        Ok(())
    }

    /// 排队期间有命令被拒时，`EXEC` 必须整体拒绝（Redis 语义）。
    pub fn abort(&mut self) {
        self.aborted = true;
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
        assert!(session().queue().is_none());
    }

    #[test]
    fn multi_then_exec_replays_the_queue_in_order() {
        let mut session = session();
        session.begin_transaction().unwrap();
        let queue = session.queue().expect("MULTI 之后应当排队");
        queue
            .push(Command::Set {
                key: b"a",
                value: b"1",
            })
            .unwrap();
        queue.push(Command::Get { key: b"a" }).unwrap();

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
        assert!(session.queue().is_none(), "EXEC 之后回到非事务状态");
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
        assert!(session.queue().is_some(), "被拒的 MULTI 不能破坏已有事务");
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
        session.queue().unwrap().push(PING).unwrap();
        session.discard_transaction().unwrap();

        assert!(session.queue().is_none());
        assert_eq!(
            session.commit_transaction(),
            Err(TransactionError::NotInTransaction { command: "EXEC" })
        );
    }

    #[test]
    fn a_queueing_error_aborts_the_whole_transaction() {
        let mut session = session();
        session.begin_transaction().unwrap();
        let queue = session.queue().unwrap();
        queue.push(PING).unwrap();
        queue.abort();

        let error = session.commit_transaction().unwrap_err();
        assert_eq!(error, TransactionError::Aborted);
        assert_eq!(error.code(), "EXECABORT");
        assert!(session.queue().is_none(), "被拒的 EXEC 同样结束事务");
    }

    #[test]
    fn exceeding_the_queue_limit_aborts_rather_than_truncates() {
        let limits = BackpressureLimits {
            per_connection_queued_command_limit: 2,
            ..BackpressureLimits::default()
        };
        let mut session = Session::new(1, &limits);
        session.begin_transaction().unwrap();
        let queue = session.queue().unwrap();
        queue.push(PING).unwrap();
        queue.push(PING).unwrap();
        assert_eq!(queue.push(PING), Err(TransactionError::QueueFull));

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
            session.queue().unwrap().push(Command::Set {
                key: b"key",
                value: b"a-long-enough-value",
            }),
            Err(TransactionError::QueueFull)
        );
    }

    #[test]
    fn queued_commands_are_owned_copies() {
        let mut session = session();
        session.begin_transaction().unwrap();
        {
            let scratch = b"keyvalue".to_vec();
            session
                .queue()
                .unwrap()
                .push(Command::Set {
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
