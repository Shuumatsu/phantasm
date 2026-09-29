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
    use super::{Session, TransactionError};
    use crate::config::BackpressureLimits;
    use crate::resp::command::Command;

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
}
