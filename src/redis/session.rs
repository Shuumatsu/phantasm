use super::command::{Borrowed, Command, Owned};
use super::reply::ErrorReply;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionQueueLimits {
    pub commands: usize,
    pub bytes: usize,
}

impl Default for TransactionQueueLimits {
    fn default() -> Self {
        Self {
            commands: 16 * 1024,
            bytes: 16 * 1024 * 1024,
        }
    }
}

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
    transaction_queue_limits: TransactionQueueLimits,
    transaction: Option<TransactionQueue>,
}

#[derive(Debug)]
pub struct TransactionQueue {
    commands: Vec<Command<Owned>>,
    queued_bytes: usize,
    limits: TransactionQueueLimits,
    poisoned: bool,
}

impl Session {
    pub fn new(client_id: u64, transaction_queue_limits: TransactionQueueLimits) -> Self {
        Self {
            client_id,
            transaction_queue_limits,
            transaction: None,
        }
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn transaction(&mut self) -> Option<&mut TransactionQueue> {
        self.transaction.as_mut()
    }

    pub fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        if self.transaction.is_some() {
            return Err(TransactionError::Nested);
        }
        self.transaction = Some(TransactionQueue {
            commands: Vec::new(),
            queued_bytes: 0,
            limits: self.transaction_queue_limits,
            poisoned: false,
        });
        Ok(())
    }

    pub fn commit_transaction(&mut self) -> Result<Vec<Command<Owned>>, TransactionError> {
        match self.transaction.take() {
            None => Err(TransactionError::NotInTransaction { command: "EXEC" }),
            Some(TransactionQueue { poisoned: true, .. }) => Err(TransactionError::Aborted),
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
    /// 超限时毒化整个事务：截断执行比整体拒绝危险得多。
    pub fn push(&mut self, command: Command<Borrowed<'_>>) -> Result<(), TransactionError> {
        let size = command.payload_len();
        if self.commands.len() >= self.limits.commands
            || self.queued_bytes + size > self.limits.bytes
        {
            self.poison();
            return Err(TransactionError::QueueFull);
        }

        self.commands.push(command.into_owned());
        self.queued_bytes += size;
        Ok(())
    }

    /// 排队期间有命令被拒时，`EXEC` 必须整体拒绝（Redis 语义）。
    pub fn poison(&mut self) {
        self.poisoned = true;
    }
}

#[cfg(test)]
mod tests {
    use super::{Session, TransactionError, TransactionQueueLimits};
    use crate::redis::command::Command;

    #[test]
    fn the_byte_limit_also_poisons() {
        let mut session = Session::new(
            1,
            TransactionQueueLimits {
                bytes: 8,
                ..TransactionQueueLimits::default()
            },
        );
        session.begin_transaction().unwrap();
        assert_eq!(
            session.transaction().unwrap().push(Command::Set {
                key: b"key",
                value: b"a-long-enough-value",
            }),
            Err(TransactionError::QueueFull)
        );
    }
}
