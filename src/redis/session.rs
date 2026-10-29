use super::command::{BorrowedCommand, OwnedCommand};
use super::wire::ErrorReply;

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
pub(in crate::redis) enum TransactionError {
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
    limits: TransactionQueueLimits,
    transaction: Option<Transaction>,
}

/// 打开的事务：排队的命令与它们的字节数。
#[derive(Debug)]
struct Transaction {
    commands: Vec<OwnedCommand>,
    queued_bytes: usize,
    aborted: bool,
}

impl Session {
    pub fn new(client_id: u64, limits: TransactionQueueLimits) -> Self {
        Self {
            client_id,
            limits,
            transaction: None,
        }
    }

    pub(super) fn client_id(&self) -> u64 {
        self.client_id
    }

    pub(super) fn multi(&mut self) -> Result<(), TransactionError> {
        if self.transaction.is_some() {
            return Err(TransactionError::Nested);
        }
        self.transaction = Some(Transaction {
            commands: Vec::new(),
            queued_bytes: 0,
            aborted: false,
        });
        Ok(())
    }

    pub(super) fn exec(&mut self) -> Result<Vec<OwnedCommand>, TransactionError> {
        match self.transaction.take() {
            None => Err(TransactionError::NotInTransaction { command: "EXEC" }),
            Some(Transaction { aborted: true, .. }) => Err(TransactionError::Aborted),
            Some(Transaction { commands, .. }) => Ok(commands),
        }
    }

    pub(super) fn discard(&mut self) -> Result<(), TransactionError> {
        match self.transaction.take() {
            None => Err(TransactionError::NotInTransaction { command: "DISCARD" }),
            Some(_) => Ok(()),
        }
    }

    /// 事务打开时把命令排进去：超限时拒绝这一条。`None` 表示没有打开的事务。
    pub(super) fn enqueue(
        &mut self,
        command: BorrowedCommand<'_>,
    ) -> Option<Result<(), TransactionError>> {
        let transaction = self.transaction.as_mut()?;
        let size = command.payload_len();
        if transaction.commands.len() >= self.limits.commands
            || transaction.queued_bytes + size > self.limits.bytes
        {
            return Some(Err(TransactionError::QueueFull));
        }
        transaction.commands.push(command.into_owned());
        transaction.queued_bytes += size;
        Some(Ok(()))
    }

    /// 排队期间有命令被拒：`EXEC` 整体拒绝（Redis 的 EXECABORT 语义）。没有打开的事务时什么也不做。
    pub(super) fn command_rejected(&mut self) {
        if let Some(transaction) = &mut self.transaction {
            transaction.aborted = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Session, TransactionError, TransactionQueueLimits};
    use crate::redis::command::Command;

    #[test]
    fn a_rejected_command_is_not_queued() {
        let mut session = Session::new(
            1,
            TransactionQueueLimits {
                bytes: 8,
                ..TransactionQueueLimits::default()
            },
        );
        session.multi().unwrap();
        assert_eq!(
            session.enqueue(Command::Set {
                key: b"key",
                value: b"a-long-enough-value",
            }),
            Some(Err(TransactionError::QueueFull))
        );
        assert_eq!(session.exec(), Ok(Vec::new()), "超限的命令不排进事务");
    }
}
