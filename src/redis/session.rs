//! 一条连接的会话：客户端编号与事务状态。`MULTI` 之后的命令按排队上限排进事务，`EXEC` 时整体
//! 交出。

use super::command::{BorrowedCommand, OwnedCommand};
use super::wire::ErrorReply;

/// 一个事务排队的上限：排进来会超出任一上限的命令被拒，`EXEC` 随之整体拒绝。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionQueueLimits {
    pub commands: usize,
    /// 排队的命令持有的字节数合计。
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
pub(super) struct Session {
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

/// 命令交给会话之后的去向。
#[derive(Debug, PartialEq, Eq)]
#[must_use = "没有排进事务的命令由调用方执行"]
pub(super) enum Enqueued {
    /// 没有打开的事务：命令不排队，由调用方执行。
    NoTransaction,
    /// 排进了打开的事务，`EXEC` 时执行。
    Queued,
    /// 打开的事务已到排队上限：拒绝这一条，不排进事务。
    Rejected(TransactionError),
}

impl Session {
    pub(super) fn new(client_id: u64, limits: TransactionQueueLimits) -> Self {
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

    /// 事务打开时把命令排进去，超限时拒绝这一条。
    pub(super) fn enqueue(&mut self, command: BorrowedCommand<'_>) -> Enqueued {
        let Some(transaction) = &mut self.transaction else {
            return Enqueued::NoTransaction;
        };
        let size = command.payload_len();
        if transaction.commands.len() >= self.limits.commands
            || transaction.queued_bytes + size > self.limits.bytes
        {
            return Enqueued::Rejected(TransactionError::QueueFull);
        }
        transaction.commands.push(command.into_owned());
        transaction.queued_bytes += size;
        Enqueued::Queued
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
    use super::{Enqueued, Session, TransactionError, TransactionQueueLimits};
    use crate::redis::command::Command;

    #[test]
    fn only_an_open_transaction_queues_commands() {
        let mut session = Session::new(1, TransactionQueueLimits::default());
        let ping = Command::Ping { message: None };
        assert_eq!(session.enqueue(ping), Enqueued::NoTransaction);

        session.multi().unwrap();
        assert_eq!(session.enqueue(ping), Enqueued::Queued);
        assert_eq!(session.exec(), Ok(vec![ping.into_owned()]));
        assert_eq!(
            session.enqueue(ping),
            Enqueued::NoTransaction,
            "EXEC 关闭了事务"
        );
    }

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
            Enqueued::Rejected(TransactionError::QueueFull)
        );
        assert_eq!(session.exec(), Ok(Vec::new()), "超限的命令不排进事务");
    }
}
