//! 一个核上的协议层统计：按命令名记录执行次数，另记请求拒绝与类型错误回复次数。

use std::cell::Cell;

use super::command::CommandName;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProtocolSnapshot {
    pub(crate) commands: [u64; CommandName::COUNT],
    pub(crate) rejected_commands: u64,
    pub(crate) wrongtype_errors: u64,
}

#[derive(Default)]
pub(crate) struct ProtocolStats {
    commands: [Cell<u64>; CommandName::COUNT],
    rejected_commands: Cell<u64>,
    wrongtype_errors: Cell<u64>,
}

impl ProtocolStats {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[inline(always)]
    pub(super) fn record_command(&self, command: CommandName) {
        let slot = &self.commands[command.index()];
        slot.set(slot.get() + 1);
    }

    pub(super) fn record_rejected(&self) {
        self.rejected_commands.set(self.rejected_commands.get() + 1);
    }

    pub(super) fn record_wrongtype(&self) {
        self.wrongtype_errors.set(self.wrongtype_errors.get() + 1);
    }

    pub(crate) fn snapshot(&self) -> ProtocolSnapshot {
        ProtocolSnapshot {
            commands: self.commands.each_ref().map(Cell::get),
            rejected_commands: self.rejected_commands.get(),
            wrongtype_errors: self.wrongtype_errors.get(),
        }
    }
}
