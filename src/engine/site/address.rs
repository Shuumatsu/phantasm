use crate::runtime::cores::CoreId;

/// 待定单元的地址：单元的协调者与协调者表里的槽位。槽位会复用，代数随每次占用递增。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::engine) struct UnitAddress {
    core: CoreId,
    slot: u32,
    generation: u32,
}

impl UnitAddress {
    pub(super) fn new(core: CoreId, slot: u32, generation: u32) -> Self {
        Self {
            core,
            slot,
            generation,
        }
    }

    /// 单元的协调者，也就是待定单元所在的核。
    pub(super) fn coordinator(self) -> CoreId {
        self.core
    }

    pub(super) fn slot(self) -> u32 {
        self.slot
    }

    pub(super) fn generation(self) -> u32 {
        self.generation
    }
}
