use crate::runtime::cores::CoreId;

/// 待定单元的地址：单元的协调者与协调者表里的槽位。槽位会复用，代数随每次占用递增。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Hash))]
pub(in crate::engine) struct UnitAddress {
    coordinator: CoreId,
    slot: u32,
    generation: u32,
}

impl UnitAddress {
    pub(super) fn new(coordinator: CoreId, slot: u32, generation: u32) -> Self {
        Self {
            coordinator,
            slot,
            generation,
        }
    }

    pub(super) fn coordinator(self) -> CoreId {
        self.coordinator
    }

    pub(super) fn slot(self) -> u32 {
        self.slot
    }

    pub(super) fn generation(self) -> u32 {
        self.generation
    }

    #[cfg(test)]
    pub(in crate::engine) fn tag(self) -> UnitTag {
        UnitTag(self)
    }
}

/// 单元在协调者上的地址，测试只拿它比较身份。
#[cfg(test)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UnitTag(UnitAddress);
