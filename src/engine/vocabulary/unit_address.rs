use crate::runtime::cores::CoreId;
use crate::slots::Ticket;

/// 待定单元的地址：单元的协调者与它在协调者表里的票据。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Hash))]
pub(in crate::engine) struct UnitAddress {
    coordinator: CoreId,
    unit: Ticket,
}

impl UnitAddress {
    pub(in crate::engine) fn new(coordinator: CoreId, unit: Ticket) -> Self {
        Self { coordinator, unit }
    }

    pub(in crate::engine) fn coordinator(self) -> CoreId {
        self.coordinator
    }

    pub(in crate::engine) fn unit(self) -> Ticket {
        self.unit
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
