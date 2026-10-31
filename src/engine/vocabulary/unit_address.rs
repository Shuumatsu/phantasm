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

    /// 测试不经协调者、直接交给参与者的地址：协调者为 `coordinator`，票据取槽位 0、代数
    /// `u32::MAX`。一张表第 2^32 次插入才发出这个代数，测试里的表发不出这样的票据。
    #[cfg(test)]
    pub(in crate::engine) fn fabricated(coordinator: CoreId) -> Self {
        let unit = Ticket::from_bits(u64::from(u32::MAX) << 32).expect("槽位 0 是票据");
        Self::new(coordinator, unit)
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
