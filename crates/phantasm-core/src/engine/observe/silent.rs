use bytes::Bytes;
use phantasm_cores::CoreId;

use crate::engine::vocabulary::unit_address::UnitAddress;
use crate::vll::SortKey;

/// 本核的观察者。
pub(in crate::engine) struct Observer;

impl Observer {
    #[inline(always)]
    pub(in crate::engine) fn new(_: CoreId) -> Self {
        Self
    }

    #[inline(always)]
    pub(in crate::engine) fn executed(&self, _: Option<UnitAddress>) {}

    #[inline(always)]
    pub(in crate::engine) fn granted(&self, _: UnitAddress, _: SortKey) {}

    #[inline(always)]
    pub(in crate::engine) fn departed(&self, _: UnitAddress, _: SortKey) {}

    #[inline(always)]
    pub(in crate::engine) fn popped(&self, _: Option<UnitAddress>) {}

    #[inline(always)]
    pub(in crate::engine) fn enqueued(&self, _: UnitAddress) {}

    #[inline(always)]
    pub(in crate::engine) fn handed_off(&self, _: UnitAddress, _: &Bytes) {}

    #[inline(always)]
    pub(in crate::engine) fn cancelled(&self, _: UnitAddress) {}

    #[inline(always)]
    pub(in crate::engine) fn cancel_missed(&self, _: UnitAddress) {}

    #[inline(always)]
    pub(in crate::engine) fn pending(&self, _: UnitAddress) {}
}
