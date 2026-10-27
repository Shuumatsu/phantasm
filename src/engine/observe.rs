//! 观察：站点在状态转移的关键位置调用 [`Observer`]，每个方法对应 `EventKind` 的一个同名变体。
//! 生产构建的观察者不占空间，方法都是空操作；测试构建把事件按执行的次序写进本线程的记录器。

#[cfg(test)]
use std::cell::RefCell;
#[cfg(test)]
use std::mem;

use bytes::Bytes;

use super::vocabulary::unit_address::UnitAddress;
#[cfg(test)]
use super::vocabulary::unit_address::UnitTag;
use crate::runtime::cores::CoreId;
use crate::vll::SortKey;

/// 本核的观察者。
#[cfg(not(test))]
pub(in crate::engine) struct Observer;

/// 本核的观察者：事件记在 `here` 号 shard 上。
#[cfg(test)]
pub(in crate::engine) struct Observer {
    here: CoreId,
}

#[cfg(not(test))]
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

#[cfg(test)]
impl Observer {
    pub(in crate::engine) fn new(here: CoreId) -> Self {
        Self { here }
    }

    pub(in crate::engine) fn executed(&self, unit: Option<UnitAddress>) {
        self.record(unit, EventKind::Executed);
    }

    pub(in crate::engine) fn granted(&self, unit: UnitAddress, key: SortKey) {
        self.record(Some(unit), EventKind::Granted { key });
    }

    pub(in crate::engine) fn departed(&self, unit: UnitAddress, key: SortKey) {
        self.record(Some(unit), EventKind::Departed { key });
    }

    pub(in crate::engine) fn popped(&self, unit: Option<UnitAddress>) {
        self.record(unit, EventKind::Popped);
    }

    pub(in crate::engine) fn enqueued(&self, unit: UnitAddress) {
        self.record(Some(unit), EventKind::Enqueued);
    }

    pub(in crate::engine) fn handed_off(&self, waiter: UnitAddress, element: &Bytes) {
        let element = element.clone();
        self.record(Some(waiter), EventKind::HandedOff { element });
    }

    pub(in crate::engine) fn cancelled(&self, unit: UnitAddress) {
        self.record(Some(unit), EventKind::Cancelled);
    }

    pub(in crate::engine) fn cancel_missed(&self, unit: UnitAddress) {
        self.record(Some(unit), EventKind::CancelMissed);
    }

    pub(in crate::engine) fn pending(&self, unit: UnitAddress) {
        self.record(Some(unit), EventKind::Pending);
    }

    /// 没有装记录器时什么也不做。
    fn record(&self, unit: Option<UnitAddress>, kind: EventKind) {
        EVENTS.with_borrow_mut(|events| {
            if let Some(events) = events {
                events.push(Event {
                    shard: self.here,
                    unit: unit.map(UnitAddress::tag),
                    kind,
                });
            }
        });
    }
}

/// engine 在 `shard` 上执行的一件事。
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Event {
    pub(crate) shard: CoreId,
    /// 事件所属的单元；本核当场执行、没有待定单元的单元为 `None`。
    pub(crate) unit: Option<UnitTag>,
    pub(crate) kind: EventKind,
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) enum EventKind {
    /// 单元在这个 shard 上的部分在事件次序的这个位置执行，即它落在这个 shard 上的全部操作，
    /// 其间不穿插别的事件；这个部分收尾引起的 `HandedOff` 紧随其后。只读的部分在每次授予时
    /// 执行，最后一次的读算数；其余部分恰好执行一次。
    Executed,
    /// 多 shard 单元的部分以排序键 `key` 获得授予。
    Granted { key: SortKey },
    /// 多 shard 单元的部分以排序键 `key` 离开，释放它的锁。
    Departed { key: SortKey },
    /// 阻塞弹出当场弹出了元素，或者键不是列表；没有入队等待者。
    Popped,
    /// 阻塞弹出入队了等待者。
    Enqueued,
    /// 交接把 `element` 交给了这个单元的等待者。
    HandedOff { element: Bytes },
    /// 取消移出了这个单元还在等的等待者。
    Cancelled,
    /// 取消落空：这个单元的等待者已不在队列里。
    CancelMissed,
    /// 协调者为这个单元插入了待定单元，先于这个单元一切带地址的事件。
    Pending,
}

#[cfg(test)]
thread_local! {
    /// 装好的记录器收下的事件：本线程上的 engine 共用，次序就是执行的次序。
    static EVENTS: RefCell<Option<Vec<Event>>> = const { RefCell::new(None) };
}

/// 本线程上的事件记录器：装好时开始记录，析构时卸下。
#[cfg(test)]
pub(crate) struct Recorder(());

#[cfg(test)]
impl Recorder {
    pub(crate) fn install() -> Self {
        let installed = EVENTS.replace(Some(Vec::new()));
        assert!(installed.is_none(), "同一线程上至多装一个记录器");
        Self(())
    }

    /// 取走此前记下的事件，按执行的次序。
    pub(crate) fn take(&self) -> Vec<Event> {
        EVENTS.with_borrow_mut(|events| mem::take(events.as_mut().expect("析构之前记录器一直装着")))
    }
}

#[cfg(test)]
impl Drop for Recorder {
    fn drop(&mut self) {
        EVENTS.take();
    }
}
