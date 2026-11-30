//! VLL（very lightweight locking，超轻量锁）准入：一个 shard 上在途的登记按排序键排成队列，
//! 冲突按桶计数判定。
//!
//! # 结构
//!
//! - 访问集：键哈希经乘法移位落进桶，每桶一个访问下标（[`AccessIndices`]）。
//! - 占用：每个访问下标一个计数，即论文的 C_S 与 C_X；扫描另用一组临时标记，即 D_S 与 D_X。
//! - 队列：在途的登记存在槽位表里，按排序键升序串成一条链表，以登记编号（[`RegistrationId`]）
//!   标识。
//!
//! # 不变量
//!
//! 不变量 I：已授予的登记与排序键更小的在途登记都不冲突。授予只发生在三处，每处都维持它：
//!
//! - [`Vll::admit`] 授予与前缀都不冲突的新登记；后缀里有与它冲突的已授予登记时拒绝它。
//! - [`Vll::depart`] 授予排队的新队首。
//! - `Vll::sweep` 授予与扫描过的整个前缀都不冲突的登记。
//!
//! 由此，已授予的登记两两不冲突；队首总是已授予：插入队首的登记前缀为空，其余登记经离开成为
//! 队首。
//!
//! # 边界
//!
//! VLL 只认识键哈希、排序键与不透明的载荷，不感知存储与执行。排序键由调用方分配，在途的登记
//! 之间互不相同。

mod access;
mod occupancy;
#[cfg(test)]
mod tests;

use crate::slots::{Linked, List, Slots, Ticket};
use access::Buckets;
pub use access::{AccessIndices, MAX_BUCKET_BITS, Mode};
use occupancy::{Occupancy, Scratch};

/// 排序键：登记在队列里的次序。由调用方分配，在途的登记之间互不相同。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SortKey(u64);

impl SortKey {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub(crate) const fn get(self) -> u64 {
        self.0
    }
}

/// 登记编号，只对发出它的 VLL 有意义。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistrationId(Ticket);

/// 登记已经插入队列。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admitted {
    pub id: RegistrationId,
    /// 随准入获得授予；否则排队，授予日后由 [`Vll::depart`] 或 [`Vll::sweep`] 报告。
    pub(crate) granted: bool,
}

/// 后缀里有与之冲突的已授予登记：VLL 不变，载荷交还。
#[derive(Debug)]
pub struct Rejected<P> {
    pub(crate) payload: P,
    /// 与之冲突的已授予登记中最大的排序键。
    pub(crate) conflict: SortKey,
}

/// 离开的登记交还排序键、载荷与访问集：以新的排序键重新准入时不必重新计算访问集。
#[must_use = "新队首的授予只随这次离开交回一次"]
#[derive(Debug)]
pub struct Departed<P> {
    pub(crate) key: SortKey,
    pub(crate) payload: P,
    pub(crate) access: AccessIndices,
    /// 由排队转为授予的新队首。
    pub granted: Option<RegistrationId>,
}

/// 编号不指向在途的登记：登记已经离开，或者编号从未发出。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("登记编号不指向在途的登记")]
pub struct NotOutstanding;

/// 一个 [`Vll`] 的瞬时状态与累计计数快照。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct VllSnapshot {
    /// 当前在途登记总数（含已授予与排队中）。
    pub in_flight: usize,
    /// 当前排队等待授予的登记数。
    pub queued: usize,
    /// `admit` 当场授予的累计次数。
    pub admitted_granted: u64,
    /// `admit` 进入排队的累计次数。
    pub admitted_queued: u64,
    /// `admit` 因后缀已授予冲突而拒绝的累计次数。
    pub rejected: u64,
    /// `sweep` 调用累计次数。
    pub sweeps: u64,
    /// `sweep` 累计扫描过的登记数。
    pub sweep_scanned: u64,
    /// `sweep` 提前授予排队登记的累计个数。
    pub sweep_granted: u64,
    /// `sweep` 因触及预算上限而截断、且身后仍有排队登记的累计次数。
    pub sweep_budget_exhausted: u64,
    /// 单次 `sweep` 扫描登记数的历史峰值。
    pub sweep_max_scanned: u64,
}

#[derive(Default, Clone, Copy)]
struct VllCounters {
    admitted_granted: u64,
    admitted_queued: u64,
    rejected: u64,
    sweeps: u64,
    sweep_scanned: u64,
    sweep_granted: u64,
    sweep_budget_exhausted: u64,
    sweep_max_scanned: u64,
}

/// 一个 shard 的 VLL。载荷对 VLL 不透明，登记离开时交还。
pub struct Vll<P> {
    buckets: Buckets,
    registrations: Slots<Linked<Registration<P>>>,
    /// 队列：在途的登记按排序键升序串起。
    order: List,
    occupancy: Occupancy,
    scratch: Scratch,
    /// 排队的登记数：离开据此置位待扫描标记，扫描据此提前结束，都不必遍历队列。
    queued: usize,
    /// 见 [`Self::needs_sweep`]。
    departed_since_sweep: bool,
    counters: VllCounters,
}

struct Registration<P> {
    key: SortKey,
    access: AccessIndices,
    phase: Phase,
    payload: P,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Queued,
    Granted,
}

/// 排队的登记转为授予。不取 `&mut Vll`：调用方正借着队列里的这个登记。
fn grant<P>(registration: &mut Registration<P>, queued: &mut usize) {
    debug_assert_eq!(registration.phase, Phase::Queued);
    registration.phase = Phase::Granted;
    *queued -= 1;
}

impl<P> Vll<P> {
    /// 桶数为 `2^bucket_bits`，`bucket_bits` 至多为 [`MAX_BUCKET_BITS`]。桶数由调用方权衡：桶少时
    /// 不同的键常常落进同一个桶，准入因假冲突更保守，登记更常排队或遭到拒绝；桶多时计数与扫描的
    /// 临时标记占更多内存。
    pub fn new(bucket_bits: u32) -> Self {
        let buckets = Buckets::new(bucket_bits);
        Self {
            buckets,
            registrations: Slots::new(),
            order: List::default(),
            occupancy: Occupancy::new(buckets.index_count()),
            scratch: Scratch::new(buckets.index_count()),
            queued: 0,
            departed_since_sweep: false,
            counters: VllCounters::default(),
        }
    }

    /// 当前瞬时队列深度与累计裁决、扫描计数。
    pub fn snapshot(&self) -> VllSnapshot {
        VllSnapshot {
            in_flight: self.registrations.len(),
            queued: self.queued,
            admitted_granted: self.counters.admitted_granted,
            admitted_queued: self.counters.admitted_queued,
            rejected: self.counters.rejected,
            sweeps: self.counters.sweeps,
            sweep_scanned: self.counters.sweep_scanned,
            sweep_granted: self.counters.sweep_granted,
            sweep_budget_exhausted: self.counters.sweep_budget_exhausted,
            sweep_max_scanned: self.counters.sweep_max_scanned,
        }
    }

    /// 一次登记的访问集。`accesses` 是调用方算出的键哈希与访问模式，同一个键可以出现多次。
    pub fn access(&self, accesses: impl IntoIterator<Item = (u64, Mode)>) -> AccessIndices {
        AccessIndices::from_indices(
            accesses
                .into_iter()
                .map(|(hash, mode)| self.buckets.index(hash, mode)),
        )
    }

    /// 以 `access` 追加到队尾时能否随即获得授予，即与在途的登记都不冲突。排队的登记也算在内：
    /// 读者因此不会让排队的写者饿死。
    pub fn grants_at_tail(&self, access: &AccessIndices) -> bool {
        !self.occupancy.conflicts(access)
    }

    /// 按排序键插入登记，到达次序可以与排序键次序不同。排序键更小的在途登记是它的前缀，更大的
    /// 是后缀：后缀里有与它冲突的已授予登记时拒绝；否则插入，前缀里没有与它冲突的登记时随即
    /// 授予，有则排队。
    pub fn admit(
        &mut self,
        key: SortKey,
        access: AccessIndices,
        payload: P,
    ) -> Result<Admitted, Rejected<P>> {
        // 从队尾向前越过后缀；与它冲突的已授予登记里，最先遇到的排序键最大。
        let mut successor = None;
        for (ticket, later) in self.order.iter_rev(&self.registrations) {
            if later.key <= key {
                debug_assert_ne!(later.key, key, "在途登记的排序键互不相同");
                break;
            }
            if later.phase == Phase::Granted && later.access.conflicts(&access) {
                self.counters.rejected += 1;
                return Err(Rejected {
                    payload,
                    conflict: later.key,
                });
            }
            successor = Some(ticket);
        }

        let phase = if self.conflicts_before(successor, &access) {
            self.counters.admitted_queued += 1;
            Phase::Queued
        } else {
            self.counters.admitted_granted += 1;
            Phase::Granted
        };
        self.occupancy.occupy(&access);
        self.queued += usize::from(phase == Phase::Queued);
        let registration = Registration {
            key,
            access,
            phase,
            payload,
        };
        let ticket = self
            .order
            .insert_before(&mut self.registrations, successor, registration);
        Ok(Admitted {
            id: RegistrationId(ticket),
            granted: phase == Phase::Granted,
        })
    }

    /// `successor` 之前的登记里有没有与 `access` 冲突的。计数是全体在途登记的占用之和，减去从
    /// `successor` 到队尾的后缀所占，剩下的冲突来自前缀。
    fn conflicts_before(&self, successor: Option<Ticket>, access: &AccessIndices) -> bool {
        access.iter().any(|index| {
            let contention = self.occupancy.contention(index);
            contention > 0
                && contention
                    > self
                        .registrations
                        .iter_from(successor)
                        .filter(|(_, later)| later.access.conflicts_with_index(index))
                        .count()
        })
    }

    /// 登记离开，释放它的占用。排队的新队首随即获得授予：排序键比它小的登记都已离开。离开之后
    /// 仍有排队的登记时置位待扫描标记，否则清除：此后准入的登记已按准入时的状态判定，只有再有
    /// 登记离开才能让它变得可授予。
    pub fn depart(&mut self, id: RegistrationId) -> Result<Departed<P>, NotOutstanding> {
        let Registration {
            key,
            access,
            phase,
            payload,
        } = self
            .order
            .remove(&mut self.registrations, id.0)
            .ok_or(NotOutstanding)?;
        self.occupancy.release(&access);
        if phase == Phase::Queued {
            self.queued -= 1;
        }
        let granted = self.grant_queued_head();
        self.departed_since_sweep = self.queued > 0;
        Ok(Departed {
            key,
            payload,
            access,
            granted,
        })
    }

    fn grant_queued_head(&mut self) -> Option<RegistrationId> {
        let ticket = self.order.head(&self.registrations)?;
        let head = &mut self.registrations.get_mut(ticket).expect("队首在途").value;
        if head.phase == Phase::Granted {
            return None;
        }
        grant(head, &mut self.queued);
        Some(RegistrationId(ticket))
    }

    /// 选择性竞争分析（SCA）：从队首起扫描至多 `budget` 个登记，授予与扫描过的整个前缀都不冲突
    /// 的排队登记，按排序键升序交给 `granted`。临时标记累积每个扫描过的登记，已授予的与仍在排队的
    /// 都算。
    ///
    /// 待扫描标记在扫描之前清除，这里授予的登记随后离开、仍有排队的登记时重新置位。预算截断时
    /// 同样清除：以同样的预算重新扫描没有变化的队列不会授予新的登记；预算之外的登记等下一次
    /// 离开，活性由离开时对队首的授予保证。
    pub(crate) fn sweep(&mut self, budget: usize, granted: &mut impl Extend<RegistrationId>) {
        self.departed_since_sweep = false;
        let mut scanned = 0;
        let mut newly_granted = 0;
        // 最后一个排队的登记之后都已授予，扫描到那里为止。
        let mut queued_ahead = self.queued;
        let mut cursor = self.order.head(&self.registrations);
        while let Some(ticket) = cursor {
            if scanned == budget || queued_ahead == 0 {
                break;
            }
            scanned += 1;
            let registration = &mut self
                .registrations
                .get_mut(ticket)
                .expect("游标指向在途的登记")
                .value;
            let contended = self.scratch.mark(&registration.access);
            if registration.phase == Phase::Queued {
                queued_ahead -= 1;
                if !contended {
                    grant(registration, &mut self.queued);
                    newly_granted += 1;
                    granted.extend([RegistrationId(ticket)]);
                }
            }
            cursor = self.registrations.next(ticket);
        }
        for (_, registration) in self.order.iter(&self.registrations).take(scanned) {
            self.scratch.clear(&registration.access);
        }
        let scanned_count = scanned as u64;
        self.counters.sweeps += 1;
        self.counters.sweep_scanned += scanned_count;
        self.counters.sweep_granted += newly_granted;
        if scanned == budget && queued_ahead > 0 {
            self.counters.sweep_budget_exhausted += 1;
        }
        self.counters.sweep_max_scanned = self.counters.sweep_max_scanned.max(scanned_count);
    }

    /// 待扫描标记：最近一次离开之后仍有排队的登记，并且此后没有扫描过。只有离开会让排队的登记
    /// 变得可授予，其中不是队首的只有扫描能找出；准入从不置位它。
    pub(crate) fn needs_sweep(&self) -> bool {
        self.departed_since_sweep
    }

    /// 在途登记的排序键与载荷。
    pub(crate) fn registration(&self, id: RegistrationId) -> Option<(SortKey, &P)> {
        self.registrations
            .get(id.0)
            .map(|linked| (linked.value.key, &linked.value.payload))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.registrations.is_empty()
    }

    /// 不变量 I 与队首已授予；排序键沿队列严格递增；计数、排队数与临时标记都与队列一致。
    #[cfg(test)]
    pub(crate) fn check_invariant(&self) {
        assert_eq!(
            self.order.check(&self.registrations),
            self.registrations.len(),
            "队列串起全部登记"
        );
        let registrations: Vec<&Registration<P>> = self
            .order
            .iter(&self.registrations)
            .map(|(_, registration)| registration)
            .collect();
        assert!(
            registrations
                .windows(2)
                .all(|pair| pair[0].key < pair[1].key),
            "排序键沿队列严格递增"
        );
        if let Some(head) = registrations.first() {
            assert_eq!(head.phase, Phase::Granted, "队首总是已授予");
        }
        for (position, granted) in registrations
            .iter()
            .enumerate()
            .filter(|(_, registration)| registration.phase == Phase::Granted)
        {
            if let Some(earlier) = registrations[..position]
                .iter()
                .find(|earlier| earlier.access.conflicts(&granted.access))
            {
                panic!(
                    "不变量 I：已授予的登记 {:?} 与排序键更小的在途登记 {:?} 冲突",
                    granted.key, earlier.key
                );
            }
        }
        assert_eq!(
            self.queued,
            registrations
                .iter()
                .filter(|registration| registration.phase == Phase::Queued)
                .count(),
            "排队数与队列一致"
        );
        assert!(
            !self.departed_since_sweep || self.queued > 0,
            "待扫描标记只在仍有排队的登记时置位"
        );
        self.occupancy.check(
            registrations
                .iter()
                .map(|registration| &registration.access),
        );
        assert!(self.scratch.is_clear(), "扫描之外没有临时标记");
    }
}
