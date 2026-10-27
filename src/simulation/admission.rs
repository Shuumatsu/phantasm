//! 准入的检查，只凭 engine 记下的事件与单元在各 shard 上的访问，不读 engine 的结果。访问按键
//! 判定：VLL 按桶判定，同一个桶里的不同键只让 engine 更保守。
//!
//! - 锁：多 shard 单元的部分从获得授予到离开，持有它在这个 shard 上的访问。执行、阻塞弹出的
//!   弹出与入队、交接都不与别的单元持有的锁冲突，不同单元持有的锁也互不冲突。
//! - 两阶段加锁：最后一轮的各部分都获得授予之后，才有部分离开或含写的部分执行；含写的部分恰好
//!   执行一次，只在最后一轮。
//! - 可串行化：生效的访问的优先图无环。

use std::collections::{BTreeMap, HashMap};

use super::{Key, UnitId, show};
use crate::vll::SortKey;

/// 访问模式：`Get` 读，其余操作与阻塞弹出写。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Mode {
    Read,
    Write,
}

/// 一个部分、阻塞弹出或交接在一个 shard 上的访问：每个键一个模式，同一个键既读又写时取写。
pub(super) type Accesses = BTreeMap<Key, Mode>;

/// `accesses` 与 `other` 冲突的一个键：两者都访问它，至少一方写。
fn conflict<'a>(accesses: &'a Accesses, other: &Accesses) -> Option<&'a Key> {
    accesses
        .iter()
        .find(|&(key, &mode)| {
            other
                .get(key)
                .is_some_and(|&theirs| mode.max(theirs) == Mode::Write)
        })
        .map(|(key, _)| key)
}

/// 按事件次序记下并检查的准入：各 shard 上持有的锁与生效的访问，各单元的访问与多 shard 单元
/// 各部分的事件。
pub(super) struct AdmissionChecker {
    shards: Vec<ShardLog>,
    units: Vec<UnitLog>,
    /// 已记下的事件数：事件的序号按各 shard 合起来的执行次序递增。
    events: usize,
}

#[derive(Default)]
struct ShardLog {
    /// 部分从 `Granted` 持有到 `Departed`：授予的排序键与部分在这个 shard 上的访问。
    locks: BTreeMap<UnitId, Lock>,
    /// 生效的访问，按这个 shard 上的执行次序；每个单元至多一个。
    committed: Vec<(UnitId, Accesses)>,
}

struct Lock {
    key: SortKey,
    accesses: Accesses,
}

struct UnitLog {
    /// 单元发出的命令，用于断言消息。
    description: String,
    /// 单元在各 shard 上的访问。
    accesses: BTreeMap<usize, Accesses>,
    /// 多 shard 单元各部分的事件，按 shard；其余单元为空。
    parts: BTreeMap<usize, PartTrace>,
}

/// 多 shard 单元的一个部分在它的 shard 上的事件，各带事件序号：以排序键获得授予、以排序键离开
/// 与执行。
#[derive(Default)]
struct PartTrace {
    granted: Vec<(SortKey, usize)>,
    departed: Vec<(SortKey, usize)>,
    executed: Vec<usize>,
}

impl PartTrace {
    /// 以排序键 `key` 获得授予的序号：每个排序键至多一次。
    #[track_caller]
    fn granted_at(&self, key: SortKey) -> Option<usize> {
        at_most_once(&self.granted, key, "授予")
    }

    /// 以排序键 `key` 离开的序号：每个排序键至多一次。
    #[track_caller]
    fn departed_at(&self, key: SortKey) -> Option<usize> {
        at_most_once(&self.departed, key, "离开")
    }
}

#[track_caller]
fn at_most_once(events: &[(SortKey, usize)], key: SortKey, what: &str) -> Option<usize> {
    let mut sequences = events
        .iter()
        .filter(|&&(at, _)| at == key)
        .map(|&(_, sequence)| sequence);
    let first = sequences.next();
    assert!(
        sequences.next().is_none(),
        "部分以同一个排序键 {key:?} 至多{what}一次"
    );
    first
}

/// 生效的访问的优先图里的一条边：`earlier` 在 `shard` 上先于 `later` 访问 `key`，至少一方写。
struct Precedes {
    earlier: UnitId,
    later: UnitId,
    shard: usize,
    key: Key,
}

const PARTS_ONLY: &str = "只有多 shard 单元的部分在它的 shard 上获得授予与离开";

impl AdmissionChecker {
    pub(super) fn new(shards: usize) -> Self {
        Self {
            shards: (0..shards).map(|_| ShardLog::default()).collect(),
            units: Vec::new(),
            events: 0,
        }
    }

    /// 记下按提交次序编号的单元：它发出的命令与它在各 shard 上的访问。访问跨多个 shard 的单元
    /// 按部分记下授予、离开与执行。
    pub(super) fn submit(
        &mut self,
        unit: UnitId,
        description: String,
        accesses: BTreeMap<usize, Accesses>,
    ) {
        assert_eq!(unit, self.units.len(), "单元按提交次序编号");
        let parts = if accesses.len() > 1 {
            accesses
                .keys()
                .map(|&shard| (shard, PartTrace::default()))
                .collect()
        } else {
            BTreeMap::new()
        };
        self.units.push(UnitLog {
            description,
            accesses,
            parts,
        });
    }

    /// 单元在 `shard` 上的部分执行：不与别的单元持有的锁冲突，执行在这里生效，只读的部分取代
    /// 此前的执行。
    pub(super) fn executed(&mut self, shard: usize, unit: UnitId) {
        let sequence = self.next_event();
        let accesses = self.accesses(shard, unit);
        assert!(
            !accesses.is_empty() || self.units[unit].accesses.is_empty(),
            "单元 {unit} 的部分在键所属的 shard 上执行"
        );
        self.check_unlocked(shard, unit, &accesses, "执行");
        self.commit(shard, unit, accesses);
        if let Some(part) = self.units[unit].parts.get_mut(&shard) {
            part.executed.push(sequence);
        }
    }

    /// 部分以 `key` 获得授予：此后持有它在 `shard` 上的访问，直到离开。不同单元持有的锁互不
    /// 冲突。
    pub(super) fn granted(&mut self, shard: usize, unit: UnitId, key: SortKey) {
        let sequence = self.next_event();
        let part = self.units[unit].parts.get_mut(&shard).expect(PARTS_ONLY);
        part.granted.push((key, sequence));
        let accesses = self.accesses(shard, unit);
        self.check_unlocked(shard, unit, &accesses, "锁");
        let held = self.shards[shard]
            .locks
            .insert(unit, Lock { key, accesses });
        assert!(held.is_none(), "部分在它的 shard 上至多持有一个登记的锁");
    }

    /// 部分以 `key` 离开：获得过授予时释放它的锁；还在排队的登记离开时没有锁可释放。
    pub(super) fn departed(&mut self, shard: usize, unit: UnitId, key: SortKey) {
        let sequence = self.next_event();
        let part = self.units[unit].parts.get_mut(&shard).expect(PARTS_ONLY);
        part.departed.push((key, sequence));
        if let Some(lock) = self.shards[shard].locks.remove(&unit) {
            assert_eq!(lock.key, key, "离开的登记就是持有锁的登记");
        }
    }

    /// 阻塞弹出当场弹出：不与别的单元持有的锁冲突，弹出在这里生效。
    pub(super) fn popped(&mut self, shard: usize, unit: UnitId) {
        self.next_event();
        let accesses = self.blocking_pop(shard, unit);
        self.check_unlocked(shard, unit, &accesses, "弹出");
        self.commit(shard, unit, accesses);
    }

    /// 阻塞弹出入队等待者：不与别的单元持有的锁冲突。入队不是生效的访问，等待者的弹出在交接时
    /// 生效。
    pub(super) fn enqueued(&mut self, shard: usize, unit: UnitId) {
        self.next_event();
        let accesses = self.blocking_pop(shard, unit);
        self.check_unlocked(shard, unit, &accesses, "入队");
    }

    /// 交接是 `creator` 的部分执行的一部分，不与别的单元持有的锁冲突；等待者 `waiter` 的弹出
    /// 紧随其后，在这里生效。
    pub(super) fn handed_off(&mut self, shard: usize, creator: UnitId, waiter: UnitId) {
        self.next_event();
        let accesses = self.blocking_pop(shard, waiter);
        self.check_unlocked(shard, creator, &accesses, "交接");
        self.commit(shard, waiter, accesses);
    }

    /// 结束时没有持有的锁，多 shard 单元两阶段加锁，生效的访问的优先图无环。
    pub(super) fn check(&self) {
        assert!(
            self.shards.iter().all(|shard| shard.locks.is_empty()),
            "结束时没有持有的锁"
        );
        self.check_two_phase_locking();
        self.check_serializability();
    }

    fn next_event(&mut self) -> usize {
        self.events += 1;
        self.events
    }

    /// 单元在 `shard` 上的访问。
    fn accesses(&self, shard: usize, unit: UnitId) -> Accesses {
        self.units[unit]
            .accesses
            .get(&shard)
            .cloned()
            .unwrap_or_default()
    }

    /// 阻塞弹出在 `shard` 上的访问：写它的键。
    fn blocking_pop(&self, shard: usize, unit: UnitId) -> Accesses {
        let accesses = self.accesses(shard, unit);
        assert!(
            !accesses.is_empty(),
            "单元 {unit} 的阻塞弹出在键所属的 shard 上执行"
        );
        accesses
    }

    /// 单元在 `shard` 上的部分含写。
    fn writes(&self, shard: usize, unit: UnitId) -> bool {
        self.accesses(shard, unit)
            .values()
            .any(|&mode| mode == Mode::Write)
    }

    /// `shard` 上单元 `unit` 的访问不与别的单元持有的锁冲突；`what` 说明这次访问。
    #[track_caller]
    fn check_unlocked(&self, shard: usize, unit: UnitId, accesses: &Accesses, what: &str) {
        for (&holder, lock) in &self.shards[shard].locks {
            if holder != unit
                && let Some(key) = conflict(accesses, &lock.accesses)
            {
                panic!(
                    "shard {shard} 上单元 {unit} [{}] 的{what}不与别的单元持有的锁冲突：键 {} 由单元 \
                     {holder} [{}] 以排序键 {:?} 持有",
                    self.units[unit].description,
                    show(key),
                    self.units[holder].description,
                    lock.key
                );
            }
        }
    }

    /// 单元的访问在这里生效：它在这个 shard 上此前生效的访问作废，只有只读的部分会再次执行。
    fn commit(&mut self, shard: usize, unit: UnitId, accesses: Accesses) {
        let committed = &mut self.shards[shard].committed;
        committed.retain(|&(earlier, _)| earlier != unit);
        committed.push((unit, accesses));
    }

    /// 多 shard 单元两阶段加锁。最后一轮的排序键 K 是单元最后一次授予的排序键：每个部分以 K
    /// 恰好获得一次授予、恰好离开一次，各部分以 K 获得授予之后才有部分以 K 离开。含写的部分恰好
    /// 执行一次，在越过锁点之后、离开之前；只读的部分最后一次执行在它以 K 获得授予与离开之间，
    /// 它的读才算数。
    fn check_two_phase_locking(&self) {
        for (unit, log) in self.units.iter().enumerate() {
            let Some(&(key, _)) = log
                .parts
                .values()
                .flat_map(|part| &part.granted)
                .max_by_key(|&&(_, sequence)| sequence)
            else {
                assert!(
                    log.parts.is_empty(),
                    "多 shard 单元 {unit} 的各部分都获得过授予"
                );
                continue;
            };
            let granted = |shard: usize, part: &PartTrace| {
                part.granted_at(key).unwrap_or_else(|| {
                    panic!(
                        "单元 {unit} 在 shard {shard} 上的部分以最后一轮的排序键 {key:?} 获得授予"
                    )
                })
            };
            let lock_point = log
                .parts
                .iter()
                .map(|(&shard, part)| granted(shard, part))
                .max()
                .expect("多 shard 单元有多个部分");
            for (&shard, part) in &log.parts {
                let departed = part.departed_at(key).unwrap_or_else(|| {
                    panic!("单元 {unit} 在 shard {shard} 上的部分以最后一轮的排序键 {key:?} 离开")
                });
                if self.writes(shard, unit) {
                    let &[executed] = part.executed.as_slice() else {
                        panic!("单元 {unit} 在 shard {shard} 上含写的部分恰好执行一次")
                    };
                    assert!(
                        lock_point < executed,
                        "单元 {unit} 在 shard {shard} 上含写的部分在锁点之后执行"
                    );
                    assert!(
                        executed < departed,
                        "单元 {unit} 在 shard {shard} 上含写的部分在离开之前执行"
                    );
                } else {
                    let &last = part.executed.last().expect("只读的部分获得授予时执行");
                    assert!(
                        granted(shard, part) < last && last < departed,
                        "单元 {unit} 在 shard {shard} 上只读的部分最后一次执行在最后一轮的授予与离开之间"
                    );
                }
                assert!(
                    lock_point < departed,
                    "两阶段加锁：单元 {unit} 在 shard {shard} 上的部分以排序键 {key:?} 离开时，\
                     各部分都已以它获得授予"
                );
            }
        }
    }

    /// 生效的访问的优先图：边按起点单元排列。生效的访问是单 shard 单元的执行、只读部分的最后
    /// 一次执行、含写部分的执行，以及阻塞弹出当场的弹出或交给它元素的交接；交接是引起它的部分
    /// 执行的一部分，等待者的弹出紧随其后。取消了的阻塞弹出没有访问。
    fn precedence_graph(&self) -> Vec<Vec<Precedes>> {
        let mut successors: Vec<Vec<Precedes>> =
            (0..self.units.len()).map(|_| Vec::new()).collect();
        for (shard, log) in self.shards.iter().enumerate() {
            for edge in precedences(shard, &log.committed) {
                successors[edge.earlier].push(edge);
            }
        }
        successors
    }

    /// 生效的访问的优先图无环，即单元可串行化。
    fn check_serializability(&self) {
        if let Some(cycle) = cycle(&self.precedence_graph()) {
            let path: Vec<String> = cycle
                .iter()
                .map(|edge| {
                    format!(
                        "单元 {} [{}] 在 shard {} 上经键 {} 先于单元 {}",
                        edge.earlier,
                        self.units[edge.earlier].description,
                        edge.shard,
                        show(&edge.key),
                        edge.later
                    )
                })
                .collect();
            panic!(
                "生效的访问的优先图无环，即单元可串行化；图里的环：{}",
                path.join("；")
            );
        }
    }
}

/// `shard` 上生效的访问 `committed` 之间的边。每个键上，读接在最近的写者之后，写接在最近的写者
/// 与此后的读者之后：先于新访问的其余冲突访问都已由这些边连通，所以可达关系与两两连边相同。
fn precedences(shard: usize, committed: &[(UnitId, Accesses)]) -> Vec<Precedes> {
    let mut edges = Vec::new();
    // 每个键上最近的写者与此后的读者。
    let mut accessed: HashMap<&Key, (Option<UnitId>, Vec<UnitId>)> = HashMap::new();
    for (unit, accesses) in committed {
        for (key, &mode) in accesses {
            let (writer, readers) = accessed.entry(key).or_default();
            let earlier: Vec<UnitId> = match mode {
                Mode::Read => writer.iter().copied().collect(),
                Mode::Write => writer.iter().chain(readers.iter()).copied().collect(),
            };
            for earlier in earlier.into_iter().filter(|earlier| earlier != unit) {
                edges.push(Precedes {
                    earlier,
                    later: *unit,
                    shard,
                    key: key.clone(),
                });
            }
            match mode {
                Mode::Read => readers.push(*unit),
                Mode::Write => {
                    *writer = Some(*unit);
                    readers.clear();
                }
            }
        }
    }
    edges
}

/// 深度优先找出图里的一个环，按边的次序交回；无环时返回 `None`。
fn cycle(successors: &[Vec<Precedes>]) -> Option<Vec<&Precedes>> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Visit {
        New,
        OnPath,
        Done,
    }
    let mut visits = vec![Visit::New; successors.len()];
    for root in 0..successors.len() {
        if visits[root] != Visit::New {
            continue;
        }
        visits[root] = Visit::OnPath;
        // 从根走到栈顶的边；栈里每个节点带着下一条要走的边。
        let mut path: Vec<&Precedes> = Vec::new();
        let mut stack = vec![(root, 0)];
        while let Some((node, next)) = stack.last_mut() {
            let Some(edge) = successors[*node].get(*next) else {
                visits[*node] = Visit::Done;
                stack.pop();
                path.pop();
                continue;
            };
            *next += 1;
            match visits[edge.later] {
                Visit::New => {
                    visits[edge.later] = Visit::OnPath;
                    stack.push((edge.later, 0));
                    path.push(edge);
                }
                Visit::OnPath => {
                    let start = path
                        .iter()
                        .position(|taken| taken.earlier == edge.later)
                        .unwrap_or(path.len());
                    let mut cycle = path.split_off(start);
                    cycle.push(edge);
                    return Some(cycle);
                }
                Visit::Done => {}
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::{Accesses, AdmissionChecker, Mode, conflict, cycle, precedences};
    use crate::vll::SortKey;

    const KEY: SortKey = SortKey::new(1);

    /// `shard` 上读 `key`。
    fn read(shard: usize, key: &str) -> (usize, Vec<u8>, Mode) {
        (shard, key.as_bytes().to_vec(), Mode::Read)
    }

    /// `shard` 上写 `key`。
    fn write(shard: usize, key: &str) -> (usize, Vec<u8>, Mode) {
        (shard, key.as_bytes().to_vec(), Mode::Write)
    }

    /// 一个 shard 上的访问。
    fn accesses(accesses: &[(&str, Mode)]) -> Accesses {
        accesses
            .iter()
            .map(|&(key, mode)| (key.as_bytes().to_vec(), mode))
            .collect()
    }

    /// `shards` 个 shard 的准入，依次提交 `units`：每个单元在各 shard 上的访问。
    fn admission(shards: usize, units: &[&[(usize, Vec<u8>, Mode)]]) -> AdmissionChecker {
        let mut admission = AdmissionChecker::new(shards);
        for (unit, accessed) in units.iter().enumerate() {
            let mut by_shard: BTreeMap<usize, Accesses> = BTreeMap::new();
            for (shard, key, mode) in accessed.iter().cloned() {
                by_shard.entry(shard).or_default().insert(key, mode);
            }
            admission.submit(unit, format!("unit {unit}"), by_shard);
        }
        admission
    }

    /// 优先图里一个环上的单元；无环时为 `None`。
    fn units_on_cycle(admission: &AdmissionChecker) -> Option<BTreeSet<usize>> {
        let graph = admission.precedence_graph();
        cycle(&graph).map(|edges| edges.iter().map(|edge| edge.earlier).collect())
    }

    #[test]
    fn a_torn_cross_shard_read_closes_a_cycle() {
        // 单元 0 在两个 shard 上各写一个键，单元 1 读这两个键：shard 0 上读在写之前，shard 1 上
        // 读在写之后。
        let mut admission = admission(
            2,
            &[
                &[write(0, "x"), write(1, "y")],
                &[read(0, "x"), read(1, "y")],
            ],
        );
        admission.executed(0, 1);
        admission.executed(0, 0);
        admission.executed(1, 0);
        admission.executed(1, 1);
        assert_eq!(units_on_cycle(&admission), Some(BTreeSet::from([0, 1])));
    }

    #[test]
    fn write_orders_inverted_across_shards_close_a_cycle() {
        let mut admission = admission(
            2,
            &[
                &[write(0, "x"), write(1, "y")],
                &[write(0, "x"), write(1, "y")],
            ],
        );
        admission.executed(0, 0);
        admission.executed(0, 1);
        admission.executed(1, 1);
        admission.executed(1, 0);
        assert_eq!(units_on_cycle(&admission), Some(BTreeSet::from([0, 1])));
    }

    #[test]
    fn a_cycle_through_three_shards_names_every_unit_on_it() {
        // 0 → 1 经 shard 0 的 x，1 → 2 经 shard 1 的 y，2 → 0 经 shard 2 的 z。
        let mut admission = admission(
            3,
            &[
                &[write(0, "x"), read(2, "z")],
                &[read(0, "x"), write(1, "y")],
                &[read(1, "y"), write(2, "z")],
            ],
        );
        admission.executed(0, 0);
        admission.executed(0, 1);
        admission.executed(1, 1);
        admission.executed(1, 2);
        admission.executed(2, 2);
        admission.executed(2, 0);
        assert_eq!(units_on_cycle(&admission), Some(BTreeSet::from([0, 1, 2])));
    }

    #[test]
    fn serial_histories_have_no_cycle() {
        // 各 shard 上都按 0、1、2 的次序；单元 2 只在 shard 0 上写。单元 3 只读，两个 shard 上
        // 与单元 1 读同一个键的次序相反：读与读不冲突。
        let mut admission = admission(
            2,
            &[
                &[write(0, "x"), write(1, "y")],
                &[read(0, "x"), read(1, "y")],
                &[write(0, "x")],
                &[read(0, "x"), read(1, "y")],
            ],
        );
        admission.executed(0, 0);
        admission.executed(1, 0);
        admission.executed(1, 3);
        admission.executed(0, 1);
        admission.executed(1, 1);
        admission.executed(0, 3);
        admission.executed(0, 2);
        assert_eq!(units_on_cycle(&admission), None);
        admission.check_serializability();
    }

    #[test]
    fn a_read_only_part_executed_again_counts_only_its_last_execution() {
        // 单元 1 只读的部分在 shard 0 上先于单元 0 的写执行过一次，重新准入之后在写之后再执行：
        // 只有最后一次算数，两个 shard 上都是 0 先于 1。
        let mut admission = admission(
            2,
            &[
                &[write(0, "x"), write(1, "y")],
                &[read(0, "x"), read(1, "y")],
            ],
        );
        admission.executed(0, 1);
        admission.executed(0, 0);
        admission.executed(1, 0);
        admission.executed(0, 1);
        admission.executed(1, 1);
        assert_eq!(units_on_cycle(&admission), None);
    }

    /// 两两连边：先后访问同一个键、至少一方写的每一对单元。
    fn pairwise(committed: &[(usize, Accesses)]) -> BTreeSet<(usize, usize)> {
        let mut edges = BTreeSet::new();
        for (index, (earlier, earlier_accesses)) in committed.iter().enumerate() {
            for (later, later_accesses) in &committed[index + 1..] {
                if conflict(earlier_accesses, later_accesses).is_some() {
                    edges.insert((*earlier, *later));
                }
            }
        }
        edges
    }

    /// 边的可达关系。
    fn reachable(edges: &BTreeSet<(usize, usize)>) -> BTreeSet<(usize, usize)> {
        let mut reach = edges.clone();
        loop {
            let extended: BTreeSet<(usize, usize)> = reach
                .iter()
                .flat_map(|&(from, via)| {
                    reach
                        .iter()
                        .filter(move |&&(start, _)| start == via)
                        .map(move |&(_, to)| (from, to))
                })
                .collect();
            let known = reach.len();
            reach.extend(extended);
            if reach.len() == known {
                return reach;
            }
        }
    }

    #[test]
    fn the_reduced_edges_reach_exactly_what_pairwise_conflicts_reach() {
        use Mode::{Read, Write};
        let logs: [Vec<(usize, Accesses)>; 4] = [
            vec![
                (0, accesses(&[("x", Write)])),
                (1, accesses(&[("x", Read)])),
                (2, accesses(&[("x", Read)])),
                (3, accesses(&[("x", Write)])),
                (4, accesses(&[("x", Read)])),
            ],
            vec![
                (0, accesses(&[("x", Read)])),
                (1, accesses(&[("x", Read)])),
                (2, accesses(&[("x", Write)])),
                (3, accesses(&[("x", Write)])),
            ],
            vec![
                (0, accesses(&[("x", Write), ("y", Read)])),
                (1, accesses(&[("x", Read)])),
                (2, accesses(&[("y", Write)])),
                (3, accesses(&[("x", Read), ("y", Read)])),
                (4, accesses(&[("x", Write), ("y", Write)])),
            ],
            vec![
                (3, accesses(&[("y", Read)])),
                (0, accesses(&[("x", Write)])),
                (2, accesses(&[("x", Read), ("y", Write)])),
                (1, accesses(&[("x", Read), ("y", Read)])),
            ],
        ];
        for committed in logs {
            let reduced: BTreeSet<(usize, usize)> = precedences(0, &committed)
                .iter()
                .map(|edge| (edge.earlier, edge.later))
                .collect();
            let pairwise = pairwise(&committed);
            assert!(reduced.is_subset(&pairwise), "约简的边都是冲突的边");
            assert_eq!(
                reachable(&reduced),
                reachable(&pairwise),
                "约简的边与两两连边可达关系相同"
            );
        }
    }

    #[test]
    fn two_phase_locking_holds_when_a_depart_overtakes_a_proceed_after_an_earlier_round() {
        // 单元 0 在 shard 0 上只读、在 shard 1 上写。第一轮在 shard 0 上获得授予并读过，重新准入
        // 时离开；最后一轮两个部分都获得授予之后，shard 0 的离开先于 shard 1 的执行。
        let earlier = SortKey::new(0);
        let mut admission = admission(2, &[&[read(0, "x"), write(1, "y")]]);
        admission.granted(0, 0, earlier);
        admission.executed(0, 0);
        admission.departed(0, 0, earlier);
        admission.granted(0, 0, KEY);
        admission.executed(0, 0);
        admission.granted(1, 0, KEY);
        admission.departed(0, 0, KEY);
        admission.executed(1, 0);
        admission.departed(1, 0, KEY);
        admission.check();
    }

    #[test]
    #[should_panic(expected = "含写的部分在锁点之后执行")]
    fn two_phase_locking_rejects_a_write_before_the_last_grant() {
        let mut admission = admission(2, &[&[write(0, "x"), write(1, "y")]]);
        admission.granted(0, 0, KEY);
        admission.executed(0, 0);
        admission.departed(0, 0, KEY);
        admission.granted(1, 0, KEY);
        admission.executed(1, 0);
        admission.departed(1, 0, KEY);
        admission.check_two_phase_locking();
    }

    #[test]
    #[should_panic(expected = "各部分都已以它获得授予")]
    fn two_phase_locking_rejects_a_depart_before_the_last_grant() {
        let mut admission = admission(2, &[&[read(0, "x"), write(1, "y")]]);
        admission.granted(0, 0, KEY);
        admission.executed(0, 0);
        admission.departed(0, 0, KEY);
        admission.granted(1, 0, KEY);
        admission.executed(1, 0);
        admission.departed(1, 0, KEY);
        admission.check_two_phase_locking();
    }

    #[test]
    #[should_panic(expected = "的执行不与别的单元持有的锁冲突")]
    fn an_execution_under_another_units_lock_is_rejected() {
        let mut admission = admission(2, &[&[read(0, "x"), write(1, "y")], &[write(0, "x")]]);
        admission.granted(0, 0, KEY);
        admission.executed(0, 1);
    }

    #[test]
    #[should_panic(expected = "的锁不与别的单元持有的锁冲突")]
    fn conflicting_locks_are_never_held_together() {
        let mut admission = admission(
            2,
            &[
                &[write(0, "x"), write(1, "y")],
                &[read(0, "x"), write(1, "z")],
            ],
        );
        admission.granted(0, 0, KEY);
        admission.granted(0, 1, SortKey::new(2));
    }

    #[test]
    fn shared_locks_admit_reads_and_a_departure_releases_the_lock() {
        let mut admission = admission(
            2,
            &[
                &[read(0, "x"), write(1, "y")],
                &[read(0, "x")],
                &[write(0, "x")],
            ],
        );
        admission.granted(0, 0, KEY);
        admission.executed(0, 0);
        admission.executed(0, 1);
        admission.departed(0, 0, KEY);
        admission.executed(0, 2);
    }
}
