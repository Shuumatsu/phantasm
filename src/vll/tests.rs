use std::collections::BTreeMap;
use std::fmt::Debug;

use proptest::prelude::*;
use proptest::sample::Index;

use super::access::Buckets;
use super::{
    AccessIndices, Admitted, Departed, Mode, NotOutstanding, Phase, RegistrationId, Rejected,
    SortKey, Vll, VllSnapshot,
};

const READ: Mode = Mode::Shared;
const WRITE: Mode = Mode::Exclusive;

/// 桶多到场景里的键哈希各落一个桶：2^16 个桶。
pub(super) const BUCKET_BITS: u32 = 16;

/// `BUCKET_BITS` 下的 VLL。
fn vll_for<P>(hashes: &[u64]) -> Vll<P> {
    let vll = Vll::new(BUCKET_BITS);
    let mut buckets: Vec<u32> = hashes
        .iter()
        .map(|&hash| vll.buckets.bucket(hash))
        .collect();
    buckets.sort_unstable();
    buckets.dedup();
    assert_eq!(buckets.len(), hashes.len(), "场景里的键各落一个桶");
    vll
}

fn admit<P>(
    vll: &mut Vll<P>,
    key: u64,
    accesses: &[(u64, Mode)],
    payload: P,
) -> Result<Admitted, Rejected<P>> {
    let access = vll.access(accesses.iter().copied());
    let admitted = vll.admit(SortKey::new(key), access, payload);
    vll.check_invariant();
    admitted
}

fn granted<P: Debug>(admitted: Result<Admitted, Rejected<P>>) -> RegistrationId {
    match admitted {
        Ok(Admitted { id, granted: true }) => id,
        other => panic!("应当随准入获得授予，实际为 {other:?}"),
    }
}

fn queued<P: Debug>(admitted: Result<Admitted, Rejected<P>>) -> RegistrationId {
    match admitted {
        Ok(Admitted { id, granted: false }) => id,
        other => panic!("应当排队，实际为 {other:?}"),
    }
}

fn depart<P>(vll: &mut Vll<P>, id: RegistrationId) -> Departed<P> {
    let departed = vll.depart(id).expect("登记在途");
    vll.check_invariant();
    departed
}

fn sweep<P>(vll: &mut Vll<P>, budget: usize) -> Vec<RegistrationId> {
    let mut granted = Vec::new();
    vll.sweep(budget, &mut granted);
    vll.check_invariant();
    granted
}

/// 队列里各登记的排序键、是否已授予与载荷。
fn queue<P: Clone>(vll: &Vll<P>) -> Vec<(u64, bool, P)> {
    vll.order
        .iter(&vll.registrations)
        .map(|(_, registration)| {
            (
                registration.key.get(),
                registration.phase == Phase::Granted,
                registration.payload.clone(),
            )
        })
        .collect()
}

/// 论文图 2 的执行序列：A 读 x、y 并写 x，B 读 y、写 x，C 读 x，D 读 y、写 z，E 写 y。
#[test]
fn in_the_figure_2_sequence_only_a_sweep_grants_e() {
    let (x, y, z) = (1, 2, 3);
    let mut vll = vll_for(&[x, y, z]);

    let a = granted(admit(&mut vll, 1, &[(x, READ), (y, READ), (x, WRITE)], 'A'));
    let b = queued(admit(&mut vll, 2, &[(y, READ), (x, WRITE)], 'B'));
    assert_eq!(depart(&mut vll, a).granted, Some(b), "A 离开之后 B 是队首");
    let c = queued(admit(&mut vll, 3, &[(x, READ)], 'C'));
    let d = granted(admit(&mut vll, 4, &[(y, READ), (z, WRITE)], 'D'));
    assert_eq!(depart(&mut vll, d).granted, None);
    let e = queued(admit(&mut vll, 5, &[(y, WRITE)], 'E'));
    assert_eq!(depart(&mut vll, b).granted, Some(c), "B 离开之后 C 是队首");

    assert!(vll.needs_sweep());
    assert_eq!(sweep(&mut vll, usize::MAX), [e], "E 之前只剩 C，两者不冲突");
    assert!(!vll.needs_sweep());
    assert_eq!(queue(&vll), [(3, true, 'C'), (5, true, 'E')]);
}

#[test]
fn each_head_departure_grants_the_next_queued_head() {
    let x = 1;
    let mut vll = vll_for(&[x]);
    let writer = granted(admit(&mut vll, 1, &[(x, WRITE)], "writer"));
    let next_writer = queued(admit(&mut vll, 2, &[(x, WRITE)], "next writer"));
    let reader = queued(admit(&mut vll, 3, &[(x, READ)], "reader"));

    let departed = depart(&mut vll, writer);
    assert_eq!(departed.payload, "writer");
    assert_eq!(departed.granted, Some(next_writer));
    assert_eq!(
        queue(&vll),
        [(2, true, "next writer"), (3, false, "reader")],
        "只授予新队首"
    );
    assert_eq!(depart(&mut vll, next_writer).granted, Some(reader));
    assert_eq!(depart(&mut vll, reader).granted, None);
    assert!(vll.is_empty());
}

#[test]
fn a_queued_registration_departs_without_granting_anyone() {
    let x = 1;
    let mut vll = vll_for(&[x]);
    let writer = granted(admit(&mut vll, 1, &[(x, WRITE)], 1));
    let reader = queued(admit(&mut vll, 2, &[(x, READ)], 2));

    let departed = depart(&mut vll, reader);
    assert_eq!((departed.payload, departed.granted), (2, None));
    assert!(!vll.needs_sweep(), "没有排队的登记就无需扫描");
    assert_eq!(depart(&mut vll, writer).granted, None);
}

#[test]
fn a_rejection_reports_the_largest_conflicting_granted_key_and_changes_nothing() {
    let (x, y, z) = (1, 2, 3);
    let mut vll = vll_for(&[x, y, z]);
    granted(admit(&mut vll, 10, &[(x, WRITE)], 10));
    granted(admit(&mut vll, 20, &[(y, WRITE)], 20));
    granted(admit(&mut vll, 30, &[(z, READ)], 30));
    let before = queue(&vll);

    let rejected = admit(&mut vll, 5, &[(x, READ), (y, READ), (z, READ)], 5)
        .expect_err("后缀里有冲突的已授予登记");
    assert_eq!(rejected.payload, 5, "载荷交还");
    assert_eq!(rejected.conflict, SortKey::new(20), "冲突者里最大的排序键");
    assert_eq!(queue(&vll), before, "拒绝不改变队列");

    queued(admit(&mut vll, 25, &[(x, READ), (z, READ)], 25));
    assert_eq!(
        queue(&vll),
        [
            (10, true, 10),
            (20, true, 20),
            (25, false, 25),
            (30, true, 30)
        ],
        "后缀里的读者不冲突，前缀里的写者让它排队"
    );
}

#[test]
fn a_late_arrival_overtakes_queued_registrations_but_not_granted_ones() {
    let (x, y) = (1, 2);
    let mut vll = vll_for(&[x, y]);
    let writer = granted(admit(&mut vll, 10, &[(x, WRITE)], 10));
    let behind = queued(admit(&mut vll, 30, &[(x, WRITE), (y, WRITE)], 30));
    let late = queued(admit(&mut vll, 20, &[(x, READ)], 20));
    let first = granted(admit(&mut vll, 5, &[(y, WRITE)], 5));
    assert_eq!(
        queue(&vll),
        [
            (5, true, 5),
            (10, true, 10),
            (20, false, 20),
            (30, false, 30)
        ],
        "插入队首的登记前缀为空，随即授予"
    );

    assert_eq!(depart(&mut vll, first).granted, None, "新队首早已授予");
    assert_eq!(
        depart(&mut vll, writer).granted,
        Some(late),
        "后到的 20 排在 30 之前"
    );
    assert_eq!(depart(&mut vll, late).granted, Some(behind));
}

#[test]
fn a_departure_that_leaves_no_queued_registration_does_not_arm_a_sweep_for_later_ones() {
    let x = 1;
    let mut vll = vll_for(&[x]);
    let first = granted(admit(&mut vll, 1, &[(x, WRITE)], "first"));
    assert_eq!(depart(&mut vll, first).granted, None);
    assert!(!vll.needs_sweep(), "离开之后没有排队的登记");

    granted(admit(&mut vll, 2, &[(x, WRITE)], "writer"));
    queued(admit(&mut vll, 3, &[(x, READ)], "reader"));
    assert!(
        !vll.needs_sweep(),
        "准入按准入时的状态判定排队的登记，不置位待扫描标记"
    );
}

#[test]
fn a_truncated_sweep_clears_the_flag_and_departures_rearm_it() {
    let (w, x, y) = (1, 2, 3);
    let mut vll = vll_for(&[w, x, y]);
    granted(admit(&mut vll, 1, &[(w, WRITE)], "head"));
    let writer = granted(admit(&mut vll, 2, &[(x, WRITE), (y, WRITE)], "writer"));
    let x_reader = queued(admit(&mut vll, 3, &[(x, READ)], "x reader"));
    let y_reader = queued(admit(&mut vll, 4, &[(y, READ)], "y reader"));
    assert!(!vll.needs_sweep(), "还没有登记离开");

    assert_eq!(depart(&mut vll, writer).granted, None, "离开的不是队首");
    assert!(vll.needs_sweep());
    assert_eq!(
        sweep(&mut vll, 2),
        [x_reader],
        "预算只够扫描队首与 x reader"
    );
    assert!(!vll.needs_sweep(), "预算截断扫描也清除待扫描标记");
    assert!(
        sweep(&mut vll, 2).is_empty(),
        "重新扫描没有变化的前缀不授予新的登记"
    );

    assert_eq!(depart(&mut vll, x_reader).granted, None, "队首不变");
    assert!(vll.needs_sweep(), "扫描授予的登记离开时重新置位");
    assert_eq!(sweep(&mut vll, usize::MAX), [y_reader]);
    assert!(!vll.needs_sweep());
}

#[test]
fn granting_at_the_tail_counts_queued_registrations_too() {
    let (x, y) = (1, 2);
    let mut vll = vll_for(&[x, y]);
    assert!(vll.grants_at_tail(&vll.access([(x, WRITE)])));
    granted(admit(&mut vll, 1, &[(x, READ)], 1));
    queued(admit(&mut vll, 2, &[(x, WRITE)], 2));

    assert!(
        !vll.grants_at_tail(&vll.access([(x, READ)])),
        "读者不越过排队的写者"
    );
    assert!(vll.grants_at_tail(&vll.access([(y, WRITE)])));
}

#[test]
fn only_the_current_id_of_a_slot_reaches_its_registration() {
    let x = 1;
    let mut vll = vll_for(&[x]);
    let departed = granted(admit(&mut vll, 1, &[(x, WRITE)], 1));
    assert_eq!(depart(&mut vll, departed).payload, 1);
    let reusing = granted(admit(&mut vll, 2, &[(x, WRITE)], 2));
    assert!(reusing.0.same_slot(departed.0), "槽位复用");

    assert_eq!(
        vll.registration(departed),
        None,
        "过时的编号匹配不到复用槽位的登记"
    );
    assert!(matches!(vll.depart(departed), Err(NotOutstanding)));
    vll.check_invariant();

    assert_eq!(vll.registration(reusing), Some((SortKey::new(2), &2)));
    assert_eq!(depart(&mut vll, reusing).payload, 2);
}

/// 生成的访问只用这几个键哈希，同一个键常常重复出现；桶少时不同的键也互相碰撞。
const HASHES: [u64; 6] = [0, 1, 2, 0x0123_4567_89AB_CDEF, 1 << 63, u64::MAX];

/// 至多 6 个访问：访问集超过 4 个桶时 `SmallVec` 转存到堆上。
fn accesses() -> impl Strategy<Value = Vec<(u64, Mode)>> {
    let access = (
        prop::sample::select(HASHES.to_vec()),
        prop_oneof![Just(READ), Just(WRITE)],
    );
    prop::collection::vec(access, 0..=6)
}

#[derive(Debug, Clone)]
enum Step {
    /// 排序键从此前最大的排序键附近往回取：到达次序常常与排序键次序不同，偶尔落在队尾之后。
    Admit {
        back: u64,
        accesses: Vec<(u64, Mode)>,
    },
    /// 排序键大于此前所有的排序键，即单 shard 单元的登记方式。
    AdmitAtTail {
        accesses: Vec<(u64, Mode)>,
    },
    Depart {
        which: Index,
    },
    /// 已经离开的登记的编号。
    DepartDeparted {
        which: Index,
    },
    Sweep {
        budget: usize,
    },
    GrantsAtTail {
        accesses: Vec<(u64, Mode)>,
    },
}

fn step() -> impl Strategy<Value = Step> {
    let budget = prop_oneof![Just(0), Just(1), 2..6usize, Just(usize::MAX)];
    prop_oneof![
        6 => (0..40u64, accesses()).prop_map(|(back, accesses)| Step::Admit { back, accesses }),
        3 => accesses().prop_map(|accesses| Step::AdmitAtTail { accesses }),
        5 => any::<Index>().prop_map(|which| Step::Depart { which }),
        1 => any::<Index>().prop_map(|which| Step::DepartDeparted { which }),
        2 => budget.prop_map(|budget| Step::Sweep { budget }),
        1 => accesses().prop_map(|accesses| Step::GrantsAtTail { accesses }),
    ]
}

/// 朴素模型：在途的登记按排序键升序排列，冲突两两判定。
struct Model {
    buckets: Buckets,
    entries: Vec<Entry>,
    departed_since_sweep: bool,
}

struct Entry {
    id: RegistrationId,
    key: SortKey,
    accesses: Vec<(u64, Mode)>,
    access: AccessIndices,
    granted: bool,
    payload: u32,
}

impl Model {
    /// 有一对访问落在同一个桶上，并且至少一个写。
    fn conflict(&self, left: &[(u64, Mode)], right: &[(u64, Mode)]) -> bool {
        left.iter().any(|&(left_hash, left_mode)| {
            right.iter().any(|&(right_hash, right_mode)| {
                self.buckets.bucket(left_hash) == self.buckets.bucket(right_hash)
                    && (left_mode == WRITE || right_mode == WRITE)
            })
        })
    }

    fn conflicts_with_any<'e>(
        &self,
        entries: impl IntoIterator<Item = &'e Entry>,
        accesses: &[(u64, Mode)],
    ) -> bool {
        entries
            .into_iter()
            .any(|entry| self.conflict(&entry.accesses, accesses))
    }
}

/// 对同一串步骤，VLL 与模型并排执行，每一步之后比对。
struct Harness {
    vll: Vll<u32>,
    model: Model,
    departed: Vec<RegistrationId>,
    /// 大于此前出现过的所有排序键。
    ceiling: u64,
    next_payload: u32,
}

impl Harness {
    fn new(bucket_bits: u32) -> Self {
        Self {
            vll: Vll::new(bucket_bits),
            model: Model {
                buckets: Buckets::new(bucket_bits),
                entries: Vec::new(),
                departed_since_sweep: false,
            },
            departed: Vec::new(),
            ceiling: 0,
            next_payload: 0,
        }
    }

    fn run(&mut self, step: Step) -> Result<(), TestCaseError> {
        match step {
            Step::Admit { back, accesses } => {
                let key = (self.ceiling + 3).saturating_sub(back);
                if self
                    .model
                    .entries
                    .iter()
                    .all(|entry| entry.key.get() != key)
                {
                    self.admit(key, accesses)?;
                }
            }
            Step::AdmitAtTail { accesses } => {
                let grantable = self
                    .vll
                    .grants_at_tail(&self.vll.access(accesses.iter().copied()));
                let granted = self.admit(self.ceiling, accesses)?;
                prop_assert_eq!(
                    granted,
                    Some(grantable),
                    "追加到队尾从不遭到拒绝，随即授予当且仅当事先判定队尾可授予"
                );
            }
            Step::Depart { which } => {
                if !self.model.entries.is_empty() {
                    self.depart(which.index(self.model.entries.len()))?;
                }
            }
            Step::DepartDeparted { which } => {
                if !self.departed.is_empty() {
                    self.depart_stale(self.departed[which.index(self.departed.len())])?;
                }
            }
            Step::Sweep { budget } => self.sweep(budget)?,
            Step::GrantsAtTail { accesses } => {
                let expected = !self
                    .model
                    .conflicts_with_any(&self.model.entries, &accesses);
                let access = self.vll.access(accesses.iter().copied());
                prop_assert_eq!(
                    self.vll.grants_at_tail(&access),
                    expected,
                    "判定与所有在途登记比较"
                );
            }
        }
        self.check()
    }

    /// 返回登记是否随准入获得授予，遭到拒绝时为 `None`。
    fn admit(
        &mut self,
        key: u64,
        accesses: Vec<(u64, Mode)>,
    ) -> Result<Option<bool>, TestCaseError> {
        let key = SortKey::new(key);
        self.ceiling = self.ceiling.max(key.get() + 1);
        let payload = self.next_payload;
        self.next_payload += 1;

        let model = &self.model;
        let rejecting = model
            .entries
            .iter()
            .filter(|later| {
                later.key > key && later.granted && model.conflict(&later.accesses, &accesses)
            })
            .map(|later| later.key)
            .max();
        let granted = !model.conflicts_with_any(
            model.entries.iter().filter(|earlier| earlier.key < key),
            &accesses,
        );
        let access = self.vll.access(accesses.iter().copied());
        match (self.vll.admit(key, access.clone(), payload), rejecting) {
            (Err(rejected), Some(conflict)) => {
                prop_assert_eq!(rejected.payload, payload, "载荷交还");
                prop_assert_eq!(rejected.conflict, conflict, "冲突者里最大的排序键");
                Ok(None)
            }
            (Ok(admitted), None) => {
                prop_assert_eq!(admitted.granted, granted, "授予当且仅当前缀里没有冲突");
                let position = self
                    .model
                    .entries
                    .partition_point(|earlier| earlier.key < key);
                self.model.entries.insert(
                    position,
                    Entry {
                        id: admitted.id,
                        key,
                        accesses,
                        access,
                        granted,
                        payload,
                    },
                );
                Ok(Some(granted))
            }
            (admitted, rejecting) => Err(TestCaseError::fail(format!(
                "准入给出 {admitted:?}，期望的拒绝为 {rejecting:?}"
            ))),
        }
    }

    fn depart(&mut self, position: usize) -> Result<(), TestCaseError> {
        let entry = self.model.entries.remove(position);
        let departed = self
            .vll
            .depart(entry.id)
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        prop_assert_eq!(departed.payload, entry.payload);
        prop_assert_eq!(&departed.access, &entry.access, "离开交还准入时的访问集");

        let expected = match self.model.entries.first_mut() {
            Some(head) if !head.granted => {
                head.granted = true;
                Some(head.id)
            }
            _ => None,
        };
        prop_assert_eq!(departed.granted, expected, "离开只授予排队的新队首");
        self.model.departed_since_sweep = self.model.entries.iter().any(|entry| !entry.granted);
        self.departed.push(entry.id);
        Ok(())
    }

    fn depart_stale(&mut self, id: RegistrationId) -> Result<(), TestCaseError> {
        prop_assert!(matches!(self.vll.depart(id), Err(NotOutstanding)));
        prop_assert_eq!(self.vll.registration(id), None);
        Ok(())
    }

    fn sweep(&mut self, budget: usize) -> Result<(), TestCaseError> {
        let model = &mut self.model;
        model.departed_since_sweep = false;
        let grantable: Vec<usize> = (0..model.entries.len().min(budget))
            .filter(|&position| {
                let entry = &model.entries[position];
                !entry.granted
                    && !model.conflicts_with_any(&model.entries[..position], &entry.accesses)
            })
            .collect();
        let expected: Vec<RegistrationId> = grantable
            .into_iter()
            .map(|position| {
                let entry = &mut model.entries[position];
                entry.granted = true;
                entry.id
            })
            .collect();
        let mut granted = Vec::new();
        self.vll.sweep(budget, &mut granted);
        prop_assert_eq!(
            granted,
            expected,
            "扫描按排序键升序授予与此前所有登记都不冲突的排队登记"
        );

        let model = &self.model;
        if budget >= model.entries.len() {
            for (position, entry) in model.entries.iter().enumerate() {
                prop_assert!(
                    entry.granted
                        || model.conflicts_with_any(&model.entries[..position], &entry.accesses),
                    "不限预算的扫描之后，每个排队的登记都与它之前的某个登记冲突"
                );
            }
        }
        Ok(())
    }

    fn check(&self) -> Result<(), TestCaseError> {
        self.vll.check_invariant();
        let actual: Vec<_> = self
            .vll
            .order
            .iter(&self.vll.registrations)
            .map(|(ticket, registration)| {
                (
                    RegistrationId(ticket),
                    registration.key,
                    registration.phase == Phase::Granted,
                    registration.payload,
                    &registration.access,
                )
            })
            .collect();
        let expected: Vec<_> = self
            .model
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.id,
                    entry.key,
                    entry.granted,
                    entry.payload,
                    &entry.access,
                )
            })
            .collect();
        prop_assert_eq!(actual, expected, "队列与模型一致");
        prop_assert_eq!(self.vll.is_empty(), self.model.entries.is_empty());
        prop_assert_eq!(
            self.vll.needs_sweep(),
            self.model.departed_since_sweep,
            "离开之后仍有排队的登记、此后又没有扫描时才需要扫描"
        );
        for entry in &self.model.entries {
            prop_assert_eq!(
                self.vll.registration(entry.id),
                Some((entry.key, &entry.payload))
            );
        }
        Ok(())
    }

    /// 按 `order` 依次离开，直到全部离开。
    fn depart_all(&mut self, order: &[Index]) -> Result<(), TestCaseError> {
        for which in order.iter().cycle() {
            if self.model.entries.is_empty() {
                break;
            }
            self.depart(which.index(self.model.entries.len()))?;
            self.check()?;
        }
        prop_assert!(!self.vll.needs_sweep());
        prop_assert!(self.vll.occupancy.is_vacant(), "全部离开之后占用归零");
        Ok(())
    }
}

fn follows_the_model(
    bucket_bits: u32,
    steps: Vec<Step>,
    order: &[Index],
) -> Result<(), TestCaseError> {
    let mut harness = Harness::new(bucket_bits);
    for step in steps {
        harness.run(step)?;
    }
    harness.depart_all(order)
}

#[test]
fn snapshot_tracks_admissions_rejections_and_sweep_truncation() {
    let mut vll = vll_for(&[10, 20, 30]);
    assert_eq!(vll.snapshot(), VllSnapshot::default());

    let head = granted(admit(&mut vll, 10, &[(10, WRITE)], "head"));
    let blocker = granted(admit(&mut vll, 20, &[(20, WRITE)], "blocker"));
    // 后缀里已有排序键 20 的独占授予，排序键 15 冲突遭拒。
    assert!(admit(&mut vll, 15, &[(20, READ)], "rejected").is_err());
    // 排序键 30 等 blocker，排序键 40 等 head。
    let behind_blocker = queued(admit(&mut vll, 30, &[(20, WRITE)], "behind_blocker"));
    let behind_head = queued(admit(&mut vll, 40, &[(10, WRITE)], "behind_head"));

    assert_eq!(
        vll.snapshot(),
        VllSnapshot {
            in_flight: 4,
            queued: 2,
            admitted_granted: 2,
            admitted_queued: 2,
            rejected: 1,
            sweeps: 0,
            sweep_scanned: 0,
            sweep_granted: 0,
            sweep_budget_exhausted: 0,
            sweep_max_scanned: 0,
        }
    );

    // blocker 离开之后队列剩 [10(G), 30(Q), 40(Q)]：预算 1 只扫过 10，身后还有排队登记。
    assert_eq!(depart(&mut vll, blocker).granted, None);
    assert!(sweep(&mut vll, 1).is_empty());
    assert_eq!(vll.snapshot().sweeps, 1);
    assert_eq!(vll.snapshot().sweep_scanned, 1);
    assert_eq!(vll.snapshot().sweep_budget_exhausted, 1);
    assert_eq!(vll.snapshot().sweep_max_scanned, 1);

    // 足够预算扫完 3 个登记，授予 30，40 仍等 10。
    assert_eq!(sweep(&mut vll, 8), [behind_blocker]);
    assert_eq!(depart(&mut vll, head).granted, None);
    assert_eq!(depart(&mut vll, behind_blocker).granted, Some(behind_head));
    assert_eq!(depart(&mut vll, behind_head).granted, None);

    assert_eq!(
        vll.snapshot(),
        VllSnapshot {
            in_flight: 0,
            queued: 0,
            admitted_granted: 2,
            admitted_queued: 2,
            rejected: 1,
            sweeps: 2,
            sweep_scanned: 4,
            sweep_granted: 1,
            sweep_budget_exhausted: 1,
            sweep_max_scanned: 3,
        }
    );
}

proptest! {
    #[test]
    fn a_single_bucket_vll_follows_the_model(
        steps in prop::collection::vec(step(), 1..256),
        order in prop::collection::vec(any::<Index>(), 1..8),
    ) {
        follows_the_model(0, steps, &order)?;
    }

    #[test]
    fn a_two_bucket_vll_follows_the_model(
        steps in prop::collection::vec(step(), 1..256),
        order in prop::collection::vec(any::<Index>(), 1..8),
    ) {
        follows_the_model(1, steps, &order)?;
    }

    #[test]
    fn a_many_bucket_vll_follows_the_model(
        steps in prop::collection::vec(step(), 1..256),
        order in prop::collection::vec(any::<Index>(), 1..8),
    ) {
        follows_the_model(BUCKET_BITS, steps, &order)?;
    }

    #[test]
    fn an_access_set_holds_one_index_per_bucket_exclusive_iff_written(
        bucket_bits in prop::sample::select(vec![0, 1, BUCKET_BITS]),
        accesses in accesses(),
    ) {
        let vll = Vll::<()>::new(bucket_bits);
        let mut expected = BTreeMap::new();
        for &(hash, mode) in &accesses {
            *expected.entry(vll.buckets.bucket(hash)).or_insert(false) |= mode == WRITE;
        }
        let actual: Vec<(u32, bool)> = vll
            .access(accesses.iter().copied())
            .iter()
            .map(|index| (index >> 1, index & 1 == 1))
            .collect();
        prop_assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
    }
}
