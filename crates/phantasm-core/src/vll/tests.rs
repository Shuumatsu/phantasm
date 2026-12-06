use std::cmp::Ordering;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::sample::Index;

use super::access::Buckets;
use super::{
    AccessIndices, Admitted, Advanced, Departed, Mode, NotOutstanding, Occupied, Phase,
    RegistrationId, SortKey, Vll, VllSnapshot,
};

const READ: Mode = Mode::Shared;
const WRITE: Mode = Mode::Exclusive;

pub(super) const BUCKET_BITS: u32 = 16;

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

fn next_tail_key<P>(vll: &Vll<P>, proposal: u64) -> SortKey {
    let max_in_flight = vll
        .order
        .iter_rev(&vll.registrations)
        .next()
        .map_or(0, |(_, tail)| tail.key.get());
    SortKey::new(proposal.max(max_in_flight) + 1)
}

fn admit<P>(vll: &mut Vll<P>, key: u64, accesses: &[(u64, Mode)], payload: P) -> Admitted {
    let access = vll.access(accesses.iter().copied());
    let tail_key = next_tail_key(vll, key);
    let admitted = vll.admit(SortKey::new(key), access, payload, || tail_key);
    vll.check_invariant();
    admitted
}

fn granted(admitted: Admitted) -> RegistrationId {
    assert!(admitted.granted, "应当随准入获得授予，实际为 {admitted:?}");
    admitted.id
}

fn queued(admitted: Admitted) -> RegistrationId {
    assert!(!admitted.granted, "应当排队，实际为 {admitted:?}");
    admitted.id
}

fn advance<P>(vll: &mut Vll<P>, id: RegistrationId, key: u64) -> Advanced {
    let advanced = vll.advance(id, SortKey::new(key)).expect("登记在途");
    vll.check_invariant();
    advanced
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
fn suffix_granted_conflict_anchors_at_tail_and_guards_later_arrivals() {
    let (x, y, z) = (1, 2, 3);
    let mut vll = vll_for(&[x, y, z]);
    granted(admit(&mut vll, 10, &[(x, WRITE)], 10));
    granted(admit(&mut vll, 20, &[(y, WRITE)], 20));
    granted(admit(&mut vll, 30, &[(z, READ)], 30));

    let anchored = admit(&mut vll, 5, &[(x, READ), (y, READ), (z, READ)], 5);
    assert_eq!(anchored.key, SortKey::new(31), "顺延锚定到队尾之后");
    assert!(!anchored.granted, "与前序写者冲突而排队");
    assert!(
        !vll.grants_at_tail(&vll.access([(z, WRITE)])),
        "锚定登记占住桶计数，阻挡后续对 z 的写穿透"
    );

    let middle = admit(&mut vll, 25, &[(x, READ), (z, READ)], 25);
    assert_eq!(
        middle.key,
        SortKey::new(25),
        "后缀只有共享读与排队的锚定登记，原位落入"
    );
    assert!(!middle.granted);
    assert_eq!(
        queue(&vll),
        [
            (10, true, 10),
            (20, true, 20),
            (25, false, 25),
            (30, true, 30),
            (31, false, 5),
        ]
    );
}

#[test]
fn advancing_a_registration_relocates_atomically_and_unblocks_new_head() {
    let (x, y) = (1, 2);
    let mut vll = vll_for(&[x, y]);
    let head = granted(admit(&mut vll, 10, &[(x, WRITE)], "head"));
    let waiter = queued(admit(&mut vll, 20, &[(x, WRITE)], "waiter"));
    let unrelated = granted(admit(&mut vll, 30, &[(y, WRITE)], "unrelated"));

    let advanced = advance(&mut vll, head, 40);
    assert_eq!(
        advanced,
        Advanced {
            granted: false,
            unblocked: Some(waiter),
        },
        "原队首前移到 waiter 身后转为排队，并当场授予升为新队首的 waiter"
    );
    assert_eq!(
        queue(&vll),
        [
            (20, true, "waiter"),
            (30, true, "unrelated"),
            (40, false, "head"),
        ]
    );

    assert_eq!(depart(&mut vll, waiter).granted, None);
    assert!(vll.needs_sweep());
    assert_eq!(sweep(&mut vll, usize::MAX), [head]);
    assert_eq!(depart(&mut vll, unrelated).granted, None);
    assert_eq!(depart(&mut vll, head).granted, None);
    assert!(vll.is_empty());
}

#[test]
fn advancing_an_exclusive_head_without_contenders_stays_granted() {
    let x = 1;
    let mut vll = vll_for(&[x]);
    let only = granted(admit(&mut vll, 10, &[(x, WRITE)], "only"));
    let advanced = advance(&mut vll, only, 50);
    assert_eq!(
        advanced,
        Advanced {
            granted: true,
            unblocked: None,
        },
        "扣除自身旧位置占用后前缀无冲突，保持已授予"
    );
    assert_eq!(queue(&vll), [(50, true, "only")]);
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
fn a_sweep_out_of_budget_resumes_where_it_stopped() {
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
    assert!(!vll.needs_sweep(), "没有新的离开就不要求续扫");
    assert_eq!(sweep(&mut vll, 2), [y_reader], "续扫从 y reader 开始");
    assert!(!vll.needs_sweep());
    assert_eq!(vll.snapshot().sweep_scanned, 3, "每个登记只扫描一次");
}

struct SuspendedSweep {
    vll: Vll<&'static str>,
    y_writer: RegistrationId,
    y_reader: RegistrationId,
    z_writer: RegistrationId,
    z_reader: RegistrationId,
}

fn sweep_suspended_before_the_y_reader() -> SuspendedSweep {
    let (w, x, y, z) = (1, 2, 3, 4);
    let mut vll = vll_for(&[w, x, y, z]);
    granted(admit(&mut vll, 1, &[(w, WRITE)], "head"));
    let x_writer = granted(admit(&mut vll, 2, &[(x, WRITE)], "x writer"));
    let y_writer = granted(admit(&mut vll, 3, &[(y, WRITE)], "y writer"));
    let y_reader = queued(admit(&mut vll, 4, &[(y, READ)], "y reader"));
    let z_writer = granted(admit(&mut vll, 5, &[(z, WRITE)], "z writer"));
    let z_reader = queued(admit(&mut vll, 6, &[(z, READ)], "z reader"));

    assert_eq!(depart(&mut vll, x_writer).granted, None);
    assert!(sweep(&mut vll, 2).is_empty(), "预算只够扫描队首与 y writer");
    assert!(!vll.needs_sweep());
    assert_eq!(vll.snapshot().sweep_scanned, 2);
    SuspendedSweep {
        vll,
        y_writer,
        y_reader,
        z_writer,
        z_reader,
    }
}

#[test]
fn a_departure_after_the_cursor_keeps_the_suspended_sweep() {
    let SuspendedSweep {
        mut vll,
        z_writer,
        z_reader,
        ..
    } = sweep_suspended_before_the_y_reader();

    assert_eq!(depart(&mut vll, z_writer).granted, None);
    assert!(vll.needs_sweep());
    assert_eq!(
        sweep(&mut vll, usize::MAX),
        [z_reader],
        "续扫授予游标之后因离开而变得可授予的登记"
    );
    assert!(!vll.needs_sweep());
    assert_eq!(
        vll.snapshot().sweep_scanned,
        4,
        "续扫只扫描 y reader 与 z reader"
    );
}

#[test]
fn a_departure_before_the_cursor_restarts_the_sweep_from_the_head() {
    let SuspendedSweep {
        mut vll,
        y_writer,
        y_reader,
        ..
    } = sweep_suspended_before_the_y_reader();

    assert_eq!(depart(&mut vll, y_writer).granted, None);
    assert!(vll.needs_sweep());
    assert_eq!(
        sweep(&mut vll, usize::MAX),
        [y_reader],
        "游标之前的离开让扫描过的前缀失效"
    );
    assert!(!vll.needs_sweep());
    assert_eq!(
        vll.snapshot().sweep_scanned,
        6,
        "重新从队首扫描余下的四个登记"
    );
}

#[test]
fn a_late_arrival_before_the_cursor_joins_the_scanned_prefix() {
    let (w, x, y) = (1, 2, 3);
    let mut vll = vll_for(&[w, x, y]);
    granted(admit(&mut vll, 10, &[(w, WRITE)], "head"));
    granted(admit(&mut vll, 20, &[(x, WRITE)], "x writer"));
    queued(admit(&mut vll, 30, &[(x, READ)], "x reader"));
    let y_writer = granted(admit(&mut vll, 40, &[(y, WRITE)], "y writer"));
    queued(admit(&mut vll, 50, &[(y, READ)], "y reader"));

    assert_eq!(depart(&mut vll, y_writer).granted, None);
    assert!(sweep(&mut vll, 1).is_empty(), "预算只够扫描队首");
    granted(admit(&mut vll, 15, &[(y, WRITE)], "late y writer"));

    assert!(
        sweep(&mut vll, usize::MAX).is_empty(),
        "续扫把后到的写者算进前缀，y reader 仍然受阻"
    );
    assert_eq!(
        queue(&vll),
        [
            (10, true, "head"),
            (15, true, "late y writer"),
            (20, true, "x writer"),
            (30, false, "x reader"),
            (50, false, "y reader"),
        ]
    );
}

#[test]
fn the_cursor_moves_on_when_its_registration_departs() {
    let (w, x, y) = (1, 2, 3);
    let mut vll = vll_for(&[w, x, y]);
    granted(admit(&mut vll, 10, &[(w, WRITE)], "head"));
    let x_writer = granted(admit(&mut vll, 20, &[(x, WRITE)], "x writer"));
    let bystander = granted(admit(&mut vll, 30, &[(y, WRITE)], "bystander"));
    let x_reader = queued(admit(&mut vll, 40, &[(x, READ)], "x reader"));

    assert_eq!(depart(&mut vll, x_writer).granted, None);
    assert!(sweep(&mut vll, 1).is_empty(), "扫描挂起在 bystander 上");
    assert_eq!(depart(&mut vll, bystander).granted, None);
    assert!(vll.needs_sweep(), "游标移到 x reader");

    assert_eq!(sweep(&mut vll, usize::MAX), [x_reader]);
    assert_eq!(vll.snapshot().sweep_scanned, 2);
}

#[test]
fn a_suspended_sweep_finishes_once_no_queued_registration_lies_past_the_cursor() {
    let (w, x, y) = (1, 2, 3);
    let mut vll = vll_for(&[w, x, y]);
    granted(admit(&mut vll, 10, &[(w, WRITE)], "head"));
    let x_writer = granted(admit(&mut vll, 20, &[(x, WRITE)], "x writer"));
    queued(admit(&mut vll, 30, &[(w, READ)], "w reader"));
    granted(admit(&mut vll, 40, &[(y, WRITE)], "y writer"));
    let y_reader = queued(admit(&mut vll, 50, &[(y, READ)], "y reader"));

    assert_eq!(depart(&mut vll, x_writer).granted, None);
    assert!(
        sweep(&mut vll, 2).is_empty(),
        "扫描越过受阻的 w reader，挂起在 y writer 上"
    );
    assert_eq!(depart(&mut vll, y_reader).granted, None);
    assert!(
        !vll.needs_sweep(),
        "游标及其之后没有排队的登记，游标之前的 w reader 确实受阻"
    );
}

#[test]
fn the_view_lists_registrations_in_key_order_with_the_occupancy_of_their_buckets() {
    let (x, y) = (1, 2);
    let mut vll = vll_for(&[x, y]);
    let writer = granted(admit(&mut vll, 1, &[(x, WRITE)], "writer"));
    let reader = queued(admit(&mut vll, 2, &[(x, READ), (y, READ)], "reader"));

    let listed: Vec<_> = vll
        .entries()
        .map(|entry| (entry.id, entry.key.get(), entry.is_granted, *entry.payload))
        .collect();
    assert_eq!(
        listed,
        [(writer, 1, true, "writer"), (reader, 2, false, "reader")]
    );
    assert_eq!(
        vll.occupied(x),
        Occupied {
            shared: 1,
            exclusive: 1
        },
        "排队的登记从准入起就占用它的桶"
    );
    assert_eq!(
        vll.occupied(y),
        Occupied {
            shared: 1,
            exclusive: 0
        }
    );
    let exclusively: Vec<_> = vll
        .entries()
        .map(|entry| vll.locks_exclusively(&entry, x))
        .collect();
    assert_eq!(exclusively, [true, false]);
    assert_eq!(
        vll.bucket(x),
        super::bucket(BUCKET_BITS, x),
        "桶号只取决于桶数与哈希"
    );
}

#[test]
fn the_view_reports_the_cursor_of_a_suspended_sweep() {
    let SuspendedSweep {
        mut vll, y_reader, ..
    } = sweep_suspended_before_the_y_reader();
    assert_eq!(
        vll.sweep_cursor(),
        Some(y_reader),
        "游标是下一个待扫描的登记"
    );

    assert!(sweep(&mut vll, usize::MAX).is_empty());
    assert_eq!(vll.sweep_cursor(), None, "扫到队尾，扫描结束");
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
    assert!(matches!(
        vll.advance(departed, SortKey::new(10)),
        Err(NotOutstanding)
    ));
    vll.check_invariant();

    assert_eq!(vll.registration(reusing), Some((SortKey::new(2), &2)));
    assert_eq!(depart(&mut vll, reusing).payload, 2);
}

const HASHES: [u64; 6] = [0, 1, 2, 0x0123_4567_89AB_CDEF, 1 << 63, u64::MAX];

fn accesses() -> impl Strategy<Value = Vec<(u64, Mode)>> {
    let access = (
        prop::sample::select(HASHES.to_vec()),
        prop_oneof![Just(READ), Just(WRITE)],
    );
    prop::collection::vec(access, 0..=6)
}

#[derive(Debug, Clone)]
enum Step {
    Admit {
        back: u64,
        accesses: Vec<(u64, Mode)>,
    },
    AdmitAtTail {
        accesses: Vec<(u64, Mode)>,
    },
    Advance {
        which: Index,
        delta: u64,
    },
    Depart {
        which: Index,
    },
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
        3 => (any::<Index>(), 1..30u64).prop_map(|(which, delta)| Step::Advance { which, delta }),
        5 => any::<Index>().prop_map(|which| Step::Depart { which }),
        1 => any::<Index>().prop_map(|which| Step::DepartDeparted { which }),
        2 => budget.prop_map(|budget| Step::Sweep { budget }),
        1 => accesses().prop_map(|accesses| Step::GrantsAtTail { accesses }),
    ]
}

struct Model {
    buckets: Buckets,
    entries: Vec<Entry>,
    departed_since_sweep: bool,
    suspended_at: Option<SortKey>,
    scanned: u64,
}

enum Resumption {
    FromHead,
    Nowhere,
    From(SortKey),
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

    fn blocked(&self, position: usize) -> bool {
        self.conflicts_with_any(&self.entries[..position], &self.entries[position].accesses)
    }

    fn queued_from(&self, position: usize) -> bool {
        self.entries[position..].iter().any(|entry| !entry.granted)
    }

    fn position_of(&self, key: SortKey) -> usize {
        self.entries.partition_point(|entry| entry.key < key)
    }

    fn resumption_after(&self, leaving: SortKey, departs: bool) -> Resumption {
        let Some(cursor) = self.suspended_at else {
            return Resumption::FromHead;
        };
        match leaving.cmp(&cursor) {
            Ordering::Greater => Resumption::From(cursor),
            Ordering::Equal if departs => self
                .entries
                .get(self.position_of(cursor) + 1)
                .map_or(Resumption::Nowhere, |next| Resumption::From(next.key)),
            Ordering::Equal | Ordering::Less => Resumption::FromHead,
        }
    }

    fn settle_after_leave(&mut self, resumption: Resumption) {
        (self.suspended_at, self.departed_since_sweep) = match resumption {
            Resumption::From(cursor) if self.queued_from(self.position_of(cursor)) => {
                (Some(cursor), true)
            }
            Resumption::From(_) | Resumption::Nowhere => (None, false),
            Resumption::FromHead => (None, self.queued_from(0)),
        };
    }
}

struct Harness {
    vll: Vll<u32>,
    model: Model,
    departed: Vec<RegistrationId>,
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
                suspended_at: None,
                scanned: 0,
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
                let admitted = self.admit(self.ceiling, accesses)?;
                prop_assert_eq!(
                    (admitted.key, admitted.granted),
                    (SortKey::new(self.ceiling - 1), grantable),
                    "追加到队尾原位准入，随即授予当且仅当事先判定队尾可授予"
                );
            }
            Step::Advance { which, delta } => {
                if !self.model.entries.is_empty() {
                    let position = which.index(self.model.entries.len());
                    let current_key = self.model.entries[position].key.get();
                    let target = current_key + delta;
                    if self
                        .model
                        .entries
                        .iter()
                        .all(|entry| entry.key.get() != target)
                    {
                        self.advance(position, SortKey::new(target))?;
                    }
                }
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

    fn admit(
        &mut self,
        proposal: u64,
        accesses: Vec<(u64, Mode)>,
    ) -> Result<Admitted, TestCaseError> {
        let proposal = SortKey::new(proposal);
        self.ceiling = self.ceiling.max(proposal.get() + 1);
        let payload = self.next_payload;
        self.next_payload += 1;

        let model = &self.model;
        let has_suffix_conflict = model.entries.iter().any(|later| {
            later.key > proposal && later.granted && model.conflict(&later.accesses, &accesses)
        });
        let anchor_key = SortKey::new(self.ceiling);
        let (expected_key, expected_granted) = if has_suffix_conflict {
            self.ceiling = anchor_key.get() + 1;
            (anchor_key, false)
        } else {
            let granted = !model.conflicts_with_any(
                model
                    .entries
                    .iter()
                    .filter(|earlier| earlier.key < proposal),
                &accesses,
            );
            (proposal, granted)
        };

        let access = self.vll.access(accesses.iter().copied());
        let admitted = self
            .vll
            .admit(proposal, access.clone(), payload, || anchor_key);
        prop_assert_eq!(admitted.key, expected_key, "落位键与模型一致");
        prop_assert_eq!(admitted.granted, expected_granted, "授予相态与模型一致");

        let position = self
            .model
            .entries
            .partition_point(|earlier| earlier.key < expected_key);
        self.model.entries.insert(
            position,
            Entry {
                id: admitted.id,
                key: expected_key,
                accesses,
                access,
                granted: expected_granted,
                payload,
            },
        );
        Ok(admitted)
    }

    fn advance(&mut self, position: usize, target: SortKey) -> Result<(), TestCaseError> {
        self.ceiling = self.ceiling.max(target.get() + 1);
        let resumption = self
            .model
            .resumption_after(self.model.entries[position].key, false);
        let mut entry = self.model.entries.remove(position);
        let destination = self
            .model
            .entries
            .partition_point(|earlier| earlier.key < target);
        entry.key = target;
        entry.granted = !self
            .model
            .conflicts_with_any(&self.model.entries[..destination], &entry.accesses);
        let moved_id = entry.id;
        self.model.entries.insert(destination, entry);

        let expected_unblocked = match self.model.entries.first_mut() {
            Some(head) if !head.granted => {
                head.granted = true;
                (head.id != moved_id).then_some(head.id)
            }
            _ => None,
        };
        let expected_granted = self
            .model
            .entries
            .iter()
            .find(|candidate| candidate.id == moved_id)
            .expect("前移登记仍在模型里")
            .granted;
        self.model.settle_after_leave(resumption);

        let advanced = self
            .vll
            .advance(moved_id, target)
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        prop_assert_eq!(advanced.granted, expected_granted, "前移后相态与模型一致");
        prop_assert_eq!(
            advanced.unblocked,
            expected_unblocked,
            "前移让出队首时授予排队的新队首"
        );
        Ok(())
    }

    fn depart(&mut self, position: usize) -> Result<(), TestCaseError> {
        let resumption = self
            .model
            .resumption_after(self.model.entries[position].key, true);
        let entry = self.model.entries.remove(position);
        let departed = self
            .vll
            .depart(entry.id)
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        prop_assert_eq!(departed.payload, entry.payload);
        prop_assert_eq!(departed.key, entry.key);

        let expected = match self.model.entries.first_mut() {
            Some(head) if !head.granted => {
                head.granted = true;
                Some(head.id)
            }
            _ => None,
        };
        prop_assert_eq!(departed.granted, expected, "离开只授予排队的新队首");
        self.model.settle_after_leave(resumption);
        self.departed.push(entry.id);
        Ok(())
    }

    fn depart_stale(&mut self, id: RegistrationId) -> Result<(), TestCaseError> {
        prop_assert!(matches!(self.vll.depart(id), Err(NotOutstanding)));
        prop_assert!(matches!(
            self.vll.advance(id, SortKey::new(self.ceiling + 10)),
            Err(NotOutstanding)
        ));
        prop_assert_eq!(self.vll.registration(id), None);
        Ok(())
    }

    fn sweep(&mut self, budget: usize) -> Result<(), TestCaseError> {
        let model = &mut self.model;
        model.departed_since_sweep = false;
        let start = model
            .suspended_at
            .take()
            .map_or(0, |cursor| model.position_of(cursor));
        let mut position = start;
        let mut expected = Vec::new();
        while position < model.entries.len()
            && position - start < budget
            && model.queued_from(position)
        {
            if !model.entries[position].granted && !model.blocked(position) {
                model.entries[position].granted = true;
                expected.push(model.entries[position].id);
            }
            position += 1;
        }
        model.scanned += (position - start) as u64;
        model.suspended_at = model
            .entries
            .get(position)
            .filter(|_| model.queued_from(position))
            .map(|next| next.key);

        let mut granted = Vec::new();
        self.vll.sweep(budget, &mut granted);
        prop_assert_eq!(
            granted,
            expected,
            "扫描从队首或游标起，按排序键升序授予与此前所有登记都不冲突的排队登记"
        );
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
            "离开或前移可能让排队的登记变得可授予、此后又没有扫描时才需要扫描"
        );
        prop_assert_eq!(
            self.vll
                .suspended_sweep
                .map(|suspended| suspended.cursor_key),
            self.model.suspended_at,
            "挂起的扫描停在模型给出的登记上"
        );
        prop_assert_eq!(
            self.vll.snapshot().sweep_scanned,
            self.model.scanned,
            "扫描过的登记数与模型一致"
        );
        if !self.model.departed_since_sweep && self.model.suspended_at.is_none() {
            for (position, entry) in self.model.entries.iter().enumerate() {
                prop_assert!(
                    entry.granted || self.model.blocked(position),
                    "无需扫描也没有挂起的扫描时，每个排队的登记都与它之前的某个登记冲突"
                );
            }
        }
        for entry in &self.model.entries {
            prop_assert_eq!(
                self.vll.registration(entry.id),
                Some((entry.key, &entry.payload))
            );
        }
        Ok(())
    }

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
fn snapshot_tracks_admissions_anchoring_advances_and_sweep_suspension() {
    let mut vll = vll_for(&[10, 20, 30]);
    assert_eq!(vll.snapshot(), VllSnapshot::default());

    let head = granted(admit(&mut vll, 10, &[(10, WRITE)], "head"));
    let blocker = granted(admit(&mut vll, 20, &[(20, WRITE)], "blocker"));
    let anchored = admit(&mut vll, 15, &[(20, READ)], "anchored");
    assert_eq!(anchored.key, SortKey::new(21));
    assert!(!anchored.granted);
    let behind_blocker = queued(admit(&mut vll, 30, &[(20, WRITE)], "behind_blocker"));
    let behind_head = queued(admit(&mut vll, 40, &[(10, WRITE)], "behind_head"));

    assert_eq!(
        vll.snapshot(),
        VllSnapshot {
            in_flight: 5,
            queued: 3,
            admitted_granted: 2,
            admitted_queued: 3,
            anchored: 1,
            advanced: 0,
            sweeps: 0,
            sweep_scanned: 0,
            sweep_granted: 0,
            sweep_budget_exhausted: 0,
            sweep_max_scanned: 0,
        }
    );

    let advanced = advance(&mut vll, anchored.id, 25);
    assert!(!advanced.granted);
    assert_eq!(vll.snapshot().advanced, 1);
    assert!(vll.needs_sweep());

    assert_eq!(depart(&mut vll, blocker).granted, None);
    assert!(sweep(&mut vll, 1).is_empty());
    assert_eq!(vll.snapshot().sweeps, 1);
    assert_eq!(vll.snapshot().sweep_scanned, 1);
    assert_eq!(vll.snapshot().sweep_budget_exhausted, 1);
    assert_eq!(vll.snapshot().sweep_max_scanned, 1);

    assert_eq!(sweep(&mut vll, 8), [anchored.id]);
    assert_eq!(depart(&mut vll, anchored.id).granted, None);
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
            admitted_queued: 3,
            anchored: 1,
            advanced: 1,
            sweeps: 3,
            sweep_scanned: 7,
            sweep_granted: 2,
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
