//! VLL 单次操作的代价：由键哈希给出访问集；在队尾准入；从队首离开；判定队尾能否授予。
//!
//! 访问集取 1 到 3 个随机键，读多写少；桶数取 2^16。准入与离开分阶段计时：每轮在空 VLL 的队尾
//! 准入 64 个登记，再按准入次序全部离开。

use std::hint::black_box;
use std::time::{Duration, Instant};

use phantasm::vll::{AccessIndices, Mode, SortKey, Vll};

const BUCKET_BITS: u32 = 16;
const OUTSTANDING: usize = 64;
const SAMPLES: usize = 4096;
const MEASUREMENT: Duration = Duration::from_millis(500);

fn main() {
    let hashes = sample_hashes();
    let vll = Vll::<u64>::new(BUCKET_BITS);
    let accesses: Vec<AccessIndices> = hashes
        .iter()
        .map(|keys| vll.access(keys.iter().copied()))
        .collect();

    report(
        "access from 1-3 hashes",
        nanos_per_operation(|step| {
            black_box(vll.access(black_box(&hashes[step % SAMPLES]).iter().copied()));
        }),
    );

    let (admit, depart) = admit_then_depart(&accesses);
    report("admit at the tail, 0-64 outstanding", admit);
    report("depart the head, 64-0 outstanding", depart);

    let mut vll = Vll::new(BUCKET_BITS);
    for (key, access) in (0..).zip(&accesses[..OUTSTANDING]) {
        vll.admit(SortKey::new(key), access.clone(), key)
            .expect("追加到队尾从不遭到拒绝");
    }
    report(
        "grants_at_tail, 64 outstanding",
        nanos_per_operation(|step| {
            black_box(vll.grants_at_tail(black_box(&accesses[step % SAMPLES])));
        }),
    );
}

/// 每轮在空 VLL 的队尾准入 `OUTSTANDING` 个登记，再按准入次序全部离开，两个阶段分别累计
/// 时间，返回每次准入与每次离开的纳秒数。访问集在计时之外复制好。
fn admit_then_depart(accesses: &[AccessIndices]) -> (f64, f64) {
    let mut vll = Vll::new(BUCKET_BITS);
    let mut ids = Vec::with_capacity(OUTSTANDING);
    let (mut admitting, mut departing) = (Duration::ZERO, Duration::ZERO);
    let mut key = 0;
    let mut rounds = 0;
    let start = Instant::now();
    while start.elapsed() < MEASUREMENT {
        let batch: Vec<AccessIndices> = (0..OUTSTANDING)
            .map(|offset| accesses[(rounds * OUTSTANDING + offset) % SAMPLES].clone())
            .collect();

        let admit_start = Instant::now();
        for access in batch {
            key += 1;
            let admitted = vll
                .admit(SortKey::new(key), access, key)
                .expect("追加到队尾从不遭到拒绝");
            ids.push(admitted.id);
        }
        let depart_start = Instant::now();
        for id in ids.drain(..) {
            black_box(vll.depart(id).expect("登记在途").granted);
        }
        departing += depart_start.elapsed();
        admitting += depart_start - admit_start;
        rounds += 1;
    }
    let operations = (rounds * OUTSTANDING) as f64;
    (
        admitting.as_nanos() as f64 / operations,
        departing.as_nanos() as f64 / operations,
    )
}

/// 每个样本 1 到 3 个键，四分之一写。
fn sample_hashes() -> Vec<Vec<(u64, Mode)>> {
    let mut state: u64 = 0x7068_616e_7461_736d;
    let mut next = move || {
        // splitmix64
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    };
    (0..SAMPLES)
        .map(|_| {
            let keys = 1 + next() % 3;
            (0..keys)
                .map(|_| {
                    let hash = next();
                    let mode = if next() % 4 == 0 {
                        Mode::Exclusive
                    } else {
                        Mode::Shared
                    };
                    (hash, mode)
                })
                .collect()
        })
        .collect()
}

/// 成批反复执行 `operation`，至少持续 `MEASUREMENT`，返回每次的纳秒数。
fn nanos_per_operation(mut operation: impl FnMut(usize)) -> f64 {
    const BATCH: usize = 10_000;
    let start = Instant::now();
    let mut steps = 0;
    while start.elapsed() < MEASUREMENT {
        for _ in 0..BATCH {
            operation(steps);
            steps += 1;
        }
    }
    start.elapsed().as_nanos() as f64 / steps as f64
}

fn report(name: &str, nanos: f64) {
    println!("{name:<38} {nanos:>7.1} ns/op");
}
