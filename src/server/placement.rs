use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::mem;
use std::path::Path;

use crate::alloc::{self, ThreadHeapGuard};
use crate::runtime::cores::CoreId;

const MPOL_PREFERRED: libc::c_int = 1;

const MAX_NODEMASK_WORDS: usize = 16;
const BITS_PER_WORD: usize = libc::c_ulong::BITS as usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CorePlacement {
    pub(super) cpu: usize,
    pub(super) numa_node: Option<usize>,
    pub(super) multi_node: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CpuTopology {
    cpu: usize,
    numa_node: Option<usize>,
    physical_core: usize,
}

pub(super) fn plan_placements(cores: usize) -> Vec<Option<CorePlacement>> {
    let allowed = allowed_cpus();
    if allowed.is_empty() {
        return vec![None; cores];
    }
    let (candidates, multi_node) = discover_topology(&allowed, Path::new("/sys/devices/system"));
    select_placements(cores, &candidates, multi_node)
        .into_iter()
        .map(Some)
        .collect()
}

impl CorePlacement {
    pub(super) fn apply(self, core: CoreId) -> Option<ThreadHeapGuard> {
        if let Err(error) = pin_current_thread(self.cpu) {
            tracing::warn!(%core, cpu = self.cpu, %error, "无法绑核");
        }
        let node = self.numa_node?;
        if let Err(error) = set_preferred_numa_node(node) {
            tracing::warn!(%core, cpu = self.cpu, node, %error, "无法设置 NUMA 内存策略");
        }
        Some(alloc::bind_current_thread(node, self.multi_node))
    }
}

fn discover_topology(allowed: &[usize], sys_system: &Path) -> (Vec<CpuTopology>, bool) {
    let (cpu_to_node, node_count) = read_numa_nodes(&sys_system.join("node"));
    let cpu_root = sys_system.join("cpu");
    let candidates = allowed
        .iter()
        .copied()
        .map(|cpu| {
            let siblings_path = cpu_root
                .join(format!("cpu{cpu}"))
                .join("topology/thread_siblings_list");
            let physical_core = fs::read_to_string(siblings_path)
                .ok()
                .and_then(|text| parse_cpu_list(&text))
                .and_then(|siblings| siblings.into_iter().min())
                .unwrap_or(cpu);
            CpuTopology {
                cpu,
                numa_node: cpu_to_node.get(&cpu).copied(),
                physical_core,
            }
        })
        .collect();
    (candidates, node_count > 1)
}

fn read_numa_nodes(node_root: &Path) -> (BTreeMap<usize, usize>, usize) {
    let Ok(entries) = fs::read_dir(node_root) else {
        return (BTreeMap::new(), 0);
    };
    let mut cpu_to_node = BTreeMap::new();
    let mut node_count = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(node) = name
            .to_str()
            .and_then(|text| text.strip_prefix("node"))
            .and_then(|digits| digits.parse::<usize>().ok())
        else {
            continue;
        };
        node_count += 1;
        let Ok(list) = fs::read_to_string(entry.path().join("cpulist")) else {
            continue;
        };
        if let Some(cpus) = parse_cpu_list(&list) {
            for cpu in cpus {
                cpu_to_node.insert(cpu, node);
            }
        }
    }
    (cpu_to_node, node_count)
}

fn parse_cpu_list(text: &str) -> Option<Vec<usize>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Some(Vec::new());
    }
    let mut cpus = Vec::new();
    for segment in trimmed.split(',') {
        match segment.split_once('-') {
            None => cpus.push(segment.parse::<usize>().ok()?),
            Some((start, end)) => {
                let start: usize = start.parse().ok()?;
                let end: usize = end.parse().ok()?;
                if start > end {
                    return None;
                }
                cpus.extend(start..=end);
            }
        }
    }
    Some(cpus)
}

fn select_placements(
    cores: usize,
    candidates: &[CpuTopology],
    multi_node: bool,
) -> Vec<CorePlacement> {
    if cores == 0 || candidates.is_empty() {
        return Vec::new();
    }
    let mut sorted = candidates.to_vec();
    sorted.sort_unstable_by_key(|item| item.cpu);

    let mut sibling_counts: BTreeMap<(Option<usize>, usize), usize> = BTreeMap::new();
    let mut ranked: Vec<(usize, CpuTopology)> = sorted
        .into_iter()
        .map(|item| {
            let rank = sibling_counts
                .entry((item.numa_node, item.physical_core))
                .or_insert(0);
            let current = *rank;
            *rank += 1;
            (current, item)
        })
        .collect();

    let node_key = |node: Option<usize>| match node {
        Some(id) => (0_u8, id),
        None => (1_u8, 0),
    };
    ranked.sort_unstable_by_key(|&(smt_rank, item)| {
        (
            smt_rank,
            node_key(item.numa_node),
            item.physical_core,
            item.cpu,
        )
    });
    ranked.truncate(cores.min(ranked.len()));
    ranked.sort_unstable_by_key(|&(smt_rank, item)| {
        (
            node_key(item.numa_node),
            smt_rank,
            item.physical_core,
            item.cpu,
        )
    });

    (0..cores)
        .map(|index| {
            let (_, chosen) = ranked[index % ranked.len()];
            CorePlacement {
                cpu: chosen.cpu,
                numa_node: chosen.numa_node,
                multi_node,
            }
        })
        .collect()
}

fn allowed_cpus() -> Vec<usize> {
    let mut set = empty_cpu_set();
    if unsafe { libc::sched_getaffinity(0, mem::size_of_val(&set), &mut set) } != 0 {
        tracing::warn!(error = %io::Error::last_os_error(), "取不到可用的 CPU，各核不绑核");
        return Vec::new();
    }
    (0..libc::CPU_SETSIZE as usize)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect()
}

fn pin_current_thread(cpu: usize) -> io::Result<()> {
    let mut set = empty_cpu_set();
    unsafe { libc::CPU_SET(cpu, &mut set) };
    if unsafe { libc::sched_setaffinity(0, mem::size_of_val(&set), &set) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn empty_cpu_set() -> libc::cpu_set_t {
    unsafe { mem::zeroed() }
}

fn encode_nodemask(
    node: usize,
) -> io::Result<([libc::c_ulong; MAX_NODEMASK_WORDS], libc::c_ulong)> {
    let word_index = node / BITS_PER_WORD;
    if word_index >= MAX_NODEMASK_WORDS {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    let mut mask = [0 as libc::c_ulong; MAX_NODEMASK_WORDS];
    mask[word_index] = (1 as libc::c_ulong) << (node % BITS_PER_WORD);
    let words_used = word_index + 1;
    let maxnode = (words_used * BITS_PER_WORD + 1) as libc::c_ulong;
    Ok((mask, maxnode))
}

fn set_preferred_numa_node(node: usize) -> io::Result<()> {
    let (mask, maxnode) = encode_nodemask(node)?;
    let outcome = unsafe {
        libc::syscall(
            libc::SYS_set_mempolicy,
            MPOL_PREFERRED,
            mask.as_ptr(),
            maxnode,
        )
    };
    if outcome == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::process;

    use super::{
        BITS_PER_WORD, CorePlacement, CpuTopology, discover_topology, encode_nodemask,
        parse_cpu_list, select_placements,
    };

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!("phantasm-numa-{}-{tag}", process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn sysfs_discovery_reads_sparse_numa_nodes_and_smt_siblings_and_degrades_when_missing() {
        let dir = TempDir::new("sysfs");
        let root = &dir.0;
        fs::create_dir_all(root.join("node/node0")).unwrap();
        fs::create_dir_all(root.join("node/node2")).unwrap();
        fs::write(root.join("node/online"), "0,2\n").unwrap();
        fs::write(root.join("node/node0/cpulist"), "0,4\n").unwrap();
        fs::write(root.join("node/node2/cpulist"), "2,6\n").unwrap();

        for (cpu, siblings) in [(0, "0,4\n"), (4, "0,4\n"), (2, "2,6\n"), (6, "2,6\n")] {
            let topo = root.join(format!("cpu/cpu{cpu}/topology"));
            fs::create_dir_all(&topo).unwrap();
            fs::write(topo.join("thread_siblings_list"), siblings).unwrap();
        }

        let (candidates, multi_node) = discover_topology(&[0, 2, 4, 6], root);
        assert!(multi_node);
        assert_eq!(
            candidates,
            [
                CpuTopology {
                    cpu: 0,
                    numa_node: Some(0),
                    physical_core: 0,
                },
                CpuTopology {
                    cpu: 2,
                    numa_node: Some(2),
                    physical_core: 2,
                },
                CpuTopology {
                    cpu: 4,
                    numa_node: Some(0),
                    physical_core: 0,
                },
                CpuTopology {
                    cpu: 6,
                    numa_node: Some(2),
                    physical_core: 2,
                },
            ]
        );

        let empty = TempDir::new("no-numa");
        let (degraded, single) = discover_topology(&[1, 3], &empty.0);
        assert!(!single);
        assert_eq!(
            degraded,
            [
                CpuTopology {
                    cpu: 1,
                    numa_node: None,
                    physical_core: 1,
                },
                CpuTopology {
                    cpu: 3,
                    numa_node: None,
                    physical_core: 3,
                },
            ]
        );
    }

    #[test]
    fn cpu_lists_parse_ranges_singletons_and_reject_invalid_syntax() {
        assert_eq!(parse_cpu_list("\n"), Some(Vec::new()));
        assert_eq!(parse_cpu_list("7\n"), Some(vec![7]));
        assert_eq!(
            parse_cpu_list("0-3,8,10-12\n"),
            Some(vec![0, 1, 2, 3, 8, 10, 11, 12])
        );
        assert_eq!(parse_cpu_list("5-2"), None);
        assert_eq!(parse_cpu_list("cpu0"), None);
    }

    #[test]
    fn placement_prefers_physical_cores_packs_nodes_and_clusters_core_ids_by_node() {
        let topology = [
            CpuTopology {
                cpu: 0,
                numa_node: Some(0),
                physical_core: 0,
            },
            CpuTopology {
                cpu: 1,
                numa_node: Some(0),
                physical_core: 1,
            },
            CpuTopology {
                cpu: 2,
                numa_node: Some(1),
                physical_core: 2,
            },
            CpuTopology {
                cpu: 3,
                numa_node: Some(1),
                physical_core: 3,
            },
            CpuTopology {
                cpu: 4,
                numa_node: Some(0),
                physical_core: 0,
            },
            CpuTopology {
                cpu: 5,
                numa_node: Some(0),
                physical_core: 1,
            },
            CpuTopology {
                cpu: 6,
                numa_node: Some(1),
                physical_core: 2,
            },
            CpuTopology {
                cpu: 7,
                numa_node: Some(1),
                physical_core: 3,
            },
        ];
        let cpus_of = |cores| {
            select_placements(cores, &topology, true)
                .into_iter()
                .map(|placement| (placement.cpu, placement.numa_node))
                .collect::<Vec<_>>()
        };

        assert_eq!(cpus_of(2), [(0, Some(0)), (1, Some(0))]);
        assert_eq!(
            cpus_of(4),
            [(0, Some(0)), (1, Some(0)), (2, Some(1)), (3, Some(1))]
        );
        assert_eq!(
            cpus_of(6),
            [
                (0, Some(0)),
                (1, Some(0)),
                (4, Some(0)),
                (5, Some(0)),
                (2, Some(1)),
                (3, Some(1)),
            ]
        );
    }

    #[test]
    fn placement_groups_interleaved_socket_numbering_by_numa_node() {
        let topology: Vec<_> = (0..8)
            .map(|cpu| CpuTopology {
                cpu,
                numa_node: Some(cpu % 2),
                physical_core: cpu,
            })
            .collect();

        let chosen: Vec<_> = select_placements(6, &topology, true)
            .into_iter()
            .map(|CorePlacement { cpu, numa_node, .. }| (cpu, numa_node))
            .collect();
        assert_eq!(
            chosen,
            [
                (0, Some(0)),
                (2, Some(0)),
                (4, Some(0)),
                (6, Some(0)),
                (1, Some(1)),
                (3, Some(1)),
            ]
        );
    }

    #[test]
    fn placement_wraps_around_when_cores_exceed_allowed_cpus() {
        let topology = [
            CpuTopology {
                cpu: 2,
                numa_node: None,
                physical_core: 2,
            },
            CpuTopology {
                cpu: 6,
                numa_node: None,
                physical_core: 6,
            },
        ];
        let cpus: Vec<_> = select_placements(5, &topology, false)
            .into_iter()
            .map(|placement| placement.cpu)
            .collect();
        assert_eq!(cpus, [2, 6, 2, 6, 2]);
    }

    #[test]
    fn nodemask_preserves_boundary_bits_for_kernel_get_nodes() {
        let (mask0, max0) = encode_nodemask(0).unwrap();
        assert_eq!(mask0[0], 1);
        assert_eq!(max0 as usize, BITS_PER_WORD + 1);

        let last_in_first_word = BITS_PER_WORD - 1;
        let (mask_end, max_end) = encode_nodemask(last_in_first_word).unwrap();
        assert_eq!(mask_end[0], 1 << last_in_first_word);
        assert_eq!(max_end as usize, BITS_PER_WORD + 1);

        let (mask_next, max_next) = encode_nodemask(BITS_PER_WORD).unwrap();
        assert_eq!(mask_next[0], 0);
        assert_eq!(mask_next[1], 1);
        assert_eq!(max_next as usize, 2 * BITS_PER_WORD + 1);
    }
}
