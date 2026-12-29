//! CPU affinity and NUMA placement for the services' latency-critical threads.
//!
//! A process declares one NUMA node, the CPU set every non-hot thread may run on
//! (`housekeeping`), and the single CPUs its hot threads own. The topology is read from sysfs so a
//! configuration can be checked against the machine it is about to run on before any thread is
//! moved. All CPUs of one process must lie on one node; the services sharing a ring must choose
//! the same node, which is checked across processes by the affinity validator.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Debug, Display, Formatter};
use std::fs;
#[cfg(target_os = "linux")]
use std::io::{Error as IoError, ErrorKind};
#[cfg(target_os = "linux")]
use std::mem::{size_of, zeroed};
use std::path::Path;
use std::str::FromStr;

use anyhow::{Context, Result, bail, ensure};
pub use core_affinity::CoreId;
#[cfg(target_os = "linux")]
use core_affinity::{get_core_ids, set_for_current};
use serde::Deserialize;
use serde::Deserializer;
use serde::de::Error as DeserializationError;

/// Linux `cpu_set_t` has this many CPUs. Rejecting longer ranges also keeps a bad configuration
/// from allocating an unbounded set before the topology check rejects it.
const MAX_CPU_RANGE_LENGTH: usize = 1024;

/// A NUMA node number, as used by sysfs.
pub type NumaId = u32;

/// A set of logical CPUs, written like `taskset`'s list: `0-3,8,10-12`.
#[derive(Clone, Eq, PartialEq)]
pub struct CpuSet {
    cpus: BTreeSet<CoreId>,
}

impl CpuSet {
    pub fn contains(&self, cpu: CoreId) -> bool {
        self.cpus.contains(&cpu)
    }

    pub fn is_empty(&self) -> bool {
        self.cpus.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = CoreId> + '_ {
        self.cpus.iter().copied()
    }
}

impl FromIterator<CoreId> for CpuSet {
    fn from_iter<T: IntoIterator<Item = CoreId>>(iter: T) -> Self {
        Self {
            cpus: iter.into_iter().collect(),
        }
    }
}

impl FromStr for CpuSet {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let text = text.trim();
        // A CPU list must name at least one CPU.
        ensure!(!text.is_empty(), "the CPU list is empty");
        let mut cpus = BTreeSet::new();
        for part in text.split(',') {
            let part = part.trim();
            // Empty items such as "0,,1" are configuration mistakes.
            ensure!(!part.is_empty(), "the CPU list has an empty entry");
            let (start, end) = match part.split_once('-') {
                Some((start, end)) => (parse_cpu(start)?, parse_cpu(end)?),
                None => {
                    let cpu = parse_cpu(part)?;
                    (cpu, cpu)
                }
            };
            // Ranges are written low-to-high.
            ensure!(start <= end, "the CPU range {part} runs backwards");
            let range_length = end
                .checked_sub(start)
                .and_then(|difference| difference.checked_add(1))
                .expect("an ordered inclusive range has a length");
            // Bound one range so a typo cannot allocate an unbounded set.
            ensure!(
                range_length <= MAX_CPU_RANGE_LENGTH,
                "the CPU range {part} is longer than {MAX_CPU_RANGE_LENGTH} CPUs"
            );
            for cpu in start..=end {
                // Listing a CPU twice is a configuration mistake.
                ensure!(
                    cpus.insert(CoreId { id: cpu }),
                    "CPU {cpu} is listed more than once"
                );
            }
        }
        Ok(Self { cpus })
    }
}

fn parse_cpu(text: &str) -> Result<usize> {
    let cpu = text
        .trim()
        .parse::<usize>()
        .with_context(|| format!("{text:?} is not a CPU number"))?;
    Ok(cpu)
}

impl<'de> Deserialize<'de> for CpuSet {
    fn deserialize<DeserializerType: Deserializer<'de>>(
        deserializer: DeserializerType,
    ) -> Result<Self, DeserializerType::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse::<CpuSet>().map_err(DeserializationError::custom)
    }
}

impl Display for CpuSet {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let mut cpus = self.cpus.iter().peekable();
        let mut first_range = true;
        while let Some(start) = cpus.next().copied() {
            let mut end = start.id;
            while let Some(next) = cpus.peek() {
                if next.id != end.wrapping_add(1) {
                    break;
                }
                end = next.id;
                cpus.next();
            }
            if !first_range {
                write!(formatter, ",")?;
            }
            first_range = false;
            if start.id == end {
                write!(formatter, "{}", start.id)?;
            } else {
                write!(formatter, "{}-{}", start.id, end)?;
            }
        }
        Ok(())
    }
}

impl Debug for CpuSet {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("CpuSet")
            .field(&self.to_string())
            .finish()
    }
}

/// The CPUs and SMT sibling links of the machine this process runs on.
#[derive(Clone, Debug)]
pub struct Topology {
    /// NUMA node number -> the online logical CPUs on that node.
    nodes: BTreeMap<NumaId, CpuSet>,
    /// Logical CPU -> the logical CPUs sharing its physical core, including itself.
    siblings: BTreeMap<CoreId, CpuSet>,
    /// CPUs this thread is currently allowed to run on.
    allowed: CpuSet,
}

impl Topology {
    /// Reads the online CPUs and their NUMA nodes and SMT siblings from `/sys`.
    pub fn host() -> Result<Self> {
        read_host_topology(Path::new("/sys"))
    }

    fn node_cpus(&self, node: NumaId) -> Option<&CpuSet> {
        self.nodes.get(&node)
    }

    fn siblings(&self, cpu: CoreId) -> Option<&CpuSet> {
        self.siblings.get(&cpu)
    }
}

#[cfg(target_os = "linux")]
fn read_host_topology(sysfs_root: &Path) -> Result<Topology> {
    let online_path = sysfs_root.join("devices/system/cpu/online");
    let online_text = fs::read_to_string(&online_path)
        .with_context(|| format!("failed to read {}", online_path.display()))?;
    let online = online_text
        .parse::<CpuSet>()
        .with_context(|| format!("invalid online CPU list in {}", online_path.display()))?;
    let node_directory = sysfs_root.join("devices/system/node");
    let mut nodes = BTreeMap::new();
    match fs::read_dir(&node_directory) {
        Ok(entries) => {
            for entry_result in entries {
                let entry = entry_result.with_context(|| {
                    format!("failed to read an entry of {}", node_directory.display())
                })?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                let Some(node) = name
                    .strip_prefix("node")
                    .and_then(|number| number.parse::<NumaId>().ok())
                else {
                    continue;
                };
                let cpulist_path = entry.path().join("cpulist");
                let text = fs::read_to_string(&cpulist_path)
                    .with_context(|| format!("failed to read {}", cpulist_path.display()))?;
                if text.trim().is_empty() {
                    continue;
                }
                let cpus = text
                    .parse::<CpuSet>()
                    .with_context(|| format!("invalid CPU list in {}", cpulist_path.display()))?;
                let cpus: CpuSet = cpus.iter().filter(|cpu| online.contains(*cpu)).collect();
                if !cpus.is_empty() {
                    nodes.insert(node, cpus);
                }
            }
            ensure!(
                !nodes.is_empty(),
                "no NUMA node with CPUs found under {}",
                node_directory.display()
            );
        }
        // Single-socket kernels built with CONFIG_NUMA=n expose no sysfs node directory: treat
        // all online CPUs as NUMA node 0.
        Err(error) if error.kind() == ErrorKind::NotFound => {
            nodes.insert(0, online);
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to read {}", node_directory.display()));
        }
    }

    let mut siblings = BTreeMap::new();
    for cpus in nodes.values() {
        for cpu in cpus.iter() {
            let sibling_path = sysfs_root
                .join("devices/system/cpu")
                .join(format!("cpu{}", cpu.id))
                .join("topology/thread_siblings_list");
            let sibling_text = fs::read_to_string(&sibling_path)
                .with_context(|| format!("failed to read {}", sibling_path.display()))?;
            let sibling_set = sibling_text
                .parse::<CpuSet>()
                .with_context(|| format!("invalid sibling list in {}", sibling_path.display()))?;
            let sibling_path = sibling_path.display();
            let cpu_id = cpu.id;
            // A sibling list must include the CPU it describes.
            ensure!(
                sibling_set.contains(cpu),
                "{sibling_path} does not contain CPU {cpu_id} itself"
            );
            siblings.insert(cpu, sibling_set);
        }
    }
    Ok(Topology {
        nodes,
        siblings,
        allowed: current_thread_cpus()?,
    })
}

#[cfg(not(target_os = "linux"))]
fn read_host_topology(_sysfs_root: &Path) -> Result<Topology> {
    bail!("CPU affinity is only supported on Linux")
}

/// One hot thread's CPU assignment. `name` is only for diagnostics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HotRole {
    pub name: String,
    pub cpu: CoreId,
}

impl HotRole {
    pub fn new(name: &str, cpu: CoreId) -> Self {
        Self {
            name: name.to_owned(),
            cpu,
        }
    }
}

/// One process's affinity layout, as written in its service config.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AffinityLayout {
    pub service: String,
    pub numa_node: NumaId,
    pub housekeeping: CpuSet,
    pub hot_roles: Vec<HotRole>,
}

impl AffinityLayout {
    pub fn new(
        service: &str,
        numa_node: NumaId,
        housekeeping: CpuSet,
        hot_roles: Vec<HotRole>,
    ) -> Self {
        Self {
            service: service.to_owned(),
            numa_node,
            housekeeping,
            hot_roles,
        }
    }
}

/// Checks one process's layout against the host topology.
pub fn validate_layout(topology: &Topology, layout: &AffinityLayout) -> Result<()> {
    // The declared NUMA node must exist on this host.
    let node_cpus = topology.node_cpus(layout.numa_node).with_context(|| {
        format!(
            "{} uses NUMA node {}, which this host does not have",
            layout.service, layout.numa_node
        )
    })?;
    // Housekeeping must leave at least one CPU for non-hot threads.
    ensure!(
        !layout.housekeeping.is_empty(),
        "{} has an empty housekeeping CPU set",
        layout.service
    );
    let service = &layout.service;
    let numa_node = layout.numa_node;
    for cpu in layout.housekeeping.iter() {
        let cpu_id = cpu.id;
        // The process must be allowed to run on its housekeeping CPUs.
        ensure!(
            topology.allowed.contains(cpu),
            "{service}: housekeeping CPU {cpu_id} is outside the current process's allowed CPU set"
        );
        // Housekeeping CPUs must be on the declared node.
        ensure!(
            node_cpus.contains(cpu),
            "{service}: housekeeping CPU {cpu_id} is not on NUMA node {numa_node}"
        );
    }
    let mut role_by_cpu: BTreeMap<CoreId, &HotRole> = BTreeMap::new();
    for role in &layout.hot_roles {
        let role_cpu = role.cpu.id;
        // The process must be allowed to run the hot thread there.
        ensure!(
            topology.allowed.contains(role.cpu),
            "{}: {} CPU {} is outside the current process's allowed CPU set",
            layout.service,
            role.name,
            role_cpu
        );
        // Hot CPUs must also be on the declared node.
        ensure!(
            node_cpus.contains(role.cpu),
            "{}: {} is on CPU {}, which is not on NUMA node {}",
            layout.service,
            role.name,
            role_cpu,
            layout.numa_node
        );
        // A hot CPU cannot also be used by the housekeeping threads.
        ensure!(
            !layout.housekeeping.contains(role.cpu),
            "{}: {} is on CPU {}, which is also in housekeeping",
            layout.service,
            role.name,
            role_cpu
        );
        let siblings = topology.siblings(role.cpu).with_context(|| {
            format!(
                "{}: no sibling topology for {} CPU {}",
                layout.service, role.name, role_cpu
            )
        })?;
        for sibling in siblings.iter() {
            // Housekeeping must not take the hot CPU's SMT sibling either.
            ensure!(
                !layout.housekeeping.contains(sibling),
                "{service}: {role_name} is on CPU {role_cpu}, whose SMT sibling {sibling_id} is in housekeeping",
                role_name = role.name,
                sibling_id = sibling.id
            );
            // Two hot roles sharing a physical core would compete for it.
            if let Some(other) = role_by_cpu.get(&sibling) {
                bail!(
                    "{}: {} is on CPU {}, which shares a physical core with {} CPU {}",
                    layout.service,
                    role.name,
                    role_cpu,
                    other.name,
                    other.cpu.id
                );
            }
        }
        role_by_cpu.insert(role.cpu, role);
    }
    Ok(())
}

/// Checks the layouts of the provider and every strategy on one host. In addition to
/// [`validate_layout`], all processes must use the same NUMA node, no two hot roles may share a
/// physical core, and no hot CPU or its SMT sibling may appear in any process's housekeeping set.
pub fn validate_layouts(topology: &Topology, layouts: &[AffinityLayout]) -> Result<()> {
    for layout in layouts {
        validate_layout(topology, layout)?;
    }
    if let Some(first) = layouts.first() {
        for layout in layouts.iter().skip(1) {
            // Processes that share rings must live on the same NUMA node.
            ensure!(
                layout.numa_node == first.numa_node,
                "{} uses NUMA node {} but {} uses NUMA node {}; processes sharing rings must use the same node",
                first.service,
                first.numa_node,
                layout.service,
                layout.numa_node
            );
        }
    }
    let mut owners: BTreeMap<CoreId, (&AffinityLayout, &HotRole)> = BTreeMap::new();
    for layout in layouts {
        for role in &layout.hot_roles {
            let role_cpu = role.cpu.id;
            let siblings = topology.siblings(role.cpu).with_context(|| {
                format!(
                    "{}: no sibling topology for {} CPU {}",
                    layout.service, role.name, role_cpu
                )
            })?;
            for sibling in siblings.iter() {
                if let Some((other_layout, other_role)) = owners.get(&sibling) {
                    bail!(
                        "{}: {} is on CPU {}, which shares a physical core with {}: {} CPU {}",
                        layout.service,
                        role.name,
                        role_cpu,
                        other_layout.service,
                        other_role.name,
                        other_role.cpu.id
                    );
                }
            }
            owners.insert(role.cpu, (layout, role));
        }
    }
    for layout in layouts {
        let service = &layout.service;
        for owner_layout in layouts {
            for role in &owner_layout.hot_roles {
                let role_cpu = role.cpu.id;
                let siblings = topology.siblings(role.cpu).with_context(|| {
                    format!(
                        "{}: no sibling topology for {} CPU {}",
                        owner_layout.service, role.name, role_cpu
                    )
                })?;
                for sibling in siblings.iter() {
                    // Another process's housekeeping must not occupy a hot CPU's sibling.
                    ensure!(
                        !layout.housekeeping.contains(sibling),
                        "{service}: housekeeping CPU {sibling_id} is the SMT sibling of {owner_service}'s {owner_role} CPU {owner_cpu}",
                        owner_service = owner_layout.service,
                        owner_role = role.name,
                        owner_cpu = role_cpu,
                        sibling_id = sibling.id
                    );
                }
            }
        }
    }
    Ok(())
}

// core_affinity pins the current thread to one core and reports its allowed cores; housekeeping
// needs a multi-CPU mask applied to every existing thread, which it does not expose.
#[cfg(target_os = "linux")]
fn cpu_set_of(cpus: &CpuSet) -> Result<libc::cpu_set_t> {
    let mut set = unsafe { zeroed::<libc::cpu_set_t>() };
    let cpu_count_limit = usize::try_from(libc::CPU_SETSIZE).expect("CPU_SETSIZE is positive");
    for cpu in cpus.iter() {
        let cpu_id = cpu.id;
        // libc's CPU_SET has a fixed CPU_SETSIZE capacity.
        ensure!(
            cpu_id < cpu_count_limit,
            "CPU {cpu_id} is at or beyond CPU_SETSIZE ({cpu_count_limit})"
        );
        unsafe { libc::CPU_SET(cpu_id, &mut set) };
    }
    Ok(set)
}

#[cfg(target_os = "linux")]
fn current_thread_cpus() -> Result<CpuSet> {
    let core_ids =
        get_core_ids().context("failed to read the current thread's allowed CPU cores")?;
    Ok(core_ids.into_iter().collect())
}

#[cfg(target_os = "linux")]
pub fn apply_housekeeping(cpus: &CpuSet) -> Result<()> {
    // An empty set would make every thread unschedulable.
    ensure!(!cpus.is_empty(), "the housekeeping CPU set is empty");
    let set = cpu_set_of(cpus)?;
    let task_directory = Path::new("/proc/self/task");
    for entry_result in fs::read_dir(task_directory)
        .with_context(|| format!("failed to read {}", task_directory.display()))?
    {
        let entry = entry_result
            .with_context(|| format!("failed to read an entry of {}", task_directory.display()))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Ok(thread_id) = name.parse::<libc::pid_t>() else {
            continue;
        };
        let result =
            unsafe { libc::sched_setaffinity(thread_id, size_of::<libc::cpu_set_t>(), &set) };
        if result == 0 {
            continue;
        }
        let error = IoError::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            continue;
        }
        return Err(error).with_context(|| format!("failed to set affinity of thread {thread_id}"));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn apply_housekeeping(_cpus: &CpuSet) -> Result<()> {
    bail!("CPU affinity is only supported on Linux")
}

#[cfg(target_os = "linux")]
pub fn pin_current_thread(cpu: CoreId) -> Result<()> {
    if set_for_current(cpu) {
        Ok(())
    } else {
        bail!("failed to pin the current thread to CPU {}", cpu.id)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pin_current_thread(_cpu: CoreId) -> Result<()> {
    bail!("CPU affinity is only supported on Linux")
}

#[cfg(test)]
mod tests {
    use std::fs::{create_dir_all, write};
    use std::thread;

    use tempfile::tempdir;

    use super::*;

    fn cpu(cpu: usize) -> CoreId {
        CoreId { id: cpu }
    }

    fn cpuset(text: &str) -> CpuSet {
        text.parse().expect("the test CPU list parses")
    }

    fn topology() -> Topology {
        let nodes = BTreeMap::from([(0, cpuset("0-3,8-11")), (1, cpuset("4-7,12-15"))]);
        let mut siblings = BTreeMap::new();
        for (low, high) in [
            (0, 8),
            (1, 9),
            (2, 10),
            (3, 11),
            (4, 12),
            (5, 13),
            (6, 14),
            (7, 15),
        ] {
            let pair = CpuSet::from_iter([cpu(low), cpu(high)]);
            siblings.insert(cpu(low), pair.clone());
            siblings.insert(cpu(high), pair);
        }
        Topology {
            nodes,
            siblings,
            allowed: cpuset("0-15"),
        }
    }

    fn layout(service: &str, hot_cpu: usize, housekeeping: &str) -> AffinityLayout {
        AffinityLayout::new(
            service,
            0,
            cpuset(housekeeping),
            vec![HotRole::new("poller", cpu(hot_cpu))],
        )
    }

    #[test]
    fn cpu_lists_parse_and_format_with_ranges() {
        let set = cpuset("0,2-4,8");
        assert_eq!(
            vec![cpu(0), cpu(2), cpu(3), cpu(4), cpu(8)],
            set.iter().collect::<Vec<_>>()
        );
        assert_eq!("0,2-4,8", set.to_string());
        assert!(set.contains(cpu(3)));
        assert!(!set.contains(cpu(5)));
    }

    #[test]
    fn invalid_cpu_lists_are_refused() {
        for text in ["", "1,", "4-2", "0-1,1-2", "a", "0-2000"] {
            assert!(text.parse::<CpuSet>().is_err(), "{text:?} should not parse");
        }
    }

    #[test]
    fn cpu_sets_deserialize_from_a_string() {
        #[derive(Deserialize)]
        struct Config {
            cpus: CpuSet,
        }

        let config: Config = toml::from_str("cpus = \"1-3\"").expect("the test config parses");
        assert_eq!(cpuset("1-3"), config.cpus);
    }

    #[test]
    fn a_valid_single_layout_is_accepted() {
        let topology = topology();
        validate_layout(&topology, &layout("probe", 0, "2-3,10-11")).expect("the layout is valid");
    }

    #[test]
    fn a_housekeeping_set_must_not_overlap_a_hot_cpu_or_its_sibling() {
        let topology = topology();
        let hot_in_housekeeping = layout("probe", 0, "0,2-3,10-11");
        assert!(validate_layout(&topology, &hot_in_housekeeping).is_err());
        let sibling_in_housekeeping = layout("probe", 0, "2-3,8,10-11");
        assert!(validate_layout(&topology, &sibling_in_housekeeping).is_err());
    }

    #[test]
    fn hot_roles_must_be_on_the_declared_node_and_not_share_a_core() {
        let topology = topology();
        let wrong_node = AffinityLayout::new(
            "probe",
            0,
            cpuset("2-3,10-11"),
            vec![HotRole::new("other", cpu(4))],
        );
        assert!(validate_layout(&topology, &wrong_node).is_err());
        let shared_core = AffinityLayout::new(
            "probe",
            0,
            cpuset("2-3,10-11"),
            vec![
                HotRole::new("first", cpu(0)),
                HotRole::new("second", cpu(8)),
            ],
        );
        assert!(validate_layout(&topology, &shared_core).is_err());
    }

    #[test]
    fn a_layout_must_name_an_existing_node_and_a_nonempty_housekeeping_set() {
        let topology = topology();
        let no_node = AffinityLayout::new("probe", 2, cpuset("0"), Vec::new());
        assert!(validate_layout(&topology, &no_node).is_err());
        let empty = AffinityLayout::new("probe", 0, CpuSet::from_iter([]), Vec::new());
        assert!(validate_layout(&topology, &empty).is_err());
        let wrong_node_housekeeping = layout("probe", 0, "4-7,12-15");
        assert!(validate_layout(&topology, &wrong_node_housekeeping).is_err());
    }

    #[test]
    fn layouts_across_services_must_agree_on_node_and_disjoint_cores() {
        let topology = topology();
        let provider = layout("provider", 0, "2-3,10-11");
        let strategy = layout("strategy", 0, "2-3,10-11");
        assert!(validate_layouts(&topology, &[provider.clone(), strategy]).is_err());

        let other_node = AffinityLayout::new(
            "strategy",
            1,
            cpuset("6-7,14-15"),
            vec![HotRole::new("poller", cpu(4))],
        );
        assert!(validate_layouts(&topology, &[provider.clone(), other_node]).is_err());

        // Use the same node for both but a different physical core.
        let second = AffinityLayout::new(
            "strategy",
            0,
            cpuset("2-3,10-11"),
            vec![HotRole::new("poller", cpu(1))],
        );
        validate_layouts(&topology, &[provider, second]).expect("separate cores are accepted");
    }

    #[test]
    fn other_services_housekeeping_must_not_contain_a_hot_sibling() {
        let topology = topology();
        let provider = layout("provider", 0, "2-3,10-11");
        let strategy = AffinityLayout::new(
            "strategy",
            0,
            cpuset("8,2-3,10-11"),
            vec![HotRole::new("poller", cpu(1))],
        );
        assert!(validate_layouts(&topology, &[provider, strategy]).is_err());
    }

    #[test]
    fn a_layout_must_stay_inside_the_current_allowed_cpu_set() {
        let mut topology = topology();
        topology.allowed = cpuset("2-3,10-11");
        assert!(validate_layout(&topology, &layout("probe", 0, "2-3,10-11")).is_err());
        topology.allowed = cpuset("0-2,8-11");
        assert!(validate_layout(&topology, &layout("probe", 0, "2-3,10-11")).is_err());
    }

    #[test]
    fn a_real_sysfs_tree_is_read_into_the_topology() {
        let root = tempdir().expect("temp dir creation is expected to not fail");
        let online_directory = root.path().join("devices/system/cpu");
        create_dir_all(&online_directory).expect("the fixture directory is created");
        write(online_directory.join("online"), "0-3").expect("the fixture is written");
        for (node, cpulist) in [("node0", "0-1"), ("node1", "2-3")] {
            let directory = root.path().join("devices/system/node").join(node);
            create_dir_all(&directory).expect("the fixture directory is created");
            write(directory.join("cpulist"), cpulist).expect("the fixture is written");
        }
        for (cpu_number, sibling) in [(0, "0,2"), (1, "1,3"), (2, "0,2"), (3, "1,3")] {
            let directory = root
                .path()
                .join("devices/system/cpu")
                .join(format!("cpu{cpu_number}"))
                .join("topology");
            create_dir_all(&directory).expect("the fixture directory is created");
            write(directory.join("thread_siblings_list"), sibling).expect("the fixture is written");
        }
        let topology = read_host_topology(root.path()).expect("the fixture is read");
        assert_eq!(
            cpuset("0-1"),
            *topology.node_cpus(0).expect("node 0 exists")
        );
        assert_eq!(
            cpuset("0,2"),
            *topology.siblings(cpu(0)).expect("CPU 0 has siblings")
        );
    }

    #[test]
    fn a_sysfs_tree_without_numa_nodes_falls_back_to_node_zero() {
        let root = tempdir().expect("temp dir creation is expected to not fail");
        let online_directory = root.path().join("devices/system/cpu");
        create_dir_all(&online_directory).expect("the fixture directory is created");
        write(online_directory.join("online"), "0-1").expect("the fixture is written");
        for (cpu_number, sibling) in [(0, "0"), (1, "1")] {
            let directory = root
                .path()
                .join("devices/system/cpu")
                .join(format!("cpu{cpu_number}"))
                .join("topology");
            create_dir_all(&directory).expect("the fixture directory is created");
            write(directory.join("thread_siblings_list"), sibling).expect("the fixture is written");
        }
        let topology = read_host_topology(root.path()).expect("non-NUMA fixture is read");
        assert_eq!(
            cpuset("0-1"),
            *topology.node_cpus(0).expect("fallback node 0 exists")
        );
        assert_eq!(
            cpuset("0"),
            *topology.siblings(cpu(0)).expect("CPU 0 has siblings")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn applying_the_current_affinity_to_all_threads_is_safe() {
        let allowed = current_thread_cpus().expect("the current affinity is readable");
        apply_housekeeping(&allowed).expect("the current affinity is valid for every thread");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_new_thread_can_be_pinned_to_an_allowed_cpu() {
        let allowed = current_thread_cpus().expect("the current affinity is readable");
        let target = allowed
            .iter()
            .next()
            .expect("the process has at least one CPU");
        let join_result = thread::spawn(move || pin_current_thread(target)).join();
        join_result
            .expect("the pinned thread does not panic")
            .expect("pinning succeeds");
    }
}
