//! Read-only discovery of the mechanism that bounds delegated runs.
//!
//! Discovery reads the cgroup filesystem and asks the user manager what it
//! already reports. It creates no cgroup, starts no probe and writes no file,
//! so status can name the mechanism, its pool and its limits without changing
//! the host it describes.

use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

/// A query answers within this bound, so a stalled manager leaves status
/// reporting the lower mechanisms instead of hanging.
const QUERY_TIMEOUT: Duration = Duration::from_secs(1);

/// Test seam: names the file read in place of `/proc/self/cgroup`.
pub const PROC_SELF_CGROUP_VARIABLE: &str = "AGENT_DELEGATE_PROC_SELF_CGROUP";
/// Test seam: names the cgroup filesystem root read in place of
/// `/sys/fs/cgroup`.
const CGROUP_ROOT_VARIABLE: &str = "AGENT_DELEGATE_CGROUP_ROOT";

/// How this host bounds delegated runs, strongest first.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Mechanism {
    /// The user manager answers and the slice carries a readable MemoryMax.
    Systemd,
    /// A delegated cgroup v2 subtree can hold per-run leaves.
    Cgroup,
    /// The enclosing cgroup's MemoryMax bounds everything inside it.
    Accounting,
    /// Only the cooperative ledger is available.
    Ledger,
}

impl Mechanism {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Systemd => "systemd",
            Self::Cgroup => "cgroup",
            Self::Accounting => "accounting",
            Self::Ledger => "ledger",
        }
    }

    /// Whether this mechanism can enforce a limit on one run.
    pub fn enforces_per_run_limits(self) -> bool {
        matches!(self, Self::Systemd | Self::Cgroup)
    }
}

/// Why a stronger mechanism than the selected one cannot bind this host.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum RejectionReason {
    /// The user manager did not answer within the query bound.
    ManagerUnavailable,
    /// The manager answered but reports no slice control group.
    SliceNotCreated,
    /// The slice's MemoryMax is unreadable or still `max`.
    SliceLimitUnreadable,
    /// A launch's scope preparation failed after discovery selected systemd.
    ScopeUnavailable,
    /// No delegated subtree is configured.
    SubtreeNotConfigured,
    /// This process has no unified cgroup v2 entry.
    NoUnifiedCgroup,
    /// No cgroup at or above this process carries a finite MemoryMax.
    NoEnclosingLimit,
    /// The enclosing cgroup's MemoryMax cannot be read.
    EnclosingUnreadable,
}

impl RejectionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ManagerUnavailable => "manager-unavailable",
            Self::SliceNotCreated => "slice-not-created",
            Self::SliceLimitUnreadable => "slice-limit-unreadable",
            Self::ScopeUnavailable => "scope-unavailable",
            Self::SubtreeNotConfigured => "subtree-not-configured",
            Self::NoUnifiedCgroup => "no-unified-cgroup",
            Self::NoEnclosingLimit => "no-enclosing-limit",
            Self::EnclosingUnreadable => "enclosing-unreadable",
        }
    }
}

/// A stronger mechanism that discovery rejected, with a fixed reason category.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct Rejection {
    pub mechanism: Mechanism,
    pub reason: RejectionReason,
}

/// What kind of pool bounds the runs.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum PoolKind {
    SystemdSlice,
    Subtree,
    EnclosingCgroup,
    Ledger,
}

/// Where the pool's capacity figure came from.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum CapacitySource {
    SystemdSlice,
    DelegatedSubtree,
    EnclosingCgroup,
    Unknown,
}

/// The pool and the source of its capacity.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct Pool {
    pub kind: PoolKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub source: CapacitySource,
}

/// Pressure readings from the pool's own pressure files.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub struct Pressure {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_avg10: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub some_avg10: Option<f64>,
}

/// The pool's memory limit, throttle, counters and pressure. A counter that
/// cannot be read is absent, never zero: its reader decides what an absent
/// figure means.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub struct MemoryFacts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inactive_file_bytes: Option<u64>,
    /// `current_bytes` less `inactive_file_bytes`, the reclaimable share; the
    /// whole current when the stat file leaves it unread.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_set_bytes: Option<u64>,
    pub pressure: Pressure,
}

/// The pool's CPU quota and pressure.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub struct CpuFacts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pressure_some_avg10: Option<f64>,
}

/// The strongest mechanism this host can verify, with the stronger ones it
/// rejected.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct Capacity {
    pub mechanism: Mechanism,
    pub rejected: Vec<Rejection>,
    pub pool: Pool,
    pub memory: MemoryFacts,
    pub cpu: CpuFacts,
}

impl Capacity {
    /// The mechanism's pool, capacity source and limits, the budget it leaves
    /// admission, the working set, the runs' holds and whether a per-run limit
    /// is enforced.
    pub fn render_memory(&self, runs: usize, held_bytes: u64, budget_bytes: Option<u64>) -> String {
        let budget =
            budget_bytes.map_or_else(String::new, |bytes| format!(", budget {}", gib(bytes)));
        let mut line = match self.mechanism {
            Mechanism::Systemd => format!(
                "memory: systemd in {}: limit {} (systemd slice){}{budget}; working set {}",
                self.pool.path.as_deref().unwrap_or("no control group"),
                self.limit(),
                self.high(),
                self.working_set(),
            ),
            Mechanism::Cgroup => format!(
                "memory: cgroup in delegated subtree {}: limit {} (delegated subtree){}{budget}; working set {}",
                self.pool.path.as_deref().unwrap_or("not configured"),
                self.limit(),
                self.high(),
                self.working_set(),
            ),
            Mechanism::Accounting => format!(
                "memory: accounting in the enclosing cgroup {} (no user systemd manager; no delegated subtree): limit {} (enclosing cgroup){}{budget}; working set {}",
                self.pool.path.as_deref().unwrap_or("unknown"),
                self.limit(),
                self.high(),
                self.working_set(),
            ),
            Mechanism::Ledger => format!(
                "memory: ledger: no user systemd manager, no delegated subtree and no enclosing cgroup limit; capacity unknown{budget}; working set unknown; {}; per-run limits not enforced",
                self.pressure(),
            ),
        };
        if self.mechanism != Mechanism::Ledger {
            line.push_str(&format!("; {}", self.pressure()));
        }
        let noun = if runs == 1 { "run" } else { "runs" };
        line.push_str(&format!(
            "; {runs} live {noun} hold {} more",
            gib(held_bytes)
        ));
        if self.mechanism != Mechanism::Ledger {
            line.push_str(if self.mechanism.enforces_per_run_limits() {
                "; per-run limits available"
            } else {
                "; per-run limits not enforced"
            });
        }
        line
    }

    /// The pool's CPU quota and pressure, or that neither is readable.
    pub fn render_cpu(&self) -> String {
        let capacity = self.cpu.cpus.map_or_else(
            || "capacity unknown (no readable cpu.max)".to_owned(),
            |cpus| format!("{cpus:.2} CPUs (cgroup cpu.max)"),
        );
        let pressure = self.cpu.pressure_some_avg10.map_or_else(
            || "pressure unknown".to_owned(),
            |value| format!("pressure some avg10 {value:.1}%"),
        );
        format!("cpu: {capacity}; {pressure}")
    }

    fn limit(&self) -> String {
        self.memory
            .limit_bytes
            .map_or_else(|| "unknown".to_owned(), gib)
    }

    fn high(&self) -> String {
        self.memory
            .high_bytes
            .map_or_else(String::new, |high| format!(", high {}", gib(high)))
    }

    fn working_set(&self) -> String {
        self.memory
            .working_set_bytes
            .map_or_else(|| "unknown".to_owned(), gib)
    }

    fn pressure(&self) -> String {
        match self.memory.pressure.full_avg10 {
            Some(value) => format!("pressure full avg10 {value:.1}%"),
            None => "pressure unknown".to_owned(),
        }
    }
}

impl Pool {
    fn ledger() -> Self {
        Self {
            kind: PoolKind::Ledger,
            path: None,
            source: CapacitySource::Unknown,
        }
    }
}

/// A byte count in GiB with one decimal.
pub fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

/// Discover the strongest mechanism for `slice` without changing anything.
pub fn discover(slice: &str) -> Capacity {
    match systemd_slice(slice) {
        Ok(facts) => Capacity {
            mechanism: Mechanism::Systemd,
            rejected: Vec::new(),
            pool: Pool {
                kind: PoolKind::SystemdSlice,
                path: Some(facts.path),
                source: CapacitySource::SystemdSlice,
            },
            memory: facts.memory,
            cpu: facts.cpu,
        },
        Err(reason) => fallback(Rejection {
            mechanism: Mechanism::Systemd,
            reason,
        }),
    }
}

/// Discover the strongest mechanism below systemd after a launch's scope
/// preparation failed with `reason`.
pub fn without_systemd(reason: RejectionReason) -> Capacity {
    fallback(Rejection {
        mechanism: Mechanism::Systemd,
        reason,
    })
}

/// The slice's MemoryMax when the user manager reports its control group.
pub fn systemd_enclosing_limit(slice: &str) -> Option<u64> {
    systemd_slice(slice).ok()?.memory.limit_bytes
}

fn fallback(systemd: Rejection) -> Capacity {
    let mut rejected = vec![
        systemd,
        Rejection {
            mechanism: Mechanism::Cgroup,
            reason: RejectionReason::SubtreeNotConfigured,
        },
    ];
    match accounting() {
        Ok((path, memory, cpu)) => Capacity {
            mechanism: Mechanism::Accounting,
            rejected,
            pool: Pool {
                kind: PoolKind::EnclosingCgroup,
                path: Some(path),
                source: CapacitySource::EnclosingCgroup,
            },
            memory,
            cpu,
        },
        Err(reason) => {
            rejected.push(Rejection {
                mechanism: Mechanism::Accounting,
                reason,
            });
            let root = cgroup_root();
            Capacity {
                mechanism: Mechanism::Ledger,
                rejected,
                pool: Pool::ledger(),
                memory: MemoryFacts {
                    pressure: pressure(&root.join("memory.pressure")),
                    ..MemoryFacts::default()
                },
                cpu: CpuFacts {
                    pressure_some_avg10: pressure(&root.join("cpu.pressure")).some_avg10,
                    ..CpuFacts::default()
                },
            }
        }
    }
}

struct SliceFacts {
    path: String,
    memory: MemoryFacts,
    cpu: CpuFacts,
}

fn systemd_slice(slice: &str) -> std::result::Result<SliceFacts, RejectionReason> {
    let deadline = Instant::now() + QUERY_TIMEOUT;
    let mut command = Command::new("systemctl");
    command.args([
        "--user",
        "show",
        "--property=ControlGroup",
        "--value",
        slice,
    ]);
    let output = crate::user_unit::probe(&mut command, deadline)
        .map_err(|_| RejectionReason::ManagerUnavailable)?;
    if !output.status.success() {
        return Err(RejectionReason::ManagerUnavailable);
    }
    let path = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_owned)
        .ok_or(RejectionReason::SliceNotCreated)?;
    let path = if path.starts_with('/') {
        path
    } else {
        format!("/{path}")
    };
    let root = cgroup_root();
    let dir = root.join(path.trim_start_matches('/'));
    let limit = match memory_max(&dir) {
        Ok(Some(limit)) => limit,
        _ => return Err(RejectionReason::SliceLimitUnreadable),
    };
    let limit = effective_limit(&dir, &root)
        .map_err(|()| RejectionReason::SliceLimitUnreadable)?
        .unwrap_or(limit);
    Ok(SliceFacts {
        memory: memory_facts(&dir, Some(limit)),
        cpu: cpu_facts(&dir),
        path,
    })
}

fn accounting() -> std::result::Result<(String, MemoryFacts, CpuFacts), RejectionReason> {
    let relative = self_cgroup().ok_or(RejectionReason::NoUnifiedCgroup)?;
    let root = cgroup_root();
    let start = root.join(relative.trim_start_matches('/'));
    if !start.starts_with(&root) {
        return Err(RejectionReason::NoUnifiedCgroup);
    }
    let mut current = start.as_path();
    loop {
        match memory_max(current) {
            Ok(Some(limit)) => {
                let limit = effective_limit(current, &root)
                    .map_err(|()| RejectionReason::EnclosingUnreadable)?
                    .unwrap_or(limit);
                let path = current
                    .strip_prefix(&root)
                    .ok()
                    .map(|path| format!("/{}", path.display()))
                    .filter(|path| path != "/")
                    .unwrap_or_else(|| "/".to_owned());
                return Ok((path, memory_facts(current, Some(limit)), cpu_facts(current)));
            }
            Ok(None) => {}
            Err(()) => return Err(RejectionReason::EnclosingUnreadable),
        }
        if current == root {
            return Err(RejectionReason::NoEnclosingLimit);
        }
        current = current
            .parent()
            .filter(|path| path.starts_with(&root))
            .ok_or(RejectionReason::NoEnclosingLimit)?;
    }
}

fn cgroup_root() -> PathBuf {
    std::env::var_os(CGROUP_ROOT_VARIABLE)
        .filter(|value| !value.is_empty())
        .map_or_else(|| PathBuf::from("/sys/fs/cgroup"), PathBuf::from)
}

fn self_cgroup() -> Option<String> {
    let path = std::env::var_os(PROC_SELF_CGROUP_VARIABLE)
        .filter(|value| !value.is_empty())
        .map_or_else(|| PathBuf::from("/proc/self/cgroup"), PathBuf::from);
    fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(|path| path.trim().to_owned())
}

fn memory_max(cgroup: &Path) -> std::result::Result<Option<u64>, ()> {
    let text = match fs::read_to_string(cgroup.join("memory.max")) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(()),
    };
    let text = text.trim();
    if text == "max" {
        return Ok(None);
    }
    text.parse::<u64>().map(Some).map_err(|_| ())
}

/// The smallest finite `memory.max` from `start` up to `root`, so a selected
/// pool never reports more capacity than a visible ancestor enforces. A
/// missing file is an unbounded cgroup; an unreadable or malformed one leaves
/// the clamp unknown.
fn effective_limit(start: &Path, root: &Path) -> std::result::Result<Option<u64>, ()> {
    if !start.starts_with(root) {
        return Err(());
    }
    let mut cap = None;
    let mut current = start;
    loop {
        if let Some(limit) = memory_max(current)? {
            cap = Some(cap.map_or(limit, |value: u64| value.min(limit)));
        }
        if current == root {
            return Ok(cap);
        }
        current = current
            .parent()
            .filter(|path| path.starts_with(root))
            .ok_or(())?;
    }
}

fn memory_facts(cgroup: &Path, limit: Option<u64>) -> MemoryFacts {
    let high = match fs::read_to_string(cgroup.join("memory.high")) {
        Ok(text) if text.trim() == "max" => None,
        Ok(text) => text.trim().parse::<u64>().ok(),
        Err(_) => None,
    };
    let current = read_u64(&cgroup.join("memory.current"));
    let inactive_file = fs::read_to_string(cgroup.join("memory.stat"))
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next()? == "inactive_file")
                    .then(|| fields.next()?.parse::<u64>().ok())
                    .flatten()
            })
        });
    let working_set = current.map(|current| current.saturating_sub(inactive_file.unwrap_or(0)));
    MemoryFacts {
        limit_bytes: limit,
        high_bytes: high,
        current_bytes: current,
        inactive_file_bytes: inactive_file,
        working_set_bytes: working_set,
        pressure: pressure(&cgroup.join("memory.pressure")),
    }
}

fn cpu_facts(cgroup: &Path) -> CpuFacts {
    let max = fs::read_to_string(cgroup.join("cpu.max"))
        .ok()
        .map(|text| text.trim().to_owned())
        .filter(|text| text != "max");
    let cpus = max.as_deref().and_then(cpu_max_cpus);
    CpuFacts {
        max,
        cpus,
        pressure_some_avg10: pressure(&cgroup.join("cpu.pressure")).some_avg10,
    }
}

fn cpu_max_cpus(text: &str) -> Option<f64> {
    let mut fields = text.split_whitespace();
    let quota = fields.next()?;
    let period = fields.next()?.parse::<u64>().ok()?;
    if quota == "max" || period == 0 {
        return None;
    }
    let quota = quota.parse::<u64>().ok()?;
    Some(quota as f64 / period as f64)
}

fn pressure(path: &Path) -> Pressure {
    let Ok(text) = fs::read_to_string(path) else {
        return Pressure::default();
    };
    let average = |key: &str| {
        text.lines()
            .find(|line| line.starts_with(&format!("{key} ")))?
            .split_whitespace()
            .find_map(|field| field.strip_prefix("avg10="))
            .and_then(|value| value.parse::<f64>().ok())
    };
    Pressure {
        full_avg10: average("full"),
        some_avg10: average("some"),
    }
}

fn read_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}
