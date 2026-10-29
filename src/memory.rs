use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

pub const DEFAULT_RUN_BYTES: u64 = 6 * GIB;
/// The slice budget unless `memory_total` names another.
pub const DEFAULT_TOTAL_BYTES: u64 = 16 * GIB;
/// The host `MemAvailable` below which a run is refused, unless
/// `memory_host_reserve` names another.
pub const DEFAULT_HOST_RESERVE_BYTES: u64 = 6 * GIB;
/// The slice's MemoryHigh as a percentage of its MemoryMax, unless
/// `memory_high` names a lower one.
pub const DEFAULT_HIGH_PERCENT: u64 = 90;
pub const SLICE: &str = "agent-delegate.slice";
/// Names the slice that memory-scoped runs share in place of [`SLICE`]. Each
/// run's scope and probe unit names begin with the slice's name.
pub const SLICE_VARIABLE: &str = "AGENT_DELEGATE_SLICE";
/// Set non-empty, as in this repository's tests, it makes [`prepare`] refuse
/// [`SLICE`], so no test process sets the operator's slice limits.
pub const TESTING_VARIABLE: &str = "AGENT_DELEGATE_TESTING";
/// The most of a run's request admission charges before the run's scope has
/// grown into it.
pub const FLOOR_BYTES: u64 = GIB;
/// Test seam: names the cgroup filesystem root admission reads the slice's
/// and the runs' `memory.current` beneath, in place of `/sys/fs/cgroup`.
pub const CGROUP_ROOT_VARIABLE: &str = "AGENT_DELEGATE_CGROUP_ROOT";
/// Test seam: names the file read in place of `/proc/meminfo` for the host's
/// `MemAvailable`.
pub const MEMINFO_VARIABLE: &str = "AGENT_DELEGATE_MEMINFO";
/// A per-launch CPU percentage retained beside the memory scope. Swarm
/// controllers set it before dispatch; an absent value adds no CPU quota.
pub const CPU_QUOTA_VARIABLE: &str = "AGENT_DELEGATE_CPU_QUOTA_PERCENT";
/// The words that open a refusal from [`admit`].
pub const ADMISSION_REFUSED: &str = "memory admission refused";
const PROBE_LIMIT_BYTES: u64 = 16 * MIB;

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct MemoryLimit {
    pub requested_bytes: u64,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_quota_percent: Option<u32>,
    /// The slice's MemoryHigh, below `total_bytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_bytes: Option<u64>,
    /// The slice the run's scope joins; absent means [`SLICE`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice: Option<String>,
    /// The host `MemAvailable` below which admission refuses the run;
    /// absent means [`DEFAULT_HOST_RESERVE_BYTES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_reserve_bytes: Option<u64>,
    /// The mechanism selected when the run launched; absent in records
    /// written before mechanisms were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mechanism: Option<crate::capacity::Mechanism>,
    /// The stronger mechanisms launch rejected, with their reason categories.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected: Vec<crate::capacity::Rejection>,
    /// The finite memory limit above the run at launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enclosing_bytes: Option<u64>,
    #[serde(default)]
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup: Option<String>,
    #[serde(default)]
    pub oom_kill: u64,
    #[serde(default)]
    pub oom_kill_observed: bool,
    #[serde(default)]
    pub effective_bytes: Option<u64>,
}

impl MemoryLimit {
    pub fn slice(&self) -> &str {
        self.slice.as_deref().unwrap_or(SLICE)
    }

    /// The one launch warning for a run whose per-run limit was not verified.
    pub fn unenforced_warning(&self, reason: &str) -> String {
        match self.mechanism {
            Some(crate::capacity::Mechanism::Accounting) => format!(
                "per-run memory limit not enforced (accounting): the run shares the enclosing cgroup's {} limit: {reason}",
                self.enclosing_bytes.map_or_else(|| "unknown".to_owned(), gib)
            ),
            Some(crate::capacity::Mechanism::Ledger) => format!(
                "per-run memory limit not enforced (ledger): no mechanism measured or bounded the run: {reason}"
            ),
            Some(mechanism) => format!(
                "per-run memory limit not enforced ({}): no verified per-run bound: {reason}",
                mechanism.as_str()
            ),
            None => format!(
                "per-run memory limit not enforced (unrecorded): no verified per-run bound: {reason}"
            ),
        }
    }

    /// The MemoryHigh `prepare` sets: the recorded one while it sits below
    /// the total, the default share of the total otherwise.
    pub fn effective_high_bytes(&self) -> u64 {
        self.high_bytes
            .filter(|high| *high < self.total_bytes)
            .unwrap_or_else(|| default_high(self.total_bytes))
    }

    /// The unit for `name` beneath this run's slice, without its `.scope`
    /// suffix and within systemd's unit-name limit.
    fn unit(&self, name: &str) -> String {
        let stem = self.slice().trim_end_matches(".slice");
        let unit = crate::user_unit::scope_unit(&format!("{stem}-{name}"));
        unit.trim_end_matches(".scope").to_owned()
    }
}

#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct MemoryObservation {
    pub requested_bytes: u64,
    pub applied: Option<bool>,
    pub effective_bytes: Option<u64>,
    pub oom_kill: Option<u64>,
    pub terminal_reason: Option<String>,
    /// The recorded launch mechanism; null in records written before it.
    pub mechanism: Option<crate::capacity::Mechanism>,
    pub enclosing_bytes: Option<u64>,
}

pub(crate) fn effective_limit(root: &Path, scope: &Path) -> Option<u64> {
    if !scope.starts_with(root)
        || scope
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return None;
    }
    let mut cap = None;
    let mut current = scope;
    loop {
        let text = match fs::read_to_string(current.join("memory.max")) {
            Ok(text) => text,
            Err(error) if current == root && error.kind() == std::io::ErrorKind::NotFound => {
                return cap
            }
            Err(_) => return None,
        };
        if text.trim() != "max" {
            let bytes = text.trim().parse::<u64>().ok()?;
            cap = Some(cap.map_or(bytes, |value: u64| value.min(bytes)));
        }
        if current == root {
            return cap;
        }
        current = current.parent().filter(|path| path.starts_with(root))?;
    }
}

pub fn observe(
    paths: &crate::RunPaths,
    meta: &crate::RunMeta,
    status: Option<i32>,
) -> Option<MemoryObservation> {
    let memory = meta.memory.as_ref()?;
    let retained = fs::read(paths.dir.join("scope-status"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let retained_kills = retained.as_ref().and_then(|value| {
        let count = value["oom_kill"].as_u64()?;
        (count > 0 || value["oom_kill_observed"] == true).then_some(count)
    });
    let kills = (memory.oom_kill_observed || memory.oom_kill > 0).then_some(memory.oom_kill);
    let oom_kill = match (kills, retained_kills) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let effective_bytes = memory.effective_bytes.or_else(|| {
        let root = Path::new("/sys/fs/cgroup");
        effective_limit(
            root,
            &root.join(memory.cgroup.as_ref()?.trim_start_matches('/')),
        )
    });
    let terminal_reason = (status == Some(137) && oom_kill.is_some_and(|count| count > 0)).then(|| {
        format!("memory-limit: effective MemoryMax={}; scope memory.events oom_kill={}; exit status 137",
            effective_bytes.map_or_else(|| "unknown".into(), |bytes| format!("{bytes} bytes")), oom_kill.unwrap())
    });
    Some(MemoryObservation {
        requested_bytes: memory.requested_bytes,
        applied: if memory.applied {
            Some(true)
        } else if memory.unavailable_reason.is_some() {
            Some(false)
        } else {
            None
        },
        effective_bytes,
        oom_kill,
        terminal_reason,
        mechanism: memory.mechanism,
        enclosing_bytes: memory.enclosing_bytes,
    })
}

pub fn parse_size(value: &str) -> Result<u64> {
    let value = value.trim();
    let digits = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let multiple: u64 = match value[digits.len()..].to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "K" | "KIB" => 1024,
        "M" | "MIB" => 1024 * 1024,
        "G" | "GIB" => 1024 * 1024 * 1024,
        _ => bail!("invalid memory size {value:?}; use bytes, K, M, or G"),
    };
    let count: u64 = digits
        .parse()
        .context("memory size needs a positive integer")?;
    let bytes = count
        .checked_mul(multiple)
        .context("memory size is too large")?;
    if bytes == 0 {
        bail!("memory size must be greater than zero");
    }
    Ok(bytes)
}

/// The slice's budget and throttle, and where they came from.
#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct Budget {
    pub slice: String,
    pub total_bytes: u64,
    pub high_bytes: u64,
    /// Whether `memory_total` configured the budget.
    pub configured: bool,
    /// The configured `memory_high` that sat at or above the budget and gave
    /// way to the default share.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_corrected_from: Option<u64>,
    /// The host `MemAvailable` below which a run is refused.
    pub host_reserve_bytes: u64,
}

impl Budget {
    /// One line naming the budget, its source and its throttle.
    pub fn render(&self) -> String {
        let source = if self.configured {
            "configured memory_total"
        } else {
            "default"
        };
        let corrected = self.high_corrected_from.map_or_else(String::new, |high| {
            format!(
                ", configured memory_high {} is not below the budget",
                gib(high)
            )
        });
        format!(
            "{} MemoryMax {} ({source}), MemoryHigh {}{corrected}",
            self.slice,
            gib(self.total_bytes),
            gib(self.high_bytes)
        )
    }
}

/// A byte count in GiB with one decimal.
pub fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / GIB as f64)
}

fn share(total: u64, percent: u64) -> u64 {
    (u128::from(total) * u128::from(percent) / 100) as u64
}

fn default_high(total: u64) -> u64 {
    share(total, DEFAULT_HIGH_PERCENT)
}

/// The slice's MemoryHigh for a `total` budget, from a configured size or
/// percentage. A value at or above the total gives way to the default share,
/// and the configured value is returned beside it.
pub fn high_bytes(total: u64, configured: Option<&str>) -> Result<(u64, Option<u64>)> {
    let Some(configured) = configured else {
        return Ok((default_high(total), None));
    };
    let high = match configured.trim().strip_suffix('%') {
        Some(percent) => {
            let percent: u64 = percent
                .trim()
                .parse()
                .ok()
                .filter(|percent| (1..=100).contains(percent))
                .with_context(|| {
                    format!("invalid memory_high {configured:?}; use a size or 1% to 100%")
                })?;
            share(total, percent)
        }
        None => parse_size(configured)?,
    };
    if high >= total {
        Ok((default_high(total), Some(high)))
    } else {
        Ok((high, None))
    }
}

/// The slice runs share: [`SLICE_VARIABLE`] when set, [`SLICE`] otherwise.
pub fn slice_name() -> Result<String> {
    let Some(slice) = std::env::var_os(SLICE_VARIABLE).filter(|value| !value.is_empty()) else {
        return Ok(SLICE.to_owned());
    };
    let slice = slice
        .into_string()
        .map_err(|_| anyhow::anyhow!("{SLICE_VARIABLE} is not valid UTF-8"))?;
    let valid = slice.strip_suffix(".slice").is_some_and(|stem| {
        !stem.is_empty()
            && stem.split('-').all(|part| {
                !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            })
    });
    if !valid {
        bail!("{SLICE_VARIABLE}={slice:?} is not a slice name such as agent-delegate-test.slice");
    }
    Ok(slice)
}

fn budget_from(config: &crate::config::Config) -> Result<Budget> {
    let configured_total = config.memory_total.as_deref().map(parse_size).transpose()?;
    let total_bytes = configured_total.unwrap_or(DEFAULT_TOTAL_BYTES);
    let (high_bytes, high_corrected_from) = high_bytes(total_bytes, config.memory_high.as_deref())?;
    let host_reserve_bytes = config
        .memory_host_reserve
        .as_deref()
        .map(parse_size)
        .transpose()
        .context("invalid memory_host_reserve")?
        .unwrap_or(DEFAULT_HOST_RESERVE_BYTES);
    Ok(Budget {
        slice: slice_name()?,
        total_bytes,
        high_bytes,
        configured: configured_total.is_some(),
        high_corrected_from,
        host_reserve_bytes,
    })
}

/// The slice budget under the operator's configuration.
pub fn budget() -> Result<Budget> {
    budget_from(&crate::config::load()?)
}

pub fn selected(run: Option<&str>) -> Result<MemoryLimit> {
    let config = crate::config::load()?;
    let budget = budget_from(&config)?;
    let requested = run
        .or(config.memory_max.as_deref())
        .map(parse_size)
        .transpose()?;
    if requested.is_some_and(|bytes| bytes > budget.total_bytes) {
        bail!(
            "per-run memory limit exceeds the shared slice budget of {}",
            gib(budget.total_bytes)
        );
    }
    Ok(MemoryLimit {
        requested_bytes: requested.unwrap_or(DEFAULT_RUN_BYTES.min(budget.total_bytes)),
        total_bytes: budget.total_bytes,
        cpu_quota_percent: selected_cpu_quota()?,
        high_bytes: Some(budget.high_bytes),
        slice: Some(budget.slice),
        host_reserve_bytes: Some(budget.host_reserve_bytes),
        mechanism: None,
        rejected: Vec::new(),
        enclosing_bytes: None,
        applied: false,
        unavailable_reason: None,
        unit: None,
        cgroup: None,
        oom_kill: 0,
        oom_kill_observed: false,
        effective_bytes: None,
    })
}

fn selected_cpu_quota() -> Result<Option<u32>> {
    match std::env::var(CPU_QUOTA_VARIABLE) {
        Err(std::env::VarError::NotPresent) => Ok(None),
        Ok(raw) => {
            let quota: u32 = raw
                .parse()
                .context("CPU quota must be a positive integer percentage")?;
            if quota == 0 {
                bail!("CPU quota must be greater than zero");
            }
            Ok(Some(quota))
        }
        Err(error) => Err(error).context("CPU quota is not UTF-8"),
    }
}

pub(crate) fn verify_cpu_quota(cgroup: &Path, percent: u32) -> Result<()> {
    let text = fs::read_to_string(cgroup.join("cpu.max")).context("read scoped CPU quota")?;
    let mut values = text.split_whitespace();
    let quota = values.next().and_then(|value| value.parse::<u64>().ok());
    let period = values.next().and_then(|value| value.parse::<u64>().ok());
    if values.next().is_some()
        || !matches!((quota, period), (Some(quota), Some(period))
            if quota > 0 && period > 0 && percent > 0
                && u128::from(quota) * 100 <= u128::from(period) * u128::from(percent))
    {
        bail!("scoped CPU quota does not enforce the requested {percent}% limit");
    }
    Ok(())
}

/// The cgroup filesystem root admission reads: [`CGROUP_ROOT_VARIABLE`] when
/// set, `/sys/fs/cgroup` otherwise.
fn cgroup_root() -> PathBuf {
    std::env::var_os(CGROUP_ROOT_VARIABLE)
        .filter(|value| !value.is_empty())
        .map_or_else(|| PathBuf::from("/sys/fs/cgroup"), PathBuf::from)
}

/// The cgroup of the user manager's `slice`, relative to the cgroup root.
/// systemd nests a slice inside the slice of each dash-separated prefix of
/// its name, so `agent-delegate-test.slice` sits in `agent-delegate.slice`,
/// which sits in `agent.slice`.
fn slice_cgroup(slice: &str) -> PathBuf {
    let uid = unsafe { libc::getuid() };
    let mut path = PathBuf::from(format!("user.slice/user-{uid}.slice/user@{uid}.service"));
    let stem = slice.trim_end_matches(".slice");
    for (end, _) in stem
        .match_indices('-')
        .chain(std::iter::once((stem.len(), "")))
    {
        path.push(format!("{}.slice", &stem[..end]));
    }
    path
}

fn memory_current(cgroup: &Path) -> Option<u64> {
    fs::read_to_string(cgroup.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// The slice's `memory.current` at `cgroup`: zero for a slice no scope has
/// created yet, an error naming the failure for one that exists but cannot
/// be read.
fn slice_current(cgroup: &Path) -> std::result::Result<u64, String> {
    let path = cgroup.join("memory.current");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(format!("cannot read {}: {error}", path.display())),
    };
    text.trim()
        .parse()
        .map_err(|_| format!("cannot parse {} {:?}", path.display(), text.trim()))
}

/// What admission charges the runs of one slice.
#[derive(Debug, Clone, Default, Serialize, Eq, PartialEq)]
pub struct Usage {
    /// The slice's `memory.current`; zero for a slice no scope has created
    /// yet, and for one that cannot be read.
    pub slice_bytes: u64,
    /// Why an existing slice's `memory.current` could not be read. Admission
    /// refuses while it is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slice_unreadable: Option<String>,
    /// The store's live runs in the slice and its launches that hold a
    /// reservation for one.
    pub runs: usize,
    /// What their floors add beyond their scopes' current use.
    pub floor_bytes: u64,
}

impl Usage {
    /// The slice's use plus the runs' floors.
    pub fn charged_bytes(&self) -> u64 {
        self.slice_bytes + self.floor_bytes
    }
}

/// A run's floor: the part of its request admission charges before the run
/// has grown into it.
fn floor(requested: u64) -> u64 {
    requested.min(FLOOR_BYTES)
}

/// The use of `slice` and the floors of `store`'s live runs in it, with
/// cgroups read beneath `root`. A live run has no exit record and a live
/// supervisor. It adds `max(0, floor - scope use)`, and its whole floor when
/// its scope cgroup is unrecorded or cannot be read. A reservation whose
/// launcher is alive adds its whole floor until its run is live; one whose
/// launcher is gone is stale and adds nothing. `reap` removes stale
/// reservations; status reads with it unset so it writes nothing.
fn usage_in(store: &crate::RunStore, slice: &str, root: &Path, reap: bool) -> Result<Usage> {
    let (slice_bytes, slice_unreadable) = match slice_current(&root.join(slice_cgroup(slice))) {
        Ok(bytes) => (bytes, None),
        Err(reason) => (0, Some(reason)),
    };
    let mut usage = Usage {
        slice_bytes,
        slice_unreadable,
        ..Usage::default()
    };
    let mut live = std::collections::HashSet::new();
    for paths in store.list_paths()? {
        if !matches!(paths.read_exit_stored(), Ok(None)) {
            continue;
        }
        let Ok(meta) = paths.read_meta() else {
            continue;
        };
        let Some(memory) = meta.memory.as_ref() else {
            continue;
        };
        let (Some(pid), Some(start)) = (meta.supervisor_pid, meta.supervisor_start_time_ticks)
        else {
            continue;
        };
        if meta.codex_daemon.is_some()
            || meta.hosted.is_some()
            || memory.slice() != slice
            || !crate::process::recorded_process_alive(pid, start)
        {
            continue;
        }
        let current = memory
            .cgroup
            .as_deref()
            .and_then(|cgroup| memory_current(&root.join(cgroup.trim_start_matches('/'))))
            .unwrap_or(0);
        usage.runs += 1;
        usage.floor_bytes += floor(memory.requested_bytes).saturating_sub(current);
        live.insert(paths.handle);
    }
    #[cfg(test)]
    tests::between_scans(store);
    let entries = match fs::read_dir(reservations_dir(store)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(usage),
        Err(error) => return Err(error).context("read memory reservations"),
    };
    for entry in entries {
        let path = entry.context("read memory reservation entry")?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let Some(pending) = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Pending>(&bytes).ok())
        else {
            continue;
        };
        if !crate::process::recorded_process_alive(pending.pid, pending.start_time_ticks) {
            if reap {
                let _ = fs::remove_file(&path);
            }
            continue;
        }
        if pending.slice != slice || live.contains(&pending.handle) {
            continue;
        }
        usage.runs += 1;
        usage.floor_bytes += floor(pending.requested_bytes);
    }
    Ok(usage)
}

/// A launch's claim on its slice from admission until its run is live.
#[derive(Debug, Deserialize, Serialize)]
struct Pending {
    handle: String,
    slice: String,
    requested_bytes: u64,
    /// The launching process, whose exit makes the reservation stale.
    pid: u32,
    start_time_ticks: u64,
}

fn reservations_dir(store: &crate::RunStore) -> PathBuf {
    store.root().join("memory-reservations")
}

/// The store's admission lock. One launch at a time holds it from reading
/// what admission charges until its reservation is written, so concurrent
/// launches cannot each find the room only one of them fits in.
pub struct AdmissionLock {
    _file: fs::File,
    dir: PathBuf,
}

/// Wait for the store's admission lock.
pub fn lock_admission(store: &crate::RunStore) -> Result<AdmissionLock> {
    fs::create_dir_all(store.root())
        .with_context(|| format!("create run store {}", store.root().display()))?;
    Ok(AdmissionLock {
        _file: lock_file(&store.root().join(ADMISSION_LOCK))?,
        dir: reservations_dir(store),
    })
}

const ADMISSION_LOCK: &str = "memory-admission.lock";

fn lock_file(path: &Path) -> Result<fs::File> {
    use std::os::fd::AsRawFd;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } == -1 {
        return Err(std::io::Error::last_os_error()).context("lock memory admission");
    }
    Ok(file)
}

impl AdmissionLock {
    /// Reserve `limit`'s floor for run `handle` and release the lock.
    pub fn reserve(self, handle: &str, limit: &MemoryLimit) -> Result<Reservation> {
        let pid = std::process::id();
        let pending = Pending {
            handle: handle.to_owned(),
            slice: limit.slice().to_owned(),
            requested_bytes: limit.requested_bytes,
            pid,
            start_time_ticks: crate::process::process_start_time_ticks(pid)
                .context("read this launch's start time")?,
        };
        fs::create_dir_all(&self.dir).with_context(|| format!("create {}", self.dir.display()))?;
        // Named for the launch, since a handle can fill a file name alone.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let name = format!(
            "{pid}-{}",
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let path = self.dir.join(format!("{name}.json"));
        let staging = self.dir.join(format!(".{name}.tmp"));
        fs::write(&staging, serde_json::to_vec(&pending)?)
            .with_context(|| format!("write {}", staging.display()))?;
        fs::rename(&staging, &path).with_context(|| format!("publish {}", path.display()))?;
        Ok(Reservation {
            path,
            lock: self.dir.with_file_name(ADMISSION_LOCK),
        })
    }
}

/// A written reservation; dropping it removes it under the admission lock,
/// so a scan in progress sees either the reservation or the live run it
/// became. The drop waits at most [`RETIRE_WAIT`] for that lock, so a stalled
/// scan never holds a started launch; a reservation it cannot retire stays
/// behind, where scans count it once beside its live run and reap it once
/// its launcher is gone. Its holder must hold no run-store lock when it drops.
pub struct Reservation {
    path: PathBuf,
    lock: PathBuf,
}

/// How long retiring a reservation waits for the admission lock.
pub const RETIRE_WAIT: Duration = Duration::from_secs(2);

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(Some(_lock)) = try_lock_file(&self.lock, RETIRE_WAIT) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// [`lock_file`], giving up after `wait`.
fn try_lock_file(path: &Path, wait: Duration) -> Result<Option<fs::File>> {
    use std::os::fd::AsRawFd;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    let deadline = Instant::now() + wait;
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(Some(file));
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(error).context("lock memory admission");
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// What admission charges `slice` in `store`.
pub fn usage(store: &crate::RunStore, slice: &str) -> Result<Usage> {
    usage_in(store, slice, &cgroup_root(), true)
}

/// What `slice` holds in `store`, read without reaping stale reservations.
pub fn usage_status(store: &crate::RunStore, slice: &str) -> Result<Usage> {
    usage_in(store, slice, &cgroup_root(), false)
}

/// The host's memory headroom: pressure outside the slice, from the
/// desktop, browsers and lead harnesses, that slice accounting cannot see.
#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct Host {
    /// `MemAvailable`, or none when it cannot be read.
    pub available_bytes: Option<u64>,
    pub reserve_bytes: u64,
}

impl Host {
    /// One line naming the headroom and the reserve it is held to.
    pub fn render(&self) -> String {
        let available = self
            .available_bytes
            .map_or_else(|| "unreadable".to_owned(), gib);
        format!(
            "host MemAvailable {available} against a {} memory_host_reserve",
            gib(self.reserve_bytes)
        )
    }
}

/// `MemAvailable` from `/proc/meminfo` text, in bytes.
fn mem_available(meminfo: &str) -> Option<u64> {
    let line = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))?;
    let kib = line.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()?;
    kib.checked_mul(1024)
}

/// This host's headroom against `reserve_bytes`, from [`MEMINFO_VARIABLE`]
/// when set and `/proc/meminfo` otherwise.
pub fn host(reserve_bytes: u64) -> Host {
    let path = std::env::var_os(MEMINFO_VARIABLE)
        .filter(|value| !value.is_empty())
        .map_or_else(|| PathBuf::from("/proc/meminfo"), PathBuf::from);
    Host {
        available_bytes: fs::read_to_string(path)
            .ok()
            .as_deref()
            .and_then(mem_available),
        reserve_bytes,
    }
}

/// Admit a run requesting `limit` beside `usage` on `host`. A run refuses
/// when its request would take the slice's use plus the live runs' floors
/// past the slice budget, while an existing slice's use cannot be read, or
/// while the host's `MemAvailable` is below its reserve; an unreadable
/// `MemAvailable` refuses nothing. With `overcommit`
/// it returns the warning to print instead, since the slice's MemoryMax
/// still bounds every run.
pub fn admit(
    limit: &MemoryLimit,
    usage: &Usage,
    host: &Host,
    overcommit: bool,
) -> Result<Option<String>> {
    let after = usage.charged_bytes() + limit.requested_bytes;
    let over_budget = after > limit.total_bytes;
    let short = host
        .available_bytes
        .filter(|available| *available < host.reserve_bytes);
    if !over_budget && short.is_none() && usage.slice_unreadable.is_none() {
        return Ok(None);
    }
    let mut reasons = Vec::new();
    let mut remedies = Vec::new();
    if let Some(reason) = &usage.slice_unreadable {
        reasons.push(format!("{} use is unknown: {reason}", limit.slice()));
    }
    if over_budget {
        reasons.push(budget_account(limit, usage, after));
        remedies.push("pass a smaller --memory-max");
    }
    if let Some(available) = short {
        reasons.push(format!(
            "host MemAvailable is {}, below the {} memory_host_reserve",
            gib(available),
            gib(host.reserve_bytes)
        ));
        remedies.push("free memory outside the slice");
    }
    remedies.push("wait for a run to finish");
    if short.is_some() {
        remedies.push("lower memory_host_reserve in config.json");
    }
    let reasons = reasons.join("; ");
    if overcommit {
        return Ok(Some(format!(
            "memory overcommitted: {reasons}; the slice's MemoryMax still bounds every run together"
        )));
    }
    let remedies = remedies.join(", ");
    let mut remedies = remedies.chars();
    let first = remedies.next().map(|c| c.to_ascii_uppercase());
    bail!(
        "{ADMISSION_REFUSED}: {reasons}. {}{}, or pass --memory-overcommit to start it anyway under the shared MemoryMax",
        first.map(String::from).unwrap_or_default(),
        remedies.as_str()
    )
}

fn budget_account(limit: &MemoryLimit, usage: &Usage, after: u64) -> String {
    format!(
        "{} uses {} and {} live or starting {} {} {} more of {}, so this run's {} would bring it to {}, past the {} budget",
        limit.slice(),
        gib(usage.slice_bytes),
        usage.runs,
        if usage.runs == 1 { "run" } else { "runs" },
        if usage.runs == 1 { "holds" } else { "hold" },
        gib(usage.floor_bytes),
        if usage.runs == 1 { "its floor" } else { "their floors" },
        gib(limit.requested_bytes),
        gib(after),
        gib(limit.total_bytes),
    )
}

/// A memory scope `prepare` readied: its unit and the systemd-run option
/// that keeps the helper's command line verbatim.
#[derive(Debug, Clone)]
pub struct Scope {
    pub unit: String,
    pub(crate) verbatim: Option<&'static str>,
}

fn query(command: &mut Command, deadline: Instant) -> std::result::Result<(), String> {
    let result = crate::user_unit::probe(command, deadline)?;
    if result.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&result.stderr).trim().to_owned())
    }
}

/// Set the slice's limits and check that a scope can start beneath it, all
/// within the 10-second launch deadline. Under test, unit tests or
/// [`TESTING_VARIABLE`], the operator's [`SLICE`] is refused before the
/// manager is asked anything.
pub fn prepare(limit: &MemoryLimit, handle: &str) -> std::result::Result<Scope, String> {
    if limit.slice() == SLICE && testing() {
        return Err(format!(
            "{TESTING_VARIABLE} is set, so the operator's {SLICE} is refused; name a test slice in {SLICE_VARIABLE}"
        ));
    }
    let deadline = crate::user_unit::launch_deadline();
    crate::user_unit::manager_answers(deadline)?;
    query(
        Command::new("systemctl").args([
            "--user",
            "set-property",
            "--runtime",
            limit.slice(),
            &format!("MemoryMax={}", limit.total_bytes),
            &format!("MemoryHigh={}", limit.effective_high_bytes()),
            "MemorySwapMax=0",
        ]),
        deadline,
    )
    .map_err(|error| format!("user memory controller unavailable: {error}"))?;
    let verbatim = crate::user_unit::verbatim_switch(deadline)
        .map_err(|error| format!("delegated memory scope unavailable: {error}"))?;
    query(
        Command::new("systemd-run")
            .args(["--user", "--scope", "--quiet", "--collect"])
            .args(verbatim)
            .arg(format!("--unit={}", limit.unit(&format!("probe-{handle}"))))
            .args([
                "-p",
                &format!("Slice={}", limit.slice()),
                "-p",
                &format!("MemoryMax={PROBE_LIMIT_BYTES}"),
                "-p",
                "MemorySwapMax=0",
                "-p",
                "OOMPolicy=continue",
                "--",
                "true",
            ]),
        deadline,
    )
    .map_err(|error| format!("delegated memory scope unavailable: {error}"))?;
    Ok(Scope {
        unit: limit.unit(handle),
        verbatim,
    })
}

fn testing() -> bool {
    cfg!(test) || std::env::var_os(TESTING_VARIABLE).is_some_and(|value| !value.is_empty())
}

pub fn scope_command(
    command: &mut Command,
    limit: &MemoryLimit,
    scope: &Scope,
    executable: &Path,
    run_dir: &Path,
) {
    command
        .args(["--user", "--scope", "--quiet", "--collect"])
        .args(scope.verbatim)
        .arg(format!("--unit={}", scope.unit))
        .args([
            "-p",
            &format!("Slice={}", limit.slice()),
            "-p",
            &format!("MemoryMax={}", limit.requested_bytes),
            "-p",
            "MemorySwapMax=0",
            // The default stop policy tears the scope down as soon as the kernel
            // OOM-kills a child, which races the helper that reaps the child and
            // records its status. continue keeps the helper alive to report 137.
            "-p",
            "OOMPolicy=continue",
        ]);
    if let Some(percent) = limit.cpu_quota_percent {
        command.args(["-p", &format!("CPUQuota={percent}%")]);
    }
    command.arg("--");
    command
        .arg(executable)
        .arg("__scope_exec")
        .arg("--run-dir")
        .arg(run_dir);
}

pub fn stop(unit: &str) {
    let _ = Command::new("systemctl")
        .args(["--user", "stop", &format!("{unit}.scope")])
        .output();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn config(total: Option<&str>, high: Option<&str>) -> crate::config::Config {
        crate::config::Config {
            memory_total: total.map(str::to_owned),
            memory_high: high.map(str::to_owned),
            ..Default::default()
        }
    }

    /// Retiring a reservation while another process holds the admission lock
    /// returns within its bound and leaves the reservation for later scans.
    /// The rejected behaviour is a started launch held for as long as a
    /// stalled scan keeps the lock.
    #[test]
    fn a_held_admission_lock_bounds_reservation_retirement() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("retire-bound-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let lock = dir.join(ADMISSION_LOCK);
        let path = dir.join("reservation.json");
        fs::write(&path, b"{}").unwrap();
        let held = lock_file(&lock).unwrap();
        let started = Instant::now();
        drop(Reservation {
            path: path.clone(),
            lock: lock.clone(),
        });
        let waited = started.elapsed();
        assert!(waited >= RETIRE_WAIT, "{waited:?}");
        assert!(waited < RETIRE_WAIT + Duration::from_secs(2), "{waited:?}");
        assert!(
            path.exists(),
            "an unretired reservation stays for later scans"
        );
        drop(held);
        drop(Reservation {
            path: path.clone(),
            lock,
        });
        assert!(!path.exists(), "a free lock retires the reservation");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The slice's MemoryHigh sits below its MemoryMax: the default share, a
    /// configured size or percentage below the total, and otherwise the
    /// default share again with the configured value reported. The rejected
    /// behaviour is a MemoryHigh at or above MemoryMax, which never throttles
    /// before the kernel kills.
    #[test]
    fn memory_high_sits_below_the_budget_or_is_corrected() {
        let total = 16 * GIB;
        let default = share(total, DEFAULT_HIGH_PERCENT);
        assert_eq!(high_bytes(total, None).unwrap(), (default, None));
        assert_eq!(
            high_bytes(total, Some("80%")).unwrap(),
            (share(total, 80), None)
        );
        assert_eq!(high_bytes(total, Some("12G")).unwrap(), (12 * GIB, None));
        for (configured, bytes) in [("20G", 20 * GIB), ("16G", total), ("100%", total)] {
            assert_eq!(
                high_bytes(total, Some(configured)).unwrap(),
                (default, Some(bytes)),
                "{configured}"
            );
        }
        for invalid in ["0%", "101%", "x%", "0"] {
            assert!(high_bytes(total, Some(invalid)).is_err(), "{invalid}");
        }
        let budget = budget_from(&config(Some("16G"), Some("20G"))).unwrap();
        assert_eq!(budget.high_bytes, default);
        assert_eq!(budget.high_corrected_from, Some(20 * GIB));
        assert!(budget.high_bytes < budget.total_bytes);

        let mut limit = MemoryLimit {
            requested_bytes: GIB,
            total_bytes: total,
            cpu_quota_percent: None,
            high_bytes: Some(20 * GIB),
            slice: None,
            host_reserve_bytes: None,
            mechanism: None,
            rejected: Vec::new(),
            enclosing_bytes: None,
            applied: false,
            unavailable_reason: None,
            unit: None,
            cgroup: None,
            oom_kill: 0,
            oom_kill_observed: false,
            effective_bytes: None,
        };
        assert_eq!(limit.effective_high_bytes(), default);
        limit.high_bytes = None;
        assert_eq!(limit.effective_high_bytes(), default);
        limit.high_bytes = Some(8 * GIB);
        assert_eq!(limit.effective_high_bytes(), 8 * GIB);
    }

    /// A memory unit name stays within systemd's limit and begins with its
    /// slice's name. The rejected behaviour is a name systemd refuses to
    /// mangle for a long handle, which leaves the run without its limit.
    #[test]
    fn memory_units_are_bounded_and_named_after_their_slice() {
        let mut limit = selected_fixture();
        let handle = format!("{}-20261024T000000Z-abcd", "x".repeat(230));
        let unit = limit.unit(&handle);
        assert!(unit.len() + ".scope".len() <= 255, "{unit}");
        assert!(unit.starts_with("agent-delegate-xxx"), "{unit}");
        assert_ne!(unit, limit.unit(&format!("{handle}0")));
        assert_eq!(limit.unit("pi-1"), "agent-delegate-pi-1");
        limit.slice = Some("agent-delegate-test.slice".into());
        assert_eq!(limit.unit("probe-pi-1"), "agent-delegate-test-probe-pi-1");
    }

    fn selected_fixture() -> MemoryLimit {
        MemoryLimit {
            requested_bytes: GIB,
            total_bytes: 2 * GIB,
            cpu_quota_percent: None,
            high_bytes: None,
            slice: None,
            host_reserve_bytes: None,
            mechanism: None,
            rejected: Vec::new(),
            enclosing_bytes: None,
            applied: false,
            unavailable_reason: None,
            unit: None,
            cgroup: None,
            oom_kill: 0,
            oom_kill_observed: false,
            effective_bytes: None,
        }
    }

    /// The cgroup of a slice nests inside the slice of each dash-separated
    /// prefix of its name, beneath the user manager. The rejected behaviour
    /// is reading a slice path systemd never creates, which counts a full
    /// slice as empty.
    #[test]
    fn slice_cgroups_nest_inside_their_prefixes() {
        let uid = unsafe { libc::getuid() };
        let manager = format!("user.slice/user-{uid}.slice/user@{uid}.service");
        assert_eq!(
            slice_cgroup("agent-delegate.slice"),
            PathBuf::from(format!("{manager}/agent.slice/agent-delegate.slice"))
        );
        assert_eq!(
            slice_cgroup("agent-delegate-test.slice"),
            PathBuf::from(format!(
                "{manager}/agent.slice/agent-delegate.slice/agent-delegate-test.slice"
            ))
        );
        assert_eq!(
            slice_cgroup("runs.slice"),
            PathBuf::from(format!("{manager}/runs.slice"))
        );
    }

    /// The refusal names the slice's use, the live runs' floors, the
    /// request, the budget and the remedies; overcommit turns it into a
    /// warning.
    #[test]
    fn admission_refusal_names_the_figures_and_the_remedies() {
        let limit = MemoryLimit {
            requested_bytes: 8 * GIB,
            total_bytes: 16 * GIB,
            ..selected_fixture()
        };
        let fits = Usage {
            slice_bytes: 6 * GIB,
            runs: 2,
            floor_bytes: 2 * GIB,
            slice_unreadable: None,
        };
        let roomy = Host {
            available_bytes: Some(20 * GIB),
            reserve_bytes: DEFAULT_HOST_RESERVE_BYTES,
        };
        assert_eq!(admit(&limit, &fits, &roomy, false).unwrap(), None);
        let full = Usage {
            slice_bytes: 7 * GIB,
            ..fits.clone()
        };
        let refusal = admit(&limit, &full, &roomy, false).unwrap_err().to_string();
        for expected in [
            "agent-delegate.slice uses 7.0 GiB",
            "2 live or starting runs hold 2.0 GiB more of their floors",
            "this run's 8.0 GiB would bring it to 17.0 GiB, past the 16.0 GiB budget",
            "--memory-max",
            "wait for a run to finish",
            "--memory-overcommit",
        ] {
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
        assert!(!refusal.contains("memory_host_reserve"), "{refusal}");
        let warning = admit(&limit, &full, &roomy, true).unwrap().unwrap();
        assert!(warning.contains("memory overcommitted"), "{warning}");

        let pressed = Host {
            available_bytes: Some(4 * GIB),
            ..roomy
        };
        let refusal = admit(&limit, &full, &pressed, false)
            .unwrap_err()
            .to_string();
        for expected in [
            "past the 16.0 GiB budget; host MemAvailable is 4.0 GiB, below the 6.0 GiB memory_host_reserve",
            "Pass a smaller --memory-max, free memory outside the slice, wait for a run to finish, lower memory_host_reserve in config.json, or pass --memory-overcommit",
        ] {
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
        let unreadable = Host {
            available_bytes: None,
            ..roomy
        };
        assert_eq!(admit(&limit, &fits, &unreadable, false).unwrap(), None);
    }

    /// The host reserve is 6 GiB unless memory_host_reserve sizes another,
    /// and a selected limit carries it to admission; MemAvailable is read
    /// from its own meminfo field. The rejected behaviour is reading another
    /// field, such as MemFree, which counts reclaimable cache as used.
    #[test]
    fn the_host_reserve_reads_mem_available() {
        let meminfo = "MemTotal: 32771684 kB\nMemFree: 1024 kB\nMemAvailable: 14463312 kB\n";
        assert_eq!(mem_available(meminfo), Some(14463312 * 1024));
        assert_eq!(mem_available("MemTotal: 1 kB\n"), None);
        let budget = budget_from(&config(None, None)).unwrap();
        assert_eq!(budget.host_reserve_bytes, 6 * GIB);
        let configured = crate::config::Config {
            memory_host_reserve: Some("2G".into()),
            ..Default::default()
        };
        assert_eq!(
            budget_from(&configured).unwrap().host_reserve_bytes,
            2 * GIB
        );
        let invalid = crate::config::Config {
            memory_host_reserve: Some("lots".into()),
            ..Default::default()
        };
        assert!(budget_from(&invalid).is_err());
    }

    type Pause = Box<dyn FnOnce() + Send>;

    /// Pauses for [`usage_in`] between its scan of run records and its scan
    /// of reservations, each for the store at its root.
    static PAUSES: std::sync::Mutex<Vec<(PathBuf, Pause)>> = std::sync::Mutex::new(Vec::new());

    pub(super) fn between_scans(store: &crate::RunStore) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap();
            let index = pauses.iter().position(|(root, _)| root == store.root());
            index.map(|index| pauses.remove(index).1)
        };
        if let Some(pause) = pause {
            pause();
        }
    }

    fn write_run_meta(paths: &crate::RunPaths, supervisor: Option<u32>) {
        let mut meta = serde_json::json!({
            "route":{"backend":"pi","provider":"fixture","model":"fixture-model","effort":"low","profile":"extract","route_version":"fixture","stability":"stable"},
            "backend":"pi","mode":"run","program":"pi","argv":[],"cwd":"/fixtures/project",
            "brief_path":paths.brief,"brief_source":"fixture","label":"handoff",
            "start_timestamp":chrono::Utc::now(),"first_output_deadline":chrono::Utc::now(),
            "memory":{"requested_bytes":GIB,"total_bytes":3 * GIB / 2,"slice":"agent-delegate-test.slice","applied":false,"oom_kill":0}
        });
        if let Some(pid) = supervisor {
            meta["supervisor_pid"] = pid.into();
            meta["supervisor_start_time_ticks"] = crate::process::process_start_time_ticks(pid)
                .unwrap()
                .into();
        }
        fs::write(&paths.meta, meta.to_string()).unwrap();
    }

    /// Whether a thread of this process waits for the flock on `path`.
    fn lock_waited_on(path: &Path) -> bool {
        use std::os::unix::fs::MetadataExt;
        let inode = format!(":{} ", fs::metadata(path).unwrap().ino());
        let pid = format!(" {} ", std::process::id());
        fs::read_to_string("/proc/locks")
            .unwrap()
            .lines()
            .any(|line| {
                line.contains("->")
                    && line.contains("FLOCK")
                    && line.contains(&pid)
                    && line.contains(&inode)
            })
    }

    /// A launch that hands its reservation over to its live run while
    /// another launch scans under the admission lock stays charged: the scan
    /// sees the reservation or the live run. The rejected behaviour is a
    /// scan that reads the run before it is live and the reservations after
    /// it is retired, which admits the next run without the launch's floor.
    #[test]
    fn a_reservation_handed_to_its_run_mid_scan_stays_charged() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/memory-handoff-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = crate::RunStore::new(&root);
        let limit = MemoryLimit {
            requested_bytes: GIB,
            total_bytes: 3 * GIB / 2,
            slice: Some("agent-delegate-test.slice".into()),
            ..selected_fixture()
        };
        let launch = store.create_run(Some("handoff"), "pi").unwrap();
        write_run_meta(&launch, None);
        let reservation = lock_admission(&store)
            .unwrap()
            .reserve(&launch.handle, &limit)
            .unwrap();

        let (paused, pause_reached) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel::<()>();
        PAUSES.lock().unwrap().push((
            root.clone(),
            Box::new(move || {
                paused.send(()).unwrap();
                resumed.recv().unwrap();
            }),
        ));
        let scanning = store.clone();
        let cgroups = root.join("cgroups");
        let scan = std::thread::spawn(move || {
            let _lock = lock_admission(&scanning).unwrap();
            usage_in(&scanning, "agent-delegate-test.slice", &cgroups, true).unwrap()
        });
        pause_reached.recv().unwrap();
        write_run_meta(&launch, Some(std::process::id()));
        let retire = std::thread::spawn(move || drop(reservation));
        let lock = root.join(ADMISSION_LOCK);
        while !retire.is_finished() && !lock_waited_on(&lock) {
            std::thread::yield_now();
        }
        resume.send(()).unwrap();
        let usage = scan.join().unwrap();
        retire.join().unwrap();
        assert_eq!(
            usage,
            Usage {
                slice_bytes: 0,
                runs: 1,
                floor_bytes: GIB,
                slice_unreadable: None,
            }
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retained_scope_evidence_distinguishes_oom_from_unknown() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/memory-observation-{}", std::process::id()));
        let paths = crate::RunStore::new(&root)
            .create_run(Some("memory"), "pi")
            .unwrap();
        fs::write(&paths.meta, serde_json::json!({
            "route":{"backend":"pi","provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
            "backend":"pi","mode":"run","program":"pi","argv":[],"cwd":"/fixtures/project",
            "brief_path":paths.brief,"brief_source":"fixture","label":"memory",
            "start_timestamp":chrono::Utc::now(),"first_output_deadline":chrono::Utc::now(),
            "memory":{"requested_bytes":4096,"total_bytes":8192,"applied":false,"oom_kill":0}
        }).to_string()).unwrap();
        let mut meta = paths.read_meta().unwrap();
        let missing = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(missing.applied, None);
        assert_eq!(missing.effective_bytes, None);
        assert_eq!(missing.oom_kill, None);
        assert_eq!(missing.terminal_reason, None);
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":137,"oom_kill":1}"#,
        )
        .unwrap();
        let killed = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(killed.oom_kill, Some(1));
        assert!(killed
            .terminal_reason
            .unwrap()
            .contains("effective MemoryMax=unknown"));
        assert_eq!(
            observe(&paths, &meta, Some(0)).unwrap().terminal_reason,
            None
        );
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":0,"oom_kill":0}"#,
        )
        .unwrap();
        assert_eq!(observe(&paths, &meta, Some(137)).unwrap().oom_kill, None);
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":0,"oom_kill":0,"oom_kill_observed":true}"#,
        )
        .unwrap();
        assert_eq!(observe(&paths, &meta, Some(137)).unwrap().oom_kill, Some(0));
        let memory = meta.memory.as_mut().unwrap();
        memory.applied = true;
        memory.effective_bytes = Some(2048);
        memory.oom_kill = 2;
        let retained = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(retained.applied, Some(true));
        assert_eq!(retained.effective_bytes, Some(2048));
        assert_eq!(retained.oom_kill, Some(2));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn effective_cap_includes_all_ancestors_and_requires_readable_limits() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/memory-ancestry-{}", std::process::id()));
        let parent = root.join("slice");
        let scope = parent.join("scope");
        fs::create_dir_all(&scope).unwrap();
        fs::write(root.join("memory.max"), "max\n").unwrap();
        fs::write(parent.join("memory.max"), "128\n").unwrap();
        fs::write(scope.join("memory.max"), "256\n").unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(128));
        fs::remove_file(root.join("memory.max")).unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(128));
        fs::write(root.join("memory.max"), "64\n").unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(64));
        fs::remove_file(parent.join("memory.max")).unwrap();
        assert_eq!(effective_limit(&root, &scope), None);
        fs::remove_dir_all(root).unwrap();
    }

    /// A scope helper may launch a CPU-bounded backend only after the kernel
    /// reports an equal or tighter quota. An unlimited or looser scope fails.
    #[test]
    fn cpu_scope_verification_rejects_unbounded_or_looser_limits() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/cpu-scope-verification-{}",
            std::process::id()
        ));
        fs::create_dir_all(&root).unwrap();
        for accepted in ["200000 100000\n", "100000 100000\n"] {
            fs::write(root.join("cpu.max"), accepted).unwrap();
            verify_cpu_quota(&root, 200).unwrap();
        }
        for refused in [
            "max 100000\n",
            "300000 100000\n",
            "0 100000\n",
            "1 0\n",
            "malformed\n",
            "100000 100000 extra\n",
        ] {
            fs::write(root.join("cpu.max"), refused).unwrap();
            assert!(verify_cpu_quota(&root, 200).is_err(), "{refused:?}");
        }
        fs::remove_dir_all(root).unwrap();
    }
    /// The CPU quota belongs to systemd's initial scope properties, before its
    /// command separator. A backend argument or a later update leaves a launch gap.
    #[test]
    fn cpu_quota_is_an_initial_scope_property() {
        let mut limit: MemoryLimit = serde_json::from_value(serde_json::json!({
            "requested_bytes":GIB,"total_bytes":16*GIB,"cpu_quota_percent":200,
            "slice":"agent-delegate-test.slice","applied":false
        }))
        .unwrap();
        let scope = Scope {
            unit: "fixture".into(),
            verbatim: None,
        };
        let mut command = Command::new("systemd-run");
        scope_command(
            &mut command,
            &limit,
            &scope,
            Path::new("fixture-executable"),
            Path::new("fixture-run"),
        );
        let arguments: Vec<_> = command
            .get_args()
            .map(|value| value.to_string_lossy().into_owned())
            .collect();
        let separator = arguments
            .iter()
            .position(|argument| argument == "--")
            .unwrap();
        let quota = arguments
            .iter()
            .position(|argument| argument == "CPUQuota=200%")
            .expect("CPU quota must be applied at scope creation");
        assert!(quota < separator);
        assert_eq!(arguments[quota - 1], "-p");
        limit.cpu_quota_percent = None;
        let mut ordinary = Command::new("systemd-run");
        scope_command(
            &mut ordinary,
            &limit,
            &scope,
            Path::new("fixture-executable"),
            Path::new("fixture-run"),
        );
        assert!(!ordinary
            .get_args()
            .any(|argument| argument.to_string_lossy().starts_with("CPUQuota=")));
    }
}
