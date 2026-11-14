use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

pub const DEFAULT_RUN_BYTES: u64 = 6 * GIB;
/// The pool's capacity unless `memory_total` names another, for the pools
/// whose limit agent-delegate carries itself.
pub const DEFAULT_TOTAL_BYTES: u64 = 16 * GIB;
/// The host `MemAvailable` below which a run is refused, unless
/// `memory_host_reserve` names another, for a pool that is not itself a
/// limit: nothing else keeps the host outside it clear.
pub const DEFAULT_HOST_RESERVE_BYTES: u64 = 6 * GIB;
/// The host `MemAvailable` below which a run is refused, unless
/// `memory_host_reserve` names another, for a pool that is an enclosing
/// cgroup: that limit already protects the host outside it.
pub const ENCLOSED_HOST_RESERVE_BYTES: u64 = GIB;
/// The share of an enclosing limit left free for growth, used as the pool's
/// reserve when `memory_reserve` names none.
const ENCLOSING_RESERVE_PERCENT: u64 = 10;
/// The pool's `memory.pressure` `full avg10`, in percent, at or above which
/// admission refuses new runs, unless `memory_pressure_full` names another.
pub const DEFAULT_PRESSURE_FULL_PERCENT: f64 = 1.0;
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
/// Names the directory holding the pools' locks and reservations, in place of
/// the one derived from the user's state home. Stores that keep their state
/// elsewhere name one directory here so that they share one ledger per pool.
pub const ADMISSION_DIR_VARIABLE: &str = "AGENT_DELEGATE_ADMISSION_DIR";
/// A per-launch CPU percentage retained beside the memory scope. Swarm
/// controllers set it before dispatch; an absent value adds no CPU quota.
/// A run records it and clears it from its backend's environment.
pub const CPU_QUOTA_VARIABLE: &str = "AGENT_DELEGATE_CPU_QUOTA_PERCENT";
/// Set to `1` beside [`CPU_QUOTA_VARIABLE`] when the quota is a swarm's
/// default guard. A best-effort quota is recorded as unenforced where no
/// verified scope applies it; an unmarked quota refuses such a launch. The
/// designation belongs to the run that read it and never reaches its backend.
pub const CPU_QUOTA_BEST_EFFORT_VARIABLE: &str = "AGENT_DELEGATE_CPU_QUOTA_BEST_EFFORT";
/// The words that open a refusal from [`admit`].
pub const ADMISSION_REFUSED: &str = "memory admission refused";
const PROBE_LIMIT_BYTES: u64 = 16 * MIB;

/// The CPU quota a launch asked for and what the host enforced.
#[derive(Debug, Clone, Copy, Serialize, Eq, PartialEq)]
pub struct CpuQuota {
    pub percent: u32,
    /// A required quota refuses a launch no verified scope can enforce.
    pub required: bool,
    /// `Some(false)` records a best-effort quota the host did not apply;
    /// `None` records a launch that never reached a scope decision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforced: Option<bool>,
}

impl<'de> Deserialize<'de> for CpuQuota {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Json {
            /// A record written before the quota carried its enforcement.
            Percent(u32),
            Record {
                percent: u32,
                #[serde(default = "required")]
                required: bool,
                #[serde(default)]
                enforced: Option<bool>,
            },
        }
        fn required() -> bool {
            true
        }
        Ok(match Json::deserialize(deserializer)? {
            Json::Percent(percent) => Self {
                percent,
                required: true,
                enforced: None,
            },
            Json::Record {
                percent,
                required,
                enforced,
            } => Self {
                percent,
                required,
                enforced,
            },
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct MemoryLimit {
    pub requested_bytes: u64,
    pub total_bytes: u64,
    #[serde(
        default,
        alias = "cpu_quota_percent",
        skip_serializing_if = "Option::is_none"
    )]
    pub cpu_quota: Option<CpuQuota>,
    /// The slice's MemoryHigh, below `total_bytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_bytes: Option<u64>,
    /// The slice the run's scope joins; absent means [`SLICE`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice: Option<String>,
    /// The host `MemAvailable` below which admission refuses the run;
    /// absent means the default for the pool the launch meets.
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
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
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
    /// The configured `memory_total`; absent means [`DEFAULT_TOTAL_BYTES`].
    pub configured_total_bytes: Option<u64>,
    /// The host `MemAvailable` below which a run is refused; absent means the
    /// default for the pool the launch meets.
    pub host_reserve_bytes: Option<u64>,
    /// What admission keeps free inside the pool; absent means the default
    /// for the pool the launch meets.
    pub reserve_bytes: Option<u64>,
    /// The pool's `memory.pressure` `full avg10` at or above which admission
    /// refuses new runs.
    pub pressure_full_percent: f64,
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
        .context("invalid memory_host_reserve")?;
    let reserve_bytes = config
        .memory_reserve
        .as_deref()
        .map(parse_size)
        .transpose()
        .context("invalid memory_reserve")?;
    let pressure_full_percent = config
        .memory_pressure_full
        .as_deref()
        .map(parse_percent)
        .transpose()
        .context("invalid memory_pressure_full")?
        .unwrap_or(DEFAULT_PRESSURE_FULL_PERCENT);
    Ok(Budget {
        slice: slice_name()?,
        total_bytes,
        high_bytes,
        configured: configured_total.is_some(),
        high_corrected_from,
        configured_total_bytes: configured_total,
        host_reserve_bytes,
        reserve_bytes,
        pressure_full_percent,
    })
}

/// A percentage from configuration, with or without its `%`.
fn parse_percent(value: &str) -> Result<f64> {
    let value = value.trim().trim_end_matches('%').trim();
    let percent: f64 = value
        .parse()
        .ok()
        .filter(|percent: &f64| percent.is_finite() && *percent > 0.0 && *percent <= 100.0)
        .with_context(|| {
            format!("invalid percentage {value:?}; use a value above 0 and at most 100")
        })?;
    Ok(percent)
}

/// The slice budget under the operator's configuration.
pub fn budget() -> Result<Budget> {
    budget_from(&crate::config::load()?)
}

/// The run's limit and the configured budget it was resolved from. A launch
/// carries both, so admission reads the configuration once.
pub fn selected(run: Option<&str>) -> Result<(MemoryLimit, Budget)> {
    selected_continuing(run, None)
}

/// The memory limit of a run continuing `parent`: its own `--memory-max`
/// when given, else the parent's requested cap, else the default.
pub fn selected_continuing(
    run: Option<&str>,
    parent: Option<&MemoryLimit>,
) -> Result<(MemoryLimit, Budget)> {
    let config = crate::config::load()?;
    let budget = budget_from(&config)?;
    let configured = config.memory_max.as_deref().map(parse_size).transpose()?;
    let requested = match (run, parent) {
        (Some(run), _) => Some(parse_size(run)?),
        (None, Some(parent)) => Some(parent.requested_bytes.min(budget.total_bytes)),
        (None, None) => configured,
    };
    if requested.is_some_and(|bytes| bytes > budget.total_bytes) {
        bail!(
            "per-run memory limit exceeds the shared slice budget of {}",
            gib(budget.total_bytes)
        );
    }
    let limit = MemoryLimit {
        requested_bytes: requested.unwrap_or(DEFAULT_RUN_BYTES.min(budget.total_bytes)),
        total_bytes: budget.total_bytes,
        cpu_quota: selected_cpu_quota()?,
        high_bytes: Some(budget.high_bytes),
        slice: Some(budget.slice.clone()),
        host_reserve_bytes: budget.host_reserve_bytes,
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
    Ok((limit, budget))
}

fn selected_cpu_quota() -> Result<Option<CpuQuota>> {
    let raw = match std::env::var(CPU_QUOTA_VARIABLE) {
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Ok(raw) => raw,
        Err(error) => return Err(error).context("CPU quota is not UTF-8"),
    };
    let percent: u32 = raw
        .parse()
        .context("CPU quota must be a positive integer percentage")?;
    if percent == 0 {
        bail!("CPU quota must be greater than zero");
    }
    let required = !std::env::var(CPU_QUOTA_BEST_EFFORT_VARIABLE).is_ok_and(|value| value == "1");
    Ok(Some(CpuQuota {
        percent,
        required,
        enforced: None,
    }))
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

/// The pool runs share, what bounds it and what admission may add to it.
///
/// A pool whose own limit agent-delegate sets is budgeted at its capacity,
/// because the throttle it applies is its own. A pool the host owns is
/// budgeted at whichever of its limit less the reserve and its throttle is
/// lower: the kernel throttles at the throttle before it kills at the limit.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Pool {
    pub kind: crate::capacity::PoolKind,
    /// The pool's cgroup path relative to the cgroup root; absent for the
    /// ledger, which has no cgroup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// The slice a run joins under a slice or subtree pool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slice: Option<String>,
    /// The pool's limit: its own readable one, or the configured total for a
    /// pool that carries none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
    pub source: crate::capacity::CapacitySource,
    /// A host-owned pool's own throttle, which caps the budget below its
    /// limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_bytes: Option<u64>,
    /// What the budget keeps free for growth inside the pool.
    pub reserve_bytes: u64,
    pub budget_bytes: u64,
    /// The pool's own `memory.pressure` `full avg10`; absent when the pool
    /// has no cgroup, and so no pressure of its own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pressure_full_avg10: Option<f64>,
    /// The reading at or above which admission refuses new runs.
    pub pressure_full_percent: f64,
}

/// What admission charges each live run and each starting launch.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Charge {
    /// A run's hold beyond its own counter, which the pool's use already
    /// holds.
    BeyondUse,
    /// A run's whole hold, for a pool with no per-run counter.
    WholeHold,
    /// A run's full request, for a pool that measures nothing.
    Request,
}

impl Pool {
    /// The pool as a refusal names it.
    pub fn name(&self) -> String {
        match self.kind {
            crate::capacity::PoolKind::SystemdSlice => {
                self.slice.clone().unwrap_or_else(|| "the slice".to_owned())
            }
            crate::capacity::PoolKind::Subtree => format!(
                "the delegated subtree {}",
                self.path.as_deref().unwrap_or("unknown")
            ),
            crate::capacity::PoolKind::EnclosingCgroup => format!(
                "the enclosing cgroup {}",
                self.path.as_deref().unwrap_or("unknown")
            ),
            crate::capacity::PoolKind::Ledger => "the ledger".to_owned(),
        }
    }

    fn charge(&self) -> Charge {
        match self.kind {
            crate::capacity::PoolKind::Ledger => Charge::Request,
            crate::capacity::PoolKind::EnclosingCgroup => Charge::WholeHold,
            crate::capacity::PoolKind::SystemdSlice | crate::capacity::PoolKind::Subtree => {
                Charge::BeyondUse
            }
        }
    }

    /// Whether the pool is the slice a run records, so that runs of another
    /// slice are charged elsewhere.
    fn counts_run(&self, memory: &MemoryLimit) -> bool {
        match self.kind {
            crate::capacity::PoolKind::SystemdSlice => self
                .slice
                .as_deref()
                .is_some_and(|slice| memory.slice() == slice),
            _ => true,
        }
    }

    /// What one run or starting launch adds to the pool's use.
    fn held(&self, requested: u64, current: Option<u64>) -> u64 {
        match self.charge() {
            Charge::Request => requested,
            Charge::WholeHold => floor(requested),
            Charge::BeyondUse => floor(requested).saturating_sub(current.unwrap_or(0)),
        }
    }

    /// The host `MemAvailable` below which admission refuses a run.
    pub fn default_host_reserve_bytes(&self) -> u64 {
        match self.kind {
            crate::capacity::PoolKind::EnclosingCgroup => ENCLOSED_HOST_RESERVE_BYTES,
            _ => DEFAULT_HOST_RESERVE_BYTES,
        }
    }

    /// What keeps the runs bounded whatever admission decides.
    fn kernel_bound(&self) -> &'static str {
        match self.kind {
            crate::capacity::PoolKind::SystemdSlice => {
                "the slice's MemoryMax still bounds every run together"
            }
            crate::capacity::PoolKind::Subtree => {
                "the subtree's limit still bounds every run together"
            }
            crate::capacity::PoolKind::EnclosingCgroup => {
                "the enclosing cgroup's limit still bounds every run together"
            }
            crate::capacity::PoolKind::Ledger => "no kernel limit bounds the runs together",
        }
    }

    /// The pool's identity: the same on every store and launch of this user
    /// that shares it.
    fn key(&self) -> String {
        let of = |kind: &str| match &self.path {
            Some(path) => format!("{kind}:{path}"),
            None => match &self.slice {
                Some(slice) => format!("{kind}:{slice}"),
                None => kind.to_owned(),
            },
        };
        match self.kind {
            crate::capacity::PoolKind::SystemdSlice => of("slice"),
            crate::capacity::PoolKind::Subtree => of("subtree"),
            crate::capacity::PoolKind::EnclosingCgroup => of("enclosing"),
            crate::capacity::PoolKind::Ledger => "ledger".to_owned(),
        }
    }

    /// Where the pool's lock and reservations live. The directory comes from
    /// the user's state home rather than from a store, so every store that
    /// user runs shares one ledger per pool; a store whose state lives
    /// elsewhere names [`ADMISSION_DIR_VARIABLE`].
    fn directory(&self) -> Result<PathBuf> {
        let base = match std::env::var_os(ADMISSION_DIR_VARIABLE) {
            Some(value) if !value.is_empty() => PathBuf::from(value),
            _ => {
                let state_home = match std::env::var_os("XDG_STATE_HOME") {
                    Some(value) if !value.is_empty() => PathBuf::from(value),
                    _ => PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?)
                        .join(".local/state"),
                };
                state_home.join("agent-delegate/pools")
            }
        };
        Ok(base.join(pool_slug(&self.key())))
    }
}

/// A directory name for a pool's identity: a readable prefix and a digest of
/// the whole, so two pools whose paths share a prefix stay apart within a
/// file name's length.
fn pool_slug(key: &str) -> String {
    let prefix: String = key
        .chars()
        .take(64)
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    format!("{prefix}-{:016x}", digest(key))
}

fn digest(key: &str) -> u64 {
    let mut digest = 0xcbf2_9ce4_8422_2325u64;
    for byte in key.as_bytes() {
        digest ^= u64::from(*byte);
        digest = digest.wrapping_mul(0x0000_0100_0000_01b3);
    }
    digest
}

/// `path` with symlinks resolved where the filesystem allows it, so two
/// spellings of one directory compare equal.
fn canonical(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// The pool `capacity` describes, budgeted under `budget`.
pub fn pool(capacity: &crate::capacity::Capacity, budget: &Budget) -> Result<Pool> {
    use crate::capacity::{CapacitySource, Mechanism, PoolKind};
    let (kind, source) = match capacity.mechanism {
        Mechanism::Systemd => (PoolKind::SystemdSlice, CapacitySource::SystemdSlice),
        Mechanism::Cgroup => (PoolKind::Subtree, CapacitySource::DelegatedSubtree),
        Mechanism::Accounting => (PoolKind::EnclosingCgroup, CapacitySource::EnclosingCgroup),
        Mechanism::Ledger => (PoolKind::Ledger, CapacitySource::Unknown),
    };
    // An enclosing cgroup's capacity is the limit the host set. Every other
    // pool carries its own, which any limit read above it still clamps.
    let capacity_bytes = match capacity.mechanism {
        Mechanism::Accounting => capacity
            .memory
            .limit_bytes
            .context("the enclosing cgroup carries the pool's capacity")?,
        _ => budget
            .configured_total_bytes
            .unwrap_or(DEFAULT_TOTAL_BYTES)
            .min(capacity.memory.limit_bytes.unwrap_or(u64::MAX)),
    };
    let reserve_bytes = budget.reserve_bytes.unwrap_or_else(|| match kind {
        PoolKind::EnclosingCgroup => GIB.max(share(capacity_bytes, ENCLOSING_RESERVE_PERCENT)),
        _ => 0,
    });
    let high_bytes = match kind {
        PoolKind::EnclosingCgroup => capacity.memory.high_bytes,
        _ => None,
    };
    let budget_bytes = high_bytes.map_or_else(
        || capacity_bytes.saturating_sub(reserve_bytes),
        |high| capacity_bytes.saturating_sub(reserve_bytes).min(high),
    );
    Ok(Pool {
        kind,
        path: capacity.pool.path.clone(),
        slice: match kind {
            PoolKind::Ledger | PoolKind::EnclosingCgroup => None,
            _ => budget.slice.clone().into(),
        },
        limit_bytes: match kind {
            PoolKind::Ledger => None,
            _ => Some(capacity_bytes),
        },
        source,
        high_bytes,
        reserve_bytes,
        budget_bytes,
        pressure_full_avg10: match kind {
            PoolKind::Ledger => None,
            _ => capacity.memory.pressure.full_avg10,
        },
        pressure_full_percent: budget.pressure_full_percent,
    })
}

/// What admission charges in one pool.
#[derive(Debug, Clone, Default, Serialize, Eq, PartialEq)]
pub struct Usage {
    /// The pool's working set, `memory.current` less the reclaimable
    /// `inactive_file`; absent when the pool measures nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_set_bytes: Option<u64>,
    /// Why the pool's counters could not be read. Admission refuses while it
    /// is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unreadable: Option<String>,
    /// The live runs in the pool, whichever store launched them, and the
    /// launches of any store still holding a reservation for one.
    pub runs: usize,
    /// What they hold beyond the pool's working set.
    pub held_bytes: u64,
}

impl Usage {
    /// The pool's use plus what its runs hold.
    pub fn charged_bytes(&self) -> u64 {
        self.working_set_bytes.unwrap_or(0) + self.held_bytes
    }
}

/// A run's floor: the part of its request admission charges before the run
/// has grown into it.
fn floor(requested: u64) -> u64 {
    requested.min(FLOOR_BYTES)
}

fn memory_current(cgroup: &Path) -> Option<u64> {
    fs::read_to_string(cgroup.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// The pool's working set, and why it could not be read.
///
/// `inactive_file` is the reclaimable share of `memory.current`, so counting
/// it as used would refuse runs the kernel has room for. A pool that cannot
/// report it is charged its whole `memory.current`: a counter nobody can read
/// is never nothing. A slice no scope has created yet is empty.
fn pool_use(pool: &Pool, root: &Path) -> (Option<u64>, Option<String>) {
    let Some(path) = pool.path.as_deref() else {
        return (None, None);
    };
    let dir = root.join(path.trim_start_matches('/'));
    let counter = dir.join("memory.current");
    let current = match fs::read_to_string(&counter) {
        Ok(text) => match text.trim().parse::<u64>() {
            Ok(bytes) => bytes,
            Err(_) => {
                return (
                    None,
                    Some(format!(
                        "cannot parse {} {:?}",
                        counter.display(),
                        text.trim()
                    )),
                )
            }
        },
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && pool.kind == crate::capacity::PoolKind::SystemdSlice =>
        {
            return (Some(0), None)
        }
        Err(error) => {
            return (
                None,
                Some(format!("cannot read {}: {error}", counter.display())),
            )
        }
    };
    let inactive_file = fs::read_to_string(dir.join("memory.stat"))
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next()? == "inactive_file")
                    .then(|| fields.next()?.parse::<u64>().ok())
                    .flatten()
            })
        })
        .unwrap_or(0);
    (Some(current.saturating_sub(inactive_file)), None)
}

/// What one live run or starting launch holds in `pool`.
fn run_hold(pool: &Pool, memory: &MemoryLimit, root: &Path) -> u64 {
    let current = match pool.charge() {
        Charge::BeyondUse => memory
            .cgroup
            .as_deref()
            .and_then(|cgroup| memory_current(&root.join(cgroup.trim_start_matches('/')))),
        _ => None,
    };
    pool.held(memory.requested_bytes, current)
}

/// Whether the run record at `paths` has recorded an exit.
fn recorded_exit(paths: &crate::RunPaths) -> bool {
    matches!(paths.read_exit_stored(), Ok(Some(_)))
}

/// Whether the store at `root` recorded an exit for `handle`.
fn recorded_exit_of(root: &Path, handle: &str) -> bool {
    crate::RunStore::new(root)
        .paths(handle)
        .is_ok_and(|paths| recorded_exit(&paths))
}

/// A launch as the pool identifies it: the store holding its run record and
/// the handle naming it there. A scan meets one launch as that store's run
/// record, as the registration it publishes and, until the registration is
/// visible, as its reservation; all three name one run.
type Launch = (PathBuf, String);

/// The use of `pool` and what the live runs in it hold, with cgroups read
/// beneath `root`. A run stays charged while its scope, its supervisor before
/// an exit or a process in its own group survives, in whichever store launched
/// it. A reservation holds a launch's share while any process of its run
/// survives, and while its launcher lives before it has recorded one; it holds
/// nothing once neither remains. Reservations and registrations are shared by
/// every store, so a launch here sees a launch elsewhere, and each launch is
/// charged once however many of its records a scan finds. `reap` removes spent
/// reservations and retired registrations; status reads with it unset so it
/// writes nothing.
fn usage_in(store: &crate::RunStore, pool: &Pool, root: &Path, reap: bool) -> Result<Usage> {
    let (working_set_bytes, unreadable) = pool_use(pool, root);
    let mut usage = Usage {
        working_set_bytes,
        unreadable,
        ..Usage::default()
    };
    let processes = Processes::new(root);
    let mine = canonical(store.root());
    let mut charged: HashSet<Launch> = HashSet::new();
    for paths in store.list_paths()? {
        let Ok(meta) = paths.read_meta() else {
            continue;
        };
        let Some(memory) = meta.memory.as_ref() else {
            continue;
        };
        if crate::admission::queued(&paths)
            || meta.codex_daemon.is_some()
            || meta.hosted.is_some()
            || !pool.counts_run(memory)
        {
            continue;
        }
        let survivors = Survivors {
            supervisor: meta.supervisor_pid.zip(meta.supervisor_start_time_ticks),
            child: meta.child_pid.zip(meta.child_start_time_ticks),
            scope: memory.cgroup.as_deref(),
        };
        if !processes.survive(&survivors, recorded_exit(&paths)) {
            continue;
        }
        usage.runs += 1;
        usage.held_bytes += run_hold(pool, memory, root);
        charged.insert((mine.clone(), paths.handle.clone()));
    }
    #[cfg(test)]
    tests::between_scans(store);
    // A registration is what every other store charges once a launch has
    // started, so it is read before the reservation it replaces.
    charge_registrations(pool, root, &processes, reap, &mut charged, &mut usage)?;
    charge_reservations(
        pool,
        root,
        &processes,
        reap,
        &mine,
        &mut charged,
        &mut usage,
    )?;
    Ok(usage)
}

/// Charge what the pool's registrations hold for other stores, and retire the
/// ones whose runs have no process left. A registration is the only thing that
/// keeps a live run's hold visible to another store's launch, and a launch
/// whose store-recorded run is already charged is one run, not two.
fn charge_registrations(
    pool: &Pool,
    root: &Path,
    processes: &Processes,
    reap: bool,
    charged: &mut HashSet<Launch>,
    usage: &mut Usage,
) -> Result<()> {
    let entries = match fs::read_dir(active_dir(pool)?) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("read pool run registrations"),
    };
    let key = pool.key();
    for entry in entries {
        let path = entry.context("read pool run registration entry")?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let Some(record) = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Active>(&bytes).ok())
        else {
            continue;
        };
        if record.pool != key || !pool.counts_run(&record.memory) {
            continue;
        }
        if !processes.survive(
            &record.survivors(),
            recorded_exit_of(&record.store, &record.handle),
        ) {
            if reap {
                let _ = fs::remove_file(&path);
            }
            continue;
        }
        if !charged.insert((record.store.clone(), record.handle.clone())) {
            continue;
        }
        usage.runs += 1;
        usage.held_bytes += run_hold(pool, &record.memory, root);
    }
    Ok(())
}

/// Charge each launch its reservation still stands for, and retire the ones
/// with nothing left. A reservation is the pool's only record of a launch
/// until the registration of its run is visible, so a launch whose record is
/// not charged already holds the run's charge through it, even where the
/// registration could not be written. A launch already charged through its run
/// record or its registration is skipped, so the records that coexist while a
/// launch publishes charge it once.
fn charge_reservations(
    pool: &Pool,
    root: &Path,
    processes: &Processes,
    reap: bool,
    mine: &Path,
    charged: &mut HashSet<Launch>,
    usage: &mut Usage,
) -> Result<()> {
    let key = pool.key();
    match fs::read_dir(reservations_dir(pool)?) {
        Ok(entries) => {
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
                if pending.pool != key {
                    continue;
                }
                let identity = pending.identity();
                let already = match &identity {
                    Some(identity) => charged.contains(identity),
                    // A reservation written before its store was recorded
                    // names its launch by handle alone.
                    None => charged.contains(&(mine.to_path_buf(), pending.handle.clone())),
                };
                if already {
                    continue;
                }
                let Some(held) = reservation_hold(pool, &pending, processes, root) else {
                    if reap {
                        let _ = fs::remove_file(&path);
                    }
                    continue;
                };
                usage.runs += 1;
                usage.held_bytes += held;
                if let Some(identity) = identity {
                    charged.insert(identity);
                }
            }
        }
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(error).context("read memory reservations")
        }
        Err(_) => {}
    }
    Ok(())
}

/// What a reservation still charges the pool, or none once nothing of its
/// launch remains. The survival of its run's processes is what lets a
/// reservation stand in for a registration that could not be written; a
/// launch that has recorded no process yet holds while its launching process
/// lives.
fn reservation_hold(
    pool: &Pool,
    pending: &Pending,
    processes: &Processes,
    root: &Path,
) -> Option<u64> {
    if let Some((meta, exited)) = pending.run_record() {
        let survivors = Survivors {
            supervisor: meta.supervisor_pid.zip(meta.supervisor_start_time_ticks),
            child: meta.child_pid.zip(meta.child_start_time_ticks),
            scope: meta
                .memory
                .as_ref()
                .and_then(|memory| memory.cgroup.as_deref()),
        };
        if processes.survive(&survivors, exited) {
            return Some(match meta.memory.as_ref() {
                Some(memory) => run_hold(pool, memory, root),
                None => pool.held(pending.requested_bytes, None),
            });
        }
        if exited {
            return None;
        }
    }
    crate::process::recorded_process_alive(pending.pid, pending.start_time_ticks)
        .then(|| pool.held(pending.requested_bytes, None))
}

/// A launch's claim on its pool, from admission until its run is registered.
#[derive(Debug, Deserialize, Serialize)]
struct Pending {
    handle: String,
    /// The pool's identity, which every store's launches agree on.
    pool: String,
    /// The store whose run record this launch writes. Absent in a reservation
    /// written before the store was recorded.
    #[serde(default)]
    store: Option<PathBuf>,
    requested_bytes: u64,
    /// The launching process, whose exit makes the reservation stale.
    pid: u32,
    start_time_ticks: u64,
}

impl Pending {
    /// The launch this reservation belongs to, as every scan names it.
    fn identity(&self) -> Option<Launch> {
        self.store
            .as_ref()
            .map(|store| (canonical(store), self.handle.clone()))
    }

    /// The run record the launch has written, with whether it records an exit.
    fn run_record(&self) -> Option<(crate::RunMeta, bool)> {
        let store = self.store.as_deref()?;
        let paths = crate::RunStore::new(store).paths(&self.handle).ok()?;
        let meta = paths.read_meta().ok()?;
        Some((meta, recorded_exit(&paths)))
    }
}

fn reservations_dir(pool: &Pool) -> Result<PathBuf> {
    Ok(pool.directory()?.join("reservations"))
}

/// Where the pool keeps the runs it charges, beside its reservations.
fn active_dir(pool: &Pool) -> Result<PathBuf> {
    Ok(pool.directory()?.join("runs"))
}

/// A live run as the pool keeps it: what it holds, which store owns the run
/// record, and the processes its hold lasts for. Registrations live in the
/// pool's own directory, so a launch in any store charges the same runs.
#[derive(Debug, Deserialize, Serialize)]
struct Active {
    /// The pool's identity, so a registration that names another pool is not
    /// charged to this one.
    pool: String,
    /// The store holding the run record, so the store that launched the run
    /// does not charge it twice.
    store: PathBuf,
    handle: String,
    memory: MemoryLimit,
    #[serde(default)]
    supervisor_pid: Option<u32>,
    #[serde(default)]
    supervisor_start_time_ticks: Option<u64>,
    #[serde(default)]
    child_pid: Option<u32>,
    #[serde(default)]
    child_start_time_ticks: Option<u64>,
}

impl Active {
    fn survivors(&self) -> Survivors<'_> {
        Survivors {
            supervisor: self.supervisor_pid.zip(self.supervisor_start_time_ticks),
            child: self.child_pid.zip(self.child_start_time_ticks),
            scope: self.memory.cgroup.as_deref(),
        }
    }
}

/// The processes that keep a run's hold: the supervisor outside the run's
/// scope, the backend's own process group, and the scope that group runs in.
struct Survivors<'a> {
    supervisor: Option<(u32, u64)>,
    child: Option<(u32, u64)>,
    scope: Option<&'a str>,
}

/// What still uses the pool physically, read from the cgroup tree and one
/// `/proc` listing per scan.
struct Processes {
    root: PathBuf,
    /// The process groups carrying a running process, read at most once, or
    /// none when `/proc` cannot be listed; then a group is never called empty.
    groups: std::cell::OnceCell<Option<std::collections::HashSet<i32>>>,
}

impl Processes {
    fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            groups: std::cell::OnceCell::new(),
        }
    }

    /// Whether any process of the run still uses the pool. The supervisor
    /// counts until the run records an exit, which is its own statement that
    /// the backend is over. An exit record alone releases nothing, since a
    /// descendant outlives it and a killed supervisor leaves a backend behind:
    /// the scope's population and the run's own process group each keep the
    /// hold.
    fn survive(&self, survivors: &Survivors<'_>, exited: bool) -> bool {
        if !exited
            && survivors
                .supervisor
                .is_some_and(|(pid, start)| crate::process::recorded_process_alive(pid, start))
        {
            return true;
        }
        if let Some(populated) = self.scope_populated(survivors.scope) {
            return populated;
        }
        let Some((group, start)) = survivors.child else {
            return false;
        };
        if crate::process::process_start_time_ticks(group).is_some_and(|actual| actual != start) {
            return false;
        }
        self.groups
            .get_or_init(crate::process::running_process_groups)
            .as_ref()
            .is_none_or(|groups| groups.contains(&(group as i32)))
    }

    /// Whether the run's scope still counts a process, from its
    /// `cgroup.events`; none when the run records no scope or the scope is
    /// gone, leaving the run's process group as the evidence.
    fn scope_populated(&self, scope: Option<&str>) -> Option<bool> {
        let scope = scope?;
        let events = self
            .root
            .join(scope.trim_start_matches('/'))
            .join("cgroup.events");
        let text = fs::read_to_string(events).ok()?;
        text.lines().find_map(|line| {
            let (name, value) = line.split_once(char::is_whitespace)?;
            (name == "populated").then(|| value.trim() == "1")
        })
    }
}

/// The pool's admission lock. One launch at a time holds it from reading what
/// admission charges until its reservation is written, so concurrent
/// launches cannot each find the room only one of them fits in. Every store
/// that shares the pool takes the same lock.
pub struct AdmissionLock {
    _file: fs::File,
    dir: PathBuf,
    pool: Pool,
}

/// Wait for the admission lock of `pool`.
pub fn lock_admission(pool: &Pool) -> Result<AdmissionLock> {
    let dir = reservations_dir(pool)?;
    let lock = dir.with_file_name(ADMISSION_LOCK);
    fs::create_dir_all(lock.parent().context("the pool directory has a parent")?)
        .with_context(|| format!("create pool directory {}", dir.display()))?;
    Ok(AdmissionLock {
        _file: lock_file(&lock)?,
        dir,
        pool: pool.clone(),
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
    /// Reserve what `requested_bytes` holds for run `handle` of `store` and
    /// release the lock.
    pub fn reserve(
        self,
        store: &crate::RunStore,
        handle: &str,
        requested_bytes: u64,
    ) -> Result<Reservation> {
        let pid = std::process::id();
        let pending = Pending {
            handle: handle.to_owned(),
            pool: self.pool.key(),
            store: Some(canonical(store.root())),
            requested_bytes,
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
            pool: self.pool,
            retire: true,
        })
    }
}

/// A written reservation; dropping it removes it under the admission lock,
/// so a scan in progress sees either the reservation or the live run it
/// became. The drop waits at most [`RETIRE_WAIT`] for that lock, so a stalled
/// scan never holds a started launch; a reservation it cannot retire stays
/// behind, where scans charge it once beside its live run and reap it once
/// nothing of the run remains. A reservation whose run could not be registered
/// is never retired: it is the pool's only record of that run's charge. Its
/// holder must hold no run-store lock when it drops.
pub struct Reservation {
    path: PathBuf,
    lock: PathBuf,
    pool: Pool,
    /// Whether dropping retires the reservation. A started launch clears it
    /// until its registration is visible, so a registration that fails keeps
    /// the pool charging the run.
    retire: bool,
}

/// How long retiring a reservation waits for the admission lock.
pub const RETIRE_WAIT: Duration = Duration::from_secs(2);

impl Reservation {
    /// Publish the run this reservation became, so every store's launch
    /// charges it, and retire the reservation. The registration is written
    /// before the reservation is unlinked, so a scan counts one or the other;
    /// a registration that cannot be written leaves the reservation charging
    /// the run.
    pub fn publish(mut self, store: &crate::RunStore, paths: &crate::RunPaths) -> Result<()> {
        // The backend is live from here on, so the pool charges the run
        // through this reservation until the registration carries it.
        self.retire = false;
        let meta = paths.read_meta()?;
        let Some(memory) = meta.memory.clone() else {
            self.retire = true;
            return Ok(());
        };
        let record = Active {
            pool: self.pool.key(),
            store: canonical(store.root()),
            handle: paths.handle.clone(),
            memory,
            supervisor_pid: meta.supervisor_pid,
            supervisor_start_time_ticks: meta.supervisor_start_time_ticks,
            child_pid: meta.child_pid,
            child_start_time_ticks: meta.child_start_time_ticks,
        };
        let dir = active_dir(&self.pool)?;
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        // Named for the store and handle, so a long handle cannot overflow a
        // file name; the record itself names the run.
        let name = format!(
            "{:016x}.json",
            digest(&format!("{}\0{}", record.store.display(), record.handle))
        );
        let staging = dir.join(format!(".{name}"));
        fs::write(&staging, serde_json::to_vec(&record)?)
            .with_context(|| format!("write {}", staging.display()))?;
        fs::rename(&staging, dir.join(&name)).with_context(|| format!("publish {name}"))?;
        self.retire = true;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.retire {
            return;
        }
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

/// What admission charges in `pool` for `store`.
pub fn usage(store: &crate::RunStore, pool: &Pool) -> Result<Usage> {
    usage_in(store, pool, &cgroup_root(), true)
}

/// What `pool` holds for `store`, read without reaping stale reservations.
pub fn usage_status(store: &crate::RunStore, pool: &Pool) -> Result<Usage> {
    usage_in(store, pool, &cgroup_root(), false)
}

/// The host's memory headroom: pressure outside the pool, from the desktop,
/// browsers and lead harnesses, that pool accounting cannot see.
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

/// This host's `MemAvailable`: the headroom outside every pool.
pub fn available() -> Option<u64> {
    host(0).available_bytes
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

/// Admit a run requesting `request_bytes` beside `usage` in `pool`. A run
/// refuses when its request would take the pool's working set plus what the
/// runs hold past the pool's budget, while the pool's use cannot be read,
/// while the pool's own memory pressure is at or above its threshold, or
/// while the host's `MemAvailable` is below its reserve; an unreadable
/// `MemAvailable` refuses nothing. With `overcommit` it returns the warning
/// to print instead, since the limits the kernel enforces on the pool still
/// bind every run.
pub fn admit(
    pool: &Pool,
    usage: &Usage,
    host: &Host,
    request_bytes: u64,
    overcommit: bool,
) -> Result<Option<String>> {
    let after = usage.charged_bytes() + request_bytes;
    let over_budget = after > pool.budget_bytes;
    let short = host
        .available_bytes
        .filter(|available| *available < host.reserve_bytes);
    let pressed = pool
        .pressure_full_avg10
        .filter(|full| *full >= pool.pressure_full_percent);
    if !over_budget && short.is_none() && pressed.is_none() && usage.unreadable.is_none() {
        return Ok(None);
    }
    let mut reasons = Vec::new();
    let mut remedies = Vec::new();
    if let Some(reason) = &usage.unreadable {
        reasons.push(format!("{} use is unknown: {reason}", pool.name()));
    }
    if over_budget {
        reasons.push(budget_account(pool, usage, request_bytes, after));
        remedies.push("pass a smaller --memory-max");
    }
    if let Some(full) = pressed {
        reasons.push(format!(
            "{} memory.pressure full avg10 is {full:.1}%, at or above the {}% memory_pressure_full",
            pool.name(),
            pool.pressure_full_percent
        ));
        remedies.push("wait for the pool's memory pressure to fall");
    }
    if let Some(available) = short {
        reasons.push(format!(
            "host MemAvailable is {}, below the {} memory_host_reserve",
            gib(available),
            gib(host.reserve_bytes)
        ));
        remedies.push("free memory outside the pool");
    }
    remedies.push("wait for a run to finish");
    if short.is_some() {
        remedies.push("lower memory_host_reserve in config.json");
    }
    let reasons = reasons.join("; ");
    if overcommit {
        return Ok(Some(format!(
            "memory overcommitted: {reasons}; {}",
            pool.kernel_bound()
        )));
    }
    let remedies = remedies.join(", ");
    let mut remedies = remedies.chars();
    let first = remedies.next().map(|c| c.to_ascii_uppercase());
    Err(crate::receipt::AdmissionRefused(format!(
        "{ADMISSION_REFUSED}: {reasons}. {}{}, or pass --memory-overcommit to start it anyway",
        first.map(String::from).unwrap_or_default(),
        remedies.as_str()
    ))
    .into())
}

/// What the pool used, what its runs hold and what this run asks for, against
/// its budget.
fn budget_account(pool: &Pool, usage: &Usage, request_bytes: u64, after: u64) -> String {
    let mut used = Vec::new();
    if let Some(working_set) = usage.working_set_bytes {
        used.push(format!("{} uses {}", pool.name(), gib(working_set)));
    }
    if usage.runs > 0 {
        let held = gib(usage.held_bytes);
        let one = usage.runs == 1;
        let noun = if one { "run" } else { "runs" };
        let charge = match (pool.charge(), one) {
            (Charge::BeyondUse, true) => format!("holds {held} more of its floor"),
            (Charge::BeyondUse, false) => format!("hold {held} more of their floors"),
            (Charge::WholeHold, true) => format!("holds {held} more of its hold"),
            (Charge::WholeHold, false) => format!("hold {held} more of their holds"),
            (Charge::Request, true) => format!("is charged its whole request, {held}"),
            (Charge::Request, false) => format!("are charged their whole requests, {held}"),
        };
        used.push(format!("{} live or starting {noun} {charge}", usage.runs));
    }
    let used = match used.is_empty() {
        true => String::new(),
        false => format!("{}, so ", used.join(" and ")),
    };
    format!(
        "{used}this run's {} would bring it to {}, past the {} budget",
        gib(request_bytes),
        gib(after),
        gib(pool.budget_bytes),
    )
}

/// A memory scope `prepare` readied: its unit, the control group it will
/// have beneath its slice, and the systemd-run option that keeps the
/// helper's command line verbatim.
#[derive(Debug, Clone)]
pub struct Scope {
    pub unit: String,
    pub cgroup: String,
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
    let slice = crate::user_unit::probe(
        Command::new("systemctl").args([
            "--user",
            "show",
            "--property=ControlGroup",
            "--value",
            limit.slice(),
        ]),
        deadline,
    )
    .ok()
    .filter(|output| output.status.success())
    .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
    .filter(|path| path.starts_with('/'))
    .ok_or_else(|| {
        format!(
            "delegated memory scope unavailable: the user manager does not report {}'s control group",
            limit.slice()
        )
    })?;
    let unit = limit.unit(handle);
    Ok(Scope {
        cgroup: format!("{}/{unit}.scope", slice.trim_end_matches('/')),
        unit,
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
    if let Some(quota) = limit.cpu_quota {
        command.args(["-p", &format!("CPUQuota={}%", quota.percent)]);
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

/// The control group a scope helper found itself in, before it started any
/// backend: its path and the identity of its directory, which a scope of the
/// same name started again does not share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeIdentity {
    pub dev: u64,
    pub ino: u64,
}

/// Empty the scope a launch started, whose control group is at `cgroup`:
/// `Ok` only on evidence read from the cgroup tree that no process of it is
/// left, otherwise what failed.
///
/// With the `identity` its helper recorded, only that generation of the
/// scope is read or killed, through its directory opened and checked against
/// the identity; that generation being gone is the evidence. Nothing is
/// stopped through the user manager, which knows the scope only by name.
///
/// With none recorded, the helper never reached the point where it records
/// it, which comes before it starts any backend. The scope can then hold at
/// most the helper itself, which dies with its supervisor and otherwise gives
/// up within its five-second wait for readiness. Nothing is signalled: the
/// path, whichever generation it holds, must show no process.
pub fn empty_scope(
    cgroup: &str,
    identity: Option<ScopeIdentity>,
) -> std::result::Result<(), String> {
    let root = Path::new(CGROUP_FS);
    if !root.join("cgroup.controllers").is_file() {
        return Err(format!("no cgroup v2 tree is mounted at {CGROUP_FS}"));
    }
    let path = root.join(cgroup.trim_start_matches('/'));
    let Some(identity) = identity else {
        return match holds_processes(&path, cgroup)? {
            false => Ok(()),
            true => Err(format!(
                "control group {cgroup} holds processes and the launch recorded no identity for its scope, so none of them is signalled"
            )),
        };
    };
    let dir = match fs::File::open(&path) {
        Ok(dir) => dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("open control group {cgroup}: {error}")),
    };
    let opened = dir
        .metadata()
        .map_err(|error| format!("stat control group {cgroup}: {error}"))?;
    {
        use std::os::unix::fs::MetadataExt;
        if (opened.dev(), opened.ino()) != (identity.dev, identity.ino) {
            return Ok(());
        }
    }
    // Every read and kill below goes through the directory opened above,
    // which a scope started again under the same name is not.
    let base = {
        use std::os::fd::AsRawFd;
        PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()))
    };
    if !holds_processes(&base, cgroup)? {
        return Ok(());
    }
    let mut failures = Vec::new();
    if let Err(error) = kill_cgroup(&base, cgroup) {
        failures.push(error);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if !holds_processes(&base, cgroup)? {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    failures.push(format!("processes remain in control group {cgroup}"));
    Err(failures.join("; "))
}

/// The cgroup filesystem the scopes of runs are found in.
const CGROUP_FS: &str = "/sys/fs/cgroup";

/// Whether the control group at `dir`, named `cgroup` in messages, holds a
/// process: `false` when it is gone or its `cgroup.events` reports it
/// unpopulated, an error when that cannot be read.
fn holds_processes(dir: &Path, cgroup: &str) -> std::result::Result<bool, String> {
    match fs::read_to_string(dir.join("cgroup.events")) {
        Ok(text) => text
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(char::is_whitespace)?;
                (name == "populated").then(|| value.trim() != "0")
            })
            .ok_or_else(|| format!("{cgroup}/cgroup.events has no populated field")),
        // A control group is removed only once empty.
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ENODEV) =>
        {
            Ok(false)
        }
        Err(error) => Err(format!("read {cgroup}/cgroup.events: {error}")),
    }
}

/// Kill every process in the control group at `dir`, named `cgroup` in
/// messages, and its descendants: through `cgroup.kill` where the kernel
/// offers it, otherwise, or when it cannot be written, by signalling each
/// process `cgroup.procs` lists that is still listed once pinned.
fn kill_cgroup(dir: &Path, cgroup: &str) -> std::result::Result<(), String> {
    let kill = dir.join("cgroup.kill");
    let mut failures = Vec::new();
    if kill.is_file() {
        match fs::write(&kill, b"1") {
            Ok(()) => return Ok(()),
            Err(error) => failures.push(format!("write {cgroup}/cgroup.kill: {error}")),
        }
    }
    let mut pending = vec![(dir.to_path_buf(), cgroup.to_owned())];
    while let Some((group, name)) = pending.pop() {
        let procs = group.join("cgroup.procs");
        let listed = |procs: &Path| -> std::io::Result<Vec<i32>> {
            Ok(fs::read_to_string(procs)?
                .split_whitespace()
                .filter_map(|pid| pid.parse().ok())
                .collect())
        };
        match listed(&procs) {
            Ok(pids) => {
                for pid in pids {
                    if let Err(error) = signal_listed(pid, || listed(&procs)) {
                        failures.push(format!("kill {pid}: {error}"));
                    }
                }
            }
            Err(error) => failures.push(format!("read {name}/cgroup.procs: {error}")),
        }
        if let Ok(entries) = fs::read_dir(&group) {
            pending.extend(
                entries
                    .flatten()
                    .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
                    .map(|entry| {
                        let child = format!("{name}/{}", entry.file_name().to_string_lossy());
                        (entry.path(), child)
                    }),
            );
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

/// SIGKILL the process `pid`, pinned by a pidfd, only when `listed` still
/// names it once pinned, so a reused pid outside the control group is never
/// signalled. A process already gone is no failure.
fn signal_listed(pid: i32, listed: impl Fn() -> std::io::Result<Vec<i32>>) -> std::io::Result<()> {
    // SAFETY: pidfd_open(2) with a pid and no flags; the result is checked.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd == -1 {
        let error = std::io::Error::last_os_error();
        return if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(error)
        };
    }
    // SAFETY: `fd` is a pidfd this function owns from here on.
    let pidfd = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd as i32) };
    if !listed()?.contains(&pid) {
        return Ok(());
    }
    // SAFETY: pidfd_send_signal(2) on the pinned process, with no siginfo.
    let sent = unsafe {
        use std::os::fd::AsRawFd;
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if sent == -1 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error);
        }
    }
    Ok(())
}

/// Whether a supervisor, backend group or populated scope retains a launch.
pub(crate) fn launch_survives(meta: &crate::RunMeta, exited: bool) -> bool {
    Processes::new(&cgroup_root()).survive(
        &Survivors {
            supervisor: meta.supervisor_pid.zip(meta.supervisor_start_time_ticks),
            child: meta.child_pid.zip(meta.child_start_time_ticks),
            scope: meta.memory.as_ref().and_then(|m| m.cgroup.as_deref()),
        },
        exited,
    )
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
        let pool = test_pool();
        let held = lock_file(&lock).unwrap();
        let started = Instant::now();
        drop(Reservation {
            path: path.clone(),
            lock: lock.clone(),
            pool: pool.clone(),
            retire: true,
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
            pool,
            retire: true,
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
            cpu_quota: None,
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
            cpu_quota: None,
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

    /// The pool's budget leaves its reserve free and, for a pool the host
    /// owns, stays under that pool's own throttle. The rejected behaviour is
    /// a budget at the limit, which leaves the kernel no room to reclaim
    /// before it kills, and a configured budget that ignores a lower limit
    /// above it.
    #[test]
    fn the_pool_budget_leaves_its_reserve_and_throttle() {
        let enclosing = crate::capacity::Capacity {
            mechanism: crate::capacity::Mechanism::Accounting,
            rejected: Vec::new(),
            pool: crate::capacity::Pool {
                kind: crate::capacity::PoolKind::EnclosingCgroup,
                path: Some("/container".into()),
                source: crate::capacity::CapacitySource::EnclosingCgroup,
            },
            memory: crate::capacity::MemoryFacts {
                limit_bytes: Some(15 * GIB),
                high_bytes: Some(9 * GIB),
                ..Default::default()
            },
            cpu: Default::default(),
        };
        let budget = budget_from(&config(Some("16G"), None)).unwrap();
        let enclosed = pool(&enclosing, &budget).unwrap();
        assert_eq!(enclosed.limit_bytes, Some(15 * GIB));
        assert_eq!(enclosed.reserve_bytes, GIB.max(15 * GIB / 10));
        assert_eq!(
            enclosed.budget_bytes,
            9 * GIB,
            "the throttle caps the budget"
        );
        assert_eq!(
            enclosed.default_host_reserve_bytes(),
            ENCLOSED_HOST_RESERVE_BYTES
        );
        assert_eq!(enclosed.high_bytes, Some(9 * GIB));

        let untrottled = crate::capacity::Capacity {
            memory: crate::capacity::MemoryFacts {
                limit_bytes: Some(15 * GIB),
                ..Default::default()
            },
            ..enclosing.clone()
        };
        assert_eq!(
            pool(&untrottled, &budget).unwrap().budget_bytes,
            15 * GIB - GIB.max(15 * GIB / 10)
        );

        let configured = crate::config::Config {
            memory_reserve: Some("2G".into()),
            memory_pressure_full: Some("5%".into()),
            ..Default::default()
        };
        let reserved = pool(&enclosing, &budget_from(&configured).unwrap()).unwrap();
        assert_eq!(reserved.reserve_bytes, 2 * GIB);
        assert_eq!(reserved.pressure_full_percent, 5.0);
        assert!(budget_from(&config(None, Some("0%"))).is_err());
        assert!(budget_from(&config(None, Some("101%"))).is_err());

        let ledger = crate::capacity::Capacity {
            mechanism: crate::capacity::Mechanism::Ledger,
            rejected: Vec::new(),
            pool: crate::capacity::Pool {
                kind: crate::capacity::PoolKind::Ledger,
                path: None,
                source: crate::capacity::CapacitySource::Unknown,
            },
            memory: crate::capacity::MemoryFacts {
                pressure: crate::capacity::Pressure {
                    full_avg10: Some(0.0),
                    some_avg10: Some(0.0),
                },
                ..Default::default()
            },
            cpu: Default::default(),
        };
        let empty = pool(&ledger, &budget).unwrap();
        assert_eq!(empty.limit_bytes, None);
        assert_eq!(empty.budget_bytes, 16 * GIB);
        assert_eq!(empty.reserve_bytes, 0);
        assert_eq!(
            empty.pressure_full_avg10, None,
            "host pressure is not the pool's"
        );
        assert_eq!(
            empty.default_host_reserve_bytes(),
            DEFAULT_HOST_RESERVE_BYTES
        );

        let slice = crate::capacity::Capacity {
            mechanism: crate::capacity::Mechanism::Systemd,
            rejected: Vec::new(),
            pool: crate::capacity::Pool {
                kind: crate::capacity::PoolKind::SystemdSlice,
                path: Some("/user.slice/agent-delegate-test.slice".into()),
                source: crate::capacity::CapacitySource::SystemdSlice,
            },
            memory: crate::capacity::MemoryFacts {
                limit_bytes: Some(12 * GIB),
                ..Default::default()
            },
            cpu: Default::default(),
        };
        let managed = pool(&slice, &budget).unwrap();
        assert_eq!(
            managed.limit_bytes,
            Some(12 * GIB),
            "a readable limit clamps"
        );
        assert_eq!(managed.budget_bytes, 12 * GIB);
        assert_eq!(managed.slice.as_deref(), Some(budget.slice.as_str()));
        assert_eq!(
            managed.high_bytes, None,
            "a pool agent-delegate throttles is not capped by its own throttle"
        );
    }

    /// The pool's working set is its `memory.current` less the reclaimable
    /// `inactive_file`, and its whole current when that stat cannot be read.
    /// The rejected behaviour is counting reclaimable cache as used, which
    /// refuses runs the kernel has room for, and counting an unreadable stat
    /// as idle, which refuses nothing.
    #[test]
    fn the_working_set_leaves_reclaimable_cache_out() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/working-set-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let dir = root.join("container");
        fs::create_dir_all(&dir).unwrap();
        let pool = Pool {
            kind: crate::capacity::PoolKind::EnclosingCgroup,
            path: Some("/container".into()),
            slice: None,
            limit_bytes: Some(16 * GIB),
            source: crate::capacity::CapacitySource::EnclosingCgroup,
            high_bytes: None,
            reserve_bytes: 0,
            budget_bytes: 16 * GIB,
            pressure_full_avg10: None,
            pressure_full_percent: DEFAULT_PRESSURE_FULL_PERCENT,
        };
        fs::write(dir.join("memory.current"), format!("{}\n", 12 * GIB)).unwrap();
        fs::write(
            dir.join("memory.stat"),
            format!("inactive_file {}\n", 6 * GIB),
        )
        .unwrap();
        assert_eq!(pool_use(&pool, &root), (Some(6 * GIB), None));
        fs::write(dir.join("memory.stat"), format!("anon {}\n", 12 * GIB)).unwrap();
        assert_eq!(pool_use(&pool, &root), (Some(12 * GIB), None));
        fs::remove_file(dir.join("memory.current")).unwrap();
        assert!(
            pool_use(&pool, &root).1.is_some(),
            "a missing counter is not zero"
        );
        let slice = Pool {
            kind: crate::capacity::PoolKind::SystemdSlice,
            path: Some("/slice".into()),
            ..pool.clone()
        };
        assert_eq!(
            pool_use(&slice, &root),
            (Some(0), None),
            "an uncreated slice is empty"
        );
        let ledger = Pool {
            kind: crate::capacity::PoolKind::Ledger,
            path: None,
            ..pool
        };
        assert_eq!(pool_use(&ledger, &root), (None, None));
        fs::remove_dir_all(root).unwrap();
    }

    /// The refusal names the pool's use, the live runs' holds, the request,
    /// the budget and the remedies; overcommit turns it into a warning.
    #[test]
    fn admission_refusal_names_the_figures_and_the_remedies() {
        let pool = Pool {
            kind: crate::capacity::PoolKind::SystemdSlice,
            path: Some("/user.slice/agent-delegate.slice".into()),
            slice: Some("agent-delegate.slice".into()),
            limit_bytes: Some(16 * GIB),
            source: crate::capacity::CapacitySource::SystemdSlice,
            high_bytes: None,
            reserve_bytes: 0,
            budget_bytes: 16 * GIB,
            pressure_full_avg10: Some(0.0),
            pressure_full_percent: DEFAULT_PRESSURE_FULL_PERCENT,
        };
        let fits = Usage {
            working_set_bytes: Some(6 * GIB),
            runs: 2,
            held_bytes: 2 * GIB,
            unreadable: None,
        };
        let roomy = Host {
            available_bytes: Some(20 * GIB),
            reserve_bytes: DEFAULT_HOST_RESERVE_BYTES,
        };
        assert_eq!(admit(&pool, &fits, &roomy, 8 * GIB, false).unwrap(), None);
        let full = Usage {
            working_set_bytes: Some(7 * GIB),
            ..fits.clone()
        };
        let refusal = admit(&pool, &full, &roomy, 8 * GIB, false)
            .unwrap_err()
            .to_string();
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
        let warning = admit(&pool, &full, &roomy, 8 * GIB, true).unwrap().unwrap();
        assert!(warning.contains("memory overcommitted"), "{warning}");
        assert!(
            warning.contains("the slice's MemoryMax still bounds every run together"),
            "{warning}"
        );

        let pressed = Host {
            available_bytes: Some(4 * GIB),
            ..roomy
        };
        let refusal = admit(&pool, &full, &pressed, 8 * GIB, false)
            .unwrap_err()
            .to_string();
        for expected in [
            "past the 16.0 GiB budget; host MemAvailable is 4.0 GiB, below the 6.0 GiB memory_host_reserve",
            "Pass a smaller --memory-max, free memory outside the pool, wait for a run to finish, lower memory_host_reserve in config.json, or pass --memory-overcommit",
        ] {
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
        let unreadable = Host {
            available_bytes: None,
            ..roomy
        };
        assert_eq!(
            admit(&pool, &fits, &unreadable, 8 * GIB, false).unwrap(),
            None
        );
    }

    /// New runs are refused while the pool's own `memory.pressure` is at or
    /// above its threshold, and overcommit starts one with a warning. The
    /// rejected behaviour is admitting work into a pool that is already
    /// stalling, which deepens the stall instead of relieving it.
    #[test]
    fn admission_refuses_while_the_pool_is_pressured() {
        let pool = Pool {
            kind: crate::capacity::PoolKind::EnclosingCgroup,
            path: Some("/container".into()),
            slice: None,
            limit_bytes: Some(16 * GIB),
            source: crate::capacity::CapacitySource::EnclosingCgroup,
            high_bytes: None,
            reserve_bytes: 0,
            budget_bytes: 16 * GIB,
            pressure_full_avg10: Some(2.0),
            pressure_full_percent: DEFAULT_PRESSURE_FULL_PERCENT,
        };
        let empty = Usage {
            working_set_bytes: Some(GIB),
            ..Usage::default()
        };
        let host = Host {
            available_bytes: Some(20 * GIB),
            reserve_bytes: ENCLOSED_HOST_RESERVE_BYTES,
        };
        let refusal = admit(&pool, &empty, &host, GIB, false)
            .unwrap_err()
            .to_string();
        for expected in [
            "the enclosing cgroup /container memory.pressure full avg10 is 2.0%, at or above the 1% memory_pressure_full",
            "Wait for the pool's memory pressure to fall",
        ] {
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
        let warning = admit(&pool, &empty, &host, GIB, true).unwrap().unwrap();
        assert!(warning.contains("memory overcommitted"), "{warning}");
        assert!(
            warning.contains("the enclosing cgroup's limit still bounds every run together"),
            "{warning}"
        );
        let calm = Pool {
            pressure_full_avg10: Some(0.5),
            ..pool.clone()
        };
        assert_eq!(admit(&calm, &empty, &host, GIB, false).unwrap(), None);
        let unreadable = Pool {
            pressure_full_avg10: None,
            ..calm
        };
        assert_eq!(admit(&unreadable, &empty, &host, GIB, false).unwrap(), None);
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
        assert_eq!(budget.host_reserve_bytes, None);
        let configured = crate::config::Config {
            memory_host_reserve: Some("2G".into()),
            ..Default::default()
        };
        assert_eq!(
            budget_from(&configured).unwrap().host_reserve_bytes,
            Some(2 * GIB)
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

    /// A ledger pool, whose retirement and publication paths touch no cgroup.
    fn test_pool() -> Pool {
        Pool {
            kind: crate::capacity::PoolKind::Ledger,
            path: None,
            slice: None,
            limit_bytes: None,
            source: crate::capacity::CapacitySource::Unknown,
            high_bytes: None,
            reserve_bytes: 0,
            budget_bytes: 16 * GIB,
            pressure_full_avg10: None,
            pressure_full_percent: DEFAULT_PRESSURE_FULL_PERCENT,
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
        let pool = Pool {
            kind: crate::capacity::PoolKind::SystemdSlice,
            path: Some("/user.slice/agent-delegate-test.slice".into()),
            slice: Some("agent-delegate-test.slice".into()),
            limit_bytes: Some(3 * GIB / 2),
            source: crate::capacity::CapacitySource::SystemdSlice,
            high_bytes: None,
            reserve_bytes: 0,
            budget_bytes: 3 * GIB / 2,
            pressure_full_avg10: None,
            pressure_full_percent: DEFAULT_PRESSURE_FULL_PERCENT,
        };
        let launch = store.create_run(Some("handoff"), "pi").unwrap();
        write_run_meta(&launch, None);
        let reservation = lock_admission(&pool)
            .unwrap()
            .reserve(&store, &launch.handle, GIB)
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
        let scanned = pool.clone();
        let scan = std::thread::spawn(move || {
            let _lock = lock_admission(&scanned).unwrap();
            usage_in(&scanning, &scanned, &cgroups, true).unwrap()
        });
        pause_reached.recv().unwrap();
        write_run_meta(&launch, Some(std::process::id()));
        let lock = scanned_lock(&pool);
        let retire = std::thread::spawn(move || drop(reservation));
        while !retire.is_finished() && !lock_waited_on(&lock) {
            std::thread::yield_now();
        }
        resume.send(()).unwrap();
        let usage = scan.join().unwrap();
        retire.join().unwrap();
        assert_eq!(
            usage,
            Usage {
                working_set_bytes: Some(0),
                runs: 1,
                held_bytes: GIB,
                unreadable: None,
            }
        );
        fs::remove_dir_all(root).unwrap();
    }

    /// The pool's admission lock file, beside its reservations.
    fn scanned_lock(pool: &Pool) -> PathBuf {
        reservations_dir(pool)
            .unwrap()
            .with_file_name(ADMISSION_LOCK)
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
        assert_eq!(
            limit.cpu_quota,
            Some(CpuQuota {
                percent: 200,
                required: true,
                enforced: None
            }),
            "a record written with a bare percentage still required enforcement"
        );
        let scope = Scope {
            unit: "fixture".into(),
            cgroup: "/fixture.slice/fixture.scope".into(),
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
        limit.cpu_quota = None;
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
