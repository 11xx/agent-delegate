use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Instant;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

pub const DEFAULT_RUN_BYTES: u64 = 6 * GIB;
/// The slice budget when `MemTotal` cannot be read.
pub const FALLBACK_TOTAL_BYTES: u64 = 16 * GIB;
/// The least memory a derived budget leaves outside the slice, for the
/// desktop, browsers and the lead harness. The reserve is the larger of this
/// and a quarter of `MemTotal`, and never more than three quarters of it.
pub const RESERVE_MIN_BYTES: u64 = 6 * GIB;
/// The slice's MemoryHigh as a percentage of its MemoryMax, unless
/// `memory_high` names a lower one.
pub const DEFAULT_HIGH_PERCENT: u64 = 90;
pub const SLICE: &str = "agent-delegate.slice";
/// Names the slice that memory-scoped runs share in place of [`SLICE`]. Each
/// run's scope and probe unit names begin with the slice's name.
pub const SLICE_VARIABLE: &str = "AGENT_DELEGATE_SLICE";
/// The words that open a refusal from [`admit`].
pub const ADMISSION_REFUSED: &str = "memory admission refused";
const PROBE_LIMIT_BYTES: u64 = 16 * MIB;

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct MemoryLimit {
    pub requested_bytes: u64,
    pub total_bytes: u64,
    /// The slice's MemoryHigh, below `total_bytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_bytes: Option<u64>,
    /// The slice the run's scope joins; absent means [`SLICE`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice: Option<String>,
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
    /// The `MemTotal` a default budget was derived from.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_total_bytes: Option<u64>,
    /// Whether `memory_total` configured the budget.
    pub configured: bool,
    /// The configured `memory_high` that sat at or above the budget and gave
    /// way to the default share.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_corrected_from: Option<u64>,
}

impl Budget {
    /// One line naming the budget, its source and its throttle.
    pub fn render(&self) -> String {
        let source = match (self.configured, self.mem_total_bytes) {
            (true, _) => "configured memory_total".to_owned(),
            (false, Some(mem_total)) => format!(
                "MemTotal {} less a {} reserve",
                gib(mem_total),
                gib(mem_total - self.total_bytes)
            ),
            (false, None) => "MemTotal unreadable; fallback".to_owned(),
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

/// `MemTotal` from `/proc/meminfo` text, in bytes.
pub fn mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kib = line.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()?;
    kib.checked_mul(1024)
}

/// The default budget for a machine with `mem_total` bytes: what remains
/// after the reserve, rounded down to a whole MiB so the kernel reports the
/// limit back unchanged.
pub fn derived_total(mem_total: u64) -> u64 {
    let reserve = (mem_total / 4)
        .max(RESERVE_MIN_BYTES)
        .min(mem_total - mem_total / 4);
    (mem_total - reserve) / MIB * MIB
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

fn budget_from(config: &crate::config::Config, meminfo: Option<&str>) -> Result<Budget> {
    let configured_total = config.memory_total.as_deref().map(parse_size).transpose()?;
    let mem_total_bytes = meminfo.and_then(mem_total);
    let total_bytes = configured_total
        .or(mem_total_bytes.map(derived_total))
        .unwrap_or(FALLBACK_TOTAL_BYTES);
    let (high_bytes, high_corrected_from) = high_bytes(total_bytes, config.memory_high.as_deref())?;
    Ok(Budget {
        slice: slice_name()?,
        total_bytes,
        high_bytes,
        mem_total_bytes: configured_total
            .is_none()
            .then_some(mem_total_bytes)
            .flatten(),
        configured: configured_total.is_some(),
        high_corrected_from,
    })
}

/// This machine's slice budget under the operator's configuration.
pub fn budget() -> Result<Budget> {
    let meminfo = fs::read_to_string("/proc/meminfo").ok();
    budget_from(&crate::config::load()?, meminfo.as_deref())
}

pub fn selected(run: Option<&str>) -> Result<MemoryLimit> {
    let config = crate::config::load()?;
    let meminfo = fs::read_to_string("/proc/meminfo").ok();
    let budget = budget_from(&config, meminfo.as_deref())?;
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
        high_bytes: Some(budget.high_bytes),
        slice: Some(budget.slice),
        applied: false,
        unavailable_reason: None,
        unit: None,
        cgroup: None,
        oom_kill: 0,
        oom_kill_observed: false,
        effective_bytes: None,
    })
}

/// What the runs in flight in a store have requested from one slice.
#[derive(Debug, Clone, Default, Serialize, Eq, PartialEq)]
pub struct InFlight {
    pub runs: usize,
    pub requested_bytes: u64,
}

/// The requests of `store`'s runs that hold a memory scope in `slice`: each
/// has no exit record and its recorded supervisor is alive.
pub fn in_flight(store: &crate::RunStore, slice: &str) -> Result<InFlight> {
    let mut total = InFlight::default();
    for paths in store.list_paths()? {
        if !matches!(paths.read_exit(), Ok(None)) {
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
        total.runs += 1;
        total.requested_bytes += memory.requested_bytes;
    }
    Ok(total)
}

/// Admit a run requesting `limit` beside `in_flight`. A run that would take
/// the requests past the slice budget refuses, or with `overcommit` returns
/// the warning to print, since the slice's MemoryMax still bounds them all.
pub fn admit(
    limit: &MemoryLimit,
    in_flight: &InFlight,
    overcommit: bool,
) -> Result<Option<String>> {
    let after = in_flight.requested_bytes + limit.requested_bytes;
    if after <= limit.total_bytes {
        return Ok(None);
    }
    let account = format!(
        "{} live run{} request {} of the {} {} budget, and this run's {} would bring that to {}",
        in_flight.runs,
        if in_flight.runs == 1 { "" } else { "s" },
        gib(in_flight.requested_bytes),
        gib(limit.total_bytes),
        limit.slice(),
        gib(limit.requested_bytes),
        gib(after)
    );
    if overcommit {
        return Ok(Some(format!(
            "memory overcommitted: {account}; the slice's MemoryMax still bounds every run together"
        )));
    }
    bail!(
        "{ADMISSION_REFUSED}: {account}. Pass a smaller --memory-max, wait for a run to finish, or pass --memory-overcommit to start it anyway under the shared MemoryMax"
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
/// within the 10-second launch deadline.
pub fn prepare(limit: &MemoryLimit, handle: &str) -> std::result::Result<Scope, String> {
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
            "--",
        ]);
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

    /// The default budget is `MemTotal` less the larger of a quarter of it
    /// and 6 GiB, never less than a quarter of `MemTotal`, and a whole number
    /// of MiB. The rejected behaviours are a fixed default that ignores the
    /// machine, a reserve below 6 GiB on a small machine, and a budget the
    /// kernel would round when it reports the slice's memory.max back.
    #[test]
    fn the_default_budget_leaves_a_reserve_of_the_machine_memory() {
        let meminfo = "MemTotal:       32771684 kB\nMemFree:         1000 kB\n";
        let mem = mem_total(meminfo).unwrap();
        assert_eq!(mem, 32771684 * 1024);
        let budget = budget_from(&config(None, None), Some(meminfo)).unwrap();
        assert_eq!(budget.total_bytes, (mem - mem / 4) / MIB * MIB);
        assert_eq!(budget.total_bytes % MIB, 0);
        assert_eq!(budget.mem_total_bytes, Some(mem));
        assert!(!budget.configured);
        assert_eq!(derived_total(64 * GIB), 48 * GIB);
        assert_eq!(derived_total(16 * GIB), 10 * GIB);
        assert_eq!(derived_total(8 * GIB), 2 * GIB);
        assert_eq!(derived_total(4 * GIB), GIB);

        let configured = budget_from(&config(Some("12G"), None), Some(meminfo)).unwrap();
        assert_eq!(configured.total_bytes, 12 * GIB);
        assert!(configured.configured);
        assert_eq!(configured.mem_total_bytes, None);
        let unreadable = budget_from(&config(None, None), Some("MemFree: 1 kB\n")).unwrap();
        assert_eq!(unreadable.total_bytes, FALLBACK_TOTAL_BYTES);
        assert_eq!(unreadable.mem_total_bytes, None);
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
        let budget = budget_from(&config(Some("16G"), Some("20G")), None).unwrap();
        assert_eq!(budget.high_bytes, default);
        assert_eq!(budget.high_corrected_from, Some(20 * GIB));
        assert!(budget.high_bytes < budget.total_bytes);

        let mut limit = MemoryLimit {
            requested_bytes: GIB,
            total_bytes: total,
            high_bytes: Some(20 * GIB),
            slice: None,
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
            high_bytes: None,
            slice: None,
            applied: false,
            unavailable_reason: None,
            unit: None,
            cgroup: None,
            oom_kill: 0,
            oom_kill_observed: false,
            effective_bytes: None,
        }
    }

    /// Admission compares the live runs' requests plus the new one with the
    /// slice budget. The rejected behaviour is admitting any run whose own
    /// limit fits the slice, however many runs already share it.
    #[test]
    fn admission_counts_the_live_requests_against_the_budget() {
        let limit = MemoryLimit {
            requested_bytes: 8 * GIB,
            total_bytes: 16 * GIB,
            ..selected_fixture()
        };
        let fits = InFlight {
            runs: 1,
            requested_bytes: 8 * GIB,
        };
        assert_eq!(admit(&limit, &fits, false).unwrap(), None);
        let full = InFlight {
            runs: 2,
            requested_bytes: 12 * GIB,
        };
        let refusal = admit(&limit, &full, false).unwrap_err().to_string();
        for expected in [
            "2 live runs request 12.0 GiB",
            "16.0 GiB agent-delegate.slice budget",
            "20.0 GiB",
            "--memory-max",
            "wait for a run to finish",
            "--memory-overcommit",
        ] {
            assert!(refusal.contains(expected), "{expected}: {refusal}");
        }
        let warning = admit(&limit, &full, true).unwrap().unwrap();
        assert!(warning.contains("memory overcommitted"), "{warning}");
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
}
