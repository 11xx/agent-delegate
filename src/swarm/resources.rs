//! Admission and scope controls for managed delegation lanes.
//!
//! A frozen lane retains its memory and build lease. It gives back only its
//! running-seat counts. The controller supplies all retained live leases under
//! its store lock, so a controller restart cannot create spare build capacity.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::{memory, RunPaths};

const GIB: u64 = 1024 * 1024 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

/// A lane CPU quota. The built-in guard is best effort; a quota stated in a
/// manifest or caps document must be enforced.
#[derive(Debug, Clone, Copy, Serialize, Eq, PartialEq)]
pub struct CpuQuota {
    pub percent: u32,
    /// A required quota refuses a launch no verified scope can enforce.
    pub required: bool,
}

impl<'de> Deserialize<'de> for CpuQuota {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Json {
            /// The manifest and caps spelling: a value stated here is required.
            Percent(u32),
            /// The retained guard spelling, which also carries the requirement.
            Guard {
                percent: u32,
                #[serde(default = "required")]
                required: bool,
            },
        }
        fn required() -> bool {
            true
        }
        Ok(match Json::deserialize(deserializer)? {
            Json::Percent(percent) => Self {
                percent,
                required: true,
            },
            Json::Guard { percent, required } => Self { percent, required },
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceLimits {
    pub max_running: usize,
    pub per_backend: BTreeMap<String, usize>,
    pub per_model: BTreeMap<String, usize>,
    pub per_repository: BTreeMap<String, usize>,
    pub build_slots: usize,
    pub build_jobs: usize,
    pub cpu_quota_percent: Option<CpuQuota>,
    /// The host `MemAvailable` a lane needs before dispatch. An absent floor
    /// leaves host headroom to the run's own admission, which holds it to the
    /// reserve of the pool the mechanism names; a declared one holds the lane
    /// before anything launches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_floor_bytes: Option<u64>,
    pub disk_floor_bytes: u64,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_running: 4,
            per_backend: BTreeMap::new(),
            per_model: BTreeMap::new(),
            per_repository: BTreeMap::new(),
            build_slots: 1,
            build_jobs: 2,
            cpu_quota_percent: Some(CpuQuota {
                percent: 200,
                required: false,
            }),
            memory_floor_bytes: None,
            disk_floor_bytes: 20 * GIB,
        }
    }
}

impl ResourceLimits {
    pub fn validate(&self) -> Result<()> {
        if self.build_jobs == 0 {
            bail!("swarm build_jobs must be greater than zero");
        }
        if self
            .cpu_quota_percent
            .is_some_and(|quota| quota.percent == 0)
        {
            bail!("swarm cpu_quota_percent must be greater than zero");
        }
        for (kind, limits) in [
            ("backend", &self.per_backend),
            ("model", &self.per_model),
            ("repository", &self.per_repository),
        ] {
            if limits.keys().any(|key| key.trim().is_empty()) {
                bail!("swarm {kind} cap has an empty key");
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct LaneResources {
    pub backend: String,
    pub model: String,
    pub repository: String,
    #[serde(default)]
    pub builds: bool,
    #[serde(default = "default_memory")]
    pub memory_bytes: u64,
}

fn default_memory() -> u64 {
    memory::DEFAULT_RUN_BYTES
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ResourceUse {
    pub lane_id: String,
    pub backend: String,
    pub model: String,
    pub repository: String,
    pub builds: bool,
    pub memory_bytes: u64,
    pub frozen: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, Eq, PartialEq)]
pub struct ResourceSnapshot {
    pub host_available_bytes: Option<u64>,
    pub repository_free_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_error: Option<String>,
}

/// Read the same host-memory authority as ordinary run admission. The run's
/// launch still takes the memory admission lock and reserves its own floor.
pub fn snapshot(lane: &LaneResources) -> ResourceSnapshot {
    let disk = free_bytes(Path::new(&lane.repository));
    ResourceSnapshot {
        host_available_bytes: memory::available(),
        repository_free_bytes: disk.as_ref().ok().copied(),
        disk_error: disk.err().map(|error| format!("{error:#}")),
    }
}

pub fn admit(
    limits: &ResourceLimits,
    lane: &LaneResources,
    uses: &[ResourceUse],
) -> Result<Option<String>> {
    admit_at(limits, lane, uses, &snapshot(lane))
}

/// A hold names the limiting resource without reserving or changing it. The
/// controller publishes a lease before releasing its admission lock.
pub fn admit_at(
    limits: &ResourceLimits,
    lane: &LaneResources,
    uses: &[ResourceUse],
    observed: &ResourceSnapshot,
) -> Result<Option<String>> {
    limits.validate()?;
    if lane.memory_bytes == 0 {
        bail!("swarm lane memory_bytes must be greater than zero");
    }
    let running: Vec<_> = uses.iter().filter(|usage| !usage.frozen).collect();
    if running.len() >= limits.max_running {
        return Ok(Some(format!(
            "running cap: {} of {} seats are held",
            running.len(),
            limits.max_running
        )));
    }
    for (kind, key, caps, count) in [
        (
            "backend",
            &lane.backend,
            &limits.per_backend,
            running
                .iter()
                .filter(|usage| usage.backend == lane.backend)
                .count(),
        ),
        (
            "model",
            &lane.model,
            &limits.per_model,
            running
                .iter()
                .filter(|usage| usage.model == lane.model)
                .count(),
        ),
        (
            "repository",
            &lane.repository,
            &limits.per_repository,
            running
                .iter()
                .filter(|usage| usage.repository == lane.repository)
                .count(),
        ),
    ] {
        if caps.get(key).is_some_and(|cap| count >= *cap) {
            return Ok(Some(format!(
                "{kind} cap for {key:?}: {count} seats are held"
            )));
        }
    }
    if lane.builds {
        let builders = uses.iter().filter(|usage| usage.builds).count();
        if builders >= limits.build_slots {
            return Ok(Some(format!(
                "build cap: {builders} of {} leases are held, including frozen lanes",
                limits.build_slots
            )));
        }
    }
    if let Some(floor) = limits.memory_floor_bytes.filter(|floor| *floor > 0) {
        match observed.host_available_bytes {
            Some(bytes) if bytes >= floor => {}
            Some(bytes) => {
                return Ok(Some(format!(
                    "host memory floor: {bytes} bytes available, {floor} required"
                )))
            }
            None => return Ok(Some("host memory floor: MemAvailable is unreadable".into())),
        }
    }
    if lane.builds && limits.disk_floor_bytes > 0 {
        match observed.repository_free_bytes {
            Some(bytes) if bytes >= limits.disk_floor_bytes => {}
            Some(bytes) => {
                return Ok(Some(format!(
                    "repository disk floor: {bytes} bytes available, {} required",
                    limits.disk_floor_bytes
                )))
            }
            None => {
                return Ok(Some(format!(
                    "repository disk floor is unreadable: {}",
                    observed.disk_error.as_deref().unwrap_or("no observation")
                )))
            }
        }
    }
    Ok(None)
}

fn free_bytes(path: &Path) -> Result<u64> {
    let path = CString::new(path.as_os_str().as_bytes()).context("repository path contains NUL")?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error()).context("inspect repository free space");
    }
    let info = unsafe { info.assume_init() };
    u64::try_from(u128::from(info.f_bavail) * u128::from(info.f_frsize))
        .context("repository free-space measurement overflow")
}

#[derive(Debug, Eq, PartialEq)]
struct ScopeIdentity {
    unit: String,
    cgroup: String,
    supervisor_pid: u32,
    supervisor_start: u64,
}

fn owned_scope(paths: &RunPaths) -> Result<ScopeIdentity> {
    if paths.read_exit_stored()?.is_some() {
        bail!(
            "run {} is terminal; its scope cannot be controlled",
            paths.handle
        );
    }
    let meta = paths.read_meta()?;
    let memory = meta.memory.context("run has no recorded memory scope")?;
    if !memory.applied {
        bail!("run {} has no verified memory scope", paths.handle);
    }
    let expected = crate::user_unit::scope_unit(&format!(
        "{}-{}",
        memory.slice().trim_end_matches(".slice"),
        paths.handle
    ));
    let unit = memory.unit.context("run has no recorded scope unit")?;
    let actual = format!("{}.scope", unit.trim_end_matches(".scope"));
    if actual != expected {
        bail!(
            "run {} scope unit does not match its owned identity",
            paths.handle
        );
    }
    let cgroup = memory.cgroup.context("run has no recorded scope cgroup")?;
    if !cgroup.starts_with('/')
        || cgroup.split('/').any(|component| component == "..")
        || Path::new(&cgroup)
            .file_name()
            .is_none_or(|name| name != actual.as_str())
    {
        bail!("run {} scope cgroup does not match its unit", paths.handle);
    }
    let supervisor_pid = meta
        .supervisor_pid
        .context("run has no supervisor identity")?;
    let supervisor_start = meta
        .supervisor_start_time_ticks
        .context("run has no supervisor start identity")?;
    if !crate::process::recorded_process_alive(supervisor_pid, supervisor_start) {
        bail!("run {} supervisor identity is no longer live", paths.handle);
    }
    Ok(ScopeIdentity {
        unit: actual,
        cgroup,
        supervisor_pid,
        supervisor_start,
    })
}

fn control_output(program: &Path, args: &[&str], deadline: Instant) -> Result<String> {
    let output = crate::user_unit::probe(Command::new(program).args(args), deadline)
        .map_err(anyhow::Error::msg)?;
    if !output.status.success() {
        bail!(
            "scope control failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    if output.stdout.len() > 64 * 1024 || output.stderr.len() > 64 * 1024 {
        bail!("scope control answer exceeds 64 KiB");
    }
    String::from_utf8(output.stdout).context("scope control answer is not UTF-8")
}

fn verify_scope(paths: &RunPaths, program: &Path, deadline: Instant) -> Result<ScopeIdentity> {
    let identity = owned_scope(paths)?;
    let cgroup = control_output(
        program,
        &[
            "--user",
            "show",
            "--property=ControlGroup",
            "--value",
            &identity.unit,
        ],
        deadline,
    )?;
    if cgroup.trim() != identity.cgroup {
        bail!(
            "run {} systemd cgroup differs from its recorded scope",
            paths.handle
        );
    }
    if owned_scope(paths)? != identity {
        bail!("run {} scope identity moved during control", paths.handle);
    }
    Ok(identity)
}

pub fn set_run_frozen(paths: &RunPaths, frozen: bool) -> Result<()> {
    set_run_frozen_using(paths, frozen, Path::new("systemctl"))
}

pub fn observe_run_frozen(paths: &RunPaths) -> Result<bool> {
    observe_run_frozen_using(paths, Path::new("systemctl"))
}

/// Reconcile a retained freezer intent against the owned scope. An unreadable
/// or transitional freezer state is not evidence that the lane is running.
pub fn observe_run_frozen_using(paths: &RunPaths, program: &Path) -> Result<bool> {
    let deadline = Instant::now() + CONTROL_TIMEOUT;
    let identity = verify_scope(paths, program, deadline)?;
    let state = control_output(
        program,
        &[
            "--user",
            "show",
            "--property=FreezerState",
            "--value",
            &identity.unit,
        ],
        deadline,
    )?;
    match state.trim() {
        "frozen" => Ok(true),
        "running" => Ok(false),
        other => bail!(
            "run {} freezer state is not settled: {other:?}",
            paths.handle
        ),
    }
}

/// Freeze is a kernel resource operation. A paused queue never calls it.
/// The adapter is explicit so fixtures cannot accidentally reach a live manager.
pub fn set_run_frozen_using(paths: &RunPaths, frozen: bool, program: &Path) -> Result<()> {
    let deadline = Instant::now() + CONTROL_TIMEOUT;
    let identity = verify_scope(paths, program, deadline)?;
    control_output(
        program,
        &[
            "--user",
            if frozen { "freeze" } else { "thaw" },
            &identity.unit,
        ],
        deadline,
    )?;
    let state = control_output(
        program,
        &[
            "--user",
            "show",
            "--property=FreezerState",
            "--value",
            &identity.unit,
        ],
        deadline,
    )?;
    let expected = if frozen { "frozen" } else { "running" };
    if state.trim() != expected {
        bail!(
            "run {} freezer state is {:?}, expected {expected}",
            paths.handle,
            state.trim()
        );
    }
    Ok(())
}

pub fn apply_run_cpu_limit(paths: &RunPaths, percent: u32) -> Result<()> {
    if percent == 0 {
        bail!("CPU quota must be greater than zero");
    }
    let deadline = Instant::now() + CONTROL_TIMEOUT;
    let identity = verify_scope(paths, Path::new("systemctl"), deadline)?;
    control_output(
        Path::new("systemctl"),
        &[
            "--user",
            "set-property",
            "--runtime",
            &identity.unit,
            &format!("CPUQuota={percent}%"),
        ],
        deadline,
    )?;
    Ok(())
}
