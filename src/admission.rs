//! Host-wide launch ordering, caps and supervisor-owned waiters.
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::{memory, ExitRecord, RunPaths, RunStore};

const SCHEMA: &str = "agent-delegate-admission/1";

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Caps {
    pub backend: BTreeMap<String, usize>,
    pub repository: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Request {
    pub priority: i32,
    pub no_wait: bool,
    pub memory_overcommit: bool,
    pub budget: memory::Budget,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    Queued,
    Admitted,
    Cancelled,
    WaiterLost,
    Finished,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct Entry {
    pub dir: PathBuf,
    pub handle: String,
    pub backend: String,
    pub repository: PathBuf,
    pub priority: i32,
    pub sequence: u64,
    pub enqueued_at: DateTime<Utc>,
    pub phase: Phase,
    pub reason: String,
    pub position: Option<usize>,
    pub waiter_pid: u32,
    pub waiter_start_time_ticks: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiter_boot_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Ledger {
    pub schema: String,
    pub caps: Caps,
    pub next_sequence: u64,
    pub entries: Vec<Entry>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            schema: SCHEMA.into(),
            caps: Caps::default(),
            next_sequence: 0,
            entries: Vec::new(),
        }
    }
}

pub fn directory() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os(memory::ADMISSION_DIR_VARIABLE).filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(dir));
    }
    let state = std::env::var_os("XDG_STATE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or(
            PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?)
                .join(".local/state"),
        );
    Ok(state.join("agent-delegate/pools"))
}

fn boot_id() -> Result<String> {
    let id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .context("read kernel boot identity")?;
    let id = id.trim();
    if id.is_empty() {
        bail!("kernel boot identity is unavailable");
    }
    Ok(id.to_owned())
}

fn lock(path: &Path, nonblocking: bool) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    let operation = libc::LOCK_EX | if nonblocking { libc::LOCK_NB } else { 0 };
    if unsafe { libc::flock(file.as_raw_fd(), operation) } != 0 {
        return Err(std::io::Error::last_os_error()).context("lock host admission");
    }
    Ok(file)
}

fn atomic(path: &Path, value: &impl Serialize) -> Result<()> {
    let staging = path.with_extension(format!("{}.tmp", std::process::id()));
    let mut file = File::create(&staging)?;
    use std::io::Write;
    file.write_all(&serde_json::to_vec(value)?)?;
    file.sync_all()?;
    fs::rename(staging, path)?;
    File::open(path.parent().context("admission record has no parent")?)?.sync_all()?;
    Ok(())
}

fn paths(entry: &Entry) -> Result<RunPaths> {
    crate::process::paths_for_directory(&entry.dir)
}

fn project(entry: &Entry) -> Result<()> {
    atomic(&entry.dir.join("admission.json"), entry)
}

fn terminal(paths: &RunPaths, kind: &str, reason: &str) -> Result<()> {
    paths.write_terminal_once(
        &ExitRecord {
            kind: Some(kind.into()),
            signal: None,
            status: 126,
            end_timestamp: Utc::now(),
            reason: Some(reason.into()),
        },
        kind,
    )?;
    Ok(())
}

fn ordered(ledger: &Ledger) -> Vec<usize> {
    let mut indices: Vec<_> = ledger
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.phase == Phase::Queued)
        .map(|(i, _)| i)
        .collect();
    indices.sort_by_key(|i| {
        (
            std::cmp::Reverse(ledger.entries[*i].priority),
            ledger.entries[*i].sequence,
        )
    });
    indices
}

fn reconcile(ledger: &mut Ledger) -> Result<()> {
    let boot = boot_id()?;
    for entry in &mut ledger.entries {
        if !matches!(entry.phase, Phase::Queued | Phase::Admitted) {
            continue;
        }
        let run = paths(entry)?;
        if entry.waiter_boot_id.as_deref().is_some_and(|id| id != boot) {
            let queued = entry.phase == Phase::Queued;
            match run.try_launch_fence() {
                Ok(Some(_fence)) => {
                    if let Err(error) = terminal(
                        &run,
                        if queued {
                            "launch-failed"
                        } else {
                            "executor-lost"
                        },
                        "recorded owner belongs to a previous host boot",
                    ) {
                        if entry.dir.try_exists()? {
                            return Err(error);
                        }
                    }
                }
                Ok(None) => continue,
                Err(error) if entry.dir.try_exists()? => return Err(error),
                Err(_) => {}
            }
            entry.phase = if queued {
                Phase::WaiterLost
            } else {
                Phase::Finished
            };
            entry.reason = "recorded owner belongs to a previous host boot".into();
            entry.position = None;
            continue;
        }
        if entry.phase == Phase::Queued && !entry.dir.try_exists()? {
            entry.phase = Phase::WaiterLost;
            entry.reason = "queued run directory disappeared".into();
            entry.position = None;
            continue;
        }
        let exited = run.read_exit_unchecked()?.is_some();
        if entry.phase == Phase::Queued {
            if exited {
                entry.phase = Phase::Finished;
                entry.position = None;
            } else if !crate::process::recorded_process_alive(
                entry.waiter_pid,
                entry.waiter_start_time_ticks,
            ) {
                // Only a queued waiter owns this entry; it has not reserved or spawned a backend.
                let _fence = match run.try_launch_fence() {
                    Ok(Some(fence)) => fence,
                    Ok(None) => continue,
                    Err(_) if !entry.dir.try_exists()? => {
                        entry.phase = Phase::WaiterLost;
                        entry.reason = "queued run directory disappeared".into();
                        entry.position = None;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                if let Err(error) = terminal(
                    &run,
                    "launch-failed",
                    "admission waiter disappeared before launch",
                ) {
                    if entry.dir.try_exists()? {
                        return Err(error);
                    }
                }
                entry.phase = Phase::WaiterLost;
                entry.reason = "admission waiter disappeared before launch".into();
                entry.position = None;
            }
        } else if entry.phase == Phase::Admitted {
            let owner_alive = crate::process::recorded_process_alive(
                entry.waiter_pid,
                entry.waiter_start_time_ticks,
            );
            let Ok(meta) = run.read_meta() else {
                // A run with neither a directory nor an owner has nothing left
                // to run under the seat, and no record that could ever end it.
                if !owner_alive && !entry.dir.try_exists()? {
                    entry.phase = Phase::Finished;
                    entry.reason = "admitted run directory disappeared".into();
                } else {
                    entry.reason = "run metadata unreadable; admission seat retained".into();
                }
                continue;
            };
            if !owner_alive && !exited && meta.codex_daemon.is_some() {
                entry.reason = "shared daemon outcome unknown; admission seat retained".into();
                continue;
            }
            if !owner_alive && !memory::launch_survives(&meta, exited) {
                if !exited && meta.child_pid.is_none() {
                    match run.try_launch_fence() {
                        Ok(Some(_fence)) => {
                            if let Err(error) = terminal(
                                &run,
                                "launch-failed",
                                "admission owner disappeared before backend registration",
                            ) {
                                if entry.dir.try_exists()? {
                                    return Err(error);
                                }
                            }
                        }
                        Ok(None) => continue,
                        Err(error) if entry.dir.try_exists()? => return Err(error),
                        Err(_) => {}
                    }
                }
                entry.phase = Phase::Finished;
            }
        }
    }
    for (position, index) in ordered(ledger).into_iter().enumerate() {
        let entry = &mut ledger.entries[index];
        if entry.position != Some(position + 1) {
            entry.position = Some(position + 1);
        }
    }
    Ok(())
}

fn transaction<T>(operation: impl FnOnce(&mut Ledger) -> Result<T>) -> Result<T> {
    let dir = directory()?;
    fs::create_dir_all(&dir)?;
    let _lock = lock(&dir.join("host-admission.lock"), false)?;
    let file = dir.join("host-admission.json");
    let mut ledger: Ledger = match fs::read(&file) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("read host admission ledger")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ledger::default(),
        Err(e) => return Err(e.into()),
    };
    if ledger.schema != SCHEMA {
        bail!("unsupported host admission schema {}", ledger.schema);
    }
    let before = serde_json::to_vec(&ledger)?;
    reconcile(&mut ledger)?;
    let result = operation(&mut ledger);
    // Reconciliation is retained even when a request is refused.
    if !file.exists() || serde_json::to_vec(&ledger)? != before {
        atomic(&file, &ledger)?;
    }
    // The ledger commits before its projections. A reader repairs a projection
    // interrupted by a crash without inventing a ticket or repeating a launch.
    for entry in &ledger.entries {
        if entry.dir.is_dir()
            && fs::read(entry.dir.join("admission.json")).ok().as_deref()
                != Some(serde_json::to_vec(entry)?.as_slice())
        {
            if let Err(error) = project(entry) {
                if entry.dir.try_exists()? {
                    return Err(error);
                }
            }
        }
    }
    result
}

/// Read the last atomically retained host decision without reconciliation.
pub fn retained() -> Result<Ledger> {
    use std::os::unix::fs::OpenOptionsExt;
    let path = directory()?.join("host-admission.json");
    match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&path)
    {
        Ok(file) => {
            anyhow::ensure!(
                file.metadata()?.is_file(),
                "admission ledger is not a regular file"
            );
            let ledger: Ledger = serde_json::from_reader(file)?;
            anyhow::ensure!(ledger.schema == SCHEMA, "unsupported admission ledger");
            Ok(ledger)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Ledger::default()),
        Err(error) => Err(error).context("read retained host admission"),
    }
}

pub fn view() -> Result<Ledger> {
    if !directory()?.join("host-admission.json").try_exists()? {
        return Ok(Ledger::default());
    }
    transaction(|ledger| Ok(ledger.clone()))
}

pub fn retune(kind: &str, key: &str, limit: Option<usize>) -> Result<Ledger> {
    let key = match kind {
        "backend" if matches!(key, "codex" | "claude" | "pi" | "opencode" | "antigravity") => {
            key.to_owned()
        }
        "repository" => fs::canonicalize(key)?.to_string_lossy().into_owned(),
        _ => bail!("cap kind must be backend or repository; name a supported backend kind"),
    };
    transaction(|ledger| {
        let caps = if kind == "backend" {
            &mut ledger.caps.backend
        } else {
            &mut ledger.caps.repository
        };
        if let Some(limit) = limit {
            caps.insert(key, limit);
        } else {
            caps.remove(&key);
        }
        Ok(ledger.clone())
    })
}

pub fn prepare(paths: &RunPaths, request: &Request) -> Result<()> {
    atomic(&paths.dir.join("admission-request.json"), request)
}

pub fn local(paths: &RunPaths) -> Result<Option<Entry>> {
    match fs::read(paths.dir.join("admission.json")) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub fn queued(paths: &RunPaths) -> bool {
    local(paths)
        .ok()
        .flatten()
        .is_some_and(|entry| entry.phase == Phase::Queued)
}

pub fn reconcile_run(paths: &RunPaths) -> Result<()> {
    if queued(paths) {
        view()?;
    }
    Ok(())
}

pub fn enroll(paths: &RunPaths) -> Result<()> {
    let dir = fs::canonicalize(&paths.dir)?;
    let meta = paths.read_meta()?;
    let request: Request = match fs::read(paths.dir.join("admission-request.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Request {
            priority: 0,
            no_wait: false,
            memory_overcommit: false,
            budget: memory::budget()?,
        },
        Err(e) => return Err(e.into()),
    };
    transaction(|ledger| {
        if ledger.entries.iter().any(|e| e.dir == dir) {
            bail!("run already has an admission owner");
        }
        if paths.read_exit_unchecked()?.is_some() {
            bail!("run is terminal");
        }
        let pid = std::process::id();
        let entry = Entry {
            dir: dir.clone(),
            handle: paths.handle.clone(),
            backend: meta.backend.clone(),
            repository: fs::canonicalize(&meta.repo)?,
            priority: request.priority,
            sequence: ledger.next_sequence,
            enqueued_at: Utc::now(),
            phase: Phase::Queued,
            reason: "awaiting admission".into(),
            position: Some(ordered(ledger).len() + 1),
            waiter_pid: pid,
            waiter_start_time_ticks: crate::process::process_start_time_ticks(pid)
                .context("read admission owner start time")?,
            waiter_boot_id: Some(boot_id()?),
        };
        ledger.next_sequence = ledger
            .next_sequence
            .checked_add(1)
            .context("admission sequence exhausted")?;

        ledger.entries.push(entry);
        Ok(())
    })
}

fn cap_reason(ledger: &Ledger, entry: &Entry) -> Option<String> {
    for (kind, key, caps) in [
        ("backend", entry.backend.clone(), &ledger.caps.backend),
        (
            "repository",
            entry.repository.to_string_lossy().into_owned(),
            &ledger.caps.repository,
        ),
    ] {
        if let Some(limit) = caps.get(&key) {
            let count = ledger
                .entries
                .iter()
                .filter(|e| {
                    e.phase == Phase::Admitted
                        && if kind == "backend" {
                            e.backend == key
                        } else {
                            e.repository == entry.repository
                        }
                })
                .count();
            if count >= *limit {
                return Some(format!("{kind} cap for {key}: {count}/{limit}"));
            }
        }
    }
    None
}

#[derive(Debug)]
pub struct OwnershipConflict;
impl std::fmt::Display for OwnershipConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("run already has an admission owner or concluded ticket")
    }
}
impl std::error::Error for OwnershipConflict {}

pub struct Permit {
    _owner: File,
    pub reservation: Option<memory::Reservation>,
    pub waited: bool,
}

/// Claim the waiter once and wait without holding a lease or a ledger lock.
pub fn acquire(paths: &RunPaths, mut announce: impl FnMut(&str)) -> Result<Permit> {
    let dir = fs::canonicalize(&paths.dir)?;
    let owner = lock(&paths.dir.join(".admission-owner.lock"), true).map_err(|error| {
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
        {
            anyhow::Error::new(OwnershipConflict)
        } else {
            error
        }
    })?;
    if local(paths)?.is_none() {
        enroll(paths)?;
    }
    let request: Request = match fs::read(paths.dir.join("admission-request.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Request {
            priority: 0,
            no_wait: false,
            memory_overcommit: false,
            budget: memory::budget()?,
        },
        Err(e) => return Err(e.into()),
    };
    transaction(|ledger| {
        let entry = ledger
            .entries
            .iter_mut()
            .find(|e| e.dir == dir)
            .context("launch has no admission ticket")?;
        if entry.phase != Phase::Queued {
            return Err(OwnershipConflict.into());
        }
        let pid = std::process::id();
        entry.waiter_pid = pid;
        entry.waiter_boot_id = Some(boot_id()?);
        entry.waiter_start_time_ticks =
            crate::process::process_start_time_ticks(pid).context("read waiter start time")?;
        Ok(())
    })?;
    let mut announced = false;
    let monitor = crate::events::EventMonitor::new(&directory()?)?;
    let mut watched = std::collections::HashSet::new();
    monitor.watch(&paths.dir)?;
    loop {
        let mut newly_queued = None;
        let result = transaction(|ledger| {
            for entry in &ledger.entries {
                if matches!(entry.phase, Phase::Queued | Phase::Admitted)
                    && watched.insert(entry.dir.clone())
                {
                    if let Err(error) = monitor.watch(&entry.dir) {
                        if entry.dir.try_exists()? {
                            return Err(error);
                        }
                    }
                }
            }
            let index = ledger
                .entries
                .iter()
                .position(|e| e.dir == dir)
                .context("admission ticket disappeared")?;
            if ledger.entries[index].phase != Phase::Queued {
                return Ok(Some(None));
            }
            let mut reason = if ordered(ledger).first() != Some(&index) {
                Some("queue: an earlier launch has precedence".into())
            } else {
                cap_reason(ledger, &ledger.entries[index])
            };
            let mut reservation = None;
            if reason.is_none() {
                let meta = paths.read_meta()?;
                if meta.codex_daemon.is_none() {
                    if let Some(memory) = &meta.memory {
                        let capacity = crate::capacity::discover(memory.slice());
                        let pool = memory::pool(&capacity, &request.budget)?;
                        let lock = memory::lock_admission(&pool)?;
                        let store = RunStore::new(
                            paths
                                .dir
                                .parent()
                                .and_then(Path::parent)
                                .context("run has no store")?,
                        );
                        let usage = memory::usage(&store, &pool)?;
                        let host = memory::host(
                            memory
                                .host_reserve_bytes
                                .unwrap_or_else(|| pool.default_host_reserve_bytes()),
                        );
                        match memory::admit(
                            &pool,
                            &usage,
                            &host,
                            memory.requested_bytes,
                            request.memory_overcommit,
                        ) {
                            Ok(warning) => {
                                if let Some(warning) = warning {
                                    eprintln!("agent-delegate: {warning}");
                                }
                                reservation = Some(lock.reserve(
                                    &store,
                                    &paths.handle,
                                    memory.requested_bytes,
                                )?);
                            }
                            Err(error) => reason = Some(format!("{error:#}")),
                        }
                    }
                }
            }
            let entry = &mut ledger.entries[index];
            if let Some(reason) = reason {
                if request.no_wait {
                    bail!("{reason}");
                }
                if entry.reason != reason {
                    entry.reason = reason;

                    crate::events::emit_best_effort(
                        paths,
                        "admission-queued",
                        serde_json::to_value(&*entry)?,
                    );
                }
                if !announced {
                    newly_queued = Some(entry.reason.clone());
                    announced = true;
                }
                return Ok(None);
            }
            entry.phase = Phase::Admitted;
            entry.reason = "admitted".into();
            entry.position = None;

            paths.modify_meta(|meta| {
                meta.first_output_deadline =
                    crate::deadline_from(Utc::now(), meta.first_output_timeout_secs);
            })?;
            crate::events::emit_best_effort(
                paths,
                "admission-admitted",
                serde_json::to_value(entry)?,
            );
            Ok(Some(reservation))
        })?;
        // The announcement follows the commit, so a launcher that reads the
        // run's admission record on hearing it finds this reason there.
        if let Some(reason) = newly_queued {
            announce(&format!("queued:{reason}"));
        }
        if let Some(reservation) = result {
            return Ok(Permit {
                _owner: owner,
                reservation,
                waited: announced,
            });
        }
        // Exit/retune/enqueue events wake immediately; memory counters and dead
        // waiters have no retained event, so they are rechecked within a second.
        monitor.wait_until(Some(std::time::Instant::now() + Duration::from_secs(1)))?;
    }
}

pub fn cancel(paths: &RunPaths, command_id: &str, reason: &str) -> Result<bool> {
    let dir = fs::canonicalize(&paths.dir)?;
    if !local(paths)?.is_some_and(|e| matches!(e.phase, Phase::Queued | Phase::Admitted)) {
        return Ok(false);
    }
    // Startup can need admission while it holds its launch fence.
    let _fence = paths.launch_fence()?;
    transaction(|ledger| {
        let Some(entry) = ledger
            .entries
            .iter_mut()
            .find(|e| e.dir == dir && matches!(e.phase, Phase::Queued | Phase::Admitted))
        else {
            return Ok(false);
        };
        let meta = paths.read_meta()?;
        if paths.read_exit_unchecked()?.is_some()
            || (entry.phase == Phase::Admitted
                && (meta.child_pid.is_some() || meta.codex_daemon.is_some()))
        {
            return Ok(false);
        }
        terminal(paths, "cancelled", reason)?;
        paths.modify_meta(|meta| {
            if !meta
                .cancel_commands
                .iter()
                .any(|c| c.command_id == command_id)
            {
                meta.cancel_commands.push(crate::store::CancelCommand {
                    command_id: command_id.into(),
                    outcome: "accepted".into(),
                    reason: Some(reason.into()),
                });
            }
        })?;
        entry.phase = Phase::Cancelled;
        entry.reason = reason.into();
        entry.position = None;

        crate::events::emit_best_effort(paths, "admission-cancelled", serde_json::to_value(entry)?);
        Ok(true)
    })
}

pub fn validate_swarm(limits: &crate::swarm::resources::ResourceLimits) -> Result<()> {
    let caps = view()?.caps;
    for (kind, local, host) in [
        ("backend", &limits.per_backend, &caps.backend),
        ("repository", &limits.per_repository, &caps.repository),
    ] {
        for (key, limit) in local {
            let key = if kind == "repository" {
                fs::canonicalize(key)?.to_string_lossy().into_owned()
            } else {
                key.clone()
            };
            if host.get(&key).is_some_and(|cap| limit > cap) {
                bail!("swarm {kind} cap for {key} would loosen the host cap");
            }
        }
    }
    Ok(())
}

/// A refusal before allocating a handle for callers opting out of waiting.
/// Admission rechecks the same guards when the supervisor owns the ticket.
pub fn preflight(
    store: &RunStore,
    backend: &str,
    repository: &Path,
    memory: Option<&memory::MemoryLimit>,
    request: &Request,
) -> Result<Option<String>> {
    transaction(|ledger| {
        if request.no_wait {
            if !ordered(ledger).is_empty() {
                bail!("queue: an earlier launch has precedence");
            }
            let entry = Entry {
                dir: PathBuf::new(),
                handle: String::new(),
                backend: backend.into(),
                repository: fs::canonicalize(repository)?,
                priority: request.priority,
                sequence: 0,
                enqueued_at: Utc::now(),
                phase: Phase::Queued,
                reason: String::new(),
                position: None,
                waiter_pid: 0,
                waiter_start_time_ticks: 0,
                waiter_boot_id: None,
            };
            if let Some(reason) = cap_reason(ledger, &entry) {
                bail!("{reason}");
            }
        }
        if let Some(memory) = memory {
            let capacity = crate::capacity::discover(memory.slice());
            let pool = memory::pool(&capacity, &request.budget)?;
            let _lock = memory::lock_admission(&pool)?;
            let usage = memory::usage(store, &pool)?;
            let host = memory::host(
                memory
                    .host_reserve_bytes
                    .unwrap_or_else(|| pool.default_host_reserve_bytes()),
            );
            return memory::admit(
                &pool,
                &usage,
                &host,
                memory.requested_bytes,
                request.memory_overcommit,
            );
        }
        Ok(None)
    })
}

/// A scope helper belongs to a live admitted supervisor and executes only once.
pub(crate) fn scope_owner(paths: &RunPaths) -> Result<File> {
    let entry = local(paths)?.context("scope helper has no admission ticket")?;
    let boot = boot_id()?;
    if entry.phase != Phase::Admitted
        || entry.waiter_boot_id.as_deref().is_some_and(|id| id != boot)
        || !crate::process::recorded_process_alive(entry.waiter_pid, entry.waiter_start_time_ticks)
        || paths.read_exit_unchecked()?.is_some()
    {
        bail!("scope helper requires a live admitted supervisor");
    }
    lock(&paths.dir.join(".scope-owner.lock"), true)
}
