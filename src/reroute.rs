//! A run's route changes, and the forwarding of a handle whose run was
//! continued by another.
//!
//! Every run directory may hold `route.json`, an
//! `agent-delegate-route-record/1` object: the route changes the run's work
//! went through, oldest first, and the forwarding links. A change applied on
//! the backend's live session keeps the run; one that interrupted the turn
//! and resumed the same backend session under the new route continues the
//! work as another run, and the two records name each other
//! (`forwarded_to`, `forwarded_from`). The continuing run's record carries
//! the whole history, written before the interrupted run links to it, so
//! either handle shows it.
//!
//! Route changes of one run take its route lock ([`RouteLock`]) one at a
//! time. An interrupt-and-resume change is reserved on the run before its
//! turn is interrupted ([`Reservation`]), and a handoff process holding the
//! lock carries it out. A reader that finds a terminal run with a
//! reservation waits while the lock is held, so a waiter returns when the
//! work ends rather than when the turn was interrupted; with the lock free,
//! the reader recovers the reservation ([`forward`]).

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::events::Caller;
use crate::{Route, RunPaths, RunStore, SelectionKind};

pub const RECORD_SCHEMA: &str = "agent-delegate-route-record/1";
const RECORD_FILE: &str = "route.json";
const LOCK_FILE: &str = ".route.lock";
const ROUTE_LOCK_FILE: &str = ".reroute.lock";
/// Where the processes carrying out a run's reservations write their
/// diagnostics.
const HANDOFF_LOG: &str = "reroute.log";
/// A forwarding chain longer than this is refused as a cycle.
pub const MAX_HOPS: usize = 64;
/// Launches of one continuation tried before its reservation is withdrawn.
const MAX_ATTEMPTS: u32 = 3;
const POLL: Duration = Duration::from_millis(50);

/// How a route change reached the backend.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Applied {
    /// The backend took the route on its live session; the run kept its
    /// process and its turn.
    Live,
    /// The run's turn was interrupted and its backend session resumed under
    /// the route as another run, which the handle forwards to.
    Resumed,
    /// The backend's live session did not take the route asked for, and
    /// reported running another than the run recorded: `to` is the route it
    /// reported, which the run records as in force. The change itself was
    /// not applied.
    Partial,
}

impl Applied {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Resumed => "resumed",
            Self::Partial => "partial",
        }
    }
}

/// The parts of a route a change is stated in.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteCoordinate {
    pub profile: String,
    pub backend: String,
    pub provider: String,
    pub model: String,
    pub effort: String,
    pub selection_kind: SelectionKind,
}

impl From<&Route> for RouteCoordinate {
    fn from(route: &Route) -> Self {
        Self {
            profile: route.profile.clone(),
            backend: route.backend.clone(),
            provider: route.provider.clone(),
            model: route.model.clone(),
            effort: route.effort.clone(),
            selection_kind: route.selection_kind,
        }
    }
}

impl std::fmt::Display for RouteCoordinate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}#{} ({}, {})",
            self.model, self.effort, self.profile, self.provider
        )
    }
}

/// One route change of a run's work.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteChange {
    pub at: DateTime<Utc>,
    pub command_id: String,
    /// The session that asked for the change, captured as a dispatch
    /// captures its caller.
    pub requester: Option<Caller>,
    pub from: RouteCoordinate,
    pub to: RouteCoordinate,
    pub applied: Applied,
    /// The run whose route changed.
    pub run: String,
    /// The run that continued the work, when the change was applied by
    /// resuming the session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continued_by: Option<String>,
    /// The Arc coordinate the work is recorded under from this change on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<String>,
    /// Why the change was not applied on the live session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The route asked for, when the continuation could not start under it
    /// and resumed the session under the route it had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<RouteCoordinate>,
}

/// A cancel of the work that arrived while a reroute carried it over.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CancelIntent {
    pub command_id: String,
    pub at: DateTime<Utc>,
}

/// An interrupt-and-resume reroute of a run, reserved on the run before its
/// turn is interrupted. It holds everything the continuation's launch needs,
/// so the launch can be carried out, or retried, by whichever process finds
/// the reservation with its owner gone.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reservation {
    pub command_id: String,
    pub since: DateTime<Utc>,
    /// The label the continuation is launched under: the retained run
    /// carrying it, with this run as its parent, is the continuation.
    pub label: String,
    /// The command id of the cancel that interrupts the turn; the run's end
    /// is the reroute's own only when that cancel signalled it.
    pub interrupt: String,
    /// The route asked for, as a run record stores it.
    pub route: serde_json::Value,
    pub requester: Option<Caller>,
    /// Why the change could not be applied on the live session.
    pub reason: String,
    /// The Arc coordinate the continuation is recorded under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<String>,
    /// The Arc trailer coordinates before and after, when they differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailer: Option<(String, String)>,
    /// Text delivered with the change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Launch attempts started for the continuation.
    #[serde(default)]
    pub attempts: u32,
    /// A cancel of the work received during the handoff: no continuation is
    /// launched after it, and one already launched is cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelIntent>,
}

impl Reservation {
    /// The route asked for.
    pub fn route(&self) -> Result<Route> {
        Ok(
            serde_json::from_value::<crate::route::RouteJson>(self.route.clone())
                .context("read the reserved route")?
                .into(),
        )
    }
}

/// A run's `route.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteRecord {
    pub schema: String,
    #[serde(default)]
    pub changes: Vec<RouteChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forwarded_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forwarded_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation: Option<Reservation>,
}

impl Default for RouteRecord {
    fn default() -> Self {
        Self {
            schema: RECORD_SCHEMA.to_owned(),
            changes: Vec::new(),
            forwarded_to: None,
            forwarded_from: None,
            reservation: None,
        }
    }
}

fn record_path(paths: &RunPaths) -> std::path::PathBuf {
    paths.dir.join(RECORD_FILE)
}

/// The run's route record; a run that never changed route has an empty one.
pub fn read(paths: &RunPaths) -> Result<RouteRecord> {
    read_at(&record_path(paths))
}

fn read_at(path: &Path) -> Result<RouteRecord> {
    match crate::state_file::read(path) {
        Ok(bytes) => {
            let record: RouteRecord = serde_json::from_slice(&bytes)
                .with_context(|| format!("parse {}", path.display()))?;
            if record.schema != RECORD_SCHEMA {
                bail!(
                    "{} has unsupported schema {}",
                    path.display(),
                    record.schema
                );
            }
            Ok(record)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(RouteRecord::default()),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

/// Change the run's route record under its lock.
pub fn update<T>(
    paths: &RunPaths,
    change: impl FnOnce(&mut RouteRecord) -> Result<T>,
) -> Result<T> {
    let _lock = crate::events::lock(&paths.dir.join(LOCK_FILE), None)?;
    let mut record = read(paths)?;
    let answer = change(&mut record)?;
    crate::events::atomic_json(&record_path(paths), &record)?;
    Ok(answer)
}

/// The run-level lock that serializes the route changes of one run, from the
/// request through the backend's confirmation to the record, and that a
/// follow-up's queueing takes too, so the two exclude each other. The
/// process carrying out a reservation holds it, and a reservation whose lock
/// is free has lost its owner.
pub struct RouteLock {
    file: std::fs::File,
}

/// The variable naming the route lock's descriptor a handoff process
/// inherits.
pub const LOCK_FD_VARIABLE: &str = "AGENT_DELEGATE_ROUTE_LOCK_FD";

impl RouteLock {
    fn path(paths: &RunPaths) -> std::path::PathBuf {
        paths.dir.join(ROUTE_LOCK_FILE)
    }

    /// Take the lock, waiting until `deadline`.
    pub fn acquire(paths: &RunPaths, deadline: Instant) -> Result<Self> {
        crate::events::lock(&Self::path(paths), Some(deadline))
            .map(|file| Self { file })
            .with_context(|| {
                format!(
                    "another route change of run {} is in progress",
                    paths.handle
                )
            })
    }

    /// Take the lock if no one holds it.
    pub fn try_acquire(paths: &RunPaths) -> Result<Option<Self>> {
        match crate::events::lock(&Self::path(paths), Some(Instant::now())) {
            Ok(file) => Ok(Some(Self { file })),
            Err(error) if error.to_string().starts_with("timed out locking") => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Adopt the lock a handoff process inherited, closing it on exec so
    /// processes it starts do not hold it.
    pub fn inherited() -> Result<Option<Self>> {
        use std::os::fd::FromRawFd;
        let Some(value) = std::env::var_os(LOCK_FD_VARIABLE) else {
            return Ok(None);
        };
        let fd: i32 = value
            .to_str()
            .and_then(|value| value.parse().ok())
            .context("the inherited route lock descriptor is malformed")?;
        // SAFETY: the parent passes a descriptor it opened for this lock and
        // cleared close-on-exec on for this process alone.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            return Err(std::io::Error::last_os_error()).context("adopt the route lock");
        }
        std::env::remove_var(LOCK_FD_VARIABLE);
        Ok(Some(Self {
            // SAFETY: the descriptor is open and owned by this process now.
            file: unsafe { std::fs::File::from_raw_fd(fd) },
        }))
    }
}

/// Start the process that carries out the reservation of `paths`, handing it
/// `lock` so the reservation keeps its owner while it runs, whatever becomes
/// of the process that started it.
pub fn spawn_handoff(
    paths: &RunPaths,
    command_id: &str,
    lock: &RouteLock,
) -> Result<std::process::Child> {
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;
    let fd = lock.file.as_raw_fd();
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.dir.join(HANDOFF_LOG))
        .context("open the reroute log")?;
    let mut command = std::process::Command::new(crate::process::own_image());
    command
        .arg("__reroute")
        .arg("--run-dir")
        .arg(&paths.dir)
        .arg("--command-id")
        .arg(command_id)
        .env(LOCK_FD_VARIABLE, fd.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(log)
        .process_group(0);
    // SAFETY: between fork and exec the closure only calls fcntl(2), which is
    // async-signal-safe, on the child's copy of the descriptor.
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command.spawn().context("start the reroute handoff")
}

/// The store and run a handoff process was started for, from the run's
/// directory.
pub fn handoff_run(run_dir: &Path) -> Result<(RunStore, RunPaths)> {
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("the run directory has no handle")?
        .to_owned();
    crate::store::validate_handle(&handle)?;
    let root = run_dir
        .parent()
        .and_then(Path::parent)
        .context("the run directory is outside a run store")?;
    Ok((
        RunStore::new(root),
        RunPaths::from_dir(handle, run_dir.to_path_buf()),
    ))
}

/// Where a run's work stands with respect to forwarding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Forward {
    /// The run's work is its own.
    None,
    /// A reroute is carrying the work over; the run's end is not the work's.
    Pending,
    /// The work continues in this run.
    To(String),
}

/// The run's forwarding state. A reservation whose owner is gone is
/// recovered here: a continuation that started is bound, one that never
/// started after the reroute interrupted the run is launched again, and a
/// reroute that never interrupted the run, or that a cancel overtook, is
/// withdrawn with its reason.
pub fn forward(paths: &RunPaths) -> Result<Forward> {
    let record = read(paths)?;
    if let Some(handle) = record.forwarded_to {
        return Ok(Forward::To(handle));
    }
    if record.reservation.is_none() {
        return Ok(Forward::None);
    }
    let Some(lock) = RouteLock::try_acquire(paths)? else {
        return Ok(Forward::Pending);
    };
    recover(paths, &lock)
}

/// Settle the reservation of `paths` while holding its `lock`.
pub fn recover(paths: &RunPaths, lock: &RouteLock) -> Result<Forward> {
    let record = read(paths)?;
    if let Some(handle) = record.forwarded_to {
        return Ok(Forward::To(handle));
    }
    let Some(reservation) = record.reservation else {
        return Ok(Forward::None);
    };
    if let Some(next) = labelled_continuation(paths, &reservation.label)? {
        complete(paths, &next, &reservation)?;
        return Ok(Forward::To(next.handle));
    }
    match interruption(paths, &reservation)? {
        Interruption::InFlight => Ok(Forward::Pending),
        Interruption::NotStarted => {
            abandon(
                paths,
                &reservation.command_id,
                "the reroute ended before it interrupted the run, which keeps its route",
            );
            Ok(Forward::None)
        }
        Interruption::Overtaken(why) => {
            abandon(paths, &reservation.command_id, &why);
            Ok(Forward::None)
        }
        Interruption::Ours if reservation.cancel.is_some() => {
            let cancel = reservation
                .cancel
                .as_ref()
                .map(|intent| intent.command_id.as_str())
                .unwrap_or_default();
            abandon(
                paths,
                &reservation.command_id,
                &format!("cancel {cancel} stopped the work while it was rerouted"),
            );
            Ok(Forward::None)
        }
        Interruption::Ours if reservation.attempts >= MAX_ATTEMPTS => {
            abandon(
                paths,
                &reservation.command_id,
                &format!(
                    "no continuation started after {} attempts; resume the session with: agent-delegate resume {} --variant VARIANT --brief FILE",
                    reservation.attempts, paths.handle
                ),
            );
            Ok(Forward::None)
        }
        Interruption::Ours => {
            let mut child = spawn_handoff(paths, &reservation.command_id, lock)?;
            std::thread::spawn(move || {
                let _ = child.wait();
            });
            Ok(Forward::Pending)
        }
    }
}

/// How far the reservation's interruption of the run got.
enum Interruption {
    /// The run has not been signalled by the reroute and is still live.
    NotStarted,
    /// The reroute signalled the run, which has not ended yet.
    InFlight,
    /// The reroute's own signal ended the run.
    Ours,
    /// The run ended otherwise: on its own or by another cancel.
    Overtaken(String),
}

fn interruption(paths: &RunPaths, reservation: &Reservation) -> Result<Interruption> {
    let meta = paths.read_meta()?;
    let signalled =
        meta.cancel_signal_command_id.as_deref() == Some(reservation.interrupt.as_str());
    Ok(match paths.read_exit()? {
        None if signalled => Interruption::InFlight,
        None => Interruption::NotStarted,
        Some(exit) if signalled && exit.kind.as_deref() == Some("cancelled") => Interruption::Ours,
        Some(exit) => Interruption::Overtaken(match meta.cancel_signal_command_id {
            Some(command) if exit.kind.as_deref() == Some("cancelled") => {
                format!("cancel {command} ended the run before the reroute interrupted it")
            }
            _ => "the run ended before the reroute interrupted it".to_owned(),
        }),
    })
}

/// Whether the reroute's own interrupt ended the run.
pub fn interrupted_by_reroute(paths: &RunPaths, reservation: &Reservation) -> Result<bool> {
    Ok(matches!(
        interruption(paths, reservation)?,
        Interruption::Ours
    ))
}

/// The continuation of `paths` launched under `label`, if it was.
pub fn labelled_continuation(paths: &RunPaths, label: &str) -> Result<Option<RunPaths>> {
    let Some(runs) = paths.dir.parent() else {
        return Ok(None);
    };
    let prefix = format!("{}-", crate::store::sanitize_label(label)?);
    for entry in std::fs::read_dir(runs).with_context(|| format!("read {}", runs.display()))? {
        let entry = entry?;
        let handle = entry.file_name().to_string_lossy().into_owned();
        if !handle.starts_with(&prefix) || handle == paths.handle {
            continue;
        }
        let candidate = RunPaths::from_dir(handle, entry.path());
        let Ok(meta) = candidate.read_meta() else {
            continue;
        };
        if meta.label == label && meta.parent_handle.as_deref() == Some(paths.handle.as_str()) {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// The label a continuation of `handle` launched by command `command_id` is
/// launched under: the run's own label, less a launch suffix, with a suffix
/// fixed by the handle and command, so every attempt of one reroute shares it.
pub fn continuation_label(label: &str, handle: &str, command_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let base = match label.rsplit_once('-') {
        Some((base, suffix))
            if !base.is_empty()
                && suffix.len() == 12
                && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            base
        }
        _ => label,
    };
    let digest = Sha256::digest(format!("{handle}\n{command_id}").as_bytes());
    let suffix: String = digest
        .iter()
        .take(6)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{base}-{suffix}")
}

/// Reserve an interrupt-and-resume reroute of `paths`. Refuses a run already
/// forwarded or reserved by another command; repeating the reserving command
/// keeps its reservation.
pub fn reserve(paths: &RunPaths, reservation: Reservation) -> Result<Reservation> {
    let reserved = update(paths, |record| {
        if let Some(handle) = &record.forwarded_to {
            bail!("run {} already forwards to {handle}", paths.handle);
        }
        if let Some(existing) = &record.reservation {
            if existing.command_id != reservation.command_id {
                bail!(
                    "run {} is already being rerouted by command {}",
                    paths.handle,
                    existing.command_id
                );
            }
            return Ok(existing.clone());
        }
        record.reservation = Some(reservation.clone());
        Ok(reservation.clone())
    })?;
    crate::events::emit_best_effort(
        paths,
        "forward-pending",
        serde_json::json!({"command_id": reserved.command_id, "label": reserved.label}),
    );
    Ok(reserved)
}

/// Count a launch attempt of the reservation, answering it as it stands.
pub fn begin_attempt(paths: &RunPaths, command_id: &str) -> Result<Option<Reservation>> {
    update(paths, |record| {
        Ok(record
            .reservation
            .as_mut()
            .filter(|reservation| reservation.command_id == command_id)
            .map(|reservation| {
                reservation.attempts += 1;
                reservation.clone()
            }))
    })
}

/// The reservation of `paths`, if it is `command_id`'s.
pub fn reservation(paths: &RunPaths, command_id: &str) -> Result<Option<Reservation>> {
    Ok(read(paths)?
        .reservation
        .filter(|reservation| reservation.command_id == command_id))
}

/// Record cancel `command_id` of the run at `paths` as a cancel of the work
/// on a reservation carrying it over, unless it is the reservation's own
/// interrupt, answering whether one took it.
pub fn record_cancel(paths: &RunPaths, command_id: &str) -> Result<bool> {
    if !record_path(paths).is_file() {
        return Ok(false);
    }
    update(paths, |record| {
        Ok(match record.reservation.as_mut() {
            Some(reservation) if reservation.interrupt == command_id => false,
            Some(reservation) => {
                reservation.cancel.get_or_insert_with(|| CancelIntent {
                    command_id: command_id.to_owned(),
                    at: Utc::now(),
                });
                true
            }
            None => false,
        })
    })
}

/// Withdraw `command_id`'s reservation of `paths`: the run's end is the
/// work's end.
pub fn abandon(paths: &RunPaths, command_id: &str, reason: &str) {
    let withdrawn = update(paths, |record| {
        let ours = record
            .reservation
            .as_ref()
            .is_some_and(|reservation| reservation.command_id == command_id);
        if ours {
            record.reservation = None;
        }
        Ok(ours)
    });
    if matches!(withdrawn, Ok(true)) {
        crate::events::emit_best_effort(
            paths,
            "forward-abandoned",
            serde_json::json!({"command_id": command_id, "reason": reason}),
        );
    }
}

/// Bind `to`, the continuation of `from`'s reservation: hand the completion
/// watch over, write the continuation's history, then publish the link on
/// `from`. A cancel the reservation received is carried to the continuation.
/// Repeating it is harmless.
pub fn complete(from: &RunPaths, to: &RunPaths, reservation: &Reservation) -> Result<()> {
    let meta = to.read_meta()?;
    let requested = reservation.route()?;
    let previous = from.read_meta()?.route;
    let fell_back = meta.route.model != requested.model || meta.route.effort != requested.effort;
    let change = RouteChange {
        at: Utc::now(),
        command_id: reservation.command_id.clone(),
        requester: reservation.requester.clone(),
        from: (&previous).into(),
        to: (&meta.route).into(),
        applied: Applied::Resumed,
        run: from.handle.clone(),
        continued_by: Some(to.handle.clone()),
        on_behalf_of: meta.arc.as_ref().and_then(|arc| arc.on_behalf_of.clone()),
        reason: Some(reservation.reason.clone()),
        requested: fell_back.then(|| (&requested).into()),
    };
    if let Some(watch) = from.read_completion_watch()? {
        if let Err(error) = crate::watch::arm_completion_watch_for(to, watch.notify_target, false) {
            eprintln!(
                "warning: completion-watch-unarmed: run {}: {error:#}",
                to.handle
            );
        }
    }
    let history = read(from)?.changes;
    update(to, |record| {
        record.forwarded_from = Some(from.handle.clone());
        if !record
            .changes
            .iter()
            .any(|known| known.command_id == change.command_id)
        {
            let own = std::mem::take(&mut record.changes);
            record.changes = history.clone();
            record.changes.push(change.clone());
            record.changes.extend(own);
        }
        Ok(())
    })?;
    let published = update(from, |record| {
        if record.forwarded_to.is_some() {
            return Ok(false);
        }
        record.forwarded_to = Some(to.handle.clone());
        record.reservation = None;
        record.changes.push(change.clone());
        Ok(true)
    })?;
    if published {
        crate::events::emit_best_effort(
            from,
            "forwarded",
            serde_json::json!({"to": to.handle, "command_id": change.command_id}),
        );
        crate::events::emit_best_effort(
            to,
            "route-changed",
            serde_json::to_value(&change).unwrap_or_default(),
        );
    }
    if let Some(intent) = &reservation.cancel {
        if to.read_exit()?.is_none() {
            let _ = crate::process::cancel_run(
                to,
                &intent.command_id,
                Some("cancelled while rerouted"),
            );
        }
    }
    Ok(())
}

/// Record a change applied on the run's live session.
pub fn record_live_change(paths: &RunPaths, change: &RouteChange) -> Result<()> {
    update(paths, |record| {
        record.changes.push(change.clone());
        Ok(())
    })?;
    crate::events::emit_best_effort(
        paths,
        "route-changed",
        serde_json::to_value(change).unwrap_or_default(),
    );
    Ok(())
}

/// A handle resolved through its forwards.
#[derive(Debug, Clone)]
pub struct Resolved {
    /// The run doing the work now.
    pub paths: RunPaths,
    /// The handles passed through, the named one first; empty when the named
    /// run is the one doing the work.
    pub via: Vec<String>,
}

impl Resolved {
    /// Say once, on stderr, that `command` acts on another run than the one
    /// named.
    pub fn note(&self, command: &str) {
        if let Some(named) = self.via.first() {
            eprintln!(
                "agent-delegate: {named} was rerouted and forwards to {}; {command} acts on {}",
                self.paths.handle, self.paths.handle
            );
        }
    }
}

/// Follow `handle`'s forwards to the run doing its work.
pub fn resolve(store: &RunStore, handle: &str) -> Result<Resolved> {
    let mut paths = store.paths(handle)?;
    let mut via = Vec::new();
    while let Some(next) = read(&paths).ok().and_then(|record| record.forwarded_to) {
        if via.len() >= MAX_HOPS || via.contains(&next) || next == handle {
            bail!("run {handle} forwards in a cycle");
        }
        via.push(paths.handle.clone());
        paths = store.paths(&next)?;
    }
    Ok(Resolved { paths, via })
}

/// For a run that has ended, the run its work continues in, once any
/// pending forward has settled: `None` when the run's end is the work's.
/// Waits while a forward is pending, polling, until `deadline`.
pub fn continuation(
    store: &RunStore,
    paths: &RunPaths,
    deadline: Option<Instant>,
) -> Result<Option<RunPaths>> {
    loop {
        match forward(paths)? {
            Forward::None => return Ok(None),
            Forward::To(handle) => return Ok(Some(resolve(store, &handle)?.paths)),
            Forward::Pending if deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                return Ok(None)
            }
            Forward::Pending => std::thread::sleep(POLL),
        }
    }
}

/// Whether a reader that saw `paths` end should wait: a forward is pending
/// or done.
pub fn ended_into_another(paths: &RunPaths) -> bool {
    !matches!(forward(paths), Ok(Forward::None) | Err(_))
}

/// The Arc coordinate a route change moves the run's `--on-behalf-of`
/// subject to: the subject's `model#effort` tail, when it names the old
/// route, rewritten to the new one. `None` when the subject does not name
/// the old route's model and effort.
pub fn rewrite_coordinate(subject: &str, from: &Route, to: &Route) -> Option<String> {
    let (head, effort) = subject.rsplit_once('#')?;
    let (prefix, model) = head.rsplit_once(':')?;
    if effort != from.effort {
        return None;
    }
    let model = if model == from.model {
        to.model.clone()
    } else if from.canonical_model.as_deref() == Some(model)
        || from.backend_model.as_deref() == Some(model)
    {
        to.canonical_model
            .clone()
            .unwrap_or_else(|| to.model.clone())
    } else {
        return None;
    };
    Some(format!("{prefix}:{model}#{}", to.effort))
}

/// The text handed to the executor with a route change: what changed, that
/// the work continues, the Arc trailer coordinate when it changed, and the
/// requester's message.
pub fn continuation_brief(
    from: &Route,
    to: &Route,
    resumed: bool,
    coordinate: Option<(&str, &str)>,
    message: Option<&str>,
) -> String {
    let mut text = format!(
        "Your route changed from {}#{} to {}#{}.",
        from.model, from.effort, to.model, to.effort
    );
    if resumed {
        text.push_str(
            " The previous turn was interrupted to apply it. Continue the task from where it stopped, using the state on disk and in this conversation; do not start it over.",
        );
    }
    if let Some((old, new)) = coordinate {
        text.push_str(&format!(
            "\n\nCommits you make from now on carry `Implemented-by: {new}` in place of `Implemented-by: {old}`."
        ));
    }
    if let Some(message) = message.filter(|message| !message.trim().is_empty()) {
        text.push_str("\n\n");
        text.push_str(message);
    }
    text
}

/// The brief of a continuation that could not start under the route asked
/// for, `requested`, and resumed the session under the route it had.
pub fn kept_route_brief(requested: &Route, message: Option<&str>) -> String {
    let mut text = format!(
        "Your route was to change to {}#{}, which could not start, so it stays as it was. The previous turn was interrupted to apply it. Continue the task from where it stopped, using the state on disk and in this conversation; do not start it over.",
        requested.model, requested.effort
    );
    if let Some(message) = message.filter(|message| !message.trim().is_empty()) {
        text.push_str("\n\n");
        text.push_str(message);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(model: &str, effort: &str) -> Route {
        crate::route::RouteJson::fixture(model, effort).into()
    }

    /// Claim: an Arc subject naming the old route's model and effort is
    /// rewritten to the new route's, keeping its harness and session parts;
    /// one naming anything else is not rewritten. Rejects keeping the old
    /// effort in the subject, which would attribute later commits to the
    /// route that no longer writes them.
    #[test]
    fn coordinates_follow_the_route() {
        let from = route("model-a", "xhigh");
        let to = route("model-a", "high");
        assert_eq!(
            rewrite_coordinate("claude:model-a#xhigh", &from, &to).as_deref(),
            Some("claude:model-a#high")
        );
        assert_eq!(
            rewrite_coordinate("claude:session-1:model-a#xhigh", &from, &to).as_deref(),
            Some("claude:session-1:model-a#high")
        );
        let other = route("model-b", "low");
        assert_eq!(
            rewrite_coordinate("claude:model-a#xhigh", &from, &other).as_deref(),
            Some("claude:model-b#low")
        );
        assert_eq!(rewrite_coordinate("claude:model-a#low", &from, &to), None);
        assert_eq!(rewrite_coordinate("claude:model-z#xhigh", &from, &to), None);
        assert_eq!(
            rewrite_coordinate("Some Lead <lead@example.com>", &from, &to),
            None
        );
    }

    /// Claim: the continuation brief says the work continues, names the new
    /// trailer coordinate and carries the message. Rejects a brief that would
    /// let a resumed executor start over or keep its old trailer.
    #[test]
    fn the_continuation_brief_says_to_continue() {
        let text = continuation_brief(
            &route("model-a", "xhigh"),
            &route("model-a", "high"),
            true,
            Some(("claude:model-a#xhigh", "claude:model-a#high")),
            Some("also run the gates"),
        );
        assert!(text.contains("from model-a#xhigh to model-a#high"));
        assert!(text.contains("do not start it over"));
        assert!(text.contains("`Implemented-by: claude:model-a#high`"));
        assert!(text.ends_with("also run the gates"));
        let live = continuation_brief(&route("m", "low"), &route("m", "high"), false, None, None);
        assert!(!live.contains("interrupted"));
    }
}
