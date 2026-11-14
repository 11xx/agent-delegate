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
//! turn is interrupted ([`Reservation`]), and one handoff process, holding
//! the lock from before the interrupt until the continuation's launch has
//! recorded its supervisor and child and the forward is published, carries
//! it out. A reader that finds a terminal run with a reservation waits while
//! the lock is held, so a waiter returns when the work ends rather than when
//! the turn was interrupted. A reader that finds the lock free knows the
//! handoff is gone and every launch it started either completed or never
//! will, and concludes the reservation ([`forward`]): forwarded to the one
//! continuation whose launch completed, or abandoned. Recovery never starts
//! a continuation.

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
/// The brief an abandoned reroute's continuation would have had, which its
/// resume command passes.
const RESUME_BRIEF: &str = "reroute-resume-brief.md";
/// A forwarding chain longer than this is refused as a cycle.
pub const MAX_HOPS: usize = 64;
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

/// The parts of a route a change is stated in. An unrouted route's
/// coordinate leaves out each value the backend's default supplies.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteCoordinate {
    pub profile: String,
    pub backend: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    pub selection_kind: SelectionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrouted: Option<crate::Unrouted>,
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
            unrouted: route.unrouted.clone(),
        }
    }
}

impl std::fmt::Display for RouteCoordinate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shown = |value: &str| crate::route::named(value).unwrap_or("default").to_owned();
        write!(
            formatter,
            "{}#{} ({}, {})",
            shown(&self.model),
            shown(&self.effort),
            self.profile,
            shown(&self.provider)
        )?;
        if let Some(unrouted) = &self.unrouted {
            write!(formatter, " unrouted: {}", unrouted.cause.describe())?;
        }
        Ok(())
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
/// turn is interrupted, holding everything the continuation's launch needs.
/// The handoff process carrying it out holds the run's route lock; a
/// reservation whose lock is free has lost its handoff and is concluded,
/// never launched again.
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
    /// The route-selection arguments the reroute was given, which the
    /// command resuming the session after an abandoned reroute repeats.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selection: Vec<String>,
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
    /// A cancel of the work received during the handoff: no continuation is
    /// launched after it, and one already launched is cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelIntent>,
    /// A continuation's memory scope that recovery could not show empty:
    /// until it is, the reservation is neither forwarded nor abandoned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<HeldScope>,
}

/// The memory scope of a continuation that never recorded its child, which
/// may hold a backend no recoverer can otherwise find.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeldScope {
    /// The continuation the scope belongs to.
    pub run: String,
    pub unit: String,
    pub cgroup: Option<String>,
    /// What failed in emptying it, at the last attempt.
    pub failure: String,
    pub at: DateTime<Utc>,
}

/// What `status`, `wait` and the ACP front say while a reservation is held
/// by a continuation's memory scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldReroute {
    pub command_id: String,
    pub record: HeldScope,
    /// One paragraph naming the scope, what failed and how to empty it.
    pub text: String,
}

impl HeldReroute {
    /// The notice as JSON: `command_id`, `run`, `unit`, `cgroup`, `failure`,
    /// `at` and `message`, the text.
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "command_id": self.command_id,
            "run": self.record.run,
            "unit": self.record.unit,
            "cgroup": self.record.cgroup,
            "failure": self.record.failure,
            "at": self.record.at,
            "message": self.text,
        })
    }
}

/// The notice for run `paths` when its reservation is held by a
/// continuation's memory scope, and none otherwise.
pub fn held_reroute(paths: &RunPaths) -> Option<HeldReroute> {
    let reservation = read(paths).ok()?.reservation?;
    let record = reservation.held?;
    let kill = record
        .cgroup
        .as_deref()
        .map(|cgroup| format!(", or writing 1 to /sys/fs/cgroup{cgroup}/cgroup.kill,"))
        .unwrap_or_default();
    let text = format!(
        "Run {handle}'s reroute {command} is held: its continuation {run} may have started a backend in memory scope {unit}.scope, which recovery could not show empty: {failure}. The work is not known to be stopped, and the reroute is neither forwarded nor abandoned, until that scope is empty. `systemctl --user stop {unit}.scope`{kill} empties it; the next `agent-delegate wait {handle}` then concludes the reroute.",
        handle = paths.handle,
        command = reservation.command_id,
        run = record.run,
        unit = record.unit,
        failure = record.failure.trim_end_matches('.'),
    );
    Some(HeldReroute {
        command_id: reservation.command_id,
        record,
        text,
    })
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

/// A reroute of the run that was withdrawn without forwarding it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Abandoned {
    pub command_id: String,
    pub at: DateTime<Utc>,
    pub reason: String,
    /// Whether the reroute's own interrupt had ended the run when it was
    /// withdrawn.
    pub interrupted: bool,
    /// The command id of the reroute's interrupt, by which a later end of
    /// the run is known as the reroute's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub interrupt: String,
    /// The command that resumes the run's session under the route the
    /// reroute asked for, with the brief its continuation would have had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
}

/// What every terminal view of a run says when the run's end was the
/// interrupt of a reroute that was then abandoned: the run's own outcome is
/// unchanged, and this says why the work stopped and how it continues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbandonedReroute {
    pub record: Abandoned,
    /// One paragraph naming the reroute, its reason and the resume command.
    pub text: String,
}

impl AbandonedReroute {
    /// The notice as JSON: `command_id`, `at`, `reason`, `resume` and
    /// `message`, the text.
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "command_id": self.record.command_id,
            "at": self.record.at,
            "reason": self.record.reason,
            "resume": self.record.resume,
            "message": self.text,
        })
    }
}

/// The notice for run `paths` when its end was the interrupt of a reroute
/// that was abandoned, and none otherwise.
pub fn abandoned_reroute(paths: &RunPaths) -> Option<AbandonedReroute> {
    let record = read(paths).ok()?.abandoned.pop()?;
    let meta = paths.read_meta().ok()?;
    let exit = paths.read_exit().ok()??;
    let ours = record.interrupted
        || (!record.interrupt.is_empty()
            && meta.cancel_signal_command_id.as_deref() == Some(record.interrupt.as_str())
            && exit.kind.as_deref() == Some("cancelled"));
    if !ours {
        return None;
    }
    let mut text = format!(
        "Run {} was interrupted by reroute {}, which was abandoned: {}.",
        paths.handle,
        record.command_id,
        record.reason.trim_end_matches('.')
    );
    if let Some(resume) = &record.resume {
        text.push_str(&format!(
            " Its session is kept; this continues the work: {resume}"
        ));
    }
    Some(AbandonedReroute { record, text })
}

/// The command that resumes `paths`'s session with the brief at `brief`,
/// selecting its route with `selection`, the reroute's own arguments, or,
/// when it gave none, with what `route` records. A run bound to Arc resumes
/// bound to the same subject under `on_behalf_of`, the coordinate the
/// reroute's continuation would have been recorded under.
fn resume_command(
    paths: &RunPaths,
    selection: &[String],
    route: &Route,
    arc: Option<&crate::store::ArcMeta>,
    on_behalf_of: Option<&str>,
    brief: &Path,
) -> String {
    let mut words = vec![
        "agent-delegate".to_owned(),
        "resume".to_owned(),
        paths.handle.clone(),
    ];
    match route.selection_kind {
        _ if !selection.is_empty() => words.extend(selection.iter().cloned()),
        SelectionKind::Resolved => {
            if let Some((_, variant)) = route.profile.split_once(':') {
                if variant != "default" {
                    words.extend(["--variant".to_owned(), variant.to_owned()]);
                }
            }
        }
        SelectionKind::OperatorDirected | SelectionKind::OperatorEscalation => {
            words.extend([
                "--model".to_owned(),
                route
                    .canonical_model
                    .clone()
                    .unwrap_or_else(|| route.model.clone()),
                "--effort".to_owned(),
                route.effort.clone(),
                "--provider".to_owned(),
                route.provider.clone(),
                "--reason".to_owned(),
                "continue the work an abandoned reroute interrupted".to_owned(),
            ]);
        }
        SelectionKind::Unrouted => {
            for (flag, value) in [
                ("--model", &route.model),
                ("--effort", &route.effort),
                ("--provider", &route.provider),
            ] {
                if let Some(value) = crate::route::named(value) {
                    words.extend([flag.to_owned(), value.to_owned()]);
                }
            }
        }
    }
    if let Some(arc) = arc {
        words.push("--arc".to_owned());
        if let Some(change) = &arc.change {
            words.extend(["--change".to_owned(), change.clone()]);
        }
        if let Some(journal) = &arc.journal {
            words.extend(["--journal".to_owned(), journal.clone()]);
        }
        if let Some(subject) = on_behalf_of.or(arc.on_behalf_of.as_deref()) {
            words.extend(["--on-behalf-of".to_owned(), subject.to_owned()]);
        }
    }
    words.extend(["--brief".to_owned(), brief.display().to_string()]);
    words
        .iter()
        .map(|word| shell_word(word))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `word` quoted for a POSIX shell when it needs it.
fn shell_word(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:#=@%+,".contains(c));
    if plain {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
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
    /// The cancel of the work a reservation held when the forward was
    /// published, carried to `forwarded_to` by whichever process reads the
    /// forward first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelIntent>,
    /// Reroutes of the run withdrawn without forwarding it, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub abandoned: Vec<Abandoned>,
}

impl Default for RouteRecord {
    fn default() -> Self {
        Self {
            schema: RECORD_SCHEMA.to_owned(),
            changes: Vec::new(),
            forwarded_to: None,
            forwarded_from: None,
            reservation: None,
            cancel: None,
            abandoned: Vec::new(),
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
/// handoff process carrying out a reservation holds it until the forward is
/// published, so it is also the continuation's launch lock: free, it says no
/// launch of the reservation is in progress.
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

/// The run's forwarding state. A reservation whose handoff is gone is
/// concluded here ([`conclude`]), and a cancel the published forward
/// carries is applied to the run it forwards to.
pub fn forward(paths: &RunPaths) -> Result<Forward> {
    let record = read(paths)?;
    if let Some(handle) = record.forwarded_to {
        if let Some(intent) = &record.cancel {
            carry_cancel(paths, &handle, intent);
        }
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

/// Conclude the reservation of `paths` while holding its `lock`; a run the
/// reroute signalled that has not ended yet leaves it pending.
pub fn recover(paths: &RunPaths, lock: &RouteLock) -> Result<Forward> {
    conclude(paths, lock, false)
}

/// Conclude the reservation of `paths`, whose handoff is gone, while holding
/// its `lock`: forward it to the continuation whose launch completed, or
/// abandon it with its reason, failing every run launched under its label
/// whose launch did not complete. A run the reroute signalled that has not
/// ended stays pending, unless `withdraw_in_flight`, when the reservation
/// is withdrawn and the run keeps its route.
pub fn conclude(paths: &RunPaths, _lock: &RouteLock, withdraw_in_flight: bool) -> Result<Forward> {
    let record = read(paths)?;
    if let Some(handle) = record.forwarded_to {
        return Ok(Forward::To(handle));
    }
    let Some(reservation) = record.reservation else {
        return Ok(Forward::None);
    };
    let cancelled = reservation.cancel.as_ref().map(|intent| {
        format!(
            "cancel {} stopped the work while it was rerouted",
            intent.command_id
        )
    });
    let candidates = labelled_continuations(paths, &reservation.label)?;
    if !candidates.is_empty() {
        let lost = "the reroute's handoff ended before the launch of its continuation completed";
        return Ok(
            match settle_launches(paths, candidates, &reservation, lost)? {
                Launches::InProgress => Forward::Pending,
                Launches::ScopeHeld(held) => {
                    hold(paths, &reservation.command_id, held)?;
                    Forward::Pending
                }
                Launches::Continuation(next) => {
                    complete(paths, &next, &reservation)?;
                    Forward::To(next.handle)
                }
                Launches::None => {
                    abandon(
                        paths,
                        &reservation.command_id,
                        cancelled.as_deref().unwrap_or(lost),
                    );
                    Forward::None
                }
            },
        );
    }
    let why = match interruption(paths, &reservation)? {
        Interruption::InFlight if !withdraw_in_flight => return Ok(Forward::Pending),
        Interruption::InFlight => "the run had not ended since the reroute interrupted it; the reroute is withdrawn and the run keeps its route unless the interrupt still ends it".to_owned(),
        Interruption::NotStarted => {
            "the reroute ended before it interrupted the run, which keeps its route".to_owned()
        }
        Interruption::Overtaken(why) => why,
        Interruption::Ours => cancelled.unwrap_or_else(|| {
            "the reroute's handoff ended after it interrupted the run and before it launched the continuation".to_owned()
        }),
    };
    abandon(paths, &reservation.command_id, &why);
    Ok(Forward::None)
}

/// The runs launched under a reservation's label, settled.
#[derive(Debug, Clone)]
pub enum Launches {
    /// The one run whose launch completed, which continues the work.
    Continuation(Box<RunPaths>),
    /// None completed; every one that did not is ended launch-failed.
    None,
    /// A supervisor is between its last check and recording its child.
    InProgress,
    /// A launch that never recorded its child left a memory scope recovery
    /// could not show empty.
    ScopeHeld(HeldScope),
}

/// Record on the reservation `command_id` of `paths` that `held` keeps it
/// from concluding; an unchanged record is not rewritten.
pub fn hold(paths: &RunPaths, command_id: &str, held: HeldScope) -> Result<()> {
    update(paths, |record| {
        if let Some(reservation) = record
            .reservation
            .as_mut()
            .filter(|reservation| reservation.command_id == command_id)
        {
            let same = reservation.held.as_ref().is_some_and(|known| {
                known.run == held.run && known.unit == held.unit && known.failure == held.failure
            });
            if !same {
                reservation.held = Some(held);
            }
        }
        Ok(())
    })
}

/// Settle the runs launched under `reservation`'s label, once their launcher
/// is gone: every run whose launch did not complete is ended launch-failed
/// with `reason`, and of those whose launch completed, the first started is
/// the continuation and any other is cancelled, so the work continues in one
/// run at most. A launch whose supervisor holds its launch fence leaves them
/// in progress, and one whose memory scope cannot be shown empty holds them.
pub fn settle_launches(
    paths: &RunPaths,
    candidates: Vec<RunPaths>,
    reservation: &Reservation,
    reason: &str,
) -> Result<Launches> {
    use crate::process::LaunchConclusion;
    let mut launched = Vec::new();
    for candidate in candidates {
        match crate::process::conclude_launch(&candidate, reason)? {
            LaunchConclusion::Completed => {
                let started = candidate.read_meta()?.start_timestamp;
                launched.push((started, candidate));
            }
            LaunchConclusion::Failed => {}
            LaunchConclusion::InProgress => return Ok(Launches::InProgress),
            LaunchConclusion::ScopeHeld {
                unit,
                cgroup,
                failure,
            } => {
                return Ok(Launches::ScopeHeld(HeldScope {
                    run: candidate.handle.clone(),
                    unit,
                    cgroup,
                    failure,
                    at: Utc::now(),
                }))
            }
        }
    }
    launched.sort_by_key(|(started, _)| *started);
    let mut launched = launched.into_iter().map(|(_, candidate)| candidate);
    let chosen = launched.next();
    for duplicate in launched {
        if duplicate.read_exit()?.is_none() {
            let _ = crate::process::cancel_run(
                &duplicate,
                &format!("{}-duplicate", reservation.command_id),
                Some(&format!(
                    "a second continuation of run {}; the work continues in the first",
                    paths.handle
                )),
            );
        }
    }
    Ok(match chosen {
        Some(next) => Launches::Continuation(Box::new(next)),
        None => Launches::None,
    })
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

/// How far the reservation's interruption of the run got, as `status`
/// shows it: `not-interrupted`, `interrupting` while the run the reroute
/// signalled has not ended, `interrupted` once its signal ended the run, or
/// `overtaken` when the run ended otherwise.
pub fn interruption_stage(paths: &RunPaths, reservation: &Reservation) -> Result<&'static str> {
    Ok(match interruption(paths, reservation)? {
        Interruption::NotStarted => "not-interrupted",
        Interruption::InFlight => "interrupting",
        Interruption::Ours => "interrupted",
        Interruption::Overtaken(_) => "overtaken",
    })
}

/// Whether the reroute's own interrupt ended the run.
pub fn interrupted_by_reroute(paths: &RunPaths, reservation: &Reservation) -> Result<bool> {
    Ok(matches!(
        interruption(paths, reservation)?,
        Interruption::Ours
    ))
}

/// The runs launched under `label` as continuations of `paths`.
pub fn labelled_continuations(paths: &RunPaths, label: &str) -> Result<Vec<RunPaths>> {
    let Some(runs) = paths.dir.parent() else {
        return Ok(Vec::new());
    };
    let prefix = format!("{}-", crate::store::sanitize_label(label)?);
    let mut found = Vec::new();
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
            found.push(candidate);
        }
    }
    Ok(found)
}

/// The label a continuation of `handle` launched by command `command_id` is
/// launched under: the run's own label, less a launch suffix, with a suffix
/// fixed by the handle and command, so every launch of one reroute shares it.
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

/// Withdraw `command_id`'s reservation of `paths`, recording why on the
/// run: the run's end, if it ended, is the work's end.
pub fn abandon(paths: &RunPaths, command_id: &str, reason: &str) {
    let reservation = read(paths)
        .ok()
        .and_then(|record| record.reservation)
        .filter(|reservation| reservation.command_id == command_id);
    let interrupted = reservation
        .as_ref()
        .is_some_and(|reservation| interrupted_by_reroute(paths, reservation).unwrap_or(false));
    let interrupt = reservation
        .as_ref()
        .map(|reservation| reservation.interrupt.clone())
        .unwrap_or_default();
    let resume = reservation
        .as_ref()
        .and_then(|reservation| resume_brief(paths, reservation).ok());
    let withdrawn = update(paths, |record| {
        let ours = record
            .reservation
            .as_ref()
            .is_some_and(|reservation| reservation.command_id == command_id);
        if ours {
            record.reservation = None;
            record.abandoned.push(Abandoned {
                command_id: command_id.to_owned(),
                at: Utc::now(),
                reason: reason.to_owned(),
                interrupted,
                interrupt: interrupt.clone(),
                resume: resume.clone(),
            });
        }
        Ok(ours)
    });
    if matches!(withdrawn, Ok(true)) {
        crate::events::emit_best_effort(
            paths,
            "forward-abandoned",
            serde_json::json!({"command_id": command_id, "reason": reason, "interrupted": interrupted}),
        );
    }
}

/// Write the brief `reservation`'s continuation would have had beside the
/// run, answering the command that resumes the session with it under the
/// route the reroute asked for.
fn resume_brief(paths: &RunPaths, reservation: &Reservation) -> Result<String> {
    let requested = reservation.route()?;
    let meta = paths.read_meta()?;
    let text = continuation_brief(
        &meta.route,
        &requested,
        true,
        reservation
            .trailer
            .as_ref()
            .map(|(old, new)| (old.as_str(), new.as_str())),
        reservation.message.as_deref(),
    );
    let brief = paths.dir.join(RESUME_BRIEF);
    std::fs::write(&brief, text).with_context(|| format!("write {}", brief.display()))?;
    Ok(resume_command(
        paths,
        &reservation.selection,
        &requested,
        meta.arc.as_ref(),
        reservation.on_behalf_of.as_deref(),
        &brief,
    ))
}

/// Bind `to`, the continuation of `from`'s reservation: hand the completion
/// watch over, write the continuation's history, then publish the link on
/// `from`. The publication moves the cancel of the work the reservation
/// holds at that moment onto `from`'s record, from which it is carried to
/// the continuation, here or by the next reader of the forward. Repeating it
/// is harmless.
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
        if let Some(intent) = record.reservation.take().and_then(|held| held.cancel) {
            record.cancel.get_or_insert(intent);
        }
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
    if let Some(intent) = read(from)?.cancel {
        carry_cancel(from, &to.handle, &intent);
    }
    Ok(())
}

/// Cancel `to`, the run `from` forwards to, under the cancel of the work
/// `from`'s record carries, unless that cancel already reached it.
fn carry_cancel(from: &RunPaths, to: &str, intent: &CancelIntent) {
    let Some(runs) = from.dir.parent() else {
        return;
    };
    let to = RunPaths::from_dir(to.to_owned(), runs.join(to));
    let Ok(meta) = to.read_meta() else {
        return;
    };
    let reached = meta
        .cancel_commands
        .iter()
        .any(|command| command.command_id == intent.command_id);
    if reached || !matches!(to.read_exit(), Ok(None)) {
        return;
    }
    if let Err(error) =
        crate::process::cancel_run(&to, &intent.command_id, Some("cancelled while rerouted"))
    {
        eprintln!(
            "agent-delegate: carry cancel {} to run {}: {error:#}",
            intent.command_id, to.handle
        );
    }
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

/// Where an ended run's work went, once a forward of it settled or a wait
/// for it ran out.
#[derive(Debug, Clone)]
pub enum Settled {
    /// The run's end is the work's.
    Ended,
    /// The work continues in this run.
    To(Box<RunPaths>),
    /// A reroute is still carrying the work over.
    Pending,
}

/// For a run that has ended, where its work went: waits while a forward is
/// pending, polling, until `deadline`.
pub fn settle(store: &RunStore, paths: &RunPaths, deadline: Option<Instant>) -> Result<Settled> {
    loop {
        match forward(paths)? {
            Forward::None => return Ok(Settled::Ended),
            Forward::To(handle) => {
                return Ok(Settled::To(Box::new(resolve(store, &handle)?.paths)))
            }
            Forward::Pending if deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                return Ok(Settled::Pending)
            }
            Forward::Pending => std::thread::sleep(POLL),
        }
    }
}

/// For a run that has ended, the run its work continues in, once any
/// pending forward has settled: `None` when the run's end is the work's, or
/// when the forward is still pending at `deadline`.
pub fn continuation(
    store: &RunStore,
    paths: &RunPaths,
    deadline: Option<Instant>,
) -> Result<Option<RunPaths>> {
    Ok(match settle(store, paths, deadline)? {
        Settled::To(next) => Some(*next),
        Settled::Ended | Settled::Pending => None,
    })
}

/// Whether a handoff process holds the route lock of `paths` now.
pub fn handoff_alive(paths: &RunPaths) -> Result<bool> {
    Ok(RouteLock::try_acquire(paths)?.is_none())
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
