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
//! the whole history, so either handle shows it.
//!
//! A forward is announced before the interrupted run ends: `pending` names
//! the command and the process carrying it out. A reader that finds a
//! terminal run with a live pending forward waits for it to settle, so a
//! waiter returns when the work ends rather than when the turn was
//! interrupted. A pending forward whose process is gone is abandoned.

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
}

impl Applied {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Resumed => "resumed",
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
}

/// A forward announced before the run it leaves ends.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingForward {
    pub command_id: String,
    pub since: DateTime<Utc>,
    /// The process carrying the forward out.
    pub pid: u32,
    #[serde(default)]
    pub start_time_ticks: Option<u64>,
}

impl PendingForward {
    fn is_live(&self) -> bool {
        crate::is_process_alive(self.pid)
            && self.start_time_ticks.is_none_or(|ticks| {
                crate::process::process_start_time_ticks(self.pid) == Some(ticks)
            })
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
    pub pending: Option<PendingForward>,
}

impl Default for RouteRecord {
    fn default() -> Self {
        Self {
            schema: RECORD_SCHEMA.to_owned(),
            changes: Vec::new(),
            forwarded_to: None,
            forwarded_from: None,
            pending: None,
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

/// Where a run's work stands with respect to forwarding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Forward {
    /// The run's work is its own.
    None,
    /// A forward is being carried out; the run's end is not the work's.
    Pending,
    /// The work continues in this run.
    To(String),
}

/// The run's forwarding state. A pending forward whose process is gone
/// counts as none.
pub fn forward(paths: &RunPaths) -> Result<Forward> {
    let record = read(paths)?;
    Ok(match (record.forwarded_to, record.pending) {
        (Some(handle), _) => Forward::To(handle),
        (None, Some(pending)) if pending.is_live() => Forward::Pending,
        (None, Some(pending)) => {
            abandon_forward(paths, &pending.command_id, "the rerouting process ended");
            Forward::None
        }
        (None, None) => Forward::None,
    })
}

/// Announce a forward of `paths` carried out by this process under
/// `command_id`. Refuses a run already forwarded or with a live forward in
/// progress.
pub fn begin_forward(paths: &RunPaths, command_id: &str) -> Result<()> {
    update(paths, |record| {
        if let Some(handle) = &record.forwarded_to {
            bail!("run {} already forwards to {handle}", paths.handle);
        }
        if let Some(pending) = record.pending.as_ref().filter(|pending| pending.is_live()) {
            bail!(
                "run {} is already being rerouted by command {}",
                paths.handle,
                pending.command_id
            );
        }
        let pid = std::process::id();
        record.pending = Some(PendingForward {
            command_id: command_id.to_owned(),
            since: Utc::now(),
            pid,
            start_time_ticks: crate::process::process_start_time_ticks(pid),
        });
        Ok(())
    })?;
    crate::events::emit_best_effort(
        paths,
        "forward-pending",
        serde_json::json!({"command_id": command_id}),
    );
    Ok(())
}

/// Withdraw this process's pending forward of `paths`: the run's end is the
/// work's end.
pub fn abandon_forward(paths: &RunPaths, command_id: &str, reason: &str) {
    let withdrawn = update(paths, |record| {
        let ours = record
            .pending
            .as_ref()
            .is_some_and(|pending| pending.command_id == command_id);
        if ours {
            record.pending = None;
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

/// Link `from` to `to`, the run continuing its work, record `change` on
/// both, and end the pending forward. The continuing run's record starts
/// with the whole history of the run it continues.
pub fn complete_forward(from: &RunPaths, to: &RunPaths, change: &RouteChange) -> Result<()> {
    let history = update(from, |record| {
        record.forwarded_to = Some(to.handle.clone());
        record.pending = None;
        record.changes.push(change.clone());
        Ok(record.changes.clone())
    })?;
    update(to, |record| {
        record.forwarded_from = Some(from.handle.clone());
        let own = std::mem::take(&mut record.changes);
        record.changes = history;
        record.changes.extend(own);
        Ok(())
    })?;
    crate::events::emit_best_effort(
        from,
        "forwarded",
        serde_json::json!({"to": to.handle, "command_id": change.command_id}),
    );
    crate::events::emit_best_effort(
        to,
        "route-changed",
        serde_json::to_value(change).unwrap_or_default(),
    );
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
