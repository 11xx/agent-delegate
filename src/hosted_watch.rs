//! Watching a dispatched hosted run. A watcher calls the adapter's read-only
//! `session observe --session-id ID --after CURSOR` with the cursor its run
//! record holds, records what each answer adds under the run's watch lock,
//! and stops at a final state:
//!
//! - `turn-ended` and `turn-failed`: a complete read found the session idle
//!   after a result newer than every input, failed when that result is an
//!   error;
//! - `archived`: a read found the session archived before a turn ended.
//!
//! A final state never changes again. An answer that is not a usable
//! observation never moves the run; a watcher stops on one answer whose
//! reason no retry can cure, or on several unusable answers in a row, and the
//! run stays dispatched.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::events;
use crate::hosted::{
    self, AdapterCommand, AdapterRun, HostedObservation, HostedRun, HostedState, HostedWatch,
    UnavailableAnswer,
};
use crate::store::{RunMeta, RunPaths};

/// How often a watcher reads the session unless the caller names another.
pub const DEFAULT_POLL_SECS: u64 = 20;
/// The longest poll interval a caller may set: one day.
pub const MAX_POLL_SECS: u64 = 86_400;
/// The bound on one observe call unless the caller names another.
pub const DEFAULT_OBSERVE_TIMEOUT_SECS: u64 = 60;
/// The longest observe bound a caller may set.
pub const MAX_OBSERVE_TIMEOUT_SECS: u64 = 600;
/// The exit status of a watcher that stopped because the run cannot be
/// observed: sysexits' `EX_UNAVAILABLE`, apart from the terminal statuses
/// 0, 1 and 126, `wait`'s 3, 124 and 125, and usage errors' 2.
pub const UNOBSERVABLE_EXIT: i32 = 69;

/// Unavailable answers in a row, within one watching command, that stop it.
const UNAVAILABLE_LIMIT: u32 = 5;
/// Unavailable reasons that stop a watcher at once: waiting does not cure
/// them.
const STOP_REASONS: [&str; 6] = [
    "quota",
    "unauthorized",
    "forbidden",
    "capability",
    "credential",
    "identity",
];
/// The most calls one read makes while answers report `complete: false`;
/// the rest of the session is read at the next poll.
const READ_CALL_LIMIT: usize = 50;
const PROVIDER_SCHEMA: &str = "agent-remote-hosted-provider/1";
const OBSERVE_COMMAND: &str = "session observe";
const EVENT_KINDS: [&str; 8] = [
    "input",
    "output",
    "result",
    "setup",
    "system",
    "rate-limit",
    "control",
    "other",
];
const RESULT_FACTS: [&str; 5] = [
    "subtype",
    "is_error",
    "num_turns",
    "duration_ms",
    "total_cost_usd",
];
const USAGE_FACTS: [&str; 5] = [
    "cost_usd",
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
];
const STATUS_LIMIT: usize = 64;

/// How a watcher paces and bounds its observe calls.
#[derive(Debug, Clone, Copy)]
pub struct WatchOptions {
    pub poll: Duration,
    pub observe_timeout: Duration,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            poll: Duration::from_secs(DEFAULT_POLL_SECS),
            observe_timeout: Duration::from_secs(DEFAULT_OBSERVE_TIMEOUT_SECS),
        }
    }
}

/// One observe answer, read.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Answer {
    Observed(Observed),
    Unavailable {
        reason: String,
        detail: Option<String>,
    },
}

/// An `observed` answer the adapter gave for this run's own session.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Observed {
    session_status: String,
    last_event_at: Option<String>,
    usage: Option<Value>,
    events: Vec<ObservedEvent>,
    cursor: u64,
    complete: bool,
    adapter_observed_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct ObservedEvent {
    seq: u64,
    kind: &'static str,
    result: Option<Value>,
}

fn unavailable(reason: &str, detail: Option<String>) -> Answer {
    Answer::Unavailable {
        reason: reason.to_owned(),
        detail,
    }
}

/// The provider's form of a session ID: the CLI prints `session_X` for the
/// API's `cse_X`.
fn canonical_session(id: &str) -> String {
    match id.strip_prefix("session_") {
        Some(rest) => format!("cse_{rest}"),
        None => id.to_owned(),
    }
}

/// Only the named scalar facts of an object, each a value or null.
fn allowlisted(value: &Value, keys: &[&str]) -> Option<Value> {
    let object = value.as_object()?;
    let mut kept = Map::new();
    for key in keys {
        let fact = match object.get(*key) {
            Some(fact @ (Value::Bool(_) | Value::Number(_) | Value::Null)) => fact.clone(),
            Some(Value::String(text)) => Value::String(hosted::bounded(text)),
            _ => Value::Null,
        };
        kept.insert((*key).to_owned(), fact);
    }
    Some(Value::Object(kept))
}

/// Read one `session observe` answer about `session_id` asked with `--after
/// after`. Anything but a well-formed `observed` document about this session
/// whose cursor is not below `after` is unavailable, with a reason.
pub(crate) fn interpret(run: &AdapterRun, session_id: &str, after: u64) -> Answer {
    if let Some(error) = &run.not_started {
        return unavailable("adapter-not-started", Some(hosted::bounded(error)));
    }
    if run.timed_out {
        return unavailable("adapter-timeout", None);
    }
    if run.stdout_truncated {
        return unavailable("oversized-document", None);
    }
    if run.stdout.iter().all(u8::is_ascii_whitespace) {
        return unavailable("no-document", None);
    }
    let Ok(document) = serde_json::from_slice::<Value>(&run.stdout) else {
        return unavailable("unparseable-document", None);
    };
    if !document.is_object() {
        return unavailable("unparseable-document", None);
    }
    let violation = |detail: &str| unavailable("contract-violation", Some(detail.to_owned()));
    if document["schema"].as_str() != Some(PROVIDER_SCHEMA)
        || document["command"].as_str() != Some(OBSERVE_COMMAND)
    {
        return violation("not a session observe document");
    }
    let success = run.status.is_some_and(|status| status.success());
    let detail = document["reason"]
        .as_str()
        .map(hosted::bounded)
        .filter(|reason| !reason.is_empty());
    match document["outcome"].as_str() {
        Some("unavailable") => {
            return unavailable(detail.as_deref().unwrap_or("unavailable"), None);
        }
        Some("observed") if !success => return violation("observed with a nonzero exit status"),
        Some("observed") => {}
        _ => return unavailable("unknown-outcome", detail),
    }
    let expected = canonical_session(session_id);
    if document["session_id"].as_str().map(canonical_session) != Some(expected) {
        return unavailable(
            "session-mismatch",
            document["session_id"].as_str().map(hosted::bounded),
        );
    }
    let Some(cursor) = document["cursor"].as_u64() else {
        return violation("cursor is not a nonnegative integer");
    };
    if cursor < after {
        return unavailable(
            "stale-cursor",
            Some(format!("cursor {cursor} is below --after {after}")),
        );
    }
    let Some(complete) = document["complete"].as_bool() else {
        return violation("complete is not a boolean");
    };
    let session = &document["session"];
    let Some(session_status) = session["session_status"].as_str() else {
        return violation("session.session_status is not a string");
    };
    let Some(listed) = document["events"].as_array() else {
        return violation("events is not an array");
    };
    let mut events = Vec::with_capacity(listed.len());
    let mut previous = after;
    for event in listed {
        let Some(seq) = event["seq"].as_u64() else {
            return violation("an event seq is not a nonnegative integer");
        };
        if seq <= previous {
            return violation("event sequence numbers do not increase above --after");
        }
        previous = seq;
        let Some(kind) = event["kind"].as_str() else {
            return violation("an event kind is not a string");
        };
        let kind = EVENT_KINDS
            .iter()
            .find(|known| **known == kind)
            .copied()
            .unwrap_or("other");
        let result = (kind == "result")
            .then(|| allowlisted(&event["result"], &RESULT_FACTS))
            .flatten();
        events.push(ObservedEvent { seq, kind, result });
    }
    if cursor != previous {
        return violation("cursor is not the highest event seq reported");
    }
    if !complete && cursor == after {
        return violation("an incomplete read reported no events");
    }
    let status: String = session_status
        .chars()
        .filter(|character| !character.is_control())
        .take(STATUS_LIMIT)
        .collect();
    Answer::Observed(Observed {
        session_status: status,
        last_event_at: session["last_event_at"].as_str().map(hosted::bounded),
        usage: allowlisted(&session["usage"], &USAGE_FACTS),
        events,
        cursor,
        complete,
        adapter_observed_at: document["observed_at"].as_str().map(hosted::bounded),
    })
}

/// What applying one observed answer did to a dispatched run's watch.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Applied {
    /// Events at sequence numbers the record had not reached, by kind.
    added: BTreeMap<String, u64>,
    /// The final state the answer settled.
    settled: Option<HostedState>,
    /// The session started requiring action.
    needs_input_started: bool,
    needs_input_changed: bool,
    /// Another watcher recorded a newer answer first.
    superseded: bool,
}

impl Applied {
    /// An answer is kept when it adds events or changes the state or whether
    /// input is needed.
    fn kept(&self) -> bool {
        !self.added.is_empty() || self.settled.is_some() || self.needs_input_changed
    }
}

/// Fold one observed answer into the watch of a dispatched run. Events at or
/// below the recorded cursor are not counted again, and an answer whose
/// cursor is below it changes nothing. A final state is decided only on a
/// complete read: `idle` with a result newer than every input ends the turn,
/// failed when that result is an error, and `archived` archives the run.
pub(crate) fn advance(watch: &mut HostedWatch, observed: &Observed, at: DateTime<Utc>) -> Applied {
    let mut applied = Applied::default();
    watch.answers += 1;
    watch.answered_at = Some(at);
    if observed.cursor < watch.cursor {
        applied.superseded = true;
        return applied;
    }
    watch.unavailable_streak = 0;
    watch.session_status = Some(observed.session_status.clone());
    watch.observed_at = Some(at);
    if observed.last_event_at.is_some() {
        watch.last_event_at = observed.last_event_at.clone();
    }
    if observed.usage.is_some() {
        watch.usage = observed.usage.clone();
    }
    for event in observed
        .events
        .iter()
        .filter(|event| event.seq > watch.cursor)
    {
        *watch.event_counts.entry(event.kind.to_owned()).or_default() += 1;
        *applied.added.entry(event.kind.to_owned()).or_default() += 1;
        match event.kind {
            "input" => watch.input_seq = watch.input_seq.max(Some(event.seq)),
            "result" => {
                watch.result_seq = watch.result_seq.max(Some(event.seq));
                watch.result = event.result.clone();
            }
            _ => {}
        }
    }
    watch.cursor = observed.cursor;
    let needs_input = observed.session_status == "requires_action";
    applied.needs_input_changed = needs_input != watch.needs_input;
    applied.needs_input_started = needs_input && !watch.needs_input;
    watch.needs_input = needs_input;
    if observed.complete {
        applied.settled = match observed.session_status.as_str() {
            "idle" if watch.result_seq > Some(watch.input_seq.unwrap_or(0)) => {
                let failed = watch
                    .result
                    .as_ref()
                    .is_some_and(|result| result["is_error"] == Value::Bool(true));
                Some(if failed {
                    HostedState::TurnFailed
                } else {
                    HostedState::TurnEnded
                })
            }
            "archived" => Some(HostedState::Archived),
            _ => None,
        };
    }
    applied
}

/// One kept answer, as a watcher reports it.
#[derive(Debug, Clone)]
pub struct Report {
    pub added: BTreeMap<String, u64>,
    pub counts: BTreeMap<String, u64>,
    pub cursor: u64,
    pub session_status: String,
    pub state: HostedState,
    pub needs_input: bool,
    pub needs_input_started: bool,
    pub answer: Option<String>,
}

/// What recording one answer did.
enum Recorded {
    /// The run was no longer dispatched; nothing was written.
    NotDispatched(HostedState),
    Unavailable(String),
    Observed {
        complete: bool,
        settled: Option<HostedState>,
        report: Option<Report>,
    },
}

/// Hold the run's watch lock: answers, the watch record and the hosted event
/// log are written by one watcher at a time.
fn lock(paths: &RunPaths) -> Result<File> {
    let path = paths.dir.join(".hosted-watch.lock");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("open hosted watch lock {}", path.display()))?;
    use std::os::fd::AsRawFd;
    loop {
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(lock);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error).context("lock hosted watch");
        }
    }
}

/// The next free ordinal for a kept observe answer, at or above `from`.
fn free_ordinal(paths: &RunPaths, from: u64) -> u64 {
    let mut ordinal = from;
    while ["json", "stderr"].iter().any(|extension| {
        paths
            .dir
            .join(format!("hosted-observe-{ordinal}.{extension}"))
            .exists()
    }) {
        ordinal += 1;
    }
    ordinal
}

/// Record one answer under the watch lock: the watch record, a kept answer
/// file, and the settling observation are synced before the answer's events
/// are appended to the run's event log.
fn record(paths: &RunPaths, run: &AdapterRun, answer: Answer) -> Result<Recorded> {
    let _lock = lock(paths)?;
    let current = paths.read_meta()?;
    let state = hosted_of(&current)?.effective().state;
    if state != HostedState::Dispatched {
        return Ok(Recorded::NotDispatched(state));
    }
    let at = Utc::now();
    let mut recorded = None;
    let meta = paths.try_modify_meta(|meta| {
        let hosted = meta.hosted.as_mut().context("hosted record vanished")?;
        if hosted.state != HostedState::Dispatched {
            recorded = Some(Recorded::NotDispatched(hosted.state));
            return Ok(());
        }
        let watch = hosted.watch.get_or_insert_with(HostedWatch::default);
        match &answer {
            Answer::Unavailable { reason, detail } => {
                watch.answers += 1;
                watch.answered_at = Some(at);
                watch.unavailable += 1;
                watch.unavailable_streak += 1;
                watch.last_unavailable = Some(UnavailableAnswer {
                    reason: reason.clone(),
                    detail: detail.clone(),
                    at,
                });
                recorded = Some(Recorded::Unavailable(reason.clone()));
            }
            Answer::Observed(observed) => {
                let applied = advance(watch, observed, at);
                let mut report = None;
                if applied.kept() {
                    let ordinal = free_ordinal(paths, watch.kept + 1);
                    let retained = hosted::retain_answer(
                        paths,
                        AdapterCommand::Observe,
                        run,
                        ordinal as usize,
                    );
                    watch.kept = ordinal;
                    if let Ok(name) = &retained {
                        watch.last_kept = Some(name.clone());
                    }
                    report = Some(Report {
                        added: applied.added.clone(),
                        counts: watch.event_counts.clone(),
                        cursor: watch.cursor,
                        session_status: observed.session_status.clone(),
                        state: applied.settled.unwrap_or(HostedState::Dispatched),
                        needs_input: watch.needs_input,
                        needs_input_started: applied.needs_input_started,
                        answer: retained.as_ref().ok().cloned(),
                    });
                    if let Some(settled) = applied.settled {
                        hosted.state = settled;
                        hosted.observations.push(HostedObservation {
                            command: AdapterCommand::Observe,
                            outcome: Some("observed".to_owned()),
                            state: settled,
                            observed_at: at,
                            reason: None,
                            detail: retained
                                .as_ref()
                                .err()
                                .map(|error| format!("answer not retained: {error}")),
                            adapter_observed_at: observed.adapter_observed_at.clone(),
                            answer: retained.ok(),
                        });
                    }
                }
                recorded = Some(Recorded::Observed {
                    complete: observed.complete && !applied.superseded,
                    settled: applied.settled,
                    report,
                });
            }
        }
        Ok(())
    })?;
    hosted::sync_directory(&paths.dir)?;
    let recorded = recorded.context("the watch record was not updated")?;
    if let Recorded::Observed {
        report, settled, ..
    } = &recorded
    {
        ensure_log(paths, &meta)?;
        if let Some(report) = report {
            events::append(
                paths,
                "activity",
                json!({"type": "hosted-observation", "answer": report.answer, "cursor": report.cursor,
                    "counts": report.counts, "added": report.added,
                    "session_status": report.session_status, "needs_input": report.needs_input}),
            )?;
            if report.needs_input_started {
                events::append(
                    paths,
                    "needs-input",
                    json!({"session_status": report.session_status, "cursor": report.cursor,
                        "answer": report.answer}),
                )?;
            }
        }
        if settled.is_some() {
            sync_terminal(paths, &meta)?;
        }
    }
    Ok(recorded)
}

fn hosted_of(meta: &RunMeta) -> Result<&HostedRun> {
    meta.hosted.as_ref().context("the run is not hosted")
}

/// Give a hosted run its event log, opened by the `dispatched` event every
/// run log starts with.
fn ensure_log(paths: &RunPaths, meta: &RunMeta) -> Result<()> {
    if !paths.events.exists() {
        events::dispatch(paths, meta)?;
    }
    Ok(())
}

/// The terminal event's data for a final hosted state.
fn terminal_data(paths: &RunPaths, hosted: &HostedRun, state: HostedState) -> Value {
    let (_, status) = state.terminal().unwrap_or(("exited", 1));
    let settled = hosted
        .observations
        .last()
        .filter(|observation| observation.state == state);
    let reason = match state {
        HostedState::TurnEnded => None,
        _ => {
            let effective = hosted.effective();
            let detail = settled
                .and_then(|observation| observation.detail.clone().or(observation.reason.clone()))
                .or(effective.reason.map(str::to_owned));
            Some(match detail {
                Some(detail) => format!("{}: {}; {detail}", state.as_str(), state.meaning()),
                None => format!("{}: {}", state.as_str(), state.meaning()),
            })
        }
    };
    let watch = hosted.watch.as_ref();
    let result = crate::timeline::RunResult::read(&crate::exchange::Stores::from_env(), paths);
    json!({
        "status": status,
        "signal": null,
        "reason": reason,
        "end_timestamp": settled.map_or(hosted.reserved_at, |observation| observation.observed_at),
        "message": result.message,
        "message_unreadable": result.message_unreadable,
        "warnings": [],
        "pending_background_work": [],
        "execution": "hosted",
        "hosted_state": state.as_str(),
        "provider_session_id": hosted.session_id,
        "settled_by": settled.and_then(|observation| observation.answer.clone()),
        "session_status": watch.and_then(|watch| watch.session_status.clone()),
        "result": watch.and_then(|watch| watch.result.clone()),
        "cursor": watch.map(|watch| watch.cursor),
        "event_counts": watch.map(|watch| watch.event_counts.clone()),
    })
}

/// Append the terminal event of a final hosted run unless its log has one.
/// The event fold refuses a second terminal event, so concurrent writers
/// append at most one.
fn sync_terminal(paths: &RunPaths, meta: &RunMeta) -> Result<()> {
    let hosted = hosted_of(meta)?;
    let state = hosted.effective().state;
    let Some((kind, _)) = state.terminal() else {
        return Ok(());
    };
    if events::read(paths)?
        .iter()
        .any(|event| events::is_terminal(&event.kind))
    {
        return Ok(());
    }
    events::append(paths, kind, terminal_data(paths, hosted, state))?;
    Ok(())
}

/// Append a final run's terminal event, under the watch lock, when the
/// watcher that settled its state stopped before writing it.
fn repair_terminal(paths: &RunPaths) -> Result<()> {
    let _lock = lock(paths)?;
    let meta = paths.read_meta()?;
    ensure_log(paths, &meta)?;
    sync_terminal(paths, &meta)
}

/// Where a watching command starts on a hosted run.
pub enum Entry {
    /// The run is final; its log holds its terminal event.
    Final(HostedState),
    /// The run is dispatched and its log exists.
    Watch,
}

/// Prepare a hosted run for `command`: a final run gets its terminal event
/// and a dispatched one its event log. A run with no session to observe
/// refuses: an uncertain run names `reconcile`.
pub fn enter(paths: &RunPaths, command: &str) -> std::result::Result<Entry, Refusal> {
    let prepared = (|| -> Result<std::result::Result<Entry, String>> {
        let _lock = lock(paths)?;
        let meta = paths.read_meta()?;
        let hosted = hosted_of(&meta)?;
        let effective = hosted.effective();
        let handle = &paths.handle;
        Ok(match effective.state {
            state if state.is_final() => {
                ensure_log(paths, &meta)?;
                sync_terminal(paths, &meta)?;
                Ok(Entry::Final(state))
            }
            HostedState::Dispatched if hosted.session_id.is_some() => {
                ensure_log(paths, &meta)?;
                Ok(Entry::Watch)
            }
            HostedState::Dispatched => Err(format!(
                "{command} is refused for hosted run {handle}: it is dispatched but records no provider session to observe"
            )),
            HostedState::Uncertain if effective.in_flight => Err(format!(
                "{command} is refused for hosted run {handle}: it is uncertain while its create request is in flight, so there is no session to observe yet; once the launch answers, read `agent-delegate status {handle}`, and settle a run that stays uncertain with `agent-delegate reconcile {handle}`"
            )),
            HostedState::Uncertain => Err(format!(
                "{command} is refused for hosted run {handle}: it is uncertain, so no session is known to observe; settle it with `agent-delegate reconcile {handle}` first"
            )),
            _ => Err(format!(
                "{command} is refused for hosted run {handle}: its launch is reserving the run and no session exists yet; read `agent-delegate status {handle}` once the launch answers"
            )),
        })
    })();
    match prepared {
        Ok(Ok(entry)) => Ok(entry),
        Ok(Err(message)) => Err(Refusal::Unwatchable(message)),
        Err(error) => Err(Refusal::Error(error)),
    }
}

/// Why a watching command does not start.
pub enum Refusal {
    /// There is no session to observe; the command exits with
    /// [`UNOBSERVABLE_EXIT`].
    Unwatchable(String),
    Error(anyhow::Error),
}

/// Where one read of the session left the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Waiting,
    Final(HostedState),
    /// The watcher stops: the reason no retry cures, or the last of too many
    /// unavailable answers in a row. The run stays dispatched.
    Unobservable(String),
}

/// One watching command's reads of one hosted run.
pub struct Watcher {
    paths: RunPaths,
    options: WatchOptions,
    streak: u32,
}

impl Watcher {
    pub fn new(paths: &RunPaths, options: WatchOptions) -> Self {
        Self {
            paths: paths.clone(),
            options,
            streak: 0,
        }
    }

    /// Read the session once: call `session observe` at the recorded cursor,
    /// and again at once while answers report an incomplete read, until a
    /// complete or unavailable answer or a final state. Each kept answer is
    /// passed to `report`.
    pub fn poll(&mut self, report: &mut dyn FnMut(&Report) -> Result<()>) -> Result<Step> {
        for _ in 0..READ_CALL_LIMIT {
            let meta = self.paths.read_meta()?;
            let hosted = hosted_of(&meta)?;
            let state = hosted.effective().state;
            if state.is_final() {
                repair_terminal(&self.paths)?;
                return Ok(Step::Final(state));
            }
            if state != HostedState::Dispatched {
                bail!(
                    "hosted run {} is {}, not dispatched",
                    self.paths.handle,
                    state.as_str()
                );
            }
            let session = hosted
                .session_id
                .clone()
                .context("the dispatched run records no provider session")?;
            let after = hosted.watch.as_ref().map_or(0, |watch| watch.cursor);
            let args = vec![
                "session".to_owned(),
                "observe".to_owned(),
                "--session-id".to_owned(),
                session.clone(),
                "--after".to_owned(),
                after.to_string(),
            ];
            let cwd: PathBuf = if hosted.checkout.is_dir() {
                hosted.checkout.clone()
            } else {
                self.paths.dir.clone()
            };
            let run =
                hosted::run_adapter(&hosted.adapter, &args, &cwd, self.options.observe_timeout);
            let answer = interpret(&run, &session, after);
            match record(&self.paths, &run, answer)? {
                Recorded::NotDispatched(state) if state.is_final() => {
                    repair_terminal(&self.paths)?;
                    return Ok(Step::Final(state));
                }
                Recorded::NotDispatched(state) => bail!(
                    "hosted run {} is {}, not dispatched",
                    self.paths.handle,
                    state.as_str()
                ),
                Recorded::Unavailable(reason) => {
                    self.streak += 1;
                    if STOP_REASONS.contains(&reason.as_str()) {
                        return Ok(Step::Unobservable(reason));
                    }
                    if self.streak >= UNAVAILABLE_LIMIT {
                        return Ok(Step::Unobservable(format!(
                            "{reason}, the last of {} unavailable answers in a row",
                            self.streak
                        )));
                    }
                    return Ok(Step::Waiting);
                }
                Recorded::Observed {
                    complete,
                    settled,
                    report: kept,
                } => {
                    self.streak = 0;
                    if let Some(kept) = &kept {
                        report(kept)?;
                    }
                    if let Some(settled) = settled {
                        return Ok(Step::Final(settled));
                    }
                    if complete {
                        return Ok(Step::Waiting);
                    }
                }
            }
        }
        Ok(Step::Waiting)
    }

    pub fn poll_interval(&self) -> Duration {
        self.options.poll
    }
}

/// How watching a run until it ends stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEnd {
    Final(HostedState),
    Unobservable(String),
    /// The caller's deadline passed first; the run stays dispatched.
    TimedOut,
}

/// Read the session every poll interval until a final state, an
/// unobservable stop or `deadline`. A read in progress at the deadline
/// finishes; none starts after it.
pub fn watch(
    paths: &RunPaths,
    options: WatchOptions,
    deadline: Option<Instant>,
    report: &mut dyn FnMut(&Report) -> Result<()>,
) -> Result<WatchEnd> {
    let mut watcher = Watcher::new(paths, options);
    loop {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            let state = hosted_of(&paths.read_meta()?)?.effective().state;
            if state.is_final() {
                repair_terminal(paths)?;
                return Ok(WatchEnd::Final(state));
            }
            return Ok(WatchEnd::TimedOut);
        }
        match watcher.poll(report)? {
            Step::Final(state) => return Ok(WatchEnd::Final(state)),
            Step::Unobservable(reason) => return Ok(WatchEnd::Unobservable(reason)),
            Step::Waiting => {}
        }
        let next = Instant::now() + options.poll;
        let wake = deadline.map_or(next, |deadline| deadline.min(next));
        std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    }
}

/// The terminal event of a final hosted run, from its event log.
pub fn terminal_event(paths: &RunPaths) -> Result<Option<events::RunEvent>> {
    Ok(events::read(paths)?
        .into_iter()
        .find(|event| events::is_terminal(&event.kind)))
}

/// The one-line text of a kept answer.
pub fn describe_report(report: &Report) -> String {
    let added: u64 = report.added.values().sum();
    let kinds = report
        .added
        .iter()
        .map(|(kind, count)| format!("{kind} {count}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut text = format!(
        "observed through seq {} · {added} new event{}{} · session {}",
        report.cursor,
        if added == 1 { "" } else { "s" },
        if kinds.is_empty() {
            String::new()
        } else {
            format!(" ({kinds})")
        },
        report.session_status
    );
    if report.needs_input {
        text.push_str(" · needs input");
    }
    if report.state != HostedState::Dispatched {
        text.push_str(&format!(" · hosted {}", report.state.as_str()));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    fn answered(stdout: &str, code: i32) -> AdapterRun {
        AdapterRun {
            status: Some(std::process::ExitStatus::from_raw(code << 8)),
            stdout: stdout.as_bytes().to_vec(),
            ..AdapterRun::default()
        }
    }

    fn document(session: &str, status: &str, events: Value, cursor: u64, complete: bool) -> String {
        json!({"schema": PROVIDER_SCHEMA, "command": OBSERVE_COMMAND, "outcome": "observed",
            "session_id": session, "session": {"session_status": status, "last_event_at": null, "usage": null},
            "events": events, "latest": {}, "cursor": cursor, "complete": complete})
        .to_string()
    }

    fn observed(stdout: &str, after: u64) -> Observed {
        match interpret(&answered(stdout, 0), "session_fixture", after) {
            Answer::Observed(observed) => observed,
            other => panic!("not observed: {other:?}"),
        }
    }

    /// Claim: a document about another session, one whose cursor is below
    /// `--after`, one whose events do not increase above it, and one with a
    /// contradicting exit status are unavailable with a reason. Rejects
    /// recording any of them as an observation.
    #[test]
    fn unusable_documents_are_unavailable_with_a_reason() {
        let reason = |stdout: &str, code: i32, after: u64| match interpret(
            &answered(stdout, code),
            "session_fixture",
            after,
        ) {
            Answer::Unavailable { reason, .. } => reason,
            Answer::Observed(_) => "observed".to_owned(),
        };
        let one = json!([{"seq": 3, "kind": "input"}]);
        assert_eq!(
            reason(&document("cse_fixture", "idle", one.clone(), 3, true), 0, 2),
            "observed",
            "the cse_ form names the session_ ID's session"
        );
        assert_eq!(
            reason(&document("cse_other", "idle", one.clone(), 3, true), 0, 2),
            "session-mismatch"
        );
        assert_eq!(
            reason(&document("cse_fixture", "idle", json!([]), 1, true), 0, 2),
            "stale-cursor"
        );
        assert_eq!(
            reason(&document("cse_fixture", "idle", one.clone(), 3, true), 0, 3),
            "contract-violation"
        );
        assert_eq!(
            reason(&document("cse_fixture", "idle", one, 3, true), 1, 2),
            "contract-violation"
        );
        assert_eq!(
            reason(
                &document("cse_fixture", "running", json!([]), 2, false),
                0,
                2
            ),
            "contract-violation",
            "an incomplete read must advance"
        );
        let quota = json!({"schema": PROVIDER_SCHEMA, "command": OBSERVE_COMMAND,
            "outcome": "unavailable", "reason": "quota"})
        .to_string();
        assert_eq!(reason(&quota, 1, 0), "quota");
    }

    /// Claim: a final state needs a complete read, the session idle, and a
    /// result newer than every input; a later input keeps the run waiting,
    /// and events at or below the cursor are counted once. Rejects deciding
    /// on an incomplete read or on a result an input superseded.
    #[test]
    fn a_turn_ends_only_on_a_complete_idle_read_after_the_newest_input() {
        let mut watch = HostedWatch::default();
        let at = Utc::now();
        let events = json!([{"seq": 1, "kind": "input"}, {"seq": 2, "kind": "output"},
            {"seq": 3, "kind": "result", "result": {"is_error": false, "subtype": "success"}}]);
        let incomplete = observed(
            &document("cse_fixture", "idle", events.clone(), 3, false),
            0,
        );
        assert_eq!(advance(&mut watch, &incomplete, at).settled, None);
        let again = observed(&document("cse_fixture", "idle", json!([]), 3, true), 3);
        let applied = advance(&mut watch, &again, at);
        assert_eq!(applied.settled, Some(HostedState::TurnEnded));
        assert!(applied.added.is_empty());
        assert_eq!(watch.event_counts.values().sum::<u64>(), 3);

        let mut later = HostedWatch::default();
        let follow_up = json!([{"seq": 1, "kind": "input"},
            {"seq": 2, "kind": "result", "result": {"is_error": false}}, {"seq": 3, "kind": "input"}]);
        let waiting = observed(&document("cse_fixture", "idle", follow_up, 3, true), 0);
        assert_eq!(advance(&mut later, &waiting, at).settled, None);
        let error = json!([{"seq": 4, "kind": "result", "result": {"is_error": true}}]);
        let failed = observed(&document("cse_fixture", "idle", error, 4, true), 3);
        assert_eq!(
            advance(&mut later, &failed, at).settled,
            Some(HostedState::TurnFailed)
        );

        let stale = observed(&document("cse_fixture", "idle", events, 3, true), 0);
        let mut ahead = HostedWatch {
            cursor: 5,
            ..HostedWatch::default()
        };
        let applied = advance(&mut ahead, &stale, at);
        assert!(applied.superseded && applied.settled.is_none() && !applied.kept());
        assert!(ahead.event_counts.is_empty());
    }
}
