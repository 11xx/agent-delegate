//! Delivery stage records and the lead provider requests they cost.
//!
//! A `notified` event records one stage of a run's result on its way to a
//! caller session. A stage is evidence about a transport or a context
//! boundary, never that a model read or understood the result. The report
//! reads those records beside the caller's own recording and counts the
//! provider requests of the turns that delivery opened.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::events::{self, RunEvent};
use crate::{RunPaths, RunStore};

pub const NOTIFIED: &str = "notified";
pub const REPORT_SCHEMA: &str = "agent-delegate-delivery/1";
/// The consumer whose obligation the Codex wake and `hook codex` carry.
pub const CODEX_HOOK_CONSUMER: &str = "codex-hook";
const DETAIL_LIMIT: usize = 200;
/// How much of a caller's recording the report reads, from its end.
pub const RECORDING_WINDOW: u64 = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Stage {
    /// The adapter decided to deliver the result to the caller.
    Released,
    /// The transport took the wake; nothing about the model follows.
    TransportAccepted,
    /// The result was placed in the caller's context.
    ContextEmitted,
    /// A wake was withheld, or could not be sent; the detail says why.
    Suppressed,
    /// A command printed the result for the consumer and acknowledged it.
    Collected,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Released => "released",
            Self::TransportAccepted => "transport-accepted",
            Self::ContextEmitted => "context-emitted",
            Self::Suppressed => "suppressed",
            Self::Collected => "collected",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Adapter {
    CodexWatch,
    CodexHook,
    ClaudePlugin,
    PiExtension,
    /// wait, wait-any, follow and events --pending --ack.
    Wait,
    /// The ACP front, showing a run in the T3 thread that dispatched it.
    Acp,
}

impl Adapter {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodexWatch => "codex-watch",
            Self::CodexHook => "codex-hook",
            Self::ClaudePlugin => "claude-plugin",
            Self::PiExtension => "pi-extension",
            Self::Wait => "wait",
            Self::Acp => "acp",
        }
    }
}

/// The session a stage concerns, which need not be the run's dispatcher.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Target {
    pub harness: String,
    pub session: String,
}

/// One stage of a run's result for one consumer, observed at `at`.
#[derive(Clone, Debug)]
pub struct StageRecord {
    pub consumer: String,
    pub stage: Stage,
    pub adapter: Adapter,
    pub caller: Option<Target>,
    pub detail: Option<String>,
    pub at: DateTime<Utc>,
}

impl StageRecord {
    /// A stage observed now.
    pub fn new(
        consumer: &str,
        stage: Stage,
        adapter: Adapter,
        caller: Option<Target>,
        detail: Option<&str>,
    ) -> Self {
        Self {
            consumer: consumer.to_owned(),
            stage,
            adapter,
            caller,
            detail: detail.map(str::to_owned),
            at: Utc::now(),
        }
    }

    fn data(&self) -> Value {
        json!({
            "consumer": self.consumer,
            "stage": self.stage,
            "adapter": self.adapter,
            "caller": self.caller,
            "detail": self.detail.as_deref().map(bounded),
            "at": self.at,
        })
    }
}

fn bounded(detail: &str) -> String {
    detail.chars().take(DETAIL_LIMIT).collect()
}

/// Record a stage on a run that has an event log.
pub fn record(paths: &RunPaths, stage: &StageRecord) -> Result<RunEvent> {
    if !paths.events.exists() {
        bail!("run {} has no event log", paths.handle);
    }
    match events::append(paths, NOTIFIED, stage.data())? {
        Some(event) => Ok(event),
        None => bail!("run {} recorded no notified event", paths.handle),
    }
}

/// The hidden command a detached stage writer runs.
pub const STAGE_WRITER_COMMAND: &str = "__record-stages";

/// Test seam: a whole number of milliseconds here delays every stage append
/// before it starts, so a test can show that no delivery waits on one.
const STAGE_DELAY_OVERRIDE: &str = "AGENT_DELEGATE_STAGE_DELAY_MS";

/// Test seam: a whole number of milliseconds here makes the writer hold the
/// run's locks that long after each stage's fsync, as a slow disk would, so
/// a test can show that no hook waits on a stage append in progress.
const STAGE_SYNC_DELAY_OVERRIDE: &str = "AGENT_DELEGATE_STAGE_SYNC_DELAY_MS";

/// Hand `stages` to a detached writer that appends them to the run in order.
///
/// An adapter calls this once its delivery is done, and the call returns as
/// soon as the writer starts: no delivery waits on the event log's lock or
/// its fsync. The writer holds no stdio, so a caller that waits for this
/// process's output, as Codex does for `hook codex`, never waits for it, and
/// it outlives this process, though not its cgroup: stopping the caller's
/// unit can end it before it appends the stages. Each stage keeps the time it was observed as
/// `at`; the event's own `ts` is when the writer appended it.
pub fn defer(paths: &RunPaths, stages: &[StageRecord]) {
    if stages.is_empty() || !paths.events.exists() {
        return;
    }
    let stages = Value::Array(stages.iter().map(StageRecord::data).collect());
    events::best_effort(paths, || {
        let mut command = std::process::Command::new(crate::process::own_image());
        command
            .arg(STAGE_WRITER_COMMAND)
            .arg("--run-dir")
            .arg(&paths.dir)
            .arg("--stages")
            .arg(stages.to_string())
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        crate::process::install_new_session(&mut command, false)?;
        command.spawn()?;
        Ok(())
    });
}

/// Append stage data a detached writer was handed, in order, each best
/// effort.
pub fn write_deferred(run_dir: &Path, stages: &str) -> Result<()> {
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("stage writer directory has no handle")?;
    crate::store::validate_handle(handle)?;
    let paths = RunPaths::from_dir(handle.to_owned(), run_dir.to_owned());
    let stages: Vec<Value> = serde_json::from_str(stages).context("parse deferred stages")?;
    if let Some(delay) = std::env::var(STAGE_DELAY_OVERRIDE)
        .ok()
        .and_then(|millis| millis.parse().ok())
    {
        std::thread::sleep(std::time::Duration::from_millis(delay));
    }
    if let Some(stall) = std::env::var(STAGE_SYNC_DELAY_OVERRIDE)
        .ok()
        .and_then(|millis| millis.parse().ok())
    {
        events::stall_after_each_sync(std::time::Duration::from_millis(stall));
    }
    for data in stages {
        events::emit_best_effort(&paths, NOTIFIED, data);
    }
    Ok(())
}

/// Record that `command` took the run's result for `consumer`, attributed to
/// the session the command runs in when its environment names exactly one.
fn collected(paths: &RunPaths, consumer: &str, command: &str) {
    let caller = events::capture_caller(None, None).0.map(|caller| Target {
        harness: caller.harness,
        session: caller.session,
    });
    defer(
        paths,
        &[StageRecord::new(
            consumer,
            Stage::Collected,
            Adapter::Wait,
            caller,
            Some(command),
        )],
    );
}

/// [`events::acknowledge`], recording `collected` when this call claimed the
/// result.
pub fn take(paths: &RunPaths, consumer: &str, command: &str) -> Result<Option<RunEvent>> {
    let taken = events::acknowledge(paths, consumer)?;
    if taken.is_some() {
        collected(paths, consumer, command);
    }
    Ok(taken)
}

/// [`events::acknowledge_best_effort`], recording `collected` when this call
/// claimed the result.
pub fn take_best_effort(paths: &RunPaths, consumer: &str, command: &str) {
    if events::acknowledge_best_effort(paths, consumer) {
        collected(paths, consumer, command);
    }
}

/// A recorded stage as the report reads it back. `ts` is when the adapter
/// observed it, which is the event's own time for a stage recorded without
/// one.
#[derive(Clone, Debug, Serialize)]
pub struct StageEntry {
    #[serde(skip)]
    pub run: String,
    pub ts: DateTime<Utc>,
    pub stage: Stage,
    pub adapter: Adapter,
    pub consumer: String,
    pub detail: Option<String>,
    #[serde(skip)]
    pub caller: Option<Target>,
}

fn stage_entry(event: &RunEvent) -> Option<StageEntry> {
    if event.kind != NOTIFIED {
        return None;
    }
    let data = &event.data;
    Some(StageEntry {
        run: event.handle.clone(),
        ts: data
            .get("at")
            .and_then(|at| serde_json::from_value(at.clone()).ok())
            .unwrap_or(event.ts),
        stage: serde_json::from_value(data.get("stage")?.clone()).ok()?,
        adapter: serde_json::from_value(data.get("adapter")?.clone()).ok()?,
        consumer: data.get("consumer")?.as_str()?.to_owned(),
        detail: data
            .get("detail")
            .and_then(Value::as_str)
            .map(str::to_owned),
        caller: data
            .get("caller")
            .and_then(|caller| serde_json::from_value(caller.clone()).ok()),
    })
}

/// One turn of a Codex caller's recording.
#[derive(Clone, Debug)]
struct Turn {
    id: String,
    trigger: Option<String>,
    started: DateTime<Utc>,
    /// The turn's requests on the recording's [`RequestBasis`].
    requests: usize,
    /// Distinct responses among its `token_usage_record`s.
    responses: usize,
    /// Its `token_count` events that moved the cumulative total.
    advances: usize,
    /// It records a user message, and none is the agent-delegate wake.
    foreign: bool,
}

/// What a recording's provider requests are counted from.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RequestBasis {
    /// One request per distinct response id among `token_usage_record`s,
    /// compaction requests included; `token_count` events only mirror them.
    UsageRecords,
    /// A recording without usage records: one request per `token_count`
    /// that moved the cumulative total. A compaction, which never moves it,
    /// goes uncounted.
    TokenCountAdvances,
}

/// The turns read from a thread's recordings. `window_start` is the first
/// record's time when earlier history of the thread was left unread.
#[derive(Debug)]
struct Recording {
    turns: Vec<Turn>,
    window_start: Option<DateTime<Utc>>,
    basis: RequestBasis,
}

/// Read a thread's rollouts, oldest first, into turns: the newest from its
/// end, then each earlier one while `budget` bytes in all remain. A thread
/// resumed into a newer rollout keeps its earlier turns in the older ones.
/// History left unread, by the budget, an unreadable earlier rollout, or an
/// incomplete search for them, sets the window start.
fn read_codex_recording(
    occurrences: &[PathBuf],
    complete: bool,
    budget: u64,
) -> std::io::Result<Recording> {
    let mut segments = Vec::new();
    let mut remaining = budget;
    let mut truncated = !complete;
    for (index, path) in occurrences.iter().rev().enumerate() {
        if remaining == 0 {
            truncated = true;
            break;
        }
        let opened = File::open(path).and_then(|file| Ok((file.metadata()?.len(), file)));
        let (length, file) = match opened {
            Ok(opened) => opened,
            Err(error) if index == 0 => return Err(error),
            Err(_) => {
                truncated = true;
                break;
            }
        };
        let offset = length.saturating_sub(remaining);
        remaining -= length - offset;
        truncated |= offset > 0;
        segments.push((file, offset));
    }
    let mut reader = RolloutReader::default();
    for (index, (file, offset)) in segments.into_iter().rev().enumerate() {
        reader.read(file, offset, index == 0 && truncated)?;
    }
    Ok(reader.finish())
}

/// Turns and request evidence accumulated across a thread's rollouts.
/// Turns and responses repeated in a later rollout are read once.
#[derive(Default)]
struct RolloutReader {
    turns: Vec<Turn>,
    window_start: Option<DateTime<Utc>>,
    turn_ids: HashSet<String>,
    responses: HashSet<String>,
    usage_records: bool,
    total: Option<Value>,
}

impl RolloutReader {
    /// Read one rollout from `offset`; `boundary` marks its first record as
    /// the start of the window.
    fn read(&mut self, mut file: File, offset: u64, boundary: bool) -> std::io::Result<()> {
        file.seek(SeekFrom::Start(offset))?;
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        if offset > 0 {
            reader.read_until(b'\n', &mut line)?;
        }
        let mut first = boundary;
        let mut open = false;
        let mut wake_seen = false;
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                return Ok(());
            }
            let Ok(record) = serde_json::from_slice::<Value>(&line) else {
                continue;
            };
            let Some(ts) = record
                .get("timestamp")
                .and_then(Value::as_str)
                .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
                .map(|ts| ts.with_timezone(&Utc))
            else {
                continue;
            };
            if std::mem::take(&mut first) {
                self.window_start = Some(ts);
            }
            let payload = &record["payload"];
            match (record["type"].as_str(), payload["type"].as_str()) {
                (Some("event_msg"), Some("task_started" | "turn_started")) => {
                    let id = payload["turn_id"].as_str().unwrap_or_default().to_owned();
                    wake_seen = false;
                    open = id.is_empty() || self.turn_ids.insert(id.clone());
                    if open {
                        self.turns.push(Turn {
                            id,
                            trigger: payload
                                .pointer("/turn_attribution/turn_trigger")
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                            started: ts,
                            requests: 0,
                            responses: 0,
                            advances: 0,
                            foreign: false,
                        });
                    }
                }
                (Some("event_msg"), Some("task_complete" | "turn_complete" | "turn_aborted")) => {
                    open = false
                }
                (Some("event_msg"), Some("token_count")) => {
                    let Some(cumulative) = payload
                        .pointer("/info/total_token_usage")
                        .filter(|usage| !usage.is_null())
                    else {
                        continue;
                    };
                    if self.total.as_ref() == Some(cumulative) {
                        continue;
                    }
                    self.total = Some(cumulative.clone());
                    if let Some(turn) = self.turns.last_mut().filter(|_| open) {
                        turn.advances += 1;
                    }
                }
                (Some("token_usage_record"), _) if payload["usage"].is_object() => {
                    self.usage_records = true;
                    if let Some(response) =
                        payload["response_id"].as_str().filter(|id| !id.is_empty())
                    {
                        if !self.responses.insert(response.to_owned()) {
                            continue;
                        }
                    }
                    let named = payload["turn_id"].as_str().and_then(|id| {
                        self.turns
                            .iter()
                            .rposition(|turn| !id.is_empty() && turn.id == id)
                    });
                    let index =
                        named.or_else(|| open.then(|| self.turns.len().checked_sub(1)).flatten());
                    if let Some(turn) = index.and_then(|index| self.turns.get_mut(index)) {
                        turn.responses += 1;
                    }
                }
                (Some("response_item"), Some("message")) if payload["role"] == "user" => {
                    let wake = payload["content"].as_array().is_some_and(|blocks| {
                        blocks.iter().any(|block| {
                            block["text"]
                                .as_str()
                                .is_some_and(|text| text.starts_with(crate::watch::WAKE_PREFIX))
                        })
                    });
                    wake_seen |= wake;
                    if let Some(turn) = self.turns.last_mut().filter(|_| open) {
                        turn.foreign = !wake_seen;
                    }
                }
                _ => {}
            }
        }
    }

    fn finish(mut self) -> Recording {
        let basis = if self.usage_records {
            RequestBasis::UsageRecords
        } else {
            RequestBasis::TokenCountAdvances
        };
        for turn in &mut self.turns {
            turn.requests = match basis {
                RequestBasis::UsageRecords => turn.responses,
                RequestBasis::TokenCountAdvances => turn.advances,
            };
        }
        Recording {
            turns: self.turns,
            window_start: self.window_start,
            basis,
        }
    }
}

/// Why a caller's or a run's requests are not counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Unattributed {
    /// The stages name no caller session.
    CallerUnknown,
    /// No recording of the caller session was found.
    RecordingMissing,
    /// The caller's recording could not be located or read.
    RecordingUnreadable,
    /// No stage records which turn of the caller a delivery opened.
    TurnCorrelationUnrecorded,
    /// The report reads no recording of this harness.
    HarnessUnsupported,
    /// The wake was released before the read window of the caller's
    /// recordings begins, so its turn may lie in history left unread.
    OutsideRecordingWindow,
    /// No turn of the recording was opened by this wake.
    WakeTurnNotFound,
    /// The wake's queue submission overlapped another run's, and no
    /// recorded identity says which of their turns is whose.
    Ambiguous,
}

impl Unattributed {
    fn as_str(self) -> &'static str {
        match self {
            Self::CallerUnknown => "caller-unknown",
            Self::RecordingMissing => "recording-missing",
            Self::RecordingUnreadable => "recording-unreadable",
            Self::TurnCorrelationUnrecorded => "turn-correlation-unrecorded",
            Self::HarnessUnsupported => "harness-unsupported",
            Self::OutsideRecordingWindow => "outside-recording-window",
            Self::WakeTurnNotFound => "wake-turn-not-found",
            Self::Ambiguous => "ambiguous",
        }
    }
}

/// What the caller's context held when a wake turn ran.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum WakeOutcome {
    /// `hook codex` emitted a result as context in the turn.
    ContextEmitted,
    /// `hook codex` blocked the wake as stale.
    Suppressed,
    /// The turn carried no delivery stage: nothing new reached the caller.
    Nothing,
}

impl WakeOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::ContextEmitted => "context-emitted",
            Self::Suppressed => "suppressed",
            Self::Nothing => "nothing",
        }
    }
}

/// A turn of the caller that a run's wake opened: `run`'s, or, when it is
/// `None`, one of the overlapping `ambiguous_among`.
#[derive(Clone, Debug, Serialize)]
pub struct WakeTurn {
    pub turn: String,
    pub started: DateTime<Utc>,
    pub run: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ambiguous_among: Vec<String>,
    pub requests: usize,
    pub outcome: WakeOutcome,
}

#[derive(Clone, Debug, Serialize)]
pub struct RunDelivery {
    pub run: String,
    pub stages: Vec<StageEntry>,
    /// Requests of the turns this run's wakes opened.
    pub requests: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_reason: Option<Unattributed>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CallerDelivery {
    pub caller: Option<Target>,
    pub attribution: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<Unattributed>,
    /// Lead provider requests in turns that delegated delivery opened.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests: Option<usize>,
    /// What `requests` was counted from.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_basis: Option<RequestBasis>,
    /// The subset of `requests` in turns no result reached as context.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub carrying_nothing_new: Option<usize>,
    pub wakes: Vec<WakeTurn>,
    pub runs: Vec<RunDelivery>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Report {
    pub schema: &'static str,
    pub callers: Vec<CallerDelivery>,
    /// Runs whose event log could not be read.
    pub unreadable: Vec<String>,
}

/// A Codex thread's rollouts, oldest first, if the native store holds one:
/// the occurrence the store resolves for the thread, which is its newest,
/// and every earlier one found beside it. The flag says whether the search
/// for earlier ones read every directory.
fn codex_occurrences(thread: &str) -> std::result::Result<Option<(Vec<PathBuf>, bool)>, ()> {
    use agent_tapes_discovery::{Discovery, Harness};
    for store in Discovery::from_env().stores() {
        if store.harness() != Harness::Codex {
            continue;
        }
        let located = match store.locate_exact(thread) {
            Ok(session) => session.and_then(|session| session.locator().map(Path::to_path_buf)),
            Err(_) => return Err(()),
        };
        let Some(located) = located else {
            continue;
        };
        let mut occurrences = Vec::new();
        let complete = store
            .root()
            .is_none_or(|root| rollouts_of(root, thread, &mut occurrences));
        let modified = |path: &PathBuf| {
            std::fs::metadata(path)
                .and_then(|metadata| metadata.modified())
                .ok()
        };
        let newest = modified(&located);
        occurrences.retain(|path| *path != located && modified(path) <= newest);
        occurrences.sort_by_cached_key(|path| (modified(path), path.clone()));
        occurrences.push(located);
        return Ok(Some((occurrences, complete)));
    }
    Ok(None)
}

/// Collect the rollouts of `thread` below `directory`, plain or resumed
/// (`rollout-STAMP-THREAD[_ROLLOUT].jsonl`), returning whether every one of
/// them can be read: a directory that cannot be listed, or a rollout Codex
/// compressed to `.jsonl.zst`, holds history this read leaves out.
fn rollouts_of(directory: &Path, thread: &str, found: &mut Vec<PathBuf>) -> bool {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return false;
    };
    let of_thread = |name: &str| {
        name.strip_prefix("rollout-")
            .and_then(|rest| rest.split('_').next())
            .and_then(|stem| stem.strip_suffix(thread))
            .is_some_and(|stamp| stamp.ends_with('-'))
    };
    let mut complete = true;
    for entry in entries {
        let Ok(entry) = entry else {
            complete = false;
            continue;
        };
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => complete &= rollouts_of(&path, thread, found),
            Ok(kind) if kind.is_file() => {
                let name = entry.file_name();
                let name = name.to_str().unwrap_or_default();
                if name.strip_suffix(".jsonl").is_some_and(of_thread) {
                    found.push(path);
                } else if name.strip_suffix(".jsonl.zst").is_some_and(of_thread) {
                    complete = false;
                }
            }
            Ok(_) => {}
            Err(_) => complete = false,
        }
    }
    complete
}

/// Read every run's stages, grouped by the caller each concerns. With a
/// session, only stages concerning it. With `since`, only stages recorded
/// from then on and the wake turns of submissions accepted from then on are
/// shown, while turns are matched to submissions over every recorded stage,
/// so a cutoff never changes who owns a turn. Reading never repairs,
/// backfills or acknowledges a run. An event log whose presence cannot be
/// established is reported as unreadable.
pub fn report(
    store: &RunStore,
    caller_session: Option<&str>,
    since: Option<DateTime<Utc>>,
) -> Result<Report> {
    let mut unreadable = Vec::new();
    let mut grouped: BTreeMap<Option<Target>, BTreeMap<String, Vec<StageEntry>>> = BTreeMap::new();
    for paths in store.list_paths()? {
        match paths.events.try_exists() {
            Ok(true) => {}
            Ok(false) => continue,
            Err(_) => {
                unreadable.push(paths.handle);
                continue;
            }
        }
        let events = match events::read_recorded(&paths) {
            Ok(events) => events,
            Err(_) => {
                unreadable.push(paths.handle);
                continue;
            }
        };
        for entry in events.iter().filter_map(stage_entry) {
            if caller_session.is_some_and(|session| {
                entry
                    .caller
                    .as_ref()
                    .is_none_or(|caller| caller.session != session)
            }) {
                continue;
            }
            grouped
                .entry(entry.caller.clone())
                .or_default()
                .entry(entry.run.clone())
                .or_default()
                .push(entry);
        }
    }
    let callers = grouped
        .into_iter()
        .filter(|(_, runs)| runs.values().flatten().any(|entry| shown(since, entry.ts)))
        .map(|(caller, runs)| attribute(caller, runs, since))
        .collect();
    Ok(Report {
        schema: REPORT_SCHEMA,
        callers,
        unreadable,
    })
}

/// Whether a time falls within the report's cutoff.
fn shown(since: Option<DateTime<Utc>>, at: DateTime<Utc>) -> bool {
    since.is_none_or(|since| at >= since)
}

/// The runs and stages within the report's cutoff, each run with the
/// reason its requests are not attributed, if any.
fn shown_runs(
    runs: BTreeMap<String, Vec<StageEntry>>,
    since: Option<DateTime<Utc>>,
    reason: impl Fn(&str) -> Option<Unattributed>,
    requests: impl Fn(&str) -> usize,
) -> Vec<RunDelivery> {
    runs.into_iter()
        .filter_map(|(run, mut stages)| {
            stages.retain(|entry| shown(since, entry.ts));
            if stages.is_empty() {
                return None;
            }
            let requests_reason = reason(&run);
            Some(RunDelivery {
                requests: requests_reason.is_none().then(|| requests(&run)),
                requests_reason,
                run,
                stages,
            })
        })
        .collect()
}

fn not_attributed(
    caller: Option<Target>,
    runs: BTreeMap<String, Vec<StageEntry>>,
    since: Option<DateTime<Utc>>,
    reason: Unattributed,
) -> CallerDelivery {
    CallerDelivery {
        caller,
        attribution: "not-attributed",
        reason: Some(reason),
        requests: None,
        request_basis: None,
        carrying_nothing_new: None,
        wakes: Vec::new(),
        runs: shown_runs(runs, since, |_| Some(reason), |_| 0),
    }
}

fn attribute(
    caller: Option<Target>,
    runs: BTreeMap<String, Vec<StageEntry>>,
    since: Option<DateTime<Utc>>,
) -> CallerDelivery {
    let unattributed = |reason| not_attributed(caller.clone(), runs.clone(), since, reason);
    let Some(target) = caller.clone() else {
        return unattributed(Unattributed::CallerUnknown);
    };
    match target.harness.as_str() {
        "codex" => {}
        "claude" => return unattributed(Unattributed::TurnCorrelationUnrecorded),
        _ => return unattributed(Unattributed::HarnessUnsupported),
    }
    let recording = match codex_occurrences(&target.session) {
        Ok(Some((occurrences, complete))) => {
            match read_codex_recording(&occurrences, complete, RECORDING_WINDOW) {
                Ok(recording) => recording,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return unattributed(Unattributed::RecordingMissing)
                }
                Err(_) => return unattributed(Unattributed::RecordingUnreadable),
            }
        }
        Ok(None) => return unattributed(Unattributed::RecordingMissing),
        Err(()) => return unattributed(Unattributed::RecordingUnreadable),
    };
    attribute_codex(target, runs, &recording, since)
}

/// One `transport-accepted` Codex queue of a run: its submission ran from
/// the watcher's `released` to its `transport-accepted`.
struct Wake {
    released: DateTime<Utc>,
    accepted: DateTime<Utc>,
    run: String,
}

/// The wakes of `runs`, in release order, grouped where their submissions
/// overlap.
fn submission_groups(runs: &BTreeMap<String, Vec<StageEntry>>) -> Vec<Vec<Wake>> {
    let mut wakes = Vec::new();
    for (run, stages) in runs {
        let watch: Vec<_> = stages
            .iter()
            .filter(|entry| entry.adapter == Adapter::CodexWatch)
            .collect();
        for accepted in watch
            .iter()
            .filter(|entry| entry.stage == Stage::TransportAccepted)
        {
            let released = watch
                .iter()
                .filter(|entry| entry.stage == Stage::Released && entry.ts <= accepted.ts)
                .map(|entry| entry.ts)
                .max()
                .unwrap_or(accepted.ts);
            wakes.push(Wake {
                released,
                accepted: accepted.ts,
                run: run.clone(),
            });
        }
    }
    wakes.sort_by(|a, b| (a.released, a.accepted, &a.run).cmp(&(b.released, b.accepted, &b.run)));
    let mut groups: Vec<(DateTime<Utc>, Vec<Wake>)> = Vec::new();
    for wake in wakes {
        match groups.last_mut() {
            Some((until, group)) if wake.released <= *until => {
                *until = (*until).max(wake.accepted);
                group.push(wake);
            }
            _ => groups.push((wake.accepted, vec![wake])),
        }
    }
    groups.into_iter().map(|(_, group)| group).collect()
}

/// Wakes claim queue-triggered turns that are not another sender's queued
/// message, in release order: each group of overlapping submissions claims,
/// for its wakes inside the read window, that many of the first unclaimed
/// such turns started after its first release. A group of one run's wakes
/// owns its turns; a group of several runs' wakes has its turns counted for
/// the caller and owned by none, since a later release may queue first and
/// no recorded identity ties a turn to its wake. A wake released before the
/// window may own a turn left unread. A wake turn's outcome is the
/// `hook codex` stage recorded between its start and the next turn's. Every
/// recorded stage takes part in matching; a turn is shown when a wake of the
/// group that claimed it was accepted within `since`.
fn attribute_codex(
    target: Target,
    runs: BTreeMap<String, Vec<StageEntry>>,
    recording: &Recording,
    since: Option<DateTime<Utc>>,
) -> CallerDelivery {
    let hook: Vec<&StageEntry> = runs
        .values()
        .flatten()
        .filter(|entry| entry.adapter == Adapter::CodexHook)
        .collect();
    let mut claimed = vec![false; recording.turns.len()];
    let mut wake_turns = Vec::new();
    let mut reasons: BTreeMap<String, Unattributed> = BTreeMap::new();
    for group in submission_groups(&runs) {
        let members: BTreeSet<&str> = group.iter().map(|wake| wake.run.as_str()).collect();
        let group_shown = group.iter().any(|wake| shown(since, wake.accepted));
        let mut reason = |run: &str, why| {
            if group_shown {
                reasons.insert(run.to_owned(), why);
            }
        };
        let (inside, outside): (Vec<&Wake>, Vec<&Wake>) = group.iter().partition(|wake| {
            recording
                .window_start
                .is_none_or(|window| wake.released >= window)
        });
        for wake in outside {
            reason(&wake.run, Unattributed::OutsideRecordingWindow);
        }
        let Some(first) = inside.first() else {
            continue;
        };
        let found: Vec<usize> = recording
            .turns
            .iter()
            .enumerate()
            .filter(|(index, turn)| {
                !claimed[*index]
                    && turn.trigger.as_deref() == Some("queue")
                    && !turn.foreign
                    && turn.started >= first.released
            })
            .map(|(index, _)| index)
            .take(inside.len())
            .collect();
        let owner = (members.len() == 1).then(|| first.run.clone());
        for wake in &inside {
            if owner.is_none() {
                reason(&wake.run, Unattributed::Ambiguous);
            } else if found.len() < inside.len() {
                reason(&wake.run, Unattributed::WakeTurnNotFound);
            }
        }
        for index in found {
            claimed[index] = true;
            if !group_shown {
                continue;
            }
            let turn = &recording.turns[index];
            let end = recording.turns.get(index + 1).map(|next| next.started);
            let within = |entry: &&&StageEntry| {
                entry.ts >= turn.started && end.is_none_or(|end| entry.ts < end)
            };
            let outcome = if hook
                .iter()
                .filter(within)
                .any(|entry| entry.stage == Stage::ContextEmitted)
            {
                WakeOutcome::ContextEmitted
            } else if hook
                .iter()
                .filter(within)
                .any(|entry| entry.stage == Stage::Suppressed)
            {
                WakeOutcome::Suppressed
            } else {
                WakeOutcome::Nothing
            };
            wake_turns.push(WakeTurn {
                turn: turn.id.clone(),
                started: turn.started,
                run: owner.clone(),
                ambiguous_among: if owner.is_some() {
                    Vec::new()
                } else {
                    members.iter().map(|run| (*run).to_owned()).collect()
                },
                requests: turn.requests,
                outcome,
            });
        }
    }
    wake_turns.sort_by_key(|wake| wake.started);
    let requests = wake_turns.iter().map(|wake| wake.requests).sum();
    let carrying_nothing_new = wake_turns
        .iter()
        .filter(|wake| wake.outcome != WakeOutcome::ContextEmitted)
        .map(|wake| wake.requests)
        .sum();
    let runs = shown_runs(
        runs,
        since,
        |run| reasons.get(run).copied(),
        |run| {
            wake_turns
                .iter()
                .filter(|wake| wake.run.as_deref() == Some(run))
                .map(|wake| wake.requests)
                .sum()
        },
    );
    CallerDelivery {
        caller: Some(target),
        attribution: "attributed",
        reason: None,
        requests: Some(requests),
        request_basis: Some(recording.basis),
        carrying_nothing_new: Some(carrying_nothing_new),
        wakes: wake_turns,
        runs,
    }
}

/// The report as text: a block per caller, its wake turns, then each run's
/// stages in order.
pub fn render_report(report: &Report) -> String {
    let mut text = String::new();
    for caller in &report.callers {
        let name = caller.caller.as_ref().map_or_else(
            || "unknown".to_owned(),
            |caller| format!("{}:{}", caller.harness, caller.session),
        );
        match (caller.requests, caller.carrying_nothing_new, caller.reason) {
            (Some(requests), Some(nothing), _) => text.push_str(&format!(
                "caller {name}: {requests} lead requests in {} wake turns, {nothing} carrying nothing new\n",
                caller.wakes.len()
            )),
            (_, _, reason) => text.push_str(&format!(
                "caller {name}: requests not attributed ({})\n",
                reason.map_or("unknown", Unattributed::as_str)
            )),
        }
        for wake in &caller.wakes {
            let run = match &wake.run {
                Some(run) => format!("run {run}"),
                None => format!("runs {} (ambiguous)", wake.ambiguous_among.join(", ")),
            };
            text.push_str(&format!(
                "  wake turn {} {} {run}: {} requests, {}\n",
                wake.turn,
                wake.started
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                wake.requests,
                wake.outcome.as_str()
            ));
        }
        for run in &caller.runs {
            let requests = match (run.requests, run.requests_reason) {
                (Some(requests), _) => format!("{requests} requests"),
                (None, reason) => format!(
                    "requests not attributed ({})",
                    reason.map_or("unknown", Unattributed::as_str)
                ),
            };
            text.push_str(&format!("  run {}: {requests}\n", run.run));
            for stage in &run.stages {
                text.push_str(&format!(
                    "    {} {} {} consumer={}",
                    stage
                        .ts
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    stage.stage.as_str(),
                    stage.adapter.as_str(),
                    stage.consumer
                ));
                if let Some(detail) = &stage.detail {
                    text.push_str(&format!(" detail={detail}"));
                }
                text.push('\n');
            }
        }
    }
    for handle in &report.unreadable {
        text.push_str(&format!("unreadable event log: {handle}\n"));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(ts: &str, kind: &str, payload: Value) -> String {
        format!(
            "{}\n",
            json!({"timestamp": ts, "type": kind, "payload": payload})
        )
    }

    fn started(ts: &str, id: &str, trigger: &str) -> String {
        line(
            ts,
            "event_msg",
            json!({"type": "task_started", "turn_id": id, "turn_attribution": {"turn_trigger": trigger}}),
        )
    }

    fn tokens(ts: &str, total: u64) -> String {
        line(
            ts,
            "event_msg",
            json!({"type": "token_count", "info": {"total_token_usage": {"input_tokens": total}}}),
        )
    }

    fn user(ts: &str, text: &str) -> String {
        line(
            ts,
            "response_item",
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}]}),
        )
    }

    fn write(name: &str, text: &str) -> PathBuf {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("delivery-unit-{}-{name}.jsonl", std::process::id()));
        std::fs::write(&path, text).unwrap();
        path
    }

    /// Claim: a `token_count` repeating the previous cumulative total is no
    /// new request, and one outside any turn belongs to none. Rejects a count
    /// of re-announced totals as provider requests.
    #[test]
    fn repeated_totals_and_counts_between_turns_are_not_requests() {
        let path = write(
            "repeated",
            &[
                started("2026-10-24T12:00:00.000Z", "a", "queue"),
                tokens("2026-10-24T12:00:01.000Z", 10),
                tokens("2026-10-24T12:00:02.000Z", 10),
                tokens("2026-10-24T12:00:03.000Z", 20),
                line(
                    "2026-10-24T12:00:04.000Z",
                    "event_msg",
                    json!({"type": "task_complete"}),
                ),
                tokens("2026-10-24T12:00:05.000Z", 30),
            ]
            .concat(),
        );
        let recording =
            read_codex_recording(std::slice::from_ref(&path), true, RECORDING_WINDOW).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(recording.turns.len(), 1);
        assert_eq!(recording.turns[0].requests, 2);
        assert_eq!(recording.window_start, None);
    }

    /// Claim: a queue-triggered turn opened by another sender's queued
    /// message is not a wake turn, and one carrying the wake line beside
    /// injected instructions is. Rejects attributing another tool's queued
    /// turn to delegated delivery.
    #[test]
    fn another_senders_queued_turn_is_foreign() {
        let wake = crate::completion_notification_message("thread");
        let path = write(
            "foreign",
            &[
                started("2026-10-24T12:00:00.000Z", "other", "queue"),
                user("2026-10-24T12:00:00.100Z", "a lane returned"),
                started("2026-10-24T12:00:01.000Z", "ours", "queue"),
                user("2026-10-24T12:00:01.100Z", "# AGENTS.md instructions"),
                user("2026-10-24T12:00:01.200Z", &wake),
                started("2026-10-24T12:00:02.000Z", "blocked", "queue"),
            ]
            .concat(),
        );
        let recording =
            read_codex_recording(std::slice::from_ref(&path), true, RECORDING_WINDOW).unwrap();
        let _ = std::fs::remove_file(&path);
        let foreign: Vec<_> = recording
            .turns
            .iter()
            .map(|turn| (turn.id.as_str(), turn.foreign))
            .collect();
        assert_eq!(
            foreign,
            [("other", true), ("ours", false), ("blocked", false)]
        );
    }

    /// Claim: the read budget is shared by a thread's rollouts from the
    /// newest back, and the window starts inside the earliest one it
    /// reached. Rejects a budget per file, which reads past the bound, and a
    /// read that hides that earlier history was left unread.
    #[test]
    fn earlier_rollouts_share_one_read_budget() {
        let earliest = write(
            "earliest",
            &started("2026-10-24T12:00:00.000Z", "first", "queue"),
        );
        let earlier = write(
            "earlier",
            &[
                started("2026-10-24T12:00:01.000Z", "second", "queue"),
                started("2026-10-24T12:00:02.000Z", "third", "queue"),
            ]
            .concat(),
        );
        let newest = write(
            "newest",
            &started("2026-10-24T12:00:03.000Z", "fourth", "queue"),
        );
        let length = |path: &PathBuf| std::fs::metadata(path).unwrap().len();
        let budget = length(&newest) + length(&earlier) - 1;
        let occurrences = [earliest.clone(), earlier.clone(), newest.clone()];
        let recording = read_codex_recording(&occurrences, true, budget).unwrap();
        let whole = read_codex_recording(&occurrences, true, RECORDING_WINDOW).unwrap();
        let unsearched = read_codex_recording(&occurrences, false, RECORDING_WINDOW).unwrap();
        for path in occurrences {
            let _ = std::fs::remove_file(path);
        }
        let turns: Vec<_> = recording
            .turns
            .iter()
            .map(|turn| turn.id.as_str())
            .collect();
        assert_eq!(turns, ["third", "fourth"]);
        assert_eq!(
            recording.window_start,
            Some("2026-10-24T12:00:02Z".parse().unwrap())
        );
        assert_eq!(whole.turns.len(), 4);
        assert_eq!(whole.window_start, None);
        assert_eq!(
            unsearched.window_start,
            Some("2026-10-24T12:00:00Z".parse().unwrap())
        );
    }

    /// Claim: a thread's rollouts are its plain and resumed files, and a
    /// rollout Codex compressed marks the search incomplete. Rejects taking
    /// another thread's rollout, and treating history the read cannot open
    /// as absent, which lets an older wake claim a newer file's turn.
    #[test]
    fn a_threads_rollouts_and_its_unreadable_ones() {
        let thread = "019f0000-0000-7000-8000-0000000000d1";
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("delivery-unit-{}-occurrences", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let day = root.join("2026/10/24");
        std::fs::create_dir_all(&day).unwrap();
        let names = [
            format!("rollout-2026-10-24T12-00-00-{thread}.jsonl"),
            format!(
                "rollout-2026-10-24T12-00-10-{thread}_019f0000-0000-7000-8000-0000000000d2.jsonl"
            ),
            "rollout-2026-10-24T12-00-00-019f0000-0000-7000-8000-0000000000d3.jsonl".to_owned(),
        ];
        for name in &names {
            std::fs::write(day.join(name), "").unwrap();
        }
        let mut found = Vec::new();
        let complete = rollouts_of(&root, thread, &mut found);
        found.sort();
        assert!(complete);
        assert_eq!(found, [day.join(&names[0]), day.join(&names[1])]);
        std::fs::write(
            day.join(format!("rollout-2026-10-23T12-00-00-{thread}.jsonl.zst")),
            "",
        )
        .unwrap();
        let complete = rollouts_of(&root, thread, &mut Vec::new());
        let _ = std::fs::remove_dir_all(&root);
        assert!(!complete);
    }

    /// Claim: a read that starts inside the file skips the partial first
    /// line and reports where its window begins. Rejects a tail read that
    /// parses a cut record or hides that history was left unread.
    #[test]
    fn a_tail_read_names_its_window_start() {
        let filler = format!(
            "{{\"pad\":\"{}\"}}\n",
            "x".repeat(RECORDING_WINDOW as usize)
        );
        let path = write(
            "window",
            &[filler, started("2026-10-24T12:00:00.000Z", "late", "queue")].concat(),
        );
        let recording =
            read_codex_recording(std::slice::from_ref(&path), true, RECORDING_WINDOW).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(recording.turns.len(), 1);
        assert_eq!(
            recording.window_start,
            Some("2026-10-24T12:00:00Z".parse().unwrap())
        );
    }
}
