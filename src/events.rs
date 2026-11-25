use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::{ExitRecord, RunMeta, RunPaths};

pub const EVENT_SCHEMA: &str = "agent-delegate-run-event/4";
pub const STATE_SCHEMA: &str = "agent-delegate-run-state/4";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static REPORTED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
/// How long this process holds the run's locks after each event's fsync.
static SYNC_STALL: OnceLock<Duration> = OnceLock::new();
const LOCK_WAIT: Duration = Duration::from_secs(5);
const LOCK_BACKOFF: Duration = Duration::from_millis(10);

pub(crate) fn best_effort(paths: &RunPaths, operation: impl FnOnce() -> Result<()>) {
    let Err(error) = operation() else {
        return;
    };
    let marker = paths.dir.join(".events-error-reported");
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return,
        Err(_) => {
            let reported = REPORTED.get_or_init(|| Mutex::new(HashSet::new()));
            if let Ok(mut handles) = reported.try_lock() {
                if !handles.insert(paths.dir.to_string_lossy().into_owned()) {
                    return;
                }
            }
        }
    }
    let message = format!("run event recording failed for {}: {error:#}", paths.handle);
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        if writeln!(log, "{message}").is_ok() {
            return;
        }
    }
    eprintln!("{message}");
}

pub fn emit_best_effort(paths: &RunPaths, kind: &str, data: Value) {
    emit_best_effort_until(paths, kind, data, Instant::now() + LOCK_WAIT);
}

/// [`emit_best_effort`], waiting for the run's locks no later than
/// `deadline`; an event that cannot take them by then is not appended.
/// Test seam: hold the run's locks for `stall` after every fsync of an
/// appended event in this process, as a slow disk would.
pub(crate) fn stall_after_each_sync(stall: Duration) {
    let _ = SYNC_STALL.set(stall);
}

pub fn emit_best_effort_until(paths: &RunPaths, kind: &str, data: Value, deadline: Instant) {
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || emit_until(paths, kind, data, deadline))
}

/// Append one event, waiting for the run's locks no later than `deadline`,
/// and report why it was not appended. A run without an event log records
/// nothing.
pub fn emit_until(paths: &RunPaths, kind: &str, data: Value, deadline: Instant) -> Result<()> {
    if !paths.events.exists() {
        return Ok(());
    }
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), Some(deadline))?;
    transition(
        paths,
        Some((kind, data)),
        false,
        Some(deadline),
        Fold::Resumed,
    )
    .map(|_| ())
}

pub(crate) fn terminal_best_effort(paths: &RunPaths, kind: &str, exit: &ExitRecord) {
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || {
        transition(
            paths,
            Some((kind, exit_data(paths, exit))),
            false,
            Some(Instant::now() + LOCK_WAIT),
            Fold::Resumed,
        )
        .map(|_| ())
    })
}

pub(crate) fn backfill_best_effort(paths: &RunPaths) {
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || {
        let deadline = Instant::now() + LOCK_WAIT;
        let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), Some(deadline))?;
        transition(paths, None, false, Some(deadline), Fold::Resumed).map(|_| ())
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct Caller {
    pub harness: String,
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox: Option<String>,
}

pub fn capture_caller(
    harness: Option<&str>,
    session: Option<&str>,
) -> (Option<Caller>, Vec<Caller>) {
    if harness.is_some() || session.is_some() {
        return match (harness, session) {
            (Some(harness), Some(session)) => (
                Some(Caller {
                    harness: harness.into(),
                    session: session.into(),
                    inbox: (harness == "claude"
                        && std::env::var("CLAUDE_CODE_SESSION_ID").ok().as_deref()
                            == Some(session))
                    .then(|| std::env::var("CLAUDE_CODE_MESSAGING_SOCKET").ok())
                    .flatten(),
                }),
                Vec::new(),
            ),
            _ => (None, Vec::new()),
        };
    }
    let candidates: Vec<_> = [
        ("CLAUDE_CODE_SESSION_ID", "claude"),
        ("CODEX_THREAD_ID", "codex"),
        ("PI_SESSION_ID", "pi"),
        ("OPENCODE_SESSION", "opencode"),
        ("ANTIGRAVITY_CONVERSATION_ID", "antigravity"),
    ]
    .into_iter()
    .filter_map(|(name, harness)| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.is_empty())
            .map(|session| Caller {
                harness: harness.into(),
                session,
                inbox: (harness == "claude")
                    .then(|| std::env::var("CLAUDE_CODE_MESSAGING_SOCKET").ok())
                    .flatten(),
            })
    })
    .collect();
    if candidates.len() == 1 {
        (Some(candidates[0].clone()), Vec::new())
    } else {
        (None, candidates)
    }
}

/// The harness of this process, detected from its environment as
/// [`capture_caller`] detects a caller: none when the environment names no
/// harness session or more than one.
pub fn invoking_harness() -> Option<&'static str> {
    static HARNESS: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    HARNESS
        .get_or_init(|| capture_caller(None, None).0.map(|caller| caller.harness))
        .as_deref()
}

/// Whether an adapter of harness `kind`, or of no known harness, serving
/// `session` may deliver a run whose consumer of record is `consumer`: one
/// of no known harness delivers only runs without a consumer of record.
pub fn delivers_as(consumer: Option<&Consumer>, kind: Option<&str>, session: &str) -> bool {
    match kind {
        Some(kind) => delivers_to(consumer, kind, session),
        None => consumer.is_none(),
    }
}

/// The variable T3 Code sets, in every agent process it starts, to the T3
/// thread that process serves.
pub const T3_THREAD_VARIABLE: &str = "T3CODE_THREAD_ID";

/// The T3 Code thread the dispatching process runs in, from
/// [`T3_THREAD_VARIABLE`].
///
/// It is half of the caller capture beside [`capture_caller`], kept out of
/// [`Caller`] because it names a T3 thread rather than a harness session: a
/// process T3 starts may have one without the other, and the launch-parent
/// marker names only the harness session.
pub fn capture_t3_thread() -> Option<String> {
    std::env::var(T3_THREAD_VARIABLE)
        .ok()
        .filter(|thread| !thread.is_empty())
}

/// Who is told when a run ends, recorded apart from the caller that
/// dispatched it: `--consumer KIND:ID` on the launch, never inherited by a
/// continuation. A run with one is delivered only
/// to it: every completion adapter serving another session skips the run,
/// whoever its caller is. A run without one is delivered by its caller's
/// adapters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Consumer {
    /// What kind of consumer it is, such as [`T3_CONSUMER`] or
    /// [`ACP_CONSUMER`].
    pub kind: String,
    /// The consumer's own id, such as a T3 thread or an ACP session.
    pub id: String,
}

/// The consumer kind of a T3 Code thread, whose id is the thread.
pub const T3_CONSUMER: &str = "t3";

/// The consumer kind of an ACP session outside T3, whose id is the session.
pub const ACP_CONSUMER: &str = "acp";

impl Consumer {
    /// Parse `KIND:ID`: a kind of lowercase letters, digits and hyphens, and
    /// a non-empty id, which may itself contain colons.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let (kind, id) = text
            .split_once(':')
            .ok_or_else(|| format!("{text:?} is not KIND:ID"))?;
        if kind.is_empty()
            || !kind
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(format!(
                "consumer kind {kind:?} must be lowercase letters, digits and hyphens"
            ));
        }
        if id.trim().is_empty() {
            return Err("the consumer id is empty".to_owned());
        }
        Ok(Self {
            kind: kind.to_owned(),
            id: id.to_owned(),
        })
    }
}

impl std::fmt::Display for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.kind, self.id)
    }
}

/// Whether a completion adapter serving the session `id` of the harness or
/// consumer kind `kind` may deliver a run whose consumer of record is
/// `consumer`: one without a consumer of record, or whose consumer is that
/// kind and id both, so an id shared across namespaces reaches one party.
pub fn delivers_to(consumer: Option<&Consumer>, kind: &str, id: &str) -> bool {
    consumer.is_none_or(|consumer| consumer.kind == kind && consumer.id == id)
}

/// The consumer of record a dispatch event's data names, if any.
pub fn consumer_in(data: &Value) -> Option<Consumer> {
    serde_json::from_value(data.get("consumer")?.clone()).ok()
}

/// The T3 thread a run is shown in: its consumer of record when that is a T3
/// thread, else the thread the dispatching process runs in.
pub fn t3_thread_of(consumer: Option<&Consumer>) -> Option<String> {
    consumer
        .filter(|consumer| consumer.kind == T3_CONSUMER)
        .map(|consumer| consumer.id.clone())
        .or_else(capture_t3_thread)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunEvent {
    pub schema: String,
    pub handle: String,
    pub seq: u64,
    pub id: String,
    pub ts: DateTime<Utc>,
    pub attempt: u32,
    pub kind: String,
    pub caller: Option<Caller>,
    pub data: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub synthesized: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunState {
    pub schema: String,
    pub handle: String,
    pub last_seq: u64,
    pub terminal: Option<String>,
    pub caller: Option<Caller>,
    pub dispatch: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<Value>,
    pub child_pid: Option<u32>,
    pub process_group: Option<i32>,
    pub supervisor_pid: Option<u32>,
    pub executor_id: Option<String>,
    pub first_output: Option<String>,
    pub stall: Option<Value>,
    pub exit: Option<Value>,
    pub rerouted_from: Option<String>,
    pub rerouted_to: Option<String>,
}

impl RunState {
    pub(crate) fn empty(handle: &str) -> Self {
        Self {
            schema: STATE_SCHEMA.into(),
            handle: handle.into(),
            last_seq: 0,
            terminal: None,
            caller: None,
            dispatch: None,
            admission: None,
            child_pid: None,
            process_group: None,
            supervisor_pid: None,
            executor_id: None,
            first_output: None,
            stall: None,
            exit: None,
            rerouted_from: None,
            rerouted_to: None,
        }
    }

    pub fn fold(handle: &str, events: &[RunEvent]) -> Result<Self> {
        let mut state = Self::empty(handle);
        for event in events {
            state.apply(event)?;
        }
        Ok(state)
    }

    pub(crate) fn apply(&mut self, event: &RunEvent) -> Result<()> {
        let state = self;
        if !matches!(
            event.schema.as_str(),
            EVENT_SCHEMA
                | "agent-delegate-run-event/3"
                | "agent-delegate-run-event/2"
                | "agent-delegate-run-event/1"
        ) || event.handle != state.handle
            || event.seq != state.last_seq + 1
            || event.id != format!("{}#{}", state.handle, event.seq)
            || !event.data.is_object()
        {
            bail!("invalid event sequence for {}", state.handle);
        }
        match event.kind.as_str() {
            "dispatched" => {
                state.caller = event.caller.clone();
                state.dispatch = Some(event.data.clone());
                state.rerouted_from = event
                    .data
                    .get("rerouted_from")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            "admission-queued" | "admission-admitted" | "admission-cancelled" => {
                state.admission = Some(event.data.clone());
            }
            "started" => {
                state.child_pid = event
                    .data
                    .get("child_pid")
                    .and_then(Value::as_u64)
                    .and_then(|pid| pid.try_into().ok());
                state.process_group = event
                    .data
                    .get("process_group")
                    .and_then(Value::as_i64)
                    .and_then(|group| group.try_into().ok());
                state.supervisor_pid = event
                    .data
                    .get("supervisor_pid")
                    .and_then(Value::as_u64)
                    .and_then(|pid| pid.try_into().ok());
            }
            "executor-identified" => {
                state.executor_id = event
                    .data
                    .get("session_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }
            "first-output" => {
                state.first_output = event
                    .data
                    .get("artifact_kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }
            "stalled" => state.stall = Some(event.data.clone()),
            "stall-cleared"
                if state.stall.as_ref().and_then(|stall| stall.get("signal"))
                    == event.data.get("signal") =>
            {
                state.stall = None
            }
            "rerouted" => {
                state.rerouted_to = event
                    .data
                    .get("to")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }
            kind if kind == "exit-annotated" || is_terminal(kind) => {
                let mut data = event.data.clone();
                for field in ["report_path", "message", "message_unreadable"] {
                    data.as_object_mut().unwrap().remove(field);
                }
                state.exit = Some(data);
            }
            _ => {}
        }
        if is_terminal(&event.kind) {
            if state.terminal.is_some() {
                bail!("duplicate terminal event for {}", state.handle);
            }
            state.terminal = Some(event.kind.clone());
        } else if state.terminal.is_some() && is_lifecycle(&event.kind) {
            bail!("lifecycle event after terminal for {}", state.handle);
        }
        state.last_seq = event.seq;
        Ok(())
    }
}

pub fn is_terminal(kind: &str) -> bool {
    matches!(
        kind,
        "exited" | "cancelled" | "launch-failed" | "executor-lost"
    )
}

fn is_lifecycle(kind: &str) -> bool {
    matches!(
        kind,
        "dispatched"
            | "started"
            | "executor-identified"
            | "first-output"
            | "stalled"
            | "cancel-requested"
            | "exited"
            | "cancelled"
            | "launch-failed"
            | "executor-lost"
    )
}

/// Take an exclusive `flock` on `path`, creating it, waiting until `deadline`
/// when one is given and indefinitely otherwise.
pub(crate) fn lock(path: &Path, deadline: Option<Instant>) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    crate::state_file::require_regular(&file)?;
    let operation = libc::LOCK_EX | if deadline.is_some() { libc::LOCK_NB } else { 0 };
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            break;
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if let Some(deadline) = deadline {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    bail!("timed out locking {}", path.display());
                }
                std::thread::sleep(LOCK_BACKOFF.min(remaining));
                continue;
            }
        }
        return Err(error).with_context(|| format!("lock {}", path.display()));
    }
    Ok(file)
}

const CHECKPOINT_SCHEMA: &str = "agent-delegate-run-fold/3";

/// The fold of every complete line of `events.jsonl`, and where those lines end.
///
/// A whole fold reads the entire log. A resumed fold starts from the
/// checkpoint a previous transition saved and reads only the bytes after it,
/// so appending costs the same at any log length. The checkpoint is trusted
/// only while the log keeps the inode, length and modification and change
/// times it had when the checkpoint was saved, and still holds the
/// checkpoint's final line ending at its offset. Any write to the log since,
/// whether an append by a binary that keeps no checkpoint or a line rewritten
/// in place, changes those times, and a missing, torn or foreign checkpoint
/// names no log; each folds the whole log instead. The snapshot is never an
/// input: each transition compares it with the projection of this fold and
/// rewrites it when they differ.
struct Log {
    state: RunState,
    complete: u64,
    boundary: Vec<u8>,
    events: Option<Vec<RunEvent>>,
    saved: Option<Checkpoint>,
}

#[derive(Serialize, Deserialize, PartialEq)]
struct Checkpoint {
    schema: String,
    offset: u64,
    boundary_len: u64,
    boundary_sha256: String,
    log: LogStamp,
    state: RunState,
}

/// Inode, length, and modification and change times of `events.jsonl`.
#[derive(Serialize, Deserialize, PartialEq)]
struct LogStamp {
    inode: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl LogStamp {
    fn of(metadata: &fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            inode: metadata.ino(),
            len: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

impl Log {
    fn whole(paths: &RunPaths) -> Result<Self> {
        let mut log = Self {
            state: RunState::empty(&paths.handle),
            complete: 0,
            boundary: Vec::new(),
            events: Some(Vec::new()),
            saved: None,
        };
        log.extend(paths, &crate::state_file::read(&paths.events)?)?;
        Ok(log)
    }

    fn resumed(paths: &RunPaths) -> Result<Self> {
        if let Some(log) = Self::from_checkpoint(paths) {
            return Ok(log);
        }
        let mut log = Self::whole(paths)?;
        log.events = None;
        Ok(log)
    }

    fn from_checkpoint(paths: &RunPaths) -> Option<Self> {
        let saved: Checkpoint =
            serde_json::from_slice(&crate::state_file::read(&checkpoint_path(paths)).ok()?).ok()?;
        if saved.schema != CHECKPOINT_SCHEMA
            || saved.state.schema != STATE_SCHEMA
            || saved.state.handle != paths.handle
            || saved.state.exit.as_ref().is_some_and(|exit| {
                ["report_path", "message", "message_unreadable"]
                    .iter()
                    .any(|field| exit.get(field).is_some())
            })
            || (saved.offset == 0) != (saved.boundary_len == 0)
        {
            return None;
        }
        let start = saved.offset.checked_sub(saved.boundary_len)?;
        let mut file = crate::state_file::open(&paths.events).ok()?;
        if LogStamp::of(&file.metadata().ok()?) != saved.log {
            return None;
        }
        let from = start.saturating_sub(1);
        file.seek(SeekFrom::Start(from)).ok()?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).ok()?;
        let (preceding, rest) = bytes.split_at_checked((start - from) as usize)?;
        let boundary = rest.get(..saved.boundary_len as usize)?;
        if (start > 0 && preceding != b"\n")
            || (saved.offset > 0 && !boundary.ends_with(b"\n"))
            || sha256(boundary) != saved.boundary_sha256
        {
            return None;
        }
        let mut log = Self {
            state: saved.state.clone(),
            complete: saved.offset,
            boundary: boundary.to_vec(),
            events: None,
            saved: Some(saved),
        };
        log.extend(paths, &rest[log.boundary.len()..]).ok()?;
        Some(log)
    }

    /// Fold the complete lines of `bytes`, which continue the log at `complete`.
    fn extend(&mut self, paths: &RunPaths, bytes: &[u8]) -> Result<()> {
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        let lines: Vec<&[u8]> = bytes[..complete]
            .split_inclusive(|byte| *byte == b'\n')
            .collect();
        let mut events = Vec::new();
        for line in &lines {
            if line.len() > 1 {
                events.push(
                    serde_json::from_slice::<RunEvent>(line)
                        .with_context(|| format!("parse {}", paths.events.display()))?,
                );
            }
        }
        for event in &events {
            self.state.apply(event)?;
        }
        if let Some(last) = lines.last() {
            self.boundary = last.to_vec();
        }
        self.complete += complete as u64;
        if let Some(retained) = &mut self.events {
            retained.extend(events);
        }
        Ok(())
    }

    fn push(&mut self, event: RunEvent, line: Vec<u8>) -> Result<()> {
        self.state.apply(&event)?;
        self.complete += line.len() as u64;
        self.boundary = line;
        if let Some(events) = &mut self.events {
            events.push(event);
        }
        Ok(())
    }

    fn checkpoint(&self, log: LogStamp) -> Checkpoint {
        Checkpoint {
            schema: CHECKPOINT_SCHEMA.into(),
            offset: self.complete,
            boundary_len: self.boundary.len() as u64,
            boundary_sha256: sha256(&self.boundary),
            log,
            state: self.state.clone(),
        }
    }

    /// Persist the checkpoint unless the one on disk already names this fold
    /// of the log as it now stands.
    fn save(&self, paths: &RunPaths) -> Result<()> {
        let path = checkpoint_path(paths);
        let checkpoint = self.checkpoint(LogStamp::of(&fs::metadata(&paths.events)?));
        let current = match &self.saved {
            Some(saved) => saved == &checkpoint,
            None => crate::state_file::read(&path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Checkpoint>(&bytes).ok())
                .is_some_and(|saved| saved == checkpoint),
        };
        if !current {
            atomic_write(&path, &checkpoint, false)?;
        }
        Ok(())
    }
}

fn checkpoint_path(paths: &RunPaths) -> std::path::PathBuf {
    paths.dir.join(".events-fold.json")
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn atomic_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    atomic_write(path, value, true)
}

/// Replace `path` by rename. Without `sync`, a crash may leave the old, new or
/// an empty file, so only files their reader validates skip it.
fn atomic_write<T: Serialize>(path: &Path, value: &T, sync: bool) -> Result<()> {
    let suffix = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temporary = path.with_extension(format!("tmp-{}-{suffix}", std::process::id()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value)?;
        file.write_all(b"\n")?;
        if sync {
            file.sync_all()?;
        }
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

fn repair_snapshot(paths: &RunPaths, folded: &RunState) -> Result<RunState> {
    let projected = projected_state(paths, folded.clone());
    let current = crate::state_file::read(&paths.state)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<RunState>(&bytes).ok());
    if current.as_ref() != Some(&projected) {
        atomic_json(&paths.state, &projected)?;
    }
    Ok(projected)
}

fn projected_state(paths: &RunPaths, mut state: RunState) -> RunState {
    if state.terminal.is_some() {
        if let Ok(meta) = paths.read_meta() {
            state.child_pid = state.child_pid.or(meta.child_pid);
            state.executor_id = state.executor_id.or(meta.session_id);
            if state.first_output.is_none() {
                state.first_output = meta.first_artifact.as_ref().and_then(|artifact| {
                    serde_json::to_value(&artifact.kind)
                        .ok()?
                        .as_str()
                        .map(str::to_owned)
                });
            }
            state.rerouted_to = state.rerouted_to.or(meta.rerouted_to);
        }
    }
    state
}

fn exit_matches(data: Option<&Value>, exit: &ExitRecord) -> bool {
    data.is_some_and(|data| {
        data.get("status") == Some(&json!(exit.status))
            && data.get("reason") == Some(&json!(exit.reason))
            && data.get("end_timestamp") == Some(&json!(exit.end_timestamp))
            && data.get("signal").and_then(Value::as_i64) == exit.signal.map(i64::from)
    })
}

fn request_matches(state: &RunState, kind: &str, data: &Value) -> bool {
    match kind {
        "started" => {
            state.child_pid.is_some() && data.get("child_pid") == Some(&json!(state.child_pid))
        }
        "executor-identified" => {
            state.executor_id.is_some() && data.get("session_id") == Some(&json!(state.executor_id))
        }
        "first-output" => {
            state.first_output.is_some()
                && data.get("artifact_kind") == Some(&json!(state.first_output))
        }
        "rerouted" => {
            state.rerouted_to.is_some() && data.get("to") == Some(&json!(state.rerouted_to))
        }
        "exit-annotated" => state.exit.as_ref().is_some_and(|exit| {
            ["status", "reason", "end_timestamp", "signal"]
                .iter()
                .all(|field| exit.get(*field) == data.get(*field))
        }),
        _ => false,
    }
}

fn missing_meta_events(
    state: &RunState,
    meta: &RunMeta,
    requested_kind: Option<&str>,
) -> Vec<(String, Value, bool)> {
    let mut events = Vec::new();
    if state.child_pid.is_none() && requested_kind != Some("started") {
        if let Some(pid) = meta.child_pid {
            events.push(("started".into(), json!({"child_pid": pid, "child_start_time_ticks": meta.child_start_time_ticks, "process_group": meta.lifecycle.as_ref().and_then(|lifecycle| lifecycle.process_group_id).or(Some(pid as i32)), "supervisor_pid": meta.supervisor_pid, "recovered": true}), false));
        }
    }
    if state.executor_id.is_none() && requested_kind != Some("executor-identified") {
        if let Some(session_id) = &meta.session_id {
            events.push((
                "executor-identified".into(),
                json!({"session_id": session_id, "recovered": true}),
                false,
            ));
        }
    }
    if state.first_output.is_none() && requested_kind != Some("first-output") {
        if let Some(artifact) = &meta.first_artifact {
            events.push((
                "first-output".into(),
                json!({"artifact_kind": artifact.kind, "recovered": true}),
                false,
            ));
        }
    }
    if state.rerouted_to.is_none() && requested_kind != Some("rerouted") {
        if let Some(handle) = &meta.rerouted_to {
            events.push((
                "rerouted".into(),
                json!({"to": handle, "recovered": true}),
                false,
            ));
        }
    }
    events
}

pub fn append(paths: &RunPaths, kind: &str, data: Value) -> Result<Option<RunEvent>> {
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), None)?;
    Ok(transition(paths, Some((kind, data)), false, None, Fold::Resumed)?.1)
}

fn exit_data(paths: &RunPaths, exit: &ExitRecord) -> Value {
    let meta = paths.read_meta().ok();
    let mut data = json!({"status": exit.status, "signal": exit.signal, "reason": exit.reason, "end_timestamp": exit.end_timestamp});
    if let Some(daemon) = meta.as_ref().and_then(|meta| meta.codex_daemon.as_ref()) {
        data["status_source"] = json!("codex-turn");
        data["native_exit_status"] = Value::Null;
        data["codex_daemon"] = json!(daemon);
    }
    let pending = meta
        .as_ref()
        .filter(|meta| meta.backend == "claude")
        .and_then(|meta| {
            fs::read_to_string(&paths.log)
                .ok()
                .map(|log| crate::background::pending(&meta.backend, &log))
        })
        .unwrap_or_default();
    data["warnings"] = if pending.is_empty() {
        json!([])
    } else {
        json!(["background-work-pending"])
    };
    data["pending_background_work"] = json!(pending);
    if exit
        .reason
        .as_deref()
        .is_some_and(|reason| reason.starts_with("user-cancellation:"))
    {
        data["command_id"] = json!(meta
            .as_ref()
            .and_then(|meta| meta.cancel_signal_command_id.as_ref()));
        data["confirmed_by"] = json!(
            if meta.as_ref().is_some_and(|meta| meta.lifecycle.is_some()) {
                "host"
            } else {
                "supervisor"
            }
        );
    }
    if exit
        .reason
        .as_deref()
        .is_some_and(|reason| reason.starts_with("executor-lost:"))
    {
        data["evidence"] = json!({"supervisor_pid": meta.as_ref().and_then(|meta| meta.supervisor_pid), "supervisor_start_time_ticks": meta.as_ref().and_then(|meta| meta.supervisor_start_time_ticks), "child_pid": meta.as_ref().and_then(|meta| meta.child_pid), "child_start_time_ticks": meta.as_ref().and_then(|meta| meta.child_start_time_ticks)});
    }
    data
}

/// How a transition folds the log: readers take every event, writers only the
/// fold.
enum Fold {
    Whole,
    Resumed,
    Following(Box<RecordedCursor>),
}

fn transition(
    paths: &RunPaths,
    request: Option<(&str, Value)>,
    initialize: bool,
    deadline: Option<Instant>,
    fold: Fold,
) -> Result<(Vec<RunEvent>, Option<RunEvent>)> {
    if let Some((_, data)) = &request {
        if !data.is_object() {
            bail!("event data must be an object");
        }
    }
    if !initialize && !paths.events.exists() {
        return Ok((Vec::new(), None));
    }
    let _guard = lock(&paths.dir.join(".events.lock"), deadline)?;
    if initialize {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&paths.events)?;
    }
    let mut log = match fold {
        Fold::Whole => Log::whole(paths)?,
        Fold::Resumed => Log::resumed(paths)?,
        Fold::Following(cursor) => {
            let mut log = Log {
                state: cursor
                    .state
                    .clone()
                    .unwrap_or_else(|| RunState::empty(&paths.handle)),
                complete: cursor.offset - cursor.partial.len() as u64,
                boundary: cursor.boundary,
                events: None,
                saved: None,
            };
            let mut file = crate::state_file::open(&paths.events)?;
            anyhow::ensure!(
                file.metadata()?.len() >= log.complete,
                "event log truncated for {}",
                paths.handle
            );
            file.seek(SeekFrom::Start(log.complete))?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            log.extend(paths, &bytes)?;
            log
        }
    };
    let state = repair_snapshot(paths, &log.state)?;
    let mut planned: Vec<(String, Value, bool)> = Vec::new();
    let requested_kind = request.as_ref().map(|(kind, _)| *kind);
    let request_is_terminal = request.as_ref().is_some_and(|(kind, _)| is_terminal(kind));
    let exit = if initialize {
        None
    } else {
        paths.read_exit_unchecked()?
    };
    let backfill_exit = state.terminal.is_none() && exit.is_some() && !request_is_terminal;
    let meta = paths.read_meta().ok();
    if !initialize && state.terminal.is_none() && !backfill_exit {
        if let Some(meta) = &meta {
            planned.extend(missing_meta_events(&state, meta, requested_kind));
        }
    }
    if backfill_exit {
        let exit = exit.as_ref().expect("backfill has exit");
        planned.push((
            exit.kind.as_deref().unwrap_or("exited").into(),
            exit_data(paths, exit),
            false,
        ));
    } else if state.terminal.is_some() && requested_kind != Some("exit-annotated") {
        if let Some(exit) = &exit {
            if !exit_matches(state.exit.as_ref(), exit) {
                planned.push(("exit-annotated".into(), exit_data(paths, exit), false));
            }
        }
    }
    if let Some((kind, data)) = request {
        planned.push((kind.into(), data, true));
    }
    let mut requested_event = None;
    if !planned.is_empty() {
        let mut file = OpenOptions::new().append(true).open(&paths.events)?;
        if file.metadata()?.len() != log.complete {
            file.set_len(log.complete)?;
            file.seek(SeekFrom::End(0))?;
        }
        let attempt = paths
            .read_context()
            .ok()
            .flatten()
            .map_or(1, |context| context.attempt);
        for (kind, data, requested) in planned {
            let current = &log.state;
            if (current.terminal.is_some() && is_lifecycle(&kind))
                || request_matches(current, &kind, &data)
            {
                continue;
            }
            let seq = current.last_seq + 1;
            let event = RunEvent {
                schema: EVENT_SCHEMA.into(),
                handle: paths.handle.clone(),
                seq,
                id: format!("{}#{seq}", paths.handle),
                ts: Utc::now(),
                attempt,
                kind,
                caller: meta.as_ref().and_then(|meta| meta.caller.clone()),
                data,
                synthesized: false,
            };
            let mut line = serde_json::to_vec(&event)?;
            line.push(b'\n');
            file.write_all(&line)?;
            file.sync_all()?;
            if let Some(stall) = SYNC_STALL.get() {
                std::thread::sleep(*stall);
            }
            log.push(event.clone(), line)?;
            atomic_json(&paths.state, &projected_state(paths, log.state.clone()))?;
            if requested {
                requested_event = Some(event);
            }
        }
    }
    let _ = log.save(paths);
    Ok((log.events.unwrap_or_default(), requested_event))
}

pub fn dispatch(paths: &RunPaths, meta: &RunMeta) -> Result<()> {
    let mut data = json!({"route": meta.route, "backend": meta.backend, "mode": meta.mode, "parent_handle": meta.parent_handle, "rerouted_from": meta.rerouted_from, "label": meta.label, "repo": meta.repo, "caller": meta.caller, "caller_candidates": meta.caller_candidates, "consumer": meta.consumer, "t3_thread": meta.t3_thread, "arc_change": meta.arc.as_ref().and_then(|arc| arc.change.clone()), "memory": meta.memory});
    if meta.codex_daemon.is_some() {
        data["execution"] = json!("codex-daemon");
        data["process_ownership"] = json!("transport-only");
    }
    if let Some(hosted) = &meta.hosted {
        data["execution"] = json!("hosted");
        data["reserved_at"] = json!(hosted.reserved_at);
    }
    transition(paths, Some(("dispatched", data)), true, None, Fold::Resumed)?;
    Ok(())
}

pub(crate) fn annotated_best_effort(paths: &RunPaths, exit: &ExitRecord) {
    best_effort(paths, || {
        transition(
            paths,
            Some(("exit-annotated", exit_data(paths, exit))),
            false,
            Some(Instant::now() + LOCK_WAIT),
            Fold::Resumed,
        )
        .map(|_| ())
    })
}

pub fn write_cursor(path: &Path, cursor: &BTreeMap<String, u64>) -> Result<()> {
    atomic_json(path, cursor)
}

pub struct EventMonitor {
    fd: libc::c_int,
    root: std::path::PathBuf,
    watched: RefCell<HashMap<libc::c_int, std::path::PathBuf>>,
}

pub struct EventChanges {
    pub rescan: bool,
    pub directories: BTreeSet<std::path::PathBuf>,
    pub new_runs: BTreeSet<String>,
}

impl EventMonitor {
    pub fn as_raw_fd(&self) -> libc::c_int {
        self.fd
    }

    pub fn new(root: &Path) -> Result<Self> {
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        if fd == -1 {
            return Err(std::io::Error::last_os_error()).context("initialize event monitor");
        }
        let monitor = Self {
            fd,
            root: root.to_path_buf(),
            watched: RefCell::new(HashMap::new()),
        };
        monitor.watch(root)?;
        Ok(monitor)
    }

    pub fn watch(&self, path: &Path) -> Result<()> {
        use std::os::unix::ffi::OsStrExt;
        let name = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        let mask = libc::IN_CREATE
            | libc::IN_CLOSE_WRITE
            | libc::IN_MOVED_TO
            | libc::IN_MOVED_FROM
            | libc::IN_DELETE
            | libc::IN_ATTRIB
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF
            | libc::IN_Q_OVERFLOW;
        let descriptor = unsafe { libc::inotify_add_watch(self.fd, name.as_ptr(), mask) };
        if descriptor == -1 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("watch {}", path.display()));
        }
        self.watched
            .borrow_mut()
            .insert(descriptor, path.to_path_buf());
        Ok(())
    }

    pub fn wait(&self) -> Result<EventChanges> {
        Ok(self
            .wait_until(None)?
            .expect("an unbounded wait returns changes"))
    }

    /// Wait for changes, or return `None` once `deadline` passes.
    pub fn wait_until(&self, deadline: Option<Instant>) -> Result<Option<EventChanges>> {
        let mut buffer = [0u8; 8192];
        loop {
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let millis = remaining.as_millis().min(libc::c_int::MAX as u128) as libc::c_int;
                let mut descriptor = libc::pollfd {
                    fd: self.fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ready = unsafe { libc::poll(&mut descriptor, 1, millis) };
                if ready == 0 {
                    return Ok(None);
                }
                if ready == -1 {
                    if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    bail!("event monitor stopped: {}", std::io::Error::last_os_error());
                }
            }
            let size = unsafe { libc::read(self.fd, buffer.as_mut_ptr().cast(), buffer.len()) };
            if size > 0 {
                let mut changes = EventChanges {
                    rescan: false,
                    directories: BTreeSet::new(),
                    new_runs: BTreeSet::new(),
                };
                let mut offset = 0usize;
                let event_size = std::mem::size_of::<libc::inotify_event>();
                while offset + event_size <= size as usize {
                    let event = unsafe {
                        std::ptr::read_unaligned(
                            buffer[offset..].as_ptr().cast::<libc::inotify_event>(),
                        )
                    };
                    let end = offset + event_size + event.len as usize;
                    if end > size as usize {
                        bail!("truncated inotify event");
                    }
                    if event.mask
                        & (libc::IN_Q_OVERFLOW
                            | libc::IN_IGNORED
                            | libc::IN_DELETE_SELF
                            | libc::IN_MOVE_SELF)
                        != 0
                    {
                        changes.rescan = true;
                    }
                    if let Some(directory) = self.watched.borrow().get(&event.wd) {
                        let name_bytes = &buffer[offset + event_size..end];
                        let name = name_bytes
                            .split(|byte| *byte == 0)
                            .next()
                            .unwrap_or_default();
                        if directory == &self.root {
                            if event.mask & libc::IN_ISDIR != 0
                                && event.mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0
                            {
                                if let Ok(handle) = std::str::from_utf8(name) {
                                    changes.new_runs.insert(handle.to_owned());
                                }
                            }
                        } else if (matches!(
                            name,
                            b"events.jsonl"
                                | b"exit"
                                | b"state.json"
                                | b"meta.json"
                                | b"controls.json"
                                | b"exchange-boundary.json"
                                | b"codex-activity-boundary.json"
                                | b"admission.json"
                                | b"host-admission.json"
                        ) || name.starts_with(b".follow-"))
                            && event.mask
                                & (libc::IN_CLOSE_WRITE
                                    | libc::IN_MOVED_TO
                                    | libc::IN_MOVED_FROM
                                    | libc::IN_CREATE
                                    | libc::IN_DELETE
                                    | libc::IN_ATTRIB)
                                != 0
                        {
                            changes.directories.insert(directory.clone());
                        }
                    }
                    offset = end;
                }
                if offset != size as usize {
                    bail!("invalid inotify event size");
                }
                if changes.rescan || !changes.directories.is_empty() || !changes.new_runs.is_empty()
                {
                    return Ok(Some(changes));
                }
                if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                    return Ok(None);
                }
                continue;
            }
            if size == -1
                && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
            {
                continue;
            }
            bail!("event monitor stopped: {}", std::io::Error::last_os_error());
        }
    }
}

impl Drop for EventMonitor {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

pub fn read(paths: &RunPaths) -> Result<Vec<RunEvent>> {
    read_with_deadline(paths, None)
}

/// Complete event records and the unfinished suffix of one append-only log.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct RecordedCursor {
    state: Option<RunState>,
    offset: u64,
    partial: Vec<u8>,
    boundary: Vec<u8>,
    inode: Option<u64>,
    synthesized_seq: u64,
    synthesized_terminal: bool,
}

impl RecordedCursor {
    pub(crate) fn terminal(&self) -> bool {
        self.synthesized_terminal
            || self
                .state
                .as_ref()
                .is_some_and(|state| state.terminal.is_some())
    }

    pub(crate) fn read(&mut self, paths: &RunPaths, reconcile: bool) -> Result<Vec<RunEvent>> {
        let mut rows = self.read_raw(paths)?;
        if reconcile && paths.events.exists() {
            let deadline = Some(Instant::now() + LOCK_WAIT);
            let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), deadline)?;
            transition(
                paths,
                None,
                false,
                deadline,
                Fold::Following(Box::new(self.clone())),
            )?;
            // A repair may discard an unfinished record before appending its events.
            self.offset -= self.partial.len() as u64;
            self.partial.clear();
            rows.extend(self.read_raw(paths)?);
        }
        Ok(rows)
    }

    fn read_raw(&mut self, paths: &RunPaths) -> Result<Vec<RunEvent>> {
        use std::io::BufRead;
        use std::os::unix::fs::MetadataExt;
        let mut file = match crate::state_file::open(&paths.events) {
            Ok(file) => file,
            Err(error)
                if !paths.events.exists() && error.kind() == std::io::ErrorKind::NotFound =>
            {
                let rows = legacy(paths)?;
                self.synthesized_terminal = rows.iter().any(|row| is_terminal(&row.kind));
                let next = rows.iter().map(|row| row.seq).max().unwrap_or(0);
                let rows = rows
                    .into_iter()
                    .filter(|row| row.seq > self.synthesized_seq)
                    .collect();
                self.synthesized_seq = next;
                return Ok(rows);
            }
            Err(error) => return Err(error.into()),
        };
        let metadata = file.metadata()?;
        anyhow::ensure!(
            self.inode.is_none_or(|inode| inode == metadata.ino()),
            "event log replaced for {}",
            paths.handle
        );
        anyhow::ensure!(
            metadata.len() >= self.offset,
            "event log truncated for {}",
            paths.handle
        );
        self.inode = Some(metadata.ino());
        file.seek(SeekFrom::Start(self.offset))?;
        let mut reader = std::io::BufReader::new(file.take(metadata.len() - self.offset));
        let state = self
            .state
            .get_or_insert_with(|| RunState::empty(&paths.handle));
        let mut rows = Vec::new();
        loop {
            let before = self.partial.len();
            let remaining = (4 * 1024 * 1024 + 1usize).saturating_sub(before);
            let count = reader
                .by_ref()
                .take(remaining as u64)
                .read_until(b'\n', &mut self.partial)?;
            self.offset += count as u64;
            anyhow::ensure!(
                self.partial.len() <= 4 * 1024 * 1024,
                "event record exceeds its read bound"
            );
            if self.partial.last() != Some(&b'\n') {
                break;
            }
            if self.partial.len() > 1 {
                let row: RunEvent = serde_json::from_slice(&self.partial)
                    .with_context(|| format!("parse {}", paths.events.display()))?;
                state.apply(&row)?;
                if row.seq > self.synthesized_seq {
                    rows.push(row);
                }
            }
            self.boundary = std::mem::take(&mut self.partial);
        }
        Ok(rows)
    }
}

/// Observe complete retained events without repairing snapshots or backfilling.
pub fn read_recorded(paths: &RunPaths) -> Result<Vec<RunEvent>> {
    if paths.events.exists() {
        Ok(Log::whole(paths)?.events.unwrap_or_default())
    } else {
        legacy(paths)
    }
}

/// Read current events without waiting past `deadline` for an owner lock.
pub fn read_until(paths: &RunPaths, deadline: Instant) -> Result<Vec<RunEvent>> {
    read_with_deadline(paths, Some(deadline))
}

fn read_with_deadline(paths: &RunPaths, deadline: Option<Instant>) -> Result<Vec<RunEvent>> {
    if !paths.events.exists() {
        return legacy(paths);
    }
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), deadline)?;
    Ok(transition(paths, None, false, deadline, Fold::Whole)?.0)
}

fn legacy(paths: &RunPaths) -> Result<Vec<RunEvent>> {
    let meta = paths.read_meta()?;
    let attempt = paths.read_context()?.map_or(1, |context| context.attempt);
    let mut events = vec![RunEvent {
        schema: EVENT_SCHEMA.into(),
        handle: paths.handle.clone(),
        seq: 1,
        id: format!("{}#1", paths.handle),
        ts: meta.start_timestamp,
        attempt,
        kind: "dispatched".into(),
        caller: meta.caller.clone(),
        data: json!({"route": meta.route, "backend": meta.backend, "mode": meta.mode, "parent_handle": meta.parent_handle, "label": meta.label, "repo": meta.repo, "caller": meta.caller, "consumer": meta.consumer, "t3_thread": meta.t3_thread, "arc_change": meta.arc.as_ref().and_then(|arc| arc.change.clone())}),
        synthesized: true,
    }];
    if let Some(exit) = paths.read_exit_unchecked()? {
        events.push(RunEvent {
            schema: EVENT_SCHEMA.into(),
            handle: paths.handle.clone(),
            seq: 2,
            id: format!("{}#2", paths.handle),
            ts: exit.end_timestamp,
            attempt,
            kind: exit.kind.clone().unwrap_or_else(|| "exited".into()),
            caller: meta.caller,
            data: exit_data(paths, &exit),
            synthesized: true,
        });
    }
    Ok(events)
}

/// Persist the consumer's first discovery boundary under an exclusive lock.
pub(crate) fn attach_watermark(store: &crate::RunStore, consumer: &str) -> Result<DateTime<Utc>> {
    let encoded: String = consumer
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let path = store.root().join(format!(".attach-{encoded}.json"));
    let _lock = lock(&path.with_extension("lock"), None)?;
    if path.exists() {
        let value: Value = serde_json::from_slice(&fs::read(&path)?)?;
        if value["schema"] != "agent-delegate-attach-watermark/1" {
            bail!("unsupported attach watermark");
        }
        return Ok(serde_json::from_value(value["timestamp"].clone())?);
    }
    let timestamp = Utc::now();
    atomic_json(
        &path,
        &json!({"schema":"agent-delegate-attach-watermark/1", "timestamp":timestamp}),
    )?;
    Ok(timestamp)
}

/// The consumer `wait` acknowledges when it returns a terminal result.
pub const COLLECT_CONSUMER: &str = "collect";

/// The terminal event of a run that `consumer` has not yet acknowledged. A run
/// without an event log is never pending.
pub fn pending(paths: &RunPaths, consumer: &str) -> Result<Option<RunEvent>> {
    Ok(match delivery(paths, consumer)? {
        Delivery::Pending(terminal) => Some(terminal),
        _ => None,
    })
}

/// Where a run's terminal result stands for one consumer.
#[derive(Debug, Clone)]
pub enum Delivery {
    /// The run has no event log.
    NoLog,
    /// The log records no terminal event.
    NoTerminal,
    /// The terminal event, not yet acknowledged by the consumer.
    Pending(RunEvent),
    /// The consumer's earliest `acknowledged` event reaching the terminal.
    Acknowledged(RunEvent),
    /// The run was rerouted and its work continues in this run, whose
    /// result is the one to take.
    Forwarded(String),
}

pub const DELIVERY_SCHEMA: &str = "agent-delegate-pending/1";

impl Delivery {
    pub fn state(&self) -> &'static str {
        match self {
            Self::NoLog => "no-log",
            Self::NoTerminal => "no-terminal",
            Self::Pending(_) => "pending",
            Self::Acknowledged(_) => "acknowledged",
            Self::Forwarded(_) => "forwarded",
        }
    }

    /// The `agent-delegate-pending/1` answer for `handle` and `consumer`.
    pub fn to_json(&self, handle: &str, consumer: &str) -> Value {
        let mut answer = json!({
            "schema": DELIVERY_SCHEMA,
            "run": handle,
            "consumer": consumer,
            "state": self.state(),
        });
        match self {
            Self::Pending(terminal) => answer["terminal"] = json!(terminal),
            Self::Acknowledged(event) => {
                answer["acknowledged"] = json!({"seq": event.seq, "ts": event.ts});
                if let Some(reason) = event.data.get("reason") {
                    answer["acknowledged"]["reason"] = reason.clone();
                }
            }
            Self::Forwarded(handle) => answer["forwarded_to"] = json!(handle),
            Self::NoLog | Self::NoTerminal => {}
        }
        answer
    }
}

/// Read the run's recorded event log for `consumer`'s delivery state. A log
/// that cannot be read, or whose existence cannot be established, is an error.
pub fn delivery(paths: &RunPaths, consumer: &str) -> Result<Delivery> {
    let logged = paths
        .events
        .try_exists()
        .with_context(|| format!("look up {}", paths.events.display()))?;
    if !logged {
        return Ok(Delivery::NoLog);
    }
    // Settles a pending forward whose process is gone, so the log says so.
    let _ = crate::reroute::forward(paths);
    Ok(delivery_in(&read(paths)?, consumer))
}

/// [`delivery`] among a logged run's events.
pub fn delivery_in(events: &[RunEvent], consumer: &str) -> Delivery {
    if let Some(handle) = events
        .iter()
        .find(|event| event.kind == "forwarded")
        .and_then(|event| event.data.get("to").and_then(Value::as_str))
    {
        return Delivery::Forwarded(handle.to_owned());
    }
    // A run being rerouted ends into the run that continues it, not into a
    // result of its own.
    let forwarding = events
        .iter()
        .rev()
        .find_map(|event| match event.kind.as_str() {
            "forward-pending" => Some(true),
            "forward-abandoned" => Some(false),
            _ => None,
        });
    let Some(terminal) = events
        .iter()
        .find(|event| is_terminal(&event.kind))
        .filter(|_| forwarding != Some(true))
    else {
        return Delivery::NoTerminal;
    };
    events
        .iter()
        .find(|event| {
            event.kind == "acknowledged"
                && event.data.get("consumer").and_then(Value::as_str) == Some(consumer)
                && event
                    .data
                    .get("through_seq")
                    .and_then(Value::as_u64)
                    .is_some_and(|through| through >= terminal.seq)
        })
        .map_or_else(
            || Delivery::Pending(terminal.clone()),
            |event| Delivery::Acknowledged(event.clone()),
        )
}

/// The terminal event among a logged run's events that `consumer` has not yet
/// acknowledged.
pub fn pending_in(events: &[RunEvent], consumer: &str) -> Option<RunEvent> {
    match delivery_in(events, consumer) {
        Delivery::Pending(terminal) => Some(terminal),
        _ => None,
    }
}

/// Record that `consumer` took the run's terminal result. Returns the
/// acknowledged terminal event when this call claimed it, or `None` when the
/// run was not pending, including when a concurrent call claimed it first.
pub fn acknowledge(paths: &RunPaths, consumer: &str) -> Result<Option<RunEvent>> {
    let logged = paths
        .events
        .try_exists()
        .with_context(|| format!("look up {}", paths.events.display()))?;
    if !logged {
        return Ok(None);
    }
    let claimed = claim(paths, consumer, None, None)?;
    if claimed.is_some() && consumer == COLLECT_CONSUMER {
        crate::daemon::archive_collected(paths)?;
    }
    Ok(claimed)
}

/// Settle `consumer`'s pending result without the consumer having taken it,
/// recording why: `expired` for one too old to offer, `collected` for one
/// `wait` or explicit collection already took. Returns whether this call
/// settled it.
pub fn settle(paths: &RunPaths, consumer: &str, reason: &str) -> Result<bool> {
    let logged = paths
        .events
        .try_exists()
        .with_context(|| format!("look up {}", paths.events.display()))?;
    Ok(logged && claim(paths, consumer, Some(reason), None)?.is_some())
}

/// The data of an `acknowledged` event. A `reason` marks a result settled
/// for the consumer without the consumer taking it.
fn acknowledgement(consumer: &str, through_seq: u64, reason: Option<&str>) -> Value {
    let mut data = json!({"consumer": consumer, "through_seq": through_seq});
    if let Some(reason) = reason {
        data["reason"] = json!(reason);
    }
    data
}

/// Check that `consumer` is pending and append its acknowledgement under one
/// hold of the lifecycle lock, so of concurrent claims exactly one appends.
fn claim(
    paths: &RunPaths,
    consumer: &str,
    reason: Option<&str>,
    deadline: Option<Instant>,
) -> Result<Option<RunEvent>> {
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), deadline)?;
    let events = transition(paths, None, false, deadline, Fold::Whole)?.0;
    let Some(terminal) = pending_in(&events, consumer) else {
        return Ok(None);
    };
    #[cfg(test)]
    tests::pause_after_pending_check();
    transition(
        paths,
        Some((
            "acknowledged",
            acknowledgement(consumer, terminal.seq, reason),
        )),
        false,
        deadline,
        Fold::Resumed,
    )?;
    Ok(Some(terminal))
}

/// `acknowledge` for callers whose output must not depend on the event log.
/// Returns whether this call claimed the acknowledgement.
pub fn acknowledge_best_effort(paths: &RunPaths, consumer: &str) -> bool {
    if consumer == COLLECT_CONSUMER
        && paths
            .read_meta()
            .ok()
            .is_some_and(|meta| meta.codex_daemon.is_some())
    {
        return matches!(acknowledge(paths, consumer), Ok(Some(_)));
    }
    if !paths.events.exists() {
        return false;
    }
    let mut claimed = false;
    best_effort(paths, || {
        claimed = claim(paths, consumer, None, Some(Instant::now() + LOCK_WAIT))?.is_some();
        Ok(())
    });
    claimed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_consumer_is_a_kind_and_an_id_that_may_hold_colons() {
        let consumer = Consumer::parse("t3:thread:delegated-task:one").unwrap();
        assert_eq!(consumer.kind, "t3");
        assert_eq!(consumer.id, "thread:delegated-task:one");
        assert_eq!(consumer.to_string(), "t3:thread:delegated-task:one");
        for refused in ["t3", "T3:x", ":x", "t3:", "t 3:x"] {
            assert!(Consumer::parse(refused).is_err(), "{refused}");
        }
        assert!(delivers_to(None, "claude", "s"));
        let claude = Consumer::parse("claude:s").unwrap();
        assert!(delivers_to(Some(&claude), "claude", "s"));
        assert!(!delivers_to(Some(&claude), "codex", "s"));
        assert!(!delivers_to(Some(&consumer), "t3", "s"));
    }
    use std::cell::RefCell;

    thread_local! {
        static AFTER_PENDING_CHECK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    /// Run this thread's armed hook, once, where a claim has found its
    /// consumer pending and has not yet appended.
    pub(super) fn pause_after_pending_check() {
        if let Some(hook) = AFTER_PENDING_CHECK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    fn finished_run(name: &str) -> RunPaths {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/events-unit-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = crate::RunStore::new(&root).paths("one-result").unwrap();
        fs::create_dir_all(&paths.dir).unwrap();
        let line = |seq: u64, kind: &str, data: Value| {
            let mut line = serde_json::to_string(&json!({
                "schema": EVENT_SCHEMA, "handle": "one-result", "seq": seq,
                "id": format!("one-result#{seq}"), "ts": "2026-10-24T12:00:00Z",
                "attempt": 1, "kind": kind, "caller": null, "data": data,
                "synthesized": false,
            }))
            .unwrap();
            line.push('\n');
            line
        };
        fs::write(
            &paths.events,
            [
                line(1, "dispatched", json!({})),
                line(2, "exited", json!({"status": 0, "reason": null, "signal": null, "end_timestamp": "2026-10-24T12:00:00Z"})),
            ]
            .concat(),
        )
        .unwrap();
        paths
    }

    /// Claim: incremental lifecycle reads reject a record above four MiB.
    /// Rejects unbounded event reads even when the payload is valid JSON.
    #[test]
    fn incremental_event_records_keep_the_four_mib_bound() {
        let paths = finished_run("oversized-record");
        let first = fs::read_to_string(&paths.events)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_owned();
        let mut row: Value = serde_json::from_str(&first).unwrap();
        row["data"] = json!({"note":"x".repeat(4 * 1024 * 1024)});
        fs::write(&paths.events, format!("{row}\n")).unwrap();
        let result = RecordedCursor::default().read(&paths, false);
        assert!(result.is_err(), "an event above four MiB was accepted");
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("event record exceeds its read bound"));
    }

    /// Claim: a matching result-bearing checkpoint is refolded from the log.
    /// Rejects reuse of a valid cache that would copy stale text into state.
    #[test]
    fn checkpoint_with_result_fields_is_refolded() {
        let paths = finished_run("result-bearing-checkpoint");
        Log::whole(&paths).unwrap().save(&paths).unwrap();
        assert!(
            Log::from_checkpoint(&paths).is_some(),
            "fixture checkpoint is not reusable"
        );
        let checkpoint = checkpoint_path(&paths);
        let mut saved: Value = serde_json::from_slice(&fs::read(&checkpoint).unwrap()).unwrap();
        saved["state"]["exit"]["message"] = json!("stale checkpoint copy");
        saved["state"]["exit"]["message_unreadable"] =
            json!({"state":"failed","reason":"old lookup failed"});
        fs::write(checkpoint, saved.to_string()).unwrap();
        assert!(
            Log::from_checkpoint(&paths).is_none(),
            "result-bearing checkpoint was reused"
        );
        let resumed = Log::resumed(&paths).unwrap();
        assert!(resumed.state.exit.unwrap().get("message").is_none());
    }

    /// Run `test` on its own thread and fail if it outlasts its bound.
    fn bounded(test: impl FnOnce() + Send + 'static) {
        let (done, finished) = std::sync::mpsc::channel();
        let runner = std::thread::spawn(move || {
            test();
            let _ = done.send(());
        });
        match finished.recv_timeout(Duration::from_secs(30)) {
            Ok(()) => runner.join().unwrap(),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(runner.join().unwrap_err())
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("the race did not finish within its bound")
            }
        }
    }

    fn acknowledgements(paths: &RunPaths) -> usize {
        read_recorded(paths)
            .unwrap()
            .iter()
            .filter(|event| event.kind == "acknowledged")
            .count()
    }

    /// Run `first` with a competing `second` started at the moment `first`
    /// has found the consumer pending: at once when the lifecycle lock is
    /// free, otherwise on a thread that waits for it. No step depends on
    /// timing.
    fn race<T: Send + 'static>(
        paths: &RunPaths,
        first: impl FnOnce() -> T,
        second: impl FnOnce() -> T + Send + 'static,
    ) -> (T, T) {
        let lock_path = paths.dir.join(".lifecycle.lock");
        let outcome = std::rc::Rc::new(RefCell::new(None));
        let slot = outcome.clone();
        AFTER_PENDING_CHECK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let free = lock(&lock_path, Some(Instant::now())).is_ok();
                let competitor = std::thread::spawn(second);
                *slot.borrow_mut() = Some(if free {
                    Ok(competitor.join().unwrap())
                } else {
                    Err(competitor)
                });
            }));
        });
        let first = first();
        let second = match outcome
            .borrow_mut()
            .take()
            .expect("the claim checked pending")
        {
            Ok(second) => second,
            Err(competitor) => competitor.join().unwrap(),
        };
        (first, second)
    }

    /// Claim: of two acknowledgements of one pending result, both racing
    /// past the pending check, exactly one claims it and one acknowledged
    /// event is written. Rejects a check and an append under separate locks,
    /// which lets both claim and duplicates the record.
    #[test]
    fn concurrent_acknowledgements_claim_a_result_once() {
        bounded(concurrent_acknowledgements);
    }

    fn concurrent_acknowledgements() {
        let paths = finished_run("strict");
        let other = paths.clone();
        let (first, second) = race(
            &paths,
            || acknowledge(&paths, "codex-hook").unwrap().is_some(),
            move || acknowledge(&other, "codex-hook").unwrap().is_some(),
        );
        assert_eq!(acknowledgements(&paths), 1);
        assert_eq!((first, second), (true, false));
        let _ = fs::remove_dir_all(paths.dir.parent().unwrap().parent().unwrap());
    }

    /// Claim: the best-effort acknowledgement claims a result once under the
    /// same race. Rejects a best-effort path that reports both callers as
    /// the one that took the result.
    #[test]
    fn concurrent_best_effort_acknowledgements_claim_a_result_once() {
        bounded(concurrent_best_effort_acknowledgements);
    }

    fn concurrent_best_effort_acknowledgements() {
        let paths = finished_run("best-effort");
        let other = paths.clone();
        let (first, second) = race(
            &paths,
            || acknowledge_best_effort(&paths, "codex-hook"),
            move || acknowledge_best_effort(&other, "codex-hook"),
        );
        assert_eq!(acknowledgements(&paths), 1);
        assert_eq!((first, second), (true, false));
        let _ = fs::remove_dir_all(paths.dir.parent().unwrap().parent().unwrap());
    }
}
