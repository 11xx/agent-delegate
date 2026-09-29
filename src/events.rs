use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::{ExitRecord, RunMeta, RunPaths};

pub const EVENT_SCHEMA: &str = "agent-delegate-run-event/1";
pub const STATE_SCHEMA: &str = "agent-delegate-run-state/1";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static REPORTED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn best_effort(paths: &RunPaths, operation: impl FnOnce() -> Result<()>) {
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
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || {
        let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), true)?;
        transition(paths, Some((kind, data)), false, true).map(|_| ())
    })
}

pub(crate) fn terminal_best_effort(paths: &RunPaths, kind: &str, exit: &ExitRecord) {
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || {
        transition(paths, Some((kind, exit_data(paths, exit))), false, true).map(|_| ())
    })
}

pub(crate) fn backfill_best_effort(paths: &RunPaths) {
    if !paths.events.exists() {
        return;
    }
    best_effort(paths, || {
        let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), true)?;
        transition(paths, None, false, true).map(|_| ())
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
    pub fn fold(handle: &str, events: &[RunEvent]) -> Result<Self> {
        let mut state = Self {
            schema: STATE_SCHEMA.into(),
            handle: handle.into(),
            last_seq: 0,
            terminal: None,
            caller: None,
            dispatch: None,
            child_pid: None,
            process_group: None,
            supervisor_pid: None,
            executor_id: None,
            first_output: None,
            stall: None,
            exit: None,
            rerouted_from: None,
            rerouted_to: None,
        };
        for event in events {
            if event.schema != EVENT_SCHEMA
                || event.handle != handle
                || event.seq != state.last_seq + 1
                || event.id != format!("{handle}#{}", event.seq)
                || !event.data.is_object()
            {
                bail!("invalid event sequence for {handle}");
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
                "rerouted" => {
                    state.rerouted_to = event
                        .data
                        .get("to")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                }
                "exit-annotated" => state.exit = Some(event.data.clone()),
                kind if is_terminal(kind) => state.exit = Some(event.data.clone()),
                _ => {}
            }
            if is_terminal(&event.kind) {
                if state.terminal.is_some() {
                    bail!("duplicate terminal event for {handle}");
                }
                state.terminal = Some(event.kind.clone());
            } else if state.terminal.is_some() && is_lifecycle(&event.kind) {
                bail!("lifecycle event after terminal for {handle}");
            }
            state.last_seq = event.seq;
        }
        Ok(state)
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

fn lock(path: &Path, nonblocking: bool) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    let operation = libc::LOCK_EX | if nonblocking { libc::LOCK_NB } else { 0 };
    if unsafe { libc::flock(file.as_raw_fd(), operation) } == -1 {
        return Err(std::io::Error::last_os_error()).context("lock run events");
    }
    Ok(file)
}

fn read_complete(paths: &RunPaths) -> Result<(Vec<RunEvent>, u64)> {
    let bytes = fs::read(&paths.events)?;
    let complete = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |at| at + 1);
    let mut events = Vec::new();
    for line in bytes[..complete]
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        events.push(
            serde_json::from_slice(line)
                .with_context(|| format!("parse {}", paths.events.display()))?,
        );
    }
    RunState::fold(&paths.handle, &events)?;
    Ok((events, complete as u64))
}

fn atomic_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let suffix = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temporary = path.with_extension(format!("tmp-{}-{suffix}", std::process::id()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

fn repair_snapshot(paths: &RunPaths, events: &[RunEvent]) -> Result<RunState> {
    let folded = RunState::fold(&paths.handle, events)?;
    let current = fs::read(&paths.state)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<RunState>(&bytes).ok());
    if current.as_ref() != Some(&folded) {
        atomic_json(&paths.state, &folded)?;
    }
    Ok(folded)
}

pub fn append(paths: &RunPaths, kind: &str, data: Value) -> Result<Option<RunEvent>> {
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), false)?;
    Ok(transition(paths, Some((kind, data)), false, false)?.1)
}

fn exit_data(paths: &RunPaths, exit: &ExitRecord) -> Value {
    json!({"status": exit.status, "reason": exit.reason, "end_timestamp": exit.end_timestamp, "report_path": paths.read_meta().ok().and_then(|meta| meta.report_path)})
}

fn transition(
    paths: &RunPaths,
    request: Option<(&str, Value)>,
    initialize: bool,
    nonblocking: bool,
) -> Result<(Vec<RunEvent>, Option<RunEvent>)> {
    if let Some((_, data)) = &request {
        if !data.is_object() {
            bail!("event data must be an object");
        }
    }
    if !initialize && !paths.events.exists() {
        return Ok((Vec::new(), None));
    }
    let _guard = lock(&paths.dir.join(".events.lock"), nonblocking)?;
    if initialize {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&paths.events)?;
    }
    let (mut events, complete) = read_complete(paths)?;
    let state = repair_snapshot(paths, &events)?;
    let mut planned: Vec<(String, Value, bool)> = Vec::new();
    let request_is_terminal = request.as_ref().is_some_and(|(kind, _)| is_terminal(kind));
    if !initialize && state.terminal.is_none() && !request_is_terminal {
        if let Some(exit) = paths.read_exit_unchecked()? {
            planned.push(("exited".into(), exit_data(paths, &exit), false));
        }
    }
    if let Some((kind, data)) = request {
        planned.push((kind.into(), data, true));
    }
    let mut requested_event = None;
    if !planned.is_empty() {
        let mut file = OpenOptions::new().append(true).open(&paths.events)?;
        if file.metadata()?.len() != complete {
            file.set_len(complete)?;
            file.seek(SeekFrom::End(0))?;
        }
        let meta = paths.read_meta().ok();
        let attempt = paths
            .read_context()
            .ok()
            .flatten()
            .map_or(1, |context| context.attempt);
        for (kind, data, requested) in planned {
            if RunState::fold(&paths.handle, &events)?.terminal.is_some() && is_lifecycle(&kind) {
                continue;
            }
            let seq = events.len() as u64 + 1;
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
            serde_json::to_writer(&mut file, &event)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            events.push(event.clone());
            atomic_json(&paths.state, &RunState::fold(&paths.handle, &events)?)?;
            if requested {
                requested_event = Some(event);
            }
        }
    }
    Ok((events, requested_event))
}

pub fn dispatch(paths: &RunPaths, meta: &RunMeta) -> Result<()> {
    let data = json!({"route": meta.route, "backend": meta.backend, "mode": meta.mode, "parent_handle": meta.parent_handle, "rerouted_from": meta.rerouted_from, "label": meta.label, "repo": meta.repo, "caller": meta.caller, "caller_candidates": meta.caller_candidates, "arc_change": meta.arc.as_ref().and_then(|arc| arc.change.clone())});
    transition(paths, Some(("dispatched", data)), true, false)?;
    Ok(())
}

pub(crate) fn annotated_best_effort(paths: &RunPaths, exit: &ExitRecord) {
    best_effort(paths, || {
        transition(
            paths,
            Some(("exit-annotated", exit_data(paths, exit))),
            false,
            true,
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
        let mut buffer = [0u8; 8192];
        loop {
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
                        } else if matches!(
                            name,
                            b"events.jsonl" | b"exit" | b"state.json" | b"meta.json"
                        ) && event.mask
                            & (libc::IN_CLOSE_WRITE | libc::IN_MOVED_TO | libc::IN_CREATE)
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
                    return Ok(changes);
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
    if !paths.events.exists() {
        return legacy(paths);
    }
    let _lifecycle = lock(&paths.dir.join(".lifecycle.lock"), false)?;
    Ok(transition(paths, None, false, false)?.0)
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
        data: json!({"route": meta.route, "backend": meta.backend, "mode": meta.mode, "parent_handle": meta.parent_handle, "label": meta.label, "repo": meta.repo, "caller": meta.caller, "arc_change": meta.arc.as_ref().and_then(|arc| arc.change.clone())}),
        synthesized: true,
    }];
    if let Some(exit) = paths.read_exit_unchecked()? {
        events.push(RunEvent { schema: EVENT_SCHEMA.into(), handle: paths.handle.clone(), seq: 2, id: format!("{}#2", paths.handle), ts: exit.end_timestamp, attempt, kind: "exited".into(), caller: meta.caller, data: json!({"status": exit.status, "reason": exit.reason, "report_path": meta.report_path}), synthesized: true });
    }
    Ok(events)
}
