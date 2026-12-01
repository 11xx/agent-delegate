use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::status::{
    locate_session_file_bounded, locate_session_file_for_drain, SessionFileObservation,
};
use crate::{extract_codex_session_id, RunPaths};

pub const DEFAULT_STALL_AFTER: u64 = 600;
pub fn default_stall_after() -> u64 {
    DEFAULT_STALL_AFTER
}
const MAX_LINE: usize = 1024 * 1024;
/// Codex prints its `session id:` header at startup, so discovery reads only
/// this much of the run log.
const CODEX_HEADER_BYTES: u64 = 64 * 1024;
const DISCOVERY_FIRST_DELAY: Duration = Duration::from_millis(100);
const DISCOVERY_MAX_DELAY: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Activity {
    pub data: Value,
}

impl Activity {
    fn new(kind: &str, record: &Value) -> Self {
        let mut data = json!({"type": kind});
        if let Some(ts) = record
            .get("timestamp")
            .and_then(Value::as_str)
            .filter(|ts| ts.len() <= 50 && DateTime::parse_from_rfc3339(ts).is_ok())
        {
            data["source_ts"] = json!(ts);
        }
        Self { data }
    }

    fn tool(mut self, name: Option<&str>, call_id: Option<&str>) -> Self {
        if let Some(name) = name {
            self.data["tool"] = json!(bounded(name));
            self.data["summary"] = json!(bounded(&format!("{name} call")));
        }
        if let Some(id) = call_id {
            self.data["call_id"] = json!(bounded(id));
        }
        self
    }

    fn message(mut self, text: Option<&str>) -> Self {
        if let Some(text) = text {
            // Bound before sanitizing so previews cannot scan an entire message.
            self.data["summary"] = json!(bounded(&crate::exchange::collapse(&bounded(text))));
        }
        self
    }
}

fn bounded(value: &str) -> String {
    value.chars().take(200).collect()
}

fn usage(input: &Value, cached: &str, output: &str, input_key: &str) -> Option<Value> {
    Some(json!({
        "input": input.get(input_key)?.as_u64()?,
        "cached_input": input.get(cached).and_then(Value::as_u64).unwrap_or(0),
        "output": input.get(output).and_then(Value::as_u64).unwrap_or(0)
    }))
}

pub fn normalize(backend: &str, line: &str) -> Vec<Activity> {
    let Ok(record) = serde_json::from_str::<Value>(line) else {
        return Vec::new();
    };
    let mut result = Vec::new();
    match backend {
        "claude" => match record["type"].as_str() {
            Some("assistant") => {
                let Some(blocks) = record.pointer("/message/content").and_then(Value::as_array)
                else {
                    return result;
                };
                for block in blocks {
                    match block["type"].as_str() {
                        Some("tool_use") => result.push(
                            Activity::new("tool-call", &record)
                                .tool(block["name"].as_str(), block["id"].as_str()),
                        ),
                        Some("text") => result.push(
                            Activity::new("message", &record).message(block["text"].as_str()),
                        ),
                        _ => {}
                    }
                }
                if let Some(tokens) = record.pointer("/message/usage").and_then(|u| {
                    usage(
                        u,
                        "cache_read_input_tokens",
                        "output_tokens",
                        "input_tokens",
                    )
                }) {
                    let mut event = Activity::new("usage", &record);
                    event.data["tokens"] = tokens;
                    result.push(event);
                }
            }
            Some("user") => {
                if let Some(blocks) = record.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        if block["type"] == "tool_result" {
                            result.push(
                                Activity::new("tool-result", &record)
                                    .tool(None, block["tool_use_id"].as_str()),
                            );
                        }
                    }
                }
            }
            Some("result") => result.push(Activity::new("turn-end", &record)),
            Some("system") if record["subtype"] == "init" => {
                result.push(Activity::new("turn-start", &record))
            }
            _ => {}
        },
        "codex" => {
            let payload = &record["payload"];
            match (record["type"].as_str(), payload["type"].as_str()) {
                (Some("event_msg"), Some("task_started" | "turn_started")) => {
                    result.push(Activity::new("turn-start", &record))
                }
                (Some("event_msg"), Some("task_complete" | "turn_complete")) => {
                    result.push(Activity::new("turn-end", &record))
                }
                (Some("event_msg"), Some("token_count")) => {
                    if let Some(tokens) = payload.pointer("/info/last_token_usage").and_then(|u| {
                        usage(u, "cached_input_tokens", "output_tokens", "input_tokens")
                    }) {
                        let mut event = Activity::new("usage", &record);
                        event.data["tokens"] = tokens;
                        result.push(event);
                    }
                }
                (Some("response_item"), Some("function_call" | "custom_tool_call")) => result.push(
                    Activity::new("tool-call", &record)
                        .tool(payload["name"].as_str(), payload["call_id"].as_str()),
                ),
                (
                    Some("response_item"),
                    Some("function_call_output" | "custom_tool_call_output"),
                ) => result.push(
                    Activity::new("tool-result", &record).tool(None, payload["call_id"].as_str()),
                ),
                (Some("response_item"), Some("message")) if payload["role"] == "assistant" => {
                    let text = payload["content"]
                        .as_array()
                        .and_then(|blocks| blocks.iter().find_map(|block| block["text"].as_str()));
                    result.push(Activity::new("message", &record).message(text))
                }
                _ => {}
            }
        }
        "pi" if record["type"] == "message" => {
            let message = &record["message"];
            if message["role"] == "user" {
                result.push(Activity::new("turn-start", &record));
            }
            if message["role"] == "toolResult" {
                result.push(
                    Activity::new("tool-result", &record)
                        .tool(message["toolName"].as_str(), message["toolCallId"].as_str()),
                );
            }
            if message["role"] == "assistant" {
                if let Some(blocks) = message["content"].as_array() {
                    for block in blocks {
                        match block["type"].as_str() {
                            Some("toolCall") => result.push(
                                Activity::new("tool-call", &record)
                                    .tool(block["name"].as_str(), block["id"].as_str()),
                            ),
                            Some("text") => result.push(
                                Activity::new("message", &record).message(block["text"].as_str()),
                            ),
                            _ => {}
                        }
                    }
                }
                if let Some(tokens) = usage(&message["usage"], "cacheRead", "output", "input") {
                    let mut event = Activity::new("usage", &record);
                    event.data["tokens"] = tokens;
                    result.push(event);
                }
                if message["stopReason"] == "stop" {
                    result.push(Activity::new("turn-end", &record));
                }
            }
        }
        "antigravity" => match record["event"].as_str() {
            Some("init") => result.push(Activity::new("turn-start", &record)),
            Some("result") => {
                if let Some(tokens) = record
                    .pointer("/result/usage")
                    .and_then(|u| usage(u, "cache_read_tokens", "output_tokens", "input_tokens"))
                {
                    let mut event = Activity::new("usage", &record);
                    event.data["tokens"] = tokens;
                    result.push(event);
                }
                result.push(Activity::new("turn-end", &record));
            }
            Some("step_update") => {
                let step = &record["step_update"];
                let step_id = step["step_index"].as_u64().map(|idx| idx.to_string());
                match (step["step_type"].as_str(), step["state"].as_str()) {
                    (Some("tool"), Some("ACTIVE")) => result.push(
                        Activity::new("tool-call", &record)
                            .tool(step["tool_name"].as_str(), step_id.as_deref()),
                    ),
                    (Some("tool"), Some("DONE")) => result.push(
                        Activity::new("tool-result", &record)
                            .tool(step["tool_name"].as_str(), step_id.as_deref()),
                    ),
                    (Some("agent_response"), state) => {
                        if let Some(delta) = step["text_delta"].as_str().filter(|s| !s.is_empty()) {
                            result.push(Activity::new("message", &record).message(Some(delta)));
                        }
                        if state == Some("DONE") {
                            if let Some(tokens) = step.get("usage").and_then(|u| {
                                usage(u, "cache_read_tokens", "output_tokens", "input_tokens")
                            }) {
                                let mut event = Activity::new("usage", &record);
                                event.data["tokens"] = tokens;
                                result.push(event);
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        },
        _ => {}
    }
    result
}

/// Tool calls still waiting for their result, oldest first.
#[derive(Default)]
struct OpenCalls {
    calls: Vec<OpenCall>,
    next_id: u64,
}

struct OpenCall {
    id: u64,
    activity: Activity,
    since: DateTime<Utc>,
}

impl OpenCalls {
    /// Pair a result with its call by `call_id`, or with the oldest call when
    /// the result names none. A turn boundary closes every call.
    fn observe(&mut self, activity: &Activity, now: DateTime<Utc>) {
        match activity.data["type"].as_str() {
            Some("tool-call") => {
                self.calls.push(OpenCall {
                    id: self.next_id,
                    activity: activity.clone(),
                    since: now,
                });
                self.next_id += 1;
            }
            Some("tool-result") => {
                let index = match activity.data.get("call_id") {
                    Some(id) => self
                        .calls
                        .iter()
                        .position(|call| call.activity.data.get("call_id") == Some(id)),
                    None => (!self.calls.is_empty()).then_some(0),
                };
                if let Some(index) = index {
                    self.calls.remove(index);
                }
            }
            Some("turn-start" | "turn-end") => self.calls.clear(),
            _ => {}
        }
    }

    fn oldest(&self) -> Option<&OpenCall> {
        self.calls.first()
    }

    fn is_open(&self, id: u64) -> bool {
        self.calls.iter().any(|call| call.id == id)
    }
}

#[derive(Serialize, Deserialize)]
struct CodexActivityBoundary {
    schema: String,
    thread_id: String,
    path: Option<PathBuf>,
    offset: u64,
    turn_id: Option<String>,
    /// Why the thread's start position is not known; its readers estimate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unavailable: Option<String>,
}

fn codex_boundary(paths: &RunPaths) -> anyhow::Result<CodexActivityBoundary> {
    let boundary: CodexActivityBoundary = serde_json::from_slice(&std::fs::read(
        paths.dir.join("codex-activity-boundary.json"),
    )?)?;
    anyhow::ensure!(
        boundary.schema == "agent-delegate-codex-activity-boundary/1",
        "unsupported Codex activity boundary"
    );
    Ok(boundary)
}

/// Capture the confirmed thread's rollout position before sending its brief.
pub(crate) fn prepare_codex_thread(
    paths: &RunPaths,
    meta: &crate::RunMeta,
    rollout: Option<&str>,
) -> anyhow::Result<()> {
    let located = match rollout.map(PathBuf::from).filter(|path| path.is_absolute()) {
        Some(path) => match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => SessionFileObservation::Found {
                path,
                age_secs: None,
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                SessionFileObservation::Missing { expected: path }
            }
            _ => SessionFileObservation::Unavailable {
                detail: "confirmed rollout is not a readable regular file".into(),
            },
        },
        None => locate_session_file_bounded(meta),
    };
    capture_codex_thread(paths, meta, located)
}

pub(crate) fn capture_codex_thread(
    paths: &RunPaths,
    meta: &crate::RunMeta,
    located: SessionFileObservation,
) -> anyhow::Result<()> {
    let mut unavailable = None;
    let path = match located {
        SessionFileObservation::Found { path, .. } => Some(path),
        // A new thread has no earlier turns to skip.
        SessionFileObservation::Unavailable { .. } if meta.mode == crate::RunMode::Run => None,
        SessionFileObservation::Missing { .. } | SessionFileObservation::NotApplicable => None,
        // A continued thread whose recording could not be looked up may hold
        // earlier turns, so its start position is unknown rather than zero.
        SessionFileObservation::Unavailable { detail } => {
            unavailable = Some(format!(
                "the thread's start position could not be captured: {detail}"
            ));
            None
        }
    };
    let offset = path
        .as_ref()
        .map(std::fs::metadata)
        .transpose()?
        .map_or(0, |meta| meta.len());
    let boundary = CodexActivityBoundary {
        schema: "agent-delegate-codex-activity-boundary/1".into(),
        thread_id: meta
            .session_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("Codex thread has no confirmed identity"))?,
        path,
        offset,
        turn_id: None,
        unavailable,
    };
    crate::store::write_json_atomic(&paths.dir.join("codex-activity-boundary.json"), &boundary)
}

pub(crate) fn start_codex_turn(
    paths: &RunPaths,
    turn: &crate::codex::LiveTurn,
) -> anyhow::Result<()> {
    let mut boundary = codex_boundary(paths)?;
    anyhow::ensure!(
        boundary.thread_id == turn.thread_id,
        "Codex turn belongs to another thread"
    );
    boundary.turn_id = Some(turn.turn_id.clone());
    crate::store::write_json_atomic(&paths.dir.join("codex-activity-boundary.json"), &boundary)
}

pub struct Tailer {
    backend: String,
    path: Option<PathBuf>,
    session_id: Option<String>,
    next_discovery: Instant,
    discovery_delay: Duration,
    offset: u64,
    pending: Vec<u8>,
    usage: Option<Activity>,
    usage_emitted: bool,
    open_calls: OpenCalls,
    stalled: Option<u64>,
    stall_after: u64,
    stopping: Option<Arc<AtomicBool>>,
    codex_boundary: Option<CodexActivityBoundary>,
    codex_in_turn: bool,
    finishing: bool,
    /// Whether a Claude run's session is recorded.
    claude_identified: bool,
    /// How far an unidentified Claude run's log has been read for its
    /// `init` line, and the line read so far without its end.
    claude_scanned: u64,
    claude_partial: Vec<u8>,
}

impl Tailer {
    pub fn new(backend: &str, stall_after: u64) -> Self {
        Self {
            backend: backend.into(),
            path: None,
            session_id: None,
            next_discovery: Instant::now(),
            discovery_delay: DISCOVERY_FIRST_DELAY,
            offset: 0,
            pending: Vec::new(),
            usage: None,
            usage_emitted: false,
            open_calls: OpenCalls::default(),
            stalled: None,
            stall_after,
            stopping: None,
            codex_boundary: None,
            codex_in_turn: false,
            finishing: false,
            claude_identified: false,
            claude_scanned: 0,
            claude_partial: Vec::new(),
        }
    }

    pub fn stop_flag(&mut self, stopping: Arc<AtomicBool>) {
        self.stopping = Some(stopping);
    }

    /// Locate the backend session file, backing off exponentially while it is
    /// absent so a store that never receives it costs a lookup every few
    /// seconds rather than every poll.
    fn source(&mut self, paths: &RunPaths) -> Option<PathBuf> {
        if let Some(meta) = paths.read_meta().ok().filter(crate::codex::is_app_server) {
            let boundary = codex_boundary(paths).ok()?;
            if meta.session_id.as_deref() != Some(&boundary.thread_id) || boundary.turn_id.is_none()
            {
                return None;
            }
            if self.codex_boundary.as_ref().is_none_or(|cached| {
                cached.thread_id != boundary.thread_id || cached.turn_id != boundary.turn_id
            }) {
                self.session_id = Some(boundary.thread_id.clone());
                self.codex_boundary = Some(boundary);
                self.path = self
                    .codex_boundary
                    .as_ref()
                    .and_then(|boundary| boundary.path.clone())
                    .filter(|path| path.is_file());
                self.codex_in_turn = false;
                self.next_discovery = Instant::now();
            }
        }
        if let Some(path) = &self.path {
            if path.is_file() {
                return Some(path.clone());
            }
        }
        if matches!(self.backend.as_str(), "claude" | "antigravity") {
            return Some(paths.log.clone());
        }
        let now = Instant::now();
        if now < self.next_discovery {
            return None;
        }
        let found = self.discover(paths);
        if found.is_some() {
            self.discovery_delay = DISCOVERY_FIRST_DELAY;
        } else {
            self.next_discovery = now + self.discovery_delay;
            self.discovery_delay = (self.discovery_delay * 2).min(DISCOVERY_MAX_DELAY);
        }
        found
    }

    fn discover(&mut self, paths: &RunPaths) -> Option<PathBuf> {
        let mut meta = paths.read_meta().ok()?;
        if meta.session_id.is_none() && self.backend == "codex" {
            if self.session_id.is_none() {
                self.session_id = codex_header_session_id(paths);
            }
            meta.session_id = self.session_id.clone();
        }
        let observation = if self.finishing {
            locate_session_file_for_drain(&meta)
        } else {
            locate_session_file_bounded(&meta)
        };
        match observation {
            SessionFileObservation::Found { path, .. } => Some(path),
            _ => None,
        }
    }

    pub fn poll(&mut self, paths: &RunPaths) {
        if self.backend == "opencode" {
            return;
        }
        if matches!(self.backend.as_str(), "claude" | "antigravity") && !self.claude_identified {
            self.identify_claude(paths);
        }
        let Some(path) = self.source(paths) else {
            self.check_stall(paths);
            return;
        };
        if self.path.as_ref() != Some(&path) {
            let offset = match &self.codex_boundary {
                Some(boundary) if boundary.path.as_ref() == Some(&path) => boundary.offset,
                Some(_) => 0,
                None if matches!(self.backend.as_str(), "claude" | "antigravity") => 0,
                None => match crate::exchange::activity_start(paths, &path) {
                    Ok(offset) => offset,
                    Err(_) => return,
                },
            };
            self.path = Some(path.clone());
            self.offset = offset;
            self.pending.clear();
        }
        let Ok(mut file) = File::open(&path) else {
            self.check_stall(paths);
            return;
        };
        if file.metadata().is_ok_and(|m| m.len() < self.offset) {
            self.codex_in_turn = false;
            self.pending.clear();
            return;
        }
        if file.seek(SeekFrom::Start(self.offset)).is_err() {
            return;
        }
        let limit = if matches!(self.backend.as_str(), "claude" | "antigravity") {
            MAX_LINE as u64
        } else {
            match crate::exchange::activity_end(paths, &path) {
                Ok(end) => end.map_or(MAX_LINE as u64, |end| {
                    end.saturating_sub(self.offset).min(MAX_LINE as u64)
                }),
                // Another run's span may overlap this one, so nothing is read
                // until its start can be established.
                Err(_) => return,
            }
        };
        let mut bytes = Vec::new();
        if file.take(limit).read_to_end(&mut bytes).is_err() {
            return;
        }
        self.offset += bytes.len() as u64;
        self.pending.extend(bytes);
        while let Some(end) = self.pending.iter().position(|b| *b == b'\n') {
            let line = self.pending.drain(..=end).collect::<Vec<_>>();
            if line.len() > MAX_LINE {
                continue;
            }
            if let Ok(line) = std::str::from_utf8(&line) {
                let mut ends_turn = false;
                if let Some(boundary) = &self.codex_boundary {
                    let Ok(record) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    if record["type"] == "event_msg" {
                        let payload = &record["payload"];
                        if matches!(
                            payload["type"].as_str(),
                            Some("task_started" | "turn_started")
                        ) {
                            self.codex_in_turn =
                                payload["turn_id"].as_str() == boundary.turn_id.as_deref();
                        }
                        ends_turn = matches!(
                            payload["type"].as_str(),
                            Some("task_complete" | "turn_complete")
                        ) && payload["turn_id"].as_str() == boundary.turn_id.as_deref();
                    }
                    if !self.codex_in_turn {
                        continue;
                    }
                }
                for activity in normalize(&self.backend, line) {
                    self.record(paths, activity);
                }
                if ends_turn {
                    self.codex_in_turn = false;
                }
            }
        }
        if self.pending.len() > MAX_LINE {
            self.pending.clear();
        }
        self.check_stall(paths);
    }

    pub fn finish(&mut self, paths: &RunPaths) {
        self.finishing = true;
        self.next_discovery = Instant::now();
        loop {
            let before = self.offset;
            self.poll(paths);
            let remaining = self
                .path
                .as_ref()
                .and_then(|path| std::fs::metadata(path).ok())
                .is_some_and(|meta| self.offset < meta.len());
            if self.offset == before || !remaining {
                break;
            }
        }
        self.flush_usage(paths);
        self.finishing = false;
    }

    fn flush_usage(&mut self, paths: &RunPaths) {
        if let Some(usage) = self.usage.take() {
            crate::events::emit_best_effort(paths, "activity", usage.data);
        }
    }

    fn record(&mut self, paths: &RunPaths, activity: Activity) {
        let kind = activity.data["type"].as_str().unwrap_or_default();
        if kind == "usage" {
            if !self.usage_emitted {
                self.usage = Some(activity);
            }
            return;
        }
        if kind == "turn-end" {
            self.flush_usage(paths);
            self.usage_emitted = true;
        }
        if kind == "turn-start" {
            self.flush_usage(paths);
            self.usage_emitted = false;
        }
        self.open_calls.observe(&activity, Utc::now());
        if self.stalled.is_some_and(|id| !self.open_calls.is_open(id)) {
            crate::events::emit_best_effort(
                paths,
                "stall-cleared",
                json!({"signal":"unanswered-tool-call"}),
            );
            self.stalled = None;
        }
        crate::events::emit_best_effort(paths, "activity", activity.data);
    }

    fn check_stall(&mut self, paths: &RunPaths) {
        if self.stalled.is_some()
            || self
                .stopping
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return;
        }
        let Some(OpenCall {
            id,
            activity: call,
            since,
        }) = self.open_calls.oldest()
        else {
            return;
        };
        let age = (Utc::now() - *since).num_seconds().max(0) as u64;
        if age < self.stall_after {
            return;
        }
        crate::events::emit_best_effort(
            paths,
            "stalled",
            json!({
                "signal": "unanswered-tool-call",
                "tool": call.data.get("tool"),
                "summary": call.data.get("summary"),
                "since": since.to_rfc3339(),
                "age_secs": age
            }),
        );
        self.stalled = Some(*id);
    }
}

fn codex_header_session_id(paths: &RunPaths) -> Option<String> {
    header_session_id(paths, extract_codex_session_id)
}

/// The session `extract` finds in the head of the run's log.
fn header_session_id(paths: &RunPaths, extract: fn(&str) -> Option<String>) -> Option<String> {
    let mut head = Vec::new();
    File::open(&paths.log)
        .ok()?
        .take(CODEX_HEADER_BYTES)
        .read_to_end(&mut head)
        .ok()?;
    extract(&String::from_utf8_lossy(&head))
}

impl Tailer {
    /// Record a Claude run's session once its stream's `init` line names it,
    /// so its exchange can be read while it runs rather than from its exit.
    /// Recording it emits `executor-identified` and binds an Arc dispatch.
    fn identify_claude(&mut self, paths: &RunPaths) {
        let Ok(meta) = paths.read_meta() else {
            return;
        };
        if meta.session_id.is_some() {
            self.claude_identified = true;
            return;
        }
        let Some(id) = self.scan_claude_log(paths) else {
            return;
        };
        let recorded = paths.modify_meta(|meta| {
            if meta.session_id.is_none() {
                meta.session_id = Some(id);
            }
        });
        self.claude_identified = recorded.is_ok();
    }
}

impl Tailer {
    /// The session an unidentified Claude run's `init` line names, reading
    /// its log forward from where the last call stopped, one whole line at
    /// a time.
    fn scan_claude_log(&mut self, paths: &RunPaths) -> Option<String> {
        let mut file = File::open(&paths.log).ok()?;
        file.seek(SeekFrom::Start(self.claude_scanned)).ok()?;
        let mut fresh = Vec::new();
        file.read_to_end(&mut fresh).ok()?;
        self.claude_scanned += fresh.len() as u64;
        self.claude_partial.extend_from_slice(&fresh);
        let complete = self
            .claude_partial
            .iter()
            .rposition(|byte| *byte == b'\n')?
            + 1;
        let lines: Vec<u8> = self.claude_partial.drain(..complete).collect();
        let text = String::from_utf8_lossy(&lines);
        if self.backend == "antigravity" {
            crate::extract_antigravity_session_id(&text)
        } else {
            crate::extract_claude_session_id(&text)
        }
    }
}

/// Return live unanswered-tool-call evidence from the folded event state.
pub fn active_stall(paths: &RunPaths) -> Option<(String, u64)> {
    let (tool, age, _) = active_stall_with_identity(paths)?;
    Some((tool, age))
}

/// Return live unanswered-tool-call evidence and its retained episode identity.
pub fn active_stall_with_identity(paths: &RunPaths) -> Option<(String, u64, String)> {
    let state: crate::events::RunState =
        serde_json::from_slice(&std::fs::read(&paths.state).ok()?).ok()?;
    if state.terminal.is_some() {
        return None;
    }
    let stall = state.stall?;
    if stall["signal"] != "unanswered-tool-call" {
        return None;
    }
    let since_identity = stall["since"].as_str()?.to_owned();
    let since = DateTime::parse_from_rfc3339(&since_identity).ok()?;
    let age = (Utc::now() - since.with_timezone(&Utc))
        .num_seconds()
        .max(0) as u64;
    Some((
        stall["tool"].as_str().unwrap_or("tool").to_owned(),
        age,
        since_identity,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn test_paths() -> RunPaths {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/activity-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        RunPaths::from_dir("activity".to_owned(), dir)
    }

    #[test]
    fn missing_session_file_discovery_backs_off() {
        let paths = test_paths();
        let mut tailer = Tailer::new("codex", DEFAULT_STALL_AFTER);

        let before = Instant::now();
        assert_eq!(tailer.source(&paths), None);
        let next = tailer.next_discovery;
        assert!(next > before);
        assert_eq!(tailer.discovery_delay, DISCOVERY_FIRST_DELAY * 2);

        assert_eq!(tailer.source(&paths), None);
        assert_eq!(tailer.next_discovery, next, "no lookup before the backoff");

        for _ in 0..16 {
            tailer.next_discovery = Instant::now();
            tailer.source(&paths);
        }
        assert_eq!(tailer.discovery_delay, DISCOVERY_MAX_DELAY);
    }

    fn call(kind: &str, tool: Option<&str>, call_id: Option<&str>) -> Activity {
        Activity::new(kind, &Value::Null).tool(tool, call_id)
    }

    #[test]
    fn stall_follows_the_oldest_unanswered_parallel_call() {
        let paths = test_paths();
        let mut tailer = Tailer::new("codex", 0);

        tailer.record(&paths, call("tool-call", Some("read"), Some("a")));
        tailer.record(&paths, call("tool-call", Some("shell"), Some("b")));
        tailer.check_stall(&paths);
        let first = tailer.stalled;
        assert!(first.is_some());
        assert_eq!(
            tailer.open_calls.oldest().unwrap().activity.data["call_id"],
            "a"
        );

        tailer.record(&paths, call("tool-result", None, Some("b")));
        assert_eq!(
            tailer.stalled, first,
            "another call's result keeps the stall"
        );
        tailer.record(&paths, call("message", None, None));
        assert_eq!(tailer.stalled, first, "other activity keeps the stall");

        tailer.record(&paths, call("tool-result", None, Some("a")));
        assert_eq!(tailer.stalled, None);
        assert!(tailer.open_calls.oldest().is_none());
    }

    #[test]
    fn stall_moves_to_the_next_open_call_when_the_oldest_is_answered() {
        let paths = test_paths();
        let mut tailer = Tailer::new("claude", 0);

        tailer.record(&paths, call("tool-call", Some("read"), Some("a")));
        tailer.record(&paths, call("tool-call", Some("shell"), Some("b")));
        tailer.check_stall(&paths);
        tailer.record(&paths, call("tool-result", None, Some("a")));
        assert_eq!(tailer.stalled, None);

        tailer.check_stall(&paths);
        assert!(tailer.stalled.is_some());
        assert_eq!(
            tailer.open_calls.oldest().unwrap().activity.data["call_id"],
            "b"
        );
    }

    #[test]
    fn unidentified_results_and_turn_boundaries_close_calls() {
        let mut open = OpenCalls::default();
        let now = Utc::now();
        open.observe(&call("tool-call", Some("read"), None), now);
        open.observe(&call("tool-call", Some("shell"), Some("b")), now);
        open.observe(&call("tool-result", None, None), now);
        assert_eq!(open.oldest().unwrap().activity.data["call_id"], "b");
        open.observe(&call("tool-result", None, Some("unknown")), now);
        assert!(open.oldest().is_some());
        open.observe(&call("turn-end", None, None), now);
        assert!(open.oldest().is_none());
    }

    #[test]
    fn codex_session_id_is_read_from_the_log_head() {
        let paths = test_paths();
        let id = "0199a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
        std::fs::write(&paths.log, format!("OpenAI Codex\nsession id: {id}\n")).unwrap();
        assert_eq!(codex_header_session_id(&paths).as_deref(), Some(id));

        let late = format!(
            "{}\nsession id: {id}\n",
            "x".repeat(CODEX_HEADER_BYTES as usize)
        );
        std::fs::write(&paths.log, late).unwrap();
        assert_eq!(codex_header_session_id(&paths), None);
    }
}
