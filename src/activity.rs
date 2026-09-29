use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::status::{locate_session_file, SessionFileObservation};
use crate::{extract_codex_session_id, RunPaths};

pub const DEFAULT_STALL_AFTER: u64 = 600;
pub fn default_stall_after() -> u64 {
    DEFAULT_STALL_AFTER
}
const MAX_LINE: usize = 1024 * 1024;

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
                        Some("text") => result.push(Activity::new("message", &record)),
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
                (Some("event_msg"), Some("task_started")) => {
                    result.push(Activity::new("turn-start", &record))
                }
                (Some("event_msg"), Some("task_complete")) => {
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
                    result.push(Activity::new("message", &record))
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
                            Some("text") => result.push(Activity::new("message", &record)),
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
        _ => {}
    }
    result
}

pub struct Tailer {
    backend: String,
    path: Option<PathBuf>,
    offset: u64,
    pending: Vec<u8>,
    usage: Option<Activity>,
    usage_emitted: bool,
    last_call: Option<(Activity, DateTime<Utc>)>,
    stalled: bool,
    stall_after: u64,
    stopping: Option<Arc<AtomicBool>>,
}

impl Tailer {
    pub fn new(backend: &str, stall_after: u64) -> Self {
        Self {
            backend: backend.into(),
            path: None,
            offset: 0,
            pending: Vec::new(),
            usage: None,
            usage_emitted: false,
            last_call: None,
            stalled: false,
            stall_after,
            stopping: None,
        }
    }

    pub fn stop_flag(&mut self, stopping: Arc<AtomicBool>) {
        self.stopping = Some(stopping);
    }

    fn source(&self, paths: &RunPaths) -> Option<PathBuf> {
        if let Some(path) = &self.path {
            if path.is_file() {
                return Some(path.clone());
            }
        }
        if self.backend == "claude" {
            return Some(paths.log.clone());
        }
        let mut meta = paths.read_meta().ok()?;
        if meta.session_id.is_none() && self.backend == "codex" {
            let log = std::fs::read_to_string(&paths.log).ok()?;
            meta.session_id = extract_codex_session_id(&log);
        }
        match locate_session_file(&meta) {
            SessionFileObservation::Found { path, .. } => Some(path),
            _ => None,
        }
    }

    pub fn poll(&mut self, paths: &RunPaths) {
        if self.backend == "opencode" {
            return;
        }
        let Some(path) = self.source(paths) else {
            self.check_stall(paths);
            return;
        };
        if self.path.as_ref() != Some(&path) {
            self.path = Some(path.clone());
            self.offset = 0;
            self.pending.clear();
        }
        let Ok(mut file) = File::open(&path) else {
            self.check_stall(paths);
            return;
        };
        if file.metadata().is_ok_and(|m| m.len() < self.offset) {
            self.offset = 0;
            self.pending.clear();
        }
        if file.seek(SeekFrom::Start(self.offset)).is_err() {
            return;
        }
        let mut bytes = Vec::new();
        if file.take(MAX_LINE as u64).read_to_end(&mut bytes).is_err() {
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
                for activity in normalize(&self.backend, line) {
                    self.record(paths, activity);
                }
            }
        }
        if self.pending.len() > MAX_LINE {
            self.pending.clear();
        }
        self.check_stall(paths);
    }

    pub fn finish(&mut self, paths: &RunPaths) {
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
        if self.stalled {
            crate::events::emit_best_effort(
                paths,
                "stall-cleared",
                json!({"signal":"unanswered-tool-call"}),
            );
            self.stalled = false;
        }
        if kind == "tool-call" {
            self.last_call = Some((activity.clone(), Utc::now()));
        } else if kind != "usage" {
            self.last_call = None;
        }
        crate::events::emit_best_effort(paths, "activity", activity.data);
    }

    fn check_stall(&mut self, paths: &RunPaths) {
        if self.stalled
            || self
                .stopping
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return;
        }
        let Some((call, since)) = &self.last_call else {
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
        self.stalled = true;
    }
}

/// Return live unanswered-tool-call evidence from the folded event state.
pub fn active_stall(paths: &RunPaths) -> Option<(String, u64)> {
    let state: crate::events::RunState =
        serde_json::from_slice(&std::fs::read(&paths.state).ok()?).ok()?;
    if state.terminal.is_some() {
        return None;
    }
    let stall = state.stall?;
    if stall["signal"] != "unanswered-tool-call" {
        return None;
    }
    let since = DateTime::parse_from_rfc3339(stall["since"].as_str()?).ok()?;
    let age = (Utc::now() - since.with_timezone(&Utc))
        .num_seconds()
        .max(0) as u64;
    Some((stall["tool"].as_str().unwrap_or("tool").to_owned(), age))
}
