//! Dedicated ACP v1 JSON-RPC stdio server backed by Chat On Steroids's Local control API.
//!
//! Serves `agent-delegate cos acp` for ACP clients such as T3 Code without mixing
//! CoS browser sessions into `agent-delegate`'s run store, admission caps, or Arc
//! dispatch. Stdout carries newline-delimited JSON-RPC 2.0 messages only; all
//! diagnostics go to stderr.

use super::ask::{
    is_success_outcome, recover_untruncated_message, wait_for_answer_with_hooks, AskWaitState,
    DEFAULT_DELIVERY_TIMEOUT_SECS, DEFAULT_PRO_TIMEOUT_SECS, DEFAULT_STANDARD_TIMEOUT_SECS,
    HTTP_TIMEOUT, MAX_PROMPT_CHARS,
};
use super::http::{
    generate_uuid_v4, inspect_credentials, is_valid_session_id, require_credentials,
    resolve_data_dir, ControlClient, CredentialStatus,
};
use super::policy::{
    effort_label, is_ambiguous_in_cos, load_catalog_prefer_live, now_unix_ms, read_local_json,
    ModelCatalog, PRO_EFFORT,
};
use super::preflight::probe_browser_bridge;
use crate::acp::wire::{
    self, Incoming, Output, RpcError, StopReason, ToolStatus, Update, INVALID_REQUEST,
    METHOD_NOT_FOUND, PARSE_ERROR,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::io::BufRead;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

/// Value selecting ChatGPT's active picker setting without triggering model switching.
pub const DEFAULT_MODEL_OPTION: &str = "default";
/// Config option identifier controlling CoS tool event streaming.
pub const TOOLS_OPTION: &str = "tools";
/// Environment override for the CoS ACP session-binding index file (useful for tests).
pub const STATE_PATH_ENV: &str = "AGENT_DELEGATE_COS_ACP_STATE";
/// Maximum incoming JSON-RPC message line length (32 MiB).
const MESSAGE_LIMIT: usize = 32 << 20;
/// Short timeout used for health-probe safe metadata queries (`session/new`, `session/list`).
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Event kinds streamed when `tools == off`.
const EVENT_KINDS_PROSE: &str = "user_message,assistant_message,turn_start,turn_end,chat_error";
/// Event kinds streamed when `tools == on`.
const EVENT_KINDS_WITH_TOOLS: &str =
    "user_message,assistant_message,turn_start,turn_end,chat_error,tool_call,page_tool";

/// Build the T3 Code `acpRegistry` local provider entry for `agent-delegate cos acp`.
pub fn t3_provider_entry(executable: &Path, data_dir: Option<&Path>) -> Value {
    let mut command_args: Vec<String> = vec!["cos".to_owned()];
    if let Some(dir) = data_dir {
        command_args.push("--data-dir".to_owned());
        command_args.push(dir.display().to_string());
    }
    command_args.push("acp".to_owned());
    json!({
        "driver": "acpRegistry",
        "displayName": "Chat On Steroids",
        "enabled": true,
        "config": {
            "source": "local",
            "commandPath": executable,
            "commandArgs": command_args,
        },
    })
}

/// Configuration for [`serve`].
#[derive(Debug, Clone)]
pub struct CosAcpConfig {
    pub data_dir: Option<PathBuf>,
    pub state_file: Option<PathBuf>,
    pub t3_thread: Option<String>,
    pub delivery_timeout_secs: u64,
}

impl CosAcpConfig {
    pub fn from_env(data_dir: Option<&Path>) -> Self {
        let state_file = env::var_os(STATE_PATH_ENV)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(default_state_file);
        let t3_thread = env::var(crate::events::T3_THREAD_VARIABLE)
            .ok()
            .filter(|s| !s.is_empty());
        Self {
            data_dir: data_dir.map(Path::to_path_buf),
            state_file,
            t3_thread,
            delivery_timeout_secs: DEFAULT_DELIVERY_TIMEOUT_SECS,
        }
    }
}

fn default_state_file() -> Option<PathBuf> {
    if let Some(xdg) = env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Some(
            PathBuf::from(xdg)
                .join("agent-delegate")
                .join("cos-acp-sessions.json"),
        );
    }
    env::var_os("HOME").filter(|v| !v.is_empty()).map(|home| {
        PathBuf::from(home)
            .join(".local/state/agent-delegate")
            .join("cos-acp-sessions.json")
    })
}

/// Serve CoS ACP v1 on this process's stdin and stdout.
pub fn serve_stdio(data_dir: Option<&Path>) {
    crate::acp::subprocess::withhold_t3_variables();
    let mut config = CosAcpConfig::from_env(data_dir);
    if config.t3_thread.is_none() {
        config.t3_thread = crate::acp::subprocess::t3_variable(crate::events::T3_THREAD_VARIABLE)
            .filter(|s| !s.is_empty());
    }
    serve(
        std::io::stdin().lock(),
        Output::new(Box::new(std::io::stdout())),
        config,
    );
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BoundSession {
    cos_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(default)]
    tools: bool,
    #[serde(default)]
    updated_at_ms: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct SessionIndex {
    #[serde(default)]
    by_acp_session: HashMap<String, BoundSession>,
    #[serde(default)]
    by_t3_thread: HashMap<String, BoundSession>,
}

impl SessionIndex {
    fn load(path: Option<&Path>) -> Self {
        let Some(path) = path else {
            return Self::default();
        };
        let Ok(bytes) = fs::read(path) else {
            return Self::default();
        };
        serde_json::from_slice(&bytes).unwrap_or_default()
    }

    fn save(&self, path: Option<&Path>) {
        let Some(path) = path else {
            return;
        };
        if let Some(parent) = path.parent() {
            if fs::create_dir_all(parent).is_err() {
                return;
            }
        }
        let Ok(encoded) = serde_json::to_vec_pretty(self) else {
            return;
        };
        let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
        if fs::write(&tmp, encoded).is_ok() {
            let _ = fs::rename(&tmp, path);
        }
    }
}

#[derive(Debug, Clone)]
struct ModelOption {
    value: String,
    name: String,
    description: String,
    model_id: Option<String>,
    effort: Option<String>,
    is_pro: bool,
}

#[derive(Debug, Clone)]
struct CosSession {
    cwd: PathBuf,
    cos_session_id: Option<String>,
    model: String,
    tools: bool,
    options: Vec<ModelOption>,
    t3_thread: Option<String>,
}

#[derive(Debug, Default)]
struct ActiveTurn {
    request_id: Value,
    answered: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    input_id: Arc<Mutex<Option<String>>>,
    cos_session_id: Arc<Mutex<Option<String>>>,
    turn_id: Arc<Mutex<Option<String>>>,
}

struct CosFront {
    config: CosAcpConfig,
    output: Output,
    sessions: Mutex<HashMap<String, CosSession>>,
    active_turns: Mutex<HashMap<String, Arc<ActiveTurn>>>,
    index_lock: Mutex<()>,
}

enum Line {
    Message(Vec<u8>),
    Oversized,
    End,
}

fn read_line(input: &mut impl BufRead, limit: usize) -> std::io::Result<Line> {
    let mut bytes = Vec::new();
    let mut oversized = false;
    loop {
        let buffer = input.fill_buf()?;
        if buffer.is_empty() {
            return Ok(match (oversized, bytes.is_empty()) {
                (true, _) => Line::Oversized,
                (false, true) => Line::End,
                (false, false) => Line::Message(bytes),
            });
        }
        let (take, ended) = match buffer.iter().position(|byte| *byte == b'\n') {
            Some(at) => (at, true),
            None => (buffer.len(), false),
        };
        if !oversized {
            if bytes.len() + take > limit {
                oversized = true;
                bytes = Vec::new();
            } else {
                bytes.extend_from_slice(&buffer[..take]);
            }
        }
        input.consume(take + usize::from(ended));
        if ended {
            return Ok(if oversized {
                Line::Oversized
            } else {
                Line::Message(bytes)
            });
        }
    }
}

/// Serve CoS ACP v1 over `input` and `output` until `input` reaches EOF.
pub fn serve(mut input: impl BufRead, output: Output, config: CosAcpConfig) {
    let front = Arc::new(CosFront {
        config,
        output,
        sessions: Mutex::new(HashMap::new()),
        active_turns: Mutex::new(HashMap::new()),
        index_lock: Mutex::new(()),
    });

    let mut workers: Vec<thread::JoinHandle<()>> = Vec::new();

    loop {
        let line = match read_line(&mut input, MESSAGE_LIMIT) {
            Ok(Line::Message(line)) => line,
            Ok(Line::Oversized) => {
                front.output.send(&wire::error_response(
                    &Value::Null,
                    PARSE_ERROR,
                    &format!("a message exceeds {MESSAGE_LIMIT} bytes"),
                ));
                continue;
            }
            Ok(Line::End) => break,
            Err(error) => {
                diagnostic(&format!("read from client failed: {error}"));
                break;
            }
        };
        let Ok(line) = String::from_utf8(line) else {
            front.output.send(&wire::error_response(
                &Value::Null,
                PARSE_ERROR,
                "a message is not UTF-8",
            ));
            continue;
        };
        if line.trim().is_empty() {
            continue;
        }
        match wire::parse(&line) {
            Err(response) => front.output.send(&response),
            Ok(Incoming::Request { id, method, params }) => {
                if method == "session/prompt" {
                    if let Some(handle) = front.spawn_prompt(id, params) {
                        workers.push(handle);
                    }
                } else {
                    let answer = front.handle_request(&method, &params);
                    front.answer(&id, answer);
                }
            }
            Ok(Incoming::Notification { method, params }) => {
                front.handle_notification(&method, &params);
            }
            Ok(Incoming::Response) => {}
        }
        workers.retain(|h| !h.is_finished());
    }

    // Signal cancellation to any still-running turns when stdin closes, then join briefly.
    {
        let turns = front.active_turns();
        for turn in turns.values() {
            turn.cancelled.store(true, Ordering::SeqCst);
        }
    }
    for handle in workers {
        let _ = handle.join();
    }
}

fn diagnostic(message: &str) {
    eprintln!("agent-delegate cos acp: {message}");
}

fn string_param<'p>(params: &'p Value, key: &str) -> Result<&'p str, RpcError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::invalid_params(format!("{key} must be a string")))
}

fn initialize_result() -> Value {
    json!({
        "protocolVersion": 1,
        "agentCapabilities": {
            "loadSession": true,
            "promptCapabilities": {"image": false, "audio": false, "embeddedContext": false},
            "mcpCapabilities": {"http": false, "sse": false},
            "sessionCapabilities": {"list": {}},
        },
        "authMethods": [],
        "agentInfo": {
            "name": "agent-delegate-cos",
            "version": env!("AGENT_DELEGATE_VERSION"),
        },
    })
}

fn default_model_option(note: Option<&str>) -> ModelOption {
    let description = match note {
        Some(extra) => {
            format!("Use ChatGPT's active picker setting without switching models ({extra}).")
        }
        None => "Use ChatGPT's active picker setting without triggering browser model switching."
            .to_owned(),
    };
    ModelOption {
        value: DEFAULT_MODEL_OPTION.to_owned(),
        name: "ChatGPT active model (default)".to_owned(),
        description,
        model_id: None,
        effort: None,
        is_pro: false,
    }
}

fn build_model_options(
    catalog: Option<&ModelCatalog>,
    fallback_note: Option<&str>,
) -> Vec<ModelOption> {
    let mut options = vec![default_model_option(fallback_note)];
    let Some(catalog) = catalog else {
        return options;
    };
    for model in &catalog.models {
        if is_ambiguous_in_cos(catalog, &model.id) {
            continue;
        }
        for effort in &model.efforts {
            let is_pro = model.is_pro || effort == PRO_EFFORT;
            let eff_label = effort_label(effort);
            let name = if is_pro && !model.label.to_ascii_lowercase().contains("pro") {
                format!("{} ({eff_label} · Pro)", model.label)
            } else {
                format!("{} ({eff_label})", model.label)
            };
            let description = if is_pro {
                format!("CoS Pro tier: {} at {} reasoning.", model.id, eff_label)
            } else {
                format!("CoS: {} at {} reasoning.", model.id, eff_label)
            };
            options.push(ModelOption {
                value: format!("{}/{}", model.id, effort),
                name,
                description,
                model_id: Some(model.id.clone()),
                effort: Some(effort.clone()),
                is_pro,
            });
        }
    }
    options
}

fn format_config_options(options: &[ModelOption], selected: &str, tools: bool) -> Value {
    let model_choices: Vec<Value> = options
        .iter()
        .map(|opt| {
            json!({
                "value": opt.value,
                "name": opt.name,
                "description": opt.description,
            })
        })
        .collect();
    json!([
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": selected,
            "options": model_choices,
        },
        {
            "id": TOOLS_OPTION,
            "name": "Tool detail",
            "category": "other",
            "type": "select",
            "currentValue": if tools { "on" } else { "off" },
            "options": [
                {
                    "value": "off",
                    "name": "Prose",
                    "description": "User prompts and assistant replies only."
                },
                {
                    "value": "on",
                    "name": "Prose and tools",
                    "description": "Stream CoS tool calls and page tool activity beside assistant replies."
                }
            ]
        }
    ])
}

impl CosFront {
    fn sessions(&self) -> MutexGuard<'_, HashMap<String, CosSession>> {
        self.sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn active_turns(&self) -> MutexGuard<'_, HashMap<String, Arc<ActiveTurn>>> {
        self.active_turns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn answer(&self, id: &Value, answer: Result<Value, RpcError>) {
        self.output.send(&match answer {
            Ok(result) => wire::result_response(id, result),
            Err(error) => wire::error_response(id, error.code, &error.message),
        });
    }

    fn emit_update(&self, session_id: &str, update: &Update) {
        self.output.send(&update.notification(session_id));
    }

    fn load_model_options(&self) -> Vec<ModelOption> {
        let Ok(data_dir) = resolve_data_dir(self.config.data_dir.as_deref()) else {
            return build_model_options(None, Some("CoS data directory not found"));
        };
        let live_client = match inspect_credentials(&data_dir) {
            CredentialStatus::Ready(creds) => Some(ControlClient::new(creds)),
            _ => None,
        };
        match load_catalog_prefer_live(live_client.as_ref(), true, &data_dir, PROBE_TIMEOUT) {
            Ok(catalog) if !catalog.models.is_empty() => build_model_options(Some(&catalog), None),
            Ok(_) => build_model_options(None, Some("no models observed yet in CoS")),
            Err(_) => build_model_options(
                None,
                Some("CoS offline or catalog unavailable; only default mode available"),
            ),
        }
    }

    fn lookup_binding(
        &self,
        acp_session_id: &str,
        t3_thread: Option<&str>,
    ) -> Option<BoundSession> {
        let _guard = self
            .index_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let index = SessionIndex::load(self.config.state_file.as_deref());
        index
            .by_acp_session
            .get(acp_session_id)
            .cloned()
            .or_else(|| t3_thread.and_then(|thread| index.by_t3_thread.get(thread).cloned()))
    }

    fn save_binding(
        &self,
        acp_session_id: &str,
        t3_thread: Option<&str>,
        cos_session_id: &str,
        model: Option<&str>,
        tools: bool,
    ) {
        let _guard = self
            .index_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut index = SessionIndex::load(self.config.state_file.as_deref());
        let bound = BoundSession {
            cos_session_id: cos_session_id.to_owned(),
            model: model.map(str::to_owned),
            tools,
            updated_at_ms: now_unix_ms().unwrap_or(0),
        };
        index
            .by_acp_session
            .insert(acp_session_id.to_owned(), bound.clone());
        if let Some(thread) = t3_thread {
            index.by_t3_thread.insert(thread.to_owned(), bound);
        }
        index.save(self.config.state_file.as_deref());
    }

    fn handle_request(&self, method: &str, params: &Value) -> Result<Value, RpcError> {
        match method {
            "initialize" => Ok(initialize_result()),
            "session/new" => self.new_session(params),
            "session/set_config_option" => self.set_config_option(params),
            "session/list" => self.list_sessions(params),
            "session/load" => self.load_session(params),
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("method not found: {method}"),
            )),
        }
    }

    fn new_session(&self, params: &Value) -> Result<Value, RpcError> {
        let cwd = match params.get("cwd") {
            None | Some(Value::Null) => PathBuf::new(),
            Some(Value::String(path)) => PathBuf::from(path),
            Some(_) => return Err(RpcError::invalid_params("cwd must be a string")),
        };
        let options = self.load_model_options();
        let id = generate_uuid_v4()
            .map(|uuid| format!("cos-acp-{uuid}"))
            .map_err(|error| RpcError::internal(format!("generate session id: {error}")))?;
        let existing = self.lookup_binding(&id, self.config.t3_thread.as_deref());
        let selected_model = existing
            .as_ref()
            .and_then(|b| b.model.as_deref())
            .filter(|m| options.iter().any(|opt| opt.value == *m))
            .unwrap_or(DEFAULT_MODEL_OPTION)
            .to_owned();
        let tools = existing.as_ref().is_some_and(|b| b.tools);
        let cos_session_id = existing.map(|b| b.cos_session_id);
        let config_options = format_config_options(&options, &selected_model, tools);
        self.sessions().insert(
            id.clone(),
            CosSession {
                cwd,
                cos_session_id,
                model: selected_model,
                tools,
                options,
                t3_thread: self.config.t3_thread.clone(),
            },
        );
        Ok(json!({
            "sessionId": id,
            "configOptions": config_options,
        }))
    }

    fn set_config_option(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let config_id = string_param(params, "configId")?;
        let value = string_param(params, "value")?;

        let mut refreshed_options: Option<Vec<ModelOption>> = None;
        if config_id == "model" {
            let needs_refresh = {
                let sessions = self.sessions();
                let session = sessions
                    .get(id)
                    .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
                !session.options.iter().any(|opt| opt.value == value)
            };
            if needs_refresh {
                refreshed_options = Some(self.load_model_options());
            }
        }

        let mut sessions = self.sessions();
        let session = sessions
            .get_mut(id)
            .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
        if let Some(opts) = refreshed_options {
            session.options = opts;
        }

        match config_id {
            "model" => {
                if !session.options.iter().any(|opt| opt.value == value) {
                    return Err(RpcError::invalid_params(format!(
                        "{value:?} is not an available CoS model option"
                    )));
                }
                session.model = value.to_owned();
            }
            TOOLS_OPTION => match value {
                "on" => session.tools = true,
                "off" => session.tools = false,
                _ => {
                    return Err(RpcError::invalid_params(format!(
                        "tools must be \"on\" or \"off\" (got {value:?})"
                    )));
                }
            },
            _ => {
                return Err(RpcError::invalid_params(format!(
                    "unknown config option {config_id:?}"
                )));
            }
        }

        let binding = session.cos_session_id.clone().map(|cos_sid| {
            (
                cos_sid,
                session.t3_thread.clone(),
                session.model.clone(),
                session.tools,
            )
        });
        let config_options = format_config_options(&session.options, &session.model, session.tools);
        drop(sessions);

        if let Some((cos_sid, thread, model, tools)) = binding {
            self.save_binding(id, thread.as_deref(), &cos_sid, Some(&model), tools);
        }

        Ok(json!({ "configOptions": config_options }))
    }

    fn list_sessions(&self, _params: &Value) -> Result<Value, RpcError> {
        let Ok(data_dir) = resolve_data_dir(self.config.data_dir.as_deref()) else {
            return Ok(json!({"sessions": []}));
        };
        let CredentialStatus::Ready(creds) = inspect_credentials(&data_dir) else {
            return Ok(json!({"sessions": []}));
        };
        let client = ControlClient::new(creds);
        let Ok(payload) = client.get_json("/v1/sessions?limit=50", PROBE_TIMEOUT) else {
            return Ok(json!({"sessions": []}));
        };
        let rows = payload
            .get("sessions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let sessions: Vec<Value> = rows
            .iter()
            .filter_map(|row| {
                let sid = row
                    .get("id")
                    .or_else(|| row.get("sessionId"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())?;
                let title = row
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(sid);
                let cwd = row.get("cwd").and_then(Value::as_str).unwrap_or("");
                let updated_at = format_timestamp(
                    row.get("updatedAt")
                        .or_else(|| row.get("lastEventAt"))
                        .or_else(|| row.get("createdAt")),
                );
                Some(json!({
                    "sessionId": sid,
                    "cwd": cwd,
                    "title": title,
                    "updatedAt": updated_at,
                }))
            })
            .collect();
        Ok(json!({"sessions": sessions}))
    }

    fn load_session(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .unwrap_or_default();
        let bound = self.lookup_binding(id, None);
        let cos_sid = bound
            .as_ref()
            .map(|b| b.cos_session_id.clone())
            .unwrap_or_else(|| id.to_owned());
        if !is_valid_session_id(&cos_sid) {
            return Err(RpcError::not_found(format!("unknown CoS session {id}")));
        }

        let data_dir = resolve_data_dir(self.config.data_dir.as_deref())
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        let creds = require_credentials(&data_dir)
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        let client = ControlClient::new(creds);

        let mut all_events: Vec<Value> = Vec::new();
        let mut from = 0u64;
        for _ in 0..5 {
            let route = format!("/v1/sessions/{cos_sid}/events?from={from}&limit=200");
            let page = match client.get_json(&route, HTTP_TIMEOUT) {
                Ok(page) => page,
                Err(error) if error.status == Some(404) || error.code == "session_not_found" => {
                    return Err(RpcError::not_found(format!(
                        "CoS session {cos_sid} not found"
                    )));
                }
                Err(error) => {
                    return Err(RpcError::internal(format!(
                        "cannot load CoS session {cos_sid}: {error}"
                    )));
                }
            };
            let events = page
                .get("events")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let count = events.len();
            all_events.extend(events);
            let next_from = page.get("nextFrom").and_then(Value::as_u64).unwrap_or(from);
            let has_more = page
                .get("hasMore")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !has_more || next_from <= from || count == 0 {
                break;
            }
            from = next_from;
        }

        let options = self.load_model_options();
        let selected_model = bound
            .as_ref()
            .and_then(|b| b.model.as_deref())
            .filter(|m| options.iter().any(|opt| opt.value == *m))
            .unwrap_or(DEFAULT_MODEL_OPTION)
            .to_owned();
        let tools = bound.as_ref().is_some_and(|b| b.tools);
        let config_options = format_config_options(&options, &selected_model, tools);

        self.sessions().insert(
            id.to_owned(),
            CosSession {
                cwd,
                cos_session_id: Some(cos_sid.clone()),
                model: selected_model.clone(),
                tools,
                options,
                t3_thread: self.config.t3_thread.clone(),
            },
        );
        self.save_binding(
            id,
            self.config.t3_thread.as_deref(),
            &cos_sid,
            Some(&selected_model),
            tools,
        );

        self.replay_events(id, &data_dir, &cos_sid, &all_events, tools);

        Ok(json!({ "configOptions": config_options }))
    }

    fn replay_events(
        &self,
        acp_session_id: &str,
        data_dir: &Path,
        cos_sid: &str,
        events: &[Value],
        tools: bool,
    ) {
        // Collapse multiple streaming snapshots of the same assistant messageId down to its last event.
        let mut last_assistant_idx_by_id: HashMap<String, usize> = HashMap::new();
        for (idx, event) in events.iter().enumerate() {
            if event.get("kind").and_then(Value::as_str) == Some("assistant_message") {
                if let Some(mid) = event
                    .get("messageId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    last_assistant_idx_by_id.insert(mid.to_owned(), idx);
                }
            }
        }

        let mut seen_tools: HashSet<String> = HashSet::new();
        for (idx, event) in events.iter().enumerate() {
            let Some(kind) = event.get("kind").and_then(Value::as_str) else {
                continue;
            };
            match kind {
                "user_message" => {
                    if let Some(text) = event
                        .get("message")
                        .and_then(|m| m.get("text"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.emit_update(acp_session_id, &Update::UserMessage(text.to_owned()));
                    }
                }
                "assistant_message" => {
                    let message_id = event
                        .get("messageId")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty());
                    if let Some(mid) = message_id {
                        if last_assistant_idx_by_id.get(mid).copied() != Some(idx) {
                            continue;
                        }
                    }
                    let msg = event.get("message");
                    let mut text = msg
                        .and_then(|m| m.get("text"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let truncated = msg
                        .and_then(|m| m.get("truncated"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let seq = event.get("seq").and_then(Value::as_u64).unwrap_or(0);
                    if truncated {
                        if let Some(recovered) =
                            recover_untruncated_message(data_dir, cos_sid, message_id, seq)
                        {
                            if recovered.text.len() > text.len() {
                                text = recovered.text;
                            }
                        }
                    }
                    if !text.is_empty() {
                        self.emit_update(acp_session_id, &Update::AgentMessage(text));
                    }
                }
                "tool_call" | "page_tool" if tools => {
                    if let Some(update) = project_tool_event(event, &mut seen_tools) {
                        self.emit_update(acp_session_id, &update);
                    }
                }
                _ => {}
            }
        }
    }

    fn spawn_prompt(self: &Arc<Self>, id: Value, params: Value) -> Option<thread::JoinHandle<()>> {
        let session_id = match string_param(&params, "sessionId") {
            Ok(sid) => sid.to_owned(),
            Err(error) => {
                self.answer(&id, Err(error));
                return None;
            }
        };
        let prompt_blocks = match params.get("prompt").and_then(Value::as_array) {
            Some(blocks) => blocks.clone(),
            None => {
                self.answer(
                    &id,
                    Err(RpcError::invalid_params("prompt must be an array")),
                );
                return None;
            }
        };

        let session_snapshot = {
            let sessions = self.sessions();
            match sessions.get(&session_id) {
                Some(session) => session.clone(),
                None => {
                    self.answer(
                        &id,
                        Err(RpcError::not_found(format!("unknown session {session_id}"))),
                    );
                    return None;
                }
            }
        };

        let turn = Arc::new(ActiveTurn {
            request_id: id.clone(),
            answered: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
            input_id: Arc::new(Mutex::new(None)),
            cos_session_id: Arc::new(Mutex::new(session_snapshot.cos_session_id.clone())),
            turn_id: Arc::new(Mutex::new(None)),
        });

        {
            let mut active = self.active_turns();
            if active.contains_key(&session_id) {
                self.answer(
                    &id,
                    Err(RpcError::new(
                        INVALID_REQUEST,
                        "a prompt is already running on this session",
                    )),
                );
                return None;
            }
            active.insert(session_id.clone(), Arc::clone(&turn));
        }

        let front = Arc::clone(self);
        Some(thread::spawn(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(|| {
                front.run_prompt_turn(&session_id, session_snapshot, &prompt_blocks, &turn)
            }))
            .unwrap_or_else(|_| Err(RpcError::internal("the CoS prompt turn panicked")));

            {
                let mut active = front.active_turns();
                if active
                    .get(&session_id)
                    .is_some_and(|current| Arc::ptr_eq(current, &turn))
                {
                    active.remove(&session_id);
                }
            }

            if !turn.answered.swap(true, Ordering::SeqCst) {
                front.answer(&id, result);
            }
        }))
    }

    fn handle_notification(&self, method: &str, params: &Value) {
        if method != "session/cancel" {
            return;
        }
        let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        let turn = {
            let mut active = self.active_turns();
            active.remove(session_id)
        };
        let Some(turn) = turn else {
            return;
        };
        turn.cancelled.store(true, Ordering::SeqCst);

        // Best-effort remote cancel on CoS (stop active turn if known, else cancel pending input).
        let cos_sid = turn
            .cos_session_id
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let turn_id = turn
            .turn_id
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let input_id = turn
            .input_id
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();

        if let Ok(data_dir) = resolve_data_dir(self.config.data_dir.as_deref()) {
            if let CredentialStatus::Ready(creds) = inspect_credentials(&data_dir) {
                let client = ControlClient::new(creds);
                if let (Some(sid), Some(tid)) = (cos_sid.as_deref(), turn_id.as_deref()) {
                    let stop_path = format!("/v1/sessions/{sid}/stop");
                    let _ = client.post_json(
                        &stop_path,
                        &json!({ "turnId": tid }),
                        Duration::from_secs(3),
                    );
                } else if let Some(iid) = input_id.as_deref() {
                    let cancel_path = format!("/v1/inputs/{iid}/cancel");
                    let _ = client.post_json(&cancel_path, &json!({}), Duration::from_secs(3));
                }
            }
        }

        if !turn.answered.swap(true, Ordering::SeqCst) {
            self.answer(
                &turn.request_id,
                Ok(json!({"stopReason": StopReason::Cancelled.as_str()})),
            );
        }
    }

    fn refuse_turn(
        &self,
        session_id: &str,
        already_emitted: bool,
        reason: &str,
    ) -> Result<Value, RpcError> {
        let prefix = if already_emitted { "\n\n" } else { "" };
        self.emit_update(
            session_id,
            &Update::AgentMessage(format!("{prefix}{reason}")),
        );
        Ok(json!({ "stopReason": StopReason::Refusal.as_str() }))
    }

    fn run_prompt_turn(
        &self,
        session_id: &str,
        session: CosSession,
        prompt_blocks: &[Value],
        turn: &Arc<ActiveTurn>,
    ) -> Result<Value, RpcError> {
        let raw_text = join_prompt_text(prompt_blocks);
        if raw_text.trim().is_empty() {
            return self.refuse_turn(session_id, false, "Prompt text must not be empty.");
        }

        let data_dir = match resolve_data_dir(self.config.data_dir.as_deref()) {
            Ok(dir) => dir,
            Err(error) => {
                return self.refuse_turn(
                    session_id,
                    false,
                    &format!("CoS data directory unavailable: {error:#}"),
                );
            }
        };

        // Determine whether this is a first turn or a follow-up on an existing CoS chat.
        let existing_cos_sid = session.cos_session_id.clone().or_else(|| {
            self.lookup_binding(session_id, session.t3_thread.as_deref())
                .map(|b| b.cos_session_id)
        });

        let prompt_text = if existing_cos_sid.is_none() && !session.cwd.as_os_str().is_empty() {
            let header = build_workspace_header(&data_dir, &session.cwd);
            format!("{header}\n\n{raw_text}")
        } else {
            raw_text
        };

        if prompt_text.chars().count() > MAX_PROMPT_CHARS {
            return self.refuse_turn(
                session_id,
                false,
                &format!("Prompt exceeds CoS maximum length of {MAX_PROMPT_CHARS} characters."),
            );
        }

        let creds = match require_credentials(&data_dir) {
            Ok(creds) => creds,
            Err(error) => {
                return self.refuse_turn(
                    session_id,
                    false,
                    &format!(
                        "CoS Local control API is unavailable: {error:#}. Run `agent-delegate cos preflight --scope ask` for setup steps."
                    ),
                );
            }
        };
        let client = ControlClient::new(creds);

        // 1. Verify Local control API health + actions enabled.
        let health = match client.get_json("/v1/health", HTTP_TIMEOUT) {
            Ok(h) => h,
            Err(error) => {
                return self.refuse_turn(
                    session_id,
                    false,
                    &format!("CoS Local control API health check failed: {error}"),
                );
            }
        };
        if health.get("protocol").and_then(Value::as_u64) != Some(1) {
            return self.refuse_turn(
                session_id,
                false,
                "CoS Local control API protocol version is not 1.",
            );
        }
        let actions_enabled = health
            .get("actions")
            .and_then(|a| a.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !actions_enabled {
            return self.refuse_turn(
                session_id,
                false,
                "CoS Allow actions is disabled. Enable Allow actions in CoS Settings → General → For developers.",
            );
        }
        let routes = health.get("routes").and_then(Value::as_array);
        let supports_stream = routes.is_some_and(|list| {
            list.iter()
                .any(|r| r.as_str() == Some("/v1/sessions/{id}/events/stream"))
        });

        // 2. Verify CoS browser extension bridge liveness before admitting any input.
        if let Some(bridge_status) = probe_browser_bridge(&client, Duration::from_secs(3)) {
            if bridge_status.is_disconnected() {
                return self.refuse_turn(
                    session_id,
                    false,
                    &format!(
                        "CoS browser extension bridge is not connected ({}). Open Chrome/Chromium with the CoS extension enabled and signed in to chatgpt.com.",
                        bridge_status.describe()
                    ),
                );
            }
        }

        if turn.cancelled.load(Ordering::SeqCst) {
            return Ok(json!({ "stopReason": StopReason::Cancelled.as_str() }));
        }

        // 3. Resolve selected model/effort option.
        let selected_opt = session
            .options
            .iter()
            .find(|opt| opt.value == session.model)
            .cloned();
        let (req_model, req_effort, is_pro) = match selected_opt {
            Some(opt) => (opt.model_id, opt.effort, opt.is_pro),
            None if session.model == DEFAULT_MODEL_OPTION || session.model.is_empty() => {
                (None, None, false)
            }
            None => match session.model.split_once('/') {
                Some((m, e)) if !m.is_empty() && !e.is_empty() => {
                    (Some(m.to_owned()), Some(e.to_owned()), e == PRO_EFFORT)
                }
                _ => {
                    return self.refuse_turn(
                        session_id,
                        false,
                        &format!("Invalid CoS model selection {:?}", session.model),
                    );
                }
            },
        };

        // 4. For follow-up turns, capture current tail cursor before sending.
        let start_from = if let Some(cos_sid) = existing_cos_sid.as_deref() {
            match client.get_json(
                &format!("/v1/sessions/{cos_sid}/events?limit=1"),
                HTTP_TIMEOUT,
            ) {
                Ok(page) => page.get("nextFrom").and_then(Value::as_u64).unwrap_or(0),
                Err(error) => {
                    return self.refuse_turn(
                        session_id,
                        false,
                        &format!("Cannot read existing CoS session {cos_sid}: {error}"),
                    );
                }
            }
        } else {
            0
        };

        // 5. Admit prompt via POST /v1/inputs.
        let input_id = generate_uuid_v4()
            .map_err(|error| RpcError::internal(format!("generate input id: {error}")))?;
        *turn.input_id.lock().unwrap_or_else(|p| p.into_inner()) = Some(input_id.clone());

        let mut payload = serde_json::Map::new();
        payload.insert("id".to_owned(), json!(input_id));
        payload.insert("text".to_owned(), json!(prompt_text));
        if let (Some(m), Some(e)) = (req_model.as_deref(), req_effort.as_deref()) {
            payload.insert("model".to_owned(), json!(m));
            payload.insert("reasoningEffort".to_owned(), json!(e));
        }
        if let Some(cos_sid) = existing_cos_sid.as_deref() {
            payload.insert("sessionId".to_owned(), json!(cos_sid));
        }

        let (_, reply) = match client.post_json("/v1/inputs", &Value::Object(payload), HTTP_TIMEOUT)
        {
            Ok(resp) => resp,
            Err(error) => {
                return self.refuse_turn(
                    session_id,
                    false,
                    &format!("CoS POST /v1/inputs failed ({error}); input_id={input_id}."),
                );
            }
        };

        let input_obj = reply.get("input").cloned().unwrap_or(Value::Null);
        let initial_cos_sid = input_obj
            .get("deliveredSessionId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                input_obj
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            })
            .or(existing_cos_sid.as_deref())
            .unwrap_or(input_id.as_str())
            .to_owned();

        *turn
            .cos_session_id
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(initial_cos_sid.clone());
        self.bind_cos_session(session_id, &initial_cos_sid);

        // 6. Stream live updates with the shared fail-fast watchdog.
        let timeout_secs = if is_pro {
            DEFAULT_PRO_TIMEOUT_SECS
        } else {
            DEFAULT_STANDARD_TIMEOUT_SECS
        };
        let delivery_timeout_secs = self.config.delivery_timeout_secs.max(1);
        let start = Instant::now();
        let deadline = start + Duration::from_secs(timeout_secs);
        let delivery_deadline = start + Duration::from_secs(delivery_timeout_secs);

        let mut wait_state = AskWaitState::new(
            input_id.clone(),
            initial_cos_sid.clone(),
            existing_cos_sid.is_none(),
            start_from,
        );

        let event_kinds = if session.tools {
            EVENT_KINDS_WITH_TOOLS
        } else {
            EVENT_KINDS_PROSE
        };

        let mut emitted_text = String::new();
        let mut current_message_id: Option<String> = None;
        let mut seen_tools: HashSet<String> = HashSet::new();
        let mut last_bound_sid = initial_cos_sid;

        let watch_res = wait_for_answer_with_hooks(
            &client,
            supports_stream,
            event_kinds,
            deadline,
            delivery_deadline,
            delivery_timeout_secs,
            false,
            &mut wait_state,
            &mut || turn.cancelled.load(Ordering::SeqCst),
            &mut |event, st| {
                if turn.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                // Keep cancel handle and persisted binding synced with redirects and turn IDs.
                if st.session_id != last_bound_sid {
                    last_bound_sid = st.session_id.clone();
                    *turn
                        .cos_session_id
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = Some(st.session_id.clone());
                    self.bind_cos_session(session_id, &st.session_id);
                }
                if let Some(tid) = &st.our_turn_id {
                    let mut guard = turn.turn_id.lock().unwrap_or_else(|p| p.into_inner());
                    if guard.as_deref() != Some(tid.as_str()) {
                        *guard = Some(tid.clone());
                    }
                }

                let Some(kind) = event.get("kind").and_then(Value::as_str) else {
                    return;
                };
                let event_turn = event
                    .get("turnId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                if !st.matches_turn(event_turn) {
                    return;
                }

                match kind {
                    "assistant_message" => {
                        let msg_text = event
                            .get("message")
                            .and_then(|m| m.get("text"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if msg_text.is_empty() {
                            return;
                        }
                        let msg_id = event
                            .get("messageId")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        if let Some(mid) = msg_id {
                            if current_message_id
                                .as_deref()
                                .is_some_and(|prev| prev != mid)
                            {
                                if !emitted_text.is_empty() {
                                    self.emit_update(
                                        session_id,
                                        &Update::AgentMessage("\n\n".to_owned()),
                                    );
                                }
                                emitted_text.clear();
                            }
                            current_message_id = Some(mid.to_owned());
                        }
                        if let Some(delta) = compute_text_delta(&emitted_text, msg_text) {
                            self.emit_update(session_id, &Update::AgentMessage(delta.to_owned()));
                            emitted_text = msg_text.to_owned();
                        }
                    }
                    "tool_call" | "page_tool" if session.tools => {
                        if let Some(update) = project_tool_event(event, &mut seen_tools) {
                            self.emit_update(session_id, &update);
                        }
                    }
                    _ => {}
                }
            },
        );

        // Persist final redirected CoS session ID if it changed during watchdog ticks.
        if wait_state.session_id != last_bound_sid {
            self.bind_cos_session(session_id, &wait_state.session_id);
        }

        if let Err(error) = watch_res {
            return self.refuse_turn(
                session_id,
                !emitted_text.is_empty(),
                &format!("CoS stream error: {error:#}"),
            );
        }

        if wait_state.cancelled || turn.cancelled.load(Ordering::SeqCst) {
            return Ok(json!({ "stopReason": StopReason::Cancelled.as_str() }));
        }

        if let Some(error) = wait_state.fatal_error {
            return self.refuse_turn(
                session_id,
                !emitted_text.is_empty(),
                &format!("CoS delivery/turn failed: {error}"),
            );
        }

        let Some(outcome) = wait_state.turn_end_outcome else {
            return self.refuse_turn(
                session_id,
                !emitted_text.is_empty(),
                &format!(
                    "CoS timed out after {timeout_secs}s waiting for session {} (input {}). Do not resend; inspect the chat in CoS.",
                    wait_state.session_id, wait_state.input_id
                ),
            );
        };

        // Emit any remaining suffix from final snapshot or local >4,000-char recovery.
        if let Some(answer) = &wait_state.latest_assistant {
            let mut full_text = answer.text.clone();
            if answer.truncated {
                if let Some(recovered) = recover_untruncated_message(
                    &data_dir,
                    &wait_state.session_id,
                    answer.message_id.as_deref(),
                    answer.seq,
                ) {
                    if recovered.text.len() > full_text.len() {
                        full_text = recovered.text;
                    }
                }
            }
            if let Some(delta) = compute_text_delta(&emitted_text, &full_text) {
                self.emit_update(session_id, &Update::AgentMessage(delta.to_owned()));
                emitted_text = full_text;
            }
        }

        if !is_success_outcome(&outcome) {
            return self.refuse_turn(
                session_id,
                !emitted_text.is_empty(),
                &format!(
                    "CoS turn ended with non-success outcome {outcome:?} on session {}.",
                    wait_state.session_id
                ),
            );
        }

        Ok(json!({ "stopReason": StopReason::EndTurn.as_str() }))
    }

    fn bind_cos_session(&self, acp_session_id: &str, cos_session_id: &str) {
        let meta = {
            let mut sessions = self.sessions();
            sessions.get_mut(acp_session_id).map(|session| {
                session.cos_session_id = Some(cos_session_id.to_owned());
                (
                    session.t3_thread.clone(),
                    session.model.clone(),
                    session.tools,
                )
            })
        };
        if let Some((thread, model, tools)) = meta {
            self.save_binding(
                acp_session_id,
                thread.as_deref(),
                cos_session_id,
                Some(&model),
                tools,
            );
        }
    }
}

fn join_prompt_text(blocks: &[Value]) -> String {
    blocks
        .iter()
        .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .filter(|text| !text.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Compute the incremental suffix to emit given previously emitted text and the latest full text.
fn compute_text_delta<'a>(already_emitted: &str, latest: &'a str) -> Option<&'a str> {
    if latest.is_empty() || latest == already_emitted {
        return None;
    }
    if already_emitted.is_empty() {
        return Some(latest);
    }
    if let Some(suffix) = latest.strip_prefix(already_emitted) {
        return (!suffix.is_empty()).then_some(suffix);
    }
    // If ChatGPT slightly rewrote a trailing token while growing, emit only the new tail past the common prefix.
    if latest.len() > already_emitted.len() {
        let common_bytes = already_emitted
            .char_indices()
            .zip(latest.char_indices())
            .take_while(|((_, a), (_, b))| a == b)
            .last()
            .map(|((idx, ch), _)| idx + ch.len_utf8())
            .unwrap_or(0);
        if common_bytes > 0 && common_bytes >= already_emitted.len() / 2 {
            let tail = &latest[common_bytes..];
            return (!tail.is_empty()).then_some(tail);
        }
    }
    None
}

fn build_workspace_header(data_dir: &Path, cwd: &Path) -> String {
    let cwd_display = cwd.display();
    let config_path = data_dir.join("config.json");
    let roots_cover = read_local_json(&config_path).ok().and_then(|cfg| {
        let roots = cfg.get("roots")?.as_array()?;
        if roots.is_empty() {
            return None;
        }
        let covered = roots.iter().any(|entry| {
            let root_str = entry
                .as_str()
                .or_else(|| entry.get("path").and_then(Value::as_str));
            root_str.is_some_and(|root| cwd.starts_with(Path::new(root)))
        });
        Some(covered)
    });
    match roots_cover {
        Some(false) => format!(
            "[Workspace: {cwd_display} (note: outside CoS configured roots; CoS file tools may not directly access this directory)]"
        ),
        _ => format!("[Workspace: {cwd_display}]"),
    }
}

fn project_tool_event(event: &Value, seen: &mut HashSet<String>) -> Option<Update> {
    let seq = event.get("seq").and_then(Value::as_u64).unwrap_or(0);
    let id = event
        .get("toolCallId")
        .or_else(|| event.get("callId"))
        .or_else(|| event.get("id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("cos-tool-{seq}"));
    let title = event
        .get("name")
        .or_else(|| event.get("tool"))
        .or_else(|| event.get("title"))
        .or_else(|| event.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_owned();
    let status = match event
        .get("status")
        .or_else(|| event.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "running" | "in_progress" | "started" => ToolStatus::InProgress,
        "completed" | "done" | "success" | "ok" | "final" => ToolStatus::Completed,
        "error" | "failed" | "cancelled" => ToolStatus::Failed,
        _ => ToolStatus::Pending,
    };
    let text = event
        .get("output")
        .or_else(|| event.get("result"))
        .or_else(|| event.get("summary"))
        .or_else(|| event.get("error"))
        .and_then(|v| match v {
            Value::String(s) if !s.is_empty() => Some(s.clone()),
            Value::Null => None,
            other => Some(other.to_string()),
        });
    let raw_input = event
        .get("input")
        .or_else(|| event.get("args"))
        .or_else(|| event.get("arguments"))
        .cloned();

    if seen.insert(id.clone()) {
        Some(Update::ToolCall {
            id,
            title,
            kind: "other".to_owned(),
            status,
            raw_input,
            text,
        })
    } else {
        Some(Update::ToolCallUpdate { id, status, text })
    }
}

fn format_timestamp(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        Some(Value::Number(n)) => n
            .as_i64()
            .and_then(DateTime::from_timestamp_millis)
            .map(|dt| dt.to_rfc3339())
            .unwrap_or_else(|| Utc::now().to_rfc3339()),
        _ => Utc::now().to_rfc3339(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_diffing_avoids_duplication_and_handles_extensions() {
        assert_eq!(compute_text_delta("", "Hello"), Some("Hello"));
        assert_eq!(compute_text_delta("Hello", "Hello"), None);
        assert_eq!(
            compute_text_delta("Hello", "Hello, world!"),
            Some(", world!")
        );
        assert_eq!(compute_text_delta("Hello, world!", "Hello"), None);
    }

    #[test]
    fn t3_provider_entry_has_expected_shape() {
        let entry = t3_provider_entry(Path::new("/usr/local/bin/agent-delegate"), None);
        assert_eq!(entry["driver"], "acpRegistry");
        assert_eq!(entry["displayName"], "Chat On Steroids");
        assert_eq!(entry["enabled"], true);
        assert_eq!(entry["config"]["source"], "local");
        assert_eq!(
            entry["config"]["commandPath"],
            "/usr/local/bin/agent-delegate"
        );
        assert_eq!(entry["config"]["commandArgs"], json!(["cos", "acp"]));
    }
}
