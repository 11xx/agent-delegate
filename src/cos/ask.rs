//! Single-shot ChatGPT consultation (`agent-delegate cos ask`) over CoS's Local control API.
//!
//! Uses `POST /v1/inputs` with explicit per-request `model` and `reasoningEffort`
//! (or omits them when `--use-chatgpt-default` is requested) so one-off prompts
//! do not depend on CoS's worker broker or global `multiAgent` defaults. Streams
//! session events (falling back to polling when SSE is unavailable), runs a
//! fail-fast watchdog across delivery and generation phases, and recovers full
//! untruncated replies from CoS's local session message store when the Control
//! API clips responses at 4,000 chars.

use super::http::{
    generate_uuid_v4, is_lower_uuid, is_valid_session_id, read_bounded_file, require_credentials,
    resolve_data_dir, ControlClient, SseControl, SseEnd,
};
use super::policy::{
    evaluate_freshness, load_catalog_prefer_live, now_unix_ms, resolve_target, ModelSelection,
    ResolvedTarget,
};
use super::preflight::probe_browser_bridge;
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::cell::RefCell;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

/// CoS `POST /v1/inputs` maximum prompt length.
pub(crate) const MAX_PROMPT_CHARS: usize = 64_000;
/// Default wait timeout for standard single-shot prompts (5 minutes).
pub(crate) const DEFAULT_STANDARD_TIMEOUT_SECS: u64 = 300;
/// Default wait timeout for Pro-tier prompts (15 minutes).
pub(crate) const DEFAULT_PRO_TIMEOUT_SECS: u64 = 900;
/// Default pre-delivery watchdog timeout while waiting for the browser to submit the prompt.
pub(crate) const DEFAULT_DELIVERY_TIMEOUT_SECS: u64 = 90;
/// Per-request HTTP timeout matching `cos-bridge`.
pub(crate) const HTTP_TIMEOUT: Duration = Duration::from_secs(25);
/// Minimum interval between outbox (`GET /v1/inputs`) watchdog polls.
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_millis(800);
/// Minimum interval between `?live=1` checks after a final assistant message arrives without `turn_end`.
const FINAL_LIVE_CHECK_INTERVAL: Duration = Duration::from_secs(2);
/// Periodic session liveness check interval during long-running answers.
const LIVENESS_CHECK_INTERVAL: Duration = Duration::from_secs(15);
/// Maximum size of a single local session message JSON file read during truncation recovery.
const MAX_STORED_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
/// Event kinds requested when watching a single-shot chat turn.
const EVENT_KINDS: &str = "user_message,assistant_message,turn_start,turn_end,chat_error";

/// Parameters for `agent-delegate cos ask`.
#[derive(Debug, Clone)]
pub struct AskOptions {
    pub prompt: String,
    pub selection: ModelSelection,
    pub use_chatgpt_default: bool,
    pub session_id: Option<String>,
    pub project_id: Option<String>,
    pub input_id: Option<String>,
    pub interrupt: bool,
    pub timeout_secs: Option<u64>,
    pub delivery_timeout_secs: Option<u64>,
    pub no_wait: bool,
    pub json: bool,
    pub data_dir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub(crate) struct AssistantSnapshot {
    pub(crate) message_id: Option<String>,
    pub(crate) seq: u64,
    pub(crate) text: String,
    pub(crate) truncated: bool,
    pub(crate) chars: usize,
    pub(crate) is_final: bool,
    pub(crate) resolved_model: Option<String>,
}

#[derive(Debug)]
pub(crate) struct AskWaitState {
    pub(crate) input_id: String,
    pub(crate) session_id: String,
    pub(crate) is_new_chat: bool,
    pub(crate) next_from: u64,
    pub(crate) saw_user_message: bool,
    pub(crate) input_sent: bool,
    pub(crate) last_input_state: Option<String>,
    pub(crate) last_input_delivery: Option<String>,
    pub(crate) session_redirected: bool,
    pub(crate) our_turn_id: Option<String>,
    pub(crate) latest_assistant: Option<AssistantSnapshot>,
    pub(crate) turn_end_outcome: Option<String>,
    pub(crate) fatal_error: Option<String>,
    pub(crate) warnings: Vec<String>,
    pub(crate) cancelled: bool,
    last_outbox_check: Option<Instant>,
    last_final_live_check: Option<Instant>,
    last_liveness_check: Option<Instant>,
}

/// Whether a `turn_end` or `lastTurnOutcome` value represents successful completion.
pub(crate) fn is_success_outcome(outcome: &str) -> bool {
    matches!(
        outcome.trim().to_ascii_lowercase().as_str(),
        "completed" | "success" | "ok"
    )
}

impl AskWaitState {
    pub(crate) fn new(
        input_id: String,
        session_id: String,
        is_new_chat: bool,
        start_from: u64,
    ) -> Self {
        Self {
            input_id,
            session_id,
            is_new_chat,
            next_from: start_from,
            saw_user_message: false,
            input_sent: false,
            last_input_state: None,
            last_input_delivery: None,
            session_redirected: false,
            our_turn_id: None,
            latest_assistant: None,
            turn_end_outcome: None,
            fatal_error: None,
            warnings: Vec::new(),
            cancelled: false,
            last_outbox_check: None,
            last_final_live_check: None,
            last_liveness_check: None,
        }
    }

    pub(crate) fn is_terminal(&self) -> bool {
        self.turn_end_outcome.is_some() || self.fatal_error.is_some() || self.cancelled
    }

    pub(crate) fn has_final_answer(&self) -> bool {
        self.latest_assistant
            .as_ref()
            .is_some_and(|snapshot| snapshot.is_final)
    }

    pub(crate) fn process_event(&mut self, event: &Value) {
        let seq = event.get("seq").and_then(Value::as_u64).unwrap_or(0);
        if seq >= self.next_from {
            self.next_from = seq + 1;
        }
        let Some(kind) = event.get("kind").and_then(Value::as_str) else {
            return;
        };
        let event_turn = event
            .get("turnId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());

        match kind {
            "user_message" => {
                let matches_input = match event.get("inputId").and_then(Value::as_str) {
                    Some(id) => id == self.input_id,
                    None => self.is_new_chat || !self.saw_user_message,
                };
                if matches_input {
                    self.saw_user_message = true;
                    self.input_sent = true;
                    if let Some(tid) = event_turn {
                        self.our_turn_id = Some(tid.to_owned());
                    }
                }
            }
            "turn_start" => {
                if self.our_turn_id.is_none() && (self.saw_user_message || self.is_new_chat) {
                    if let Some(tid) = event_turn {
                        self.our_turn_id = Some(tid.to_owned());
                    }
                }
            }
            "assistant_message" => {
                if !self.matches_turn(event_turn) {
                    return;
                }
                if self.our_turn_id.is_none() {
                    if let Some(tid) = event_turn {
                        self.our_turn_id = Some(tid.to_owned());
                    }
                }
                let msg = event.get("message");
                let text = msg
                    .and_then(|m| m.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let truncated = msg
                    .and_then(|m| m.get("truncated"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let chars = msg
                    .and_then(|m| m.get("chars"))
                    .and_then(Value::as_u64)
                    .map(|n| n as usize)
                    .unwrap_or_else(|| text.chars().count());
                let is_final = event.get("final").and_then(Value::as_bool).unwrap_or(false)
                    || event.get("state").and_then(Value::as_str) == Some("final");
                let message_id = event
                    .get("messageId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let resolved_model = event
                    .get("resolvedModel")
                    .and_then(Value::as_str)
                    .or_else(|| event.get("model").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);

                let replace = match &self.latest_assistant {
                    None => true,
                    Some(prev) => seq >= prev.seq || (is_final && !prev.is_final),
                };
                if replace {
                    self.latest_assistant = Some(AssistantSnapshot {
                        message_id,
                        seq,
                        text,
                        truncated,
                        chars,
                        is_final,
                        resolved_model,
                    });
                }
            }
            "turn_end" => {
                if !self.matches_turn(event_turn) {
                    return;
                }
                if !(self.saw_user_message
                    || self.latest_assistant.is_some()
                    || self.our_turn_id.is_some())
                {
                    return;
                }
                let outcome = event
                    .get("outcome")
                    .and_then(Value::as_str)
                    .unwrap_or("completed")
                    .to_owned();
                self.turn_end_outcome = Some(outcome);
            }
            "chat_error" => {
                if !self.matches_turn(event_turn) {
                    return;
                }
                let blocking = event
                    .get("blocking")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let recoverable = event
                    .get("recoverable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let message = event
                    .get("message")
                    .and_then(|m| m.get("text"))
                    .and_then(Value::as_str)
                    .or_else(|| event.get("reason").and_then(Value::as_str))
                    .unwrap_or("ChatGPT reported a blocking error");
                if blocking && !recoverable {
                    self.fatal_error = Some(message.to_owned());
                } else {
                    self.warnings.push(message.to_owned());
                }
            }
            _ => {}
        }
    }

    pub(crate) fn matches_turn(&self, event_turn: Option<&str>) -> bool {
        match (&self.our_turn_id, event_turn) {
            (Some(ours), Some(theirs)) => ours == theirs,
            _ => true,
        }
    }
}

/// Dispatch one prompt to CoS via `POST /v1/inputs`, wait for its answer (unless
/// `--no-wait`), and write the result to `stdout`.
pub fn run_ask(opts: &AskOptions, stdout: &mut dyn Write) -> Result<i32> {
    if opts.prompt.trim().is_empty() {
        bail!("prompt must not be empty");
    }
    if opts.prompt.chars().count() > MAX_PROMPT_CHARS {
        bail!("prompt exceeds CoS maximum length of {MAX_PROMPT_CHARS} characters");
    }
    if opts.session_id.is_some() && opts.project_id.is_some() {
        bail!("--session-id and --project-id cannot be combined: a project belongs to a new chat");
    }
    if opts.use_chatgpt_default
        && (opts.selection.tier.is_some()
            || opts.selection.model.is_some()
            || opts.selection.effort.is_some())
    {
        bail!("--use-chatgpt-default cannot be combined with --tier, --model, or --effort");
    }
    if let Some(sid) = opts.session_id.as_deref() {
        if !is_valid_session_id(sid) {
            bail!("--session-id must match ^[0-9a-z-]{{8,64}}$ (got {sid:?})");
        }
    }
    if let Some(pid) = opts.project_id.as_deref() {
        if !is_lower_uuid(pid) {
            bail!("--project-id must be a lowercase UUID (got {pid:?})");
        }
    }
    let input_id = match opts.input_id.as_deref() {
        Some(id) => {
            if !is_lower_uuid(id) {
                bail!("--input-id must be a lowercase UUID (got {id:?})");
            }
            id.to_owned()
        }
        None => generate_uuid_v4()?,
    };

    let data_dir = resolve_data_dir(opts.data_dir.as_deref())?;
    let creds = require_credentials(&data_dir).with_context(|| {
        "run `agent-delegate cos preflight --scope ask` for a complete setup checklist"
    })?;
    let client = ControlClient::new(creds);

    // 1. Verify Local control API capabilities.
    let health = client
        .get_json("/v1/health", HTTP_TIMEOUT)
        .map_err(|error| anyhow::anyhow!("CoS Local control API health check failed: {error}"))?;
    if health.get("protocol").and_then(Value::as_u64) != Some(1) {
        bail!("unsupported_endpoint: CoS Local control API protocol is not 1");
    }
    let actions_enabled = health
        .get("actions")
        .and_then(|a| a.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !actions_enabled {
        bail!(
            "actions_disabled: enable Allow actions in CoS Settings → General → For developers (run `agent-delegate cos preflight --scope ask` for all checks)"
        );
    }
    let action_routes = health
        .get("actions")
        .and_then(|a| a.get("routes"))
        .and_then(Value::as_array);
    let has_inputs_action = action_routes.is_some_and(|routes| {
        routes
            .iter()
            .any(|route| route.as_str() == Some("POST /v1/inputs"))
    });
    if !has_inputs_action {
        bail!("CoS Local control API does not advertise POST /v1/inputs");
    }
    let routes = health.get("routes").and_then(Value::as_array);
    let supports_stream = routes.is_some_and(|list| {
        list.iter()
            .any(|r| r.as_str() == Some("/v1/sessions/{id}/events/stream"))
    });
    let supports_models =
        routes.is_some_and(|list| list.iter().any(|r| r.as_str() == Some("/v1/models")));

    // 2. Verify CoS browser extension bridge liveness before admitting any input.
    if let Some(bridge_status) = probe_browser_bridge(&client, Duration::from_secs(3)) {
        if bridge_status.is_disconnected() {
            bail!(
                "browser_bridge_disconnected: CoS browser extension is not connected ({}); open Chrome/Chromium with the CoS extension enabled, paired, and signed in to chatgpt.com before sending prompts",
                bridge_status.describe()
            );
        }
    }

    // 3. Load fresh model catalog and resolve target model + effort (unless --use-chatgpt-default).
    let target: Option<ResolvedTarget> = if opts.use_chatgpt_default {
        None
    } else {
        let catalog =
            load_catalog_prefer_live(Some(&client), supports_models, &data_dir, HTTP_TIMEOUT)?;
        let now_ms = now_unix_ms()?;
        evaluate_freshness(catalog.observed_at_ms, now_ms).require_fresh()?;
        let resolved = resolve_target(&catalog, &opts.selection)?;
        if let Some(note) = &resolved.note {
            eprintln!("note: {note}");
        }
        Some(resolved)
    };

    let target_model_json = target.as_ref().map(|t| json!(t.id)).unwrap_or(Value::Null);
    let target_label_json = target
        .as_ref()
        .map(|t| json!(t.label))
        .unwrap_or(Value::Null);
    let target_effort_json = target
        .as_ref()
        .map(|t| json!(t.effort))
        .unwrap_or(Value::Null);
    let target_is_pro = target.as_ref().is_some_and(|t| t.is_pro);

    // 4. When continuing an existing session, capture its current tail cursor before sending.
    let start_from = if let Some(sid) = opts.session_id.as_deref() {
        let page = client
            .get_json(&format!("/v1/sessions/{sid}/events?limit=1"), HTTP_TIMEOUT)
            .map_err(|error| anyhow::anyhow!("cannot read existing CoS session {sid}: {error}"))?;
        page.get("nextFrom").and_then(Value::as_u64).unwrap_or(0)
    } else {
        0
    };

    // 5. Send message via POST /v1/inputs.
    let mut payload = serde_json::Map::new();
    payload.insert("id".to_owned(), json!(input_id));
    payload.insert("text".to_owned(), json!(opts.prompt));
    if let Some(t) = &target {
        payload.insert("model".to_owned(), json!(t.id));
        payload.insert("reasoningEffort".to_owned(), json!(t.effort));
    }
    if let Some(sid) = opts.session_id.as_deref() {
        payload.insert("sessionId".to_owned(), json!(sid));
    }
    if let Some(pid) = opts.project_id.as_deref() {
        payload.insert("projectId".to_owned(), json!(pid));
    }
    if opts.interrupt {
        payload.insert("interrupt".to_owned(), json!(true));
    }

    let (_, reply) = client
        .post_json("/v1/inputs", &Value::Object(payload), HTTP_TIMEOUT)
        .map_err(|error| {
            if error.status.is_none() {
                anyhow::anyhow!(
                    "CoS POST /v1/inputs failed ({error}); input_id={input_id}. Inspect inputs before retrying; never resend an unconfirmed delivery."
                )
            } else {
                anyhow::anyhow!("CoS POST /v1/inputs refused ({error})")
            }
        })?;

    let replayed = reply
        .get("replayed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let input_obj = reply.get("input").cloned().unwrap_or(Value::Null);
    let session_id = input_obj
        .get("deliveredSessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            input_obj
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or(opts.session_id.as_deref())
        .unwrap_or(input_id.as_str())
        .to_owned();

    if opts.no_wait {
        let admitted = json!({
            "schema": "agent-delegate-cos-ask/1",
            "status": "admitted",
            "input_id": input_id,
            "session_id": session_id,
            "model": target_model_json,
            "model_label": target_label_json,
            "reasoning_effort": target_effort_json,
            "is_pro": target_is_pro,
            "use_chatgpt_default": opts.use_chatgpt_default,
            "replayed": replayed,
            "input": input_obj,
        });
        writeln!(stdout, "{}", serde_json::to_string(&admitted)?)?;
        return Ok(0);
    }

    // 6. Wait for the assistant turn to complete with fail-fast watchdog.
    let timeout_secs = opts.timeout_secs.unwrap_or(if target_is_pro {
        DEFAULT_PRO_TIMEOUT_SECS
    } else {
        DEFAULT_STANDARD_TIMEOUT_SECS
    });
    let delivery_timeout_secs = opts
        .delivery_timeout_secs
        .unwrap_or(DEFAULT_DELIVERY_TIMEOUT_SECS);
    let start = Instant::now();
    let deadline = start + Duration::from_secs(timeout_secs.max(1));
    let delivery_deadline = start + Duration::from_secs(delivery_timeout_secs.max(1));

    let mut state = AskWaitState::new(
        input_id.clone(),
        session_id,
        opts.session_id.is_none(),
        start_from,
    );

    wait_for_answer(
        &client,
        supports_stream,
        deadline,
        delivery_deadline,
        delivery_timeout_secs.max(1),
        opts.delivery_timeout_secs.is_some(),
        &mut state,
    )?;

    // 7. Report error, timeout (exit 124), non-success turn_end (exit 1), or completed answer (exit 0).
    if let Some(error) = state.fatal_error {
        let partial = state.latest_assistant.as_ref().map(|s| s.text.as_str());
        if opts.json {
            let mut out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "error",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target_model_json,
                "model_label": target_label_json,
                "reasoning_effort": target_effort_json,
                "is_pro": target_is_pro,
                "next_from": state.next_from,
                "error": error,
            });
            if let Some(partial_text) = partial {
                out["partial_answer"] = json!(partial_text);
            }
            writeln!(stdout, "{}", serde_json::to_string(&out)?)?;
            return Ok(1);
        }
        bail!(
            "CoS chat error on session {} (input {}): {error}",
            state.session_id,
            state.input_id
        );
    }

    let Some(outcome) = state.turn_end_outcome else {
        let partial = state.latest_assistant.as_ref().map(|s| s.text.as_str());
        let recovery = format!(
            "Do not resend; inspect session {} with `agent-delegate cos session` or `agent-delegate cos updates` (from={})",
            state.session_id, state.next_from
        );
        if opts.json {
            let out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "timeout",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target_model_json,
                "model_label": target_label_json,
                "reasoning_effort": target_effort_json,
                "is_pro": target_is_pro,
                "next_from": state.next_from,
                "partial_answer": partial,
                "recovery": recovery,
            });
            writeln!(stdout, "{}", serde_json::to_string(&out)?)?;
        } else {
            eprintln!(
                "cos ask timed out after {timeout_secs}s waiting for session {} (input {}). {recovery}",
                state.session_id, state.input_id
            );
        }
        return Ok(124);
    };

    if !is_success_outcome(&outcome) {
        let partial = state.latest_assistant.as_ref().map(|s| s.text.as_str());
        let resolved_model = state
            .latest_assistant
            .as_ref()
            .and_then(|s| s.resolved_model.as_deref());
        let err_msg = format!("turn ended with outcome {outcome:?}");
        if opts.json {
            let mut out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "error",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target_model_json,
                "model_label": target_label_json,
                "resolved_model": resolved_model,
                "reasoning_effort": target_effort_json,
                "is_pro": target_is_pro,
                "turn_id": state.our_turn_id,
                "outcome": outcome,
                "error": err_msg,
            });
            if let Some(partial_text) = partial {
                out["partial_answer"] = json!(partial_text);
            }
            writeln!(stdout, "{}", serde_json::to_string(&out)?)?;
            return Ok(1);
        }
        bail!(
            "CoS session {} turn ended with non-success outcome {outcome:?} (input {})",
            state.session_id,
            state.input_id
        );
    }

    let Some(mut answer) = state.latest_assistant else {
        if opts.json {
            let out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "error",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target_model_json,
                "model_label": target_label_json,
                "reasoning_effort": target_effort_json,
                "is_pro": target_is_pro,
                "outcome": outcome,
                "error": format!("turn ended with outcome {outcome:?} without an assistant message"),
            });
            writeln!(stdout, "{}", serde_json::to_string(&out)?)?;
            return Ok(1);
        }
        bail!(
            "CoS session {} turn ended ({outcome}) without producing an assistant answer",
            state.session_id
        );
    };

    let mut answer_source = "control_api";
    if answer.truncated {
        if let Some(recovered) = recover_untruncated_message(
            &data_dir,
            &state.session_id,
            answer.message_id.as_deref(),
            answer.seq,
        ) {
            if recovered.text.len() > answer.text.len() {
                answer.text = recovered.text;
                answer.truncated = recovered.truncated;
                answer.chars = recovered.chars;
                answer_source = "session_store";
            }
        }
    }

    if opts.json {
        let out = json!({
            "schema": "agent-delegate-cos-ask/1",
            "status": "completed",
            "input_id": state.input_id,
            "session_id": state.session_id,
            "model": target_model_json,
            "model_label": target_label_json,
            "resolved_model": answer.resolved_model,
            "reasoning_effort": target_effort_json,
            "is_pro": target_is_pro,
            "use_chatgpt_default": opts.use_chatgpt_default,
            "turn_id": state.our_turn_id,
            "outcome": outcome,
            "answer": answer.text,
            "truncated": answer.truncated,
            "chars": answer.chars,
            "answer_source": answer_source,
        });
        writeln!(stdout, "{}", serde_json::to_string(&out)?)?;
    } else {
        write!(stdout, "{}", answer.text)?;
        if !answer.text.ends_with('\n') {
            writeln!(stdout)?;
        }
        if answer.truncated {
            eprintln!(
                "warning: response was truncated by CoS ({} total chars); inspect session {} for full history",
                answer.chars, state.session_id
            );
        }
    }

    Ok(0)
}

fn wait_for_answer(
    client: &ControlClient,
    supports_stream: bool,
    deadline: Instant,
    delivery_deadline: Instant,
    delivery_timeout_secs: u64,
    explicit_delivery_timeout: bool,
    state: &mut AskWaitState,
) -> Result<()> {
    wait_for_answer_with_hooks(
        client,
        supports_stream,
        EVENT_KINDS,
        deadline,
        delivery_deadline,
        delivery_timeout_secs,
        explicit_delivery_timeout,
        state,
        &mut || false,
        &mut |_, _| {},
    )
}

/// Shared SSE + polling watch loop with fail-fast outbox, redirect, delivery
/// timeout, final-without-`turn_end`, and periodic liveness watchdogs.
#[allow(clippy::too_many_arguments)]
pub(crate) fn wait_for_answer_with_hooks(
    client: &ControlClient,
    supports_stream: bool,
    event_kinds: &str,
    deadline: Instant,
    delivery_deadline: Instant,
    delivery_timeout_secs: u64,
    explicit_delivery_timeout: bool,
    state: &mut AskWaitState,
    is_cancelled: &mut impl FnMut() -> bool,
    on_event: &mut impl FnMut(&Value, &AskWaitState),
) -> Result<()> {
    let mut backoff_ms = 150u64;

    while Instant::now() < deadline && !state.is_terminal() {
        if is_cancelled() {
            state.cancelled = true;
            break;
        }
        if supports_stream {
            let route = format!(
                "/v1/sessions/{}/events/stream?from={}&kinds={event_kinds}",
                state.session_id, state.next_from
            );
            let stream_result = {
                let state_cell = RefCell::new(&mut *state);
                let cancel_cell = RefCell::new(&mut *is_cancelled);
                let event_cb_cell = RefCell::new(&mut *on_event);

                client.stream_sse_with_tick(
                    &route,
                    deadline,
                    |event| {
                        let mut st = state_cell.borrow_mut();
                        st.process_event(&event.data);
                        (event_cb_cell.borrow_mut())(&event.data, &st);
                        if (cancel_cell.borrow_mut())() {
                            st.cancelled = true;
                        }
                        if st.is_terminal() {
                            SseControl::Stop
                        } else {
                            SseControl::Continue
                        }
                    },
                    || {
                        let mut st = state_cell.borrow_mut();
                        if (cancel_cell.borrow_mut())() {
                            st.cancelled = true;
                            return SseControl::Stop;
                        }
                        run_watchdog_tick(
                            client,
                            deadline,
                            delivery_deadline,
                            delivery_timeout_secs,
                            explicit_delivery_timeout,
                            &mut st,
                        )
                    },
                )
            };

            match stream_result {
                Ok(SseEnd::StoppedByCaller) => {
                    if state.session_redirected {
                        state.session_redirected = false;
                        backoff_ms = 150;
                        continue;
                    }
                    if state.turn_end_outcome.is_some()
                        && state.fatal_error.is_none()
                        && !state.cancelled
                    {
                        catch_up_after_turn_end(client, deadline, state, on_event);
                    }
                    break;
                }
                Ok(SseEnd::Deadline) => break,
                Ok(SseEnd::ServerEnd { reason }) => {
                    if reason == "session_gone" || reason == "error" {
                        state.fatal_error = Some(format!("CoS event stream ended with {reason}"));
                        break;
                    }
                    if run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    ) == SseControl::Stop
                    {
                        if state.session_redirected {
                            state.session_redirected = false;
                            continue;
                        }
                        break;
                    }
                    if !state.is_terminal() {
                        sleep_until(deadline, Duration::from_millis(100));
                    }
                }
                Ok(SseEnd::Eof) => {
                    if run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    ) == SseControl::Stop
                    {
                        if state.session_redirected {
                            state.session_redirected = false;
                            continue;
                        }
                        break;
                    }
                    if !state.is_terminal() {
                        sleep_until(deadline, Duration::from_millis(100));
                    }
                }
                Err(error) if error.status == Some(404) || error.code == "session_not_found" => {
                    // New chat may still be opening in the browser; inspect outbox for redirect or fast failure.
                    let ctrl = run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    );
                    if state.session_redirected {
                        state.session_redirected = false;
                        backoff_ms = 150;
                        continue;
                    }
                    if ctrl == SseControl::Stop || state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                    continue;
                }
                Err(error) if error.code == "busy" || error.code == "request_timeout" => {
                    let ctrl = run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    );
                    if state.session_redirected {
                        state.session_redirected = false;
                        backoff_ms = 150;
                        continue;
                    }
                    if ctrl == SseControl::Stop || state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                    continue;
                }
                Err(error) => {
                    bail!("error watching CoS session {}: {error}", state.session_id);
                }
            }
        } else {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let route = format!(
                "/v1/sessions/{}/events?from={}&limit=100&kinds={event_kinds}",
                state.session_id, state.next_from
            );
            match client.get_json(&route, remaining.min(HTTP_TIMEOUT)) {
                Ok(page) => {
                    backoff_ms = 150;
                    if let Some(events) = page.get("events").and_then(Value::as_array) {
                        for event in events {
                            state.process_event(event);
                            on_event(event, state);
                        }
                    }
                    if let Some(next_from) = page.get("nextFrom").and_then(Value::as_u64) {
                        state.next_from = state.next_from.max(next_from);
                    }
                    if state.turn_end_outcome.is_some() {
                        catch_up_after_turn_end(client, deadline, state, on_event);
                        break;
                    }
                    if state.fatal_error.is_some() || state.cancelled {
                        break;
                    }
                    let ctrl = run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    );
                    if state.session_redirected {
                        state.session_redirected = false;
                        continue;
                    }
                    if ctrl == SseControl::Stop || state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(400));
                }
                Err(error) if error.status == Some(404) || error.code == "session_not_found" => {
                    let ctrl = run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    );
                    if state.session_redirected {
                        state.session_redirected = false;
                        backoff_ms = 150;
                        continue;
                    }
                    if ctrl == SseControl::Stop || state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                }
                Err(error) if error.code == "busy" || error.code == "request_timeout" => {
                    let ctrl = run_watchdog_tick(
                        client,
                        deadline,
                        delivery_deadline,
                        delivery_timeout_secs,
                        explicit_delivery_timeout,
                        state,
                    );
                    if state.session_redirected {
                        state.session_redirected = false;
                        backoff_ms = 150;
                        continue;
                    }
                    if ctrl == SseControl::Stop || state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                }
                Err(error) => {
                    bail!("error polling CoS session {}: {error}", state.session_id);
                }
            }
        }
    }

    Ok(())
}

/// Periodic fail-fast watchdog invoked on every SSE tick/keepalive and every polling cycle.
fn run_watchdog_tick(
    client: &ControlClient,
    deadline: Instant,
    delivery_deadline: Instant,
    delivery_timeout_secs: u64,
    explicit_delivery_timeout: bool,
    state: &mut AskWaitState,
) -> SseControl {
    if state.is_terminal() || state.session_redirected {
        return SseControl::Stop;
    }

    let now = Instant::now();

    // 1. Pre-delivery watchdog: detect outbox failures, cancellations, session redirects, and delivery timeouts.
    if !state.saw_user_message {
        let should_poll_outbox = state
            .last_outbox_check
            .is_none_or(|last| now.saturating_duration_since(last) >= OUTBOX_POLL_INTERVAL);
        if should_poll_outbox {
            state.last_outbox_check = Some(now);
            check_outbox_failure(client, deadline, state);
            if state.is_terminal() || state.session_redirected {
                return SseControl::Stop;
            }
        }

        let delivery_bound_active = explicit_delivery_timeout || delivery_deadline < deadline;
        if delivery_bound_active && now >= delivery_deadline && !state.input_sent {
            // Re-check outbox once right at the delivery deadline before cancelling.
            state.last_outbox_check = Some(now);
            check_outbox_failure(client, deadline, state);
            if state.is_terminal() || state.session_redirected {
                return SseControl::Stop;
            }
            if !state.saw_user_message && !state.input_sent {
                // Best-effort cancel of the stuck pre-delivery input.
                let cancel_path = format!("/v1/inputs/{}/cancel", state.input_id);
                let _ = client.post_json(&cancel_path, &json!({}), Duration::from_secs(2));
                let bridge_present = probe_browser_bridge(client, Duration::from_secs(2))
                    .and_then(|b| b.present)
                    .map(|p| p.to_string())
                    .unwrap_or_else(|| "unknown".to_owned());
                let last_state = state.last_input_state.as_deref().unwrap_or("unknown");
                let last_delivery = state.last_input_delivery.as_deref().unwrap_or("unknown");
                state.fatal_error = Some(format!(
                    "delivery timeout after {delivery_timeout_secs}s: input {} never reached ChatGPT (state={last_state}, delivery={last_delivery}, bridge.present={bridge_present})",
                    state.input_id
                ));
                return SseControl::Stop;
            }
        }
    }

    // 2. Final-answer-without-`turn_end` watchdog: CoS sessions can emit a final
    // assistant_message and finish without ever sending `turn_end`.
    if state.has_final_answer() && state.turn_end_outcome.is_none() {
        let should_check = state
            .last_final_live_check
            .is_none_or(|last| now.saturating_duration_since(last) >= FINAL_LIVE_CHECK_INTERVAL);
        if should_check {
            state.last_final_live_check = Some(now);
            if check_completed_via_live(client, deadline, state) {
                return SseControl::Stop;
            }
        }
    }

    // 3. Periodic liveness watchdog during long-running turns (every ~15s).
    if state.saw_user_message || state.our_turn_id.is_some() {
        match state.last_liveness_check {
            None => {
                state.last_liveness_check = Some(now);
            }
            Some(last) if now.saturating_duration_since(last) >= LIVENESS_CHECK_INTERVAL => {
                state.last_liveness_check = Some(now);
                if check_session_liveness(client, deadline, state) {
                    return SseControl::Stop;
                }
            }
            Some(_) => {}
        }
    }

    SseControl::Continue
}

fn catch_up_after_turn_end(
    client: &ControlClient,
    deadline: Instant,
    state: &mut AskWaitState,
    on_event: &mut impl FnMut(&Value, &AskWaitState),
) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return;
    }
    let route = format!(
        "/v1/sessions/{}/events?from={}&limit=100&kinds=assistant_message,chat_error",
        state.session_id, state.next_from
    );
    if let Ok(page) = client.get_json(&route, remaining.min(Duration::from_secs(2))) {
        if let Some(events) = page.get("events").and_then(Value::as_array) {
            for event in events {
                state.process_event(event);
                on_event(event, state);
            }
        }
        if let Some(next_from) = page.get("nextFrom").and_then(Value::as_u64) {
            state.next_from = state.next_from.max(next_from);
        }
    }
}

fn extract_live_turn_outcome(detail: &Value) -> Option<&str> {
    detail
        .get("session")
        .and_then(|session| session.get("lastTurnOutcome"))
        .and_then(Value::as_str)
        .or_else(|| {
            detail
                .get("live")
                .and_then(|live| live.get("lastTurnOutcome"))
                .and_then(Value::as_str)
        })
        .or_else(|| detail.get("lastTurnOutcome").and_then(Value::as_str))
        .filter(|s| !s.is_empty())
}

/// Inspect a `GET /v1/sessions/{id}?live=1` payload and return `Some(true)` if
/// an active turn is confirmed, `Some(false)` if the payload carries `live` or
/// `session` state and confirms no active turn, or `None` if neither object is
/// present (so callers do not misread an empty/unexpected payload as idle).
fn live_turn_active(detail: &Value) -> Option<bool> {
    let live = detail.get("live").and_then(Value::as_object);
    let session = detail.get("session").and_then(Value::as_object);
    if live.is_none() && session.is_none() {
        return None;
    }
    let live_active = live
        .and_then(|obj| obj.get("activeTurnId"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let session_active = session
        .and_then(|obj| obj.get("activeTurnId"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    Some(live_active || session_active)
}

fn check_completed_via_live(
    client: &ControlClient,
    deadline: Instant,
    state: &mut AskWaitState,
) -> bool {
    if !state.has_final_answer() || !(state.saw_user_message || state.is_new_chat) {
        return false;
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    let route = format!("/v1/sessions/{}?live=1", state.session_id);
    if let Ok(detail) = client.get_json(&route, remaining.min(Duration::from_secs(3))) {
        if live_turn_active(&detail) == Some(false) {
            let outcome = extract_live_turn_outcome(&detail).unwrap_or("completed");
            state.turn_end_outcome = Some(outcome.to_owned());
            return true;
        }
    }
    false
}

fn check_session_liveness(
    client: &ControlClient,
    deadline: Instant,
    state: &mut AskWaitState,
) -> bool {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    let route = format!("/v1/sessions/{}?live=1", state.session_id);
    match client.get_json(&route, remaining.min(Duration::from_secs(3))) {
        Ok(detail) => {
            if live_turn_active(&detail) == Some(false) {
                if let Some(outcome) = extract_live_turn_outcome(&detail) {
                    if !is_success_outcome(outcome) || state.has_final_answer() {
                        state.turn_end_outcome = Some(outcome.to_owned());
                        return true;
                    }
                } else if state.has_final_answer() {
                    state.turn_end_outcome = Some("completed".to_owned());
                    return true;
                }
            }
            false
        }
        Err(error)
            if error.status == Some(404)
                || error.code == "session_gone"
                || error.code == "session_not_found" =>
        {
            state.fatal_error = Some(format!(
                "CoS session {} disappeared ({})",
                state.session_id, error.code
            ));
            true
        }
        Err(_) => false,
    }
}

fn check_outbox_failure(client: &ControlClient, deadline: Instant, state: &mut AskWaitState) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return;
    }
    let Ok(outbox) = client.get_json(
        "/v1/inputs?limit=500",
        remaining.min(Duration::from_secs(3)),
    ) else {
        return;
    };
    let Some(rows) = outbox.get("inputs").and_then(Value::as_array) else {
        return;
    };
    let Some(row) = rows
        .iter()
        .find(|row| row.get("id").and_then(Value::as_str) == Some(state.input_id.as_str()))
    else {
        return;
    };
    let row_state = row.get("state").and_then(Value::as_str).unwrap_or("");
    let delivery = row
        .get("delivery")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    if !row_state.is_empty() {
        state.last_input_state = Some(row_state.to_owned());
    }
    if !delivery.is_empty() {
        state.last_input_delivery = Some(delivery.to_owned());
    }
    if row_state == "sent" || delivery == "sent" {
        state.input_sent = true;
    }

    if let Some(delivered_sid) = row
        .get("deliveredSessionId")
        .and_then(Value::as_str)
        .filter(|sid| is_valid_session_id(sid))
    {
        if delivered_sid != state.session_id {
            state.session_id = delivered_sid.to_owned();
            if state.is_new_chat {
                state.next_from = 0;
            }
            state.session_redirected = true;
        }
    }
    if matches!(row_state, "cancelled" | "failed") {
        let err_detail = row
            .get("error")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        state.fatal_error = Some(match err_detail {
            Some(detail) => format!("input {row_state} (delivery={delivery}): {detail}"),
            None => format!("input {row_state} (delivery={delivery})"),
        });
    }
}

fn sleep_until(deadline: Instant, duration: Duration) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if !remaining.is_zero() {
        thread::sleep(duration.min(remaining));
    }
}

pub(crate) struct RecoveredMessage {
    pub(crate) text: String,
    pub(crate) truncated: bool,
    pub(crate) chars: usize,
}

/// Read the untruncated assistant message stored by CoS under
/// `<data-dir>/sessions/<session-id>/messages/*.json` when the Control API
/// clipped its projected `message.text` at 4,000 characters.
pub(crate) fn recover_untruncated_message(
    data_dir: &Path,
    session_id: &str,
    message_id: Option<&str>,
    seq: u64,
) -> Option<RecoveredMessage> {
    if !is_valid_session_id(session_id) {
        return None;
    }
    let messages_dir = data_dir.join("sessions").join(session_id).join("messages");
    let entries = fs::read_dir(&messages_dir).ok()?;
    let mut best: Option<RecoveredMessage> = None;

    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = read_bounded_file(&path, MAX_STORED_MESSAGE_BYTES) else {
            continue;
        };
        let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        if value.get("kind").and_then(Value::as_str) != Some("assistant_message") {
            continue;
        }
        let id_matches = message_id
            .is_some_and(|want| value.get("messageId").and_then(Value::as_str) == Some(want));
        let seq_matches = value.get("seq").and_then(Value::as_u64) == Some(seq);
        if !id_matches && !seq_matches {
            continue;
        }
        let Some(msg) = value.get("message") else {
            continue;
        };
        let Some(text) = msg.get("text").and_then(Value::as_str) else {
            continue;
        };
        let truncated = msg
            .get("truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let chars = msg
            .get("chars")
            .and_then(Value::as_u64)
            .map(|n| n as usize)
            .unwrap_or_else(|| text.chars().count());
        let candidate = RecoveredMessage {
            text: text.to_owned(),
            truncated,
            chars,
        };
        if id_matches {
            return Some(candidate);
        }
        best = Some(candidate);
    }

    best
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcome_classification_treats_non_success_as_error() {
        assert!(is_success_outcome("completed"));
        assert!(is_success_outcome("success"));
        assert!(is_success_outcome("ok"));
        assert!(!is_success_outcome("error"));
        assert!(!is_success_outcome("failed"));
        assert!(!is_success_outcome("cancelled"));
        assert!(!is_success_outcome("interrupted"));
        assert!(!is_success_outcome("aborted"));
    }

    #[test]
    fn blocking_chat_error_is_fatal_when_recoverable_absent_or_false() {
        let mut s1 = AskWaitState::new("in-1".into(), "sess-1".into(), true, 0);
        s1.process_event(&json!({
            "seq": 1,
            "kind": "chat_error",
            "blocking": true,
            "message": {"text": "session expired"}
        }));
        assert_eq!(s1.fatal_error.as_deref(), Some("session expired"));

        let mut s2 = AskWaitState::new("in-2".into(), "sess-2".into(), true, 0);
        s2.process_event(&json!({
            "seq": 1,
            "kind": "chat_error",
            "blocking": true,
            "recoverable": false,
            "reason": "signed_out"
        }));
        assert_eq!(s2.fatal_error.as_deref(), Some("signed_out"));

        let mut s3 = AskWaitState::new("in-3".into(), "sess-3".into(), true, 0);
        s3.process_event(&json!({
            "seq": 1,
            "kind": "chat_error",
            "blocking": true,
            "recoverable": true,
            "reason": "transient_retry"
        }));
        assert!(s3.fatal_error.is_none());
        assert_eq!(s3.warnings, vec!["transient_retry"]);
    }

    #[test]
    fn live_session_detail_reads_nested_session_outcome_and_requires_live_or_session_object() {
        let cos_real_shape = json!({
            "live": { "activeTurnId": null, "stopPending": false },
            "session": { "id": "2026-12-01-da40320c", "activeTurnId": null, "lastTurnOutcome": "error" }
        });
        assert_eq!(live_turn_active(&cos_real_shape), Some(false));
        assert_eq!(extract_live_turn_outcome(&cos_real_shape), Some("error"));

        let session_active = json!({
            "live": { "activeTurnId": null },
            "session": { "activeTurnId": "turn-42", "lastTurnOutcome": "completed" }
        });
        assert_eq!(live_turn_active(&session_active), Some(true));

        let empty_payload = json!({});
        assert_eq!(live_turn_active(&empty_payload), None);
    }
}
