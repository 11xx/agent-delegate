//! Single-shot ChatGPT consultation (`agent-delegate cos ask`) over CoS's Local control API.
//!
//! Uses `POST /v1/inputs` with explicit per-request `model` and `reasoningEffort`
//! so one-off prompts do not depend on CoS's worker broker or global
//! `multiAgent` defaults. Streams session events (falling back to polling when
//! SSE is unavailable) and recovers full untruncated replies from CoS's local
//! session message store when the Control API clips responses at 4,000 chars.

use super::http::{
    generate_uuid_v4, is_lower_uuid, is_valid_session_id, read_bounded_file, require_credentials,
    resolve_data_dir, ControlClient, SseControl, SseEnd,
};
use super::policy::{
    evaluate_freshness, load_local_catalog, now_unix_ms, parse_catalog, resolve_target,
    CatalogSource, ModelSelection,
};
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

/// CoS `POST /v1/inputs` maximum prompt length.
const MAX_PROMPT_CHARS: usize = 64_000;
/// Default wait timeout for standard single-shot prompts (5 minutes).
const DEFAULT_STANDARD_TIMEOUT_SECS: u64 = 300;
/// Default wait timeout for Pro-tier prompts (15 minutes).
const DEFAULT_PRO_TIMEOUT_SECS: u64 = 900;
/// Per-request HTTP timeout matching `cos-bridge`.
const HTTP_TIMEOUT: Duration = Duration::from_secs(25);
/// Maximum size of a single local session message JSON file read during truncation recovery.
const MAX_STORED_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
/// Event kinds requested when watching a single-shot chat turn.
const EVENT_KINDS: &str = "user_message,assistant_message,turn_start,turn_end,chat_error";

/// Parameters for `agent-delegate cos ask`.
#[derive(Debug, Clone)]
pub struct AskOptions {
    pub prompt: String,
    pub selection: ModelSelection,
    pub session_id: Option<String>,
    pub project_id: Option<String>,
    pub input_id: Option<String>,
    pub interrupt: bool,
    pub timeout_secs: Option<u64>,
    pub no_wait: bool,
    pub json: bool,
    pub data_dir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
struct AssistantSnapshot {
    message_id: Option<String>,
    seq: u64,
    text: String,
    truncated: bool,
    chars: usize,
    is_final: bool,
    resolved_model: Option<String>,
}

#[derive(Debug)]
struct AskWaitState {
    input_id: String,
    session_id: String,
    is_new_chat: bool,
    next_from: u64,
    saw_user_message: bool,
    our_turn_id: Option<String>,
    latest_assistant: Option<AssistantSnapshot>,
    turn_end_outcome: Option<String>,
    fatal_error: Option<String>,
}

impl AskWaitState {
    fn is_terminal(&self) -> bool {
        self.turn_end_outcome.is_some() || self.fatal_error.is_some()
    }

    fn has_final_answer(&self) -> bool {
        self.latest_assistant
            .as_ref()
            .is_some_and(|snapshot| snapshot.is_final)
    }

    fn process_event(&mut self, event: &Value) {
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
                if blocking && !recoverable {
                    let message = event
                        .get("message")
                        .and_then(|m| m.get("text"))
                        .and_then(Value::as_str)
                        .or_else(|| event.get("reason").and_then(Value::as_str))
                        .unwrap_or("ChatGPT reported a blocking error");
                    self.fatal_error = Some(message.to_owned());
                }
            }
            _ => {}
        }
    }

    fn matches_turn(&self, event_turn: Option<&str>) -> bool {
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

    // 2. Load fresh model catalog and resolve target model + effort.
    let catalog = if supports_models {
        match client.get_json("/v1/models", HTTP_TIMEOUT) {
            Ok(val) => match parse_catalog(&val, CatalogSource::LiveApi) {
                Ok(cat) if !cat.models.is_empty() => cat,
                _ => load_local_catalog(&data_dir)?,
            },
            Err(_) => load_local_catalog(&data_dir)?,
        }
    } else {
        load_local_catalog(&data_dir)?
    };
    let now_ms = now_unix_ms()?;
    evaluate_freshness(catalog.observed_at_ms, now_ms).require_fresh()?;
    let target = resolve_target(&catalog, &opts.selection)?;

    // 3. When continuing an existing session, capture its current tail cursor before sending.
    let start_from = if let Some(sid) = opts.session_id.as_deref() {
        let page = client
            .get_json(&format!("/v1/sessions/{sid}/events?limit=1"), HTTP_TIMEOUT)
            .map_err(|error| anyhow::anyhow!("cannot read existing CoS session {sid}: {error}"))?;
        page.get("nextFrom").and_then(Value::as_u64).unwrap_or(0)
    } else {
        0
    };

    // 4. Send message via POST /v1/inputs with explicit per-request model and reasoningEffort.
    let mut payload = serde_json::Map::new();
    payload.insert("id".to_owned(), json!(input_id));
    payload.insert("text".to_owned(), json!(opts.prompt));
    payload.insert("model".to_owned(), json!(target.id));
    payload.insert("reasoningEffort".to_owned(), json!(target.effort));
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
            "model": target.id,
            "model_label": target.label,
            "reasoning_effort": target.effort,
            "is_pro": target.is_pro,
            "replayed": replayed,
            "input": input_obj,
        });
        writeln!(stdout, "{}", serde_json::to_string(&admitted)?)?;
        return Ok(0);
    }

    // 5. Wait for the assistant turn to complete.
    let timeout_secs = opts.timeout_secs.unwrap_or(if target.is_pro {
        DEFAULT_PRO_TIMEOUT_SECS
    } else {
        DEFAULT_STANDARD_TIMEOUT_SECS
    });
    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));

    let mut state = AskWaitState {
        input_id: input_id.clone(),
        session_id,
        is_new_chat: opts.session_id.is_none(),
        next_from: start_from,
        saw_user_message: false,
        our_turn_id: None,
        latest_assistant: None,
        turn_end_outcome: None,
        fatal_error: None,
    };

    wait_for_answer(&client, supports_stream, deadline, &mut state)?;

    // 6. Report error, timeout (exit 124), or completed answer.
    if let Some(error) = state.fatal_error {
        if opts.json {
            let out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "error",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target.id,
                "model_label": target.label,
                "reasoning_effort": target.effort,
                "is_pro": target.is_pro,
                "next_from": state.next_from,
                "error": error,
            });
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
                "model": target.id,
                "model_label": target.label,
                "reasoning_effort": target.effort,
                "is_pro": target.is_pro,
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

    let Some(mut answer) = state.latest_assistant else {
        if opts.json {
            let out = json!({
                "schema": "agent-delegate-cos-ask/1",
                "status": "error",
                "input_id": state.input_id,
                "session_id": state.session_id,
                "model": target.id,
                "model_label": target.label,
                "reasoning_effort": target.effort,
                "is_pro": target.is_pro,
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
            "model": target.id,
            "model_label": target.label,
            "resolved_model": answer.resolved_model,
            "reasoning_effort": target.effort,
            "is_pro": target.is_pro,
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
    state: &mut AskWaitState,
) -> Result<()> {
    let mut backoff_ms = 150u64;

    while Instant::now() < deadline && !state.is_terminal() {
        if supports_stream {
            let route = format!(
                "/v1/sessions/{}/events/stream?from={}&kinds={EVENT_KINDS}",
                state.session_id, state.next_from
            );
            match client.stream_sse(&route, deadline, |event| {
                state.process_event(&event.data);
                if state.is_terminal() {
                    SseControl::Stop
                } else {
                    SseControl::Continue
                }
            }) {
                Ok(SseEnd::StoppedByCaller) => {
                    catch_up_after_turn_end(client, deadline, state);
                    break;
                }
                Ok(SseEnd::Deadline) => break,
                Ok(SseEnd::ServerEnd { reason }) => {
                    if reason == "session_gone" || reason == "error" {
                        state.fatal_error = Some(format!("CoS event stream ended with {reason}"));
                        break;
                    }
                    if check_completed_via_live(client, deadline, state) {
                        break;
                    }
                    if !state.saw_user_message {
                        check_outbox_failure(client, deadline, state);
                    }
                    if !state.is_terminal() {
                        sleep_until(deadline, Duration::from_millis(100));
                    }
                }
                Ok(SseEnd::Eof) => {
                    if check_completed_via_live(client, deadline, state) {
                        break;
                    }
                    if !state.saw_user_message {
                        check_outbox_failure(client, deadline, state);
                    }
                    if !state.is_terminal() {
                        sleep_until(deadline, Duration::from_millis(100));
                    }
                }
                Err(error) if error.status == Some(404) || error.code == "session_not_found" => {
                    // New chat may still be opening in the browser; inspect outbox for redirect or fast failure.
                    check_outbox_failure(client, deadline, state);
                    if state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                    continue;
                }
                Err(error) if error.code == "busy" || error.code == "request_timeout" => {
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
                "/v1/sessions/{}/events?from={}&limit=100&kinds={EVENT_KINDS}",
                state.session_id, state.next_from
            );
            match client.get_json(&route, remaining.min(HTTP_TIMEOUT)) {
                Ok(page) => {
                    backoff_ms = 150;
                    if let Some(events) = page.get("events").and_then(Value::as_array) {
                        for event in events {
                            state.process_event(event);
                        }
                    }
                    if let Some(next_from) = page.get("nextFrom").and_then(Value::as_u64) {
                        state.next_from = state.next_from.max(next_from);
                    }
                    if state.turn_end_outcome.is_some() {
                        catch_up_after_turn_end(client, deadline, state);
                        break;
                    }
                    if state.fatal_error.is_some() {
                        break;
                    }
                    if check_completed_via_live(client, deadline, state) {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(400));
                }
                Err(error) if error.status == Some(404) || error.code == "session_not_found" => {
                    check_outbox_failure(client, deadline, state);
                    if state.is_terminal() {
                        break;
                    }
                    sleep_until(deadline, Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(1_000);
                }
                Err(error) if error.code == "busy" || error.code == "request_timeout" => {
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

fn catch_up_after_turn_end(client: &ControlClient, deadline: Instant, state: &mut AskWaitState) {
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
            }
        }
        if let Some(next_from) = page.get("nextFrom").and_then(Value::as_u64) {
            state.next_from = state.next_from.max(next_from);
        }
    }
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
        let active_turn = detail
            .get("live")
            .and_then(|live| live.get("activeTurnId"))
            .and_then(Value::as_str);
        if active_turn.is_none() {
            state.turn_end_outcome = Some("completed".to_owned());
            return true;
        }
    }
    false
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
    if let Some(delivered_sid) = row
        .get("deliveredSessionId")
        .and_then(Value::as_str)
        .filter(|sid| is_valid_session_id(sid))
    {
        if delivered_sid != state.session_id {
            state.session_id = delivered_sid.to_owned();
        }
    }
    let row_state = row.get("state").and_then(Value::as_str).unwrap_or("");
    if matches!(row_state, "cancelled" | "failed") {
        let err_detail = row
            .get("error")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let delivery = row
            .get("delivery")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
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

struct RecoveredMessage {
    text: String,
    truncated: bool,
    chars: usize,
}

/// Read the untruncated assistant message stored by CoS under
/// `<data-dir>/sessions/<session-id>/messages/*.json` when the Control API
/// clipped its projected `message.text` at 4,000 characters.
fn recover_untruncated_message(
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
