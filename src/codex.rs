use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::process::{ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use crate::{RunMeta, RunMode, RunPaths};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LiveTurn {
    pub thread_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartupPhase {
    Initialize,
    Thread,
    Turn,
    Running,
}

impl std::fmt::Display for StartupPhase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Initialize => "initialize",
            Self::Thread => "thread",
            Self::Turn => "turn",
            Self::Running => "running",
        })
    }
}

#[derive(Debug)]
struct StartupFailure(StartupPhase);

impl std::fmt::Display for StartupFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Codex startup failed during {}", self.0)
    }
}

impl std::error::Error for StartupFailure {}

pub(crate) fn startup_failure_phase(error: &anyhow::Error) -> Option<StartupPhase> {
    error
        .downcast_ref::<StartupFailure>()
        .map(|failure| failure.0)
}

struct Startup {
    phase: StartupPhase,
    deadline: Instant,
}

impl Startup {
    fn new() -> Self {
        Self {
            phase: StartupPhase::Initialize,
            deadline: Instant::now() + Duration::from_secs(30),
        }
    }

    fn check_deadline(&self) -> Result<()> {
        if self.phase != StartupPhase::Running && Instant::now() >= self.deadline {
            bail!("app-server startup timed out during {}", self.phase);
        }
        Ok(())
    }
}

pub(crate) fn is_app_server(meta: &RunMeta) -> bool {
    meta.backend == "codex" && meta.argv.first().is_some_and(|a| a == "app-server")
}

fn request(id: impl Into<Value>, method: &str, params: Value) -> Value {
    json!({"id":id.into(),"method":method,"params":params})
}

fn input(text: &str) -> Value {
    json!([{"type":"text","text":text,"text_elements":[]}])
}

fn thread_request(meta: &RunMeta, requested_thread: Option<&str>) -> Result<Value> {
    let mode =
        crate::codex_sandbox(&meta.argv).context("app-server invocation has no sandbox mode")?;
    let sandbox = mode.as_str();
    let auto_review = mode == crate::CodexSandbox::AutoReview;
    let mut params = json!({"cwd":meta.repo,"sandbox":sandbox,
        "approvalPolicy":if auto_review { "on-request" } else { "never" },"config":{}});
    if let Some(model) = crate::route::named(&meta.route.model) {
        params["model"] = json!(model);
    }
    if let Some(effort) = crate::route::named(&meta.route.effort) {
        params["config"]["model_reasoning_effort"] = json!(effort);
    }
    if auto_review {
        params["approvalsReviewer"] = json!("auto_review");
    }
    let method = match meta.mode {
        RunMode::Run => {
            params["ephemeral"] = json!(false);
            "thread/start"
        }
        RunMode::Resume | RunMode::Fork => {
            params["threadId"] =
                json!(requested_thread.context("follow-up has no requested thread id")?);
            params["excludeTurns"] = json!(true);
            if meta.mode == RunMode::Fork {
                params["ephemeral"] = json!(false);
                "thread/fork"
            } else {
                "thread/resume"
            }
        }
    };
    Ok(request(2, method, params))
}

fn steer_request(turn: Option<&LiveTurn>, id: &str, text: &str) -> Result<Value> {
    let turn = turn.context("no live Codex turn; use resume")?;
    Ok(request(
        format!("steer:{id}"),
        "turn/steer",
        json!({
            "threadId":turn.thread_id,"expectedTurnId":turn.turn_id,
            "clientUserMessageId":id,"input":input(text)
        }),
    ))
}

#[derive(Default)]
struct TurnState {
    thread_id: Option<String>,
    live: Option<LiveTurn>,
    final_message: Option<String>,
}

impl TurnState {
    fn observe(&mut self, record: &Value) -> Option<Result<()>> {
        let params = &record["params"];
        if params["threadId"].as_str() != Some(self.thread_id.as_deref()?) {
            return None;
        }
        match record["method"].as_str() {
            Some("turn/started") => {
                if let Some(id) = params["turn"]["id"].as_str() {
                    self.live = Some(LiveTurn {
                        thread_id: self.thread_id.clone()?,
                        turn_id: id.into(),
                    });
                    self.final_message = None;
                }
            }
            Some("item/completed")
                if self
                    .live
                    .as_ref()
                    .is_some_and(|live| params["turnId"].as_str() == Some(&live.turn_id)) =>
            {
                let item = &params["item"];
                if item["type"] == "agentMessage" && item["phase"] != "commentary" {
                    self.final_message = item["text"].as_str().map(str::to_owned);
                }
            }
            Some("turn/completed")
                if self
                    .live
                    .as_ref()
                    .is_some_and(|live| params["turn"]["id"].as_str() == Some(&live.turn_id)) =>
            {
                if self.final_message.is_none() {
                    self.final_message = params["turn"]["items"].as_array().and_then(|items| {
                        items.iter().rev().find_map(|item| {
                            (item["type"] == "agentMessage" && item["phase"] != "commentary")
                                .then(|| item["text"].as_str().map(str::to_owned))
                                .flatten()
                        })
                    });
                }
                self.live = None;
                return Some(if params["turn"]["status"] == "completed" {
                    Ok(())
                } else {
                    Err(anyhow::anyhow!(
                        "Codex turn {}: {}",
                        params["turn"]["status"],
                        params["turn"]["error"]
                    ))
                });
            }
            _ => {}
        }
        None
    }
}

fn send(stdin: &mut impl Write, value: &Value) -> Result<()> {
    serde_json::to_writer(&mut *stdin, value)?;
    stdin.write_all(b"\n")?;
    stdin.flush().context("flush app-server request")
}

struct SentSteer {
    turn: LiveTurn,
    sent: Instant,
    received: bool,
}

fn resolve_steer(
    paths: &RunPaths,
    record: &Value,
    sent: &mut BTreeMap<String, SentSteer>,
) -> Result<()> {
    if let Some(id) = record["id"]
        .as_str()
        .and_then(|id| id.strip_prefix("steer:"))
    {
        if let Some(request) = sent.get_mut(id).filter(|request| !request.received) {
            request.received = true;
            let (outcome, detail) = if let Some(error) = record.get("error") {
                ("rejected", format!("app-server rejected steering: {error}"))
            } else if record["result"]["turnId"].as_str() == Some(&request.turn.turn_id) {
                (
                    "accepted",
                    "app-server accepted input for the requested turn; consumption unverified"
                        .into(),
                )
            } else {
                (
                    "rejected",
                    "app-server response did not identify the requested turn".into(),
                )
            };
            crate::control::complete_codex_steer(paths, id, outcome, detail)?;
        }
    }
    if record["method"] == "item/completed" && record["params"]["item"]["type"] == "userMessage" {
        if let Some(id) = record["params"]["item"]["clientId"].as_str() {
            if sent.get(id).is_some_and(|request| {
                record["params"]["threadId"].as_str() == Some(&request.turn.thread_id)
                    && record["params"]["turnId"].as_str() == Some(&request.turn.turn_id)
            }) {
                crate::control::confirm_codex_steer(paths, id)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn supervise(
    paths: &RunPaths,
    mut stdin: ChildStdin,
    stdout: ChildStdout,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let (tx, rx) = mpsc::sync_channel(128);
    let log_paths = paths.clone();
    let reader = std::thread::spawn(move || {
        let Ok(mut log) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_paths.log)
        else {
            return;
        };
        for line in BufReader::new(stdout).lines() {
            let record = line.context("read app-server stdout").and_then(|line| {
                writeln!(log, "{line}")?;
                serde_json::from_str::<Value>(&line).context("parse app-server message")
            });
            let _ = tx.send(record);
        }
    });
    let mut sent = BTreeMap::new();
    let mut startup = Startup::new();
    let result = drive(paths, &mut stdin, &rx, &stop, &mut sent, &mut startup).map_err(|error| {
        if startup.phase == StartupPhase::Running {
            error
        } else {
            error.context(StartupFailure(startup.phase))
        }
    });
    let sealed = crate::control::seal_codex_input(paths);
    drop(stdin);
    let mut drained = Ok(());
    for record in rx {
        let resolved = record.and_then(|record| resolve_steer(paths, &record, &mut sent));
        if drained.is_ok() {
            drained = resolved;
        }
    }
    let _ = reader.join();
    let closed = crate::control::close_codex_input(paths);
    result.and(sealed).and(drained).and(closed)
}

fn drive(
    paths: &RunPaths,
    stdin: &mut impl Write,
    rx: &mpsc::Receiver<Result<Value>>,
    stop: &AtomicBool,
    pending: &mut BTreeMap<String, SentSteer>,
    startup: &mut Startup,
) -> Result<()> {
    let meta = paths.read_meta()?;
    let requested_thread = paths.read_codex_thread_request()?;
    send(
        stdin,
        &request(
            1,
            "initialize",
            json!({"clientInfo":{
                "name":"agent_delegate","title":"Agent Delegate","version":env!("CARGO_PKG_VERSION")
            }}),
        ),
    )?;
    let mut state = TurnState::default();
    loop {
        match rx.recv_timeout(Duration::from_millis(20)) {
            Ok(record) => {
                let record = record?;
                let previous_live = state.live.clone();
                if record.get("id").is_some() && record.get("method").is_some() {
                    send(
                        stdin,
                        &json!({"id":record["id"],"error":{
                            "code":-32601,"message":"Unattended delegations do not service client tool or approval requests"
                        }}),
                    )?;
                    bail!("unexpected app-server request: {}", record["method"]);
                }
                resolve_steer(paths, &record, pending)?;
                if let Some(id) = record["id"].as_u64() {
                    if let Some(error) = record.get("error") {
                        bail!("app-server request {id} failed: {error}");
                    }
                    match id {
                        1 => {
                            startup.phase = StartupPhase::Thread;
                            send(stdin, &json!({"method":"initialized"}))?;
                            send(stdin, &thread_request(&meta, requested_thread.as_deref())?)?;
                        }
                        2 => {
                            let id = record["result"]["thread"]["id"]
                                .as_str()
                                .context("thread response has no id")?;
                            startup.phase = StartupPhase::Turn;
                            state.thread_id = Some(id.into());
                            let confirmed =
                                paths.modify_meta(|m| m.session_id = Some(id.into()))?;
                            crate::activity::prepare_codex_thread(
                                paths,
                                &confirmed,
                                record["result"]["thread"]["path"].as_str(),
                            )?;
                            crate::events::append(
                                paths,
                                "executor-identified",
                                json!({"session_id":id}),
                            )?;
                            let mut log = OpenOptions::new()
                                .append(true)
                                .create(true)
                                .open(&paths.log)?;
                            writeln!(log, "session id: {id}")?;
                            send(
                                stdin,
                                &request(
                                    3,
                                    "turn/start",
                                    turn_start(id, &meta.route, input(&paths.read_brief()?)),
                                ),
                            )?;
                        }
                        3 => {
                            let turn = &record["result"]["turn"];
                            let id = turn["id"].as_str().context("turn response has no id")?;
                            if turn["status"] != "inProgress" {
                                bail!(
                                    "turn/start did not start an active turn: {}",
                                    turn["status"]
                                );
                            }
                            state.live = Some(LiveTurn {
                                thread_id: state.thread_id.clone().context("turn has no thread")?,
                                turn_id: id.into(),
                            });
                        }
                        _ => {}
                    }
                }
                let finished = state.observe(&record);
                if state.live.is_some() {
                    startup.phase = StartupPhase::Running;
                }
                if state.live != previous_live {
                    if let Some(turn) = &state.live {
                        crate::activity::start_codex_turn(paths, turn)?;
                    }
                    crate::control::set_codex_live_turn(paths, state.live.clone())?;
                }
                if let Some(result) = finished {
                    if let Some(text) = &state.final_message {
                        fs::write(&paths.report, text)?;
                    }
                    return result;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                bail!("app-server output closed before turn completion")
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if stop.load(Ordering::Acquire) {
                    bail!("Codex app-server stopped before turn completion");
                }
            }
        }
        startup.check_deadline()?;
        for (id, text) in crate::control::pending_codex_steers(paths)? {
            if pending.contains_key(&id) {
                continue;
            }
            match steer_request(state.live.as_ref(), &id, &text) {
                Ok(request) => {
                    send(stdin, &request)?;
                    pending.insert(
                        id,
                        SentSteer {
                            turn: state.live.clone().context("steer has no live turn")?,
                            sent: Instant::now(),
                            received: false,
                        },
                    );
                }
                Err(error) => {
                    crate::control::complete_codex_steer(paths, &id, "rejected", error.to_string())?
                }
            }
        }
        if pending
            .values()
            .any(|request| !request.received && request.sent.elapsed() >= Duration::from_secs(30))
        {
            bail!("app-server steering receipt timed out");
        }
    }
}

/// A `turn/start` request's parameters, naming the effort only when the
/// route names one.
fn turn_start(thread: &str, route: &crate::Route, input: Value) -> Value {
    let mut params = json!({"threadId":thread,"input":input});
    if let Some(effort) = crate::route::named(&route.effort) {
        params["effort"] = json!(effort);
    }
    params
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notifications() -> Vec<Value> {
        include_str!("../tests/fixtures/codex-app-server.jsonl")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    // Claim: the startup deadline names the pending phase and cannot expire an active turn.
    // Rejects blaming initialization after it completed or timing out confirmed work.
    #[test]
    fn startup_deadline_names_its_phase_and_excludes_running_turns() {
        for (phase, name) in [
            (StartupPhase::Thread, "thread"),
            (StartupPhase::Turn, "turn"),
            (StartupPhase::Initialize, "initialize"),
        ] {
            let startup = Startup {
                phase,
                deadline: Instant::now(),
            };
            assert_eq!(
                startup.check_deadline().unwrap_err().to_string(),
                format!("app-server startup timed out during {name}")
            );
        }
        let startup = Startup {
            phase: StartupPhase::Running,
            deadline: Instant::now(),
        };
        assert!(startup.check_deadline().is_ok());
    }

    #[test]
    fn recorded_notifications_track_turn_and_final_message() {
        let mut state = TurnState {
            thread_id: Some("thread-1".into()),
            ..Default::default()
        };
        let records = notifications();
        assert!(steer_request(state.live.as_ref(), "update-1", "correction").is_err());
        assert!(state.observe(&records[0]).is_none());
        assert_eq!(state.live.as_ref().unwrap().turn_id, "turn-1");
        let steer = steer_request(state.live.as_ref(), "update-1", "correction").unwrap();
        assert_eq!(
            steer,
            json!({"id":"steer:update-1","method":"turn/steer","params":{
            "threadId":"thread-1","expectedTurnId":"turn-1","clientUserMessageId":"update-1",
            "input":[{"type":"text","text":"correction","text_elements":[]}]}})
        );
        for record in &records[1..records.len() - 1] {
            assert!(state.observe(record).is_none());
        }
        assert_eq!(state.final_message.as_deref(), Some("STEERED"));
        assert!(state.observe(records.last().unwrap()).unwrap().is_ok());
        assert!(steer_request(state.live.as_ref(), "update-2", "later").is_err());
        state.observe(&records[0]);
        assert!(state.observe(records.last().unwrap()).unwrap().is_ok());
        assert_eq!(state.final_message.as_deref(), Some("STEERED"));
    }

    #[test]
    fn unrelated_threads_and_stale_turns_do_not_finish_the_turn() {
        let mut state = TurnState {
            thread_id: Some("thread-1".into()),
            ..Default::default()
        };
        let records = notifications();
        state.observe(&records[0]);
        let mut stale = records.last().unwrap().clone();
        stale["params"]["turn"]["id"] = json!("turn-0");
        assert!(state.observe(&stale).is_none());
        stale["params"]["threadId"] = json!("other-thread");
        stale["params"]["turn"]["id"] = json!("turn-1");
        assert!(state.observe(&stale).is_none());
        assert!(state.live.is_some());
        let mut failed = records.last().unwrap().clone();
        failed["params"]["turn"]["status"] = json!("failed");
        failed["params"]["turn"]["error"] = json!({"message":"fixture failure"});
        assert!(state.observe(&failed).unwrap().is_err());
        assert!(state.live.is_none());
    }
}

#[cfg(test)]
mod request_tests {
    use super::*;

    fn meta() -> RunMeta {
        let paths = crate::RunStore::new(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("target")
                .join(format!("codex-protocol-tests-{}", std::process::id())),
        )
        .create_run(Some("protocol"), "codex")
        .unwrap();
        fs::write(&paths.meta, serde_json::to_vec(&json!({
            "route":{"backend":"codex","effort":"low","model":"fixture-model","profile":"extract",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":"codex","mode":"run","program":"codex",
            "argv":["app-server","-c","sandbox_mode=\"read-only\""],
            "cwd":"/workspace","repo":"/workspace","brief_path":"/brief","label":"fixture",
            "start_timestamp":"2026-01-01T00:00:00Z","first_output_deadline":"2026-01-01T00:00:05Z"
        })).unwrap()).unwrap();
        paths.read_meta().unwrap()
    }

    #[test]
    fn auto_review_thread_settings_are_explicit_for_every_operation() {
        let mut meta = meta();
        meta.argv = vec![
            "app-server".into(),
            "-c".into(),
            "sandbox_mode=\"workspace-write\"".into(),
            "-c".into(),
            "approvals_reviewer=\"auto_review\"".into(),
        ];
        for mode in [RunMode::Run, RunMode::Resume, RunMode::Fork] {
            meta.mode = mode;
            let request = thread_request(&meta, Some("parent")).unwrap();
            assert_eq!(request["params"]["sandbox"], "workspace-write");
            assert_eq!(request["params"]["approvalPolicy"], "on-request");
            assert_eq!(request["params"]["approvalsReviewer"], "auto_review");
        }
    }

    #[test]
    fn thread_requests_pin_settings_and_follow_up_identity() {
        let mut meta = meta();
        let start = thread_request(&meta, Some("thread-1")).unwrap();
        assert_eq!(
            start,
            json!({"id":2,"method":"thread/start","params":{
            "model":"fixture-model","cwd":"/workspace","sandbox":"read-only","approvalPolicy":"never",
            "config":{"model_reasoning_effort":"low"},"ephemeral":false}})
        );
        for (mode, method) in [
            (RunMode::Resume, "thread/resume"),
            (RunMode::Fork, "thread/fork"),
        ] {
            meta.mode = mode;
            assert!(thread_request(&meta, None).is_err());
            assert!(meta.session_id.is_none());
            let request = thread_request(&meta, Some("thread-1")).unwrap();
            assert_eq!(request["method"], method);
            assert_eq!(request["params"]["threadId"], "thread-1");
            assert_eq!(request["params"]["excludeTurns"], true);
            assert_eq!(request["params"]["sandbox"], "read-only");
            meta.session_id = Some("unconfirmed-parent".into());
            assert!(thread_request(&meta, None).is_err());
            meta.session_id = None;
        }
    }

    #[test]
    fn only_app_server_codex_metadata_supports_steering() {
        let mut meta = meta();
        assert_eq!(crate::control::steer_support(&meta), Some("codex"));
        meta.argv = vec!["exec".into(), "-s".into(), "read-only".into()];
        assert_eq!(crate::control::steer_support(&meta), None);
    }
}
