//! Shared-daemon threads have logical outcomes; the proxy owns only transport.

use anyhow::{bail, Context, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdin};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use crate::{CancelOutcome, ExitRecord, FirstArtifact, FirstArtifactKind, RunPaths};

#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DaemonRun {
    pub proxy_pid: Option<u32>,
    pub proxy_start_time_ticks: Option<u64>,
    pub daemon_version: Option<String>,
    pub turn_ids: Vec<String>,
    pub turn_status: Option<String>,
    pub archive_outcome: Option<String>,
}

struct Connection {
    child: Child,
    input: Option<ChildStdin>,
    messages: Receiver<Result<Value>>,
    reader: Option<thread::JoinHandle<()>>,
}

impl Connection {
    fn open(paths: &RunPaths) -> Result<Self> {
        let meta = paths.read_meta()?;
        let mut command = crate::process::backend_command(paths, &meta, true, None)?;
        command.process_group(0);
        let mut child = command
            .spawn()
            .context("connect existing Codex daemon proxy")?;
        let input = child.stdin.take();
        let stdout = child.stdout.take().context("proxy has no stdout")?;
        let (tx, messages) = mpsc::sync_channel(128);
        let log_path = paths.log.clone();
        let reader = thread::spawn(move || {
            let mut log = OpenOptions::new()
                .create(true)
                .append(true)
                .open(log_path)
                .ok();
            for line in BufReader::new(stdout).lines() {
                let record = line.context("read daemon proxy").and_then(|line| {
                    if let Some(log) = &mut log {
                        writeln!(log, "{line}")?;
                    }
                    serde_json::from_str(&line).context("parse daemon message")
                });
                if tx.send(record).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            input,
            messages,
            reader: Some(reader),
        })
    }

    fn send(&mut self, id: Value, method: &str, params: Value) -> Result<()> {
        let input = self.input.as_mut().context("daemon connection closed")?;
        serde_json::to_writer(
            &mut *input,
            &json!({"id":id,"method":method,"params":params}),
        )?;
        input.write_all(b"\n")?;
        input.flush()?;
        Ok(())
    }

    fn initialize(&mut self) -> Result<String> {
        self.send(
            json!(1),
            "initialize",
            json!({
                "clientInfo":{"name":"agent_delegate","version":env!("CARGO_PKG_VERSION")},
                "capabilities":{"experimentalApi":true}
            }),
        )?;
        let result = self.reply(1)?;
        let version = result["userAgent"]
            .as_str()
            .context("daemon did not report its version")?
            .to_owned();
        let input = self.input.as_mut().context("daemon connection closed")?;
        writeln!(input, "{{\"method\":\"initialized\"}}")?;
        input.flush()?;
        Ok(version)
    }

    fn reply(&mut self, id: u64) -> Result<Value> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let record = self
                .messages
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .context("daemon request deadline or connection loss")??;
            if record["id"] == id {
                if let Some(error) = record.get("error") {
                    bail!("daemon request rejected: {error}");
                }
                return Ok(record["result"].clone());
            }
            if record.get("id").is_some() && record.get("method").is_some() {
                bail!("shared daemon requested unattended client input");
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.input.take();
        // Killing the proxy closes this subscription; it cannot cancel daemon tools.
        let _ = self.child.kill();
        let _ = self.child.wait();
        let (_, empty) = mpsc::channel();
        drop(std::mem::replace(&mut self.messages, empty));
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

pub(crate) fn supervise(paths: &RunPaths) -> Result<()> {
    paths.modify_meta(|meta| {
        meta.supervisor_pid = Some(std::process::id());
        meta.supervisor_start_time_ticks =
            crate::process::process_start_time_ticks(std::process::id());
        if let Some(memory) = &mut meta.memory {
            memory.applied = false;
            memory.unavailable_reason =
                Some("shared daemon executor has no per-run memory scope".into());
        }
    })?;
    let mut connection = match Connection::open(paths) {
        Ok(connection) => connection,
        Err(error) => {
            finish(
                paths,
                "launch-failed",
                None,
                Some(format!("daemon proxy launch failed: {error:#}")),
            )?;
            println!("supervisor-error: daemon proxy launch failed");
            std::io::stdout().flush()?;
            return Ok(());
        }
    };
    let pid = connection.child.id();
    paths.modify_meta(|meta| {
        let daemon = meta.codex_daemon.as_mut().unwrap();
        daemon.proxy_pid = Some(pid);
        daemon.proxy_start_time_ticks = crate::process::process_start_time_ticks(pid);
    })?;
    println!("child-pid: {pid}");
    std::io::stdout().flush()?;
    let result = run(paths, &mut connection);
    drop(connection);
    match result {
        Ok(status) => finish(paths, if status == "interrupted" { "cancelled" } else { "exited" }, Some(&status), None),
        Err(error) => finish(paths, "executor-lost", None, Some(format!("executor-lost: daemon observation ended; turn and tool outcomes are unknown: {error:#}"))),
    }
}

fn run(paths: &RunPaths, connection: &mut Connection) -> Result<String> {
    let started = Instant::now();
    let version = connection.initialize()?;
    paths.modify_meta(|meta| {
        meta.codex_daemon.as_mut().unwrap().daemon_version = Some(version);
    })?;
    let meta = paths.read_meta()?;
    let sandbox = crate::codex_sandbox(&meta.argv).context("daemon run has no sandbox")?;
    let mut config = json!({});
    if let Some(effort) = crate::route::named(&meta.route.effort) {
        config["model_reasoning_effort"] = json!(effort);
    }
    for pair in meta.argv.windows(2) {
        if pair[0] == "-c" {
            if let Some(roots) = pair[1].strip_prefix("sandbox_workspace_write.writable_roots=") {
                config["sandbox_workspace_write.writable_roots"] = serde_json::from_str(roots)?;
            }
        }
    }
    connection.send(
        json!(2),
        "thread/start",
        {
            let mut params = json!({
                "cwd":meta.repo,"sandbox":sandbox.as_str(),
                "approvalPolicy":"never","config":config,
                "ephemeral":false,"threadSource":"agent-delegate"
            });
            if let Some(model) = crate::route::named(&meta.route.model) {
                params["model"] = json!(model);
            }
            params
        },
    )?;
    let response = connection.reply(2)?;
    let thread_id = response["thread"]["id"]
        .as_str()
        .context("daemon returned no thread id")?
        .to_owned();
    let confirmed = paths.modify_meta(|meta| {
        meta.session_id = Some(thread_id.clone());
    })?;
    crate::activity::capture_codex_thread(
        paths,
        &confirmed,
        crate::status::locate_session_file_bounded(&confirmed),
    )?;
    crate::events::append(
        paths,
        "executor-identified",
        json!({"session_id":thread_id}),
    )?;
    connection.send(
        json!(3),
        "turn/start",
        {
            let mut params = json!({
                "threadId":thread_id,"turnTrigger":"delegation",
                "input":[{"type":"text","text":paths.read_brief()?,"text_elements":[]}]
            });
            if let Some(effort) = crate::route::named(&meta.route.effort) {
                params["effort"] = json!(effort);
            }
            params
        },
    )?;
    let mut turn_id: Option<String> = None;
    let mut first_output = false;
    let mut report = String::new();
    let mut sent = BTreeSet::new();
    let mut confirmed = false;
    loop {
        match connection.messages.recv_timeout(Duration::from_millis(50)) {
            Ok(record) => {
                let record = record?;
                if record.get("id").is_some() && record.get("method").is_some() {
                    bail!("shared daemon requested unattended client input");
                }
                if record["id"] == 3 {
                    if record.get("error").is_some() {
                        bail!("daemon turn/start rejected");
                    }
                    let turn = &record["result"]["turn"];
                    if turn["status"] != "inProgress" {
                        bail!("daemon did not start an active turn");
                    }
                    let id = turn["id"].as_str().context("turn response has no id")?;
                    if turn_id.as_deref().is_some_and(|expected| expected != id) {
                        bail!("turn response does not match its started notification");
                    }
                    turn_id = Some(id.into());
                    paths.modify_meta(|meta| {
                        let daemon = meta.codex_daemon.as_mut().unwrap();
                        if !daemon.turn_ids.iter().any(|turn| turn == id) {
                            daemon.turn_ids.push(id.into());
                        }
                    })?;
                    confirmed = true;
                }
                let params = &record["params"];
                if params["threadId"].as_str() != Some(&thread_id) {
                    continue;
                }
                if record["method"] == "turn/started" {
                    let id = params["turn"]["id"]
                        .as_str()
                        .context("turn notification has no id")?;
                    if turn_id.as_deref().is_some_and(|expected| expected != id) {
                        continue;
                    }
                    turn_id = Some(id.into());
                    crate::activity::start_codex_turn(
                        paths,
                        &crate::codex::LiveTurn {
                            thread_id: thread_id.clone(),
                            turn_id: id.into(),
                        },
                    )?;
                    paths.modify_meta(|meta| {
                        let daemon = meta.codex_daemon.as_mut().unwrap();
                        if !daemon.turn_ids.iter().any(|turn| turn == id) {
                            daemon.turn_ids.push(id.into());
                        }
                    })?;
                    crate::control::set_codex_live_turn(
                        paths,
                        Some(crate::codex::LiveTurn {
                            thread_id: thread_id.clone(),
                            turn_id: id.into(),
                        }),
                    )?;
                    crate::events::append(
                        paths,
                        "started",
                        json!({"supervisor_pid":std::process::id(),"thread_id":thread_id,"turn_id":id,"execution":"codex-daemon","process_group":null,"native_exit_status":null}),
                    )?;
                }
                let matching = turn_id
                    .as_deref()
                    .is_some_and(|turn| params["turnId"].as_str() == Some(turn));
                if matching && output_bearing(&record) && !first_output {
                    first_output = true;
                    let observation = FirstArtifact {
                        kind: FirstArtifactKind::LogBytes,
                        appeared_at: Utc::now(),
                    };
                    paths.modify_meta(|meta| {
                        meta.first_artifact = Some(observation.clone());
                    })?;
                    crate::events::append(
                        paths,
                        "first-output",
                        json!({"kind":"daemon-notification","thread_id":thread_id,"turn_id":turn_id}),
                    )?;
                }
                if matching && record["method"] == "item/completed" {
                    let item = &params["item"];
                    if item["type"] == "agentMessage" && item["phase"] != "commentary" {
                        report = item["text"].as_str().unwrap_or("").into();
                    }
                    crate::events::append(
                        paths,
                        "activity",
                        json!({"source":"codex-daemon","kind":"item-completed","summary":item["type"].as_str().unwrap_or("unknown")}),
                    )?;
                }
                if record["method"] == "turn/completed"
                    && params["turn"]["id"].as_str() == turn_id.as_deref()
                {
                    let status = params["turn"]["status"]
                        .as_str()
                        .context("terminal turn has no status")?;
                    if !matches!(status, "completed" | "failed" | "interrupted") {
                        bail!("unrecognized daemon turn outcome");
                    }
                    if report.is_empty() {
                        if let Some(items) = params["turn"]["items"].as_array() {
                            report = items
                                .iter()
                                .rev()
                                .find(|item| {
                                    item["type"] == "agentMessage" && item["phase"] != "commentary"
                                })
                                .and_then(|item| item["text"].as_str())
                                .unwrap_or("")
                                .into();
                        }
                    }
                    fs::write(&paths.report, report)?;
                    paths.modify_meta(|meta| {
                        meta.codex_daemon.as_mut().unwrap().turn_status = Some(status.into());
                    })?;
                    crate::control::close_codex_input(paths)?;
                    return Ok(status.into());
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                bail!("daemon connection closed before terminal notification")
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        if !confirmed && started.elapsed() >= Duration::from_secs(30) {
            bail!("daemon turn/start deadline elapsed");
        }
        if !first_output
            && meta.first_output_timeout_secs > 0
            && started.elapsed() >= Duration::from_secs(meta.first_output_timeout_secs)
        {
            if let Some(turn) = &turn_id {
                let _ = connection.send(
                    json!("deadline-interrupt"),
                    "turn/interrupt",
                    json!({"threadId":thread_id,"turnId":turn}),
                );
            }
            bail!("daemon output-notification deadline elapsed; interruption is unconfirmed");
        }
        if let Some(turn) = &turn_id {
            for command in paths.read_meta()?.cancel_commands {
                if command.outcome == "in-flight" && sent.insert(command.command_id.clone()) {
                    connection.send(
                        json!(format!("cancel:{}", command.command_id)),
                        "turn/interrupt",
                        json!({"threadId":thread_id,"turnId":turn}),
                    )?;
                }
            }
            for (id, text) in crate::control::pending_codex_steers(paths)? {
                if sent.insert(format!("steer:{id}")) {
                    crate::control::complete_codex_steer(paths, &id, "rejected", "shared daemon steering requires a separate receipt contract; use a follow-up".into())?;
                    let _ = text;
                }
            }
        }
    }
}

fn output_bearing(record: &Value) -> bool {
    let method = record["method"].as_str().unwrap_or("");
    (method.starts_with("item/")
        && (method.ends_with("/delta") || method.ends_with("/outputDelta"))
        && record["params"]["delta"]
            .as_str()
            .is_some_and(|text| !text.is_empty()))
        || (method == "item/completed"
            && ["text", "aggregatedOutput"].iter().any(|field| {
                record["params"]["item"][field]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
            }))
}

fn finish(
    paths: &RunPaths,
    kind: &str,
    status: Option<&str>,
    reason: Option<String>,
) -> Result<()> {
    crate::control::close_codex_input(paths)?;
    if status == Some("interrupted") {
        paths.modify_meta(|meta| {
            for command in &mut meta.cancel_commands {
                if command.outcome == "in-flight" {
                    command.outcome = "confirmed".into();
                }
            }
        })?;
    }
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: if status == Some("completed") { 0 } else { 1 },
            end_timestamp: Utc::now(),
            reason: reason.or_else(|| {
                status
                    .filter(|status| *status != "completed")
                    .map(|status| {
                        format!(
                            "Codex daemon turn {status}; tools may outlive logical cancellation"
                        )
                    })
            }),
        },
        kind,
    )?;
    Ok(())
}

pub(crate) fn cancel(
    paths: &RunPaths,
    command_id: &str,
    reason: Option<&str>,
) -> Result<CancelOutcome> {
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    paths.with_cancel_lock(|| {
        let meta = paths.read_meta()?;
        let mut outcome = "accepted";
        if let Some(existing) = meta
            .cancel_commands
            .iter()
            .find(|command| command.command_id == command_id)
        {
            outcome = if existing.outcome == "in-flight" {
                "accepted"
            } else {
                &existing.outcome
            };
        } else if paths.read_exit()?.is_some() {
            outcome = "rejected";
        } else {
            paths.modify_meta(|meta| {
                meta.cancel_commands.push(crate::store::CancelCommand {
                    command_id: command_id.into(),
                    outcome: "in-flight".into(),
                    reason: reason.map(str::to_owned),
                });
            })?;
            crate::events::append(
                paths,
                "cancel-requested",
                json!({"command_id":command_id,"reason":reason,"cancellation":"logical"}),
            )?;
        }
        Ok(CancelOutcome {
            handle: paths.handle.clone(),
            command_id: command_id.into(),
            outcome: outcome.into(),
            reason: Some("logical turn interruption; tool processes may continue".into()),
        })
    })
}

pub(crate) fn archive_collected(paths: &RunPaths) -> Result<()> {
    let claimed = paths.with_cancel_lock(|| {
        let meta = paths.read_meta()?;
        let Some(daemon) = &meta.codex_daemon else {
            return Ok(None);
        };
        if daemon.archive_outcome.is_some() {
            return Ok(None);
        }
        let Some(id) = meta.session_id else {
            return Ok(None);
        };
        paths.modify_meta(|meta| {
            meta.codex_daemon.as_mut().unwrap().archive_outcome = Some("in-flight".into());
        })?;
        Ok(Some(id))
    })?;
    let Some(id) = claimed else {
        return Ok(());
    };
    let result = (|| {
        let mut connection = Connection::open(paths)?;
        connection.initialize()?;
        connection.send(json!(2), "thread/archive", json!({"threadId":id}))?;
        connection.reply(2)?;
        Ok::<_, anyhow::Error>(())
    })();
    let outcome = if result.is_ok() {
        "archived"
    } else {
        "unconfirmed"
    };
    paths.modify_meta(|meta| {
        meta.codex_daemon.as_mut().unwrap().archive_outcome = Some(outcome.into());
    })?;
    crate::events::append(
        paths,
        "daemon-archive",
        json!({"thread_id":id,"outcome":outcome}),
    )?;
    Ok(())
}
