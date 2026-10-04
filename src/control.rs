use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::events::{capture_caller, emit_best_effort, Caller};
use crate::status::{locate_session_file, SessionFileObservation};
use crate::{RunMeta, RunPaths};

const POLL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Serialize)]
pub struct ControlOutcome {
    pub handle: String,
    pub command_id: String,
    pub outcome: String,
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_handle: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlCommand {
    command_id: String,
    requester: Option<Caller>,
    digest: String,
    outcome: String,
    detail: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    brief_path: Option<PathBuf>,
    #[serde(default)]
    new_handle: Option<String>,
    #[serde(default)]
    sent_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Default, Serialize, Deserialize)]
struct Controls {
    #[serde(default)]
    steer: Vec<ControlCommand>,
    #[serde(default)]
    follow_up: Vec<ControlCommand>,
    #[serde(default)]
    queued_follow_up: Option<String>,
    #[serde(default)]
    input_closed: bool,
    #[serde(default)]
    codex_live_turn: Option<crate::codex::LiveTurn>,
}

fn control_path(paths: &RunPaths) -> PathBuf {
    paths.dir.join("controls.json")
}

fn tail_text(path: &Path, limit: u64) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let length = file.metadata()?.len();
    let offset = length.saturating_sub(limit);
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    if offset > 0 {
        if let Some(position) = bytes.iter().position(|byte| *byte == b'\n') {
            bytes.drain(..=position);
        }
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn read_controls(paths: &RunPaths) -> Result<Controls> {
    match fs::read(control_path(paths)) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("parse run controls"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Controls::default()),
        Err(error) => Err(error).context("read run controls"),
    }
}

fn write_controls(paths: &RunPaths, controls: &Controls) -> Result<()> {
    let target = control_path(paths);
    let temporary = paths.dir.join(format!(
        ".controls-{}-{}.json",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, controls)?;
        file.sync_all()?;
        fs::rename(&temporary, &target)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn digest(text: &str) -> Result<String> {
    let mut child = Command::new("sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("start sha256sum")?;
    child
        .stdin
        .take()
        .context("open sha256sum stdin")?
        .write_all(text.as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        bail!("sha256sum failed");
    }
    let hash = String::from_utf8(output.stdout)?
        .split_whitespace()
        .next()
        .context("sha256sum returned no digest")?
        .to_owned();
    Ok(format!("sha256:{hash}"))
}

fn result(paths: &RunPaths, command: &ControlCommand) -> ControlOutcome {
    ControlOutcome {
        handle: paths.handle.clone(),
        command_id: command.command_id.clone(),
        outcome: if command.outcome == "in-flight" || command.outcome == "dispatching" {
            "accepted".into()
        } else {
            command.outcome.clone()
        },
        detail: command.detail.clone(),
        new_handle: command.new_handle.clone(),
    }
}

fn event(paths: &RunPaths, kind: &str, command: &ControlCommand) {
    let key = if kind == "steer" {
        "text_digest"
    } else {
        "brief_digest"
    };
    let mut data = json!({"command_id": command.command_id, "requester": command.requester, "outcome": command.outcome, "detail": command.detail});
    data[key] = json!(command.digest);
    if let Some(handle) = &command.new_handle {
        data["new_handle"] = json!(handle);
    }
    emit_best_effort(paths, kind, data);
}

pub fn steer_support(meta: &RunMeta) -> Option<&'static str> {
    if meta.lifecycle.is_some() {
        return None;
    }
    match meta.backend.as_str() {
        "claude"
            if meta
                .argv
                .windows(2)
                .any(|a| a == ["--input-format", "stream-json"]) =>
        {
            Some("claude")
        }
        "codex" if crate::codex::is_app_server(meta) => Some("codex"),
        "pi" if meta.argv.windows(2).any(|a| a == ["--mode", "rpc"]) => Some("pi"),
        _ => None,
    }
}

/// Why the current run cannot receive live input, or `None` when reachable.
/// This is a read-only observation; delivery rechecks under the run lock.
pub fn steer_unavailable(paths: &RunPaths) -> Result<Option<String>> {
    let meta = paths.read_meta()?;
    let controls = read_controls(paths)?;
    steer_reason(paths, &meta, &controls)
}

fn steer_reason(paths: &RunPaths, meta: &RunMeta, controls: &Controls) -> Result<Option<String>> {
    Ok(if paths.read_exit()?.is_some() {
        Some("run is terminal; use resume".to_owned())
    } else if controls.input_closed {
        Some("backend input closed; use resume".to_owned())
    } else if !meta.supervisor_pid.is_some_and(crate::is_process_alive) {
        Some("run supervisor is unavailable; live input cannot be verified".to_owned())
    } else if steer_support(meta).is_none() {
        Some(format!(
            "live steering is unsupported for {} or this run was not started --steerable",
            meta.backend
        ))
    } else if crate::codex::is_app_server(meta) && controls.codex_live_turn.is_none() {
        Some("no live Codex turn; use resume".to_owned())
    } else {
        None
    })
}

pub fn request_steer(paths: &RunPaths, command_id: &str, text: &str) -> Result<ControlOutcome> {
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    if text.is_empty() || text.len() > 65536 {
        bail!("steer text must contain 1 to 65536 bytes");
    }
    let hash = digest(text)?;
    let (requester, _) = capture_caller(None, None);
    let immediate = paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        if let Some(existing) = controls
            .steer
            .iter()
            .find(|entry| entry.command_id == command_id)
        {
            return Ok((existing.outcome != "in-flight").then(|| result(paths, existing)));
        }
        let meta = paths.read_meta()?;
        let reason = steer_reason(paths, &meta, &controls)?;
        let command = ControlCommand {
            command_id: command_id.into(),
            requester,
            digest: hash,
            outcome: if reason.is_some() {
                "rejected"
            } else {
                "in-flight"
            }
            .into(),
            detail: reason,
            text: Some(text.into()),
            brief_path: None,
            new_handle: None,
            sent_at: None,
        };
        controls.steer.push(command.clone());
        write_controls(paths, &controls)?;
        if command.outcome == "rejected" {
            event(paths, "steer", &command);
            return Ok(Some(result(paths, &command)));
        }
        Ok(None)
    })?;
    if let Some(outcome) = immediate {
        return Ok(outcome);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let controls = read_controls(paths)?;
        let command = controls
            .steer
            .iter()
            .find(|entry| entry.command_id == command_id)
            .context("steer command disappeared")?;
        if command.outcome != "in-flight" {
            return Ok(result(paths, command));
        }
        if Instant::now() >= deadline {
            bail!("steer delivery remains in flight; retry with the same command id");
        }
        thread::sleep(POLL);
    }
}

fn update_steer(
    paths: &RunPaths,
    command_id: &str,
    outcome: &str,
    detail: Option<String>,
    sent_at: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        let command = controls
            .steer
            .iter_mut()
            .find(|entry| entry.command_id == command_id)
            .context("steer command disappeared")?;
        if command.outcome == outcome {
            return Ok(());
        }
        command.outcome = outcome.into();
        command.detail = detail;
        if sent_at.is_some() {
            command.sent_at = sent_at;
        }
        let event_command = command.clone();
        write_controls(paths, &controls)?;
        event(paths, "steer", &event_command);
        Ok(())
    })
}

pub(crate) fn set_codex_live_turn(
    paths: &RunPaths,
    turn: Option<crate::codex::LiveTurn>,
) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        if controls.codex_live_turn != turn {
            controls.codex_live_turn = turn;
            write_controls(paths, &controls)?;
        }
        Ok(())
    })
}

pub(crate) fn pending_codex_steers(paths: &RunPaths) -> Result<Vec<(String, String)>> {
    Ok(read_controls(paths)?
        .steer
        .into_iter()
        .filter(|c| c.outcome == "in-flight")
        .filter_map(|c| c.text.map(|text| (c.command_id, text)))
        .collect())
}

pub(crate) fn complete_codex_steer(
    paths: &RunPaths,
    id: &str,
    outcome: &str,
    detail: String,
) -> Result<()> {
    if read_controls(paths)?
        .steer
        .iter()
        .any(|c| c.command_id == id && c.outcome == "applied")
    {
        return Ok(());
    }
    update_steer(
        paths,
        id,
        outcome,
        Some(detail),
        (outcome == "accepted").then(chrono::Utc::now),
    )
}

pub(crate) fn confirm_codex_steer(paths: &RunPaths, id: &str) -> Result<()> {
    if read_controls(paths)?
        .steer
        .iter()
        .any(|c| c.command_id == id && matches!(c.outcome.as_str(), "accepted" | "in-flight"))
    {
        update_steer(
            paths,
            id,
            "applied",
            Some("app-server recorded the steering user item".into()),
            None,
        )?;
    }
    Ok(())
}

/// Close admission while retaining in-flight requests for reply resolution.
pub(crate) fn seal_codex_input(paths: &RunPaths) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        controls.codex_live_turn = None;
        controls.input_closed = true;
        write_controls(paths, &controls)
    })
}

pub(crate) fn close_codex_input(paths: &RunPaths) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        controls.codex_live_turn = None;
        controls.input_closed = true;
        let mut rejected = Vec::new();
        for command in controls
            .steer
            .iter_mut()
            .filter(|c| c.outcome == "in-flight")
        {
            command.outcome = "rejected".into();
            command.detail = Some("app-server input closed before a steering receipt".into());
            rejected.push(command.clone());
        }
        write_controls(paths, &controls)?;
        for command in rejected {
            event(paths, "steer", &command);
        }
        Ok(())
    })
}

fn consumed_user_turn(meta: &RunMeta, text: &str, sent_at: chrono::DateTime<chrono::Utc>) -> bool {
    let SessionFileObservation::Found { path, .. } = locate_session_file(meta) else {
        return false;
    };
    let Ok(contents) = tail_text(&path, 1_048_576) else {
        return false;
    };
    contents.lines().rev().take(512).any(|line| {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            return false;
        };
        let message = record.get("message").unwrap_or(&record);
        let recorded_at = record
            .get("timestamp")
            .and_then(|v| v.as_str())
            .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok());
        message.get("role").and_then(|v| v.as_str()) == Some("user")
            && recorded_at.is_some_and(|time| time >= sent_at.fixed_offset())
            && message
                .get("content")
                .is_some_and(|v| v.to_string().contains(text))
    })
}

pub fn stream_prompt(backend: &str, text: &str) -> Result<String> {
    match backend {
        "claude" => Ok(format!(
            "{}\n",
            json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":text}]}})
        )),
        "pi" => Ok(format!("{}\n", json!({"type":"prompt","message":text}))),
        _ => bail!("unsupported streamed backend {backend}"),
    }
}

fn stream_steer(backend: &str, id: &str, text: &str) -> Result<String> {
    match backend {
        "claude" => stream_prompt(backend, text),
        "pi" => Ok(format!(
            "{}\n",
            json!({"id":id,"type":"steer","message":text})
        )),
        _ => bail!("unsupported streamed backend {backend}"),
    }
}

pub fn serve_steers(
    paths: RunPaths,
    backend: String,
    mut stdin: std::process::ChildStdin,
    stop: Arc<AtomicBool>,
) {
    while !stop.load(Ordering::Acquire) {
        if let Ok(controls) = read_controls(&paths) {
            for command in controls
                .steer
                .iter()
                .filter(|entry| entry.outcome == "in-flight")
            {
                let Some(text) = command.text.as_deref() else {
                    continue;
                };
                let sent_at = chrono::Utc::now();
                let outcome = stream_steer(&backend, &command.command_id, text).and_then(|line| {
                    stdin
                        .write_all(line.as_bytes())
                        .context("write backend input")
                });
                let _ = match outcome {
                    Ok(()) => update_steer(
                        &paths,
                        &command.command_id,
                        "accepted",
                        Some("handed to backend input; receipt unverified".into()),
                        Some(sent_at),
                    ),
                    Err(error) => update_steer(
                        &paths,
                        &command.command_id,
                        "rejected",
                        Some(format!("backend input failed: {error:#}")),
                        None,
                    ),
                };
            }
            if let Ok(meta) = paths.read_meta() {
                for command in controls
                    .steer
                    .iter()
                    .filter(|entry| entry.outcome == "accepted")
                {
                    if let Some(text) = command.text.as_deref() {
                        if command
                            .sent_at
                            .is_some_and(|sent_at| consumed_user_turn(&meta, text, sent_at))
                        {
                            let _ = update_steer(
                                &paths,
                                &command.command_id,
                                "applied",
                                Some("backend session recorded the user turn".into()),
                                None,
                            );
                        }
                    }
                }
            }
            let finished = tail_text(&paths.log, 65_536).ok().is_some_and(|log| {
                log.lines().rev().take(20).any(|line| {
                    let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
                        return false;
                    };
                    record.get("type").and_then(|v| v.as_str())
                        == Some(if backend == "pi" {
                            "agent_settled"
                        } else {
                            "result"
                        })
                })
            });
            if finished
                && !controls
                    .steer
                    .iter()
                    .any(|entry| entry.outcome == "in-flight")
            {
                break;
            }
        }
        thread::sleep(POLL);
    }
    for _ in 0..5 {
        let Ok(controls) = read_controls(&paths) else {
            break;
        };
        let Ok(meta) = paths.read_meta() else {
            break;
        };
        let mut pending = false;
        for command in controls
            .steer
            .iter()
            .filter(|entry| entry.outcome == "accepted")
        {
            if let Some(text) = command.text.as_deref() {
                if command
                    .sent_at
                    .is_some_and(|sent_at| consumed_user_turn(&meta, text, sent_at))
                {
                    let _ = update_steer(
                        &paths,
                        &command.command_id,
                        "applied",
                        Some("backend session recorded the user turn".into()),
                        None,
                    );
                } else {
                    pending = true;
                }
            }
        }
        if !pending {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = paths.with_cancel_lock(|| {
        let mut controls = read_controls(&paths)?;
        controls.input_closed = true;
        let mut rejected = Vec::new();
        for command in controls
            .steer
            .iter_mut()
            .filter(|entry| entry.outcome == "in-flight")
        {
            command.outcome = "rejected".into();
            command.detail = Some("backend input closed before delivery".into());
            rejected.push(command.clone());
        }
        write_controls(&paths, &controls)?;
        for command in rejected {
            event(&paths, "steer", &command);
        }
        Ok(())
    });
}

pub fn request_follow_up(
    paths: &RunPaths,
    command_id: &str,
    brief: &str,
) -> Result<ControlOutcome> {
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    let hash = digest(brief)?;
    let (requester, _) = capture_caller(None, None);
    let response = paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        if let Some(existing) = controls
            .follow_up
            .iter()
            .find(|entry| entry.command_id == command_id)
        {
            return Ok((result(paths, existing), false, false));
        }
        let terminal = paths.read_exit()?.is_some();
        let index = controls.follow_up.len();
        let brief_path = paths.dir.join(format!("control-follow-up-{index}.md"));
        fs::write(&brief_path, brief)?;
        let mut displaced = None;
        if let Some(old_id) = controls.queued_follow_up.take() {
            if let Some(old) = controls
                .follow_up
                .iter_mut()
                .find(|entry| entry.command_id == old_id)
            {
                old.outcome = "rejected".into();
                old.detail = Some(format!("replaced by command {command_id}"));
                displaced = Some(old.clone());
            }
        }
        let command = ControlCommand {
            command_id: command_id.into(),
            requester,
            digest: hash,
            outcome: if terminal { "dispatching" } else { "accepted" }.into(),
            detail: (!terminal).then(|| "queued until run ends".into()),
            text: None,
            brief_path: Some(brief_path),
            new_handle: None,
            sent_at: None,
        };
        controls.follow_up.push(command.clone());
        if !terminal {
            controls.queued_follow_up = Some(command_id.into());
        }
        write_controls(paths, &controls)?;
        if let Some(old) = displaced {
            event(paths, "follow-up", &old);
        }
        if !terminal {
            event(paths, "follow-up", &command);
        }
        Ok((result(paths, &command), !terminal, terminal))
    })?;
    if response.1 {
        let program = std::env::current_exe()?;
        let mut keeper = Command::new(program);
        keeper
            .arg("__follow_up_keeper")
            .arg("--run-dir")
            .arg(&paths.dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Err(error) = keeper.spawn() {
            reject_follow_up(
                paths,
                command_id,
                format!("start follow-up keeper: {error}"),
            )?;
        }
    }
    if response.2 {
        dispatch_follow_up(paths, command_id)?;
    }
    let controls = read_controls(paths)?;
    let command = controls
        .follow_up
        .iter()
        .find(|entry| entry.command_id == command_id)
        .context("follow-up command disappeared")?;
    Ok(result(paths, command))
}

fn reject_follow_up(paths: &RunPaths, command_id: &str, detail: String) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        let command = controls
            .follow_up
            .iter_mut()
            .find(|entry| entry.command_id == command_id)
            .context("follow-up command disappeared")?;
        command.outcome = "rejected".into();
        command.detail = Some(detail);
        let event_command = command.clone();
        if controls.queued_follow_up.as_deref() == Some(command_id) {
            controls.queued_follow_up = None;
        }
        write_controls(paths, &controls)?;
        event(paths, "follow-up", &event_command);
        Ok(())
    })
}

fn dispatch_follow_up(paths: &RunPaths, command_id: &str) -> Result<()> {
    while paths
        .read_meta()?
        .lifecycle
        .as_ref()
        .is_some_and(crate::host_cleanup_pending)
    {
        thread::sleep(Duration::from_millis(100));
    }
    let controls = read_controls(paths)?;
    let command = controls
        .follow_up
        .iter()
        .find(|entry| entry.command_id == command_id)
        .context("follow-up command disappeared")?;
    let brief_path = command
        .brief_path
        .as_ref()
        .context("follow-up has no retained brief")?;
    let program = std::env::current_exe()?;
    let output = Command::new(program)
        .arg("resume")
        .arg(&paths.handle)
        .arg("--brief")
        .arg(brief_path)
        .stdin(Stdio::null())
        .output()
        .context("launch follow-up resume")?;
    if !output.status.success() {
        return reject_follow_up(
            paths,
            command_id,
            format!(
                "resume failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        );
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let Some(handle) = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
    else {
        return reject_follow_up(paths, command_id, "resume returned no handle".into());
    };
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        let command = controls
            .follow_up
            .iter_mut()
            .find(|entry| entry.command_id == command_id)
            .context("follow-up command disappeared")?;
        command.outcome = "applied".into();
        command.detail = Some("resume launched".into());
        command.new_handle = Some(handle.into());
        let event_command = command.clone();
        write_controls(paths, &controls)?;
        event(paths, "follow-up", &event_command);
        Ok(())
    })
}

pub fn run_follow_up_keeper(run_dir: &Path) -> Result<()> {
    let handle = run_dir
        .file_name()
        .context("run directory has no handle")?
        .to_string_lossy()
        .into_owned();
    let paths = RunPaths::from_dir(handle, run_dir.to_path_buf());
    while paths.read_exit()?.is_none()
        || paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(crate::host_cleanup_pending)
    {
        let _ = crate::reconcile_lost_executor(&paths);
        let _ = crate::reconcile_orphaned_computer_use_run(&paths);
        thread::sleep(Duration::from_millis(100));
    }
    let selected = paths.with_cancel_lock(|| {
        let mut controls = read_controls(&paths)?;
        let Some(id) = controls.queued_follow_up.take() else {
            return Ok(None);
        };
        if let Some(command) = controls
            .follow_up
            .iter_mut()
            .find(|entry| entry.command_id == id)
        {
            if command.outcome != "accepted" {
                return Ok(None);
            }
            command.outcome = "dispatching".into();
        }
        write_controls(&paths, &controls)?;
        Ok(Some(id))
    })?;
    if let Some(id) = selected {
        dispatch_follow_up(&paths, &id)?;
    }
    Ok(())
}
