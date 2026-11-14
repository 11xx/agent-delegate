use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::events::{capture_caller, emit_best_effort, Caller};
use crate::status::{locate_session_file_bounded, SessionFileObservation};
use crate::{RunMeta, RunPaths};

const POLL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct ControlOutcome {
    pub handle: String,
    pub command_id: String,
    pub outcome: String,
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_handle: Option<String>,
    /// The resumed child's completion-notification outcome, as its dispatch
    /// reported it: armed, why none is armed, or why arming failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notification: Option<String>,
    /// The exact command that arms the resumed child's watch after a failed
    /// arm.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rearm: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub command_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlCommand {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attachments: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keeper: Option<FollowUpKeeper>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    author: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    notification: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rearm: Option<String>,
    #[serde(default)]
    sent_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    command_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    supersedes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    superseded_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FollowUpKeeper {
    pid: u32,
    boot_id: String,
    start_time_ticks: u64,
}

impl FollowUpKeeper {
    fn boot_id() -> Result<String> {
        let id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .context("read follow-up keeper boot identity")?;
        anyhow::ensure!(
            !id.trim().is_empty(),
            "follow-up keeper boot identity is empty"
        );
        Ok(id.trim().to_owned())
    }

    fn process(pid: u32) -> Result<Option<(u64, bool)>> {
        let stat = match fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(stat) => stat,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("read follow-up keeper process identity"),
        };
        let (_, fields) = stat
            .rsplit_once(')')
            .context("malformed keeper process identity")?;
        let fields: Vec<_> = fields.split_whitespace().collect();
        let start = fields
            .get(19)
            .context("keeper has no process start time")?
            .parse()?;
        let live = !matches!(fields.first(), Some(&"Z" | &"X" | &"x"));
        Ok(Some((start, live)))
    }

    fn capture(pid: u32) -> Result<Self> {
        let boot_id = Self::boot_id()?;
        let (start_time_ticks, _) =
            Self::process(pid)?.context("follow-up keeper exited at startup")?;
        Ok(Self {
            pid,
            boot_id,
            start_time_ticks,
        })
    }

    fn is_live(&self) -> Result<bool> {
        Ok(Self::boot_id()? == self.boot_id
            && Self::process(self.pid)?
                .is_some_and(|(start, live)| live && start == self.start_time_ticks))
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Controls {
    #[serde(default)]
    steer: Vec<ControlCommand>,
    #[serde(default)]
    follow_up: Vec<ControlCommand>,
    #[serde(default)]
    input_closed: bool,
    #[serde(default)]
    codex_live_turn: Option<crate::codex::LiveTurn>,
}

fn control_path(paths: &RunPaths) -> PathBuf {
    paths.dir.join("controls.json")
}

fn tail_text(path: &Path, limit: u64) -> Result<String> {
    let mut file = crate::state_file::open(path)?;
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
    match crate::state_file::read(&control_path(paths)) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("parse run controls"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Controls::default()),
        Err(error) => Err(error).context("read run controls"),
    }
}

/// Retained automatic follow-up outcomes, in submission order.
pub fn follow_up_outcomes(paths: &RunPaths) -> Result<Vec<ControlOutcome>> {
    outcomes(paths, None)
}

/// Retained automatic follow-up outcomes as recorded, without rejecting a
/// pending launch whose keeper ended. Status observes; a mutating caller
/// reconciles.
pub fn follow_up_outcomes_stored(paths: &RunPaths) -> Result<Vec<ControlOutcome>> {
    Ok(read_controls(paths)?
        .follow_up
        .iter()
        .map(|command| result(paths, command))
        .collect())
}

/// [`follow_up_outcomes`], waiting for the run's locks no later than
/// `deadline`. A launch whose keeper ended is rejected only once its event is
/// appended by then; a rejection that is not stays accepted for a later
/// reader, and the call reports why.
pub fn follow_up_outcomes_until(
    paths: &RunPaths,
    deadline: Instant,
) -> Result<Vec<ControlOutcome>> {
    outcomes(paths, Some(deadline))
}

fn outcomes(paths: &RunPaths, deadline: Option<Instant>) -> Result<Vec<ControlOutcome>> {
    let mut controls = read_controls(paths)?;
    if controls.follow_up.iter().any(follow_up_pending) {
        let reconcile = || {
            let mut controls = read_controls(paths)?;
            reconcile_follow_ups(paths, &mut controls, deadline)?;
            Ok(controls)
        };
        controls = match deadline {
            None => paths.with_cancel_lock(reconcile)?,
            Some(deadline) => paths.with_cancel_lock_bounded(
                deadline.saturating_duration_since(Instant::now()),
                reconcile,
            )?,
        };
    }
    Ok(controls
        .follow_up
        .iter()
        .map(|command| result(paths, command))
        .collect())
}

fn follow_up_pending(command: &ControlCommand) -> bool {
    matches!(command.outcome.as_str(), "accepted" | "dispatching")
}

fn read_keepers(paths: &RunPaths) -> Result<BTreeMap<String, FollowUpKeeper>> {
    match fs::read(paths.dir.join("follow-up-keepers.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("parse follow-up keeper identities"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(error) => Err(error).context("read follow-up keeper identities"),
    }
}

/// Reject every pending launch whose keeper has ended. Without a deadline the
/// rejections are recorded, then their events appended best effort. With one,
/// each rejection is recorded only after its event is appended in time, and
/// the first that is not leaves it and every later one pending.
fn reconcile_follow_ups(
    paths: &RunPaths,
    controls: &mut Controls,
    deadline: Option<Instant>,
) -> Result<()> {
    let keepers = read_keepers(paths)?;
    let mut rejected = Vec::new();
    for (index, command) in controls.follow_up.iter().enumerate() {
        if !follow_up_pending(command) {
            continue;
        }
        let live = match &command.keeper {
            Some(keeper) => keeper.is_live()?,
            None => {
                let mut known = false;
                let mut live = false;
                for id in std::iter::once(&command.command_id).chain(&command.command_ids) {
                    if let Some(keeper) = keepers.get(id) {
                        known = true;
                        live |= keeper.is_live()?;
                    }
                }
                // A bounded reader leaves repairing the event log to its own
                // bounded read, so the exit record is read as stored. A known
                // keeper settles the command without the exit record.
                if !known {
                    let exit = match deadline {
                        None => paths.read_exit()?,
                        Some(_) => paths.read_exit_stored()?,
                    };
                    if exit.is_none() {
                        continue;
                    }
                }
                live
            }
        };
        if !live {
            let detail = if command.outcome == "dispatching" {
                "follow-up keeper ended before recording the launch outcome; delivery unverified, inspect retained results before retrying"
            } else {
                "follow-up keeper unavailable before dispatch"
            };
            let mut command = command.clone();
            command.outcome = "rejected".into();
            command.detail = Some(detail.into());
            rejected.push((index, command));
        }
    }
    let Some(deadline) = deadline else {
        if !rejected.is_empty() {
            for (index, command) in &rejected {
                controls.follow_up[*index] = command.clone();
            }
            write_controls(paths, controls)?;
            for (_, command) in rejected {
                event(paths, "follow-up", &command);
            }
        }
        return Ok(());
    };
    let mut recorded = false;
    let mut unappended = None;
    for (index, command) in rejected {
        let (kind, data) = event_data("follow-up", &command);
        if let Err(error) = crate::events::emit_until(paths, kind, data, deadline) {
            unappended = Some(error);
            break;
        }
        controls.follow_up[index] = command;
        recorded = true;
    }
    if recorded {
        write_controls(paths, controls)?;
    }
    match unappended {
        Some(error) => Err(error.context("reject a follow-up whose keeper ended")),
        None => Ok(()),
    }
}

/// Wait for queued launch attempts while the caller still authorizes observation.
pub fn wait_for_follow_up_outcomes(
    paths: &RunPaths,
    mut authorized: impl FnMut() -> Result<bool>,
) -> Result<Option<Vec<ControlOutcome>>> {
    loop {
        if !authorized()? {
            return Ok(None);
        }
        let outcomes = follow_up_outcomes(paths)?;
        if !outcomes.iter().any(|command| command.outcome == "accepted") {
            return Ok(Some(outcomes));
        }
        thread::sleep(POLL);
    }
}

pub fn render_follow_up_outcomes(outcomes: &[ControlOutcome]) -> String {
    outcomes
        .iter()
        .map(|command| {
            format!(
                "follow-up {} {}: {}{}\n",
                command.command_id,
                command.outcome,
                command.detail.as_deref().unwrap_or("no detail recorded"),
                command
                    .new_handle
                    .as_ref()
                    .map(|handle| format!("; child={handle}"))
                    .unwrap_or_default()
            ) + &notification_lines(command, |text, _| text.to_owned())
        })
        .collect()
}

/// The resumed child's notification outcome and rearm command, one line each,
/// beside the follow-up outcome that launched it.
fn notification_lines(command: &ControlOutcome, excerpt: impl Fn(&str, usize) -> String) -> String {
    let mut lines = String::new();
    if let Some(notification) = &command.notification {
        lines.push_str(&format!("  watch: {}\n", excerpt(notification, 512)));
    }
    if let Some(rearm) = &command.rearm {
        lines.push_str(&format!("  rearm: {}\n", excerpt(rearm, 256)));
    }
    lines
}

const FOLLOW_UP_NOTICE_LIMIT: usize = 2000;

fn notice_excerpt(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let marker = "… [elided]";
    let mut end = limit - marker.len();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{marker}", &text[..end])
}

/// A bounded automatic notice; full outcomes remain available through collection.
pub fn render_follow_up_notice(paths: &RunPaths, outcomes: &[ControlOutcome]) -> String {
    if outcomes.is_empty() {
        return String::new();
    }
    let reference = format!(
        "Full follow-up outcomes: agent-delegate wait {} --json (retained in controls.json)\n",
        paths.handle
    );
    let mut notice = String::new();
    for (index, command) in outcomes.iter().enumerate() {
        let line = format!(
            "follow-up {} {}: {}{}\n",
            notice_excerpt(&command.command_id, 128),
            notice_excerpt(&command.outcome, 40),
            notice_excerpt(
                command.detail.as_deref().unwrap_or("no detail recorded"),
                512
            ),
            command
                .new_handle
                .as_ref()
                .map(|handle| format!("; child={}", notice_excerpt(handle, 128)))
                .unwrap_or_default()
        ) + &notification_lines(command, notice_excerpt);
        let remaining = format!("… [{} follow-up outcomes elided]\n", outcomes.len() - index);
        if notice.len() + line.len() + reference.len() + remaining.len() > FOLLOW_UP_NOTICE_LIMIT {
            notice.push_str(&remaining);
            break;
        }
        notice.push_str(&line);
    }
    notice.push_str(&reference);
    notice
}

fn write_controls(paths: &RunPaths, controls: &Controls) -> Result<()> {
    if controls
        .follow_up
        .iter()
        .any(|command| command.keeper.is_some())
    {
        let mut keepers = read_keepers(paths)?;
        for command in &controls.follow_up {
            if let Some(keeper) = &command.keeper {
                keepers.insert(command.command_id.clone(), keeper.clone());
            }
        }
        crate::store::write_json_atomic(&paths.dir.join("follow-up-keepers.json"), &keepers)?;
    }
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
        notification: command.notification.clone(),
        rearm: command.rearm.clone(),
        command_ids: command.command_ids.clone(),
        superseded_by: command.superseded_by.clone(),
    }
}

fn event(paths: &RunPaths, kind: &str, command: &ControlCommand) {
    let (kind, data) = event_data(kind, command);
    emit_best_effort(paths, kind, data);
}

fn event_data<'a>(kind: &'a str, command: &ControlCommand) -> (&'a str, serde_json::Value) {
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
    if let Some(notification) = &command.notification {
        data["notification"] = json!(notification);
    }
    if let Some(rearm) = &command.rearm {
        data["rearm"] = json!(rearm);
    }
    if !command.command_ids.is_empty() {
        data["command_ids"] = json!(command.command_ids);
    }
    if let Some(id) = &command.supersedes {
        data["supersedes"] = json!(id);
    }
    if let Some(id) = &command.superseded_by {
        data["superseded_by"] = json!(id);
    }
    (kind, data)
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

/// Configured input transport and its current reachability.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SteeringStatus {
    pub enabled: bool,
    pub available: bool,
    pub reason: Option<String>,
}

impl SteeringStatus {
    pub fn render(&self) -> String {
        let configured = if self.enabled { "enabled" } else { "disabled" };
        match &self.reason {
            Some(reason) => format!("{configured}; unavailable: {reason}"),
            None => format!("{configured}; available"),
        }
    }
}

pub fn steering_status(paths: &RunPaths, meta: &RunMeta) -> SteeringStatus {
    let reason = read_controls(paths)
        .and_then(|controls| steer_reason(paths, meta, &controls))
        .unwrap_or_else(|_| {
            Some("steering state is unreadable; live input cannot be verified".into())
        });
    SteeringStatus {
        enabled: steer_support(meta).is_some(),
        available: reason.is_none(),
        reason,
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
    Ok(if paths.read_exit_stored()?.is_some() {
        Some("run is terminal; use resume".to_owned())
    } else if controls.input_closed {
        Some("backend input closed; use resume".to_owned())
    } else if !meta.supervisor_pid.is_some_and(crate::is_process_alive) {
        Some("run supervisor is unavailable; live input cannot be verified".to_owned())
    } else if steer_support(meta).is_none() {
        Some(format!(
            "live steering is unsupported for {} or disabled for this run; use follow-up to queue a brief",
            meta.backend
        ))
    } else if crate::codex::is_app_server(meta) && controls.codex_live_turn.is_none() {
        Some("no live Codex turn; use resume".to_owned())
    } else {
        None
    })
}

pub fn request_steer(paths: &RunPaths, command_id: &str, text: &str) -> Result<ControlOutcome> {
    crate::hosted::refuse_unwatched(paths, "steer")?;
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
            attachments: Vec::new(),
            keeper: None,
            author: None,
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
            notification: None,
            rearm: None,
            sent_at: None,
            command_ids: Vec::new(),
            supersedes: None,
            superseded_by: None,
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

/// Whether the backend's recording shows the steering turn. A recording that
/// cannot be located within the probe bound shows nothing yet, so the command
/// stays accepted rather than applied.
fn consumed_user_turn(
    observation: SessionFileObservation,
    text: &str,
    sent_at: chrono::DateTime<chrono::Utc>,
) -> bool {
    let SessionFileObservation::Found { path, .. } = observation else {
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
) -> Result<()> {
    let mut prompt_rejected = false;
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
                        if command.sent_at.is_some_and(|sent_at| {
                            consumed_user_turn(locate_session_file_bounded(&meta), text, sent_at)
                        }) {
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
                    if backend == "pi"
                        && record["type"] == "response"
                        && record["command"] == "prompt"
                    {
                        if record["success"] == false {
                            prompt_rejected = true;
                            return true;
                        }
                        if record["success"] == true && record["data"]["disposition"] == "handled" {
                            return true;
                        }
                    }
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
                if command.sent_at.is_some_and(|sent_at| {
                    consumed_user_turn(
                        crate::status::locate_session_file_for_drain(&meta),
                        text,
                        sent_at,
                    )
                }) {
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
    paths.with_cancel_lock(|| {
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
    })?;
    if prompt_rejected {
        bail!("Pi rejected the initial prompt");
    }
    Ok(())
}

/// Withdraw the queued follow-up `command_id` of the run at `paths` before
/// it starts: an `accepted` command becomes `withdrawn`, with `detail`, and
/// its keeper starts nothing for it. A command already dispatching or
/// applied is left as it is. Answers the command's outcome afterwards, or
/// `None` for a command the run does not have.
pub fn withdraw_follow_up(
    paths: &RunPaths,
    command_id: &str,
    detail: &str,
) -> Result<Option<ControlOutcome>> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        let Some(index) = controls
            .follow_up
            .iter()
            .position(|entry| entry.command_id == command_id)
        else {
            return Ok(None);
        };
        if controls.follow_up[index].outcome == "accepted" {
            let command = &mut controls.follow_up[index];
            command.outcome = "withdrawn".into();
            command.detail = Some(detail.to_owned());
            let command = command.clone();
            write_controls(paths, &controls)?;
            event(paths, "follow-up", &command);
        }
        Ok(Some(result(paths, &controls.follow_up[index])))
    })
}

pub fn request_follow_up(
    paths: &RunPaths,
    command_id: &str,
    brief: &str,
) -> Result<ControlOutcome> {
    request_follow_up_superseding(paths, command_id, brief, None)
}

pub fn request_follow_up_superseding(
    paths: &RunPaths,
    command_id: &str,
    brief: &str,
    supersedes: Option<&str>,
) -> Result<ControlOutcome> {
    request_follow_up_with_author(paths, command_id, brief, supersedes, None)
}

pub fn request_follow_up_with_author(
    paths: &RunPaths,
    command_id: &str,
    brief: &str,
    supersedes: Option<&str>,
    author: Option<&str>,
) -> Result<ControlOutcome> {
    request_follow_up_with_images(paths, command_id, brief, supersedes, author, &[])
}

pub fn request_follow_up_with_images(
    paths: &RunPaths,
    command_id: &str,
    brief: &str,
    supersedes: Option<&str>,
    author: Option<&str>,
    images: &[PathBuf],
) -> Result<ControlOutcome> {
    crate::hosted::refuse_unwatched(paths, "follow-up")?;
    if let Some(command) = read_controls(paths)?
        .follow_up
        .iter()
        .find(|entry| entry.command_id == command_id)
    {
        return Ok(result(paths, command));
    }
    let meta = paths.read_meta()?;
    let attachments = crate::invocation::resolve_codex_images(
        meta.backend.parse().map_err(anyhow::Error::msg)?,
        false,
        images,
    )?;
    if let Some(author) = author {
        paths.read_meta()?.route.resolve_review_author(author)?;
    }
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    let hash = digest(brief)?;
    let (requester, _) = capture_caller(None, None);
    let selected = paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        reconcile_follow_ups(paths, &mut controls, None)?;
        if controls
            .follow_up
            .iter()
            .any(|entry| entry.command_id == command_id)
        {
            return Ok(Vec::new());
        }
        if controls.follow_up.iter().any(|entry| entry.outcome == "accepted"
            && Some(entry.command_id.as_str()) != supersedes && entry.author.as_deref() != author) {
            bail!("refused: queued follow-ups must name the same --author; use --supersedes to replace the pending command");
        }
        let terminal = paths.read_exit()?.is_some();
        let predecessor = supersedes.and_then(|id| {
            controls
                .follow_up
                .iter()
                .position(|entry| entry.command_id == id && entry.outcome == "accepted")
        });
        let rejection = (supersedes.is_some() && predecessor.is_none())
            .then(|| "--supersedes must name a queued command under this parent".to_owned());
        let index = controls.follow_up.len();
        let brief_path = paths.dir.join(format!("control-follow-up-{index}.md"));
        fs::write(&brief_path, brief)?;
        let displaced = predecessor.map(|index| {
            let old = &mut controls.follow_up[index];
            old.outcome = "superseded".into();
            old.detail = Some(format!("explicitly superseded by command {command_id}"));
            old.superseded_by = Some(command_id.into());
            old.clone()
        });
        let mut command = ControlCommand {
            attachments,
            keeper: None,
            author: author.map(str::to_owned),
            command_id: command_id.into(),
            requester,
            digest: hash,
            outcome: if rejection.is_some() {
                "rejected"
            } else {
                "accepted"
            }
            .into(),
            detail: rejection
                .clone()
                .or_else(|| Some("queued for resume after run ends".into())),
            text: None,
            brief_path: Some(brief_path),
            new_handle: None,
            notification: None,
            rearm: None,
            sent_at: None,
            command_ids: Vec::new(),
            supersedes: supersedes.map(str::to_owned),
            superseded_by: None,
        };
        if !terminal && rejection.is_none() {
            let started = (|| -> Result<FollowUpKeeper> {
                // Its own user unit lets the keeper outlive the requesting caller.
                let mut child = crate::process::spawn_helper(
                    paths,
                    "follow-up keeper",
                    &format!("agent-delegate-follow-up-{}-{index}", paths.handle),
                    &crate::own_image(),
                    |command| {
                        command
                            .arg("__follow_up_keeper")
                            .arg("--run-dir")
                            .arg(&paths.dir)
                            .stdin(Stdio::null())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null());
                        Ok(())
                    },
                )
                .context("start follow-up keeper")?;
                let keeper = FollowUpKeeper::capture(child.id());
                thread::spawn(move || { let _ = child.wait(); });
                keeper
            })();
            match started {
                Ok(keeper) => command.keeper = Some(keeper),
                Err(error) => {
                    command.outcome = "rejected".into();
                    command.detail = Some(format!("start follow-up keeper: {error:#}"));
                }
            }
        }
        controls.follow_up.push(command.clone());
        write_controls(paths, &controls)?;
        if let Some(old) = displaced {
            event(paths, "follow-up", &old);
        }
        event(paths, "follow-up", &command);
        let selected = if terminal && rejection.is_none() {
            claim_follow_ups(paths, &mut controls)?
        } else {
            Vec::new()
        };
        Ok(selected)
    })?;
    if !selected.is_empty() {
        dispatch_follow_ups(paths, &selected)?;
    }
    let controls = read_controls(paths)?;
    let command = controls
        .follow_up
        .iter()
        .find(|entry| entry.command_id == command_id)
        .context("follow-up command disappeared")?;
    Ok(result(paths, command))
}

fn claim_follow_ups(paths: &RunPaths, controls: &mut Controls) -> Result<Vec<String>> {
    let ids: Vec<_> = controls
        .follow_up
        .iter()
        .filter(|command| command.outcome == "accepted")
        .map(|command| command.command_id.clone())
        .collect();
    if ids.is_empty() {
        return Ok(ids);
    }
    let keeper = FollowUpKeeper::capture(std::process::id())?;
    let mut claimed = Vec::new();
    for command in controls
        .follow_up
        .iter_mut()
        .filter(|command| command.outcome == "accepted")
    {
        command.outcome = "dispatching".into();
        command.keeper = Some(keeper.clone());
        command.detail = Some("dispatching queued briefs in order".into());
        command.command_ids = ids.clone();
        claimed.push(command.clone());
    }
    write_controls(paths, controls)?;
    for command in claimed {
        event(paths, "follow-up", &command);
    }
    Ok(ids)
}

fn update_follow_ups(
    paths: &RunPaths,
    ids: &[String],
    expected: &str,
    outcome: &str,
    detail: &str,
    launch: Option<&ResumeLaunch>,
) -> Result<()> {
    paths.with_cancel_lock(|| {
        let mut controls = read_controls(paths)?;
        let mut changed = Vec::new();
        for id in ids {
            let command = controls
                .follow_up
                .iter_mut()
                .find(|entry| &entry.command_id == id)
                .context("follow-up command disappeared")?;
            if command.outcome == expected {
                command.outcome = outcome.into();
                command.detail = Some(detail.into());
                command.new_handle = launch.map(|launch| launch.handle.clone());
                command.notification = launch.and_then(|launch| launch.notification.clone());
                command.rearm = launch.and_then(|launch| launch.rearm.clone());
                changed.push(command.clone());
            }
        }
        write_controls(paths, &controls)?;
        for command in changed {
            event(paths, "follow-up", &command);
        }
        Ok(())
    })
}

/// What a follow-up's `resume` dispatch reported: the child's handle and the
/// outcome of arming its completion watch, read from the dispatch's `handle:`,
/// `watch:` and `rearm:` fields.
struct ResumeLaunch {
    handle: String,
    notification: Option<String>,
    rearm: Option<String>,
}

impl ResumeLaunch {
    /// Dispatch output escapes control characters in every value, so each
    /// field is one line and appears at most once; a repeated field means
    /// the output is not a dispatch's, and nothing in it is trusted.
    fn parse(stdout: &str) -> Result<Self> {
        let field = |key: &str| -> Result<Option<String>> {
            let mut values = stdout.lines().filter_map(|line| line.strip_prefix(key));
            let value = values.next().map(|value| value.trim().to_owned());
            if values.next().is_some() {
                bail!("resume output repeats its {key} field");
            }
            Ok(value)
        };
        Ok(Self {
            handle: field("handle:")?.context("resume returned no handle")?,
            notification: field("watch:")?,
            rearm: field("rearm:")?,
        })
    }
}

fn dispatch_follow_ups(paths: &RunPaths, ids: &[String]) -> Result<()> {
    let launched = (|| -> Result<ResumeLaunch> {
        while paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(crate::host_cleanup_pending)
        {
            thread::sleep(Duration::from_millis(100));
        }
        let controls = read_controls(paths)?;
        let mut brief = String::new();
        let mut first_index = None;
        for id in ids {
            let (index, command) = controls
                .follow_up
                .iter()
                .enumerate()
                .find(|(_, entry)| &entry.command_id == id)
                .context("follow-up command disappeared")?;
            first_index.get_or_insert(index);
            let path = command
                .brief_path
                .as_ref()
                .context("follow-up has no retained brief")?;
            brief.push_str(&format!(
                "## Follow-up command {}\n\n",
                serde_json::to_string(id)?
            ));
            brief.push_str(&fs::read_to_string(path).context("read retained follow-up brief")?);
            brief.push_str("\n\n");
        }
        let brief_path = paths.dir.join(format!(
            "control-follow-up-batch-{}.md",
            first_index.context("follow-up batch is empty")?
        ));
        fs::write(&brief_path, brief).context("retain follow-up batch brief")?;
        let mut command = Command::new(crate::own_image());
        command.arg0("agent-delegate").arg("resume");
        if let Some(author) = controls
            .follow_up
            .iter()
            .find(|entry| ids.contains(&entry.command_id))
            .and_then(|entry| entry.author.as_deref())
        {
            command.args(["--author", author]);
        }
        for entry in controls
            .follow_up
            .iter()
            .filter(|entry| ids.contains(&entry.command_id))
        {
            for image in &entry.attachments {
                command.arg("--attach").arg(image);
            }
        }
        let output = command
            .arg(&paths.handle)
            .arg("--brief")
            .arg(brief_path)
            .stdin(Stdio::null())
            .output()
            .context("launch follow-up resume")?;
        if !output.status.success() {
            bail!(
                "resume failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        ResumeLaunch::parse(&String::from_utf8_lossy(&output.stdout))
    })();
    match launched {
        Ok(launch) => update_follow_ups(
            paths,
            ids,
            "dispatching",
            "applied",
            "brief delivered to resumed child",
            Some(&launch),
        ),
        Err(error) => update_follow_ups(
            paths,
            ids,
            "dispatching",
            "rejected",
            &format!("{error:#}"),
            None,
        ),
    }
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
        claim_follow_ups(&paths, &mut controls)
    })?;
    if !selected.is_empty() {
        dispatch_follow_ups(&paths, &selected)?;
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod keeper_tests {
    use super::*;

    #[test]
    fn keeper_liveness_requires_the_recorded_boot_and_start_time() {
        let keeper = FollowUpKeeper::capture(std::process::id()).unwrap();
        assert!(keeper.is_live().unwrap());
        let mut reused_pid = keeper.clone();
        reused_pid.start_time_ticks += 1;
        assert!(!reused_pid.is_live().unwrap());
        let mut previous_boot = keeper;
        previous_boot.boot_id.push_str("-previous");
        assert!(!previous_boot.is_live().unwrap());
    }

    #[test]
    fn an_unreaped_exited_keeper_is_dead() {
        let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
        let keeper = FollowUpKeeper::capture(child.id()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while keeper.is_live().unwrap() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        let live = keeper.is_live().unwrap();
        child.wait().unwrap();
        assert!(!live, "a zombie keeper kept its command pending");
    }
}
