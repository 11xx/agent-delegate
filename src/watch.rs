use anyhow::{bail, Context, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::ffi::CString;
use std::fs;
use std::io::Read;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::delivery::{Adapter, Stage, StageRecord, Target};
use crate::process::spawn_completion_watcher;
use crate::store::{
    CompletionWatch, CompletionWatchState, ExitRecord, NotificationTarget, RunPaths,
    COMPLETION_WATCH_VERSION,
};
use agent_tapes_discovery::{Discovery, Harness};

#[cfg(target_os = "linux")]
const WATCH_RECONNECT_DELAY: Duration = Duration::from_millis(50);
/// How long `watch` waits for its detached child to confirm that the run
/// directory is subscribed. A watcher that never confirms is reported as a
/// failed arm rather than a silent success.
const WATCHER_READY_TIMEOUT: Duration = Duration::from_secs(5);
const WATCHER_POLL_INTERVAL: Duration = Duration::from_millis(10);
/// Bounds for the external Codex calls, so neither the foreground arm nor the
/// detached watcher can wait on a hung CLI forever.
const CODEX_CAPABILITY_TIMEOUT: Duration = Duration::from_secs(10);
const CODEX_QUEUE_TIMEOUT: Duration = Duration::from_secs(30);
const READY_MARKER: &str = ".watch.ready";

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum WatcherLiveness {
    Live,
    DeadOrMismatched(String),
    Unknown(String),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CompletionWatchEvidence {
    Missing,
    Live(CompletionWatch),
    Uncertain(String),
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct WatcherIdentity {
    pid: u32,
    boot_id: String,
    start_time_ticks: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WatcherReadyMarker {
    version: u32,
    handle: String,
    attempt: u32,
    state: String,
    #[serde(default)]
    watcher_pid: Option<u32>,
    #[serde(default)]
    watcher_boot_id: Option<String>,
    #[serde(default)]
    watcher_start_time_ticks: Option<u64>,
    #[serde(default)]
    error: Option<String>,
}

/// The result of arming a completion watcher. Existing terminal notification
/// state is returned without starting another watcher.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum WatchArmResult {
    Armed(CompletionWatch),
    Existing(CompletionWatch),
}

/// Resolve one native session query and arm its completion watch.
pub fn arm_completion_watch(
    paths: &RunPaths,
    session_query: &str,
    rearm: bool,
) -> Result<WatchArmResult> {
    let session = Discovery::from_env()
        .resolve(session_query)
        .with_context(|| format!("resolve native session for --notify {session_query:?}"))?;
    let target = NotificationTarget {
        session_id: session.id().to_owned(),
        harness: session.harness().as_str().to_owned(),
    };
    arm_completion_watch_for(paths, target, rearm)
}

/// Resolve the Codex thread a dispatch recorded as its caller. Only the
/// native Codex store answers, and only for the exact ID, so a caller is
/// never matched to another harness's session or to a longer ID it prefixes.
pub fn resolve_codex_caller(thread: &str) -> Result<NotificationTarget> {
    let discovery = Discovery::new(
        Discovery::from_env()
            .stores()
            .iter()
            .filter(|store| store.harness() == Harness::Codex)
            .cloned(),
    );
    let session = discovery.resolve(thread)?;
    if session.id() != thread {
        bail!("only a longer Codex session {} matches", session.id());
    }
    Ok(NotificationTarget {
        session_id: thread.to_owned(),
        harness: Harness::Codex.as_str().to_owned(),
    })
}

/// Validate a resolved target's delivery adapter and detach a filesystem
/// watcher. The lock covers both the durable arm and child creation so two
/// concurrent callers cannot create duplicate watchers.
pub fn arm_completion_watch_for(
    paths: &RunPaths,
    target: NotificationTarget,
    rearm: bool,
) -> Result<WatchArmResult> {
    ensure_codex_target(&target)?;

    if let Some(existing) = paths.read_completion_watch()? {
        if existing.notify_target != target {
            bail!(
                "run {} already has a completion watch for native session {}:{}",
                paths.handle,
                existing.notify_target.harness,
                existing.notify_target.session_id
            );
        }
        if existing.state == CompletionWatchState::Queued {
            return Ok(WatchArmResult::Existing(existing));
        }
    }

    ensure_codex_queue_supported()?;

    paths.with_watch_lock(|| {
        let mut watch = match paths.read_completion_watch()? {
            None => CompletionWatch {
                version: COMPLETION_WATCH_VERSION,
                handle: paths.handle.clone(),
                notify_target: target.clone(),
                state: CompletionWatchState::Armed,
                armed_at: Utc::now(),
                watcher_pid: None,
                watcher_boot_id: None,
                watcher_start_time_ticks: None,
                terminal_status: None,
                terminal_end_timestamp: None,
                queued_at: None,
                error: None,
                attempt: 1,
                delivery_uncertain: false,
            },
            Some(existing) => {
                if existing.notify_target != target {
                    bail!(
                        "run {} already has a completion watch for native session {}:{}",
                        paths.handle,
                        existing.notify_target.harness,
                        existing.notify_target.session_id
                    );
                }
                if existing.state == CompletionWatchState::Queued {
                    return Ok(WatchArmResult::Existing(existing));
                }
                match classify_watcher_identity(paths, &existing) {
                    WatcherLiveness::Live => {
                        let pid = existing.watcher_pid.expect("live identity has a pid");
                        bail!(
                            "completion watch for {} is still held by watcher pid {pid}; refusing a duplicate",
                            paths.handle
                        );
                    }
                    WatcherLiveness::DeadOrMismatched(_) => {}
                    WatcherLiveness::Unknown(_detail)
                        if existing.state == CompletionWatchState::Failed
                            && existing.watcher_pid.is_none() => {}
                    WatcherLiveness::Unknown(detail) => {
                        bail!(
                            "cannot determine whether completion watch for {} is still live: {detail}; refusing a second watcher",
                            paths.handle
                        );
                    }
                }
                if !rearm {
                    bail!(
                        "completion watch for {} is {}; use --rearm only after checking its persisted state",
                        paths.handle,
                        existing.state.as_str()
                    );
                }
                let delivery_uncertain = existing.delivery_uncertain
                    || existing.state == CompletionWatchState::Notifying;
                CompletionWatch {
                    version: COMPLETION_WATCH_VERSION,
                    handle: paths.handle.clone(),
                    notify_target: target.clone(),
                    state: CompletionWatchState::Armed,
                    armed_at: Utc::now(),
                    watcher_pid: None,
                    watcher_boot_id: None,
                    watcher_start_time_ticks: None,
                    terminal_status: None,
                    terminal_end_timestamp: None,
                    queued_at: None,
                    error: delivery_uncertain.then(|| {
                        "a prior notification attempt was uncertain; an explicit rearm may duplicate a queued message"
                            .to_owned()
                    }),
                    attempt: existing.attempt.saturating_add(1),
                    delivery_uncertain,
                }
            }
        };

        paths.write_completion_watch_locked(&watch)?;
        let watcher_pid = match spawn_completion_watcher(paths, watch.attempt) {
            Ok(pid) => pid,
            Err(error) => {
                revoke_failed_startup_locked(
                    paths,
                    watch.attempt,
                    "could not start detached watcher",
                )?;
                return Err(error);
            }
        };
        watch.watcher_pid = Some(watcher_pid);
        paths.write_completion_watch_locked(&watch)?;
        let readiness = match await_watcher_ready(paths, watch.attempt, watcher_pid) {
            Ok(readiness) => readiness,
            Err(error) => {
                revoke_failed_startup_locked(paths, watch.attempt, &format!("{error:#}"))?;
                return Err(error);
            }
        };
        watch.watcher_pid = readiness.watcher_pid;
        watch.watcher_boot_id = readiness.watcher_boot_id;
        watch.watcher_start_time_ticks = readiness.watcher_start_time_ticks;
        paths.write_completion_watch_locked(&watch)?;
        if watch.watcher_pid != Some(watcher_pid) {
            watch.state = CompletionWatchState::Failed;
            watch.error = Some("watcher readiness identified a different process".to_owned());
            watch.watcher_pid = None;
            watch.watcher_boot_id = None;
            watch.watcher_start_time_ticks = None;
            paths.write_completion_watch_locked(&watch)?;
            bail!("watcher readiness identified a different process");
        }
        Ok(WatchArmResult::Armed(watch))
    })
}

/// Record failed startup for the attempt that owns the persisted record and
/// revoke its detached child. The failed record is the handshake a delayed
/// child checks before it subscribes and whenever its run-directory
/// subscription wakes: it exits without notifying and without disturbing a
/// later rearm.
pub fn revoke_completion_watch_attempt(paths: &RunPaths, attempt: u32, detail: &str) -> Result<()> {
    paths.with_watch_lock(|| revoke_failed_startup_locked(paths, attempt, detail))
}

fn revoke_failed_startup_locked(paths: &RunPaths, attempt: u32, detail: &str) -> Result<()> {
    let Some(mut watch) = paths.read_completion_watch()? else {
        return Ok(());
    };
    if watch.attempt != attempt || watch.state != CompletionWatchState::Armed {
        return Ok(());
    }
    watch.state = CompletionWatchState::Failed;
    watch.error = Some(detail.to_owned());
    watch.watcher_pid = None;
    watch.watcher_boot_id = None;
    watch.watcher_start_time_ticks = None;
    paths.write_completion_watch_locked(&watch)
}

/// Run the detached watcher for one attempt. Only the exit record is a
/// terminal input; process state, cwd and harness registry observations are
/// intentionally outside this path. Once the notification is sent or refused
/// it hands its stages to a detached writer: `released`, observed when it
/// decided to notify, then `transport-accepted` when `codex queue` succeeded
/// or `suppressed` with the reason it did not. The queue never waits on them,
/// and none of them fails the attempt.
pub fn run_completion_watcher(run_dir: &Path, attempt: u32) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let watch = paths
        .read_completion_watch()?
        .context("completion watcher has no persisted watch")?;
    if !watch_authorizes_attempt(&paths, &watch, attempt) {
        return Ok(());
    }

    let exit = match wait_for_exit(&paths, attempt) {
        Ok(WaitOutcome::Exited(exit)) => exit,
        Ok(WaitOutcome::Revoked) => return Ok(()),
        Err(error) => {
            record_watch_failure(
                &paths,
                attempt,
                &format!("filesystem watcher failed: {error:#}"),
                DeliveryOutcome::NothingSent,
            )?;
            return Err(error);
        }
    };

    // A rerouted run's end is not the work's: the run continuing it is
    // watched for the same session, and this watch yields to that one only
    // once it is armed.
    loop {
        match crate::reroute::forward(&paths)? {
            crate::reroute::Forward::Pending => thread::sleep(Duration::from_millis(50)),
            crate::reroute::Forward::To(handle) => {
                let (store, _) = crate::reroute::handoff_run(&paths.dir)?;
                let next = crate::reroute::resolve(&store, &handle)?.paths;
                return match hand_over(&next, &watch.notify_target) {
                    Ok(()) => revoke_completion_watch_attempt(
                        &paths,
                        attempt,
                        &format!(
                            "rerouted to {}, whose watch for the same session reports the result",
                            next.handle
                        ),
                    ),
                    Err(error) => record_watch_failure(
                        &paths,
                        attempt,
                        &format!(
                            "rerouted to {}, whose watch could not be armed: {error:#}; watch it with: agent-delegate watch {} --notify {}",
                            next.handle, next.handle, watch.notify_target.session_id
                        ),
                        DeliveryOutcome::NothingSent,
                    ),
                };
            }
            crate::reroute::Forward::None => break,
        }
    }
    let follow_up = match completion_follow_up_outcomes(&paths, attempt) {
        Ok(Some(outcomes)) => outcomes,
        Ok(None) => return Ok(()),
        Err(error) => {
            record_watch_failure(
                &paths,
                attempt,
                &format!("read follow-up outcomes: {error:#}"),
                DeliveryOutcome::NothingSent,
            )?;
            return Err(error);
        }
    };
    let notify_target = match begin_notification(&paths, attempt, &exit)? {
        Some(target) => target,
        None => return Ok(()),
    };
    let stage = |stage, detail: Option<&str>| {
        StageRecord::new(
            crate::delivery::CODEX_HOOK_CONSUMER,
            stage,
            Adapter::CodexWatch,
            Some(Target {
                harness: notify_target.harness.clone(),
                session: notify_target.session_id.clone(),
            }),
            detail,
        )
    };
    let released = stage(Stage::Released, None);
    let mut message = completion_notification_message(&notify_target.session_id);
    if !follow_up.is_empty() {
        message.push('\n');
        message.push_str(&crate::control::render_follow_up_notice(&paths, &follow_up));
    }
    if let Err(error) = ensure_codex_target(&notify_target) {
        let detail = format!("completion notification refused: {error:#}");
        crate::delivery::defer(&paths, &[released, stage(Stage::Suppressed, Some(&detail))]);
        record_watch_failure(&paths, attempt, &detail, DeliveryOutcome::NothingSent)?;
        return Err(error);
    }
    match enqueue_codex(&notify_target, &message) {
        Ok(()) => {
            crate::delivery::defer(&paths, &[released, stage(Stage::TransportAccepted, None)]);
            record_queued(&paths, attempt, &exit)
        }
        Err(error) => {
            // A queue command that fails after it was invoked may still have
            // been accepted, so the attempt is retained as uncertain.
            let detail = format!("Codex queue failed: {error:#}");
            crate::delivery::defer(&paths, &[released, stage(Stage::Suppressed, Some(&detail))]);
            record_watch_failure(&paths, attempt, &detail, DeliveryOutcome::Uncertain)?;
            Err(error)
        }
    }
}

/// Observe delivery without launching backend work or outliving the watch attempt.
fn completion_follow_up_outcomes(
    paths: &RunPaths,
    attempt: u32,
) -> Result<Option<Vec<crate::control::ControlOutcome>>> {
    crate::control::wait_for_follow_up_outcomes(paths, || {
        Ok(paths
            .read_completion_watch()?
            .is_some_and(|watch| watch_authorizes_attempt(paths, &watch, attempt)))
    })
}

/// Render the persisted state without implying that an accepted queue call
/// was delivered to the parent session.
pub fn render_completion_watch(watch: &CompletionWatch) -> String {
    let delivery = match watch.state {
        CompletionWatchState::Armed => "pending",
        CompletionWatchState::Notifying => "outcome uncertain until rearmed",
        CompletionWatchState::Queued => "queued; delivery unverified",
        CompletionWatchState::Failed if watch.delivery_uncertain => {
            "failed; rearm may duplicate a queued message"
        }
        CompletionWatchState::Failed => "failed; explicit rearm required",
    };
    let mut result = format!(
        "state={} notify={}:{} attempt={} delivery={delivery}",
        watch.state.as_str(),
        watch.notify_target.harness,
        watch.notify_target.session_id,
        watch.attempt
    );
    if let Some(status) = watch.terminal_status {
        result.push_str(&format!(" terminal-status={status}"));
    }
    if let Some(pid) = watch.watcher_pid {
        result.push_str(&format!(" watcher-pid={pid}"));
    }
    if let Some(boot_id) = &watch.watcher_boot_id {
        result.push_str(&format!(" watcher-boot-id={boot_id}"));
    }
    if let Some(start_time_ticks) = watch.watcher_start_time_ticks {
        result.push_str(&format!(" watcher-start-time-ticks={start_time_ticks}"));
    }
    if watch.delivery_uncertain {
        result.push_str(" prior-uncertainty=true");
    }
    if let Some(error) = &watch.error {
        result.push_str(&format!(" error={error}"));
    }
    result
}

/// The wake line is identical for every run of a thread and hands collection
/// to the thread's `hook codex`, which attaches the finished runs. A bare wake
/// that a complete scan of the thread's runs proves stale is rejected before
/// normal sampling; an uncertain or decorated wake reaches the thread and
/// keeps the recovery command the line names.
pub fn completion_notification_message(thread: &str) -> String {
    format!(
        "{WAKE_PREFIX} Results for this thread are attached as context; if none are, run: agent-delegate events --pending --consumer codex-hook --caller-session {thread} --ack"
    )
}

/// The opening every thread's wake line shares.
pub(crate) const WAKE_PREFIX: &str = "[agent-delegate] delegated work finished.";

/// Classify the persisted watcher identity without treating PID presence as
/// proof that the intended watcher is still alive.
pub fn classify_watcher_identity(paths: &RunPaths, watch: &CompletionWatch) -> WatcherLiveness {
    if watch.handle != paths.handle {
        return WatcherLiveness::Unknown(format!(
            "watch record names handle {:?}, expected {:?}",
            watch.handle, paths.handle
        ));
    }
    if watch.attempt == 0 {
        return WatcherLiveness::Unknown("watch record has no valid attempt".to_owned());
    }
    let Some(pid) = watch.watcher_pid else {
        return WatcherLiveness::Unknown("watch record has no watcher pid".to_owned());
    };
    let Some(boot_id) = watch.watcher_boot_id.as_deref() else {
        return WatcherLiveness::Unknown("watch record has no Linux boot id".to_owned());
    };
    let Some(start_time_ticks) = watch.watcher_start_time_ticks else {
        return WatcherLiveness::Unknown(
            "watch record has no watcher process start-time ticks".to_owned(),
        );
    };
    if boot_id.trim().is_empty() || start_time_ticks == 0 {
        return WatcherLiveness::Unknown("watcher identity is incomplete".to_owned());
    }

    verify_process_identity(
        paths,
        watch.attempt,
        &WatcherIdentity {
            pid,
            boot_id: boot_id.to_owned(),
            start_time_ticks,
        },
    )
}

/// Inspect the evidence that can authorize a recipient-scoped wait refusal.
/// This deliberately does not inspect the caller identity, run exit record or
/// first artifact; those remain owned by the wait command's precedence logic.
pub fn inspect_completion_watch(paths: &RunPaths) -> Result<CompletionWatchEvidence> {
    let Some(watch) = paths.read_completion_watch()? else {
        return Ok(CompletionWatchEvidence::Missing);
    };
    if watch.handle != paths.handle {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "watch record names handle {:?}, expected {:?}",
            watch.handle, paths.handle
        )));
    }
    if watch.attempt == 0 {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record has no valid attempt".to_owned(),
        ));
    }
    if watch.state != CompletionWatchState::Armed {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "watch state is {} rather than armed",
            watch.state.as_str()
        )));
    }
    if watch.error.is_some() {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record reports a failure".to_owned(),
        ));
    }
    if watch.delivery_uncertain {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record reports uncertain notification delivery".to_owned(),
        ));
    }
    if watch.terminal_status.is_some()
        || watch.terminal_end_timestamp.is_some()
        || watch.queued_at.is_some()
    {
        return Ok(CompletionWatchEvidence::Uncertain(
            "armed watch record contains terminal notification metadata".to_owned(),
        ));
    }

    let marker = match read_ready_marker(paths) {
        Ok(marker) => marker,
        Err(detail) => return Ok(CompletionWatchEvidence::Uncertain(detail)),
    };
    if marker.version != COMPLETION_WATCH_VERSION {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "readiness marker has version {}, expected {}",
            marker.version, COMPLETION_WATCH_VERSION
        )));
    }
    if marker.handle != paths.handle {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "readiness marker names handle {:?}, expected {:?}",
            marker.handle, paths.handle
        )));
    }
    if marker.attempt != watch.attempt {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "readiness marker is for attempt {}, watch is attempt {}",
            marker.attempt, watch.attempt
        )));
    }
    if marker.state != "ready" {
        return Ok(CompletionWatchEvidence::Uncertain(format!(
            "readiness marker reports {}{}",
            marker.state,
            marker
                .error
                .as_deref()
                .map(|error| format!(": {error}"))
                .unwrap_or_default()
        )));
    }
    let marker_identity = match marker_identity(&marker) {
        Ok(identity) => identity,
        Err(detail) => return Ok(CompletionWatchEvidence::Uncertain(detail)),
    };
    if watch.watcher_pid != Some(marker_identity.pid) {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record and readiness marker disagree on watcher pid".to_owned(),
        ));
    }
    if watch.watcher_boot_id.as_deref() != Some(marker_identity.boot_id.as_str()) {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record and readiness marker disagree on watcher boot id".to_owned(),
        ));
    }
    if watch.watcher_start_time_ticks != Some(marker_identity.start_time_ticks) {
        return Ok(CompletionWatchEvidence::Uncertain(
            "watch record and readiness marker disagree on watcher start-time ticks".to_owned(),
        ));
    }

    match classify_watcher_identity(paths, &watch) {
        WatcherLiveness::Live => Ok(CompletionWatchEvidence::Live(watch)),
        WatcherLiveness::DeadOrMismatched(detail) | WatcherLiveness::Unknown(detail) => {
            Ok(CompletionWatchEvidence::Uncertain(detail))
        }
    }
}

fn marker_identity(marker: &WatcherReadyMarker) -> std::result::Result<WatcherIdentity, String> {
    let Some(pid) = marker.watcher_pid else {
        return Err("readiness marker has no watcher pid".to_owned());
    };
    let Some(boot_id) = marker.watcher_boot_id.as_deref() else {
        return Err("readiness marker has no Linux boot id".to_owned());
    };
    let Some(start_time_ticks) = marker.watcher_start_time_ticks else {
        return Err("readiness marker has no watcher process start-time ticks".to_owned());
    };
    if pid == 0 || boot_id.trim().is_empty() || start_time_ticks == 0 {
        return Err("readiness marker has an incomplete watcher identity".to_owned());
    }
    Ok(WatcherIdentity {
        pid,
        boot_id: boot_id.to_owned(),
        start_time_ticks,
    })
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct ProcStat {
    state: u8,
    start_time_ticks: u64,
}

fn verify_process_identity(
    paths: &RunPaths,
    attempt: u32,
    expected: &WatcherIdentity,
) -> WatcherLiveness {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (paths, attempt, expected);
        return WatcherLiveness::Unknown(
            "watcher process identity verification requires Linux /proc".to_owned(),
        );
    }

    #[cfg(target_os = "linux")]
    {
        let first = match read_proc_stat(expected.pid) {
            Ok(stat) => stat,
            Err(result) => return result,
        };
        if let Some(result) = unhealthy_process_state(expected.pid, first.state) {
            return result;
        }

        let current_boot_id = match read_boot_id() {
            Ok(boot_id) => boot_id,
            Err(detail) => return WatcherLiveness::Unknown(detail),
        };
        if current_boot_id != expected.boot_id {
            return WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {} belongs to boot id {}, expected {}",
                expected.pid, current_boot_id, expected.boot_id
            ));
        }
        if first.start_time_ticks != expected.start_time_ticks {
            return WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {} has start-time ticks {}, expected {}",
                expected.pid, first.start_time_ticks, expected.start_time_ticks
            ));
        }

        let first_cmdline = match read_proc_cmdline(expected.pid) {
            Ok(cmdline) => cmdline,
            Err(result) => return result,
        };
        if !matches_watcher_invocation(&first_cmdline, paths, attempt) {
            return WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {} does not have the expected __watch run-directory and attempt arguments",
                expected.pid
            ));
        }

        let second = match read_proc_stat(expected.pid) {
            Ok(stat) => stat,
            Err(result) => return result,
        };
        if let Some(result) = unhealthy_process_state(expected.pid, second.state) {
            return result;
        }
        if second.start_time_ticks != first.start_time_ticks {
            return WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {} changed process identity while inspected",
                expected.pid
            ));
        }
        let second_cmdline = match read_proc_cmdline(expected.pid) {
            Ok(cmdline) => cmdline,
            Err(result) => return result,
        };
        if second_cmdline != first_cmdline
            || !matches_watcher_invocation(&second_cmdline, paths, attempt)
        {
            return WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {} changed or lost its expected __watch invocation while inspected",
                expected.pid
            ));
        }
        WatcherLiveness::Live
    }
}

#[cfg(target_os = "linux")]
fn read_proc_stat(pid: u32) -> std::result::Result<ProcStat, WatcherLiveness> {
    let path = format!("/proc/{pid}/stat");
    let stat = match fs::read_to_string(&path) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {pid} is no longer present"
            )))
        }
        Err(error) => {
            return Err(WatcherLiveness::Unknown(format!(
                "could not read watcher pid {pid} identity: {error}"
            )))
        }
    };
    let (_, fields) = stat.rsplit_once(')').ok_or_else(|| {
        WatcherLiveness::Unknown(format!("watcher pid {pid} has malformed /proc stat"))
    })?;
    let mut fields = fields.split_whitespace();
    let state = fields
        .next()
        .and_then(|value| value.as_bytes().first())
        .ok_or_else(|| WatcherLiveness::Unknown(format!("watcher pid {pid} has no /proc state")))?;
    let start_time_ticks = fields
        .nth(19)
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| {
            WatcherLiveness::Unknown(format!(
                "watcher pid {pid} has no readable process start-time ticks"
            ))
        })?;
    Ok(ProcStat {
        state: *state,
        start_time_ticks,
    })
}

#[cfg(target_os = "linux")]
fn unhealthy_process_state(pid: u32, state: u8) -> Option<WatcherLiveness> {
    match state {
        b'Z' | b'X' | b'x' => Some(WatcherLiveness::DeadOrMismatched(format!(
            "watcher pid {pid} is dead or zombie (state {})",
            state as char
        ))),
        b'T' | b't' => Some(WatcherLiveness::DeadOrMismatched(format!(
            "watcher pid {pid} is stopped (state {})",
            state as char
        ))),
        b'R' | b'S' | b'D' => None,
        _ => Some(WatcherLiveness::Unknown(format!(
            "watcher pid {pid} has unrecognized /proc state {}",
            state as char
        ))),
    }
}

#[cfg(target_os = "linux")]
fn read_boot_id() -> std::result::Result<String, String> {
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map_err(|error| format!("could not read Linux boot id: {error}"))?;
    let boot_id = boot_id.trim();
    if boot_id.is_empty() {
        return Err("Linux boot id is empty".to_owned());
    }
    Ok(boot_id.to_owned())
}

#[cfg(target_os = "linux")]
fn read_proc_cmdline(pid: u32) -> std::result::Result<Vec<Vec<u8>>, WatcherLiveness> {
    let path = format!("/proc/{pid}/cmdline");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(WatcherLiveness::DeadOrMismatched(format!(
                "watcher pid {pid} is no longer present"
            )))
        }
        Err(error) => {
            return Err(WatcherLiveness::Unknown(format!(
                "could not read watcher pid {pid} command line: {error}"
            )))
        }
    };
    let args = bytes
        .split(|byte| *byte == 0)
        .filter(|argument| !argument.is_empty())
        .map(|argument| argument.to_vec())
        .collect::<Vec<_>>();
    if args.is_empty() {
        return Err(WatcherLiveness::DeadOrMismatched(format!(
            "watcher pid {pid} has no command line"
        )));
    }
    Ok(args)
}

#[cfg(target_os = "linux")]
fn matches_watcher_invocation(args: &[Vec<u8>], paths: &RunPaths, attempt: u32) -> bool {
    let attempt = attempt.to_string();
    args.len() == 6
        && args[1] == b"__watch"
        && args[2] == b"--run-dir"
        && args[3] == paths.dir.as_os_str().as_bytes()
        && args[4] == b"--attempt"
        && args[5] == attempt.as_bytes()
}

fn read_ready_marker(paths: &RunPaths) -> std::result::Result<WatcherReadyMarker, String> {
    let marker = ready_marker(paths);
    let published = fs::read_to_string(&marker).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            "readiness marker is missing for watch attempt".to_owned()
        } else {
            format!("could not read readiness marker: {error}")
        }
    })?;
    serde_json::from_str(&published)
        .map_err(|error| format!("readiness marker is malformed: {error}"))
}

fn ensure_codex_target(target: &NotificationTarget) -> Result<()> {
    if target.session_id.trim().is_empty() || target.session_id.contains('\0') {
        bail!("native notification target has an invalid session ID");
    }
    if target.harness != "codex" {
        bail!(
            "completion notification delivery is unsupported for native harness {:?} (session {:?}); only Codex delivery is currently available",
            target.harness,
            target.session_id
        );
    }
    Ok(())
}

fn ensure_codex_queue_supported() -> Result<()> {
    let mut command = Command::new("codex");
    command.args(["queue", "--help"]);
    let output = bounded_output(command, CODEX_CAPABILITY_TIMEOUT).map_err(|error| {
        anyhow::anyhow!(
            "Codex completion notification unsupported: cannot run `codex queue --help`: {error:#}"
        )
    })?;
    let help = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if !output.status.success() || !help.contains("--thread") || !help.contains("--message") {
        bail!(
            "Codex completion notification unsupported: `codex queue --help` does not expose --thread and --message"
        );
    }
    Ok(())
}

fn begin_notification(
    paths: &RunPaths,
    attempt: u32,
    exit: &ExitRecord,
) -> Result<Option<NotificationTarget>> {
    paths.with_watch_lock(|| {
        let mut watch = paths
            .read_completion_watch()?
            .context("completion watch disappeared before notification")?;
        if watch.attempt != attempt {
            return Ok(None);
        }
        match watch.state {
            CompletionWatchState::Armed => {
                watch.state = CompletionWatchState::Notifying;
                watch.terminal_status = Some(exit.status);
                watch.terminal_end_timestamp = Some(exit.end_timestamp);
                watch.watcher_pid = Some(std::process::id());
                paths.write_completion_watch_locked(&watch)?;
                Ok(Some(watch.notify_target))
            }
            CompletionWatchState::Queued
            | CompletionWatchState::Notifying
            | CompletionWatchState::Failed => Ok(None),
        }
    })
}

fn enqueue_codex(target: &NotificationTarget, message: &str) -> Result<()> {
    ensure_codex_target(target)?;
    let mut command = Command::new("codex");
    command.args([
        "queue",
        "--thread",
        &target.session_id,
        "--message",
        message,
    ]);
    let status =
        bounded_status(command, CODEX_QUEUE_TIMEOUT).context("run Codex completion queue")?;
    if status.success() {
        return Ok(());
    }
    bail!("codex queue exited with {status}")
}

/// Run one external command whose exit status is its whole answer under a
/// deadline. Its output goes to null, so a descendant that outlives it holds
/// no pipe the caller waits on.
fn bounded_status(mut command: Command, timeout: Duration) -> Result<ExitStatus> {
    let deadline = Instant::now() + timeout;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("start command")?;
    loop {
        if let Some(status) = child.try_wait().context("read command status")? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            terminate(&mut child);
            bail!("command did not finish within {timeout:?}");
        }
        thread::sleep(WATCHER_POLL_INTERVAL);
    }
}

/// Run one external command to completion under a deadline, so a hung CLI
/// becomes a reported outcome instead of an unbounded wait. The deadline
/// covers collecting output as well as exit: a descendant that inherits a
/// pipe and outlives the command cannot hold the caller past it. Collection
/// runs on the calling thread and closes both read ends before returning, so
/// nothing it started outlives the call.
fn bounded_output(mut command: Command, timeout: Duration) -> Result<Output> {
    let deadline = Instant::now() + timeout;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start command")?;
    let pipes = [
        child
            .stdout
            .take()
            .map(|pipe| fs::File::from(OwnedFd::from(pipe))),
        child
            .stderr
            .take()
            .map(|pipe| fs::File::from(OwnedFd::from(pipe))),
    ];
    // An exited child is already reaped, so terminating it again is a no-op.
    collect_output(&mut child, pipes, deadline, timeout).inspect_err(|_| terminate(&mut child))
}

fn collect_output(
    child: &mut Child,
    mut pipes: [Option<fs::File>; 2],
    deadline: Instant,
    timeout: Duration,
) -> Result<Output> {
    let mut bytes = [Vec::new(), Vec::new()];
    let mut status = None;
    for pipe in pipes.iter().flatten() {
        set_nonblocking(pipe)?;
    }
    loop {
        if status.is_none() {
            status = child.try_wait().context("read command status")?;
        }
        if let (Some(status), [None, None]) = (status, &pipes) {
            let [stdout, stderr] = bytes;
            return Ok(Output {
                status,
                stdout,
                stderr,
            });
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            if status.is_none() {
                bail!("command did not finish within {timeout:?}");
            }
            bail!(
                "command exited but its output stayed open past {timeout:?}; a descendant holds the pipe"
            );
        }
        let wait = if status.is_none() {
            remaining.min(WATCHER_POLL_INTERVAL)
        } else {
            remaining
        };
        wait_readable(&pipes, wait)?;
        for (pipe, bytes) in pipes.iter_mut().zip(bytes.iter_mut()) {
            if let Some(open) = pipe {
                if drain_available(open, bytes)? {
                    *pipe = None;
                }
            }
        }
    }
}

fn set_nonblocking(pipe: &fs::File) -> Result<()> {
    let fd = pipe.as_raw_fd();
    // SAFETY: `fd` is an open descriptor owned by `pipe` for this call.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    // SAFETY: as above; only the status flags change.
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(std::io::Error::last_os_error()).context("make command output nonblocking");
    }
    Ok(())
}

/// Wait up to `wait` for any open pipe to become readable or reach its end.
fn wait_readable(pipes: &[Option<fs::File>; 2], wait: Duration) -> Result<()> {
    let mut fds: Vec<libc::pollfd> = pipes
        .iter()
        .flatten()
        .map(|pipe| libc::pollfd {
            fd: pipe.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    let millis = wait
        .as_micros()
        .div_ceil(1000)
        .min(libc::c_int::MAX as u128) as libc::c_int;
    // SAFETY: `fds` is a live, correctly sized array of pollfd records.
    let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, millis) };
    if ready < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error).context("wait for command output");
        }
    }
    Ok(())
}

/// Append whatever `pipe` holds now; true once it reaches its end.
fn drain_available(mut pipe: &fs::File, bytes: &mut Vec<u8>) -> Result<bool> {
    let mut chunk = [0; 8192];
    loop {
        match pipe.read(&mut chunk) {
            Ok(0) => return Ok(true),
            Ok(read) => bytes.extend_from_slice(&chunk[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error).context("read command output"),
        }
    }
}

fn terminate(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn record_queued(paths: &RunPaths, attempt: u32, exit: &ExitRecord) -> Result<()> {
    paths.with_watch_lock(|| {
        let mut watch = paths
            .read_completion_watch()?
            .context("completion watch disappeared after queue")?;
        if watch.attempt != attempt {
            return Ok(());
        }
        if watch.state != CompletionWatchState::Notifying {
            return Ok(());
        }
        watch.state = CompletionWatchState::Queued;
        watch.terminal_status = Some(exit.status);
        watch.terminal_end_timestamp = Some(exit.end_timestamp);
        watch.queued_at = Some(Utc::now());
        paths.write_completion_watch_locked(&watch)
    })
}

/// Whether a failed attempt can have left a message with Codex.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum DeliveryOutcome {
    NothingSent,
    Uncertain,
}

/// Make sure `next`, the run continuing a watched run's work, is watched for
/// `target`.
fn hand_over(next: &RunPaths, target: &NotificationTarget) -> Result<()> {
    match next.read_completion_watch()? {
        Some(watch)
            if watch.notify_target == *target && watch.state != CompletionWatchState::Failed =>
        {
            Ok(())
        }
        _ => arm_completion_watch_for(next, target.clone(), false).map(|_| ()),
    }
}

fn record_watch_failure(
    paths: &RunPaths,
    attempt: u32,
    detail: &str,
    outcome: DeliveryOutcome,
) -> Result<()> {
    paths.with_watch_lock(|| {
        let mut watch = paths
            .read_completion_watch()?
            .context("completion watch disappeared while recording failure")?;
        if watch.attempt != attempt {
            return Ok(());
        }
        if watch.state == CompletionWatchState::Queued {
            return Ok(());
        }
        watch.state = CompletionWatchState::Failed;
        watch.delivery_uncertain |= outcome == DeliveryOutcome::Uncertain;
        watch.error = Some(detail.to_owned());
        paths.write_completion_watch_locked(&watch)
    })
}

fn paths_for_directory(run_dir: &Path) -> Result<RunPaths> {
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("completion watcher directory has no handle")?;
    crate::store::validate_handle(handle)?;
    Ok(RunPaths::from_dir(handle.to_owned(), run_dir.to_owned()))
}

/// The marker the detached watcher publishes once the run directory is
/// subscribed, or once it knows it cannot subscribe. It carries the run,
/// attempt and process identity that `watch` and `wait` use to verify the
/// bounded live-watcher contract.
fn ready_marker(paths: &RunPaths) -> PathBuf {
    paths.dir.join(READY_MARKER)
}

fn current_watcher_identity() -> Result<WatcherIdentity> {
    #[cfg(not(target_os = "linux"))]
    {
        bail!("watcher identity verification requires Linux /proc support");
    }

    #[cfg(target_os = "linux")]
    {
        let pid = std::process::id();
        let stat = read_proc_stat(pid).map_err(|liveness| anyhow::anyhow!("{liveness:?}"))?;
        if let Some(liveness) = unhealthy_process_state(pid, stat.state) {
            bail!("watcher process is not healthy: {liveness:?}");
        }
        Ok(WatcherIdentity {
            pid,
            boot_id: read_boot_id().map_err(|detail| anyhow::anyhow!(detail))?,
            start_time_ticks: stat.start_time_ticks,
        })
    }
}

fn announce_watcher(
    paths: &RunPaths,
    attempt: u32,
    outcome: std::result::Result<WatcherIdentity, String>,
) -> Result<()> {
    let marker = match outcome {
        Ok(identity) => WatcherReadyMarker {
            version: COMPLETION_WATCH_VERSION,
            handle: paths.handle.clone(),
            attempt,
            state: "ready".to_owned(),
            watcher_pid: Some(identity.pid),
            watcher_boot_id: Some(identity.boot_id),
            watcher_start_time_ticks: Some(identity.start_time_ticks),
            error: None,
        },
        Err(detail) => WatcherReadyMarker {
            version: COMPLETION_WATCH_VERSION,
            handle: paths.handle.clone(),
            attempt,
            state: "failed".to_owned(),
            watcher_pid: None,
            watcher_boot_id: None,
            watcher_start_time_ticks: None,
            error: Some(detail),
        },
    };
    let marker_path = ready_marker(paths);
    let temporary = marker_path.with_extension(format!("tmp-{}", std::process::id()));
    let mut encoded = serde_json::to_vec(&marker).context("encode completion watcher readiness")?;
    encoded.push(b'\n');
    fs::write(&temporary, encoded).with_context(|| {
        format!(
            "publish completion watcher readiness {}",
            temporary.display()
        )
    })?;
    fs::rename(&temporary, &marker_path).with_context(|| {
        format!(
            "publish completion watcher readiness {}",
            marker_path.display()
        )
    })
}

fn await_watcher_ready(
    paths: &RunPaths,
    attempt: u32,
    expected_pid: u32,
) -> Result<WatcherReadyMarker> {
    let started = Instant::now();
    loop {
        if let Ok(published) = read_ready_marker(paths) {
            if published.attempt == attempt {
                if published.handle != paths.handle {
                    bail!(
                        "completion watcher readiness named handle {:?}, expected {:?}",
                        published.handle,
                        paths.handle
                    );
                }
                if published.version != COMPLETION_WATCH_VERSION {
                    bail!(
                        "completion watcher readiness has version {}, expected {}",
                        published.version,
                        COMPLETION_WATCH_VERSION
                    );
                }
                if published.state != "ready" {
                    bail!(
                        "completion watcher could not subscribe: {}",
                        published.error.as_deref().unwrap_or("unknown failure")
                    );
                }
                let identity =
                    marker_identity(&published).map_err(|detail| anyhow::anyhow!(detail))?;
                if identity.pid != expected_pid {
                    bail!(
                        "completion watcher readiness identified pid {}, expected {}",
                        identity.pid,
                        expected_pid
                    );
                }
                match verify_process_identity(paths, attempt, &identity) {
                    WatcherLiveness::Live => return Ok(published),
                    WatcherLiveness::DeadOrMismatched(detail)
                    | WatcherLiveness::Unknown(detail) => {
                        bail!("completion watcher readiness identity is not live: {detail}")
                    }
                }
            }
        }
        if started.elapsed() >= WATCHER_READY_TIMEOUT {
            bail!("completion watcher did not confirm a subscription within {WATCHER_READY_TIMEOUT:?}")
        }
        thread::sleep(WATCHER_POLL_INTERVAL);
    }
}

/// Whether a persisted record still grants this process the right to wait for
/// the run's exit record. Failed startup revokes its detached child, a rearm
/// supersedes the attempt with a new number, and only an armed record for the
/// same run authorizes notification.
fn watch_authorizes_attempt(paths: &RunPaths, watch: &CompletionWatch, attempt: u32) -> bool {
    watch.handle == paths.handle
        && watch.attempt == attempt
        && watch.state == CompletionWatchState::Armed
}

/// A missing or unreadable record cannot authorize a watcher that could no
/// longer notify from it.
#[cfg(target_os = "linux")]
fn attempt_authorizes_waiting(paths: &RunPaths, attempt: u32) -> bool {
    paths
        .read_completion_watch()
        .ok()
        .flatten()
        .is_some_and(|watch| watch_authorizes_attempt(paths, &watch, attempt))
}

/// How one wait for the run's exit record ended. A revoked attempt exits
/// without notifying, so it needs no exit record.
enum WaitOutcome {
    Exited(ExitRecord),
    Revoked,
}

fn wait_for_exit(paths: &RunPaths, attempt: u32) -> Result<WaitOutcome> {
    #[cfg(not(target_os = "linux"))]
    {
        let detail = "completion watching requires Linux inotify support";
        announce_watcher(paths, attempt, Err(detail.to_owned()))?;
        bail!("{detail}")
    }

    #[cfg(target_os = "linux")]
    let mut announced = false;
    #[cfg(target_os = "linux")]
    loop {
        let monitor = match InotifyMonitor::new(&paths.dir) {
            Ok(monitor) => monitor,
            Err(error) => {
                if !announced {
                    announce_watcher(paths, attempt, Err(format!("{error:#}")))?;
                }
                return Err(error);
            }
        };
        // The subscription precedes this read, so a revocation written before
        // the read is visible here and one written after it raises the event
        // the subscription drains.
        if !attempt_authorizes_waiting(paths, attempt) {
            return Ok(WaitOutcome::Revoked);
        }
        if !announced {
            let identity = match current_watcher_identity() {
                Ok(identity) => identity,
                Err(error) => {
                    announce_watcher(paths, attempt, Err(format!("{error:#}")))?;
                    return Err(error);
                }
            };
            announce_watcher(paths, attempt, Ok(identity))?;
            announced = true;
        }
        if let Some(exit) = paths.read_exit()? {
            return Ok(WaitOutcome::Exited(exit));
        }
        match monitor.wait_for_change(paths, attempt) {
            Ok(WaitProgress::Exited(exit)) => return Ok(WaitOutcome::Exited(exit)),
            Ok(WaitProgress::Revoked) => return Ok(WaitOutcome::Revoked),
            Ok(WaitProgress::Reconnect) => thread::sleep(WATCH_RECONNECT_DELAY),
            Err(error) => {
                if let Some(exit) = paths.read_exit()? {
                    return Ok(WaitOutcome::Exited(exit));
                }
                let _ = error;
                thread::sleep(WATCH_RECONNECT_DELAY);
            }
        }
    }
}

#[cfg(target_os = "linux")]
struct InotifyMonitor {
    fd: libc::c_int,
}

/// How one wake of the run-directory subscription ended.
#[cfg(target_os = "linux")]
enum WaitProgress {
    Exited(ExitRecord),
    Revoked,
    Reconnect,
}

#[cfg(target_os = "linux")]
impl InotifyMonitor {
    fn new(directory: &Path) -> Result<Self> {
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        if fd == -1 {
            return Err(std::io::Error::last_os_error()).context("initialize inotify watcher");
        }
        let directory = CString::new(directory.as_os_str().as_bytes())
            .context("encode run directory for inotify")?;
        let mask = libc::IN_MOVED_TO
            | libc::IN_CLOSE_WRITE
            | libc::IN_CREATE
            | libc::IN_Q_OVERFLOW
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF;
        let watch_descriptor = unsafe { libc::inotify_add_watch(fd, directory.as_ptr(), mask) };
        if watch_descriptor == -1 {
            let error = std::io::Error::last_os_error();
            unsafe {
                libc::close(fd);
            }
            return Err(error)
                .with_context(|| format!("watch run directory {}", directory.to_string_lossy()));
        }
        Ok(Self { fd })
    }

    fn wait_for_change(&self, paths: &RunPaths, attempt: u32) -> Result<WaitProgress> {
        let mut buffer = [0u8; 4096];
        loop {
            let read = unsafe { libc::read(self.fd, buffer.as_mut_ptr().cast(), buffer.len()) };
            if read == -1 {
                let error = std::io::Error::last_os_error();
                if error.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error).context("read inotify completion event");
            }
            if read == 0 {
                bail!("inotify completion event stream closed")
            }
            let mut offset = 0usize;
            let mut reconnect = false;
            let event_size = std::mem::size_of::<libc::inotify_event>();
            while offset + event_size <= read as usize {
                let event = unsafe {
                    std::ptr::read_unaligned(
                        buffer[offset..].as_ptr().cast::<libc::inotify_event>(),
                    )
                };
                let record_size = event_size
                    .checked_add(event.len as usize)
                    .context("inotify event length overflow")?;
                if offset + record_size > read as usize {
                    bail!("inotify returned a truncated completion event")
                }
                reconnect |= event.mask
                    & (libc::IN_IGNORED
                        | libc::IN_DELETE_SELF
                        | libc::IN_MOVE_SELF
                        | libc::IN_Q_OVERFLOW)
                    != 0;
                offset += record_size;
            }
            if offset != read as usize {
                bail!("inotify returned an invalid completion event size")
            }
            if let Some(exit) = paths.read_exit()? {
                return Ok(WaitProgress::Exited(exit));
            }
            if !attempt_authorizes_waiting(paths, attempt) {
                return Ok(WaitProgress::Revoked);
            }
            if reconnect {
                return Ok(WaitProgress::Reconnect);
            }
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for InotifyMonitor {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::completion_notification_message;

    #[test]
    fn notification_is_one_fixed_line_per_thread() {
        let message = completion_notification_message("thread-1");
        assert_eq!(
            message,
            "[agent-delegate] delegated work finished. Results for this thread are attached as context; if none are, run: agent-delegate events --pending --consumer codex-hook --caller-session thread-1 --ack"
        );
        assert!(!message.contains('\n'));
    }
}
