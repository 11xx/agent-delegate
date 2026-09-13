use anyhow::{bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::cu::{self, BoundaryError, Reservation};
use crate::store::{
    ComputerUseLifecycle, ExitRecord, FirstArtifact, FirstArtifactKind, RunMeta, RunPaths,
    WorkerCleanupState, WorkerLifecycleState, WorkerOutcome, WorkerRoundState,
    WorkerTerminationReason,
};
use crate::terminal::detect_backend_terminal_error;
use crate::{extract_claude_result, extract_claude_session_id, extract_codex_session_id, RunStore};
use chrono::Utc;

const OWNER_TOKEN_ENV: &str = "AGENT_DELEGATE_WORKER_OWNER";
const CLEANUP_WAIT: Duration = Duration::from_secs(5);
const SUPERVISOR_POLL: Duration = Duration::from_millis(20);

/// Spawn the Rust supervisor and return the backend child pid without waiting
/// for either process. The supervisor remains responsible for writing `exit`.
pub fn spawn_detached(paths: &RunPaths) -> Result<u32> {
    let supervisor = std::env::current_exe().context("locate agent-delegate supervisor")?;
    spawn_detached_with_supervisor(&supervisor, paths)
}

/// Testable form of [`spawn_detached`] with an explicit supervisor executable.
pub fn spawn_detached_with_supervisor(supervisor_program: &Path, paths: &RunPaths) -> Result<u32> {
    let mut supervisor_command = Command::new(supervisor_program);
    supervisor_command
        .arg("__supervise")
        .arg("--run-dir")
        .arg(&paths.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    install_new_session(&mut supervisor_command, false)?;
    let mut supervisor = supervisor_command
        .spawn()
        .with_context(|| format!("spawn supervisor {}", supervisor_program.display()))?;

    let supervisor_pid = supervisor.id();
    let supervisor_start_time_ticks = process_start_time_ticks(supervisor_pid);
    if paths
        .read_meta()
        .ok()
        .and_then(|meta| meta.lifecycle)
        .is_some()
    {
        paths.modify_meta(|meta| {
            if let Some(lifecycle) = meta.lifecycle.as_mut() {
                lifecycle.supervisor_pid = Some(supervisor_pid);
                lifecycle.supervisor_start_time_ticks = supervisor_start_time_ticks;
            }
        })?;
    }

    let stdout = supervisor
        .stdout
        .take()
        .context("capture supervisor child-pid announcement")?;
    let mut line = String::new();
    BufReader::new(stdout)
        .read_line(&mut line)
        .context("read supervisor child-pid announcement")?;
    let line = line.trim();
    if let Some(error) = line.strip_prefix("supervisor-error:") {
        bail!("supervisor refused run: {}", error.trim());
    }
    let Some(pid) = line.strip_prefix("child-pid:") else {
        bail!("supervisor exited without announcing a child pid")
    };
    let pid = pid
        .trim()
        .parse::<u32>()
        .context("parse supervisor child pid")?;

    if paths
        .read_meta()
        .ok()
        .and_then(|meta| meta.lifecycle)
        .is_some()
    {
        let deadline = Instant::now() + CLEANUP_WAIT;
        while Instant::now() < deadline {
            let ready = paths
                .read_meta()
                .ok()
                .and_then(|meta| meta.lifecycle)
                .is_some_and(|lifecycle| {
                    lifecycle.process_group_id.is_some() || lifecycle.state.is_terminal()
                });
            if ready || paths.read_exit()?.is_some() {
                break;
            }
            thread::sleep(SUPERVISOR_POLL);
        }
    }

    // Dropping Child does not wait for or terminate it. Its backend child is
    // already in its own session and the supervisor has its own null stdio.
    drop(supervisor);
    Ok(pid)
}

/// Run the hidden intermediate process that owns the backend child.
pub fn run_supervisor(run_dir: &Path) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let initial_meta = paths.read_meta()?;
    let computer_use = initial_meta.lifecycle.is_some();
    if !computer_use {
        return run_supervisor_round(&paths);
    }
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let supervisor_pid = std::process::id();
    let supervisor_start_time = process_start_time_ticks(supervisor_pid);
    paths.modify_meta(|meta| {
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            if !lifecycle.state.is_terminal() && lifecycle.termination_reason.is_none() {
                lifecycle.state = WorkerLifecycleState::Created;
                lifecycle.round = WorkerRoundState::Pending;
                lifecycle.supervisor_pid = Some(supervisor_pid);
                lifecycle.supervisor_start_time_ticks = supervisor_start_time;
            }
        }
    })?;
    if paths.read_exit()?.is_some()
        || paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.termination_reason.is_some())
    {
        return Ok(());
    }

    let owner_tag = format!(
        "agent-delegate:{}:pid={supervisor_pid}:start={}",
        paths.handle,
        supervisor_start_time
            .map(|value| value.to_string())
            .unwrap_or_else(|| "unknown".to_owned())
    );
    let reservation = match cu::acquire(supervisor_pid, owner_tag) {
        Ok(reservation) => reservation,
        Err(error) => {
            let _ = finish_reservation_failure(&paths, &error);
            let _ = announce_supervisor_error(&error.to_string());
            return Err(error.into());
        }
    };

    let round_result = match bind_reservation(&paths, &reservation) {
        Ok(()) => run_supervisor_round(&paths),
        Err(error) => {
            let _ = finish_startup_failure(&paths, &error);
            let _ = announce_supervisor_error(&format!("failed-startup: {error:#}"));
            Err(error)
        }
    };
    let release_result = release_reservation(&paths, &reservation);
    match (round_result, release_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(release_error)) => Err(error.context(format!(
            "release CU reservation after supervisor round: {release_error:#}"
        ))),
    }
}

fn run_supervisor_round(paths: &RunPaths) -> Result<()> {
    let initial_meta = paths.read_meta()?;
    let computer_use = initial_meta.lifecycle.is_some();
    if computer_use {
        if paths.read_exit()?.is_some() {
            return Ok(());
        }
        paths.modify_meta(|meta| {
            if let Some(lifecycle) = meta.lifecycle.as_mut() {
                if !lifecycle.state.is_terminal() && lifecycle.termination_reason.is_none() {
                    lifecycle.state = WorkerLifecycleState::Created;
                    lifecycle.round = WorkerRoundState::Pending;
                    lifecycle.supervisor_pid = Some(std::process::id());
                    lifecycle.supervisor_start_time_ticks =
                        process_start_time_ticks(std::process::id());
                }
            }
        })?;
    }
    let prompt = if initial_meta.prompt_on_stdin {
        Some(paths.read_brief()?)
    } else {
        None
    };

    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
        .with_context(|| format!("open log {}", paths.log.display()))?;
    let log_stderr = log.try_clone().context("duplicate log descriptor")?;

    let mut command = Command::new(&initial_meta.program);
    command
        .args(&initial_meta.argv)
        .current_dir(&initial_meta.cwd)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_stderr));
    if prompt.is_some() {
        command.stdin(Stdio::piped());
    } else {
        command.stdin(Stdio::null());
    }
    if let Some(lifecycle) = &initial_meta.lifecycle {
        command.env(OWNER_TOKEN_ENV, &lifecycle.ownership_token);
        if computer_use {
            let session_id = lifecycle
                .cu_session_id
                .as_deref()
                .context("computer-use run has no CU reservation session")?;
            command.env(cu::SESSION_ENV, session_id);
        }
    }

    let dispatch_started = Instant::now();
    let dispatched_at = Utc::now();
    if computer_use {
        paths.modify_meta(|meta| {
            if let Some(lifecycle) = meta.lifecycle.as_mut() {
                if !lifecycle.state.is_terminal() && lifecycle.termination_reason.is_none() {
                    lifecycle.dispatched_at = Some(dispatched_at);
                    lifecycle.round_deadline =
                        crate::deadline_from(dispatched_at, lifecycle.round_timeout_secs);
                    meta.first_output_deadline =
                        crate::deadline_from(dispatched_at, meta.first_output_timeout_secs);
                }
            }
        })?;
    }
    if paths.read_exit()?.is_some()
        || paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.termination_reason.is_some())
    {
        return Ok(());
    }
    install_new_session(&mut command, computer_use)?;
    let mut child = match command.spawn().with_context(|| {
        format!(
            "spawn backend {} in {}",
            initial_meta.program,
            initial_meta.cwd.display()
        )
    }) {
        Ok(child) => child,
        Err(error) => {
            finish_startup_failure(paths, &error)?;
            println!("supervisor-error: failed-startup: {error:#}");
            std::io::stdout()
                .flush()
                .context("flush supervisor startup failure")?;
            return Err(error);
        }
    };

    let child_pid = child.id();
    paths.modify_meta(|meta| meta.child_pid = Some(child_pid))?;
    println!("child-pid:{child_pid}");
    std::io::stdout()
        .flush()
        .context("flush supervisor child-pid announcement")?;
    let identity = if computer_use {
        match process_identity(child_pid) {
            Ok(identity) => Some(identity),
            Err(error) => {
                match child
                    .try_wait()
                    .context("check backend after identity failure")?
                {
                    Some(status) => return finish_run(paths, status),
                    None => {
                        let _ = kill_child(child_pid);
                        let _ = child.wait();
                        finish_startup_failure(paths, &error)?;
                        return Err(error);
                    }
                }
            }
        }
    } else {
        None
    };
    let stop_requested = paths.read_exit()?.is_some()
        || paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.termination_reason.is_some());
    if stop_requested {
        let _ = kill_child(child_pid);
        let _ = child.wait();
        return Ok(());
    }
    paths.modify_meta(|meta| {
        if let (Some(lifecycle), Some(identity)) = (meta.lifecycle.as_mut(), identity) {
            if !lifecycle.state.is_terminal() && lifecycle.termination_reason.is_none() {
                lifecycle.state = WorkerLifecycleState::RunningRound;
                lifecycle.round = WorkerRoundState::Running;
                lifecycle.process_group_id = Some(identity.process_group_id);
                lifecycle.child_start_time_ticks = identity.start_time_ticks;
            }
        }
    })?;
    if paths.read_exit()?.is_some()
        || paths
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.termination_reason.is_some())
    {
        let _ = kill_child(child_pid);
        let _ = child.wait();
        return Ok(());
    }

    let prompt_writer = prompt.map(|prompt| {
        let mut stdin = child
            .stdin
            .take()
            .expect("stdin was configured as piped for a prompt");
        thread::spawn(move || {
            let _ = stdin.write_all(prompt.as_bytes());
        })
    });

    if computer_use {
        run_computer_use_round(
            paths,
            &mut child,
            dispatch_started,
            initial_meta.first_output_timeout_secs,
            prompt_writer,
        )
    } else {
        let status = child.wait().context("wait for backend child")?;
        if let Some(writer) = prompt_writer {
            let _ = writer.join();
        }

        finish_run(paths, status)
    }
}

fn bind_reservation(paths: &RunPaths, reservation: &Reservation) -> Result<()> {
    let meta = paths.read_meta()?;
    let brief = paths.read_brief()?;
    let runtime_brief = cu::with_runtime_context(&brief, &reservation.session_id);
    if !meta.prompt_on_stdin && meta.argv.last() != Some(&brief) {
        bail!(
            "computer-use invocation prompt does not match its retained brief; refusing to bind CU session"
        );
    }

    paths.modify_meta(|stored| {
        let lifecycle = stored
            .lifecycle
            .as_mut()
            .expect("computer-use reservation requires lifecycle metadata");
        lifecycle.cu_session_id = Some(reservation.session_id.clone());
        lifecycle.cu_session_owner = Some(reservation.owner_tag.clone());
        lifecycle.cu_reservation_cleanup = Some(WorkerCleanupState::Pending);
        lifecycle.cu_reservation_error = None;
        if !stored.prompt_on_stdin {
            *stored
                .argv
                .last_mut()
                .expect("validated computer-use invocation prompt") = runtime_brief.clone();
        }
    })?;
    paths.write_brief(&runtime_brief)
}

fn announce_supervisor_error(detail: &str) -> Result<()> {
    println!("supervisor-error: {detail}");
    std::io::stdout().flush().context("flush supervisor error")
}

fn finish_reservation_failure(paths: &RunPaths, error: &BoundaryError) -> Result<()> {
    let reason = error.to_string();
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        let _ = writeln!(log, "{reason}");
    }
    paths.modify_meta(|meta| {
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            lifecycle.state = WorkerLifecycleState::Failed;
            lifecycle.round = WorkerRoundState::Failed;
            lifecycle.termination_reason = Some(match error {
                BoundaryError::Unavailable(_) => WorkerTerminationReason::ReservationUnavailable,
                BoundaryError::StaleSession(_) => WorkerTerminationReason::StaleSession,
            });
            lifecycle.outcome = Some(WorkerOutcome::None);
            lifecycle.cleanup = WorkerCleanupState::Complete;
            lifecycle.cu_reservation_cleanup = Some(WorkerCleanupState::Uncertain);
            lifecycle.cu_reservation_error = Some(reason.clone());
        }
    })?;
    paths.write_exit_once(&ExitRecord {
        status: 1,
        end_timestamp: Utc::now(),
        reason: Some(reason),
    })?;
    Ok(())
}

fn release_reservation(paths: &RunPaths, reservation: &Reservation) -> Result<()> {
    match cu::release(reservation) {
        Ok(cu::Release::Ended | cu::Release::AlreadyGone) => {
            paths.modify_meta(|meta| {
                if let Some(lifecycle) = meta.lifecycle.as_mut() {
                    lifecycle.cu_reservation_cleanup = Some(WorkerCleanupState::Complete);
                    lifecycle.cu_reservation_error = None;
                }
            })?;
            Ok(())
        }
        Err(error) => {
            record_reservation_uncertainty(paths, &error.to_string())?;
            Err(error.into())
        }
    }
}

fn recorded_reservation(meta: &RunMeta) -> Result<Option<Reservation>> {
    let Some(lifecycle) = meta.lifecycle.as_ref() else {
        return Ok(None);
    };
    if lifecycle.cu_reservation_cleanup != Some(WorkerCleanupState::Pending) {
        return Ok(None);
    }
    let Some(session_id) = lifecycle.cu_session_id.clone() else {
        return Ok(None);
    };
    let owner_pid = lifecycle
        .supervisor_pid
        .context("CU reservation has no supervisor owner pid")?;
    let owner_tag = lifecycle
        .cu_session_owner
        .clone()
        .context("CU reservation has no owner tag")?;
    Ok(Some(Reservation {
        session_id,
        owner_pid,
        owner_tag,
    }))
}

fn release_recorded_reservation(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(reservation) = recorded_reservation(&meta)? else {
        return Ok(());
    };
    release_reservation(paths, &reservation)
}

fn record_reservation_uncertainty(paths: &RunPaths, detail: &str) -> Result<()> {
    annotate_exit_with_reservation_uncertainty(paths, detail)?;
    paths.modify_meta(|meta| {
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            lifecycle.cu_reservation_cleanup = Some(WorkerCleanupState::Uncertain);
            lifecycle.cu_reservation_error = Some(detail.to_owned());
        }
    })?;
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        let _ = writeln!(log, "cu-reservation-cleanup-uncertain: {detail}");
    }
    Ok(())
}

fn annotate_exit_with_reservation_uncertainty(paths: &RunPaths, detail: &str) -> Result<()> {
    let Some(mut exit) = paths.read_exit()? else {
        return Ok(());
    };
    const PREFIX: &str = "cu-reservation-cleanup-uncertain: ";
    if exit
        .reason
        .as_deref()
        .is_some_and(|reason| reason.contains(PREFIX))
    {
        return Ok(());
    }
    let note = format!("{PREFIX}{detail}");
    exit.reason = Some(match exit.reason.take() {
        Some(reason) => format!("{reason}; {note}"),
        None => note,
    });
    paths.write_exit(&exit)
}

fn finish_run(paths: &RunPaths, status: ExitStatus) -> Result<()> {
    let log_output = read_log(&paths.log)?;
    let meta = paths.modify_meta(|meta| {
        if meta.session_id.is_none() {
            meta.session_id = extract_backend_session_id(&meta.backend, &log_output);
        }
    })?;

    if meta.backend == "claude" {
        if let (Some(report_path), Some(report)) = (
            meta.report_path.as_deref(),
            extract_claude_result(&log_output),
        ) {
            fs::write(report_path, report)
                .with_context(|| format!("write claude report {}", report_path.display()))?;
        }
    }

    let report_output = meta
        .report_path
        .as_deref()
        .and_then(|path| fs::read(path).ok())
        .map(|output| String::from_utf8_lossy(&output).into_owned())
        .unwrap_or_default();
    if meta.lifecycle.is_some() {
        return finish_computer_use_round(paths, &meta, status, &log_output, &report_output);
    }
    let reason = meta.stall_reason.clone().or_else(|| {
        detect_backend_terminal_error(
            &meta.backend,
            exit_status_code(status),
            &log_output,
            &report_output,
        )
        .map(|error| format!("terminal backend error: {}", error.reason()))
    });
    paths.write_exit(&ExitRecord {
        status: exit_status_code(status),
        end_timestamp: Utc::now(),
        reason,
    })
}

fn run_computer_use_round(
    paths: &RunPaths,
    child: &mut std::process::Child,
    dispatch_started: Instant,
    first_output_timeout_secs: u64,
    prompt_writer: Option<thread::JoinHandle<()>>,
) -> Result<()> {
    let meta = paths.read_meta()?;
    let lifecycle = meta
        .lifecycle
        .as_ref()
        .context("computer-use run has no lifecycle record")?;
    let first_output_deadline = dispatch_started
        .checked_add(Duration::from_secs(first_output_timeout_secs))
        .unwrap_or_else(Instant::now);
    let round_deadline = dispatch_started
        .checked_add(Duration::from_secs(lifecycle.round_timeout_secs))
        .unwrap_or_else(Instant::now);

    loop {
        if let Some(status) = child.try_wait().context("poll backend child")? {
            if let Some(writer) = prompt_writer {
                let _ = writer.join();
            }
            return finish_run(paths, status);
        }
        if paths.read_exit()?.is_some() {
            return Ok(());
        }

        let current_meta = paths.read_meta()?;
        let current_lifecycle = current_meta
            .lifecycle
            .as_ref()
            .context("computer-use run lost its lifecycle record")?;
        remember_log_artifact(paths)?;
        let reason = current_lifecycle.termination_reason.or_else(|| {
            let has_output = fs::metadata(&paths.log)
                .map(|metadata| metadata.len() > 0)
                .unwrap_or(false);
            if !has_output && Instant::now() >= first_output_deadline {
                Some(WorkerTerminationReason::FirstOutputTimeout)
            } else if Instant::now() >= round_deadline {
                Some(WorkerTerminationReason::TaskTimeout)
            } else {
                None
            }
        });

        if let Some(reason) = reason {
            let cleanup = match request_owned_stop(paths, reason)? {
                StopAttempt::Terminated | StopAttempt::AlreadyGone => WorkerCleanupState::Complete,
                StopAttempt::Uncertain(_) => WorkerCleanupState::Uncertain,
            };
            if paths.read_exit()?.is_some() {
                if let Some(writer) = prompt_writer {
                    let _ = writer.join();
                }
                return Ok(());
            }
            let status = wait_for_child_after_stop(child, cleanup)?;
            if let Some(writer) = prompt_writer {
                let _ = writer.join();
            }
            if let Some(status) = status {
                return finish_run(paths, status);
            }
            return finish_without_child(
                paths,
                137,
                reason,
                cleanup,
                Some("the supervisor could not observe child exit"),
            );
        }
        thread::sleep(SUPERVISOR_POLL);
    }
}

fn finish_computer_use_round(
    paths: &RunPaths,
    meta: &RunMeta,
    status: ExitStatus,
    log_output: &str,
    report_output: &str,
) -> Result<()> {
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let status_code = exit_status_code(status);
    let lifecycle = meta
        .lifecycle
        .as_ref()
        .context("computer-use run has no lifecycle record")?;
    let reason = lifecycle
        .termination_reason
        .or_else(|| (status_code != 0).then_some(WorkerTerminationReason::ModelFailure));
    let cleanup = match lifecycle.cleanup {
        WorkerCleanupState::Uncertain => WorkerCleanupState::Uncertain,
        _ => WorkerCleanupState::Complete,
    };
    let outcome = computer_use_outcome(
        status_code,
        reason,
        !log_output.is_empty(),
        !report_output.is_empty(),
    );
    let terminal_error =
        detect_backend_terminal_error(&meta.backend, status_code, log_output, report_output);
    let exit_reason = reason.map(|reason| {
        computer_use_reason_text(
            reason,
            meta,
            lifecycle,
            status_code,
            terminal_error.as_ref().map(|error| error.reason()),
        )
    });
    let terminal_state = match reason {
        Some(WorkerTerminationReason::UserCancellation) => WorkerLifecycleState::Aborted,
        Some(_) if status_code != 0 => WorkerLifecycleState::Failed,
        Some(_) => WorkerLifecycleState::Failed,
        None if status_code == 0 => WorkerLifecycleState::Completed,
        None => WorkerLifecycleState::Failed,
    };
    let terminal_round = match terminal_state {
        WorkerLifecycleState::Completed => WorkerRoundState::Completed,
        WorkerLifecycleState::Aborted => WorkerRoundState::Aborted,
        _ => WorkerRoundState::Failed,
    };
    paths.modify_meta(|stored| {
        if !log_output.is_empty() && stored.first_artifact.is_none() {
            stored.first_artifact = Some(FirstArtifact {
                kind: FirstArtifactKind::LogBytes,
                appeared_at: Utc::now(),
            });
        }
        if let Some(lifecycle) = stored.lifecycle.as_mut() {
            if !lifecycle.state.is_terminal() {
                lifecycle.state = terminal_state;
                lifecycle.round = terminal_round;
            }
            lifecycle.termination_reason = reason;
            lifecycle.outcome = Some(outcome);
            lifecycle.observed_output_bytes = log_output.len() as u64;
            lifecycle.observed_report_bytes = Some(report_output.len() as u64);
            if lifecycle.cleanup != WorkerCleanupState::Uncertain {
                lifecycle.cleanup = cleanup;
            }
        }
    })?;
    paths.write_exit_once(&ExitRecord {
        status: status_code,
        end_timestamp: Utc::now(),
        reason: exit_reason,
    })?;
    Ok(())
}

fn finish_without_child(
    paths: &RunPaths,
    status: i32,
    reason: WorkerTerminationReason,
    cleanup: WorkerCleanupState,
    detail: Option<&str>,
) -> Result<()> {
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let meta = paths.read_meta()?;
    meta.lifecycle
        .as_ref()
        .context("computer-use run has no lifecycle record")?;
    let output_bytes = fs::metadata(&paths.log)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let outcome = if output_bytes > 0 {
        WorkerOutcome::Uncertain
    } else {
        WorkerOutcome::None
    };
    let detail = detail.unwrap_or("child exit was not observed");
    let text = format!(
        "{}: {}; outcome={}",
        reason.as_str(),
        detail,
        outcome.as_str()
    );
    paths.modify_meta(|stored| {
        if let Some(lifecycle) = stored.lifecycle.as_mut() {
            lifecycle.state = if reason == WorkerTerminationReason::UserCancellation {
                WorkerLifecycleState::Aborted
            } else {
                WorkerLifecycleState::Failed
            };
            lifecycle.round = if reason == WorkerTerminationReason::UserCancellation {
                WorkerRoundState::Aborted
            } else {
                WorkerRoundState::Failed
            };
            lifecycle.termination_reason = Some(reason);
            lifecycle.outcome = Some(outcome);
            lifecycle.observed_output_bytes = output_bytes;
            lifecycle.cleanup = cleanup;
        }
    })?;
    paths.write_exit_once(&ExitRecord {
        status,
        end_timestamp: Utc::now(),
        reason: Some(text),
    })?;
    Ok(())
}

fn remember_log_artifact(paths: &RunPaths) -> Result<()> {
    let metadata = fs::metadata(&paths.log)?;
    if metadata.len() == 0 {
        return Ok(());
    }
    paths.modify_meta(|meta| {
        if meta.first_artifact.is_none() {
            meta.first_artifact = Some(FirstArtifact {
                kind: FirstArtifactKind::LogBytes,
                appeared_at: Utc::now(),
            });
        }
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            lifecycle.observed_output_bytes = metadata.len();
        }
    })?;
    Ok(())
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct ProcessIdentity {
    process_group_id: i32,
    start_time_ticks: Option<u64>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum StopAttempt {
    Terminated,
    AlreadyGone,
    Uncertain(String),
}

fn process_identity(pid: u32) -> Result<ProcessIdentity> {
    if pid == 0 || pid == std::process::id() {
        bail!("refused to record invalid backend child pid {pid}");
    }
    #[cfg(unix)]
    {
        let process_group_id = unsafe { libc::getpgid(pid as libc::pid_t) };
        if process_group_id < 0 {
            return Err(std::io::Error::last_os_error())
                .context("read backend process group identity");
        }
        if process_group_id != pid as libc::pid_t {
            bail!(
                "backend child pid {pid} did not create its own process group (pgid {process_group_id})"
            );
        }
        Ok(ProcessIdentity {
            process_group_id,
            start_time_ticks: process_start_time_ticks(pid),
        })
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        bail!("owned computer-use cleanup requires a Unix host")
    }
}

fn process_start_time_ticks(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let (_, fields) = stat.rsplit_once(')')?;
        fields
            .split_whitespace()
            .nth(19)
            .and_then(|value| value.parse().ok())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
}

fn process_owner_token(pid: u32) -> Result<Option<String>> {
    #[cfg(target_os = "linux")]
    {
        let bytes = fs::read(format!("/proc/{pid}/environ"))
            .with_context(|| format!("read backend ownership environment for pid {pid}"))?;
        let prefix = format!("{OWNER_TOKEN_ENV}=");
        Ok(bytes
            .split(|byte| *byte == 0)
            .filter_map(|value| std::str::from_utf8(value).ok())
            .find_map(|value| value.strip_prefix(&prefix).map(str::to_owned)))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        bail!("owned computer-use cleanup cannot inspect process ownership on this host")
    }
}

fn validate_owned_process(meta: &RunMeta) -> StopAttempt {
    let Some(lifecycle) = meta.lifecycle.as_ref() else {
        return StopAttempt::Uncertain("run has no computer-use lifecycle record".to_owned());
    };
    let Some(pid) = meta.child_pid else {
        return StopAttempt::Uncertain("run has no recorded child pid".to_owned());
    };
    let Some(expected_group) = lifecycle.process_group_id else {
        return StopAttempt::Uncertain("run has no recorded process group".to_owned());
    };
    if pid == 0 || pid == std::process::id() || expected_group <= 0 {
        return StopAttempt::Uncertain(format!(
            "refused invalid recorded child identity pid={pid} pgid={expected_group}"
        ));
    }

    #[cfg(unix)]
    let current_group = unsafe { libc::getpgid(pid as libc::pid_t) };
    #[cfg(not(unix))]
    let current_group = -1;
    if current_group < 0 {
        return if std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            StopAttempt::AlreadyGone
        } else {
            StopAttempt::Uncertain(format!(
                "could not read process group for recorded child pid {pid}"
            ))
        };
    }
    if current_group != expected_group || current_group != pid as libc::pid_t {
        return StopAttempt::Uncertain(format!(
            "process group ownership mismatch for pid {pid}: recorded {expected_group}, current {current_group}"
        ));
    }

    if let Some(expected_start) = lifecycle.child_start_time_ticks {
        match process_start_time_ticks(pid) {
            Some(current_start) if current_start == expected_start => {}
            Some(current_start) => {
                return StopAttempt::Uncertain(format!(
                    "process start identity mismatch for pid {pid}: recorded {expected_start}, current {current_start}"
                ));
            }
            None => {
                return StopAttempt::Uncertain(format!(
                    "could not read process start identity for pid {pid}"
                ));
            }
        }
    }

    if lifecycle.ownership_token.is_empty() {
        return StopAttempt::Uncertain("run has no ownership token".to_owned());
    }
    match process_owner_token(pid) {
        Ok(Some(token)) if token == lifecycle.ownership_token => {}
        Ok(Some(_)) => {
            return StopAttempt::Uncertain(format!(
                "process ownership token mismatch for pid {pid}"
            ));
        }
        Ok(None) => {
            return StopAttempt::Uncertain(format!(
                "process pid {pid} does not carry the recorded ownership token"
            ));
        }
        Err(error) => {
            return StopAttempt::Uncertain(format!("cannot verify process ownership: {error:#}"));
        }
    }

    StopAttempt::Terminated
}

fn kill_owned_process(meta: &RunMeta) -> Result<StopAttempt> {
    let validation = validate_owned_process(meta);
    if !matches!(validation, StopAttempt::Terminated) {
        return Ok(validation);
    }
    let lifecycle = meta
        .lifecycle
        .as_ref()
        .context("run has no computer-use lifecycle record")?;
    let group = lifecycle
        .process_group_id
        .context("run has no recorded process group")?;
    #[cfg(unix)]
    {
        let own_group = unsafe { libc::getpgrp() };
        if group <= 0 || group == own_group || group == std::process::id() as libc::pid_t {
            bail!("refused to kill unsafe process group {group}");
        }
        let result = unsafe { libc::kill(-group, libc::SIGKILL) };
        if result == 0 {
            Ok(StopAttempt::Terminated)
        } else {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(StopAttempt::AlreadyGone)
            } else {
                Err(error).context("kill owned computer-use process group")
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = group;
        bail!("owned computer-use cleanup requires a Unix host")
    }
}

fn kill_recorded_process_group(meta: &RunMeta) -> Result<StopAttempt> {
    let lifecycle = meta
        .lifecycle
        .as_ref()
        .context("run has no computer-use lifecycle record")?;
    let group = lifecycle
        .process_group_id
        .context("run has no recorded process group")?;
    #[cfg(unix)]
    {
        let own_group = unsafe { libc::getpgrp() };
        if group <= 0 || group == own_group || group == std::process::id() as libc::pid_t {
            bail!("refused to kill unsafe orphaned process group {group}");
        }
        let present = unsafe { libc::kill(-group, 0) };
        if present == -1 {
            let error = std::io::Error::last_os_error();
            return if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(StopAttempt::AlreadyGone)
            } else {
                Err(error).context("check orphaned computer-use process group")
            };
        }
        let result = unsafe { libc::kill(-group, libc::SIGKILL) };
        if result == 0 {
            Ok(StopAttempt::Terminated)
        } else {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(StopAttempt::AlreadyGone)
            } else {
                Err(error).context("kill orphaned computer-use process group")
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = group;
        bail!("orphaned computer-use cleanup requires a Unix host")
    }
}

fn request_owned_stop(paths: &RunPaths, reason: WorkerTerminationReason) -> Result<StopAttempt> {
    if paths.read_exit()?.is_some() {
        return Ok(StopAttempt::AlreadyGone);
    }
    paths.modify_meta(|stored| {
        if let Some(lifecycle) = stored.lifecycle.as_mut() {
            if !lifecycle.state.is_terminal() {
                lifecycle.state = WorkerLifecycleState::Stopping;
                lifecycle.round = WorkerRoundState::Stopping;
                lifecycle.termination_reason = Some(reason);
                lifecycle.cleanup = WorkerCleanupState::Pending;
            }
        }
    })?;
    let latest = paths.read_meta()?;
    if paths.read_exit()?.is_some() {
        return Ok(StopAttempt::AlreadyGone);
    }
    let attempt = kill_owned_process(&latest)?;
    if let StopAttempt::Uncertain(detail) = &attempt {
        paths.modify_meta(|stored| {
            if let Some(lifecycle) = stored.lifecycle.as_mut() {
                lifecycle.state = WorkerLifecycleState::Failed;
                lifecycle.round = WorkerRoundState::Failed;
                lifecycle.termination_reason = Some(WorkerTerminationReason::OwnershipMismatch);
                lifecycle.outcome = Some(WorkerOutcome::Uncertain);
                lifecycle.cleanup = WorkerCleanupState::Uncertain;
            }
        })?;
        finish_without_child(
            paths,
            125,
            WorkerTerminationReason::OwnershipMismatch,
            WorkerCleanupState::Uncertain,
            Some(detail),
        )?;
    }
    Ok(attempt)
}

fn wait_for_child_after_stop(
    child: &mut std::process::Child,
    cleanup: WorkerCleanupState,
) -> Result<Option<ExitStatus>> {
    let deadline = Instant::now() + CLEANUP_WAIT;
    loop {
        if let Some(status) = child.try_wait().context("poll stopped backend child")? {
            return Ok(Some(status));
        }
        if Instant::now() >= deadline {
            if cleanup == WorkerCleanupState::Complete {
                let _ = child.kill();
                return child
                    .wait()
                    .map(Some)
                    .context("wait for stopped backend child");
            }
            return Ok(None);
        }
        thread::sleep(SUPERVISOR_POLL);
    }
}

/// Cancel one computer-use worker only after its process-group identity is
/// proven to match the durable handle record.
pub fn cancel_computer_use_run(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    if meta.lifecycle.is_none() {
        bail!("refused: cancel is only supported for computer-use workers");
    }
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let attempt = request_owned_stop(paths, WorkerTerminationReason::UserCancellation)?;
    let cleanup = match &attempt {
        StopAttempt::Terminated | StopAttempt::AlreadyGone => WorkerCleanupState::Complete,
        StopAttempt::Uncertain(detail) => {
            bail!("refused: {}; no process was killed", detail);
        }
    };

    let deadline = Instant::now() + CLEANUP_WAIT;
    while paths.read_exit()?.is_none() && Instant::now() < deadline {
        thread::sleep(SUPERVISOR_POLL);
    }
    if paths.read_exit()?.is_none() {
        finish_without_child(
            paths,
            137,
            WorkerTerminationReason::UserCancellation,
            cleanup,
            Some("cancellation did not observe a terminal supervisor record"),
        )?;
    }
    Ok(())
}

/// Reconcile a computer-use run whose supervisor disappeared before all
/// child and reservation cleanup was recorded. Recorded identities are checked
/// before cleanup.
pub fn reconcile_orphaned_computer_use_run(paths: &RunPaths) -> Result<Option<ExitRecord>> {
    let meta = paths.read_meta()?;
    let Some(lifecycle) = meta.lifecycle.as_ref() else {
        return Ok(None);
    };
    if paths.read_exit()?.is_some() {
        let supervisor_alive = lifecycle
            .supervisor_pid
            .zip(lifecycle.supervisor_start_time_ticks)
            .is_some_and(|(pid, start)| process_start_time_ticks(pid) == Some(start));
        if !supervisor_alive {
            let reservation_error = release_recorded_reservation(paths)
                .err()
                .map(|error| format!("{error:#}"));
            if let Some(detail) = reservation_error {
                annotate_exit_with_reservation_uncertainty(paths, &detail)?;
            }
        }
        return paths.read_exit();
    }
    let Some(supervisor_pid) = lifecycle.supervisor_pid else {
        return Ok(None);
    };
    let Some(supervisor_start) = lifecycle.supervisor_start_time_ticks else {
        return Ok(None);
    };
    let supervisor_alive = process_start_time_ticks(supervisor_pid) == Some(supervisor_start);
    if supervisor_alive {
        return Ok(None);
    }

    let reservation_error = release_recorded_reservation(paths)
        .err()
        .map(|error| format!("{error:#}"));
    let cleanup = match kill_owned_process(&meta)? {
        StopAttempt::Terminated => WorkerCleanupState::Complete,
        StopAttempt::AlreadyGone => match kill_recorded_process_group(&meta)? {
            StopAttempt::Uncertain(_) => WorkerCleanupState::Uncertain,
            StopAttempt::Terminated | StopAttempt::AlreadyGone => WorkerCleanupState::Complete,
        },
        StopAttempt::Uncertain(_) => WorkerCleanupState::Uncertain,
    };
    finish_without_child(
        paths,
        137,
        WorkerTerminationReason::SupervisorCrash,
        cleanup,
        Some("supervisor disappeared before writing an exit record"),
    )?;
    if let Some(detail) = reservation_error {
        annotate_exit_with_reservation_uncertainty(paths, &detail)?;
    }
    paths.read_exit()
}

fn finish_startup_failure(paths: &RunPaths, error: &anyhow::Error) -> Result<()> {
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let reason = format!("failed-startup: {error:#}");
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        let _ = writeln!(log, "{reason}");
    }
    if paths.read_meta()?.lifecycle.is_some() {
        paths.modify_meta(|meta| {
            if let Some(lifecycle) = meta.lifecycle.as_mut() {
                lifecycle.state = WorkerLifecycleState::Failed;
                lifecycle.round = WorkerRoundState::Failed;
                lifecycle.termination_reason = Some(WorkerTerminationReason::FailedStartup);
                lifecycle.outcome = Some(WorkerOutcome::None);
                lifecycle.cleanup = WorkerCleanupState::Complete;
            }
        })?;
    }
    paths.write_exit_once(&ExitRecord {
        status: 1,
        end_timestamp: Utc::now(),
        reason: Some(reason),
    })?;
    Ok(())
}

fn computer_use_outcome(
    status: i32,
    reason: Option<WorkerTerminationReason>,
    has_output: bool,
    has_report: bool,
) -> WorkerOutcome {
    if status == 0 && reason.is_none() {
        return WorkerOutcome::Complete;
    }
    if !has_output && !has_report {
        return WorkerOutcome::None;
    }
    match reason {
        Some(
            WorkerTerminationReason::FirstOutputTimeout
            | WorkerTerminationReason::UserCancellation
            | WorkerTerminationReason::TaskTimeout
            | WorkerTerminationReason::SupervisorCrash,
        ) => WorkerOutcome::Uncertain,
        _ => WorkerOutcome::Partial,
    }
}

fn computer_use_reason_text(
    reason: WorkerTerminationReason,
    meta: &RunMeta,
    lifecycle: &ComputerUseLifecycle,
    status: i32,
    terminal_error: Option<String>,
) -> String {
    let detail = match reason {
        WorkerTerminationReason::FirstOutputTimeout => format!(
            "no backend artifact by {}",
            meta.first_output_deadline.to_rfc3339()
        ),
        WorkerTerminationReason::UserCancellation => "cancelled by handle".to_owned(),
        WorkerTerminationReason::TaskTimeout => format!(
            "round deadline {} elapsed",
            lifecycle.round_deadline.to_rfc3339()
        ),
        WorkerTerminationReason::ModelFailure => terminal_error
            .map(|error| format!("status {status}; terminal backend error: {error}"))
            .unwrap_or_else(|| format!("backend exited with status {status}")),
        WorkerTerminationReason::FailedStartup => "backend did not start".to_owned(),
        WorkerTerminationReason::SupervisorCrash => "supervisor disappeared".to_owned(),
        WorkerTerminationReason::OwnershipMismatch => {
            "recorded process identity was not found".to_owned()
        }
        WorkerTerminationReason::ReservationUnavailable => {
            "CU reservation could not be acquired".to_owned()
        }
        WorkerTerminationReason::StaleSession => {
            "CU session ownership could not be proven".to_owned()
        }
    };
    format!("{}: {detail}", reason.as_str())
}

/// Kill a backend child and any descendants in the session it owns.
pub fn kill_child(pid: u32) -> Result<()> {
    if pid == 0 || pid == std::process::id() {
        bail!("refused to kill invalid backend child pid {pid}");
    }

    #[cfg(unix)]
    {
        let process_group = -(pid as libc::pid_t);
        let result = unsafe { libc::kill(process_group, libc::SIGKILL) };
        if result == 0 {
            return Ok(());
        }

        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error).context("kill backend process group");
        }

        let result = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        if result == -1 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error).context("kill backend child");
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let _ = pid;
        bail!("killing detached backend sessions requires a Unix host")
    }
}

fn extract_backend_session_id(backend: &str, output: &str) -> Option<String> {
    match backend {
        "claude" => extract_claude_session_id(output),
        "codex" => extract_codex_session_id(output),
        "opencode" => extract_opencode_session_id(output),
        _ => None,
    }
}

fn extract_opencode_session_id(output: &str) -> Option<String> {
    for marker in ["session id:", "session_id:", "sessionID:"] {
        if let Some(id) = output.lines().find_map(|line| {
            let value = line.trim().strip_prefix(marker)?.trim();
            valid_session_token(value).then(|| value.to_owned())
        }) {
            return Some(id);
        }
    }

    for marker in ["\"session_id\":\"", "\"sessionID\":\""] {
        if let Some(start) = output.find(marker) {
            let value = &output[start + marker.len()..];
            let value = value.split('"').next().unwrap_or_default();
            if valid_session_token(value) {
                return Some(value.to_owned());
            }
        }
    }
    None
}

fn valid_session_token(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_whitespace)
}

fn read_log(path: &Path) -> Result<String> {
    let output = fs::read(path).with_context(|| format!("read log {}", path.display()))?;
    Ok(String::from_utf8_lossy(&output).into_owned())
}

fn paths_for_directory(run_dir: &Path) -> Result<RunPaths> {
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("run directory has no valid handle")?;
    RunStore::new(
        run_dir
            .parent()
            .and_then(Path::parent)
            .context("run directory is not below a runs directory")?,
    )
    .paths(handle)
}

fn install_new_session(command: &mut Command, parent_death_kill: bool) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let supervisor_pid = std::process::id() as libc::pid_t;

        // `pre_exec` is the child-side hook: no backend code runs before the
        // session boundary is established.
        unsafe {
            command.pre_exec(move || {
                if libc::setsid() == -1 {
                    Err(std::io::Error::last_os_error())
                } else if parent_death_kill {
                    #[cfg(target_os = "linux")]
                    {
                        if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1 {
                            return Err(std::io::Error::last_os_error());
                        }
                        if libc::getppid() != supervisor_pid {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "supervisor disappeared before backend startup",
                            ));
                        }
                    }
                    Ok(())
                } else {
                    Ok(())
                }
            });
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = command;
        let _ = parent_death_kill;
        bail!("detached backend sessions require a Unix host")
    }
}

fn exit_status_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        128 + status.signal().unwrap_or(1)
    }
    #[cfg(not(unix))]
    {
        1
    }
}

/// Record failures in the intermediate process so a malformed run does not
/// remain indistinguishable from a backend that is still working.
pub fn record_supervisor_failure(run_dir: &Path, error: &anyhow::Error) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    if paths.read_meta()?.lifecycle.is_some() {
        return finish_startup_failure(&paths, error);
    }
    let reason = format!("supervisor failure: {error:#}");
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        let _ = writeln!(log, "{reason}");
    }
    paths.write_exit_once(&ExitRecord {
        status: 1,
        end_timestamp: Utc::now(),
        reason: Some(reason),
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_token_extraction_requires_an_explicit_opencode_label() {
        assert_eq!(
            extract_opencode_session_id("reasoning id: not-a-session\nsessionID: abc-123\n"),
            Some("abc-123".to_owned())
        );
        assert_eq!(extract_opencode_session_id("message id: abc-123"), None);
    }

    #[test]
    fn backend_session_extraction_reads_claude_stream_json() {
        let id = "00000000-0000-4000-8000-000000000001";
        let output = format!("{{\"type\":\"result\",\"session_id\":\"{id}\"}}\n");
        assert_eq!(
            extract_backend_session_id("claude", &output),
            Some(id.to_owned())
        );
    }
}
