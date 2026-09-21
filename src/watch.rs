use anyhow::{bail, Context, Result};
use chrono::Utc;
use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::process::spawn_completion_watcher;
use crate::status::is_process_alive;
use crate::store::{
    CompletionWatch, CompletionWatchState, ExitRecord, RunPaths, COMPLETION_WATCH_VERSION,
};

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

/// The result of arming a completion watcher. Existing terminal notification
/// state is returned without starting another watcher.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum WatchArmResult {
    Armed(CompletionWatch),
    Existing(CompletionWatch),
}

/// Arm one explicit Codex parent notification and detach its filesystem
/// watcher. The lock covers both the durable arm and child creation so two
/// concurrent callers cannot create duplicate watchers.
pub fn arm_completion_watch(
    paths: &RunPaths,
    notify_codex: &str,
    rearm: bool,
) -> Result<WatchArmResult> {
    validate_codex_thread(notify_codex)?;

    if let Some(existing) = paths.read_completion_watch()? {
        if existing.notify_codex != notify_codex {
            bail!(
                "run {} already has a completion watch for Codex thread {:?}",
                paths.handle,
                existing.notify_codex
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
                notify_codex: notify_codex.to_owned(),
                state: CompletionWatchState::Armed,
                armed_at: Utc::now(),
                watcher_pid: None,
                terminal_status: None,
                terminal_end_timestamp: None,
                queued_at: None,
                error: None,
                attempt: 1,
                delivery_uncertain: false,
            },
            Some(existing) => {
                if existing.notify_codex != notify_codex {
                    bail!(
                        "run {} already has a completion watch for Codex thread {:?}",
                        paths.handle,
                        existing.notify_codex
                    );
                }
                if existing.state == CompletionWatchState::Queued {
                    return Ok(WatchArmResult::Existing(existing));
                }
                if let Some(pid) = existing.watcher_pid.filter(|pid| is_process_alive(*pid)) {
                    bail!(
                        "completion watch for {} is still held by watcher pid {pid}; refusing a duplicate",
                        paths.handle
                    );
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
                    notify_codex: notify_codex.to_owned(),
                    state: CompletionWatchState::Armed,
                    armed_at: Utc::now(),
                    watcher_pid: None,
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
                watch.state = CompletionWatchState::Failed;
                watch.error = Some("could not start detached watcher".to_owned());
                paths.write_completion_watch_locked(&watch)?;
                return Err(error);
            }
        };
        watch.watcher_pid = Some(watcher_pid);
        paths.write_completion_watch_locked(&watch)?;
        if let Err(error) = await_watcher_ready(paths, watch.attempt) {
            watch.state = CompletionWatchState::Failed;
            watch.error = Some(format!("{error:#}"));
            watch.watcher_pid = None;
            paths.write_completion_watch_locked(&watch)?;
            return Err(error);
        }
        Ok(WatchArmResult::Armed(watch))
    })
}

/// Run the detached watcher for one attempt. Only the exit record is a
/// terminal input; process state, cwd and harness registry observations are
/// intentionally outside this path.
pub fn run_completion_watcher(run_dir: &Path, attempt: u32) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let watch = paths
        .read_completion_watch()?
        .context("completion watcher has no persisted watch")?;
    if watch.attempt != attempt {
        return Ok(());
    }

    let exit = match wait_for_exit(&paths, attempt) {
        Ok(exit) => exit,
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

    let notify_codex = match begin_notification(&paths, attempt, &exit)? {
        Some(thread) => thread,
        None => return Ok(()),
    };
    let message = completion_notification_message(&paths.handle, exit.status);
    match enqueue_codex(&notify_codex, &message) {
        Ok(()) => record_queued(&paths, attempt, &exit),
        Err(error) => {
            // A queue command that fails after it was invoked may still have
            // been accepted, so the attempt is retained as uncertain.
            record_watch_failure(
                &paths,
                attempt,
                &format!("Codex queue failed: {error:#}"),
                DeliveryOutcome::Uncertain,
            )?;
            Err(error)
        }
    }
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
        "state={} notify-codex={} attempt={} delivery={delivery}",
        watch.state.as_str(),
        watch.notify_codex,
        watch.attempt
    );
    if let Some(status) = watch.terminal_status {
        result.push_str(&format!(" terminal-status={status}"));
    }
    if let Some(pid) = watch.watcher_pid {
        result.push_str(&format!(" watcher-pid={pid}"));
    }
    if watch.delivery_uncertain {
        result.push_str(" prior-uncertainty=true");
    }
    if let Some(error) = &watch.error {
        result.push_str(&format!(" error={error}"));
    }
    result
}

/// Keep the notification metadata-only and stable for parent-side parsing.
pub fn completion_notification_message(handle: &str, status: i32) -> String {
    format!("agent-delegate completion: handle={handle} status={status}")
}

fn validate_codex_thread(thread: &str) -> Result<()> {
    if thread.trim().is_empty() {
        bail!("--notify-codex requires a non-empty Codex thread target");
    }
    if thread.contains('\0') {
        bail!("--notify-codex must not contain a NUL byte");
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

fn begin_notification(paths: &RunPaths, attempt: u32, exit: &ExitRecord) -> Result<Option<String>> {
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
                Ok(Some(watch.notify_codex))
            }
            CompletionWatchState::Queued
            | CompletionWatchState::Notifying
            | CompletionWatchState::Failed => Ok(None),
        }
    })
}

fn enqueue_codex(thread: &str, message: &str) -> Result<()> {
    let mut command = Command::new("codex");
    command.args(["queue", "--thread", thread, "--message", message]);
    let output =
        bounded_output(command, CODEX_QUEUE_TIMEOUT).context("run Codex completion queue")?;
    if output.status.success() {
        return Ok(());
    }
    bail!("codex queue exited with {}", output.status)
}

/// Run one external command to completion under a deadline, so a hung CLI
/// becomes a reported outcome instead of an unbounded wait.
fn bounded_output(mut command: Command, timeout: Duration) -> Result<Output> {
    let started = Instant::now();
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start command")?;
    loop {
        match child.try_wait().context("read command status")? {
            Some(_) => return child.wait_with_output().context("collect command output"),
            None if started.elapsed() >= timeout => {
                terminate(&mut child);
                bail!("command did not finish within {timeout:?}")
            }
            None => thread::sleep(WATCHER_POLL_INTERVAL),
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
        watch.watcher_pid = None;
        paths.write_completion_watch_locked(&watch)
    })
}

/// Whether a failed attempt can have left a message with Codex.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum DeliveryOutcome {
    NothingSent,
    Uncertain,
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
        watch.watcher_pid = None;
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
/// subscribed, or once it knows it cannot subscribe. `watch` reports an armed
/// contract only after reading it, so an armed result means a live
/// subscription rather than a spawned process.
fn ready_marker(paths: &RunPaths) -> PathBuf {
    paths.dir.join(READY_MARKER)
}

fn announce_watcher(paths: &RunPaths, attempt: u32, outcome: Result<(), &str>) -> Result<()> {
    let line = match outcome {
        Ok(()) => format!("{attempt} ready\n"),
        Err(detail) => format!("{attempt} failed: {detail}\n"),
    };
    let marker = ready_marker(paths);
    let temporary = marker.with_extension(format!("tmp-{}", std::process::id()));
    fs::write(&temporary, line).with_context(|| {
        format!(
            "publish completion watcher readiness {}",
            temporary.display()
        )
    })?;
    fs::rename(&temporary, &marker)
        .with_context(|| format!("publish completion watcher readiness {}", marker.display()))
}

fn await_watcher_ready(paths: &RunPaths, attempt: u32) -> Result<()> {
    let marker = ready_marker(paths);
    let started = Instant::now();
    loop {
        if let Ok(published) = fs::read_to_string(&marker) {
            if let Some(detail) = published.trim().strip_prefix(&format!("{attempt} ")) {
                if detail == "ready" {
                    return Ok(());
                }
                bail!("completion watcher could not subscribe: {detail}");
            }
        }
        if started.elapsed() >= WATCHER_READY_TIMEOUT {
            bail!("completion watcher did not confirm a subscription within {WATCHER_READY_TIMEOUT:?}")
        }
        thread::sleep(WATCHER_POLL_INTERVAL);
    }
}

fn wait_for_exit(paths: &RunPaths, attempt: u32) -> Result<ExitRecord> {
    #[cfg(not(target_os = "linux"))]
    {
        let detail = "completion watching requires Linux inotify support";
        announce_watcher(paths, attempt, Err(detail))?;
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
                    announce_watcher(paths, attempt, Err(&format!("{error:#}")))?;
                }
                return Err(error);
            }
        };
        if !announced {
            announce_watcher(paths, attempt, Ok(()))?;
            announced = true;
        }
        if let Some(exit) = paths.read_exit()? {
            return Ok(exit);
        }
        match monitor.wait_for_change(paths) {
            Ok(Some(exit)) => return Ok(exit),
            Ok(None) => thread::sleep(WATCH_RECONNECT_DELAY),
            Err(error) => {
                if let Some(exit) = paths.read_exit()? {
                    return Ok(exit);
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

    fn wait_for_change(&self, paths: &RunPaths) -> Result<Option<ExitRecord>> {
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
                return Ok(Some(exit));
            }
            if reconnect {
                return Ok(None);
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
    fn notification_contains_only_handle_and_terminal_status() {
        let message = completion_notification_message("run-123", 7);
        assert_eq!(
            message,
            "agent-delegate completion: handle=run-123 status=7"
        );
        assert!(!message.contains("reason"));
        assert!(!message.contains("prompt"));
    }
}
