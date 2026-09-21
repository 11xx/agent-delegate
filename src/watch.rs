use anyhow::{bail, Context, Result};
use chrono::Utc;
#[cfg(target_os = "linux")]
use std::ffi::CString;
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::{Command, Stdio};
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::time::Duration;

use crate::process::spawn_completion_watcher;
use crate::status::is_process_alive;
use crate::store::{
    CompletionWatch, CompletionWatchState, ExitRecord, RunPaths, COMPLETION_WATCH_VERSION,
};

#[cfg(target_os = "linux")]
const WATCH_RECONNECT_DELAY: Duration = Duration::from_millis(50);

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
        if matches!(
            existing.state,
            CompletionWatchState::Queued | CompletionWatchState::Delivered
        ) {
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
                delivered_at: None,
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
                if matches!(
                    existing.state,
                    CompletionWatchState::Queued | CompletionWatchState::Delivered
                ) {
                    return Ok(WatchArmResult::Existing(existing));
                }
                if !rearm {
                    bail!(
                        "completion watch for {} is {}; use --rearm only after checking its persisted state",
                        paths.handle,
                        existing.state.as_str()
                    );
                }
                if existing
                    .watcher_pid
                    .is_some_and(is_process_alive)
                {
                    bail!(
                        "completion watch for {} is still armed by watcher pid {}; refusing a duplicate",
                        paths.handle,
                        existing.watcher_pid.expect("watcher pid was checked")
                    );
                }
                let delivery_uncertain = existing.delivery_uncertain
                    || matches!(existing.state, CompletionWatchState::Notifying | CompletionWatchState::Uncertain);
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
                    delivered_at: None,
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

    let exit = match wait_for_exit(&paths) {
        Ok(exit) => exit,
        Err(error) => {
            record_watch_failure(
                &paths,
                attempt,
                &format!("filesystem watcher failed: {error:#}"),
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
            record_watch_failure(&paths, attempt, &format!("Codex queue failed: {error:#}"))?;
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
        CompletionWatchState::Delivered => "delivered",
        CompletionWatchState::Failed => "failed; explicit rearm required",
        CompletionWatchState::Uncertain => "uncertain; explicit rearm required",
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
    let output = Command::new("codex")
        .args(["queue", "--help"])
        .stdin(Stdio::null())
        .output()
        .map_err(|error| {
            anyhow::anyhow!(
                "Codex completion notification unsupported: cannot run `codex queue --help`: {error}"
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
            CompletionWatchState::Queued | CompletionWatchState::Delivered => Ok(None),
            CompletionWatchState::Notifying
            | CompletionWatchState::Failed
            | CompletionWatchState::Uncertain => Ok(None),
        }
    })
}

fn enqueue_codex(thread: &str, message: &str) -> Result<()> {
    let output = Command::new("codex")
        .args(["queue", "--thread", thread, "--message", message])
        .stdin(Stdio::null())
        .output()
        .context("run Codex completion queue")?;
    if output.status.success() {
        return Ok(());
    }
    bail!("codex queue exited with {}", output.status)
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

fn record_watch_failure(paths: &RunPaths, attempt: u32, detail: &str) -> Result<()> {
    paths.with_watch_lock(|| {
        let mut watch = paths
            .read_completion_watch()?
            .context("completion watch disappeared while recording failure")?;
        if watch.attempt != attempt {
            return Ok(());
        }
        if watch.state == CompletionWatchState::Queued
            || watch.state == CompletionWatchState::Delivered
        {
            return Ok(());
        }
        watch.state = CompletionWatchState::Failed;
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

fn wait_for_exit(paths: &RunPaths) -> Result<ExitRecord> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = paths;
        bail!("completion watching requires Linux inotify support")
    }

    #[cfg(target_os = "linux")]
    loop {
        let monitor = InotifyMonitor::new(&paths.dir)?;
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
