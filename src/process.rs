#[cfg(test)]
#[path = "../tests/common/executable.rs"]
mod executable;
use anyhow::{bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{ChildStdout, Command, ExitStatus, Stdio};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::capacity;
use crate::cu::{self, BoundaryError, Reservation};
use crate::memory;
use crate::store::{
    with_computer_use_context, without_computer_use_context, CancelCommand, CancelSignal,
    ComputerUseContext, ComputerUseLifecycle, ExitRecord, FirstArtifact, FirstArtifactKind,
    PlaygroundResource, PlaygroundRetention, PlaygroundState, RunMeta, RunPaths, RunStore,
    WorkerCleanupState, WorkerLifecycleState, WorkerOutcome, WorkerRoundState,
    WorkerTerminationReason,
};
use crate::terminal::detect_backend_terminal_error;
use crate::{extract_antigravity_session_id, extract_claude_session_id, extract_codex_session_id};
use chrono::Utc;
use serde_json::json;

const OWNER_TOKEN_ENV: &str = "AGENT_DELEGATE_WORKER_OWNER";
const CLEANUP_WAIT: Duration = Duration::from_secs(5);
const SUPERVISOR_POLL: Duration = Duration::from_millis(20);
const PLAYGROUND_OWNER_TOKEN_ENV: &str = "AGENT_DELEGATE_PLAYGROUND_OWNER";
const PLAYGROUND_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const PLAYGROUND_READINESS_TIMEOUT: Duration = Duration::from_secs(5);
const PLAYGROUND_READINESS_POLL: Duration = Duration::from_millis(50);

/// The run-directory file holding the identity of the scope generation a
/// launch's helper runs in.
const SCOPE_IDENTITY: &str = "scope-identity";

#[derive(serde::Deserialize, serde::Serialize)]
struct ScopeChild {
    pid: u32,
    cgroup: String,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct ScopeStatus {
    status: i32,
    oom_kill: u64,
    #[serde(default)]
    oom_kill_observed: bool,
}

pub fn run_scope_exec(run_dir: &Path) -> Result<i32> {
    use std::os::unix::process::CommandExt;
    lower_inherited_oom_score();
    let paths = paths_for_directory(run_dir)?;
    let _admission = crate::admission::scope_owner(&paths)?;
    let meta = paths.read_meta()?;
    let cgroup = fs::read_to_string("/proc/self/cgroup")?
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .context("scoped process has no unified cgroup")?
        .to_owned();
    let memory = meta
        .memory
        .as_ref()
        .context("scoped run has no memory budget")?;
    let path = Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/'));
    let actual = fs::read_to_string(path.join("memory.max"))?;
    let swap = fs::read_to_string(path.join("memory.swap.max"))?;
    let parent = fs::read_to_string(
        path.parent()
            .context("scope has no parent slice")?
            .join("memory.max"),
    )?;
    if actual.trim() != memory.requested_bytes.to_string()
        || swap.trim() != "0"
        || parent.trim() != memory.total_bytes.to_string()
    {
        anyhow::bail!("scoped memory and swap limits do not match the requested budgets");
    }
    if let Some(quota) = memory.cpu_quota {
        memory::verify_cpu_quota(&path, quota.percent)?;
    }
    let effective_bytes = memory::effective_limit(Path::new("/sys/fs/cgroup"), &path);
    paths.modify_meta(|meta| {
        if let Some(memory) = meta.memory.as_mut() {
            memory.applied = true;
            memory.cgroup = Some(cgroup.clone());
            memory.effective_bytes = effective_bytes;
            if let Some(quota) = memory.cpu_quota.as_mut() {
                quota.enforced = Some(true);
            }
        }
    })?;
    // The identity of this generation of the scope, recorded before any
    // backend starts and before the cgroup is announced, so recovery acts on
    // no other scope of the same name.
    let identity = {
        use std::os::unix::fs::MetadataExt;
        let found = fs::metadata(&path)?;
        memory::ScopeIdentity {
            dev: found.dev(),
            ino: found.ino(),
        }
    };
    let identity_file = paths.dir.join(SCOPE_IDENTITY);
    let staging = paths
        .dir
        .join(format!(".{SCOPE_IDENTITY}.tmp-{}", std::process::id()));
    fs::write(&staging, serde_json::to_vec(&identity)?)?;
    fs::rename(&staging, &identity_file)?;
    // Publish atomically: the supervisor may poll the file at any time, and
    // an empty or partial read must never look like the scope's cgroup.
    let cgroup_file = paths.dir.join("scope-cgroup");
    let staging = paths
        .dir
        .join(format!(".scope-cgroup.tmp-{}", std::process::id()));
    fs::write(&staging, &cgroup)?;
    fs::rename(&staging, &cgroup_file)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !paths.dir.join("scope-ready").exists() {
        if Instant::now() >= deadline {
            bail!("supervisor did not attach memory event monitor");
        }
        thread::sleep(Duration::from_millis(2));
    }
    let mut events = fs::File::open(path.join("memory.events")).ok();
    let initial_count = events.as_mut().and_then(read_oom_kill);
    let initial_oom = initial_count.unwrap_or(0);
    let mut oom_kill_observed = initial_count.is_some();
    let mut command = Command::new(&meta.program);
    command
        .args(&meta.argv)
        .current_dir(&meta.cwd)
        .process_group(0);
    scrub_launch_quota_env(&mut command);
    // The helper shares the scope's memory limit and records its OOM kills, so
    // the kernel must pick any backend process over it.
    unsafe {
        command.pre_exec(|| {
            let fd = libc::open(
                c"/proc/self/oom_score_adj".as_ptr(),
                libc::O_WRONLY | libc::O_CLOEXEC,
            );
            if fd >= 0 {
                libc::write(fd, b"1000".as_ptr().cast(), 4);
                libc::close(fd);
            }
            Ok(())
        });
    }
    if meta.lifecycle.is_some() {
        let helper_pid = std::process::id() as libc::pid_t;
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != helper_pid {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "scope helper disappeared",
                    ));
                }
                Ok(())
            });
        }
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            fs::write(paths.dir.join("scope-error"), error.to_string())?;
            return Err(error).with_context(|| format!("spawn backend {}", meta.program));
        }
    };
    fs::write(
        paths.dir.join("scope-child.json"),
        serde_json::to_vec(&ScopeChild {
            pid: child.id(),
            cgroup: cgroup.clone(),
        })?,
    )?;
    let (status, oom_kill) = match events.as_mut() {
        Some(events) => loop {
            if let Some(status) = child.try_wait()? {
                let count = read_oom_kill(events);
                oom_kill_observed |= count.is_some();
                let kills = count.unwrap_or(initial_oom);
                if kills > initial_oom {
                    // The kernel killed a process in this scope. A memory
                    // limit is the run's cause of death even when the backend
                    // itself exited first or was cancelled at the same time.
                    break (137, kills);
                }
                break (exit_status_code(status), kills);
            }
            let count = read_oom_kill(events);
            oom_kill_observed |= count.is_some();
            let kills = count.unwrap_or(initial_oom);
            if kills > initial_oom {
                // A killed descendant cannot leave the backend waiting on a
                // live-looking scope. Signal before reaping: the process
                // group id only stays ours while the leader is unreaped.
                let group = child.id() as libc::pid_t;
                unsafe { libc::kill(-group, libc::SIGKILL) };
                let _ = child.wait();
                break (137, kills);
            }
            thread::sleep(Duration::from_millis(5));
        },
        None => (exit_status_code(child.wait()?), 0),
    };
    fs::write(
        paths.dir.join("scope-status"),
        serde_json::to_vec(&ScopeStatus {
            status,
            oom_kill,
            oom_kill_observed,
        })?,
    )?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while !paths.dir.join("scope-release").exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    Ok(status)
}

/// A helper launched from inside another run's backend inherits that backend's
/// oom_score_adj of 1000. Tied with its own backend, the helper is the larger
/// process and the kernel kills it first, so it takes the default score of 0.
/// The kernel refuses only a score below one a privileged ancestor set.
fn lower_inherited_oom_score() {
    let inherited = fs::read_to_string("/proc/self/oom_score_adj")
        .ok()
        .and_then(|score| score.trim().parse::<i32>().ok());
    if inherited.is_some_and(|score| score > 0) {
        let _ = fs::write("/proc/self/oom_score_adj", "0");
    }
}

struct MemoryMonitor {
    stop: Arc<AtomicBool>,
    count: Arc<AtomicU64>,
    observed: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
    unit: String,
}

impl MemoryMonitor {
    fn start(cgroup: String, unit: String) -> Result<Self> {
        let path = Path::new("/sys/fs/cgroup")
            .join(cgroup.trim_start_matches('/'))
            .join("memory.events");
        let mut events =
            fs::File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let stop = Arc::new(AtomicBool::new(false));
        let count = Arc::new(AtomicU64::new(0));
        let observed = Arc::new(AtomicBool::new(false));
        let thread_observed = Arc::clone(&observed);
        let thread_stop = Arc::clone(&stop);
        let thread_count = Arc::clone(&count);
        let thread = thread::spawn(move || {
            while !thread_stop.load(Ordering::Acquire) {
                if let Some(value) = read_oom_kill(&mut events) {
                    thread_observed.store(true, Ordering::Release);
                    thread_count.fetch_max(value, Ordering::AcqRel);
                }
                thread::sleep(Duration::from_millis(5));
            }
            if let Some(value) = read_oom_kill(&mut events) {
                thread_observed.store(true, Ordering::Release);
                thread_count.fetch_max(value, Ordering::AcqRel);
            }
        });
        Ok(Self {
            stop,
            count,
            observed,
            thread: Some(thread),
            unit,
        })
    }

    fn finish(&mut self, paths: &RunPaths) -> Result<()> {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        let count = self.count.load(Ordering::Acquire).max(
            fs::read(paths.dir.join("scope-status"))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<ScopeStatus>(&bytes).ok())
                .map_or(0, |status| status.oom_kill),
        );
        paths.modify_meta(|meta| {
            if let Some(memory) = meta.memory.as_mut() {
                memory.oom_kill = count;
                memory.oom_kill_observed = self.observed.load(Ordering::Acquire);
            }
        })?;
        fs::write(paths.dir.join("scope-release"), b"release")?;
        Ok(())
    }
}

fn wait_for_scope_status(paths: &RunPaths, child: &mut std::process::Child) -> Result<()> {
    let deadline = Instant::now() + CLEANUP_WAIT;
    while !paths.dir.join("scope-status").exists() {
        if child.try_wait()?.is_some() || Instant::now() >= deadline {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn scoped_status(paths: &RunPaths, wrapper: ExitStatus) -> ExitStatus {
    fs::read(paths.dir.join("scope-status"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<ScopeStatus>(&bytes).ok())
        .map(|value| value.status)
        .filter(|status| (0..=255).contains(status))
        .map(|status| ExitStatus::from_raw(status << 8))
        .unwrap_or(wrapper)
}

fn read_oom_kill(events: &mut fs::File) -> Option<u64> {
    events.seek(SeekFrom::Start(0)).ok()?;
    let mut text = String::new();
    events.read_to_string(&mut text).ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix("oom_kill ")?.parse().ok())
}

/// Values the calling harness sets for its own session and identity. A
/// delegated backend child is its own harness session, so it receives none of
/// them. Only the backend child is scrubbed; the supervisor keeps the caller's
/// full environment.
const CALLER_PRIVATE_ENV: [&str; 39] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CLAUDE_CODE_CHILD_SESSION",
    "CLAUDE_CODE_SESSION_ATTENDED",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_EXECPATH",
    "CLAUDECODE",
    "CLAUDE_PID",
    "CLAUDE_EFFORT",
    "CODEX_THREAD_ID",
    "OPENCODE_SESSION",
    "PI_SESSION_ID",
    "AGY_ACP_FORCE_FILE_STORAGE",
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_TRAJECTORY_ID",
    "ANTIGRAVITY_AGENT",
    "ANTIGRAVITY_AGENTAPI_EXE",
    "ANTIGRAVITY_APP_DATA_DIR",
    "ANTIGRAVITY_CSRF_TOKEN",
    "ANTIGRAVITY_LS_ADDRESS",
    "ANTIGRAVITY_LS_VERSION",
    "ANTIGRAVITY_PROJECT_ID",
    "ANTIGRAVITY_SOURCE_METADATA",
    "T3_ACP_MCP_AUTHORIZATION",
    "T3_ACP_MCP_ENDPOINT",
    "T3_ACP_MCP_NODE",
    "T3_ACP_MCP_ENTRYPOINT",
    "T3CODE_NPM_LAUNCHER_PATH",
    crate::events::T3_THREAD_VARIABLE,
    "ARC_HARNESS",
    "ARC_SESSION",
    "ARC_MODEL",
    "ARC_ACTOR",
    "ARC_ROLE",
    "ARC_ON_BEHALF_OF",
    "ARC_SESSION_LINK",
    "CLAUDE_CODE_BRIDGE_SESSION_ID",
];

const LOOPBACK_SSH_CONNECTION: &str = "127.0.0.1 0 127.0.0.1 0";

/// Clear the caller's private variables from a backend child's
/// environment. Variables delegate sets deliberately are applied afterwards.
fn scrub_caller_private_env(command: &mut Command) {
    for name in CALLER_PRIVATE_ENV {
        command.env_remove(name);
    }
}

/// Apply Antigravity-specific child isolation and headless runtime defaults.
///
/// When the caller runs inside an isolated Antigravity profile (marked by
/// `AGY_ACP_FORCE_FILE_STORAGE` or `ANTIGRAVITY_APP_DATA_DIR`), `GEMINI_HOME`
/// is removed so delegated children resolve their own standalone Antigravity
/// home (`~/.gemini/antigravity-cli`). An explicit `GEMINI_HOME` set outside
/// such a profile (for example in test fixtures) is preserved. Loopback
/// `SSH_CONNECTION` values injected by ACP wrappers are cleared so headless
/// `agy` does not misdetect a remote SSH session, and Antigravity children pin
/// `AGY_CLI_DISABLE_AUTO_UPDATE=true` and `BROWSER=false`.
fn configure_antigravity_env(command: &mut Command, backend: &str) {
    configure_antigravity_env_with(command, backend, |name| std::env::var(name).ok());
}

fn configure_antigravity_env_with<F>(command: &mut Command, backend: &str, lookup: F)
where
    F: Fn(&str) -> Option<String>,
{
    let non_empty = |key: &str| lookup(key).filter(|value| !value.is_empty());
    let force_file_storage = non_empty("AGY_ACP_FORCE_FILE_STORAGE").is_some();
    let app_data_dir = non_empty("ANTIGRAVITY_APP_DATA_DIR").map(PathBuf::from);
    let gemini_home = non_empty("GEMINI_HOME").map(PathBuf::from);
    let foreign_app_data = app_data_dir.as_deref().is_some_and(|dir| {
        gemini_home
            .as_deref()
            .is_none_or(|home| dir != home.join("antigravity-cli"))
    });
    let isolated_antigravity_profile = force_file_storage || foreign_app_data;
    if isolated_antigravity_profile {
        command.env_remove("GEMINI_HOME");
    }
    if (backend == "antigravity" || isolated_antigravity_profile)
        && lookup("SSH_CONNECTION").as_deref() == Some(LOOPBACK_SSH_CONNECTION)
    {
        command.env_remove("SSH_CONNECTION");
    }
    if backend == "antigravity" {
        command.env("AGY_CLI_DISABLE_AUTO_UPDATE", "true");
        command.env("BROWSER", "false");
    }
}

/// A launch's CPU quota and its best-effort designation are recorded in the
/// run's memory settings, and its routing setting in its route. Clearing
/// their transport keeps a backend from treating its parent's request as its
/// own: an executor that delegates again consults its own routing setting.
fn scrub_launch_quota_env(command: &mut Command) {
    command.env_remove(crate::memory::CPU_QUOTA_VARIABLE);
    command.env_remove(crate::memory::CPU_QUOTA_BEST_EFFORT_VARIABLE);
    command.env_remove(crate::route::ROUTING_VARIABLE);
}

/// Spawn the Rust supervisor and return the backend child pid without waiting
/// for either process. The supervisor remains responsible for writing `exit`.
pub fn spawn_detached(paths: &RunPaths) -> Result<u32> {
    spawn_detached_with_supervisor(&own_image(), paths)
}

/// This process's own executable image, for launching an agent-delegate that
/// rewrites a run record. Its /proc entry stays executable after a reinstall
/// unlinks the path this process started from, and no other agent-delegate on
/// PATH, such as an older build that drops fields it does not know, stands in
/// for it.
pub fn own_image() -> PathBuf {
    PathBuf::from(format!("/proc/{}/exe", std::process::id()))
}

/// Spawn with an explicit supervisor executable. The supervisor runs in its own
/// transient user unit, `agent-delegate-supervisor-<handle>.scope`, so it and
/// the backend it starts outlive the caller and any unit the caller runs in.
pub fn spawn_detached_with_supervisor(supervisor_program: &Path, paths: &RunPaths) -> Result<u32> {
    crate::admission::enroll(paths)?;
    let (mut supervisor, placement) = crate::user_unit::spawn(
        &format!("agent-delegate-supervisor-{}", paths.handle),
        supervisor_program,
        |command| {
            command
                .arg("__supervise")
                .arg("--run-dir")
                .arg(&paths.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            install_new_session(command, false)
        },
    )
    .with_context(|| format!("spawn supervisor {}", supervisor_program.display()))?;

    let supervisor_pid = supervisor.id();
    let supervisor_start_time_ticks = process_start_time_ticks(supervisor_pid);
    paths.modify_meta(|meta| {
        meta.supervisor_pid = Some(supervisor_pid);
        meta.supervisor_start_time_ticks = supervisor_start_time_ticks;
        // The supervisor records the cgroup it observes; keep it.
        let recorded = meta.supervisor_unit.get_or_insert_with(Default::default);
        recorded.unit = placement.unit.clone();
        recorded.shared_reason = placement.shared_reason.clone();
    })?;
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
    if line.starts_with("queued:") {
        drop(supervisor);
        return Ok(0);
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

/// Spawn a helper that outlives its caller in its own user unit, as
/// [`crate::user_unit::spawn`] does. One that shares the caller's control group
/// instead is recorded on the run and reported on stderr, since the caller's
/// unit then decides its lifetime.
pub fn spawn_helper(
    paths: &RunPaths,
    helper: &str,
    name: &str,
    program: &Path,
    configure: impl Fn(&mut Command) -> Result<()>,
) -> Result<std::process::Child> {
    let (child, placement) = crate::user_unit::spawn(name, program, configure)?;
    if let Some(reason) = placement.shared_reason {
        let shared = crate::user_unit::SharedHelper {
            helper: helper.to_owned(),
            unit: crate::user_unit::scope_unit(name),
            reason,
        };
        eprintln!("agent-delegate: {}", shared.render());
        if let Err(error) = paths.modify_meta(|meta| {
            meta.shared_helpers
                .retain(|entry| entry.helper != shared.helper);
            meta.shared_helpers.push(shared.clone());
        }) {
            eprintln!(
                "warning: shared-helper-unrecorded: run {}: {error:#}",
                paths.handle
            );
        }
    }
    Ok(child)
}

/// Spawn the small ordered-follow-up keeper. It does not acquire CU access or
/// start a backend; it waits until the parent queue says this handle is next.
/// Like the supervisor, it runs in its own transient user unit.
pub fn spawn_queue_keeper(paths: &RunPaths) -> Result<u32> {
    let child = spawn_helper(
        paths,
        "queue keeper",
        &format!("agent-delegate-queue-{}", paths.handle),
        &own_image(),
        |command| {
            command
                .arg("__queue")
                .arg("--run-dir")
                .arg(&paths.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            install_new_session(command, false)
        },
    )
    .with_context(|| format!("spawn queue keeper for {}", paths.handle))?;
    Ok(child.id())
}

/// Spawn the detached completion watcher. The watcher owns only notification
/// state; the backend supervisor remains the sole owner of run execution. It
/// runs in its own transient user unit so it outlives the arming caller.
pub fn spawn_completion_watcher(paths: &RunPaths, attempt: u32) -> Result<u32> {
    let child = spawn_helper(
        paths,
        "completion watcher",
        &format!("agent-delegate-watch-{}-{attempt}", paths.handle),
        &own_image(),
        |command| {
            command
                .arg("__watch")
                .arg("--run-dir")
                .arg(&paths.dir)
                .arg("--attempt")
                .arg(attempt.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            install_new_session(command, false)
        },
    )
    .with_context(|| format!("spawn completion watcher for {}", paths.handle))?;
    Ok(child.id())
}

/// Wait for an active parent and earlier queued siblings, then dispatch the
/// one fresh backend round represented by `run_dir`.
pub fn run_queued_follow_up(run_dir: &Path) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let follow_up = paths
        .read_follow_up()?
        .context("queued computer-use run has no follow-up link")?;
    let store = RunStore::from_env()?;
    let parent_paths = store.paths(&follow_up.parent_handle)?;

    loop {
        if paths.read_exit()?.is_some() {
            return Ok(());
        }
        if !released_desktop(&parent_paths)? {
            let _ = reconcile_orphaned_computer_use_run(&parent_paths);
            thread::sleep(SUPERVISOR_POLL);
            continue;
        }

        enum QueueDecision {
            Wait(String),
            Start,
            Superseded(String),
        }
        let decision = parent_paths.with_queue_lock(|| {
            let queue = parent_paths
                .read_queue()?
                .context("queued computer-use parent has no queue")?;
            let current = queue
                .entries
                .iter()
                .find(|entry| entry.handle == paths.handle && entry.order == follow_up.order)
                .context("queued computer-use run is absent from its parent queue")?;
            if let Some(replacement) = &current.superseded_by {
                return Ok(QueueDecision::Superseded(replacement.clone()));
            }
            for earlier in queue
                .entries
                .iter()
                .filter(|entry| entry.order < follow_up.order)
            {
                if earlier.superseded_by.is_some() {
                    continue;
                }
                let earlier_paths = store.paths(&earlier.handle)?;
                if !released_desktop(&earlier_paths)? {
                    return Ok(QueueDecision::Wait(earlier.handle.clone()));
                }
            }
            Ok(QueueDecision::Start)
        })?;

        match decision {
            QueueDecision::Wait(earlier) => {
                // Reconciliation may call cu, so it runs outside the queue lock.
                let _ = reconcile_orphaned_computer_use_run(&store.paths(&earlier)?);
                thread::sleep(SUPERVISOR_POLL);
            }
            QueueDecision::Superseded(replacement) => {
                finish_queued_superseded(&paths, &replacement)?;
                return Ok(());
            }
            QueueDecision::Start => {
                let final_decision = parent_paths.with_queue_lock(|| {
                    if paths.read_exit()?.is_some() {
                        return Ok(None);
                    }
                    let queue = parent_paths
                        .read_queue()?
                        .context("queued computer-use parent has no queue")?;
                    let current = queue
                        .entries
                        .iter()
                        .find(|entry| {
                            entry.handle == paths.handle && entry.order == follow_up.order
                        })
                        .context("queued computer-use run is absent from its parent queue")?;
                    if let Some(replacement) = &current.superseded_by {
                        return Ok(Some(replacement.clone()));
                    }
                    let predecessor = queued_predecessor(&store, &parent_paths, follow_up.order)?;
                    prepare_queued_context(&predecessor, &paths)?;
                    spawn_detached_with_supervisor(&own_image(), &paths)?;
                    Ok(None)
                })?;
                if let Some(replacement) = final_decision {
                    finish_queued_superseded(&paths, &replacement)?;
                    return Ok(());
                }
                return Ok(());
            }
        }
    }
}

/// Whether a finished computer-use run still owes host cleanup: its CU
/// reservation, or a playground it neither retains nor handed off.
pub fn host_cleanup_pending(lifecycle: &ComputerUseLifecycle) -> bool {
    let playground_pending = lifecycle.playground.as_ref().is_some_and(|resource| {
        resource.cleanup == WorkerCleanupState::Pending
            && resource.state != PlaygroundState::Retained
    });
    lifecycle.cu_reservation_cleanup == Some(WorkerCleanupState::Pending) || playground_pending
}

/// Whether the run is terminal and has released the desktop it held, so the
/// next queued round may reserve it.
fn released_desktop(paths: &RunPaths) -> Result<bool> {
    if paths.read_exit()?.is_none() {
        return Ok(false);
    }
    Ok(!paths
        .read_meta()?
        .lifecycle
        .as_ref()
        .is_some_and(host_cleanup_pending))
}

fn finish_queued_superseded(paths: &RunPaths, replacement: &str) -> Result<()> {
    paths.modify_meta(|meta| {
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            lifecycle.state = WorkerLifecycleState::Aborted;
            lifecycle.round = WorkerRoundState::Aborted;
            lifecycle.termination_reason = Some(WorkerTerminationReason::Superseded);
            lifecycle.outcome = Some(WorkerOutcome::None);
            lifecycle.cleanup = WorkerCleanupState::Complete;
        }
    })?;
    paths.write_exit_once(&ExitRecord {
        kind: None,
        signal: None,
        status: 0,
        end_timestamp: Utc::now(),
        reason: Some(format!(
            "superseded: queued follow-up replaced by {replacement}"
        )),
    })?;
    Ok(())
}

/// The round a queued follow-up continues from: the latest earlier queue entry
/// that reached the desktop and was not superseded, else the parent. An entry
/// that never dispatched had no effects to carry forward or to doubt.
fn queued_predecessor(store: &RunStore, parent_paths: &RunPaths, order: u64) -> Result<RunPaths> {
    let queue = parent_paths.read_queue()?.unwrap_or_default();
    let mut earlier: Vec<_> = queue
        .entries
        .iter()
        .filter(|entry| entry.order < order && entry.superseded_by.is_none())
        .collect();
    earlier.sort_by_key(|entry| std::cmp::Reverse(entry.order));
    for entry in earlier {
        let paths = store.paths(&entry.handle)?;
        let dispatched = paths
            .read_meta()?
            .lifecycle
            .is_some_and(|lifecycle| lifecycle.dispatched_at.is_some());
        if dispatched {
            return Ok(paths);
        }
    }
    Ok(parent_paths.clone())
}

fn prepare_queued_context(predecessor: &RunPaths, child_paths: &RunPaths) -> Result<()> {
    let predecessor_meta = predecessor.read_meta()?;
    let requested = child_paths
        .read_context()?
        .context("queued computer-use run has no context envelope")?;
    let predecessor_context = predecessor
        .read_context()?
        .unwrap_or_else(|| ComputerUseContext::from_brief(&requested.operator_intent));
    let uncertain_in_flight = predecessor_meta
        .lifecycle
        .as_ref()
        .is_some_and(|lifecycle| {
            matches!(
                lifecycle.termination_reason,
                Some(
                    WorkerTerminationReason::UserCancellation
                        | WorkerTerminationReason::TaskTimeout
                        | WorkerTerminationReason::SupervisorCrash
                        | WorkerTerminationReason::OwnershipMismatch
                )
            ) || lifecycle.outcome == Some(WorkerOutcome::Uncertain)
        });
    let context = predecessor_context.for_follow_up(&requested, uncertain_in_flight);
    context.validate()?;

    let brief = child_paths.read_brief()?;
    let base_brief = without_computer_use_context(&cu::without_runtime_context(
        &cu::without_playground_runtime_context(&brief),
    ));
    let rendered_brief = with_computer_use_context(&base_brief, &context)?;
    child_paths.write_context(&context)?;
    child_paths.write_brief(&rendered_brief)?;
    child_paths.modify_meta(|meta| {
        update_prompt_transport(meta, &rendered_brief);
        meta.child_pid = None;
        meta.first_output_deadline =
            crate::deadline_from(Utc::now(), meta.first_output_timeout_secs);
        if let Some(lifecycle) = meta.lifecycle.as_mut() {
            lifecycle.state = WorkerLifecycleState::Created;
            lifecycle.round = WorkerRoundState::Pending;
            lifecycle.dispatched_at = None;
            lifecycle.round_deadline =
                crate::deadline_from(Utc::now(), lifecycle.round_timeout_secs);
            lifecycle.runtime_bindings = None;
            lifecycle.termination_reason = None;
            lifecycle.outcome = None;
            lifecycle.cleanup = WorkerCleanupState::Pending;
        }
    })?;
    Ok(())
}

/// Run the hidden intermediate process that owns the backend child and any
/// explicitly requested foreground playground.
pub fn run_supervisor(run_dir: &Path) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    // Recorded before the child pid is announced, so the caller that sees the
    // announcement can read where the supervisor actually runs.
    let cgroup = crate::user_unit::own_cgroup();
    paths.modify_meta(|meta| {
        meta.supervisor_unit
            .get_or_insert_with(Default::default)
            .cgroup = cgroup;
    })?;
    let mut permit = crate::admission::acquire(&paths, announce)?;
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let initial_meta = paths.read_meta()?;
    if initial_meta.codex_daemon.is_some() {
        return crate::daemon::supervise(&paths);
    }
    let computer_use = initial_meta.lifecycle.is_some();
    if !computer_use {
        return run_supervisor_round(&paths, &mut permit.reservation, permit.waited);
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
        Ok(()) => match prepare_playground(&paths) {
            Ok(()) => match bind_playground_runtime(&paths) {
                Ok(()) => run_supervisor_round(&paths, &mut permit.reservation, permit.waited),
                Err(error) => {
                    let failure = PlaygroundFailure::startup(format!(
                        "bind playground runtime context: {error:#}"
                    ));
                    let _ = finish_playground_failure(&paths, &failure);
                    let _ = announce_supervisor_error(&failure.to_string());
                    Err(anyhow::anyhow!(failure.to_string()))
                }
            },
            Err(error) => {
                let _ = finish_playground_failure(&paths, &error);
                let _ = announce_supervisor_error(&error.to_string());
                Err(anyhow::anyhow!(error.to_string()))
            }
        },
        Err(error) => {
            let _ = finish_startup_failure(&paths, &error);
            let _ = announce_supervisor_error(&format!("failed-startup: {error:#}"));
            Err(error)
        }
    };
    let playground_result = if round_result.is_err() {
        close_playground_resource(&paths, false)
    } else {
        finalize_playground(&paths)
    };
    let release_result = release_reservation(&paths, &reservation);
    match (round_result, playground_result, release_result) {
        (Ok(()), Ok(()), Ok(())) => Ok(()),
        (round, playground, release) => {
            let mut errors = Vec::new();
            if let Err(error) = round {
                errors.push(error);
            }
            if let Err(error) = playground {
                errors.push(error.context("playground cleanup after computer-use round"));
            }
            if let Err(error) = release {
                errors.push(error.context("release CU reservation after supervisor round"));
            }
            let mut errors = errors.into_iter();
            let first = errors
                .next()
                .expect("a failed supervisor result has an error");
            Err(errors.fold(first, |error, detail| error.context(detail)))
        }
    }
}

/// Tell the launcher reading the supervisor's stdout `line`. A launcher that
/// is gone is not the run's concern: the run's record says the same.
fn announce(line: &str) {
    let mut stdout = std::io::stdout();
    let _ = writeln!(stdout, "{line}").and_then(|()| stdout.flush());
}

/// Hold the supervisor at `step` while the file `AGENT_DELEGATE_SUPERVISOR_HOLD`
/// names after `STEP:` exists, marking `FILE.reached` on arrival, so tests
/// can stop a launch at its steps.
#[cfg(debug_assertions)]
fn supervisor_hold(step: &str) {
    let Some(file) = std::env::var("AGENT_DELEGATE_SUPERVISOR_HOLD")
        .ok()
        .and_then(|hold| hold.strip_prefix(&format!("{step}:")).map(PathBuf::from))
    else {
        return;
    };
    let mut reached = file.clone().into_os_string();
    reached.push(".reached");
    let _ = fs::write(&reached, b"");
    while file.exists() {
        thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(not(debug_assertions))]
fn supervisor_hold(_step: &str) {}

fn run_supervisor_round(
    paths: &RunPaths,
    reservation: &mut Option<memory::Reservation>,
    bind_after_queue: bool,
) -> Result<()> {
    let initial_meta = paths.read_meta()?;
    paths.modify_meta(|meta| {
        meta.supervisor_pid = Some(std::process::id());
        meta.supervisor_start_time_ticks = process_start_time_ticks(std::process::id());
    })?;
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

    let mut prepare_failure = None;
    let scope = initial_meta.memory.as_ref().and_then(|limit| {
        match memory::prepare(limit, &paths.handle) {
            Ok(scope) => Some(scope),
            Err(reason) => {
                prepare_failure = Some(reason);
                None
            }
        }
    });
    if let Some(reason) = prepare_failure {
        let category = if reason.contains("manager unavailable") {
            capacity::RejectionReason::ManagerUnavailable
        } else {
            capacity::RejectionReason::ScopeUnavailable
        };
        let fallback = capacity::without_systemd(category);
        let _ = paths.modify_meta(|meta| {
            if let Some(memory) = meta.memory.as_mut() {
                memory.mechanism = Some(fallback.mechanism);
                memory.rejected = fallback.rejected.clone();
                memory.enclosing_bytes = fallback.memory.limit_bytes;
                memory.unavailable_reason = Some(reason.clone());
                if let Some(quota) = memory.cpu_quota.as_mut() {
                    if !quota.required {
                        quota.enforced = Some(false);
                    }
                }
            }
        });
    } else if scope.is_some() {
        if let Some(limit) = initial_meta.memory.as_ref() {
            let enclosing =
                capacity::systemd_enclosing_limit(limit.slice()).or(Some(limit.total_bytes));
            let _ = paths.modify_meta(|meta| {
                if let Some(memory) = meta.memory.as_mut() {
                    memory.mechanism = Some(capacity::Mechanism::Systemd);
                    memory.rejected.clear();
                    memory.enclosing_bytes = enclosing;
                }
            });
        }
    }
    if scope.is_none()
        && initial_meta
            .memory
            .as_ref()
            .and_then(|limit| limit.cpu_quota)
            .is_some_and(|quota| quota.required)
    {
        let error = anyhow::anyhow!("requested CPU quota requires a verified resource scope");
        finish_startup_failure(paths, &error)?;
        return Err(error);
    }
    let mut command = backend_command(paths, &initial_meta, prompt.is_some(), scope.as_ref())?;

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
    let ended = || -> Result<bool> {
        Ok(paths.read_exit()?.is_some()
            || paths
                .read_meta()?
                .lifecycle
                .as_ref()
                .is_some_and(|lifecycle| lifecycle.termination_reason.is_some()))
    };
    if ended()? {
        return Ok(());
    }
    supervisor_hold("before-fence");
    // From this check until the child is recorded, the launch fence keeps a
    // process concluding an orphaned launch from ending the run unseen: it
    // either ends the run first, which this check finds, or finds the child
    // recorded.
    let fence = paths.launch_fence()?;
    if ended()? {
        return Ok(());
    }
    supervisor_hold("fenced");
    crate::exchange::prepare_run(paths)?;
    // Until the child is recorded only the supervisor can find it: a direct
    // backend dies with the supervisor, and a scoped one is reached through
    // the scope recorded here, which a recoverer that fails the launch stops.
    if let Some(scope) = scope.as_ref() {
        paths.modify_meta(|meta| {
            if let Some(memory) = meta.memory.as_mut() {
                memory.unit = Some(scope.unit.clone());
                memory.cgroup = Some(scope.cgroup.clone());
            }
        })?;
    }
    install_new_session(&mut command, true)?;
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
            announce(&format!("supervisor-error: failed-startup: {error:#}"));
            return Err(error);
        }
    };

    let mut monitor = None;
    let child_pid = if let Some(unit) = scope.as_ref().map(|scope| scope.unit.as_str()) {
        let announcement = paths.dir.join("scope-child.json");
        let deadline = Instant::now() + Duration::from_secs(5);
        let cgroup = loop {
            if let Ok(cgroup) = fs::read_to_string(paths.dir.join("scope-cgroup")) {
                if !cgroup.trim().is_empty() {
                    break Some(cgroup);
                }
            }
            if child.try_wait()?.is_some() || Instant::now() >= deadline {
                break None;
            }
            thread::sleep(Duration::from_millis(10));
        };
        if let Some(cgroup) = cgroup {
            monitor = Some(MemoryMonitor::start(cgroup, unit.to_owned())?);
            fs::write(paths.dir.join("scope-ready"), b"ready")?;
        }
        let scoped = loop {
            if let Ok(bytes) = fs::read(&announcement) {
                if let Ok(scoped) = serde_json::from_slice::<ScopeChild>(&bytes) {
                    break Some(scoped);
                }
            }
            if let Ok(detail) = fs::read_to_string(paths.dir.join("scope-error")) {
                let error = anyhow::anyhow!("spawn backend {}: {detail}", initial_meta.program);
                finish_startup_failure(paths, &error)?;
                announce(&format!("supervisor-error: failed-startup: {error:#}"));
                return Err(error);
            }
            if child.try_wait()?.is_some() || Instant::now() >= deadline {
                break None;
            }
            thread::sleep(Duration::from_millis(10));
        };
        if let Some(scoped) = scoped {
            paths.modify_meta(|meta| {
                if let Some(memory) = meta.memory.as_mut() {
                    memory.applied = true;
                    memory.unit = Some(unit.to_owned());
                    memory.cgroup = Some(scoped.cgroup.clone());
                }
            })?;
            scoped.pid
        } else {
            if let Some(monitor) = monitor.as_mut() {
                monitor.finish(paths)?;
            }
            memory::stop(unit);
            let reason =
                "memory scope startup unavailable; backend launched without a verified per-run limit".to_owned();
            let fallback = capacity::without_systemd(capacity::RejectionReason::ScopeUnavailable);
            paths.modify_meta(|meta| {
                if let Some(memory) = meta.memory.as_mut() {
                    memory.applied = false;
                    memory.unit = None;
                    memory.cgroup = None;
                    memory.effective_bytes = None;
                    memory.oom_kill = 0;
                    memory.oom_kill_observed = false;
                    memory.mechanism = Some(fallback.mechanism);
                    memory.rejected = fallback.rejected.clone();
                    memory.enclosing_bytes = fallback.memory.limit_bytes;
                    memory.unavailable_reason = Some(reason.clone());
                    if let Some(quota) = memory.cpu_quota.as_mut() {
                        if !quota.required {
                            quota.enforced = Some(false);
                        }
                    }
                }
            })?;
            let _ = child.kill();
            let _ = child.wait();
            if initial_meta
                .memory
                .as_ref()
                .and_then(|limit| limit.cpu_quota)
                .is_some_and(|quota| quota.required)
            {
                let error = anyhow::anyhow!(
                    "requested CPU quota could not be verified; refusing unscoped backend"
                );
                finish_startup_failure(paths, &error)?;
                return Err(error);
            }
            let mut direct = backend_command(paths, &initial_meta, prompt.is_some(), None)?;
            install_new_session(&mut direct, true)?;
            child = direct
                .spawn()
                .context("spawn backend without a verified per-run limit after scope failure")?;
            child.id()
        }
    } else {
        child.id()
    };
    supervisor_hold("spawned");
    let child_start_time_ticks = process_start_time_ticks(child_pid);
    paths.modify_meta(|meta| {
        meta.child_pid = Some(child_pid);
        meta.child_start_time_ticks = child_start_time_ticks;
    })?;
    drop(fence);
    if let Some(reservation) = reservation.take() {
        let store = RunStore::new(
            paths
                .dir
                .parent()
                .and_then(Path::parent)
                .context("run has no store")?,
        );
        if let Err(error) = reservation.publish(&store, paths) {
            let _ = fs::write(paths.dir.join("admission-warning"), format!("pool-run-unregistered: {error:#}; the pool keeps charging it through its reservation"));
        }
    }
    // Stopping a child the run no longer wants comes before the
    // announcement, which fails when the launcher that reads it is gone.
    if ended()? {
        let _ = kill_child(child_pid);
        let _ = child.wait();
        return Ok(());
    }
    announce(&format!("child-pid:{child_pid}"));
    crate::events::emit_best_effort(
        paths,
        "started",
        json!({"child_pid": child_pid, "child_start_time_ticks": child_start_time_ticks, "process_group": child_pid, "supervisor_pid": std::process::id()}),
    );
    let identity = if computer_use {
        match process_identity(child_pid) {
            Ok(identity) => Some(identity),
            Err(error) => {
                if let Some(monitor) = monitor.as_mut() {
                    wait_for_scope_status(paths, &mut child)?;
                    if paths.dir.join("scope-status").exists() {
                        monitor.finish(paths)?;
                        let status = scoped_status(paths, child.wait()?);
                        memory::stop(&monitor.unit);
                        return finish_run(paths, status);
                    }
                }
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

    let streamed = matches!(initial_meta.backend.as_str(), "claude" | "antigravity")
        && initial_meta
            .argv
            .windows(2)
            .any(|a| a == ["--input-format", "stream-json"])
        || initial_meta.backend == "pi"
            && initial_meta.argv.windows(2).any(|a| a == ["--mode", "rpc"]);
    let stream_stop = Arc::new(AtomicBool::new(false));
    let codex_app_server = crate::codex::is_app_server(&initial_meta);
    let protocol_failed = Arc::new(AtomicBool::new(false));
    let (startup_failure_tx, startup_failure_rx) = mpsc::channel();
    let protocol_stdout = if codex_app_server {
        Some(child.stdout.take().context("capture app-server stdout")?)
    } else {
        None
    };
    let prompt_writer = prompt.map(|prompt| {
        let mut stdin = child
            .stdin
            .take()
            .expect("stdin was configured as piped for a prompt");
        if let Some(stdout) = protocol_stdout {
            let writer_paths = paths.clone();
            let stop = Arc::clone(&stream_stop);
            let failed = Arc::clone(&protocol_failed);
            thread::spawn(move || {
                if let Err(error) = crate::codex::supervise(&writer_paths, stdin, stdout, stop) {
                    if let Some(phase) = crate::codex::startup_failure_phase(&error) {
                        let _ = startup_failure_tx.send(phase);
                    }
                    failed.store(true, Ordering::Release);
                    if let Ok(mut log) = OpenOptions::new()
                        .append(true)
                        .create(true)
                        .open(&writer_paths.log)
                    {
                        let _ = writeln!(log, "ERROR: Codex app-server: {error:#}");
                    }
                }
            })
        } else if streamed {
            let writer_paths = paths.clone();
            let backend = initial_meta.backend.clone();
            let read_only_antigravity = backend == "antigravity"
                && (initial_meta.read_only == Some(true)
                    || crate::antigravity_is_read_only(&initial_meta.argv));
            let stop = Arc::clone(&stream_stop);
            let failed = Arc::clone(&protocol_failed);
            thread::spawn(move || {
                let outcome = (|| -> Result<()> {
                    if backend == "pi"
                        && writer_paths
                            .read_meta()
                            .is_ok_and(|meta| meta.mode == crate::RunMode::Fork)
                    {
                        stdin.write_all(
                            b"{\"type\":\"get_state\",\"id\":\"delegate-fork-session\"}\n",
                        )?;
                    }
                    let effective_prompt = if read_only_antigravity {
                        crate::antigravity_prompt_for_sandbox(
                            &prompt,
                            crate::CodexSandbox::ReadOnly,
                        )
                    } else {
                        prompt
                    };
                    let line = crate::control::stream_prompt(&backend, &effective_prompt)?;
                    stdin.write_all(line.as_bytes())?;
                    crate::control::serve_steers(writer_paths.clone(), backend.clone(), stdin, stop)
                })();
                if let Err(error) = outcome {
                    failed.store(true, Ordering::Release);
                    if let Ok(mut log) = OpenOptions::new()
                        .append(true)
                        .create(true)
                        .open(&writer_paths.log)
                    {
                        let _ = writeln!(log, "ERROR: {backend} stream: {error:#}");
                    }
                }
            })
        } else {
            thread::spawn(move || {
                let _ = stdin.write_all(prompt.as_bytes());
            })
        }
    });

    if bind_after_queue {
        crate::arc::bind_identified_executor(paths);
    }
    if computer_use {
        run_computer_use_round(
            paths,
            &mut child,
            dispatch_started,
            initial_meta.first_output_timeout_secs,
            prompt_writer,
            monitor.as_mut(),
        )
    } else {
        let stop = Arc::new(AtomicBool::new(false));
        let tail_paths = paths.clone();
        let tail_backend = initial_meta.backend.clone();
        let tail_stop = Arc::clone(&stop);
        let tail_after = initial_meta.stall_after_secs;
        let tail_thread = thread::spawn(move || {
            let mut tailer = crate::activity::Tailer::new(&tail_backend, tail_after);
            tailer.stop_flag(Arc::clone(&tail_stop));
            while !tail_stop.load(Ordering::Acquire) {
                tailer.poll(&tail_paths);
                thread::sleep(Duration::from_millis(100));
            }
            tailer.finish(&tail_paths);
        });
        if monitor.is_some() {
            wait_for_scope_status(paths, &mut child)?;
        }
        if let Some(monitor) = monitor.as_mut() {
            monitor.finish(paths)?;
        }
        let status = child.wait().context("wait for backend child")?;
        let status = if monitor.is_some() {
            scoped_status(paths, status)
        } else {
            status
        };
        if let Some(monitor) = monitor.as_ref() {
            memory::stop(&monitor.unit);
        }
        let observed_at = Utc::now();
        stream_stop.store(true, Ordering::Release);
        if let Some(writer) = prompt_writer {
            let _ = writer.join();
        }
        stop.store(true, Ordering::Release);
        let _ = tail_thread.join();

        let status = if protocol_failed.load(Ordering::Acquire) && status.success() {
            ExitStatus::from_raw(1 << 8)
        } else {
            status
        };
        finish_run_observed(
            paths,
            status,
            observed_at,
            startup_failure_rx.try_recv().ok(),
        )
    }
}

pub(crate) fn backend_command(
    paths: &RunPaths,
    meta: &RunMeta,
    piped_stdin: bool,
    scope: Option<&memory::Scope>,
) -> Result<Command> {
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)?;
    let log_stderr = log.try_clone()?;
    let mut command = if let Some(scope) = scope {
        let mut command = Command::new("systemd-run");
        memory::scope_command(
            &mut command,
            meta.memory
                .as_ref()
                .context("scope needs memory settings")?,
            scope,
            &own_image(),
            &paths.dir,
        );
        command
    } else {
        let mut command = Command::new(&meta.program);
        command.args(&meta.argv);
        command
    };
    command
        .current_dir(&meta.cwd)
        .stdout(if crate::codex::is_app_server(meta) {
            Stdio::piped()
        } else {
            Stdio::from(log)
        })
        .stderr(Stdio::from(log_stderr));
    command.stdin(if piped_stdin {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    scrub_caller_private_env(&mut command);
    scrub_launch_quota_env(&mut command);
    configure_antigravity_env(&mut command, &meta.backend);
    if let Some(timeouts) = meta.claude_bash_timeouts {
        command.env("BASH_DEFAULT_TIMEOUT_MS", timeouts.default_ms.to_string());
        command.env("BASH_MAX_TIMEOUT_MS", timeouts.max_ms.to_string());
    }
    if let Some(lifecycle) = &meta.lifecycle {
        command.env(OWNER_TOKEN_ENV, &lifecycle.ownership_token);
        if let Some(session) = &lifecycle.cu_session_id {
            command.env(cu::SESSION_ENV, session);
        }
        if let Some(playground) = &lifecycle.playground {
            if let Some(url) = &playground.url {
                command.env(cu::PLAYGROUND_ID_ENV, &playground.id);
                command.env(cu::PLAYGROUND_URL_ENV, url);
            }
        }
    }
    Ok(command)
}

fn update_prompt_transport(meta: &mut RunMeta, brief: &str) {
    if !meta.prompt_on_stdin && !meta.argv.is_empty() {
        if crate::invocation::uses_plain_prompt_stdin(&meta.program) {
            meta.argv.pop();
            meta.prompt_on_stdin = true;
        } else {
            *meta.argv.last_mut().unwrap() = brief.to_owned();
        }
    }
}

fn bind_reservation(paths: &RunPaths, reservation: &Reservation) -> Result<()> {
    let meta = paths.read_meta()?;
    let brief = cu::without_playground_runtime_context(&paths.read_brief()?);
    let runtime_brief = cu::with_runtime_context(&brief, &reservation.session_id);
    let prompt_matches = meta.prompt_on_stdin
        || meta
            .argv
            .last()
            .is_some_and(|argument| cu::without_playground_runtime_context(argument) == brief);
    if !prompt_matches {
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
        lifecycle.runtime_bindings = Some(crate::store::ComputerUseRuntimeBindings {
            cu_session_id: reservation.session_id.clone(),
            frame_id: None,
            resource_ids: lifecycle
                .playground
                .as_ref()
                .map(|resource| vec![resource.id.clone()])
                .unwrap_or_default(),
        });
        lifecycle.cu_reservation_cleanup = Some(WorkerCleanupState::Pending);
        lifecycle.cu_reservation_error = None;
        update_prompt_transport(stored, &runtime_brief);
    })?;
    paths.write_brief(&runtime_brief)
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum PlaygroundFailureKind {
    Startup,
    Readiness,
    Ownership,
}

impl PlaygroundFailureKind {
    const fn reason(self) -> WorkerTerminationReason {
        match self {
            Self::Startup => WorkerTerminationReason::PlaygroundStartupFailed,
            Self::Readiness => WorkerTerminationReason::PlaygroundReadinessFailed,
            Self::Ownership => WorkerTerminationReason::PlaygroundOwnershipMismatch,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct PlaygroundFailure {
    kind: PlaygroundFailureKind,
    detail: String,
}

impl PlaygroundFailure {
    fn startup(detail: impl Into<String>) -> Self {
        Self {
            kind: PlaygroundFailureKind::Startup,
            detail: detail.into(),
        }
    }

    fn readiness(detail: impl Into<String>) -> Self {
        Self {
            kind: PlaygroundFailureKind::Readiness,
            detail: detail.into(),
        }
    }

    fn ownership(detail: impl Into<String>) -> Self {
        Self {
            kind: PlaygroundFailureKind::Ownership,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for PlaygroundFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}: {}",
            self.kind.reason().as_str(),
            self.detail
        )
    }
}

impl std::error::Error for PlaygroundFailure {}

fn prepare_playground(paths: &RunPaths) -> std::result::Result<(), PlaygroundFailure> {
    prepare_playground_with(paths, Path::new("cu"), &|url| {
        cu::verify_playground_readiness(url)
    })
}

fn bind_playground_runtime(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(resource) = meta
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.as_ref())
    else {
        return Ok(());
    };
    if resource.state != PlaygroundState::Ready {
        bail!("playground is not ready; state={}", resource.state.as_str());
    }
    let url = resource.url.as_deref().context("playground has no URL")?;
    let brief = paths.read_brief()?;
    let runtime_brief = cu::with_playground_runtime_context(
        &brief,
        &resource.id,
        url,
        &resource.lifetime_deadline.to_rfc3339(),
    );
    if !meta.prompt_on_stdin && meta.argv.last() != Some(&brief) {
        bail!("computer-use invocation prompt does not match its retained brief");
    }
    paths.modify_meta(|stored| {
        update_prompt_transport(stored, &runtime_brief);
    })?;
    paths.write_brief(&runtime_brief)
}

fn prepare_playground_with(
    paths: &RunPaths,
    program: &Path,
    readiness: &dyn Fn(&str) -> std::result::Result<(), String>,
) -> std::result::Result<(), PlaygroundFailure> {
    let meta = paths.read_meta().map_err(|error| {
        PlaygroundFailure::startup(format!("read lifecycle metadata: {error:#}"))
    })?;
    let Some(resource) = meta
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.clone())
    else {
        return Ok(());
    };

    match resource.state {
        PlaygroundState::Requested => {
            start_new_playground_with(paths, &resource, program, readiness)
        }
        PlaygroundState::Retained => verify_retained_playground(paths, &resource, readiness),
        PlaygroundState::Ready => Err(PlaygroundFailure::startup(
            "playground resource was marked ready before supervisor startup",
        )),
        PlaygroundState::Starting => Err(PlaygroundFailure::startup(
            "playground resource was left starting by an earlier supervisor",
        )),
        PlaygroundState::Closing | PlaygroundState::Closed => {
            Err(PlaygroundFailure::startup("playground resource is closed"))
        }
        PlaygroundState::HandedOff => Err(PlaygroundFailure::ownership(
            "playground resource was handed off to another run",
        )),
        PlaygroundState::Failed => Err(PlaygroundFailure::startup(
            resource
                .error
                .as_deref()
                .unwrap_or("playground resource failed"),
        )),
        PlaygroundState::Uncertain => Err(PlaygroundFailure::ownership(
            resource
                .error
                .as_deref()
                .unwrap_or("playground resource ownership is uncertain"),
        )),
    }
}

fn start_new_playground_with(
    paths: &RunPaths,
    resource: &PlaygroundResource,
    program: &Path,
    readiness: &dyn Fn(&str) -> std::result::Result<(), String>,
) -> std::result::Result<(), PlaygroundFailure> {
    paths
        .modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                resource.state = PlaygroundState::Starting;
                resource.error = None;
                resource.closed_at = None;
            }
        })
        .map_err(|error| {
            PlaygroundFailure::startup(format!("record playground startup: {error:#}"))
        })?;

    let meta = paths.read_meta().map_err(|error| {
        PlaygroundFailure::startup(format!("read playground metadata: {error:#}"))
    })?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.playground_log)
        .map_err(|error| PlaygroundFailure::startup(format!("open playground log: {error}")))?;
    let mut command = cu::playground_command(program);
    command
        .current_dir(&meta.cwd)
        .env(PLAYGROUND_OWNER_TOKEN_ENV, &resource.ownership_token)
        .stdout(Stdio::piped())
        .stderr(Stdio::from(log));
    install_new_session(&mut command, false).map_err(|error| {
        PlaygroundFailure::startup(format!("prepare playground process: {error:#}"))
    })?;
    let mut child = command.spawn().map_err(|error| {
        let detail = format!("could not launch foreground cu playground: {error}");
        let _ = mark_playground_failed(paths, &detail);
        PlaygroundFailure::startup(detail)
    })?;
    let pid = child.id();
    let identity = match process_identity(pid) {
        Ok(identity) => identity,
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            let detail = format!("could not record playground process identity: {error:#}");
            let _ = mark_playground_failed(paths, &detail);
            return Err(PlaygroundFailure::startup(detail));
        }
    };
    if let Err(error) = paths.modify_meta(|meta| {
        if let Some(resource) = meta
            .lifecycle
            .as_mut()
            .and_then(|lifecycle| lifecycle.playground.as_mut())
        {
            resource.pid = Some(pid);
            resource.process_group_id = Some(identity.process_group_id);
            resource.start_time_ticks = identity.start_time_ticks;
            resource.started_at = Some(Utc::now());
        }
    }) {
        let _ = child.kill();
        let _ = child.wait();
        let detail = format!("record playground identity: {error:#}");
        let _ = mark_playground_failed(paths, &detail);
        return Err(PlaygroundFailure::startup(detail));
    }

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| PlaygroundFailure::startup("playground stdout was not piped"))?;
    let announcement_line = match read_playground_announcement(stdout) {
        Ok(line) => line,
        Err(error) => {
            let detail = format!("{error:#}");
            let _ = close_playground_resource(paths, false);
            let _ = mark_playground_failed(paths, &detail);
            return Err(PlaygroundFailure::startup(detail));
        }
    };
    OpenOptions::new()
        .append(true)
        .open(&paths.playground_log)
        .and_then(|mut log| log.write_all(announcement_line.as_bytes()))
        .map_err(|error| {
            PlaygroundFailure::startup(format!("retain playground announcement: {error}"))
        })?;
    let announcement = match cu::parse_playground_announcement(&announcement_line) {
        Ok(announcement) => announcement,
        Err(error) => {
            let _ = close_playground_resource(paths, false);
            let _ = mark_playground_failed(paths, &error);
            return Err(PlaygroundFailure::startup(error));
        }
    };
    paths
        .modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                resource.url = Some(announcement.url.clone());
            }
        })
        .map_err(|error| PlaygroundFailure::startup(format!("record playground URL: {error:#}")))?;

    if let Err(error) = wait_for_playground_readiness(&announcement.url, readiness) {
        let _ = close_playground_resource(paths, false);
        let _ = mark_playground_failed(paths, &error);
        return Err(PlaygroundFailure::readiness(error));
    }
    paths
        .modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                resource.state = PlaygroundState::Ready;
                resource.ready_at = Some(Utc::now());
            }
        })
        .map_err(|error| {
            PlaygroundFailure::startup(format!("record playground readiness: {error:#}"))
        })?;
    drop(child);
    Ok(())
}

fn verify_retained_playground(
    paths: &RunPaths,
    resource: &PlaygroundResource,
    readiness: &dyn Fn(&str) -> std::result::Result<(), String>,
) -> std::result::Result<(), PlaygroundFailure> {
    let Some(pid) = resource.pid else {
        let detail = "retained playground has no process pid";
        let _ = mark_playground_uncertain(paths, detail);
        return Err(PlaygroundFailure::ownership(detail));
    };
    let Some(process_group_id) = resource.process_group_id else {
        let detail = "retained playground has no process-group identity";
        let _ = mark_playground_uncertain(paths, detail);
        return Err(PlaygroundFailure::ownership(detail));
    };
    let ownership = validate_owned_identity(
        pid,
        process_group_id,
        resource.start_time_ticks,
        &resource.ownership_token,
        PLAYGROUND_OWNER_TOKEN_ENV,
    );
    if !matches!(ownership, StopAttempt::Terminated) {
        let detail = match ownership {
            StopAttempt::Uncertain(detail) => detail,
            StopAttempt::AlreadyGone => "retained playground process is gone".to_owned(),
            StopAttempt::Terminated => unreachable!(),
        };
        let _ = mark_playground_uncertain(paths, &detail);
        return Err(PlaygroundFailure::ownership(detail));
    }
    let url = resource
        .url
        .as_deref()
        .ok_or_else(|| PlaygroundFailure::readiness("retained playground has no URL"))?;
    if let Err(error) = wait_for_playground_readiness(url, readiness) {
        let _ = mark_playground_failed(paths, &error);
        return Err(PlaygroundFailure::readiness(error));
    }
    paths
        .modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                resource.state = PlaygroundState::Ready;
                resource.ready_at = Some(Utc::now());
                resource.error = None;
            }
        })
        .map_err(|error| {
            PlaygroundFailure::startup(format!("record retained readiness: {error:#}"))
        })?;
    Ok(())
}

fn wait_for_playground_readiness(
    url: &str,
    readiness: &dyn Fn(&str) -> std::result::Result<(), String>,
) -> std::result::Result<(), String> {
    let deadline = Instant::now() + PLAYGROUND_READINESS_TIMEOUT;
    loop {
        match readiness(url) {
            Ok(()) => return Ok(()),
            Err(error) if Instant::now() >= deadline => return Err(error),
            Err(_) => {}
        }
        thread::sleep(PLAYGROUND_READINESS_POLL);
    }
}

fn read_playground_announcement(stdout: ChildStdout) -> Result<String> {
    let (sender, receiver) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let mut line = String::new();
        let result = BufReader::new(stdout)
            .read_line(&mut line)
            .map(|bytes| (bytes, line));
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(PLAYGROUND_STARTUP_TIMEOUT) {
        Ok(Ok((0, _))) => bail!("cu playground exited without an announcement"),
        Ok(Ok((_, line))) => Ok(line),
        Ok(Err(error)) => Err(error).context("read cu playground announcement"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            bail!("cu playground produced no startup announcement before the deadline")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            bail!("cu playground announcement reader disconnected")
        }
    }
}

fn mark_playground_failed(paths: &RunPaths, detail: &str) -> Result<()> {
    paths.modify_meta(|meta| {
        if let Some(resource) = meta
            .lifecycle
            .as_mut()
            .and_then(|lifecycle| lifecycle.playground.as_mut())
        {
            if resource.cleanup != WorkerCleanupState::Uncertain {
                resource.state = PlaygroundState::Failed;
            }
            resource.error = Some(detail.to_owned());
            if resource.pid.is_none() {
                resource.cleanup = WorkerCleanupState::Complete;
            }
        }
    })?;
    Ok(())
}

fn mark_playground_uncertain(paths: &RunPaths, detail: &str) -> Result<()> {
    paths.modify_meta(|meta| {
        if let Some(resource) = meta
            .lifecycle
            .as_mut()
            .and_then(|lifecycle| lifecycle.playground.as_mut())
        {
            resource.state = PlaygroundState::Uncertain;
            resource.cleanup = WorkerCleanupState::Uncertain;
            resource.error = Some(detail.to_owned());
        }
    })?;
    annotate_exit_with_playground_uncertainty(paths, detail)?;
    Ok(())
}

fn finish_playground_failure(paths: &RunPaths, error: &PlaygroundFailure) -> Result<()> {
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
            lifecycle.termination_reason = Some(error.kind.reason());
            lifecycle.outcome = Some(WorkerOutcome::None);
            lifecycle.cleanup = WorkerCleanupState::Complete;
            if let Some(resource) = lifecycle.playground.as_mut() {
                resource.error = Some(error.detail.clone());
            }
        }
    })?;
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason),
        },
        "launch-failed",
    )?;
    Ok(())
}

fn finalize_playground(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(resource) = meta
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.as_ref())
    else {
        return Ok(());
    };
    let retain = resource.retention == PlaygroundRetention::Job
        && meta
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.state == WorkerLifecycleState::Completed)
        && paths.read_exit()?.is_some_and(|exit| exit.status == 0);
    if retain {
        let retained_deadline = meta
            .lifecycle
            .as_ref()
            .map(|lifecycle| crate::deadline_from(Utc::now(), lifecycle.round_timeout_secs))
            .expect("retention requires a computer-use lifecycle");
        let Some(pid) = resource.pid else {
            return mark_playground_failed(
                paths,
                "playground was requested for retention but has no process identity",
            );
        };
        let Some(process_group_id) = resource.process_group_id else {
            let detail = "playground was requested for retention but has no process-group identity";
            mark_playground_uncertain(paths, detail)?;
            return Err(anyhow::anyhow!(detail));
        };
        match validate_owned_identity(
            pid,
            process_group_id,
            resource.start_time_ticks,
            &resource.ownership_token,
            PLAYGROUND_OWNER_TOKEN_ENV,
        ) {
            StopAttempt::Terminated => {}
            StopAttempt::AlreadyGone => {
                mark_playground_failed(
                    paths,
                    "playground exited before the retained lifetime began",
                )?;
                return close_playground_resource(paths, false);
            }
            StopAttempt::Uncertain(detail) => {
                mark_playground_uncertain(paths, &detail)?;
                return Err(anyhow::anyhow!(
                    "playground retention ownership could not be proven: {detail}"
                ));
            }
        }
        paths.modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                resource.state = PlaygroundState::Retained;
                resource.lifetime_deadline = retained_deadline;
            }
        })?;
        return Ok(());
    }
    close_playground_resource(paths, false)
}

fn close_playground_resource(paths: &RunPaths, require_terminal: bool) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(resource) = meta
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.as_ref())
        .cloned()
    else {
        return Ok(());
    };
    if require_terminal && paths.read_exit()?.is_none() {
        bail!("refused: cannot close the playground while the worker is active");
    }
    if resource.state == PlaygroundState::HandedOff {
        return Ok(());
    }
    if resource.state == PlaygroundState::Closed && resource.cleanup == WorkerCleanupState::Complete
    {
        return Ok(());
    }
    if resource.state == PlaygroundState::Failed && resource.cleanup == WorkerCleanupState::Complete
    {
        return Ok(());
    }
    if resource.state == PlaygroundState::Uncertain {
        bail!(
            "refused: playground cleanup remains uncertain: {}",
            resource
                .error
                .as_deref()
                .unwrap_or("ownership could not be proven")
        );
    }
    let failed_state = resource.state == PlaygroundState::Failed;
    let Some(pid) = resource.pid else {
        paths.modify_meta(|meta| {
            if let Some(resource) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.playground.as_mut())
            {
                if !failed_state {
                    resource.state = PlaygroundState::Closed;
                }
                resource.cleanup = WorkerCleanupState::Complete;
                resource.closed_at = Some(Utc::now());
            }
        })?;
        return Ok(());
    };
    let Some(process_group_id) = resource.process_group_id else {
        let detail = "playground has no recorded process-group identity";
        mark_playground_uncertain(paths, detail)?;
        bail!("{detail}");
    };
    let mut handed_off = false;
    paths.modify_meta(|meta| {
        if let Some(resource) = meta
            .lifecycle
            .as_mut()
            .and_then(|lifecycle| lifecycle.playground.as_mut())
        {
            // A warm follow-up may have taken the process over since the read
            // above; the hand-off and this transition share the metadata lock.
            if resource.state == PlaygroundState::HandedOff {
                handed_off = true;
                return;
            }
            resource.state = PlaygroundState::Closing;
            resource.cleanup = WorkerCleanupState::Pending;
        }
    })?;
    if handed_off {
        return Ok(());
    }
    let attempt = stop_owned_identity(
        pid,
        process_group_id,
        resource.start_time_ticks,
        &resource.ownership_token,
        PLAYGROUND_OWNER_TOKEN_ENV,
    )?;
    match attempt {
        StopAttempt::Terminated | StopAttempt::AlreadyGone => {
            paths.modify_meta(|meta| {
                if let Some(resource) = meta
                    .lifecycle
                    .as_mut()
                    .and_then(|lifecycle| lifecycle.playground.as_mut())
                {
                    if !failed_state {
                        resource.state = PlaygroundState::Closed;
                    }
                    resource.cleanup = WorkerCleanupState::Complete;
                    resource.closed_at = Some(Utc::now());
                }
            })?;
            Ok(())
        }
        StopAttempt::Uncertain(detail) => {
            mark_playground_uncertain(paths, &detail)?;
            bail!("playground ownership could not be proven: {detail}")
        }
    }
}

/// Close a retained playground without deleting the run's durable record.
pub fn close_computer_use_playground(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(lifecycle) = meta.lifecycle.as_ref() else {
        bail!("refused: close is only supported for computer-use workers");
    };
    if let Some(owner) = lifecycle
        .playground
        .as_ref()
        .filter(|resource| resource.state == PlaygroundState::HandedOff)
        .and_then(|resource| resource.handed_off_to.as_deref())
    {
        bail!("refused: the playground was handed off to {owner}; close that handle instead");
    }
    close_playground_resource(paths, true)
}

/// Move a retained playground from its terminal parent to the warm follow-up
/// `owner`, refusing when the parent no longer retains exactly `resource`.
pub fn hand_off_playground(
    parent: &RunPaths,
    resource: &PlaygroundResource,
    owner: &str,
) -> Result<()> {
    parent.try_modify_meta(|meta| {
        let retained = meta
            .lifecycle
            .as_mut()
            .and_then(|lifecycle| lifecycle.playground.as_mut())
            .context("parent run records no playground")?;
        let same_process = retained.id == resource.id
            && retained.pid == resource.pid
            && retained.process_group_id == resource.process_group_id
            && retained.start_time_ticks == resource.start_time_ticks
            && retained.ownership_token == resource.ownership_token;
        if retained.state != PlaygroundState::Retained || !same_process {
            bail!(
                "refused: parent playground {} is {} and cannot be handed off",
                retained.id,
                retained.state.as_str()
            );
        }
        retained.state = PlaygroundState::HandedOff;
        retained.cleanup = WorkerCleanupState::Complete;
        retained.handed_off_to = Some(owner.to_owned());
        Ok(())
    })?;
    Ok(())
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
            if let Some(resource) = lifecycle.playground.as_mut() {
                resource.state = PlaygroundState::Failed;
                resource.cleanup = WorkerCleanupState::Complete;
                resource.error = Some(format!(
                    "playground was not started because the CU reservation failed: {reason}"
                ));
            }
        }
    })?;
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason),
        },
        "launch-failed",
    )?;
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

fn annotate_exit_with_playground_uncertainty(paths: &RunPaths, detail: &str) -> Result<()> {
    let Some(mut exit) = paths.read_exit()? else {
        return Ok(());
    };
    const PREFIX: &str = "playground-cleanup-uncertain: ";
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
    finish_run_observed(paths, status, Utc::now(), None)
}

fn finish_run_observed(
    paths: &RunPaths,
    status: ExitStatus,
    observed_at: chrono::DateTime<Utc>,
    startup_failure: Option<crate::codex::StartupPhase>,
) -> Result<()> {
    if paths.read_meta()?.lifecycle.is_none() {
        paths.with_cancel_lock_bounded(Duration::from_secs(10), || {
            finish_run_locked(paths, status, observed_at, startup_failure)
        })
    } else {
        finish_run_locked(paths, status, observed_at, startup_failure)
    }
}

fn finish_run_locked(
    paths: &RunPaths,
    status: ExitStatus,
    observed_at: chrono::DateTime<Utc>,
    startup_failure: Option<crate::codex::StartupPhase>,
) -> Result<()> {
    let log_output = read_log(&paths.log)?;
    if !log_output.is_empty() {
        remember_log_artifact(paths)?;
    }
    let meta = paths.modify_meta(|meta| {
        if let Some(observation) = memory::observe(paths, meta, Some(exit_status_code(status))) {
            if let Some(memory) = meta.memory.as_mut() {
                memory.effective_bytes = observation.effective_bytes;
                if let Some(count) = observation.oom_kill {
                    memory.oom_kill = count;
                    memory.oom_kill_observed = true;
                }
            }
        }
        if meta.session_id.is_none() && !crate::codex::is_app_server(meta) {
            meta.session_id = extract_backend_session_id(&meta.backend, &log_output);
        }
    })?;

    crate::exchange::finish_run(paths, observed_at)?;
    if meta.lifecycle.is_some() {
        let result = crate::timeline::RunResult::read(&crate::exchange::Stores::from_env(), paths);
        return finish_computer_use_round(paths, &meta, status, &log_output, &result);
    }
    let reason = memory_oom_reason(&meta, exit_status_code(status))
        .or_else(|| meta.stall_reason.clone())
        .or_else(|| {
            detect_backend_terminal_error(&meta.backend, exit_status_code(status), &log_output, "")
                .map(|error| format!("terminal backend error: {}", error.reason()))
        });
    let reason = match (startup_failure, reason) {
        (Some(phase), Some(detail)) => {
            Some(format!("{detail}; codex-startup-failed: phase={phase}"))
        }
        (Some(phase), None) => Some(format!("codex-startup-failed: phase={phase}")),
        (None, reason) => reason,
    };
    let cancelled = meta
        .cancel_signal_sent
        .as_ref()
        .filter(|signal| signal.sent_at <= observed_at);
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: status.signal(),
            status: exit_status_code(status),
            end_timestamp: Utc::now(),
            reason: if let Some(memory_reason) = memory_oom_reason(&meta, exit_status_code(status))
            {
                Some(memory_reason)
            } else if let Some(signal) = cancelled {
                Some(format!(
                    "user-cancellation: command {} signalled backend",
                    signal.command_id
                ))
            } else {
                reason
            },
        },
        if cancelled.is_some() && memory_oom_reason(&meta, exit_status_code(status)).is_none() {
            "cancelled"
        } else if startup_failure.is_some()
            && memory_oom_reason(&meta, exit_status_code(status)).is_none()
        {
            "launch-failed"
        } else {
            "exited"
        },
    )?;
    Ok(())
}

fn memory_oom_reason(meta: &RunMeta, status: i32) -> Option<String> {
    let memory = meta.memory.as_ref()?;
    (status == 137 && memory.oom_kill > 0).then(|| {
        format!(
            "memory-limit: MemoryMax={} bytes; scope memory.events oom_kill={}; exit status 137",
            memory
                .effective_bytes
                .map_or_else(|| "unknown".into(), |bytes| bytes.to_string()),
            memory.oom_kill
        )
    })
}

fn run_computer_use_round(
    paths: &RunPaths,
    child: &mut std::process::Child,
    dispatch_started: Instant,
    first_output_timeout_secs: u64,
    prompt_writer: Option<thread::JoinHandle<()>>,
    mut monitor: Option<&mut MemoryMonitor>,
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
        if monitor.is_some() && paths.dir.join("scope-status").exists() {
            if let Some(monitor) = monitor.as_mut() {
                monitor.finish(paths)?;
            }
            let status = scoped_status(paths, child.wait().context("wait for scoped backend")?);
            if let Some(monitor) = monitor.as_ref() {
                memory::stop(&monitor.unit);
            }
            if let Some(writer) = prompt_writer {
                let _ = writer.join();
            }
            return finish_run(paths, status);
        }
        if let Some(status) = child.try_wait().context("poll backend child")? {
            if let Some(monitor) = monitor.as_mut() {
                monitor.finish(paths)?;
                memory::stop(&monitor.unit);
            }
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
            // A log that cannot be read is not known to be empty.
            let has_output = match fs::metadata(&paths.log) {
                Ok(metadata) => metadata.len() > 0,
                Err(error) => error.kind() != std::io::ErrorKind::NotFound,
            };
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
            if monitor.is_some() {
                wait_for_scope_status(paths, child)?;
            }
            if let Some(monitor) = monitor.as_mut() {
                monitor.finish(paths)?;
            }
            let status = wait_for_child_after_stop(child, cleanup)?;
            if let Some(monitor) = monitor.as_ref() {
                memory::stop(&monitor.unit);
            }
            if let Some(writer) = prompt_writer {
                let _ = writer.join();
            }
            if let Some(status) = status {
                let status = if monitor.is_some() {
                    scoped_status(paths, status)
                } else {
                    status
                };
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
    result: &crate::timeline::RunResult,
) -> Result<()> {
    let message_output = result.message.as_deref().unwrap_or_default();
    if paths.read_exit()?.is_some() {
        return Ok(());
    }
    let status_code = exit_status_code(status);
    let lifecycle = meta
        .lifecycle
        .as_ref()
        .context("computer-use run has no lifecycle record")?;
    let reason = if memory_oom_reason(meta, status_code).is_some() {
        Some(WorkerTerminationReason::MemoryLimit)
    } else {
        lifecycle
            .termination_reason
            .or_else(|| (status_code != 0).then_some(WorkerTerminationReason::ModelFailure))
    };
    let cleanup = match lifecycle.cleanup {
        WorkerCleanupState::Uncertain => WorkerCleanupState::Uncertain,
        _ => WorkerCleanupState::Complete,
    };
    let outcome = computer_use_outcome(
        status_code,
        reason,
        !log_output.is_empty(),
        !message_output.is_empty(),
    );
    let terminal_error =
        detect_backend_terminal_error(&meta.backend, status_code, log_output, message_output);
    let exit_reason = memory_oom_reason(meta, status_code).or_else(|| {
        reason.map(|reason| {
            computer_use_reason_text(
                reason,
                meta,
                lifecycle,
                status_code,
                terminal_error.as_ref().map(|error| error.reason()),
            )
        })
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
            lifecycle.observed_message_bytes =
                result.message.as_ref().map(|message| message.len() as u64);
            if lifecycle.cleanup != WorkerCleanupState::Uncertain {
                lifecycle.cleanup = cleanup;
            }
        }
    })?;
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: status.signal(),
            status: status_code,
            end_timestamp: Utc::now(),
            reason: exit_reason,
        },
        if reason == Some(WorkerTerminationReason::UserCancellation) {
            "cancelled"
        } else {
            "exited"
        },
    )?;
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
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status,
            end_timestamp: Utc::now(),
            reason: Some(text),
        },
        match reason {
            WorkerTerminationReason::UserCancellation => "cancelled",
            WorkerTerminationReason::SupervisorCrash => "executor-lost",
            _ => "exited",
        },
    )?;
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
pub(crate) struct ProcessIdentity {
    pub process_group_id: i32,
    pub start_time_ticks: Option<u64>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum StopAttempt {
    Terminated,
    AlreadyGone,
    Uncertain(String),
}

pub(crate) fn process_identity(pid: u32) -> Result<ProcessIdentity> {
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

pub(crate) fn process_start_time_ticks(pid: u32) -> Option<u64> {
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

pub(crate) fn process_owner_token(pid: u32, environment_name: &str) -> Result<Option<String>> {
    #[cfg(target_os = "linux")]
    {
        let bytes = fs::read(format!("/proc/{pid}/environ"))
            .with_context(|| format!("read process ownership environment for pid {pid}"))?;
        let prefix = format!("{environment_name}=");
        Ok(bytes
            .split(|byte| *byte == 0)
            .filter_map(|value| std::str::from_utf8(value).ok())
            .find_map(|value| value.strip_prefix(&prefix).map(str::to_owned)))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, environment_name);
        bail!("owned computer-use cleanup cannot inspect process ownership on this host")
    }
}

pub(crate) fn validate_owned_identity(
    pid: u32,
    expected_group: i32,
    expected_start: Option<u64>,
    ownership_token: &str,
    environment_name: &str,
) -> StopAttempt {
    validate_owned_identity_reading(
        pid,
        expected_group,
        expected_start,
        ownership_token,
        environment_name,
        &process_owner_token,
    )
}

/// The identity is read from `/proc` in several steps, so the process can exit
/// between them. A read that fails because the process has exited or become a
/// zombie proves it gone; any other failed read leaves ownership unproven.
fn validate_owned_identity_reading(
    pid: u32,
    expected_group: i32,
    expected_start: Option<u64>,
    ownership_token: &str,
    environment_name: &str,
    read_owner_token: &dyn Fn(u32, &str) -> Result<Option<String>>,
) -> StopAttempt {
    let unproven = |detail: String| {
        if process_exited(pid) {
            StopAttempt::AlreadyGone
        } else {
            StopAttempt::Uncertain(detail)
        }
    };
    if pid == 0 || pid == std::process::id() || expected_group <= 0 {
        return StopAttempt::Uncertain(format!(
            "refused invalid recorded child identity pid={pid} pgid={expected_group}"
        ));
    }

    if process_is_zombie(pid) {
        return StopAttempt::AlreadyGone;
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

    if let Some(expected_start) = expected_start {
        match process_start_time_ticks(pid) {
            Some(current_start) if current_start == expected_start => {}
            Some(current_start) => {
                return StopAttempt::Uncertain(format!(
                    "process start identity mismatch for pid {pid}: recorded {expected_start}, current {current_start}"
                ));
            }
            None => {
                return unproven(format!(
                    "could not read process start identity for pid {pid}"
                ));
            }
        }
    }

    if ownership_token.is_empty() {
        return StopAttempt::Uncertain("run has no ownership token".to_owned());
    }
    match read_owner_token(pid, environment_name) {
        Ok(Some(token)) if token == ownership_token => {}
        Ok(Some(_)) => {
            return StopAttempt::Uncertain(format!(
                "process ownership token mismatch for pid {pid}"
            ));
        }
        Ok(None) => {
            return unproven(format!(
                "process pid {pid} does not carry the recorded ownership token"
            ));
        }
        Err(error) => {
            return unproven(format!("cannot verify process ownership: {error:#}"));
        }
    }

    StopAttempt::Terminated
}

/// Whether `pid` has exited: it no longer exists, is a zombie awaiting
/// reaping, or the kernel is already tearing it down.
fn process_exited(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    if fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| stat_shows_exit(&stat)) {
        return true;
    }
    #[cfg(unix)]
    {
        let probe = unsafe { libc::kill(pid as libc::pid_t, 0) };
        probe == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// A `/proc/<pid>/stat` line of a zombie, or of a process past the start of
/// `do_exit` (`PF_EXITING`). An exiting process can release its memory, and
/// with it the environment that carries an owner token, well before it becomes
/// a zombie.
fn stat_shows_exit(stat: &str) -> bool {
    const PF_EXITING: u64 = 0x4;
    let Some((_, fields)) = stat.rsplit_once(')') else {
        return false;
    };
    // Fields after the command name: state, ppid, pgrp, session, tty_nr,
    // tpgid, flags.
    let fields: Vec<&str> = fields.split_whitespace().collect();
    fields
        .first()
        .is_some_and(|state| *state == "Z" || *state == "X")
        || fields
            .get(6)
            .and_then(|flags| flags.parse::<u64>().ok())
            .is_some_and(|flags| flags & PF_EXITING != 0)
}

fn process_is_zombie(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return false;
        };
        let Some((_, fields)) = stat.rsplit_once(')') else {
            return false;
        };
        fields.split_whitespace().next() == Some("Z")
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        false
    }
}

pub(crate) fn stop_owned_identity(
    pid: u32,
    expected_group: i32,
    expected_start: Option<u64>,
    ownership_token: &str,
    environment_name: &str,
) -> Result<StopAttempt> {
    let validation = validate_owned_identity(
        pid,
        expected_group,
        expected_start,
        ownership_token,
        environment_name,
    );
    if !matches!(validation, StopAttempt::Terminated) {
        return Ok(validation);
    }
    let group = expected_group;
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
    let Some(start) = lifecycle.child_start_time_ticks else {
        return StopAttempt::Uncertain("run has no recorded child start time".to_owned());
    };
    validate_owned_identity(
        pid,
        expected_group,
        Some(start),
        &lifecycle.ownership_token,
        OWNER_TOKEN_ENV,
    )
}

fn validate_ordinary_child(meta: &RunMeta) -> StopAttempt {
    let Some(pid) = meta.child_pid else {
        return StopAttempt::Uncertain("run has no recorded child pid".into());
    };
    let Some(start) = meta.child_start_time_ticks else {
        return StopAttempt::Uncertain("run has no recorded child start time".into());
    };
    if pid == 0 || pid == std::process::id() {
        return StopAttempt::Uncertain("invalid recorded child pid".into());
    }
    if process_is_zombie(pid) {
        return StopAttempt::AlreadyGone;
    }
    let group = unsafe { libc::getpgid(pid as libc::pid_t) };
    if group < 0 {
        return if std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            StopAttempt::AlreadyGone
        } else {
            StopAttempt::Uncertain("could not inspect child process group".into())
        };
    }
    if group != pid as i32 {
        return StopAttempt::Uncertain(format!("child {pid} is not its recorded group leader"));
    }
    match process_start_time_ticks(pid) {
        Some(actual) if actual == start => StopAttempt::Terminated,
        Some(actual) => StopAttempt::Uncertain(format!(
            "process start identity mismatch for pid {pid}: recorded {start}, current {actual}"
        )),
        None => StopAttempt::Uncertain(format!("could not inspect child start time for pid {pid}")),
    }
}

/// A zombie keeps its start time until its parent reaps it, but has exited.
pub(crate) fn recorded_process_alive(pid: u32, start: u64) -> bool {
    process_start_time_ticks(pid) == Some(start) && !process_is_zombie(pid)
}

fn recorded_process_gone(pid: Option<u32>, start: Option<u64>) -> bool {
    let (Some(pid), Some(start)) = (pid, start) else {
        return false;
    };
    match process_start_time_ticks(pid) {
        Some(actual) if actual != start => true,
        Some(_) => process_is_zombie(pid),
        None => !Path::new(&format!("/proc/{pid}")).exists(),
    }
}

/// How a launch whose launcher is gone stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchConclusion {
    /// Its supervisor and backend child are both recorded.
    Completed,
    /// It never recorded a child, and the run is now ended launch-failed, so
    /// its supervisor, if one is still starting, starts no backend.
    Failed,
    /// Its supervisor holds the launch fence, between its last check that the
    /// run has not ended and recording the child it starts.
    InProgress,
    /// It never recorded a child, and the memory scope a backend may have
    /// started in could not be shown empty, so the run is not ended.
    ScopeHeld {
        unit: String,
        cgroup: Option<String>,
        failure: String,
    },
}

/// Conclude the launch of `paths`, whose launcher is gone, under its launch
/// fence: completed when its supervisor and child are recorded, otherwise
/// ended launch-failed with `reason` once the memory scope a backend may
/// have started in is shown empty, and held while it is not.
pub fn conclude_launch(paths: &RunPaths, reason: &str) -> Result<LaunchConclusion> {
    crate::admission::reconcile_run(paths)?;
    if let Some(entry) = crate::admission::local(paths)? {
        if entry.phase == crate::admission::Phase::Queued
            && recorded_process_alive(entry.waiter_pid, entry.waiter_start_time_ticks)
            && paths.read_exit_unchecked()?.is_none()
        {
            return Ok(LaunchConclusion::Completed);
        }
    }
    let Some(_fence) = paths.try_launch_fence()? else {
        return Ok(LaunchConclusion::InProgress);
    };
    let meta = paths.read_meta()?;
    if meta.supervisor_pid.is_some() && meta.child_pid.is_some() {
        return Ok(LaunchConclusion::Completed);
    }
    if let Some(memory) = meta.memory.as_ref() {
        if let Some(unit) = memory.unit.as_deref() {
            let emptied = match (memory.cgroup.as_deref(), scope_identity(paths)) {
                (Some(cgroup), Ok(identity)) => memory::empty_scope(cgroup, identity),
                (Some(_), Err(failure)) => Err(failure),
                (None, _) => Err("the run records no control group for the scope".to_owned()),
            };
            if let Err(failure) = emptied {
                return Ok(LaunchConclusion::ScopeHeld {
                    unit: unit.to_owned(),
                    cgroup: memory.cgroup.clone(),
                    failure,
                });
            }
        }
    }
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason.to_owned()),
        },
        "launch-failed",
    )?;
    Ok(LaunchConclusion::Failed)
}

/// The identity of the scope generation the helper of `paths` recorded, none
/// when it recorded none.
fn scope_identity(paths: &RunPaths) -> std::result::Result<Option<memory::ScopeIdentity>, String> {
    let file = paths.dir.join(SCOPE_IDENTITY);
    match fs::read(&file) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| format!("read the scope identity {}: {error}", file.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!(
            "read the scope identity {}: {error}",
            file.display()
        )),
    }
}

pub fn reconcile_lost_executor(paths: &RunPaths) -> Result<Option<ExitRecord>> {
    let meta = paths.read_meta()?;
    if meta.hosted.is_some() {
        return Ok(None);
    }
    if meta.lifecycle.is_some() || paths.read_exit()?.is_some() {
        return paths.read_exit();
    }
    if !recorded_process_gone(meta.supervisor_pid, meta.supervisor_start_time_ticks)
        || (meta.codex_daemon.is_none()
            && !recorded_process_gone(meta.child_pid, meta.child_start_time_ticks))
    {
        return Ok(None);
    }
    let reason = if meta.codex_daemon.is_some() {
        "executor-lost: shared daemon supervisor disappeared; turn and tool outcomes are unknown"
            .into()
    } else {
        format!(
            "executor-lost: supervisor {:?} and child {:?} disappeared before recording an exit",
            meta.supervisor_pid, meta.child_pid
        )
    };
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason),
        },
        "executor-lost",
    )?;
    paths.read_exit()
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct CancelOutcome {
    pub handle: String,
    pub command_id: String,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn cancellation_recorded(paths: &RunPaths, command_id: &str) -> bool {
    fs::read_to_string(&paths.events).ok().is_some_and(|log| {
        log.lines().any(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .is_some_and(|event| {
                    event["kind"] == "cancelled" && event["data"]["command_id"] == command_id
                })
        })
    })
}

pub fn cancel_run(
    paths: &RunPaths,
    command_id: &str,
    reason: Option<&str>,
) -> Result<CancelOutcome> {
    crate::hosted::refuse_unwatched(paths, "cancel")?;
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    if crate::admission::cancel(
        paths,
        command_id,
        reason.unwrap_or("queued launch cancelled"),
    )? {
        return Ok(CancelOutcome {
            handle: paths.handle.clone(),
            command_id: command_id.into(),
            outcome: "accepted".into(),
            reason: reason.map(str::to_owned),
        });
    }
    if paths.read_meta()?.codex_daemon.is_some() {
        return crate::daemon::cancel(paths, command_id, reason);
    }
    if command_id.trim().is_empty() {
        bail!("command id must not be empty");
    }
    // A cancel that meets a reroute carrying the run's work over is a cancel
    // of the work: the reroute starts no continuation after it and cancels
    // one it started.
    crate::reroute::record_cancel(paths, command_id)?;
    let finished = |outcome: &str, reason: Option<String>| CancelOutcome {
        handle: paths.handle.clone(),
        command_id: command_id.into(),
        outcome: outcome.into(),
        reason,
    };
    let started = paths.with_cancel_lock(|| {
        let meta = paths.read_meta()?;
        if let Some(existing) = meta
            .cancel_commands
            .iter()
            .find(|entry| entry.command_id == command_id)
        {
            let outcome = if existing.outcome == "in-flight" {
                "accepted"
            } else {
                &existing.outcome
            };
            return Ok(Err(finished(outcome, existing.reason.clone())));
        }
        let rejection = if paths.read_exit()?.is_some() {
            Some("run is already terminal".to_owned())
        } else {
            let queued = meta
                .lifecycle
                .as_ref()
                .is_some_and(|l| l.state == WorkerLifecycleState::AwaitingContext);
            let ownership = if queued {
                StopAttempt::Terminated
            } else if meta.lifecycle.is_some() {
                validate_owned_process(&meta)
            } else {
                validate_ordinary_child(&meta)
            };
            match ownership {
                StopAttempt::Uncertain(detail) => Some(detail),
                StopAttempt::AlreadyGone => Some("recorded child is already gone".into()),
                StopAttempt::Terminated => None,
            }
        };
        if let Some(detail) = rejection {
            paths.modify_meta(|stored| {
                stored.cancel_commands.push(CancelCommand {
                    command_id: command_id.into(),
                    outcome: "rejected".into(),
                    reason: Some(detail.clone()),
                })
            })?;
            return Ok(Err(finished("rejected", Some(detail))));
        }
        paths.modify_meta(|stored| {
            stored.cancel_commands.push(CancelCommand {
                command_id: command_id.into(),
                outcome: "in-flight".into(),
                reason: None,
            })
        })?;
        let (requester, _) = crate::events::capture_caller(None, None);
        crate::events::emit_best_effort(
            paths,
            "cancel-requested",
            json!({"command_id": command_id, "requester": requester, "reason": reason}),
        );
        if meta.lifecycle.is_some() {
            paths
                .modify_meta(|stored| stored.cancel_signal_command_id = Some(command_id.into()))?;
            cancel_computer_use_run(paths)?;
            return Ok(Ok(None));
        }
        let latest = paths.read_meta()?;
        if !matches!(validate_ordinary_child(&latest), StopAttempt::Terminated) {
            let detail = "run exited before the signal was sent".to_owned();
            paths.modify_meta(|stored| {
                if let Some(command) = stored
                    .cancel_commands
                    .iter_mut()
                    .find(|entry| entry.command_id == command_id)
                {
                    command.outcome = "rejected".into();
                    command.reason = Some(detail.clone());
                }
            })?;
            return Ok(Err(finished("rejected", Some(detail))));
        }
        let pid = latest.child_pid.expect("validated child has a pid");
        let sent_at = Utc::now();
        if unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGTERM) } != 0 {
            let detail = format!("signal failed: {}", std::io::Error::last_os_error());
            paths.modify_meta(|stored| {
                if let Some(command) = stored
                    .cancel_commands
                    .iter_mut()
                    .find(|entry| entry.command_id == command_id)
                {
                    command.outcome = "rejected".into();
                    command.reason = Some(detail.clone());
                }
            })?;
            return Ok(Err(finished("rejected", Some(detail))));
        }
        paths.modify_meta(|stored| {
            stored.cancel_signal_command_id = Some(command_id.into());
            stored.cancel_signal_sent = Some(CancelSignal {
                command_id: command_id.into(),
                sent_at,
            });
        })?;
        Ok(Ok(Some(pid)))
    })?;
    let pid = match started {
        Ok(pid) => pid,
        Err(outcome) => return Ok(outcome),
    };
    let deadline = Instant::now() + CLEANUP_WAIT;
    while paths.read_exit()?.is_none() && Instant::now() < deadline {
        thread::sleep(SUPERVISOR_POLL);
    }
    if let Some(pid) = pid {
        let latest = paths.read_meta()?;
        if paths.read_exit()?.is_none()
            && latest.child_pid == Some(pid)
            && matches!(validate_ordinary_child(&latest), StopAttempt::Terminated)
        {
            let _ = unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
            let deadline = Instant::now() + CLEANUP_WAIT;
            while paths.read_exit()?.is_none() && Instant::now() < deadline {
                thread::sleep(SUPERVISOR_POLL);
            }
        }
    }
    let outcome = if paths
        .read_exit()?
        .as_ref()
        .is_some_and(|exit| exit.kind.as_deref() == Some("cancelled"))
        && cancellation_recorded(paths, command_id)
    {
        "applied"
    } else {
        "accepted"
    };
    paths.with_cancel_lock(|| {
        paths.modify_meta(|stored| {
            if let Some(command) = stored
                .cancel_commands
                .iter_mut()
                .find(|entry| entry.command_id == command_id)
            {
                command.outcome = outcome.into();
            }
        })
    })?;
    Ok(finished(outcome, None))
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
    let pid = meta.child_pid.context("run has no recorded child pid")?;
    let group = lifecycle
        .process_group_id
        .context("run has no recorded process group")?;
    stop_owned_identity(
        pid,
        group,
        lifecycle.child_start_time_ticks,
        &lifecycle.ownership_token,
        OWNER_TOKEN_ENV,
    )
}

/// Every process group that still carries a running process, from one
/// `/proc` listing; none when `/proc` cannot be listed, so a caller then
/// proves nothing about any group. A zombie holds nothing and keeps no group
/// alive.
pub(crate) fn running_process_groups() -> Option<std::collections::HashSet<i32>> {
    #[cfg(target_os = "linux")]
    {
        let mut groups = std::collections::HashSet::new();
        for entry in fs::read_dir("/proc").ok()? {
            let Ok(entry) = entry else { continue };
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let Some((_, fields)) = stat.rsplit_once(')') else {
                continue;
            };
            let mut fields = fields.split_whitespace();
            let state = fields.next();
            // Fields after the state: ppid, pgrp.
            let Some(pgrp) = fields.nth(1).and_then(|value| value.parse::<i32>().ok()) else {
                continue;
            };
            if state != Some("Z") {
                groups.insert(pgrp);
            }
        }
        Some(groups)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// List the live processes whose process group is `group`.
fn process_group_members(group: i32) -> Result<Vec<u32>> {
    #[cfg(target_os = "linux")]
    {
        let mut members = Vec::new();
        for entry in fs::read_dir("/proc").context("list /proc")? {
            let Ok(entry) = entry else { continue };
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            // Fields after the command name: state, ppid, pgrp.
            let pgrp = stat
                .rsplit_once(')')
                .and_then(|(_, fields)| fields.split_whitespace().nth(2))
                .and_then(|value| value.parse::<i32>().ok());
            if pgrp == Some(group) {
                members.push(pid);
            }
        }
        Ok(members)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = group;
        bail!("owned computer-use cleanup cannot list process groups on this host")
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
        // A zombie stays in its group until reaped, but has exited and no
        // longer has the environment that carries an owner token.
        let members: Vec<u32> = process_group_members(group)?
            .into_iter()
            .filter(|member| !process_is_zombie(*member))
            .collect();
        if members.is_empty() {
            return Ok(StopAttempt::AlreadyGone);
        }
        // With the leader gone its PGID can be reused by an unrelated group,
        // so a surviving member must still carry this run's owner token.
        let owned = members.into_iter().any(|member| {
            process_owner_token(member, OWNER_TOKEN_ENV)
                .ok()
                .flatten()
                .is_some_and(|token| token == lifecycle.ownership_token)
        });
        if lifecycle.ownership_token.is_empty() || !owned {
            return Ok(StopAttempt::Uncertain(format!(
                "no member of recorded process group {group} carries the run's ownership token"
            )));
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
        // A terminal run keeps its outcome and a playground it retained for a
        // warm resume, which only `close` ends; cleanup it still owes is
        // finished.
        let retained = meta
            .lifecycle
            .as_ref()
            .and_then(|lifecycle| lifecycle.playground.as_ref())
            .is_some_and(|resource| resource.state == PlaygroundState::Retained);
        if !retained {
            close_playground_resource(paths, false)?;
        }
        wait_for_host_cleanup(paths)?;
        return Ok(());
    }
    if meta.cancel_signal_command_id.is_none() {
        let command_id = format!(
            "cancel-{}-{}",
            std::process::id(),
            Utc::now().timestamp_micros()
        );
        let (requester, _) = crate::events::capture_caller(None, None);
        crate::events::emit_best_effort(
            paths,
            "cancel-requested",
            json!({"command_id": command_id, "requester": requester, "reason": null}),
        );
        paths.modify_meta(|stored| stored.cancel_signal_command_id = Some(command_id))?;
    }
    if meta
        .lifecycle
        .as_ref()
        .is_some_and(|lifecycle| lifecycle.state == WorkerLifecycleState::AwaitingContext)
        && cancel_queued_follow_up(paths)?
    {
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
    close_playground_resource(paths, false)?;
    wait_for_host_cleanup(paths)?;
    Ok(())
}

/// Cancel a round still waiting in its parent's queue. The keeper dispatches
/// under the parent's queue lock, so the state is re-read under that lock;
/// `false` means the round was dispatched first and is cancelled as live.
fn cancel_queued_follow_up(paths: &RunPaths) -> Result<bool> {
    let follow_up = paths
        .read_follow_up()?
        .context("queued computer-use run has no follow-up link")?;
    let parent_paths = paths_for_directory(&paths.dir.with_file_name(&follow_up.parent_handle))?;
    parent_paths.with_queue_lock(|| {
        if paths.read_exit()?.is_some() {
            return Ok(true);
        }
        let awaiting = paths
            .read_meta()?
            .lifecycle
            .is_some_and(|lifecycle| lifecycle.state == WorkerLifecycleState::AwaitingContext);
        if !awaiting {
            return Ok(false);
        }
        paths.modify_meta(|stored| {
            if let Some(lifecycle) = stored.lifecycle.as_mut() {
                lifecycle.state = WorkerLifecycleState::Aborted;
                lifecycle.round = WorkerRoundState::Aborted;
                lifecycle.termination_reason = Some(WorkerTerminationReason::UserCancellation);
                lifecycle.outcome = Some(WorkerOutcome::None);
                lifecycle.cleanup = WorkerCleanupState::Complete;
            }
        })?;
        paths.write_terminal_once(
            &ExitRecord {
                kind: None,
                signal: None,
                status: 130,
                end_timestamp: Utc::now(),
                reason: Some(
                    "user-cancellation: queued follow-up cancelled before dispatch".to_owned(),
                ),
            },
            "cancelled",
        )?;
        Ok(true)
    })
}

fn wait_for_host_cleanup(paths: &RunPaths) -> Result<()> {
    let deadline = Instant::now() + CLEANUP_WAIT;
    loop {
        let meta = paths.read_meta()?;
        let Some(lifecycle) = meta.lifecycle.as_ref() else {
            return Ok(());
        };
        if !host_cleanup_pending(lifecycle) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("computer-use cleanup did not reach a terminal state");
        }
        thread::sleep(SUPERVISOR_POLL);
    }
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
            .is_some_and(|(pid, start)| recorded_process_alive(pid, start));
        if !supervisor_alive {
            let reservation_error = release_recorded_reservation(paths)
                .err()
                .map(|error| format!("{error:#}"));
            if let Some(detail) = reservation_error {
                annotate_exit_with_reservation_uncertainty(paths, &detail)?;
            }
            if lifecycle
                .playground
                .as_ref()
                .is_some_and(|resource| resource.state != PlaygroundState::Retained)
            {
                if let Err(error) = close_playground_resource(paths, false) {
                    annotate_exit_with_playground_uncertainty(paths, &format!("{error:#}"))?;
                }
            } else {
                reconcile_retained_playground(paths)?;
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
    if recorded_process_alive(supervisor_pid, supervisor_start) {
        return Ok(None);
    }

    let reservation_error = release_recorded_reservation(paths)
        .err()
        .map(|error| format!("{error:#}"));
    let playground_error = close_playground_resource(paths, false)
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
    if let Some(detail) = playground_error {
        annotate_exit_with_playground_uncertainty(paths, &detail)?;
    }
    paths.read_exit()
}

fn reconcile_retained_playground(paths: &RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    let Some(resource) = meta
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.as_ref())
    else {
        return Ok(());
    };
    if resource.state != PlaygroundState::Retained {
        return Ok(());
    }
    if Utc::now() >= resource.lifetime_deadline {
        return close_playground_resource(paths, false);
    }
    let (Some(pid), Some(process_group_id)) = (resource.pid, resource.process_group_id) else {
        return Ok(());
    };
    match validate_owned_identity(
        pid,
        process_group_id,
        resource.start_time_ticks,
        &resource.ownership_token,
        PLAYGROUND_OWNER_TOKEN_ENV,
    ) {
        StopAttempt::Terminated => Ok(()),
        StopAttempt::AlreadyGone => {
            paths.modify_meta(|meta| {
                if let Some(resource) = meta
                    .lifecycle
                    .as_mut()
                    .and_then(|lifecycle| lifecycle.playground.as_mut())
                {
                    resource.state = PlaygroundState::Closed;
                    resource.cleanup = WorkerCleanupState::Complete;
                    resource.closed_at = Some(Utc::now());
                }
            })?;
            Ok(())
        }
        StopAttempt::Uncertain(detail) => mark_playground_uncertain(paths, &detail),
    }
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
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason),
        },
        "launch-failed",
    )?;
    Ok(())
}

fn computer_use_outcome(
    status: i32,
    reason: Option<WorkerTerminationReason>,
    has_output: bool,
    has_message: bool,
) -> WorkerOutcome {
    if status == 0 && reason.is_none() {
        return WorkerOutcome::Complete;
    }
    if !has_output && !has_message {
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
        WorkerTerminationReason::MemoryLimit => memory_oom_reason(meta, status)
            .unwrap_or_else(|| "scope memory limit reached".to_owned()),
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
        WorkerTerminationReason::PlaygroundStartupFailed => lifecycle
            .playground
            .as_ref()
            .and_then(|resource| resource.error.clone())
            .unwrap_or_else(|| "foreground cu playground did not start".to_owned()),
        WorkerTerminationReason::PlaygroundReadinessFailed => lifecycle
            .playground
            .as_ref()
            .and_then(|resource| resource.error.clone())
            .unwrap_or_else(|| "foreground cu playground did not become ready".to_owned()),
        WorkerTerminationReason::PlaygroundOwnershipMismatch => lifecycle
            .playground
            .as_ref()
            .and_then(|resource| resource.error.clone())
            .unwrap_or_else(|| "foreground cu playground ownership could not be proven".to_owned()),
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
        WorkerTerminationReason::Superseded => "replaced by a newer queued follow-up".to_owned(),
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

/// The backend session a live run's log names so far, for a run whose
/// record has not identified one yet.
pub fn logged_session_id(paths: &RunPaths) -> Option<String> {
    let meta = paths.read_meta().ok()?;
    if crate::codex::is_app_server(&meta) {
        return None;
    }
    extract_backend_session_id(&meta.backend, &read_log(&paths.log).ok()?)
}

fn extract_backend_session_id(backend: &str, output: &str) -> Option<String> {
    match backend {
        "antigravity" => extract_antigravity_session_id(output),
        "claude" => extract_claude_session_id(output),
        "codex" => extract_codex_session_id(output),
        "opencode" => extract_opencode_session_id(output),
        "pi" => output
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find_map(|record| {
                if record["type"] == "session" {
                    record["id"].as_str().map(str::to_owned)
                } else if record["type"] == "response"
                    && record["command"] == "get_state"
                    && record["id"] == "delegate-fork-session"
                    && record["success"] == true
                {
                    record["data"]["sessionId"].as_str().map(str::to_owned)
                } else {
                    None
                }
            }),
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

pub(crate) fn paths_for_directory(run_dir: &Path) -> Result<RunPaths> {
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

pub(crate) fn install_new_session(command: &mut Command, parent_death_kill: bool) -> Result<()> {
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
    let meta = paths.read_meta().ok();
    if meta.as_ref().is_some_and(|meta| meta.lifecycle.is_some()) {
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
    paths.write_terminal_once(
        &ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some(reason),
        },
        if meta.as_ref().is_some_and(|meta| meta.child_pid.is_some()) {
            "exited"
        } else {
            "launch-failed"
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod playground_cancel_load_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn pi_fork_completion_records_the_child_and_rpc_identity() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/pi-fork-identity-{}", std::process::id()));
        let paths = crate::RunStore::new(&root)
            .create_run(Some("fork"), "pi")
            .unwrap();
        let mut meta = orphan_meta(0, "fixture");
        meta.lifecycle = None;
        meta.mode = RunMode::Fork;
        meta.session_id = None;
        meta.argv = vec!["--fork".into(), "parent-session".into()];
        paths.write_meta(&meta).unwrap();
        fs::write(&paths.log, r#"{"type":"session","id":"child-session"}"#).unwrap();
        finish_run(&paths, ExitStatus::from_raw(0)).unwrap();
        assert_eq!(
            paths.read_meta().unwrap().session_id.as_deref(),
            Some("child-session")
        );
        let response = r#"{"type":"response","id":"delegate-fork-session","command":"get_state","success":true,"data":{"sessionId":"rpc-child-session"}}"#;
        assert_eq!(
            extract_backend_session_id("pi", response).as_deref(),
            Some("rpc-child-session")
        );
        assert_eq!(
            extract_backend_session_id(
                "pi",
                &response.replace("delegate-fork-session", "unrelated-request")
            ),
            None
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pi_executor_identity_requires_a_native_session_header() {
        assert_eq!(
            extract_backend_session_id("pi", r#"{"type":"session","id":"forked-session"}"#),
            Some("forked-session".into())
        );
        assert_eq!(
            extract_backend_session_id(
                "pi",
                r#"{"type":"message","id":"message-id","message":{"role":"assistant"}}"#
            ),
            None
        );
    }

    #[test]
    fn a_reused_pid_is_gone_for_the_recorded_start_time() {
        let pid = std::process::id();
        let actual = super::process_start_time_ticks(pid).unwrap();
        assert!(!super::recorded_process_gone(Some(pid), Some(actual)));
        assert!(super::recorded_process_gone(Some(pid), Some(actual + 1)));
    }
    use super::*;
    use crate::route::Validated;
    use crate::store::RunMode;
    use chrono::Duration as ChronoDuration;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static PLAYGROUND_TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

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
        let output =
            format!("{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{id}\"}}\n");
        assert_eq!(
            extract_backend_session_id("claude", &output),
            Some(id.to_owned())
        );
    }

    fn orphan_meta(process_group_id: i32, ownership_token: &str) -> RunMeta {
        let started = Utc::now();
        let deadline = started + ChronoDuration::seconds(30);
        let mut lifecycle = ComputerUseLifecycle::new(30, deadline, ownership_token.to_owned());
        lifecycle.process_group_id = Some(process_group_id);
        RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
            route: crate::Route {
                validated: Validated,
                author: None,
                review: None,
                selection_kind: crate::SelectionKind::Resolved,
                backend: "pi".to_owned(),
                effort: "low".to_owned(),
                model: "fake".to_owned(),
                profile: "computer-use".to_owned(),
                provider: "fixture".to_owned(),
                route_version: "test".to_owned(),
                stability: "stable".to_owned(),
                cross_pool: None,
                operator_named: false,
                unrouted: None,
                base_profile: None,
                canonical_model: None,
                backend_model: None,
                reason: None,
                direction: None,
                baseline: None,
            },
            backend: "pi".to_owned(),
            mode: RunMode::Run,
            program: "pi".to_owned(),
            argv: Vec::new(),
            cwd: std::path::PathBuf::from("/"),
            repo: std::path::PathBuf::from("/"),
            brief_path: std::path::PathBuf::from("/brief"),
            brief_source: "test".to_owned(),
            label: "orphan".to_owned(),
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: None,
            child_pid: None,
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp: started,
            first_output_deadline: deadline,
            first_output_timeout_secs: 5,
            stall_after_secs: crate::activity::DEFAULT_STALL_AFTER,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            arc: None,
            lifecycle: Some(lifecycle),
            hosted: None,
        }
    }

    #[test]
    fn memory_scope_helper_is_the_launching_image() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/scope-helper-{}", std::process::id()));
        let paths = crate::RunStore::new(&root)
            .create_run(Some("scope-helper"), "pi")
            .unwrap();
        let mut meta = orphan_meta(0, "fixture-owner");
        meta.memory = Some(memory::MemoryLimit {
            requested_bytes: 1024,
            total_bytes: 2048,
            cpu_quota: None,
            high_bytes: None,
            slice: None,
            host_reserve_bytes: None,
            mechanism: None,
            rejected: Vec::new(),
            enclosing_bytes: None,
            applied: false,
            unavailable_reason: None,
            unit: None,
            cgroup: None,
            oom_kill: 0,
            oom_kill_observed: false,
            effective_bytes: None,
        });
        let scope = memory::Scope {
            unit: "fixture-scope".into(),
            cgroup: "/fixture.slice/fixture-scope.scope".into(),
            verbatim: None,
        };
        let command = backend_command(&paths, &meta, false, Some(&scope)).unwrap();
        let args: Vec<_> = command.get_args().collect();
        let helper = args.iter().position(|arg| *arg == "__scope_exec").unwrap();
        assert_eq!(
            args[helper - 1],
            std::ffi::OsStr::new(&format!("/proc/{}/exe", std::process::id()))
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn runtime_prompt_binding_moves_large_claude_and_pi_briefs_to_stdin() {
        for backend in ["claude", "pi"] {
            let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
                "target/runtime-prompt-{}-{backend}",
                std::process::id()
            ));
            let store = crate::RunStore::new(&root);
            let paths = store.create_run(Some("runtime-prompt"), backend).unwrap();
            let mut meta = orphan_meta(0, "fixture-owner");
            meta.backend = backend.into();
            meta.program = backend.into();
            let brief = "a".repeat(140_000);
            meta.argv = vec!["--".into(), brief.clone()];
            paths.write_meta(&meta).unwrap();
            paths.write_brief(&brief).unwrap();
            bind_reservation(
                &paths,
                &Reservation {
                    session_id: "fixture-reservation".into(),
                    owner_pid: std::process::id(),
                    owner_tag: "fixture-owner".into(),
                },
            )
            .unwrap();
            let bound = paths.read_meta().unwrap();
            assert!(
                bound.prompt_on_stdin,
                "{backend} runtime brief remains an argument"
            );
            assert_eq!(bound.argv, ["--"]);
            assert!(paths.read_brief().unwrap().starts_with(&brief));
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    fn spawn_group_leader(token: Option<&str>) -> std::process::Child {
        use std::os::unix::process::CommandExt;
        let mut command = Command::new("sleep");
        command
            .arg("30")
            .process_group(0)
            .env_remove(OWNER_TOKEN_ENV);
        if let Some(token) = token {
            command.env(OWNER_TOKEN_ENV, token);
        }
        command.spawn().unwrap()
    }

    #[test]
    fn an_orphaned_group_is_killed_only_when_a_member_carries_the_owner_token() {
        let mut foreign = spawn_group_leader(None);
        let reused = orphan_meta(foreign.id() as i32, "orphan-owner");
        let attempt = kill_recorded_process_group(&reused).unwrap();
        let foreign_survived = foreign.try_wait().unwrap().is_none();
        let _ = foreign.kill();
        let _ = foreign.wait();
        assert!(
            matches!(attempt, StopAttempt::Uncertain(_)),
            "a reused group is not proven ours: {attempt:?}"
        );
        assert!(foreign_survived, "a reused process group is never killed");

        let mut owned = spawn_group_leader(Some("orphan-owner"));
        let recorded = orphan_meta(owned.id() as i32, "orphan-owner");
        assert!(matches!(
            kill_recorded_process_group(&recorded).unwrap(),
            StopAttempt::Terminated
        ));
        let status = owned.wait().unwrap();
        assert!(!status.success(), "the owned group is stopped");
    }

    #[test]
    fn retained_playground_is_reverified_and_closed_by_its_owned_identity() {
        let root = std::env::current_dir().unwrap().join(format!(
            "target/process-playground-tests-{}-{}",
            std::process::id(),
            PLAYGROUND_TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let program = bin.join("cu");
        executable::write_executable(&program, "#!/bin/sh\nprintf '%s\\n' '{\"url\":\"http://127.0.0.1:43123/\",\"suite\":\"native\",\"fixture\":\"cu-native-playground/1\",\"extension_required\":false,\"lifecycle\":\"foreground-until-interrupted\"}'\nwhile :; do sleep 30; done\n");

        let store = RunStore::new(&root);
        let paths = store.create_run(Some("parent"), "pi").unwrap();
        let started = Utc::now();
        let deadline = started + ChronoDuration::seconds(30);
        let mut lifecycle = ComputerUseLifecycle::new(30, deadline, "backend-owner".to_owned());
        lifecycle.playground = Some(PlaygroundResource::requested(
            &paths.handle,
            deadline,
            PlaygroundRetention::Job,
        ));
        let route = crate::Route {
            validated: Validated,
            author: None,
            review: None,
            selection_kind: crate::SelectionKind::Resolved,
            backend: "pi".to_owned(),
            effort: "low".to_owned(),
            model: "fake".to_owned(),
            profile: "computer-use".to_owned(),
            provider: "fixture".to_owned(),
            route_version: "test".to_owned(),
            stability: "stable".to_owned(),
            cross_pool: None,
            operator_named: false,
            unrouted: None,
            base_profile: None,
            canonical_model: None,
            backend_model: None,
            reason: None,
            direction: None,
            baseline: None,
        };
        paths.write_brief("playground test\n").unwrap();
        paths
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
                route: route.clone(),
                backend: "pi".to_owned(),
                mode: RunMode::Run,
                program: "pi".to_owned(),
                argv: vec!["playground test\n".to_owned()],
                cwd: root.clone(),
                repo: root.clone(),
                brief_path: paths.brief.clone(),
                brief_source: "test".to_owned(),
                label: "parent".to_owned(),
                caller: None,
                caller_candidates: Vec::new(),
                consumer: None,
                t3_thread: None,
                session_id: Some("backend-session".to_owned()),
                child_pid: None,
                child_start_time_ticks: None,
                supervisor_pid: None,
                supervisor_start_time_ticks: None,
                supervisor_unit: None,
                shared_helpers: Vec::new(),
                cancel_commands: Vec::new(),
                cancel_signal_command_id: None,
                cancel_signal_sent: None,
                start_timestamp: started,
                first_output_deadline: deadline,
                first_output_timeout_secs: 5,
                stall_after_secs: crate::activity::DEFAULT_STALL_AFTER,
                first_artifact: None,
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                arc: None,
                lifecycle: Some(lifecycle),
                hosted: None,
            })
            .unwrap();

        prepare_playground_with(&paths, &program, &|_| Ok(())).unwrap();
        bind_playground_runtime(&paths).unwrap();
        assert!(paths
            .read_brief()
            .unwrap()
            .contains("CU_PLAYGROUND_URL=http://127.0.0.1:43123/"));
        let ready = paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap();
        assert_eq!(ready.state, PlaygroundState::Ready);
        let resource_id = ready.id.clone();
        let resource_pid = ready.pid.unwrap();

        paths
            .modify_meta(|meta| {
                let lifecycle = meta.lifecycle.as_mut().unwrap();
                lifecycle.state = WorkerLifecycleState::Completed;
                lifecycle.round = WorkerRoundState::Completed;
            })
            .unwrap();
        paths
            .write_exit(&ExitRecord {
                kind: None,
                signal: None,
                status: 0,
                end_timestamp: Utc::now(),
                reason: None,
            })
            .unwrap();
        finalize_playground(&paths).unwrap();
        let retained = paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap();
        assert_eq!(retained.state, PlaygroundState::Retained);
        assert_eq!(retained.id, resource_id);

        let child_paths = store.create_run(Some("child"), "pi").unwrap();
        let mut child_lifecycle = ComputerUseLifecycle::new(30, deadline, "child-owner".to_owned());
        child_lifecycle.state = WorkerLifecycleState::Created;
        child_lifecycle.playground = Some(retained.clone());
        child_paths.write_brief("warm follow-up\n").unwrap();
        child_paths
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
                route,
                backend: "pi".to_owned(),
                mode: RunMode::Resume,
                program: "pi".to_owned(),
                argv: vec!["warm follow-up\n".to_owned()],
                cwd: root.clone(),
                repo: root.clone(),
                brief_path: child_paths.brief.clone(),
                brief_source: "test".to_owned(),
                label: "child".to_owned(),
                caller: None,
                caller_candidates: Vec::new(),
                consumer: None,
                t3_thread: None,
                session_id: Some("backend-session".to_owned()),
                child_pid: None,
                child_start_time_ticks: None,
                supervisor_pid: None,
                supervisor_start_time_ticks: None,
                supervisor_unit: None,
                shared_helpers: Vec::new(),
                cancel_commands: Vec::new(),
                cancel_signal_command_id: None,
                cancel_signal_sent: None,
                start_timestamp: started,
                first_output_deadline: deadline,
                first_output_timeout_secs: 5,
                stall_after_secs: crate::activity::DEFAULT_STALL_AFTER,
                first_artifact: None,
                parent_handle: Some(paths.handle.clone()),
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                arc: None,
                lifecycle: Some(child_lifecycle),
                hosted: None,
            })
            .unwrap();

        prepare_playground_with(&child_paths, &program, &|_| Ok(())).unwrap();
        bind_playground_runtime(&child_paths).unwrap();
        let warm = child_paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap();
        assert_eq!(warm.state, PlaygroundState::Ready);
        assert_eq!(warm.id, resource_id);
        assert_eq!(warm.pid, Some(resource_pid));
        child_paths
            .modify_meta(|meta| {
                meta.lifecycle
                    .as_mut()
                    .unwrap()
                    .playground
                    .as_mut()
                    .unwrap()
                    .ownership_token = "foreign-owner".to_owned();
            })
            .unwrap();
        assert!(close_playground_resource(&child_paths, false).is_err());
        let uncertain = child_paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap();
        assert_eq!(uncertain.state, PlaygroundState::Uncertain);
        assert!(matches!(
            validate_owned_identity(
                resource_pid,
                warm.process_group_id.unwrap(),
                warm.start_time_ticks,
                &warm.ownership_token,
                PLAYGROUND_OWNER_TOKEN_ENV,
            ),
            StopAttempt::Terminated
        ));
        child_paths
            .modify_meta(|meta| {
                let resource = meta
                    .lifecycle
                    .as_mut()
                    .unwrap()
                    .playground
                    .as_mut()
                    .unwrap();
                resource.state = PlaygroundState::Ready;
                resource.cleanup = WorkerCleanupState::Pending;
                resource.error = None;
                resource.ownership_token = warm.ownership_token.clone();
            })
            .unwrap();
        close_playground_resource(&child_paths, false).unwrap();
        let closed = child_paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap();
        assert_eq!(closed.state, PlaygroundState::Closed);
        assert_eq!(closed.cleanup, WorkerCleanupState::Complete);
        assert!(matches!(
            validate_owned_identity(
                resource_pid,
                closed.process_group_id.unwrap(),
                closed.start_time_ticks,
                &closed.ownership_token,
                PLAYGROUND_OWNER_TOKEN_ENV,
            ),
            StopAttempt::AlreadyGone
        ));

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn antigravity_env_scrubbing_isolates_t3_profiles_and_preserves_standalone_gemini_home() {
        assert!(CALLER_PRIVATE_ENV.contains(&"AGY_ACP_FORCE_FILE_STORAGE"));
        assert!(CALLER_PRIVATE_ENV.contains(&"ANTIGRAVITY_APP_DATA_DIR"));
        assert!(CALLER_PRIVATE_ENV.contains(&"T3CODE_NPM_LAUNCHER_PATH"));
        assert!(CALLER_PRIVATE_ENV.contains(&"T3_ACP_MCP_AUTHORIZATION"));
        assert!(CALLER_PRIVATE_ENV.contains(&"T3_ACP_MCP_ENDPOINT"));
        assert!(CALLER_PRIVATE_ENV.contains(&"T3_ACP_MCP_NODE"));
        assert!(CALLER_PRIVATE_ENV.contains(&"T3_ACP_MCP_ENTRYPOINT"));

        // Caller inside an isolated T3 Antigravity profile: scrub GEMINI_HOME and loopback SSH_CONNECTION
        let mut t3_cmd = Command::new("agy");
        configure_antigravity_env_with(&mut t3_cmd, "antigravity", |name| match name {
            "AGY_ACP_FORCE_FILE_STORAGE" => Some("1".into()),
            "ANTIGRAVITY_APP_DATA_DIR" => Some("/t3/antigravity-acp".into()),
            "GEMINI_HOME" => Some("/t3/provider-root".into()),
            "SSH_CONNECTION" => Some(LOOPBACK_SSH_CONNECTION.into()),
            _ => None,
        });
        let envs: std::collections::HashMap<_, _> = t3_cmd
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect();
        assert_eq!(envs.get("GEMINI_HOME"), Some(&None));
        assert_eq!(envs.get("SSH_CONNECTION"), Some(&None));
        assert_eq!(
            envs.get("AGY_CLI_DISABLE_AUTO_UPDATE"),
            Some(&Some("true".into()))
        );
        assert_eq!(envs.get("BROWSER"), Some(&Some("false".into())));

        // Standalone caller with explicit GEMINI_HOME (not inside T3 profile) and real SSH_CONNECTION:
        // preserve both GEMINI_HOME and non-loopback SSH_CONNECTION.
        let mut standalone_cmd = Command::new("agy");
        configure_antigravity_env_with(&mut standalone_cmd, "antigravity", |name| match name {
            "GEMINI_HOME" => Some("/tmp/fixture-gemini".into()),
            "SSH_CONNECTION" => Some("10.0.0.2 50000 10.0.0.1 22".into()),
            _ => None,
        });
        let standalone_envs: std::collections::HashMap<_, _> = standalone_cmd
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect();
        assert!(!standalone_envs.contains_key("GEMINI_HOME"));
        assert!(!standalone_envs.contains_key("SSH_CONNECTION"));
        assert_eq!(
            standalone_envs.get("AGY_CLI_DISABLE_AUTO_UPDATE"),
            Some(&Some("true".into()))
        );
        assert_eq!(standalone_envs.get("BROWSER"), Some(&Some("false".into())));

        // Non-antigravity backend outside isolated profile does not set AGY_CLI_DISABLE_AUTO_UPDATE or BROWSER
        let mut claude_cmd = Command::new("claude");
        configure_antigravity_env_with(&mut claude_cmd, "claude", |_| None);
        assert_eq!(claude_cmd.get_envs().count(), 0);
    }

    #[test]
    fn extract_backend_session_id_handles_antigravity_stream_json() {
        let id = "4f7bfda6-e078-4c60-8b0d-15f76a97dc27";
        let log = format!(
            "{{\"event\":\"init\",\"conversation_id\":\"{id}\",\"init\":{{\"cwd\":\"/tmp\"}}}}\n"
        );
        assert_eq!(
            extract_backend_session_id("antigravity", &log).as_deref(),
            Some(id)
        );
    }
}
