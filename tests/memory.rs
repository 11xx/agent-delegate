#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::RunStore;
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One generous bound for every event a test waits on. Each wait polls the
/// event itself; the bound only catches an event that never arrives.
const EVENT_WAIT: Duration = Duration::from_secs(60);

/// A scope query answers with a single state word; anything larger is a
/// descendant's output, not an answer.
const QUERY_PIPE_LIMIT: usize = 64 * 1024;

/// The slice every test run shares, beneath the operator's
/// agent-delegate.slice.
const TEST_SLICE: &str = "agent-delegate-test.slice";

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

fn wait_until(deadline: Instant, awaited: &str, mut arrived: impl FnMut() -> bool) {
    while !arrived() {
        assert!(Instant::now() < deadline, "{awaited} within {EVENT_WAIT:?}");
        thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScopeState {
    Active,
    Deactivating,
    Stopped,
}

impl ScopeState {
    fn still_alive(self) -> bool {
        matches!(self, Self::Active | Self::Deactivating)
    }
}

/// Read a scope's `ActiveState` with the whole query bounded by the test
/// deadline, including pipe drains when the query leaves a descendant behind.
/// A hung query is killed and reaped, and every failure names the unit, so a
/// failed query can never read as confirmed inactivity.
fn scope_state(unit: &str, deadline: Instant) -> Result<ScopeState, String> {
    let unit = format!("{unit}.scope");
    let mut child = Command::new("systemctl")
        .args(["--user", "show", "--property=ActiveState", "--value", &unit])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|error| format!("query ActiveState of {unit}: {error}"))?;
    let group = child.id() as libc::pid_t;
    let result = observe_query(&mut child, group, &unit, deadline);
    // Reap only after every signal is sent. The unreaped leader reserves its
    // process group id, so a kill can never reach a reused group.
    let _ = child.wait();
    result
}

fn observe_query(
    child: &mut std::process::Child,
    group: libc::pid_t,
    unit: &str,
    deadline: Instant,
) -> Result<ScopeState, String> {
    let status = loop {
        match waitid_no_reap(child.id()) {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if Instant::now() >= deadline {
                    kill_query_group(group);
                    return Err(format!(
                        "query ActiveState of {unit} did not finish before the test deadline"
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => {
                kill_query_group(group);
                return Err(format!("query ActiveState of {unit}: {error}"));
            }
        }
    };
    let stdout = match child.stdout.take() {
        Some(pipe) => drain_pipe(pipe, deadline, group, unit, "stdout")?,
        None => String::new(),
    };
    let stderr = match child.stderr.take() {
        Some(pipe) => drain_pipe(pipe, deadline, group, unit, "stderr")?,
        None => String::new(),
    };
    if !status.success() {
        return Err(format!(
            "query ActiveState of {unit} failed with {status}: {}",
            stderr.trim()
        ));
    }
    match stdout.trim() {
        "active" | "activating" | "reloading" => Ok(ScopeState::Active),
        "deactivating" => Ok(ScopeState::Deactivating),
        "inactive" | "failed" => Ok(ScopeState::Stopped),
        other => Err(format!(
            "query ActiveState of {unit}: unexpected state {other:?}"
        )),
    }
}

/// Observe the query leader's exit without reaping it. The unreaped leader
/// keeps its process group id reserved while pipes are drained and signals
/// are sent; [`scope_state`] reaps it afterwards.
fn waitid_no_reap(pid: u32) -> std::io::Result<Option<std::process::ExitStatus>> {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    loop {
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
            )
        };
        if result == 0 {
            if unsafe { info.si_pid() } == 0 {
                return Ok(None);
            }
            let raw = match info.si_code {
                libc::CLD_EXITED => (unsafe { info.si_status() }) << 8,
                _ => unsafe { info.si_status() },
            };
            return Ok(Some(std::process::ExitStatus::from_raw(raw)));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Kill the query's process group. The query runs in its own group, so this
/// reaps any descendant that inherited its output pipes.
fn kill_query_group(group: libc::pid_t) {
    unsafe { libc::kill(-group, libc::SIGKILL) };
}

fn drain_pipe(
    mut pipe: impl Read + AsRawFd,
    deadline: Instant,
    group: libc::pid_t,
    unit: &str,
    name: &str,
) -> Result<String, String> {
    let flags = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(format!(
            "query ActiveState of {unit}: cannot poll its {name}"
        ));
    }
    let mut text = String::new();
    let mut buffer = [0u8; 4096];
    let mut held = false;
    loop {
        if Instant::now() >= deadline {
            kill_query_group(group);
            return Err(if held {
                format!("query ActiveState of {unit} left a descendant holding its {name}")
            } else {
                format!(
                    "query ActiveState of {unit} kept writing to its {name} past the test deadline"
                )
            });
        }
        match pipe.read(&mut buffer) {
            Ok(0) => return Ok(text),
            Ok(bytes) => {
                held = false;
                if text.len() + bytes > QUERY_PIPE_LIMIT {
                    kill_query_group(group);
                    return Err(format!(
                        "query ActiveState of {unit} wrote more than {QUERY_PIPE_LIMIT} bytes to its {name}"
                    ));
                }
                text.push_str(&String::from_utf8_lossy(&buffer[..bytes]));
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                held = true;
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(format!("read {name} of {unit}: {error}")),
        }
    }
}

fn wait_scope_stopped(deadline: Instant, unit: &str) {
    let awaited = format!("scope {unit}.scope stayed active");
    loop {
        match scope_state(unit, deadline) {
            Ok(state) if !state.still_alive() => return,
            Ok(_) => {}
            Err(error) => panic!("{awaited}: {error}"),
        }
        assert!(
            Instant::now() < deadline,
            "{awaited} until the test deadline"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn descendant_alive(pid: u32) -> bool {
    let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    !stat
        .split(')')
        .nth(1)
        .is_some_and(|tail| tail.trim_start().starts_with('Z'))
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    slice: String,
    /// The cgroup tree admission reads in place of /sys/fs/cgroup.
    cgroups: PathBuf,
    /// A real manager's parent budget belongs to this fixture alone.
    _real_slice: Option<RevertSlice>,
}

impl Fixture {
    fn new(fake_manager: bool) -> Self {
        Self::named("", fake_manager)
    }

    /// A fixture whose root directory name ends in `suffix`.
    fn named(suffix: &str, fake_manager: bool) -> Self {
        let index = NEXT.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/memory-tests-{}-{index}{suffix}",
            std::process::id(),
        ));
        let slice = if fake_manager {
            TEST_SLICE.to_owned()
        } else {
            format!(
                "agent-delegate-test-memory{}_{index}.slice",
                std::process::id()
            )
        };
        let real_slice = (!fake_manager).then(|| RevertSlice(slice.clone()));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&repo).unwrap();
        std::os::unix::fs::symlink(
            env!("CARGO_BIN_EXE_agent-delegate"),
            bin.join("agent-delegate"),
        )
        .unwrap();
        let brief = root.join("brief.md");
        fs::write(&brief, "memory fixture").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"fixture\",\"profile\":\"extract\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(&bin.join("pi"), "#!/usr/bin/env python3\nimport json, os, signal, sys, time\nrpc='--mode' in sys.argv and 'rpc' in sys.argv\nif rpc:\n    assert json.loads(sys.stdin.readline())['type']=='prompt'\nmode=os.environ['MEMORY_FIXTURE_MODE']\nif mode=='oom':\n    chunks=[]\n    while True: chunks.append(bytearray(4*1024*1024))\nelif mode=='descendant':\n    pid=os.fork()\n    if pid==0:\n        chunks=[]\n        while True: chunks.append(bytearray(4*1024*1024))\n    while True: time.sleep(1)\nelif mode=='descendant-exit':\n    pid=os.fork()\n    if pid==0:\n        chunks=[]\n        while True: chunks.append(bytearray(4*1024*1024))\n    cgroup='/sys/fs/cgroup'+open('/proc/self/cgroup').read().split('::',1)[1].strip()\n    events=os.open(cgroup+'/memory.events', os.O_RDONLY)\n    while True:\n        os.lseek(events, 0, 0)\n        if b'oom_kill 0' not in os.read(events, 256):\n            os._exit(0)\nelif mode=='descendant-cancel-exit':\n    go_r, go_w = os.pipe()\n    ready_r, ready_w = os.pipe()\n    pid=os.fork()\n    if pid==0:\n        os.close(go_w); os.close(ready_r)\n        signal.signal(signal.SIGTERM, signal.SIG_IGN)\n        os.write(ready_w, b'r')\n        os.close(ready_w)\n        os.read(go_r, 1)\n        os.close(go_r)\n        chunks=[]\n        while True: chunks.append(bytearray(4*1024*1024))\n    os.close(go_r); os.close(ready_w)\n    os.read(ready_r, 1)\n    os.close(ready_r)\n    cancelled=[False]\n    def on_term(signum, frame):\n        cancelled[0]=True\n    signal.signal(signal.SIGTERM, on_term)\n    with open(os.environ['MEMORY_FIXTURE_CHILD'], 'w') as file: file.write(str(pid))\n    while not cancelled[0]:\n        time.sleep(0.005)\n    os.write(go_w, b'x')\n    os.close(go_w)\n    cgroup='/sys/fs/cgroup'+open('/proc/self/cgroup').read().split('::',1)[1].strip()\n    events=os.open(cgroup+'/memory.events', os.O_RDONLY)\n    while True:\n        os.lseek(events, 0, 0)\n        if b'oom_kill 0' not in os.read(events, 256):\n            os._exit(0)\nelif mode=='wait':\n    pid=os.fork()\n    if pid==0:\n        while True: time.sleep(1)\n    with open(os.environ['MEMORY_FIXTURE_CHILD'], 'w') as file: file.write(str(pid))\n    print('ready',flush=True)\n    while True: time.sleep(1)\nelse:\n    print(json.dumps({'type':'agent_settled'}) if rpc else 'complete',flush=True)\n");
        if fake_manager {
            executable::write_executable(
                &bin.join("systemctl"),
                "#!/bin/sh\necho 'manager unavailable' >&2\nexit 1\n",
            );
        }

        let cgroups = root.join("cgroups");
        fs::create_dir_all(&cgroups).unwrap();
        fs::write(root.join("proc-self-cgroup"), "0::/\n").unwrap();
        fs::write(root.join("meminfo"), meminfo(64 * GIB, 48 * GIB)).unwrap();
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            slice,
            cgroups,
            _real_slice: real_slice,
        }
    }

    fn command(&self, mode: &str) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_STATE_HOME", &self.state)
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("MEMORY_FIXTURE_MODE", mode)
            .env("MEMORY_FIXTURE_CHILD", self.root.join("child.pid"))
            .env("AGENT_DELEGATE_SLICE", &self.slice)
            .env("AGENT_DELEGATE_CGROUP_ROOT", &self.cgroups)
            .env(
                "AGENT_DELEGATE_PROC_SELF_CGROUP",
                self.root.join("proc-self-cgroup"),
            )
            .env("AGENT_DELEGATE_MEMINFO", self.root.join("meminfo"));
        command
    }

    /// Replace the user manager with commands that record each invocation
    /// in `manager.log`. systemctl answers, so `run` goes on to set the
    /// slice's limits, and systemd-run fails, so no scope starts.
    fn record_manager(&self) -> PathBuf {
        let log = self.root.join("manager.log");
        let record = format!(
            "#!/bin/sh\nprintf '%s %s\\n' \"$(basename \"$0\")\" \"$*\" >> '{}'\n",
            log.display()
        );
        executable::write_executable(&self.bin.join("systemctl"), format!("{record}exit 0\n"));
        executable::write_executable(&self.bin.join("systemd-run"), format!("{record}exit 1\n"));
        log
    }

    /// Make the host's meminfo report `total` and `available` bytes.
    fn host_memory(&self, total: u64, available: u64) {
        fs::write(self.root.join("meminfo"), meminfo(total, available)).unwrap();
    }

    /// Write `bytes` as the `memory.current` of `cgroup` in the fixture's
    /// cgroup tree.
    fn memory_current(&self, cgroup: &str, bytes: u64) {
        self.cgroup_file(cgroup, "memory.current", &format!("{bytes}\n"));
    }

    /// Write `contents` to `file` in `cgroup` beneath the fixture's cgroup
    /// root, creating the directory.
    fn cgroup_file(&self, cgroup: &str, file: &str, contents: &str) {
        let dir = self.cgroups.join(cgroup.trim_start_matches('/'));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(file), contents).unwrap();
    }

    /// Make the host a desktop slice: a user manager that reports the test
    /// slice's control group, and that slice carrying a limit, a throttle,
    /// counters and pressure. `systemd-run` fails, so a launch sets the
    /// slice's limits and then runs without a scope, never touching a real
    /// user manager.
    fn desktop_slice(&self, budget: u64) {
        let slice = test_slice_cgroup();
        executable::write_executable(
            &self.bin.join("systemctl"),
            format!(
                "#!/bin/sh\ncase \"$*\" in *--value*) printf '%s\\n' '{slice}' ;; esac\nexit 0\n"
            ),
        );
        executable::write_executable(&self.bin.join("systemd-run"), "#!/bin/sh\nexit 1\n");
        self.cgroup_file(&slice, "memory.max", &format!("{budget}\n"));
        self.cgroup_file(&slice, "memory.high", &format!("{}\n", budget * 9 / 10));
        self.cgroup_file(
            &slice,
            "memory.pressure",
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        );
    }

    /// Make the host a container: its own cgroup carries `limit` and
    /// `throttle`, uses `current` bytes of which `inactive_file` is
    /// reclaimable, and reports no pressure. No user manager answers, so the
    /// enclosing cgroup is the strongest mechanism.
    fn container_pool(&self, limit: u64, throttle: u64, current: u64, inactive_file: u64) {
        self.cgroup_file("/", "memory.max", &format!("{limit}\n"));
        self.cgroup_file("/", "memory.high", &format!("{throttle}\n"));
        self.memory_current("/", current);
        self.cgroup_file(
            "/",
            "memory.stat",
            &format!("inactive_file {inactive_file}\n"),
        );
        self.cgroup_file(
            "/",
            "memory.pressure",
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        );
    }

    fn write_config(&self, config: &str) {
        let dir = self.root.join("config/agent-delegate");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("config.json"), config).unwrap();
    }

    /// `run` with `args` after the fixture's own, without judging the result.
    fn launch(&self, mode: &str, args: &[&str]) -> std::process::Output {
        let mut command = self.command(mode);
        command
            .args([
                "run",
                "--no-wait",
                "--profile",
                "extract",
                "--backend",
                "pi",
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(args);
        command.output().unwrap()
    }

    fn run(&self, mode: &str, cap: Option<&str>) -> (String, String) {
        self.run_with(
            mode,
            cap.map(|cap| vec!["--memory-max", cap])
                .unwrap_or_default()
                .as_slice(),
        )
    }

    fn run_with(&self, mode: &str, args: &[&str]) -> (String, String) {
        let output = self.launch(mode, args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        (handle, String::from_utf8(output.stderr).unwrap())
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn wait_exit(&self, handle: &str, deadline: Instant) -> Value {
        let paths = self.paths(handle);
        loop {
            if let Some(exit) = paths.read_exit().unwrap() {
                return serde_json::to_value(exit).unwrap();
            }
            assert!(
                Instant::now() < deadline,
                "run {handle} did not write its exit record within {EVENT_WAIT:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait_child_pid(&self, deadline: Instant) -> u32 {
        let child_file = self.root.join("child.pid");
        let mut child_pid = None;
        wait_until(
            deadline,
            "capped backend did not report its child pid",
            || {
                child_pid = fs::read_to_string(&child_file)
                    .ok()
                    .and_then(|text| text.trim().parse().ok());
                child_pid.is_some()
            },
        );
        child_pid.unwrap()
    }
}

/// Kills a fixture run's backend process group when the test ends, so a
/// failed assertion leaves no backend behind to load the next test.
struct BackendGroup(libc::pid_t);

impl BackendGroup {
    fn of(fixture: &Fixture, handle: &str) -> Self {
        let meta = fixture.paths(handle).read_meta().unwrap();
        Self(meta.child_pid.unwrap() as libc::pid_t)
    }
}

impl Drop for BackendGroup {
    fn drop(&mut self) {
        if self.0 > 0 {
            unsafe { libc::kill(-self.0, libc::SIGKILL) };
        }
    }
}

/// The backend of the only run in `state`'s store, so a fixture whose
/// assertion fails before it reads the launch's handle still leaves nothing
/// running.
fn recorded_backend(state: &Path) -> Option<BackendGroup> {
    let store = RunStore::new(state.join("agent-delegate"));
    let paths = store.list_paths().ok()?;
    let paths = paths.first()?;
    Some(BackendGroup(
        paths.read_meta().ok()?.child_pid? as libc::pid_t,
    ))
}

/// Wait until the run's supervising process has exited, so its own event
/// writes cannot race a snapshot of the store.
fn wait_supervisor_gone(fixture: &Fixture, handle: &str) {
    let meta = fixture.paths(handle).read_meta().unwrap();
    let Some(pid) = meta.supervisor_pid else {
        return;
    };
    wait_until(
        Instant::now() + EVENT_WAIT,
        "run supervisor exited",
        || match fs::read_to_string(format!("/proc/{pid}/stat")) {
            Err(_) => true,
            Ok(stat) => stat
                .rsplit_once(')')
                .is_some_and(|(_, rest)| rest.split_whitespace().next() == Some("Z")),
        },
    );
}

/// The start time, in clock ticks since boot, of process `pid`.
fn start_ticks(pid: u32) -> u64 {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    fields[19].parse().unwrap()
}

/// /proc/meminfo text for a host with `total` bytes, `available` of them
/// available.
fn meminfo(total: u64, available: u64) -> String {
    format!(
        "MemTotal:       {} kB\nMemFree:        {} kB\nMemAvailable:   {} kB\n",
        total / 1024,
        available / 2048,
        available / 1024
    )
}

/// The test slice's cgroup beneath the user manager, as systemd nests it.
fn test_slice_cgroup() -> String {
    let uid = unsafe { libc::getuid() };
    format!("/user.slice/user-{uid}.slice/user@{uid}.service/agent.slice/agent-delegate.slice/{TEST_SLICE}")
}

/// A run record in the fixture's store holding a memory request of
/// `requested` bytes from `slice`, supervised by `supervisor`, whose scope
/// is `cgroup` when it has one.
fn recorded_run(
    fixture: &Fixture,
    label: &str,
    requested: u64,
    slice: Option<&str>,
    supervisor: (u32, u64),
    exited: bool,
    cgroup: Option<&str>,
) -> String {
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .create_run(Some(label), "pi")
        .unwrap();
    let mut memory = serde_json::json!({
        "requested_bytes": requested, "total_bytes": 16 * GIB, "applied": true, "oom_kill": 0
    });
    if let Some(slice) = slice {
        memory["slice"] = slice.into();
    }
    if let Some(cgroup) = cgroup {
        memory["cgroup"] = cgroup.into();
    }
    fs::write(&paths.meta, serde_json::json!({
        "route":{"backend":"pi","provider":"fixture","model":"fixture-model","effort":"low","profile":"extract","route_version":"fixture","stability":"stable"},
        "backend":"pi","mode":"run","program":"pi","argv":[],"cwd":fixture.repo,
        "brief_path":paths.brief,"brief_source":"fixture","label":label,
        "start_timestamp":chrono::Utc::now(),"first_output_deadline":chrono::Utc::now(),
        "supervisor_pid":supervisor.0,"supervisor_start_time_ticks":supervisor.1,
        "memory":memory
    }).to_string()).unwrap();
    if exited {
        paths
            .write_exit(&agent_delegate::ExitRecord {
                kind: None,
                signal: None,
                status: 0,
                end_timestamp: chrono::Utc::now(),
                reason: None,
            })
            .unwrap();
    }
    paths.handle
}

fn run_count(fixture: &Fixture) -> usize {
    RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
        .len()
}

fn requested_bytes(fixture: &Fixture, handle: &str) -> u64 {
    fixture
        .paths(handle)
        .read_meta()
        .unwrap()
        .memory
        .unwrap()
        .requested_bytes
}

/// Every file beneath `root`, by relative path, with its bytes or, for a
/// symlink, its target. Directories are implied by the files they hold.
fn fixture_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                walk(root, &path, files);
            } else if kind.is_symlink() {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    fs::read_link(&path)
                        .unwrap()
                        .to_string_lossy()
                        .as_bytes()
                        .to_vec(),
                );
            } else if kind.is_file() {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(root, root, &mut files);
    files
}

/// Claim: on a root with no controllers and no enclosing limit, status names
/// `ledger`, says capacity is unknown and reports that per-run limits are not
/// enforced; reading it changes no file. Rejects today's false slice budget
/// and a discovery that probes by creating cgroup files.
#[test]
fn status_reports_ledger_without_writing_to_a_gak_like_cgroup_root() {
    let fixture = Fixture::new(true);
    fixture.cgroup_file(
        "/",
        "memory.pressure",
        "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    );
    fixture.cgroup_file(
        "/",
        "cpu.pressure",
        "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    );
    let before = (fixture_tree(&fixture.cgroups), fixture_tree(&fixture.state));
    let output = fixture.command("fast").arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("memory: ledger"), "{text}");
    assert!(text.contains("capacity unknown"), "{text}");
    assert!(text.contains("per-run limits not enforced"), "{text}");
    assert!(!text.contains("MemoryMax"), "{text}");
    assert!(!text.contains("the slice uses"), "{text}");
    assert_eq!(
        before,
        (fixture_tree(&fixture.cgroups), fixture_tree(&fixture.state)),
        "status changed the fixture tree"
    );
}

/// Claim: an enclosing container cgroup with a finite MemoryMax is the
/// `accounting` pool, and status names its limit as its capacity source.
/// Rejects reading only the user slice, which finds no limit inside a
/// container and reports the default budget instead.
#[test]
fn status_reports_accounting_from_the_enclosing_container_cgroup() {
    let fixture = Fixture::new(true);
    let limit = 15 * GIB + 75 * 1024 * 1024;
    fixture.cgroup_file("/", "memory.max", &format!("{limit}\n"));
    fixture.cgroup_file("/", "memory.high", &format!("{}\n", limit * 9 / 10));
    fixture.memory_current("/", 6 * GIB);
    fixture.cgroup_file("/", "memory.stat", &format!("inactive_file {}\n", 2 * GIB));
    fixture.cgroup_file(
        "/",
        "memory.pressure",
        "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    );
    fixture.cgroup_file("/", "cpu.max", "533333 100000\n");
    fixture.cgroup_file(
        "/",
        "cpu.pressure",
        "some avg10=1.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    );
    let output = fixture.command("fast").arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("memory: accounting"), "{text}");
    assert!(text.contains("enclosing cgroup /"), "{text}");
    assert!(
        text.contains(&format!(
            "limit {} (enclosing cgroup)",
            agent_delegate::memory::gib(limit)
        )),
        "{text}"
    );
    assert!(text.contains("working set 4.0 GiB"), "{text}");
    assert!(text.contains("per-run limits not enforced"), "{text}");
    assert!(text.contains("5.33 CPUs"), "{text}");
    assert!(!text.contains("memory: ledger"), "{text}");
}

/// Claim: the user manager's reported slice ControlGroup is the `systemd`
/// pool, and its MemoryMax is the capacity source with per-run limits
/// available. Rejects using the path the code constructs instead of the one
/// systemd reports.
#[test]
fn status_reports_systemd_from_the_slices_actual_control_group() {
    let fixture = Fixture::new(true);
    let slice = test_slice_cgroup();
    executable::write_executable(
        &fixture.bin.join("systemctl"),
        format!("#!/bin/sh\nprintf '%s\\n' '{slice}'\n"),
    );
    let limit = 16 * GIB;
    fixture.cgroup_file(&slice, "memory.max", &format!("{limit}\n"));
    fixture.cgroup_file(&slice, "memory.high", &format!("{}\n", limit * 9 / 10));
    fixture.cgroup_file(&slice, "memory.current", &format!("{}\n", 2 * GIB));
    fixture.cgroup_file(&slice, "memory.stat", &format!("inactive_file {}\n", GIB));
    let output = fixture.command("fast").arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains(&format!("memory: systemd in {slice}")),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "limit {} (systemd slice)",
            agent_delegate::memory::gib(limit)
        )),
        "{text}"
    );
    assert!(text.contains("working set 1.0 GiB"), "{text}");
    assert!(text.contains("per-run limits available"), "{text}");
    assert!(!text.contains("memory: accounting"), "{text}");
    assert!(!text.contains("memory: ledger"), "{text}");
}

/// Claim: a run record written before mechanism fields existed reads as
/// unrecorded rather than borrowing the host's current mechanism. Rejects
/// inferring a mechanism for an old record.
#[test]
fn a_legacy_run_record_reads_as_unrecorded_capacity() {
    let fixture = Fixture::new(true);
    let supervisor = (std::process::id(), start_ticks(std::process::id()));
    let handle = recorded_run(&fixture, "legacy", GIB, None, supervisor, false, None);
    let output = fixture
        .command("fast")
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["schema"], "agent-delegate-status/5");
    let memory = &status["signals"]["memory"];
    assert!(memory.get("mechanism").is_some(), "{memory}");
    assert!(memory["mechanism"].is_null(), "{memory}");
    assert!(memory.get("enclosing_bytes").is_some(), "{memory}");
    assert!(memory["enclosing_bytes"].is_null(), "{memory}");

    let text = fixture
        .command("fast")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("mechanism=unrecorded"), "{text}");
    assert!(text.contains("enclosing limit=unrecorded"), "{text}");
}

/// Claim: a launch records the mechanism it fell back to, the stronger
/// mechanisms it rejected and its enclosing limit, and its warning names
/// that mechanism. Rejects a record that leaves the mechanism unrecorded
/// and a warning that only says the inherited limit is unknown.
#[test]
fn a_run_records_its_mechanism_and_enclosing_limit() {
    let fixture = Fixture::new(true);
    let limit = 15 * GIB + 75 * 1024 * 1024;
    fixture.cgroup_file("/", "memory.max", &format!("{limit}\n"));
    fixture.memory_current("/", GIB);
    fixture.cgroup_file("/", "memory.stat", "inactive_file 0\n");
    let (handle, stderr) = fixture.run("fast", Some("64M"));
    assert!(
        stderr.contains("per-run memory limit not enforced (accounting)"),
        "{stderr}"
    );
    assert!(
        stderr.contains(&agent_delegate::memory::gib(limit)),
        "{stderr}"
    );
    let meta: Value =
        serde_json::from_slice(&fs::read(fixture.paths(&handle).meta).unwrap()).unwrap();
    assert_eq!(meta["memory"]["mechanism"], "accounting");
    assert_eq!(meta["memory"]["enclosing_bytes"], limit);
    let rejected = meta["memory"]["rejected"].as_array().unwrap();
    assert!(
        rejected
            .iter()
            .any(|rejection| rejection["mechanism"] == "systemd"
                && rejection["reason"] == "manager-unavailable"),
        "{rejected:?}"
    );
    assert!(
        rejected
            .iter()
            .any(|rejection| rejection["mechanism"] == "cgroup"
                && rejection["reason"] == "subtree-not-configured"),
        "{rejected:?}"
    );
}

/// Claim: a pool's capacity is the smallest finite `memory.max` on its visible
/// ancestry, for the enclosing-cgroup pool and for a systemd slice's reported
/// control group, and a launch records that clamped limit. Rejects returning
/// the selected child's own larger limit, which reports a 15 GiB pool beneath
/// a 4 GiB parent.
#[test]
fn capacity_is_clamped_to_a_tighter_ancestor() {
    let tighter = 4 * GIB;
    let fixture = Fixture::new(true);
    fixture.cgroup_file("/", "memory.max", &format!("{tighter}\n"));
    fixture.cgroup_file("/", "memory.current", "0\n");
    fixture.cgroup_file("/", "memory.stat", "inactive_file 0\n");
    fixture.cgroup_file("/container", "memory.max", &format!("{}\n", 15 * GIB));
    fixture.cgroup_file("/container", "memory.current", "0\n");
    fixture.cgroup_file("/container", "memory.stat", "inactive_file 0\n");
    fs::write(fixture.root.join("proc-self-cgroup"), "0::/container\n").unwrap();

    let output = fixture.command("fast").arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains("memory: accounting in the enclosing cgroup /container"),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "limit {} (enclosing cgroup)",
            agent_delegate::memory::gib(tighter)
        )),
        "{text}"
    );
    assert!(
        !text.contains(&format!(
            "limit {} (enclosing cgroup)",
            agent_delegate::memory::gib(15 * GIB)
        )),
        "{text}"
    );

    let (handle, stderr) = fixture.run("fast", Some("64M"));
    assert!(
        stderr.contains(&agent_delegate::memory::gib(tighter)),
        "{stderr}"
    );
    let meta: Value =
        serde_json::from_slice(&fs::read(fixture.paths(&handle).meta).unwrap()).unwrap();
    assert_eq!(meta["memory"]["mechanism"], "accounting");
    assert_eq!(meta["memory"]["enclosing_bytes"], tighter);

    let systemd = Fixture::new(true);
    let slice = "/fixture.slice";
    executable::write_executable(
        &systemd.bin.join("systemctl"),
        format!("#!/bin/sh\ncase \"$*\" in *--value*) printf '%s\\n' '{slice}';; esac\nexit 0\n"),
    );
    systemd.cgroup_file("/", "memory.max", &format!("{tighter}\n"));
    systemd.cgroup_file(slice, "memory.max", &format!("{}\n", 15 * GIB));
    systemd.cgroup_file(slice, "memory.current", "0\n");
    systemd.cgroup_file(slice, "memory.stat", "inactive_file 0\n");
    let output = systemd.command("fast").arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains(&format!("memory: systemd in {slice}")),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "limit {} (systemd slice)",
            agent_delegate::memory::gib(tighter)
        )),
        "{text}"
    );
    assert!(
        !text.contains(&format!(
            "limit {} (systemd slice)",
            agent_delegate::memory::gib(15 * GIB)
        )),
        "{text}"
    );
}

/// Claim: per-run text and JSON status leave memory accounting and executor
/// evidence untouched; host admission may reconcile its own retained entries, including a completed run whose
/// warning marker and retained first artifact were removed and a run whose
/// supervisor disappeared. Rejects status that creates the warning marker,
/// reconciles a lost executor into an exit record, or repairs state.json and
/// .events-fold.json.
#[test]
fn per_run_status_keeps_memory_evidence_read_only() {
    let fixture = Fixture::new(true);
    fixture.cgroup_file("/", "memory.max", &format!("{}\n", 15 * GIB));
    fixture.cgroup_file("/", "memory.current", "0\n");
    fixture.cgroup_file("/", "memory.stat", "inactive_file 0\n");
    let (handle, stderr) = fixture.run("fast", Some("64M"));
    assert!(
        stderr.contains("per-run memory limit not enforced (accounting)"),
        "{stderr}"
    );
    fixture.wait_exit(&handle, Instant::now() + EVENT_WAIT);
    wait_supervisor_gone(&fixture, &handle);

    let paths = fixture.paths(&handle);
    let marker = paths.dir.join(".memory-warning-reported");
    fs::remove_file(&marker).unwrap();
    paths
        .modify_meta(|meta| meta.first_artifact = None)
        .unwrap();
    let fold = paths.dir.join(".events-fold.json");
    fs::remove_file(&fold).unwrap();

    let tree = || {
        let mut state = fixture_tree(&fixture.state);
        state.retain(|file, _| {
            !file
                .file_name()
                .is_some_and(|name| name == "admission.json" || name == "host-admission.json")
        });
        (fixture_tree(&fixture.cgroups), state)
    };
    let before = tree();
    let text = fixture
        .command("fast")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(
        text.status.success(),
        "{}",
        String::from_utf8_lossy(&text.stderr)
    );
    assert_eq!(before, tree(), "text status changed the run store");
    let json = fixture
        .command("fast")
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    assert!(
        json.status.success(),
        "{}",
        String::from_utf8_lossy(&json.stderr)
    );
    assert_eq!(before, tree(), "JSON status changed the run store");
    assert!(!marker.exists(), "status created its warning marker");
    assert!(!fold.exists(), "status repaired the event checkpoint");

    let mut gone = Command::new("sleep").arg("30").spawn().unwrap();
    let supervisor = (gone.id(), start_ticks(gone.id()));
    gone.kill().unwrap();
    gone.wait().unwrap();
    let stale = recorded_run(
        &fixture,
        "stale",
        GIB,
        Some(&fixture.slice),
        supervisor,
        false,
        None,
    );
    let stale_paths = fixture.paths(&stale);
    let before = tree();
    let text = fixture
        .command("fast")
        .args(["status", &stale])
        .output()
        .unwrap();
    assert!(
        text.status.success(),
        "{}",
        String::from_utf8_lossy(&text.stderr)
    );
    assert_eq!(before, tree(), "text status reconciled a stale executor");
    assert!(!stale_paths.exit.exists(), "status wrote an exit record");
    let json = fixture
        .command("fast")
        .args(["status", &stale, "--json"])
        .output()
        .unwrap();
    assert!(
        json.status.success(),
        "{}",
        String::from_utf8_lossy(&json.stderr)
    );
    assert_eq!(before, tree(), "JSON status reconciled a stale executor");
}

/// Claim: `enforcement` reports what the inspected run's record verifies: its
/// mechanism and applied state, with an explicit unrecorded state when the
/// record does not say, while discovery keeps the pool's per-run capability
/// separately. Rejects a systemd-capable pool making a ledger fallback read as
/// enforced, and bare status claiming enforcement from a slice file alone.
#[test]
fn enforcement_comes_from_the_runs_applied_state() {
    let fixture = Fixture::new(true);
    let slice = "/fixture.slice";
    executable::write_executable(
        &fixture.bin.join("systemctl"),
        format!("#!/bin/sh\ncase \"$*\" in *--value*) printf '%s\\n' '{slice}';; esac\nexit 0\n"),
    );
    executable::write_executable(&fixture.bin.join("systemd-run"), "#!/bin/sh\nexit 1\n");
    fixture.cgroup_file(slice, "memory.max", &format!("{}\n", 16 * GIB));
    fixture.cgroup_file(slice, "memory.current", "0\n");
    fixture.cgroup_file(slice, "memory.stat", "inactive_file 0\n");

    let (handle, stderr) = fixture.run("fast", Some("64M"));
    assert!(
        stderr.contains("per-run memory limit not enforced (ledger)"),
        "{stderr}"
    );
    fixture.wait_exit(&handle, Instant::now() + EVENT_WAIT);
    let output = fixture
        .command("fast")
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["capacity"]["mechanism"], "systemd", "{status}");
    assert_eq!(status["enforcement"]["mechanism"], "ledger", "{status}");
    assert_eq!(status["enforcement"]["applied"], false, "{status}");
    assert_eq!(status["enforcement"]["per_run_limits"], false, "{status}");
    assert_eq!(status["enforcement"]["state"], "unenforced", "{status}");
    assert_eq!(
        status["enforcement"]["pool"]["mechanism"], "systemd",
        "{status}"
    );
    assert_eq!(
        status["enforcement"]["pool"]["per_run_limits"], true,
        "{status}"
    );

    let bare = fixture.command("fast").arg("status").output().unwrap();
    assert!(
        bare.status.success(),
        "{}",
        String::from_utf8_lossy(&bare.stderr)
    );
    let text = String::from_utf8(bare.stdout).unwrap();
    assert!(!text.contains("per-run limits enforced"), "{text}");
    assert!(text.contains("per-run limits available"), "{text}");

    let legacy = recorded_run(
        &fixture,
        "legacy",
        GIB,
        Some(&fixture.slice),
        (std::process::id(), start_ticks(std::process::id())),
        true,
        None,
    );
    fixture
        .paths(&legacy)
        .modify_meta(|meta| {
            if let Some(memory) = meta.memory.as_mut() {
                memory.applied = false;
            }
        })
        .unwrap();
    let output = fixture
        .command("fast")
        .args(["status", &legacy, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["enforcement"]["state"], "unrecorded", "{status}");
    assert!(status["enforcement"]["mechanism"].is_null(), "{status}");
    assert!(
        status["enforcement"]["per_run_limits"].is_null(),
        "{status}"
    );
}

/// A run is refused when the slice's current use, plus each live run's floor
/// beyond its scope's use, plus its own --memory-max passes the budget, and
/// admitted when they fit. The refusal comes before anything is recorded and
/// names the figures and the remedies, and --memory-overcommit starts the run
/// with a warning. A run holds its share while any of its processes survives;
/// runs whose supervisor is gone and that leave no process, and runs of
/// another slice, add no floor. The rejected behaviours are admitting on
/// requests alone, which ignores what the slice already uses, and charging
/// runs that no longer hold memory.
#[test]
fn admission_refuses_a_run_past_the_slice_use_and_the_live_floors() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"16G"}"#);
    fixture.desktop_slice(16 * GIB);
    let me = (std::process::id(), start_ticks(std::process::id()));
    let mut gone = Command::new("sleep").arg("30").spawn().unwrap();
    let gone_supervisor = (gone.id(), start_ticks(gone.id()));
    gone.kill().unwrap();
    gone.wait().unwrap();
    let slice = test_slice_cgroup();
    let scope = format!("{slice}/agent-delegate-test-live.scope");
    // 10 GiB of working set above a GiB of reclaimable cache.
    fixture.memory_current(&slice, 11 * GIB);
    fixture.cgroup_file(&slice, "memory.stat", &format!("inactive_file {}\n", GIB));
    fixture.memory_current(&scope, GIB / 2);
    let live = Some(TEST_SLICE);
    recorded_run(&fixture, "live", 6 * GIB, live, me, false, Some(&scope));
    recorded_run(
        &fixture,
        "exited",
        6 * GIB,
        live,
        gone_supervisor,
        true,
        None,
    );
    recorded_run(
        &fixture,
        "lost",
        6 * GIB,
        live,
        gone_supervisor,
        false,
        None,
    );
    recorded_run(&fixture, "elsewhere", 6 * GIB, None, me, false, None);
    let recorded = run_count(&fixture);

    let refused = fixture.launch("fast", &["--memory-max", "6G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused",
        "agent-delegate-test.slice uses 10.0 GiB",
        "1 live or starting run holds 0.5 GiB more of its floor",
        "this run's 6.0 GiB would bring it to 16.5 GiB, past the 16.0 GiB budget",
        "--memory-max",
        "wait for a run to finish",
        "--memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    let (fits, stderr) = fixture.run("fast", Some("5G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&fits, deadline);

    let (excess, stderr) = fixture.run_with("fast", &["--memory-max", "6G", "--memory-overcommit"]);
    assert!(stderr.contains("memory overcommitted"), "{stderr}");
    assert_eq!(requested_bytes(&fixture, &excess), 6 * GIB);
    fixture.wait_exit(&excess, deadline);
}

/// A live run whose scope already uses more than its floor is charged its
/// actual use, which the slice's use already holds, and nothing beyond it.
/// The rejected behaviours are charging its request, charging its floor on
/// top of its use, and crediting the use above its floor back, which would
/// admit a run the slice has no room for.
#[test]
fn a_run_past_its_floor_adds_nothing_beyond_its_use() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"16G"}"#);
    fixture.desktop_slice(16 * GIB);
    let me = (std::process::id(), start_ticks(std::process::id()));
    let slice = test_slice_cgroup();
    let scope = format!("{slice}/agent-delegate-test-grown.scope");
    fixture.memory_current(&slice, 3 * GIB);
    fixture.memory_current(&scope, 3 * GIB);
    recorded_run(
        &fixture,
        "grown",
        6 * GIB,
        Some(TEST_SLICE),
        me,
        false,
        Some(&scope),
    );

    let (fits, stderr) = fixture.run("fast", Some("13G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    assert_eq!(requested_bytes(&fixture, &fits), 13 * GIB);
    fixture.wait_exit(&fits, deadline);

    let refused = fixture.launch("fast", &["--memory-max", "14G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    assert!(
        stderr.contains("1 live or starting run holds 0.0 GiB more of its floor"),
        "{stderr}"
    );
}

/// A user manager that answers discovery and stalls the slice update of the
/// launch that holds a reservation. The launch is then past admission, with
/// its run recorded and its supervisor waiting, so a second launch sees the
/// run and the pool is the desktop slice's.
fn hold_launch_in_spawn(fixture: &Fixture) -> (PathBuf, PathBuf) {
    let reached = fixture.root.join("manager-reached");
    let release = fixture.root.join("manager-release");
    let slice = test_slice_cgroup();
    executable::write_executable(
        &fixture.bin.join("systemctl"),
        format!(
            "#!/bin/sh\ncase \"$*\" in\n*set-property*)\n  : > '{}'\n  while [ ! -e '{}' ]; do sleep 0.02; done\n  exit 1;;\n*--value*) printf '%s\\n' '{}';;\nesac\nexit 0\n",
            reached.display(),
            release.display(),
            slice
        ),
    );
    (reached, release)
}

fn spawn_launch(fixture: &Fixture, cap: &str) -> std::process::Child {
    let mut command = fixture.command("fast");
    command
        .args([
            "run",
            "--no-wait",
            "--profile",
            "extract",
            "--backend",
            "pi",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .args(["--memory-max", cap])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.spawn().unwrap()
}

/// Two launches that race for room only one of them fits see each other:
/// the first holds a reservation from admission until its run is live, so
/// the second, admitted while the first is still starting, is refused. The
/// rejected behaviour is the second launch finding the slice empty because
/// the first run has no live supervisor yet.
#[test]
fn racing_launches_see_each_others_reservation() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"1536M"}"#);
    fixture.desktop_slice(1536 * MIB);
    let (reached, release) = hold_launch_in_spawn(&fixture);
    let first = spawn_launch(&fixture, "1G");
    wait_until(deadline, "the first launch reached its spawn", || {
        reached.exists()
    });

    let second = fixture.launch("fast", &["--memory-max", "1G"]);
    let stderr = String::from_utf8_lossy(&second.stderr);
    fs::write(&release, "").unwrap();
    let first = first.wait_with_output().unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(
        !second.status.success(),
        "second launch was admitted: {stderr}"
    );
    for expected in [
        "memory admission refused",
        "1 live or starting run holds 1.0 GiB more of its floor",
        "this run's 1.0 GiB would bring it to 2.0 GiB, past the 1.5 GiB budget",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
}

/// A user manager that never answers, so a launch stalls before any
/// supervisor exists: killing it leaves a reservation and nothing else.
fn stall_manager(fixture: &Fixture) -> (PathBuf, PathBuf) {
    let reached = fixture.root.join("manager-reached");
    let release = fixture.root.join("manager-release");
    executable::write_executable(
        &fixture.bin.join("systemctl"),
        format!(
            "#!/bin/sh\n: > '{}'\nwhile [ ! -e '{}' ]; do sleep 0.02; done\necho 'manager unavailable' >&2\nexit 1\n",
            reached.display(),
            release.display()
        ),
    );
    (reached, release)
}

/// A reservation whose launcher died before its run started is stale and
/// charges nothing. The rejected behaviour is a killed launch holding its
/// room until someone clears the store by hand.
#[test]
fn a_stale_reservation_is_ignored() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"1536M"}"#);
    let (reached, release) = stall_manager(&fixture);
    let mut killed = spawn_launch(&fixture, "1G");
    wait_until(deadline, "the killed launch reached its spawn", || {
        reached.exists()
    });
    killed.kill().unwrap();
    killed.wait().unwrap();
    fs::write(&release, "").unwrap();

    let (admitted, stderr) = fixture.run("fast", Some("1G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&admitted, deadline);
}

/// A run is refused while the host's MemAvailable is below
/// memory_host_reserve, however much room the slice has, and the refusal
/// names the figures and the remedies. --memory-overcommit starts it with a
/// warning, and a configured reserve below MemAvailable admits it. The
/// rejected behaviour is admitting on slice accounting alone, which cannot
/// see the desktop, browsers and lead harnesses pressing the host.
#[test]
fn admission_refuses_while_the_host_is_below_its_reserve() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.host_memory(32 * GIB, 4 * GIB);
    let recorded = run_count(&fixture);

    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused: host MemAvailable is 4.0 GiB, below the 6.0 GiB memory_host_reserve.",
        "Free memory outside the pool",
        "wait for a run to finish",
        "lower memory_host_reserve in config.json",
        "--memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert!(!stderr.contains("budget"), "the slice had room: {stderr}");
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    let (excess, stderr) =
        fixture.run_with("fast", &["--memory-max", "64M", "--memory-overcommit"]);
    assert!(
        stderr.contains("memory overcommitted: host MemAvailable is 4.0 GiB"),
        "{stderr}"
    );
    fixture.wait_exit(&excess, deadline);

    fixture.write_config(r#"{"memory_host_reserve":"2G"}"#);
    let (admitted, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&admitted, deadline);
}

/// Claim: a pool whose counter cannot be read refuses the run with the failure
/// named, unless --memory-overcommit starts it with a warning, while a host
/// with no enclosing limit measures nothing and refuses no run for its use.
/// Rejects charging an unreadable pool as empty, which admits runs into a pool
/// that may already be full.
#[test]
fn an_unreadable_pool_refuses_and_an_unmeasured_host_is_empty() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    let (measured, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&measured, deadline);

    fixture.container_pool(16 * GIB, 15 * GIB, GIB, 0);
    let counter = fixture.cgroups.join("memory.current");
    fs::remove_file(&counter).unwrap();
    fs::create_dir_all(&counter).unwrap();
    let recorded = run_count(&fixture);
    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused: the enclosing cgroup / use is unknown: cannot read",
        "memory.current",
        "--memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    let (excess, stderr) =
        fixture.run_with("fast", &["--memory-max", "64M", "--memory-overcommit"]);
    assert!(
        stderr.contains("memory overcommitted: the enclosing cgroup / use is unknown"),
        "{stderr}"
    );
    fixture.wait_exit(&excess, deadline);

    fs::remove_dir(&counter).unwrap();
    fs::write(&counter, "not a number\n").unwrap();
    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    assert!(stderr.contains("use is unknown: cannot parse"), "{stderr}");
}

/// Claim: inside an enclosing limit a launch is admitted while the pool's
/// working set, what its runs hold and its own request fit the budget, which
/// is the limit less the reserve and never above the limit's own throttle.
/// Reclaimable cache is not use: the same request is refused once
/// `inactive_file` drops, because those bytes are then held rather than
/// reclaimable. Rejects counting `memory.current` as use, which refuses the
/// run the pool has room for, and measuring nothing, which admits it into a
/// pool that is full.
#[test]
fn admission_measures_the_pools_working_set_against_its_budget() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    // A container at 15.07 GiB with a 13.56 GiB throttle, 12 GiB committed of
    // which 6 GiB is reclaimable page cache.
    let limit = 16_184_336_384;
    let throttle = limit * 9 / 10;
    fixture.container_pool(limit, throttle, 12 * GIB, 6 * GIB);

    let (fits, stderr) = fixture.run("fast", Some("6G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    assert_eq!(requested_bytes(&fixture, &fits), 6 * GIB);
    fixture.wait_exit(&fits, deadline);

    let text = fixture.command("fast").arg("status").output().unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(
        text.contains(&format!("budget {}", agent_delegate::memory::gib(throttle))),
        "{text}"
    );
    let object = fixture
        .command("fast")
        .args(["status", &fits, "--json"])
        .output()
        .unwrap();
    assert!(object.status.success());
    let object: Value = serde_json::from_slice(&object.stdout).unwrap();
    assert_eq!(object["admission"]["pool"]["kind"], "enclosing-cgroup");
    assert_eq!(object["admission"]["pool"]["path"], "/");
    assert_eq!(object["admission"]["pool"]["budget_bytes"], throttle);
    assert_eq!(object["admission"]["pool"]["reserve_bytes"], limit / 10);

    fixture.cgroup_file("/", "memory.stat", "inactive_file 0\n");
    let refused = fixture.launch("fast", &["--memory-max", "6G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused: the enclosing cgroup / uses 12.0 GiB",
        "this run's 6.0 GiB would bring it to 18.0 GiB, past the 13.6 GiB budget",
        "Pass a smaller --memory-max, wait for a run to finish, or pass --memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert!(
        !stderr.contains("iB memory_host_reserve"),
        "the reserve that held was the pool's: {stderr}"
    );
}

/// Claim: while the pool's own `memory.pressure` reads `full avg10` at or
/// above `memory_pressure_full`, a launch is refused and
/// `--memory-overcommit` starts it with a warning; a threshold above the
/// reading admits it. Rejects admitting work into a pool that is already
/// stalling, which deepens the stall rather than relieving it, and rejecting
/// on host-wide pressure, which is not the pool's.
#[test]
fn admission_refuses_while_the_pools_pressure_is_full() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.container_pool(16 * GIB, 15 * GIB, GIB, 0);
    fixture.cgroup_file(
        "/",
        "memory.pressure",
        "some avg10=3.00 avg60=2.00 avg300=1.00 total=1\nfull avg10=2.00 avg60=1.00 avg300=0.50 total=1\n",
    );
    let recorded = run_count(&fixture);
    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused: the enclosing cgroup / memory.pressure full avg10 is 2.0%, at or above the 1% memory_pressure_full.",
        "Wait for the pool's memory pressure to fall, wait for a run to finish, or pass --memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert!(!stderr.contains("budget"), "the pool had room: {stderr}");
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    let (excess, stderr) =
        fixture.run_with("fast", &["--memory-max", "64M", "--memory-overcommit"]);
    assert!(
        stderr.contains(
            "memory overcommitted: the enclosing cgroup / memory.pressure full avg10 is 2.0%"
        ),
        "{stderr}"
    );
    fixture.wait_exit(&excess, deadline);

    fixture.write_config(r#"{"memory_pressure_full":"5%"}"#);
    let (admitted, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&admitted, deadline);
}

/// Claim: the host reserve defaults to 1 GiB while the pool is an enclosing
/// cgroup, whose own limit protects the host outside it, and to 6 GiB while
/// it is not. With 4 GiB available the run is admitted inside an enclosing
/// limit and refused without one. Rejects one reserve for both, which either
/// wastes the container's room or lets a host with no limit of its own run
/// into its last 4 GiB.
#[test]
fn the_host_reserve_follows_whether_the_pool_is_the_hosts_limit() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.container_pool(16 * GIB, 15 * GIB, GIB, 0);
    fixture.host_memory(32 * GIB, 4 * GIB);

    let (admitted, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&admitted, deadline);

    fs::remove_file(fixture.cgroups.join("memory.max")).unwrap();
    let recorded = run_count(&fixture);
    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    assert!(
        stderr.contains(
            "memory admission refused: host MemAvailable is 4.0 GiB, below the 6.0 GiB memory_host_reserve."
        ),
        "{stderr}"
    );
    assert!(!stderr.contains("budget"), "the ledger had room: {stderr}");
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    let (excess, stderr) =
        fixture.run_with("fast", &["--memory-max", "64M", "--memory-overcommit"]);
    assert!(
        stderr.contains("memory overcommitted: host MemAvailable is 4.0 GiB"),
        "{stderr}"
    );
    fixture.wait_exit(&excess, deadline);

    fixture.write_config(r#"{"memory_host_reserve":"2G"}"#);
    let (lowered, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&lowered, deadline);
}

/// Claim: the swarm's default guards leave host headroom to the run's own
/// admission, which holds an enclosing-cgroup pool to its 1 GiB reserve. With
/// 4 GiB available the default guard admits an idle non-build lane and the
/// launch inside the container starts; the same launch on a host with no
/// enclosing limit is refused against 6 GiB. Rejects a default guard holding
/// every lane to the desktop floor, which leaves the container's room unused.
#[test]
fn the_default_swarm_guard_defers_headroom_to_the_runs_admission() {
    use agent_delegate::swarm::resources::{
        admit_at, LaneResources, ResourceLimits, ResourceSnapshot,
    };

    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.container_pool(16 * GIB, 15 * GIB, GIB, 0);
    fixture.host_memory(32 * GIB, 4 * GIB);
    let lane = LaneResources {
        backend: "pi".into(),
        model: "fixture".into(),
        repository: "fixture".into(),
        builds: false,
        memory_bytes: 6 * GIB,
    };
    let observed = ResourceSnapshot {
        host_available_bytes: Some(4 * GIB),
        repository_free_bytes: None,
        disk_error: None,
    };
    assert_eq!(
        admit_at(&ResourceLimits::default(), &lane, &[], &observed).unwrap(),
        None,
        "the default guards held a lane the pool has room for"
    );

    let (admitted, stderr) = fixture.run("fast", Some("64M"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    fixture.wait_exit(&admitted, deadline);

    fs::remove_file(fixture.cgroups.join("memory.max")).unwrap();
    let recorded = run_count(&fixture);
    let refused = fixture.launch("fast", &["--memory-max", "64M"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success(),
        "the host with no limit admitted it: {stderr}"
    );
    assert!(
        stderr.contains("host MemAvailable is 4.0 GiB, below the 6.0 GiB memory_host_reserve."),
        "{stderr}"
    );
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");
}

/// Claim: under the ledger, which measures nothing, every live and starting
/// run is charged its whole request against the configured total. Three live
/// 6 GiB runs therefore leave no room for a fourth in a 16 GiB budget.
/// Rejects the floor-only arithmetic, which charges 1 GiB each and admits the
/// fourth on a host that bounds nothing.
#[test]
fn the_ledger_charges_every_run_its_whole_request() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"16G"}"#);
    let me = (std::process::id(), start_ticks(std::process::id()));
    for label in ["one", "two", "three"] {
        recorded_run(&fixture, label, 6 * GIB, None, me, false, None);
    }
    let recorded = run_count(&fixture);
    let refused = fixture.launch("fast", &["--memory-max", "6G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "run was admitted: {stderr}");
    for expected in [
        "memory admission refused: 3 live or starting runs are charged their whole requests, 18.0 GiB",
        "this run's 6.0 GiB would bring it to 24.0 GiB, past the 16.0 GiB budget",
        "--memory-overcommit",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    assert_eq!(run_count(&fixture), recorded, "a refused run left a record");

    fixture.write_config(r#"{"memory_total":"32G"}"#);
    let (admitted, stderr) = fixture.run("fast", Some("6G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    assert_eq!(requested_bytes(&fixture, &admitted), 6 * GIB);
    fixture.wait_exit(&admitted, deadline);
}

/// Claim: two launches from two separate run stores that name one pool
/// directory race for the last room in that pool and only one is admitted,
/// because the pool's lock and reservations belong to the pool rather than to
/// either store. The rejected behaviour is a pool ledger per store, which lets
/// each launch find the room the other is about to take.
#[test]
fn two_stores_racing_for_the_last_room_admit_one_launch() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"1536M"}"#);
    let (reached, release) = hold_launch_in_spawn(&fixture);
    let pool = fixture.root.join("pool");
    let launch = |state: PathBuf| {
        let mut command = fixture.command("fast");
        command
            .env("XDG_STATE_HOME", state)
            .env("AGENT_DELEGATE_ADMISSION_DIR", &pool)
            .args([
                "run",
                "--no-wait",
                "--profile",
                "extract",
                "--backend",
                "pi",
                "--repo",
            ])
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .args(["--memory-max", "1G"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };
    let first = launch(fixture.root.join("state-b")).spawn().unwrap();
    wait_until(
        deadline,
        "the first launch reached its slice update",
        || reached.exists(),
    );

    let second = launch(fixture.root.join("state-c")).output().unwrap();
    let stderr = String::from_utf8_lossy(&second.stderr).into_owned();
    fs::write(&release, "").unwrap();
    let first = first.wait_with_output().unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(
        !second.status.success(),
        "the second store's launch was admitted: {stderr}"
    );
    for expected in [
        "memory admission refused",
        "1 live or starting run is charged its whole request, 1.0 GiB",
        "this run's 1.0 GiB would bring it to 2.0 GiB, past the 1.5 GiB budget",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
}

/// Claim: a run's hold lasts while any of its processes survives, not until
/// its supervisor dies or an exit record appears. A run whose backend outlives
/// its killed supervisor still holds its 6 GiB in an 8 GiB ledger, so a 3 GiB
/// launch beside it is refused, with or without an exit record. Rejects
/// releasing the hold when the supervisor dies or an exit record exists, which
/// admits 9 GiB into an 8 GiB pool.
#[test]
fn a_runs_hold_lasts_until_its_processes_are_gone() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"8G"}"#);
    let (held, stderr) = fixture.run("wait", Some("6G"));
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    let _backend = BackendGroup::of(&fixture, &held);
    let meta = fixture.paths(&held).read_meta().unwrap();
    let supervisor = meta.supervisor_pid.unwrap();
    let backend = meta.child_pid.unwrap();
    fixture.wait_child_pid(deadline);
    unsafe { libc::kill(supervisor as i32, libc::SIGKILL) };
    wait_supervisor_gone(&fixture, &held);
    assert_eq!(
        fixture.paths(&held).read_exit().unwrap(),
        None,
        "the killed supervisor wrote no exit record"
    );

    let refused = fixture.launch("fast", &["--memory-max", "3G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(
        !refused.status.success(),
        "a live backend's hold was released with its supervisor: {stderr}"
    );
    for expected in [
        "memory admission refused",
        "6.0 GiB",
        "past the 8.0 GiB budget",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }

    fixture
        .paths(&held)
        .write_exit(&agent_delegate::ExitRecord {
            kind: None,
            signal: Some(libc::SIGKILL),
            status: 137,
            end_timestamp: chrono::Utc::now(),
            reason: None,
        })
        .unwrap();
    let refused = fixture.launch("fast", &["--memory-max", "3G"]);
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(
        !refused.status.success(),
        "an exit record released a surviving backend's hold: {stderr}"
    );

    unsafe { libc::kill(-(backend as i32), libc::SIGKILL) };
    let admitted = loop {
        let admitted = fixture.launch("fast", &["--memory-max", "3G"]);
        if admitted.status.success() {
            break admitted;
        }
        assert!(Instant::now() < deadline, "the hold never retired");
        thread::sleep(Duration::from_millis(20));
    };
    let stdout = String::from_utf8(admitted.stdout).unwrap();
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.wait_exit(&handle, deadline);
}

/// Claim: the pool charges every live run in it, whichever store launched it,
/// for as long as the run's processes survive. A 6 GiB run live in one store
/// leaves no room for a 12 GiB request from another store in a 16 GiB ledger,
/// and under accounting a 1 GiB hold in one store is charged to a 2 GiB request
/// in another. Rejects one store's launch charging only its own live runs,
/// which admits 18 GiB into a 16 GiB ledger and 10 GiB into a 9 GiB budget.
#[test]
fn admission_charges_a_live_run_of_every_store() {
    let deadline = Instant::now() + EVENT_WAIT;
    let ledger = Fixture::new(true);
    ledger.write_config(r#"{"memory_total":"16G"}"#);
    let pool = ledger.root.join("pool");
    let (held, stderr) = launch_in(&ledger, &ledger.state, &pool, "wait", "6G");
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    let _ledger_backend = BackendGroup::of(&ledger, &held);
    wait_until(deadline, "the live run's reservation retired", || {
        reservations(&pool).is_empty()
    });
    let refused = launch_in_raw(&ledger, &ledger.root.join("state-b"), &pool, "fast", "12G");
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(
        !refused.status.success(),
        "the second store was admitted beside a live run: {stderr}"
    );
    for expected in [
        "memory admission refused",
        "1 live or starting run is charged its whole request, 6.0 GiB",
        "this run's 12.0 GiB would bring it to 18.0 GiB, past the 16.0 GiB budget",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    release(&ledger, &held, deadline);

    let accounting = Fixture::new(true);
    accounting.container_pool(10 * GIB, 10 * GIB, 7 * GIB, 0);
    let pool = accounting.root.join("pool");
    let (held, stderr) = launch_in(&accounting, &accounting.state, &pool, "wait", "1G");
    assert!(!stderr.contains("memory overcommitted"), "{stderr}");
    let _accounting_backend = BackendGroup::of(&accounting, &held);
    wait_until(deadline, "the live run's reservation retired", || {
        reservations(&pool).is_empty()
    });
    let refused = launch_in_raw(
        &accounting,
        &accounting.root.join("state-b"),
        &pool,
        "fast",
        "2G",
    );
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(
        !refused.status.success(),
        "the second store was admitted beside another store's hold: {stderr}"
    );
    for expected in [
        "memory admission refused",
        "the enclosing cgroup / uses 7.0 GiB",
        "1 live or starting run holds 1.0 GiB more of its hold",
        "past the 9.0 GiB budget",
    ] {
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }
    release(&accounting, &held, deadline);
}

/// Claim: a launch whose run cannot be registered keeps its room in the pool.
/// A 6 GiB launch in store A whose registration write fails leaves its live
/// backend charged through the reservation, so store B's 12 GiB launch
/// against a 16 GiB ledger is refused. Rejects retiring the reservation with
/// the failed registration, which leaves a live unregistered run invisible to
/// every other store and admits 18 GiB into 16 GiB.
#[test]
fn a_failed_registration_keeps_the_live_runs_room() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"16G"}"#);
    let (reached, release_signal) = hold_launch_in_spawn(&fixture);
    let base = fixture.root.join("pool");
    let first = spawn_in(&fixture, &fixture.state, &base, "wait", "6G");
    wait_until(deadline, "the first launch reached its spawn", || {
        reached.exists()
    });
    let pool = pool_directory(&base);
    assert_eq!(reservations(&base).len(), 1, "the launch reserved its room");
    // An ordinary directory obstruction where the registration goes, as a
    // transient storage failure leaves it.
    fs::write(pool.join("runs"), "registration directory obstructed\n").unwrap();
    fs::write(&release_signal, "").unwrap();
    let output = first.wait_with_output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let _backend = recorded_backend(&fixture.state);
    assert!(output.status.success(), "the run did not start: {stderr}");
    assert!(stderr.contains("pool-run-unregistered"), "{stderr}");
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    // Recovering from the storage error restores the registration path.
    fs::remove_file(pool.join("runs")).unwrap();

    let second = launch_in_raw(
        &fixture,
        &fixture.root.join("state-b"),
        &base,
        "fast",
        "12G",
    );
    let refused = String::from_utf8_lossy(&second.stderr).into_owned();
    assert!(
        !second.status.success(),
        "a 12 GiB launch was admitted beside an unregistered live 6 GiB run: {refused}"
    );
    for expected in [
        "memory admission refused",
        "1 live or starting run is charged its whole request, 6.0 GiB",
        "past the 16.0 GiB budget",
    ] {
        assert!(refused.contains(expected), "{expected}: {refused}");
    }
    assert_eq!(
        reservations(&base).len(),
        1,
        "the live run's reservation is the pool's record of its charge"
    );
    release(&fixture, &handle, deadline);
}

/// Claim: the pool charges one launch once, from its reservation to the
/// registration that takes over, whichever store reads it. A 6 GiB launch in
/// store A whose retirement times out leaves its reservation beside its
/// registration; store B reads one live run there and admits a further 8 GiB
/// against a 16 GiB ledger. Rejects counting both records, which reads the
/// launch as two runs holding 12 GiB and refuses a request that fits.
#[test]
fn a_launch_publishing_its_registration_is_charged_once() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    fixture.write_config(r#"{"memory_total":"16G"}"#);
    let (reached, release_signal) = hold_launch_in_spawn(&fixture);
    let base = fixture.root.join("pool");
    let first = spawn_in(&fixture, &fixture.state, &base, "wait", "6G");
    wait_until(deadline, "the first launch reached its spawn", || {
        reached.exists()
    });
    let pool = pool_directory(&base);
    assert_eq!(reservations(&base).len(), 1, "the launch reserved its room");
    // A reader of the pool holds the admission lock across the launch's
    // publication, so its retirement times out and leaves both records.
    let lock = hold_admission_lock(&pool);
    fs::write(&release_signal, "").unwrap();
    wait_until(
        deadline,
        "the first launch published its registration",
        || !registrations(&base).is_empty(),
    );
    assert_eq!(
        reservations(&base).len(),
        1,
        "the reservation waits at the held lock"
    );
    let _backend = recorded_backend(&fixture.state);
    let status = status_in(&fixture, &fixture.root.join("state-b"), &base);
    assert!(
        status.contains("1 live run hold 6.0 GiB more"),
        "store B read one launch as more than one run: {status}"
    );
    let output = first.wait_with_output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    drop(lock);
    assert_eq!(reservations(&base).len(), 1);
    assert_eq!(registrations(&base).len(), 1);

    let second = launch_in_raw(&fixture, &fixture.root.join("state-b"), &base, "fast", "8G");
    let stderr = String::from_utf8_lossy(&second.stderr).into_owned();
    assert!(
        second.status.success(),
        "a 6 GiB live run left no room for 8 GiB in a 16 GiB ledger: {stderr}"
    );
    let second_stdout = String::from_utf8(second.stdout).unwrap();
    let second_handle = second_stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap();
    wait_exit_record(
        &RunStore::new(fixture.root.join("state-b/agent-delegate"))
            .paths(second_handle)
            .unwrap(),
        deadline,
    );
    release(&fixture, &handle, deadline);
}

/// Launch `mode` in `state` sharing `pool`, without waiting for it to end.
fn spawn_in(
    fixture: &Fixture,
    state: &Path,
    pool: &Path,
    mode: &str,
    cap: &str,
) -> std::process::Child {
    let mut command = fixture.command(mode);
    command
        .env("XDG_STATE_HOME", state)
        .env("AGENT_DELEGATE_ADMISSION_DIR", pool)
        .args([
            "run",
            "--no-wait",
            "--profile",
            "extract",
            "--backend",
            "pi",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .args(["--memory-max", cap])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.spawn().unwrap()
}

/// What `status` reports to a store in `state` that shares `pool`.
fn status_in(fixture: &Fixture, state: &Path, pool: &Path) -> String {
    let output = fixture
        .command("fast")
        .env("XDG_STATE_HOME", state)
        .env("AGENT_DELEGATE_ADMISSION_DIR", pool)
        .arg("status")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// The one pool directory the launchers under `base` share.
fn pool_directory(base: &Path) -> PathBuf {
    let mut pools: Vec<PathBuf> = fs::read_dir(base)
        .unwrap_or_else(|error| panic!("read {}: {error}", base.display()))
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    assert_eq!(
        pools.len(),
        1,
        "one pool under {}: {pools:?}",
        base.display()
    );
    pools.pop().unwrap()
}

/// Hold `pool`'s admission lock until the returned file is dropped.
fn hold_admission_lock(pool: &Path) -> fs::File {
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(pool.join("memory-admission.lock"))
        .unwrap();
    let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
    assert_eq!(locked, 0, "lock the pool's admission");
    file
}

/// Wait for the run record at `paths` to hold its exit.
fn wait_exit_record(paths: &agent_delegate::RunPaths, deadline: Instant) {
    wait_until(deadline, "the run wrote its exit record", || {
        paths.read_exit().unwrap().is_some()
    });
}

/// Launch `mode` in `state`, sharing `pool` with every other store, and
/// return the handle and stderr of a launch that started.
fn launch_in(
    fixture: &Fixture,
    state: &Path,
    pool: &Path,
    mode: &str,
    cap: &str,
) -> (String, String) {
    let mut command = fixture.command(mode);
    command
        .env("XDG_STATE_HOME", state)
        .env("AGENT_DELEGATE_ADMISSION_DIR", pool);
    command
        .args([
            "run",
            "--no-wait",
            "--profile",
            "extract",
            "--backend",
            "pi",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .args(["--memory-max", cap]);
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    (handle, String::from_utf8(output.stderr).unwrap())
}

/// Launch in `state` without judging the result.
fn launch_in_raw(
    fixture: &Fixture,
    state: &Path,
    pool: &Path,
    mode: &str,
    cap: &str,
) -> std::process::Output {
    let mut command = fixture.command(mode);
    command
        .env("XDG_STATE_HOME", state)
        .env("AGENT_DELEGATE_ADMISSION_DIR", pool);
    command
        .args([
            "run",
            "--no-wait",
            "--profile",
            "extract",
            "--backend",
            "pi",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .args(["--memory-max", cap]);
    command.output().unwrap()
}

/// The pending reservations in the pools under `base`, named for the pools'
/// directories rather than for `base` itself.
fn reservations(base: &Path) -> Vec<PathBuf> {
    record_files(base, "reservations")
}

/// The run registrations in the pools under `base`.
fn registrations(base: &Path) -> Vec<PathBuf> {
    record_files(base, "runs")
}

/// The `*.json` records under `kind` in every pool directory beneath `base`.
fn record_files(base: &Path, kind: &str) -> Vec<PathBuf> {
    let Ok(pools) = fs::read_dir(base) else {
        return Vec::new();
    };
    let mut records = Vec::new();
    for pool in pools.flatten() {
        let Ok(entries) = fs::read_dir(pool.path().join(kind)) else {
            continue;
        };
        records.extend(entries.flatten().map(|entry| entry.path()).filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        }));
    }
    records
}

/// End a fixture run whose backend outlives its supervisor.
fn release(fixture: &Fixture, handle: &str, deadline: Instant) {
    let backend = fixture
        .paths(handle)
        .read_meta()
        .unwrap()
        .child_pid
        .unwrap();
    unsafe { libc::kill(-(backend as i32), libc::SIGKILL) };
    fixture.wait_exit(handle, deadline);
}

/// The slice budget a run records is 16 GiB unless memory_total configures
/// another, whatever the host's MemTotal. The rejected behaviour is a budget
/// derived from MemTotal, which says nothing about what the desktop needs.
#[test]
fn the_default_budget_is_sixteen_gib_whatever_the_host_memory() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    let total = |handle: &str| {
        let memory = fixture.paths(handle).read_meta().unwrap().memory.unwrap();
        (memory.total_bytes, memory.requested_bytes)
    };
    for (host, available) in [(64 * GIB, 48 * GIB), (8 * GIB, 7 * GIB)] {
        fixture.host_memory(host, available);
        let (default, _) = fixture.run("fast", None);
        assert_eq!(total(&default), (16 * GIB, 6 * GIB), "MemTotal {host}");
        fixture.wait_exit(&default, deadline);
    }

    fixture.write_config(r#"{"memory_total":"12G"}"#);
    let (configured, _) = fixture.run("fast", None);
    assert_eq!(total(&configured), (12 * GIB, 6 * GIB));
    fixture.wait_exit(&configured, deadline);
}

/// A user manager that never answers costs a memory-scoped launch its
/// bounded deadlines, then the run starts without a verified limit and says
/// why. The rejected behaviour is the supervisor blocking on the stalled
/// query before it announces its child, so `run` blocks for as long as the
/// manager stalls.
#[test]
fn a_stalled_user_manager_bounds_the_memory_scope_preparation() {
    let fixture = Fixture::new(false);
    executable::write_executable(
        &fixture.bin.join("systemctl"),
        "#!/bin/sh\nexec sleep 120\n",
    );
    let started = Instant::now();
    let (handle, _) = fixture.run("fast", Some("64M"));
    // One deadline for the supervisor's own scope, one for the memory scope,
    // and slack for a loaded machine.
    let bound = Duration::from_secs(10) * 2 + Duration::from_secs(15);
    assert!(
        started.elapsed() < bound,
        "run took {:?}",
        started.elapsed()
    );
    let exit = fixture.wait_exit(&handle, Instant::now() + EVENT_WAIT);
    assert_eq!(exit["status"], 0, "{exit}");
    let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
    assert!(!memory.applied);
    let reason = memory.unavailable_reason.unwrap();
    assert!(reason.contains("did not answer"), "{reason}");
}

fn scope_available() -> bool {
    Command::new("systemd-run")
        .args([
            "--user",
            "--scope",
            "--quiet",
            "-p",
            "MemoryMax=32M",
            "-p",
            "MemorySwapMax=0",
            "-p",
            "OOMPolicy=continue",
            "--",
            "true",
        ])
        .output()
        .is_ok_and(|output| output.status.success())
}

/// A verified scope bounds allocating backends and cancellation reaches their
/// descendants. Rejects starting the allocation probe without an applied cap.
#[test]
fn scope_kills_over_limit_and_cancel_reaches_its_process_group() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(false);
    let (fast, _) = fixture.run("fast", Some("64M"));
    assert_eq!(fixture.wait_exit(&fast, deadline)["status"], 0);
    assert!(
        fixture
            .paths(&fast)
            .read_meta()
            .unwrap()
            .memory
            .unwrap()
            .applied,
        "the allocating backend requires a verified scope"
    );
    let (oom, _) = fixture.run("oom", Some("64M"));
    let exit = fixture.wait_exit(&oom, deadline);
    assert_eq!(exit["status"], 137);
    assert!(
        exit["reason"].as_str().unwrap().contains("memory-limit"),
        "{exit}"
    );
    assert!(exit["reason"].as_str().unwrap().contains("oom_kill="));
    let meta = fixture.paths(&oom).read_meta().unwrap();
    let memory = meta.memory.unwrap();
    assert!(memory.applied);
    assert!(memory.oom_kill > 0);
    assert_eq!(memory.requested_bytes, 64 * 1024 * 1024);
    let unit = memory.unit.unwrap();
    wait_scope_stopped(deadline, &unit);

    let (waiting, _) = fixture.run("wait", Some("64M"));
    let child_pid = fixture.wait_child_pid(deadline);
    let output = fixture
        .command("wait")
        .args(["cancel", &waiting, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let exit = fixture.wait_exit(&waiting, deadline);
    assert!(exit["reason"]
        .as_str()
        .unwrap()
        .contains("user-cancellation"));
    let memory = fixture.paths(&waiting).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied);
    let unit = memory.unit.unwrap();
    wait_scope_stopped(deadline, &unit);
    wait_until(
        deadline,
        &format!("descendant {child_pid} survived cancellation"),
        || !descendant_alive(child_pid),
    );
}

#[test]
fn scope_ends_run_when_only_a_descendant_is_oom_killed() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(false);
    let (descendant, _) = fixture.run("descendant", Some("64M"));
    let exit = fixture.wait_exit(&descendant, deadline);
    assert_eq!(exit["status"], 137, "{exit}");
    assert!(
        exit["reason"].as_str().unwrap().contains("memory-limit"),
        "{exit}"
    );
    assert!(exit["reason"].as_str().unwrap().contains("oom_kill="));
    let meta = fixture.paths(&descendant).read_meta().unwrap();
    let memory = meta.memory.unwrap();
    assert!(memory.applied);
    assert!(memory.oom_kill > 0);
    let unit = memory.unit.unwrap();
    wait_scope_stopped(deadline, &unit);
}

#[test]
fn scope_ends_run_when_descendant_oom_beats_a_successful_parent_exit() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(false);
    let (handle, _) = fixture.run("descendant-exit", Some("64M"));
    let exit = fixture.wait_exit(&handle, deadline);
    assert_eq!(exit["status"], 137, "{exit}");
    assert!(
        exit["reason"].as_str().unwrap().contains("memory-limit"),
        "{exit}"
    );
    let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied);
    assert!(memory.oom_kill > 0);
    wait_scope_stopped(deadline, &memory.unit.unwrap());
}

#[test]
fn scope_gives_descendant_oom_precedence_over_cancellation() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(false);
    let (handle, _) = fixture.run("descendant-cancel-exit", Some("64M"));
    fixture.wait_child_pid(deadline);
    let output = fixture
        .command("descendant-cancel-exit")
        .args(["cancel", &handle, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let outcome: Value = serde_json::from_slice(&output.stdout).unwrap();
    let command_id = outcome["command_id"].as_str().unwrap().to_owned();
    assert_ne!(outcome["outcome"], "rejected", "{outcome}");
    let exit = fixture.wait_exit(&handle, deadline);
    assert_eq!(exit["status"], 137, "{exit}");
    let reason = exit["reason"].as_str().unwrap();
    assert!(reason.contains("memory-limit"), "{exit}");
    assert!(!reason.contains("user-cancellation"), "{exit}");
    let meta = fixture.paths(&handle).read_meta().unwrap();
    let signal = meta
        .cancel_signal_sent
        .as_ref()
        .expect("cancellation signal was not retained");
    assert_eq!(signal.command_id, command_id);
    assert_eq!(
        meta.cancel_signal_command_id.as_deref(),
        Some(command_id.as_str())
    );
    assert!(meta
        .cancel_commands
        .iter()
        .any(|command| command.command_id == command_id && command.outcome != "rejected"));
    let memory = meta.memory.unwrap();
    assert!(memory.applied);
    assert!(memory.oom_kill > 0);
    wait_scope_stopped(deadline, &memory.unit.unwrap());
}

#[test]
fn status_reports_retained_oom_evidence_separately_from_the_dispatch_request() {
    let fixture = Fixture::new(true);
    let (handle, _) = fixture.run("fast", Some("48M"));
    fixture.wait_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    paths
        .modify_meta(|meta| {
            let memory = meta.memory.as_mut().unwrap();
            memory.applied = true;
            memory.effective_bytes = Some(32 * 1024 * 1024);
            memory.oom_kill = 0;
            memory.oom_kill_observed = false;
        })
        .unwrap();
    fs::write(
        paths.dir.join("scope-status"),
        r#"{"status":137,"oom_kill":1}"#,
    )
    .unwrap();
    paths
        .write_exit(&agent_delegate::ExitRecord {
            kind: None,
            signal: None,
            status: 137,
            end_timestamp: chrono::Utc::now(),
            reason: None,
        })
        .unwrap();
    let inspect = || {
        let output = fixture
            .command("fast")
            .args(["status", &handle, "--json"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let status = inspect();
    assert_eq!(status["schema"], "agent-delegate-status/5");
    assert_eq!(status["state"]["dispatch"]["memory"]["applied"], false);
    assert_eq!(status["signals"]["memory"]["applied"], true);
    assert_eq!(
        status["signals"]["memory"]["effective_bytes"],
        32 * 1024 * 1024
    );
    assert_eq!(status["signals"]["memory"]["oom_kill"], 1);
    assert!(status["signals"]["exit"]
        .as_str()
        .unwrap()
        .contains("memory-limit:"));
    paths
        .modify_meta(|meta| meta.memory.as_mut().unwrap().effective_bytes = None)
        .unwrap();
    fs::write(
        paths.dir.join("scope-status"),
        r#"{"status":137,"oom_kill":0}"#,
    )
    .unwrap();
    let unknown = inspect();
    assert!(unknown["signals"]["memory"]["effective_bytes"].is_null());
    assert!(unknown["signals"]["memory"]["oom_kill"].is_null());
    assert!(unknown["signals"]["memory"]["terminal_reason"].is_null());
}

#[test]
fn unavailable_manager_records_the_ledger_mechanism() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(true);
    let config = fixture.root.join("config/agent-delegate");
    fs::create_dir_all(&config).unwrap();
    fs::write(
        config.join("config.json"),
        r#"{"memory_max":"48M","memory_total":"1G"}"#,
    )
    .unwrap();
    let (handle, stderr) = fixture.run("fast", None);
    let exit = fixture.wait_exit(&handle, deadline);
    assert_eq!(exit["status"], 0);
    assert_eq!(
        stderr
            .matches("per-run memory limit not enforced (ledger)")
            .count(),
        1
    );
    let inspected = fixture
        .command("fast")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(inspected.status.success());
    assert!(
        !String::from_utf8_lossy(&inspected.stderr).contains("per-run memory limit not enforced")
    );
    let paths = fixture.paths(&handle);
    let meta: Value = serde_json::from_slice(&fs::read(&paths.meta).unwrap()).unwrap();
    assert_eq!(meta["memory"]["mechanism"], "ledger");
    let memory = paths.read_meta().unwrap().memory.unwrap();
    assert_eq!(memory.requested_bytes, 48 * 1024 * 1024);
    assert_eq!(memory.total_bytes, 1024 * 1024 * 1024);
    assert!(!memory.applied);
    assert!(memory
        .unavailable_reason
        .unwrap()
        .contains("manager unavailable"));
    let events = agent_delegate::events::read(&paths).unwrap();
    assert_eq!(
        events[0].data["memory"]["requested_bytes"],
        48 * 1024 * 1024
    );
}

/// A run directory holding a literal `${VARIABLE}` still gets its memory
/// scope. The rejected behaviour is systemd-run expanding the helper's
/// `--run-dir` argument, so the helper cannot find the run and the backend
/// runs without its limit.
#[test]
fn a_dollar_in_the_run_directory_keeps_the_memory_scope() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::named("-${AGENT_DELEGATE_TEST_UNSET}", false);
    let (handle, _) = fixture.run("fast", Some("64M"));
    assert_eq!(fixture.wait_exit(&handle, deadline)["status"], 0);
    let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied, "{:?}", memory.unavailable_reason);
    wait_scope_stopped(deadline, &memory.unit.unwrap());
}

/// A label long enough to put the memory unit names past systemd's limit
/// still gets its memory scope. The rejected behaviour is a probe or scope
/// unit name systemd refuses, which leaves the run without its limit.
#[test]
fn a_long_label_keeps_the_memory_scope() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new(false);
    let label = "l".repeat(230);
    let (handle, _) = fixture.run_with("fast", &["--memory-max", "64M", "--label", &label]);
    assert_eq!(fixture.wait_exit(&handle, deadline)["status"], 0);
    let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied, "{:?}", memory.unavailable_reason);
    let unit = memory.unit.unwrap();
    assert!(unit.len() + ".scope".len() <= 255, "{unit}");
    wait_scope_stopped(deadline, &unit);
}

/// Stops a test's own slice and removes the runtime limits `prepare` set on
/// it, so systemd unloads it.
struct RevertSlice(String);

impl Drop for RevertSlice {
    fn drop(&mut self) {
        for verb in ["stop", "revert"] {
            let _ = Command::new("systemctl")
                .args(["--user", verb, &self.0])
                .output();
        }
    }
}

/// Test runs share agent-delegate-test.slice, nested in the operator's
/// slice: their memory scopes are named agent-delegate-test-*, one the
/// kernel OOM-killed in is gone from the manager once its run ends, and the
/// slice a run joins throttles below its MemoryMax. A slice of this test's
/// own, nested in the test slice, starts with no MemoryHigh, so only the
/// run's own preparation can set it. The rejected behaviours are test
/// scopes indistinguishable from the operator's runs, test runs resetting
/// the operator's slice limits, and a MemoryHigh that never throttles.
#[test]
fn test_runs_use_a_collected_and_throttled_test_slice() {
    assert_eq!(
        std::env::var("AGENT_DELEGATE_SLICE").as_deref(),
        Ok(TEST_SLICE),
        "cargo's [env] must place every suite's runs in the test slice"
    );
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let deadline = Instant::now() + EVENT_WAIT;
    let mut fixture = Fixture::new(false);
    let stem = format!("agent-delegate-test-throttle{}", std::process::id());
    fixture.slice = format!("{stem}.slice");
    let _revert = RevertSlice(fixture.slice.clone());
    let (handle, _) = fixture.run("oom", Some("64M"));
    assert_eq!(fixture.wait_exit(&handle, deadline)["status"], 137);
    let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied && memory.oom_kill > 0, "{memory:?}");
    assert_eq!(memory.slice.as_deref(), Some(&*fixture.slice));
    let unit = memory.unit.clone().unwrap();
    assert_eq!(unit, format!("{stem}-{handle}"));
    let cgroup = memory.cgroup.clone().unwrap();
    assert!(
        cgroup.ends_with(&format!(
            "/agent-delegate.slice/{TEST_SLICE}/{}/{unit}.scope",
            fixture.slice
        )),
        "{cgroup}"
    );
    let slice = Path::new("/sys/fs/cgroup")
        .join(cgroup.trim_start_matches('/'))
        .parent()
        .unwrap()
        .to_owned();
    let read = |name: &str| {
        fs::read_to_string(slice.join(name))
            .unwrap()
            .trim()
            .to_owned()
    };
    assert_eq!(read("memory.max"), memory.total_bytes.to_string());
    let high: u64 = read("memory.high").parse().unwrap();
    assert!(high < memory.total_bytes, "memory.high {high}");
    assert_eq!(high, memory.high_bytes.unwrap() / 4096 * 4096);
    wait_until(deadline, &format!("{unit}.scope was not collected"), || {
        Command::new("systemctl")
            .args(["--user", "show", "--property=LoadState", "--value"])
            .arg(format!("{unit}.scope"))
            .output()
            .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).trim() == "not-found")
    });
}

/// The slices the recorded manager was asked to change.
fn slices_set(log: &Path) -> Vec<String> {
    fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.strip_prefix("systemctl --user set-property --runtime "))
        .map(|rest| rest.split(' ').next().unwrap().to_owned())
        .collect()
}

/// Launched by [`every_test_process_is_held_to_the_test_slice`] in a fresh
/// test process: one run under a recording manager with the slice the
/// process holds, its recorded slices written to `MEMORY_SLICE_PROBE`.
#[test]
fn slice_guard_probe() {
    let Some(report) = std::env::var_os("MEMORY_SLICE_PROBE") else {
        return;
    };
    let deadline = Instant::now() + EVENT_WAIT;
    let mut fixture = Fixture::new(false);
    fixture.slice = std::env::var("AGENT_DELEGATE_SLICE").unwrap_or_default();
    let log = fixture.record_manager();
    let (handle, _) = fixture.run("fast", Some("64M"));
    fixture.wait_exit(&handle, deadline);
    fs::write(report, slices_set(&log).join("\n")).unwrap();
}

/// A test process holds every run it launches to the test slice whatever
/// it inherits and whether or not cargo started it: a missing
/// AGENT_DELEGATE_SLICE becomes the test slice, a slice nested in it is
/// kept, and an empty value or the operator's slice stops the process
/// before any test runs. The rejected behaviour is a test run that sets the
/// limits of the operator's agent-delegate.slice. Every launch here goes to
/// a recording manager.
#[test]
fn every_test_process_is_held_to_the_test_slice() {
    let fixture = Fixture::new(true);
    for (case, inherited, recorded) in [
        ("missing", None, Some(TEST_SLICE)),
        (
            "nested",
            Some("agent-delegate-test-external.slice"),
            Some("agent-delegate-test-external.slice"),
        ),
        ("empty", Some(""), None),
        ("operator", Some("agent-delegate.slice"), None),
    ] {
        let report = fixture.root.join(format!("probe-{case}"));
        let mut probe = Command::new(std::env::current_exe().unwrap());
        probe
            .args(["--exact", "slice_guard_probe", "--test-threads=1"])
            .env("MEMORY_SLICE_PROBE", &report)
            .env("PATH", {
                let mut path = OsString::from(&fixture.bin);
                path.push(":");
                path.push(std::env::var_os("PATH").unwrap());
                path
            })
            .env_remove("AGENT_DELEGATE_TESTING");
        match inherited {
            Some(slice) => probe.env("AGENT_DELEGATE_SLICE", slice),
            None => probe.env_remove("AGENT_DELEGATE_SLICE"),
        };
        let output = probe.output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        match recorded {
            Some(slice) => {
                assert!(output.status.success(), "{case}: {stderr}");
                assert_eq!(
                    fs::read_to_string(&report).unwrap(),
                    slice,
                    "{case}: the slice the run set"
                );
            }
            None => {
                assert_eq!(output.status.code(), Some(101), "{case}: {stderr}");
                assert!(stderr.contains("test slice guard"), "{case}: {stderr}");
                assert!(!report.exists(), "{case}: a test ran");
            }
        }
    }
}

/// With AGENT_DELEGATE_TESTING set, agent-delegate refuses to set the
/// operator's slice limits however the slice was chosen, named or left
/// empty, and the run starts without its scope and says why. The rejected
/// behaviour is a test process outside the guard, such as a service that
/// lost its environment, setting agent-delegate.slice. The manager here
/// only records.
#[test]
fn under_test_the_operators_slice_is_refused() {
    let deadline = Instant::now() + EVENT_WAIT;
    for slice in ["agent-delegate.slice", ""] {
        let mut fixture = Fixture::new(false);
        fixture.slice = slice.to_owned();
        let log = fixture.record_manager();
        let mut command = fixture.command("fast");
        command
            .env("AGENT_DELEGATE_TESTING", "1")
            .args([
                "run",
                "--no-wait",
                "--profile",
                "extract",
                "--backend",
                "pi",
                "--repo",
            ])
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .args(["--memory-max", "64M"]);
        let output = command.output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{slice:?}: {stderr}");
        let handle = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: ").map(str::to_owned))
            .unwrap();
        fixture.wait_exit(&handle, deadline);
        assert_eq!(slices_set(&log), Vec::<String>::new(), "{slice:?}");
        let memory = fixture.paths(&handle).read_meta().unwrap().memory.unwrap();
        assert!(
            memory
                .unavailable_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("AGENT_DELEGATE_TESTING")),
            "{slice:?}: {memory:?}"
        );
    }
}
