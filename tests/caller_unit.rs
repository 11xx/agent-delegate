//! A dispatched run belongs to its own user unit, so it outlives the process
//! and the systemd unit that dispatched it.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::user_unit::scope_unit;
use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One bound for every wait; each wait polls its own event.
const EVENT_WAIT: Duration = Duration::from_secs(60);

/// How long the fake backend works before it exits 0. It must outlast the
/// dispatching unit by enough that a supervisor killed with that unit cannot
/// have recorded the exit first.
const BACKEND_SECONDS: u32 = 3;

/// A backend that outlasts every wait in its test, so only a cancellation can
/// end it in time.
const LONG_BACKEND_SECONDS: u32 = 120;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    /// The cgroup tree admission reads in place of the host's.
    cgroups: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::with_backend(name, BACKEND_SECONDS)
    }

    fn with_backend(name: &str, backend_seconds: u32) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/caller-unit-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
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
        fs::write(&brief, "caller unit fixture").unwrap();
        let cgroups = root.join("cgroups");
        fs::create_dir_all(&cgroups).unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"fixture\",\"profile\":\"extract\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &bin.join("pi"),
            format!("#!/bin/sh\nsleep {backend_seconds}\necho complete\n"),
        );
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            cgroups,
        }
    }

    /// Replace the user manager tools with ones that cannot reach a manager.
    fn without_user_manager(&self) {
        for tool in ["systemctl", "systemd-run"] {
            executable::write_executable(
                &self.bin.join(tool),
                "#!/bin/sh\necho 'Failed to connect to user scope bus via local transport: No medium found' >&2\nexit 1\n",
            );
        }
    }

    /// Replace systemd-run with one that cannot start a scope, while the
    /// user manager still answers.
    fn without_scopes(&self) {
        executable::write_executable(
            &self.bin.join("systemd-run"),
            "#!/bin/sh\n[ \"$1\" = --help ] && exit 0\necho 'Failed to start transient scope unit: Access denied' >&2\nexit 1\n",
        );
    }

    fn environment(&self) -> Vec<(&'static str, OsString)> {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        vec![
            ("PATH", path),
            ("HOME", self.root.clone().into()),
            ("XDG_STATE_HOME", self.state.clone().into()),
            ("XDG_CONFIG_HOME", self.root.join("config").into()),
            ("CLAUDE_CONFIG_DIR", self.state.join("claude").into()),
            ("CODEX_HOME", self.state.join("codex").into()),
            ("PI_CODING_AGENT_DIR", self.state.join("pi").into()),
            (
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions").into(),
            ),
            (
                "AGENT_DELEGATE_SLICE",
                test_variable("AGENT_DELEGATE_SLICE"),
            ),
            (
                "AGENT_DELEGATE_MEMINFO",
                test_variable("AGENT_DELEGATE_MEMINFO"),
            ),
            // No cgroup above these runs carries a limit, so admission reads
            // the ledger rather than whatever scope the test host runs in.
            ("AGENT_DELEGATE_CGROUP_ROOT", self.cgroups.clone().into()),
            (
                "AGENT_DELEGATE_TESTING",
                test_variable("AGENT_DELEGATE_TESTING"),
            ),
        ]
    }

    /// The fixture environment as `systemd-run --setenv` arguments, since a
    /// service starts from the manager's environment rather than the caller's.
    fn unit_environment(&self) -> Vec<OsString> {
        self.environment()
            .into_iter()
            .map(|(name, value)| {
                let mut assignment = OsString::from(format!("--setenv={name}="));
                assignment.push(value);
                assignment
            })
            .collect()
    }

    fn run_arguments(&self) -> Vec<OsString> {
        vec![
            "run".into(),
            "--profile".into(),
            "extract".into(),
            "--backend".into(),
            "pi".into(),
            "--repo".into(),
            self.repo.clone().into(),
            "--brief".into(),
            self.brief.clone().into(),
        ]
    }

    fn agent_delegate(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        // A Codex caller's dispatch also arms a completion watcher.
        command
            .env_remove("CODEX_THREAD_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .envs(self.environment());
        command
    }

    fn run(&self) -> (String, String) {
        self.run_with(&[])
    }

    fn run_with(&self, extra: &[&str]) -> (String, String) {
        let output = self
            .agent_delegate()
            .args(self.run_arguments())
            .args(extra)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap_or_else(|| panic!("run printed no handle: {stdout}"))
            .to_owned();
        (handle, String::from_utf8(output.stderr).unwrap())
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn only_handle(&self) -> String {
        let runs = self.store().list_paths().unwrap();
        assert_eq!(runs.len(), 1, "expected exactly one dispatched run");
        runs[0].handle.clone()
    }

    /// Poll for the run's exit record the way `status` does, reconciling a
    /// run whose supervisor and child are both gone as `executor-lost`.
    fn wait_exit(&self, handle: &str) -> Value {
        let paths = self.store().paths(handle).unwrap();
        let deadline = Instant::now() + EVENT_WAIT;
        loop {
            let _ = agent_delegate::reconcile_lost_executor(&paths);
            if let Some(exit) = paths.read_exit().unwrap() {
                return serde_json::to_value(exit).unwrap();
            }
            assert!(
                Instant::now() < deadline,
                "run {handle} wrote no exit record within {EVENT_WAIT:?}"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn meta(&self, handle: &str) -> Value {
        serde_json::to_value(self.store().paths(handle).unwrap().read_meta().unwrap()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Ok(runs) = self.store().list_paths() {
            for run in runs {
                stop_unit(&scope_unit(&format!(
                    "agent-delegate-supervisor-{}",
                    run.handle
                )));
                if let Some(unit) = run.read_meta().ok().and_then(|meta| meta.memory?.unit) {
                    stop_unit(&format!("{unit}.scope"));
                }
            }
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// A transient service a test starts processes in. It is stopped when the
/// guard drops, so a test that returns, fails an assertion or panics never
/// leaves it running past its fixture.
struct Service {
    unit: String,
}

impl Service {
    fn new(role: &str) -> Self {
        Self {
            unit: format!(
                "agent-delegate-test-{role}-{}-{}.service",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ),
        }
    }

    /// A `systemd-run` command that starts this service with the fixture's
    /// environment; the caller adds any further options and the command line.
    fn systemd_run(&self, fixture: &Fixture) -> Command {
        let mut command = Command::new("systemd-run");
        command
            .args(["--user", "--collect", "--quiet"])
            .arg(format!("--unit={}", self.unit))
            .args(fixture.unit_environment());
        command
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        stop_unit(&self.unit);
    }
}

fn active_state(unit: &str) -> String {
    let output = Command::new("systemctl")
        .args(["--user", "show", "--property=ActiveState", "--value", unit])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn stop_unit(unit: &str) {
    let _ = Command::new("systemctl")
        .args(["--user", "stop", unit])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Why a user manager cannot host the test's transient units, or nothing when
/// it can.
fn user_manager_unavailable() -> Option<String> {
    match Command::new("systemd-run")
        .args(["--user", "--scope", "--quiet", "--collect", "--", "true"])
        .output()
    {
        Ok(output) if output.status.success() => None,
        Ok(output) => Some(String::from_utf8_lossy(&output.stderr).trim().to_owned()),
        Err(error) => Some(error.to_string()),
    }
}

/// Run `command` to completion within `bound`, killing it when the bound
/// passes.
fn bounded(mut command: Command, bound: Duration) -> Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + bound;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!(
                "command did not finish within {bound:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

/// A run dispatched from a transient service that exits right after `run`
/// returns must still record its own exit, and its memory scope joins the
/// test slice the service was given. The rejected behaviours are the
/// supervisor dying with the service's control group, which leaves the run
/// to be reconciled as `executor-lost`, and a service started without the
/// test slice, whose run sets the operator's agent-delegate.slice limits.
#[test]
fn a_run_outlives_the_service_unit_that_dispatched_it() {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::new("service");
    let service = Service::new("caller");
    let mut command = service.systemd_run(&fixture);
    command
        .args([
            "--wait",
            "--",
            "/bin/sh",
            "-c",
            r#"agent-delegate "$@"; exit 0"#,
            "sh",
        ])
        .args(fixture.run_arguments());
    let dispatched = bounded(command, EVENT_WAIT);
    drop(service);
    assert!(
        dispatched.status.success(),
        "dispatching unit failed: {}",
        String::from_utf8_lossy(&dispatched.stderr)
    );

    let handle = fixture.only_handle();
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0, "{exit}");
    assert!(
        !exit["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("executor-lost"),
        "{exit}"
    );
    let memory = fixture
        .store()
        .paths(&handle)
        .unwrap()
        .read_meta()
        .unwrap()
        .memory
        .unwrap();
    assert_eq!(memory.slice(), "agent-delegate-test.slice");
}

/// A run whose run directory holds a literal `${VARIABLE}` dispatches in its
/// own unit and finishes. The rejected behaviour is systemd-run expanding the
/// run-directory argument, so the supervisor opens another directory and the
/// launch fails.
#[test]
fn a_run_directory_with_a_literal_dollar_expression_dispatches() {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::new("dollar-${AGENT_DELEGATE_TEST_UNSET}");
    let (handle, stderr) = fixture.run();
    assert!(!stderr.contains("shares the caller's cgroup"), "{stderr}");
    let placement = fixture.meta(&handle)["supervisor_unit"].clone();
    assert_eq!(
        placement["unit"],
        scope_unit(&format!("agent-delegate-supervisor-{handle}")).as_str(),
        "{placement}"
    );
    assert_eq!(fixture.wait_exit(&handle)["status"], 0);
}

/// Without a reachable user manager a run still dispatches and finishes, and
/// `run` says once, in one plain line, that the run shares the caller's cgroup.
/// The rejected behaviours are a failed dispatch and a silent fallback that
/// leaves a caller under a unit unaware its run dies with that unit.
#[test]
fn without_a_user_manager_a_run_dispatches_in_the_callers_cgroup_and_says_so() {
    let fixture = Fixture::new("no-manager");
    fixture.without_user_manager();
    let (handle, stderr) = fixture.run();
    let notices: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("shares the caller's cgroup"))
        .collect();
    assert_eq!(notices.len(), 1, "{stderr}");
    assert!(
        notices[0].contains("user systemd manager unavailable"),
        "{stderr}"
    );
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0, "{exit}");
    let placement = &fixture.meta(&handle)["supervisor_unit"];
    assert!(placement.get("unit").is_none(), "{placement}");
    assert!(
        placement["shared_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("user systemd manager unavailable")),
        "{placement}"
    );
}

/// A caller-outliving helper whose own scope cannot be started while the
/// user manager answers is said on stderr, recorded on its run and reported
/// by `status`. The rejected behaviour is a helper that silently stays in its
/// caller's cgroup, where the caller's unit ends it unseen.
#[test]
fn a_helper_left_in_its_callers_cgroup_is_recorded_and_reported() {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::new("shared-helper");
    fixture.without_scopes();
    let (handle, _) = fixture.run();
    let mut command = fixture.agent_delegate();
    command.args(["wait", &handle, "--cancel-on-hangup"]);
    let waited = bounded(command, EVENT_WAIT);
    let stderr = String::from_utf8_lossy(&waited.stderr);
    assert!(waited.status.success(), "{stderr}");
    let notices: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("wait guardian shares the caller's cgroup"))
        .collect();
    assert_eq!(notices.len(), 1, "{stderr}");

    let shared = fixture.meta(&handle)["shared_helpers"].clone();
    assert_eq!(shared.as_array().map(Vec::len), Some(1), "{shared}");
    assert_eq!(shared[0]["helper"], "wait guardian", "{shared}");
    let unit = shared[0]["unit"].as_str().unwrap_or_default().to_owned();
    assert!(
        unit.starts_with(&format!("agent-delegate-wait-{handle}-")) && unit.ends_with(".scope"),
        "{shared}"
    );
    let reason = shared[0]["reason"].as_str().unwrap_or_default().to_owned();
    assert!(
        reason.starts_with("systemd-run could not start"),
        "{shared}"
    );

    let status = fixture
        .agent_delegate()
        .args(["status", &handle])
        .output()
        .unwrap();
    let status = String::from_utf8(status.stdout).unwrap();
    assert!(
        status.contains(&format!(
            "helper unit: wait guardian shares the caller's cgroup instead of {unit}: {reason}\n"
        )),
        "{status}"
    );
    let json = fixture
        .agent_delegate()
        .args(["status", "--json", &handle])
        .output()
        .unwrap();
    let json: Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(
        json["signals"]["shared_helpers"][0]["unit"],
        unit.as_str(),
        "{json}"
    );
}

/// The supervisor's own unit is recorded in the run's metadata, with the
/// cgroup the supervisor read from inside it, and `status` reports both. The
/// rejected behaviour is a run whose unit can only be guessed from its handle.
#[test]
fn the_supervisor_unit_is_recorded_and_reported_by_status() {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::new("recorded");
    let (handle, stderr) = fixture.run();
    assert!(!stderr.contains("shares the caller's cgroup"), "{stderr}");
    let unit = format!("agent-delegate-supervisor-{handle}.scope");
    let placement = fixture.meta(&handle)["supervisor_unit"].clone();
    assert_eq!(placement["unit"], unit.as_str(), "{placement}");
    let cgroup = placement["cgroup"].as_str().unwrap_or_default().to_owned();
    assert!(cgroup.ends_with(&format!("/{unit}")), "{placement}");

    let status = fixture
        .agent_delegate()
        .args(["status", &handle])
        .output()
        .unwrap();
    let status = String::from_utf8(status.stdout).unwrap();
    assert!(
        status.contains(&format!("supervisor unit: {unit}; cgroup {cgroup}\n")),
        "{status}"
    );
    let json = fixture
        .agent_delegate()
        .args(["status", "--json", &handle])
        .output()
        .unwrap();
    let json: Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(
        json["signals"]["supervisor_unit"]["unit"],
        unit.as_str(),
        "{json}"
    );
    assert_eq!(fixture.wait_exit(&handle)["status"], 0);
}

/// A `wait --cancel-on-hangup` waiter killed together with its service unit
/// still has its hangup observed, so its run is cancelled. The rejected
/// behaviour is a guardian that dies with the waiter's unit and leaves the run
/// working for a caller that is gone.
#[test]
fn a_hangup_guardian_cancels_its_run_when_the_waiters_unit_stops() {
    hangup_guardian_cancels_its_run(&[]);
}

/// The guardian of a run whose handle is near the file-name limit still gets
/// a unit of its own. The rejected behaviour is a guardian unit name past
/// systemd's limit, which leaves the guardian in the waiter's unit to die with
/// it.
#[test]
fn a_long_label_keeps_the_hangup_guardian_in_its_own_unit() {
    let label = "x".repeat(230);
    hangup_guardian_cancels_its_run(&["--label", &label]);
}

fn hangup_guardian_cancels_its_run(run_options: &[&str]) {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::with_backend("hangup", LONG_BACKEND_SECONDS);
    let (handle, stderr) = fixture.run_with(run_options);
    assert!(!stderr.contains("shares the caller's cgroup"), "{stderr}");
    let waiter = Service::new("waiter");
    let mut command = waiter.systemd_run(&fixture);
    command.args([
        "--",
        env!("CARGO_BIN_EXE_agent-delegate"),
        "wait",
        &handle,
        "--cancel-on-hangup",
    ]);
    let started = bounded(command, EVENT_WAIT);
    assert!(
        started.status.success(),
        "waiter unit failed to start: {}",
        String::from_utf8_lossy(&started.stderr)
    );

    let run_dir = fixture.store().paths(&handle).unwrap().dir;
    let deadline = Instant::now() + EVENT_WAIT;
    while !guardian_running(&run_dir) {
        assert!(
            Instant::now() < deadline,
            "no wait guardian for {handle} started within {EVENT_WAIT:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    drop(waiter);

    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["kind"], "cancelled", "{exit}");
}

/// A test's service is stopped when the test panics while the service still
/// runs. The rejected behaviour is a service left running after its test
/// failed, free to act on a fixture that has been removed.
#[test]
fn a_service_is_stopped_when_its_test_panics() {
    if let Some(reason) = user_manager_unavailable() {
        eprintln!("skipping caller-unit test: no reachable user systemd manager: {reason}");
        return;
    }
    let fixture = Fixture::new("guard");
    let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let service = Service::new("guard");
        let mut command = service.systemd_run(&fixture);
        command.args(["--", "/bin/sleep", "120"]);
        let started = bounded(command, EVENT_WAIT);
        assert!(started.status.success(), "service failed to start");
        let deadline = Instant::now() + EVENT_WAIT;
        while active_state(&service.unit) != "active" {
            assert!(Instant::now() < deadline, "service never became active");
            thread::sleep(Duration::from_millis(50));
        }
        std::panic::panic_any(service.unit.clone());
    }));
    let unit = unwound.unwrap_err().downcast::<String>().unwrap();
    let state = active_state(&unit);
    stop_unit(&unit);
    assert!(
        matches!(state.as_str(), "inactive" | "failed"),
        "{unit} is {state} after its test panicked"
    );
}

/// Whether a `__wait_guardian` process is running for `run_dir`. Only the
/// guardian's own command line counts, not a launcher that names it.
fn guardian_running(run_dir: &Path) -> bool {
    let wanted = [
        b"__wait_guardian".as_slice(),
        b"--run-dir",
        run_dir.as_os_str().as_encoded_bytes(),
    ];
    fs::read_dir("/proc").unwrap().flatten().any(|entry| {
        fs::read(entry.path().join("cmdline")).is_ok_and(|cmdline| {
            let arguments: Vec<_> = cmdline.split(|byte| *byte == 0).collect();
            arguments.get(1..=wanted.len()) == Some(wanted.as_slice())
        })
    })
}

/// A variable the repository's cargo configuration sets for test processes,
/// which a service never inherits. Without the test slice, a run started in
/// the service would set the limits of the operator's agent-delegate.slice.
fn test_variable(name: &str) -> OsString {
    let value = std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("{name} is unset; run the tests through cargo"));
    if name == "AGENT_DELEGATE_SLICE" {
        assert_ne!(
            value, "agent-delegate.slice",
            "tests must not use the operator's slice"
        );
    }
    value
}
