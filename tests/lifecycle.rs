mod common;

use agent_delegate::{
    build_codex_invocation, cancel_computer_use_run, deadline_from, spawn_detached_with_supervisor,
    CodexMode, CodexSandbox, ExitRecord, FirstArtifact, FirstArtifactKind, Route, RunMeta, RunMode,
    RunPaths, RunStore, StdinSource, WorkerCleanupState, WorkerLifecycleState, WorkerOutcome,
    WorkerTerminationReason, DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

static TEST_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct ComputerUseFixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
    handles: Vec<String>,
}

impl ComputerUseFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/computer-use-lifecycle-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&task).unwrap();
        fs::write(
            bin.join("agent-routing"),
            "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"computer-use-fake\",\"profile\":\"computer-use\",\"provider\":\"local\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n",
        )
        .unwrap();
        fs::write(
            bin.join("pi"),
            "#!/bin/sh\ncase \"${FAKE_WORKER_MODE:-loop}\" in\n  fast) printf 'completed fake round\\n'; exit 0 ;;\n  fail) printf 'partial fake round\\n'; exit 7 ;;\n  silent) sleep 30 ;;\n  *) counter=0; while :; do counter=$((counter + 1)); printf 'active fake output %s\\n' \"$counter\"; sleep 0.05; done ;;\nesac\n",
        )
        .unwrap();
        for name in ["agent-routing", "pi"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "A deterministic computer-use fixture round.\n").unwrap();
        Self {
            root,
            bin,
            state,
            task,
            brief,
            handles: Vec::new(),
        }
    }

    fn command(&self, mode: &str) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("FAKE_WORKER_MODE", mode)
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn launch(&mut self, mode: &str, round_timeout: u64, first_output_timeout: u64) -> String {
        let output = self
            .command(mode)
            .arg("run")
            .args(["--profile", "computer-use", "--backend", "pi"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .arg("--round-timeout")
            .arg(round_timeout.to_string())
            .arg("--first-output-timeout")
            .arg(first_output_timeout.to_string())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "computer-use launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        self.handles.push(handle.clone());
        handle
    }

    fn launch_output(
        &self,
        mode: &str,
        round_timeout: u64,
        first_output_timeout: u64,
    ) -> std::process::Output {
        let mut command = self.command(mode);
        command.env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()));
        command
            .arg("run")
            .args(["--profile", "computer-use", "--backend", "pi"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .arg("--round-timeout")
            .arg(round_timeout.to_string())
            .arg("--first-output-timeout")
            .arg(first_output_timeout.to_string())
            .output()
            .unwrap()
    }

    fn wait(&self, handle: &str, timeout: u64) -> std::process::Output {
        self.command("ignored")
            .args(["wait", handle, "--timeout"])
            .arg(timeout.to_string())
            .output()
            .unwrap()
    }

    fn paths(&self, handle: &str) -> RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }
}

impl Drop for ComputerUseFixture {
    fn drop(&mut self) {
        for handle in &self.handles {
            let paths = self.paths(handle);
            let _ = cancel_computer_use_run(&paths);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct GitFixture {
    root: PathBuf,
    primary: PathBuf,
    linked: PathBuf,
}

impl GitFixture {
    fn new() -> Self {
        let root = fs::canonicalize(".").unwrap().join(format!(
            "target/codex-worktree-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let primary = root.join("primary");
        let linked = root.join("linked");

        run_git(Command::new("git").args(["init", "--quiet"]).arg(&primary));
        run_git(Command::new("git").arg("-C").arg(&primary).args([
            "config",
            "user.name",
            "agent-delegate test",
        ]));
        run_git(Command::new("git").arg("-C").arg(&primary).args([
            "config",
            "user.email",
            "agent-delegate@example.invalid",
        ]));
        run_git(Command::new("git").arg("-C").arg(&primary).args([
            "config",
            "commit.gpgsign",
            "false",
        ]));
        fs::write(primary.join("tracked.txt"), "fixture\n").unwrap();
        run_git(
            Command::new("git")
                .arg("-C")
                .arg(&primary)
                .args(["add", "tracked.txt"]),
        );
        run_git(
            Command::new("git")
                .arg("-C")
                .arg(&primary)
                .args(["commit", "--quiet", "-m", "fixture"]),
        );
        run_git(
            Command::new("git")
                .arg("-C")
                .arg(&primary)
                .args(["worktree", "add", "--quiet"])
                .arg(&linked)
                .arg("HEAD"),
        );

        Self {
            root,
            primary,
            linked,
        }
    }

    fn common_dir(&self) -> PathBuf {
        fs::canonicalize(self.primary.join(".git")).unwrap()
    }
}

impl Drop for GitFixture {
    fn drop(&mut self) {
        let _ = Command::new("git")
            .arg("-C")
            .arg(&self.primary)
            .args(["worktree", "remove", "--force"])
            .arg(&self.linked)
            .status();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn run_git(command: &mut Command) {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "git command failed: {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn codex_route() -> Route {
    // A Route is obtained from the resolver, never asserted: an outside
    // consumer of this crate cannot build one, which is the boundary
    // tests/route_boundary.rs pins.
    common::resolved_route(
        "implement",
        "codex",
        r#"{
            "backend":"codex","effort":"high","model":"example-model-1",
            "profile":"implement","provider":"openai-codex",
            "route_version":"fixture","stability":"stable"
        }"#,
    )
}

fn expected_codex_args(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    common_dir: Option<&Path>,
    operation: &[&str],
) -> Vec<String> {
    let mut args = vec![
        "exec".to_owned(),
        "-s".to_owned(),
        sandbox.as_str().to_owned(),
        "-C".to_owned(),
        repo.to_string_lossy().into_owned(),
    ];
    if let Some(common_dir) = common_dir {
        args.extend([
            "--add-dir".to_owned(),
            common_dir.to_string_lossy().into_owned(),
        ]);
    }
    args.extend([
        "-m".to_owned(),
        route.model.clone(),
        "-c".to_owned(),
        format!("model_reasoning_effort=\"{}\"", route.effort),
    ]);
    args.extend(operation.iter().map(|value| (*value).to_owned()));
    args.push("-".to_owned());
    args
}

fn assert_codex_invocation(
    invocation: &agent_delegate::Invocation,
    expected_args: Vec<String>,
    prompt: &str,
) {
    assert_eq!(invocation.program, "codex");
    assert_eq!(invocation.cwd, None);
    assert_eq!(invocation.args, expected_args);
    assert_eq!(invocation.stdin, StdinSource::Prompt(prompt.to_owned()));
}

fn test_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("target/lifecycle-tests-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn linked_worktree_codex_write_invocations_have_one_canonical_git_root() {
    let fixture = GitFixture::new();
    let route = codex_route();
    let repo = fs::canonicalize(&fixture.linked).unwrap();
    let common_dir = fixture.common_dir();

    let operations = [
        (CodexMode::Fresh, Vec::new(), "fresh brief"),
        (
            CodexMode::Resume {
                session: agent_delegate::CodexSession::Id("resume-session".to_owned()),
            },
            vec!["resume", "resume-session"],
            "resume brief",
        ),
        (
            CodexMode::Fork {
                session_id: "fork-session".to_owned(),
            },
            vec!["fork", "fork-session"],
            "fork brief",
        ),
    ];
    for (mode, operation, prompt) in operations {
        let invocation = build_codex_invocation(
            &route,
            &repo,
            CodexSandbox::WorkspaceWrite,
            mode,
            None,
            prompt,
        )
        .unwrap();
        assert_codex_invocation(
            &invocation,
            expected_codex_args(
                &route,
                &repo,
                CodexSandbox::WorkspaceWrite,
                Some(&common_dir),
                &operation,
            ),
            prompt,
        );
        assert_eq!(
            invocation
                .args
                .iter()
                .filter(|arg| *arg == "--add-dir")
                .count(),
            1
        );
    }

    let current_dir = fs::canonicalize(".").unwrap();
    let relative_repo = fixture.linked.strip_prefix(current_dir).unwrap();
    let invocation = build_codex_invocation(
        &route,
        relative_repo,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        None,
        "relative brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(
            &route,
            relative_repo,
            CodexSandbox::WorkspaceWrite,
            Some(&common_dir),
            &[],
        ),
        "relative brief",
    );

    for (mode, operation, prompt) in [
        (CodexMode::Fresh, Vec::new(), "read brief"),
        (
            CodexMode::Resume {
                session: agent_delegate::CodexSession::Id("read-resume".to_owned()),
            },
            vec!["resume", "read-resume"],
            "read resume brief",
        ),
        (
            CodexMode::Fork {
                session_id: "read-fork".to_owned(),
            },
            vec!["fork", "read-fork"],
            "read fork brief",
        ),
    ] {
        let invocation =
            build_codex_invocation(&route, &repo, CodexSandbox::ReadOnly, mode, None, prompt)
                .unwrap();
        assert_codex_invocation(
            &invocation,
            expected_codex_args(&route, &repo, CodexSandbox::ReadOnly, None, &operation),
            prompt,
        );
        assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));
    }

    let ordinary = fs::canonicalize(&fixture.primary).unwrap();
    let invocation = build_codex_invocation(
        &route,
        &ordinary,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        None,
        "ordinary brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(&route, &ordinary, CodexSandbox::WorkspaceWrite, None, &[]),
        "ordinary brief",
    );
    assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));

    let plain = std::env::temp_dir().join(format!(
        "agent-delegate-non-git-{}-{}",
        std::process::id(),
        TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir_all(&plain).unwrap();
    let invocation = build_codex_invocation(
        &route,
        &plain,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        None,
        "plain brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(&route, &plain, CodexSandbox::WorkspaceWrite, None, &[]),
        "plain brief",
    );
    assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));
    fs::remove_dir_all(plain).unwrap();
}

#[test]
fn stored_codex_metadata_preserves_the_linked_worktree_root_for_followups() {
    let fixture = GitFixture::new();
    let route = codex_route();
    let repo = fs::canonicalize(&fixture.linked).unwrap();
    let common_dir = fixture.common_dir();
    let fresh = build_codex_invocation(
        &route,
        &repo,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        None,
        "initial brief",
    )
    .unwrap();

    let store = RunStore::new(fixture.root.join("store"));
    let paths = store.create_run(Some("codex"), "codex").unwrap();
    let start = Utc::now();
    paths
        .write_meta(&RunMeta {
            route: route.clone(),
            backend: "codex".to_owned(),
            mode: RunMode::Run,
            program: fresh.program.clone(),
            argv: fresh.args.clone(),
            cwd: repo.clone(),
            repo: repo.clone(),
            brief_path: paths.brief.clone(),
            brief_source: "initial.md".to_owned(),
            label: "codex".to_owned(),
            session_id: Some("stored-session".to_owned()),
            child_pid: None,
            start_timestamp: start,
            first_output_deadline: deadline_from(start, DEFAULT_FIRST_OUTPUT_TIMEOUT),
            first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: true,
            report_path: None,
            arc: None,
            lifecycle: None,
        })
        .unwrap();
    let stored = paths.read_meta().unwrap();
    assert_eq!(stored.argv, fresh.args);
    assert_eq!(stored.repo, repo);
    let common_dir_argument = common_dir.to_string_lossy();
    assert_eq!(
        stored
            .argv
            .windows(2)
            .filter(|pair| pair[0] == "--add-dir" && pair[1] == common_dir_argument.as_ref())
            .count(),
        1
    );

    for (mode, operation, prompt) in [
        (
            CodexMode::Resume {
                session: agent_delegate::CodexSession::Id(stored.session_id.clone().unwrap()),
            },
            vec!["resume", "stored-session"],
            "stored resume brief",
        ),
        (
            CodexMode::Fork {
                session_id: stored.session_id.clone().unwrap(),
            },
            vec!["fork", "stored-session"],
            "stored fork brief",
        ),
    ] {
        let invocation = build_codex_invocation(
            &stored.route,
            &stored.repo,
            CodexSandbox::WorkspaceWrite,
            mode,
            None,
            prompt,
        )
        .unwrap();
        assert_codex_invocation(
            &invocation,
            expected_codex_args(
                &route,
                &repo,
                CodexSandbox::WorkspaceWrite,
                Some(&common_dir),
                &operation,
            ),
            prompt,
        );
    }
}

#[test]
fn detached_supervisor_runs_a_local_command_and_records_exit() {
    let root = test_root();
    let store = RunStore::new(&root);
    let paths = store.create_run(Some("local"), "pi").unwrap();
    let start = Utc::now();
    let repo = fs::canonicalize(env!("CARGO_MANIFEST_DIR")).unwrap();
    paths
        .write_brief("unused by an argument-prompt command")
        .unwrap();
    paths
        .write_meta(&RunMeta {
            route: common::resolved_route(
                "extract",
                "pi",
                r#"{"backend":"pi","effort":"low","model":"local-test","profile":"extract",
                    "provider":"local","route_version":"test","stability":"stable"}"#,
            ),
            backend: "pi".to_owned(),
            mode: RunMode::Run,
            program: "/bin/echo".to_owned(),
            argv: vec!["local-supervisor-ok".to_owned()],
            cwd: repo.clone(),
            repo,
            brief_path: paths.brief.clone(),
            brief_source: "-".to_owned(),
            label: "local".to_owned(),
            session_id: Some("local-test-session".to_owned()),
            child_pid: None,
            start_timestamp: start,
            first_output_deadline: deadline_from(start, DEFAULT_FIRST_OUTPUT_TIMEOUT),
            first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            report_path: None,
            arc: None,
            lifecycle: None,
        })
        .unwrap();

    let supervisor = Path::new(env!("CARGO_BIN_EXE_agent-delegate"));
    let child_pid = spawn_detached_with_supervisor(supervisor, &paths).unwrap();
    assert!(child_pid > 0);

    for _ in 0..100 {
        if let Some(exit) = paths.read_exit().unwrap() {
            assert_eq!(exit.status, 0);
            assert_eq!(exit.reason, None);
            let log = fs::read_to_string(&paths.log).unwrap();
            assert!(log.contains("local-supervisor-ok"));
            let meta = paths.read_meta().unwrap();
            assert_eq!(meta.child_pid, Some(child_pid));
            fs::remove_dir_all(root).unwrap();
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }

    panic!("local supervisor did not write exit");
}

/// A store fixture whose runs are written directly, so the listing and the
/// wait deadlines can be exercised through the binary without a backend.
struct StoreFixture {
    root: PathBuf,
    store: RunStore,
}

impl StoreFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/store-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let store = RunStore::new(root.join("agent-delegate"));
        Self { root, store }
    }

    fn record(&self, label: &str, started: chrono::DateTime<Utc>) -> RunPaths {
        let paths = self.store.create_run(Some(label), "pi").unwrap();
        paths.write_brief("fixture brief").unwrap();
        paths
            .write_meta(&RunMeta {
                route: common::resolved_route(
                    "extract",
                    "pi",
                    r#"{"backend":"pi","effort":"low","model":"listing-model","profile":"extract",
                        "provider":"local","route_version":"test","stability":"stable"}"#,
                ),
                backend: "pi".to_owned(),
                mode: RunMode::Run,
                program: "/bin/true".to_owned(),
                argv: Vec::new(),
                cwd: self.root.clone(),
                repo: self.root.clone(),
                brief_path: paths.brief.clone(),
                brief_source: "-".to_owned(),
                label: label.to_owned(),
                session_id: Some(format!("{label}-session")),
                child_pid: None,
                start_timestamp: started,
                first_output_deadline: deadline_from(started, DEFAULT_FIRST_OUTPUT_TIMEOUT),
                first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
                first_artifact: Some(FirstArtifact {
                    kind: FirstArtifactKind::LogBytes,
                    appeared_at: started,
                }),
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                report_path: None,
                arc: None,
                lifecycle: None,
            })
            .unwrap();
        paths
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command.env("XDG_STATE_HOME", &self.root);
        command
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn stdout_of(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn listing_retains_finished_runs_for_the_window_and_counts_what_it_hides() {
    let fixture = StoreFixture::new();
    let now = Utc::now();

    let recent = fixture.record("recent", now - chrono::Duration::minutes(30));
    let recent_end = now - chrono::Duration::minutes(5);
    recent
        .write_exit(&ExitRecord {
            status: 0,
            end_timestamp: recent_end,
            reason: None,
        })
        .unwrap();

    let old = fixture.record("old", now - chrono::Duration::days(4));
    old.write_exit(&ExitRecord {
        status: 3,
        end_timestamp: now - chrono::Duration::days(3),
        reason: None,
    })
    .unwrap();

    let listing = stdout_of(fixture.command().arg("list"));
    assert!(
        listing.contains(&recent.handle),
        "a run that finished inside the window is listed: {listing}"
    );
    assert!(
        listing.contains("exited with status 0"),
        "a finished run carries its exit status: {listing}"
    );
    assert!(
        listing.contains(&format!("ended={}", recent_end.to_rfc3339())),
        "a finished run carries its end time: {listing}"
    );
    assert!(
        !listing.contains(&old.handle),
        "a run that finished before the window is hidden: {listing}"
    );
    assert!(
        listing.contains("1 finished runs") && listing.contains("--all"),
        "the hidden count and the flag that shows them are reported: {listing}"
    );

    let widened = stdout_of(fixture.command().args(["list", "--since", "7d"]));
    assert!(
        widened.contains(&old.handle),
        "a widened window reaches an older run: {widened}"
    );
    assert!(
        !widened.contains("--all"),
        "nothing is hidden inside a widened window: {widened}"
    );

    let everything = stdout_of(fixture.command().args(["list", "--all"]));
    assert!(everything.contains(&old.handle) && everything.contains(&recent.handle));
}

#[test]
fn json_listing_carries_the_state_and_exit_of_each_run() {
    let fixture = StoreFixture::new();
    let now = Utc::now();
    let finished = fixture.record("finished", now - chrono::Duration::minutes(20));
    let end = now - chrono::Duration::minutes(2);
    finished
        .write_exit(&ExitRecord {
            status: 2,
            end_timestamp: end,
            reason: Some("usage limit".to_owned()),
        })
        .unwrap();
    let open = fixture.record("open", now - chrono::Duration::minutes(1));

    let listing = stdout_of(fixture.command().args(["list", "--json"]));
    let runs: Vec<serde_json::Value> = serde_json::from_str(&listing).unwrap();
    assert_eq!(runs.len(), 2, "every listed run is one object: {listing}");

    let finished_json = runs
        .iter()
        .find(|run| run["handle"] == finished.handle.as_str())
        .unwrap();
    assert_eq!(finished_json["state"], "exited");
    assert_eq!(finished_json["status"], 2);
    assert_eq!(finished_json["end_timestamp"], end.to_rfc3339());
    assert_eq!(finished_json["reason"], "usage limit");
    assert_eq!(finished_json["backend"], "pi");
    assert_eq!(finished_json["model"], "listing-model");
    assert_eq!(finished_json["mode"], "run");

    let open_json = runs
        .iter()
        .find(|run| run["handle"] == open.handle.as_str())
        .unwrap();
    assert_eq!(open_json["state"], "unknown");
    assert!(open_json.get("status").is_none());
    assert!(open_json.get("end_timestamp").is_none());
}

#[test]
fn wait_reports_an_expired_timeout_with_its_own_status() {
    let fixture = StoreFixture::new();
    // A first artifact is recorded, so the wait reaches its own deadline
    // instead of the stall path, which reports a different status.
    let paths = fixture.record("waiting", Utc::now());
    fs::write(&paths.log, "artifact\n").unwrap();

    let output = fixture
        .command()
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(124),
        "an expired timeout is distinguishable from a child status: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        paths.read_exit().unwrap().is_none(),
        "the child is not killed"
    );
}

#[test]
fn cancel_refuses_an_ordinary_coding_run_without_changing_it() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("coding", Utc::now());
    let output = fixture
        .command()
        .args(["cancel", &paths.handle])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("cancel is only supported for computer-use workers"));
    assert!(paths.read_exit().unwrap().is_none());
}

#[test]
fn computer_use_round_deadline_records_uncertain_output_and_is_idempotent() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 1, 1);
    let waited = fixture.wait(&handle, 5);
    assert_eq!(waited.status.code(), Some(137));
    assert!(String::from_utf8_lossy(&waited.stderr).contains("task-timeout"));

    let paths = fixture.paths(&handle);
    let exit = paths.read_exit().unwrap().unwrap();
    assert!(exit.reason.as_deref().unwrap().starts_with("task-timeout:"));
    let meta = paths.read_meta().unwrap();
    assert!(meta.first_artifact.is_some());
    let lifecycle = meta.lifecycle.unwrap();
    assert_eq!(lifecycle.state, WorkerLifecycleState::Failed);
    assert_eq!(lifecycle.round, agent_delegate::WorkerRoundState::Failed);
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::TaskTimeout)
    );
    assert_eq!(lifecycle.outcome, Some(WorkerOutcome::Uncertain));
    assert_eq!(lifecycle.cleanup, WorkerCleanupState::Complete);
    assert!(lifecycle.observed_output_bytes > 0);

    let exit_before = exit;
    let cancel = fixture
        .command("ignored")
        .args(["cancel", &handle])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    assert_eq!(paths.read_exit().unwrap(), Some(exit_before));
}

#[test]
fn computer_use_cancel_is_owned_and_does_not_stop_another_worker() {
    let mut fixture = ComputerUseFixture::new();
    let cancelled = fixture.launch("loop", 30, 5);
    let retained = fixture.launch("loop", 30, 5);
    thread::sleep(Duration::from_millis(150));
    let retained_before = fs::metadata(&fixture.paths(&retained).log).unwrap().len();

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &cancelled])
        .output()
        .unwrap();
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    let cancelled_meta = fixture.paths(&cancelled).read_meta().unwrap();
    assert_eq!(
        cancelled_meta.lifecycle.unwrap().state,
        WorkerLifecycleState::Aborted
    );
    assert_eq!(
        fixture
            .paths(&cancelled)
            .read_exit()
            .unwrap()
            .unwrap()
            .reason
            .unwrap()
            .split(':')
            .next(),
        Some("user-cancellation")
    );

    thread::sleep(Duration::from_millis(150));
    let retained_after = fs::metadata(&fixture.paths(&retained).log).unwrap().len();
    assert!(retained_after > retained_before);
    assert!(fixture.paths(&retained).read_exit().unwrap().is_none());

    let cancel_retained = fixture
        .command("ignored")
        .args(["cancel", &retained])
        .output()
        .unwrap();
    assert!(cancel_retained.status.success());
}

#[test]
fn computer_use_resume_starts_a_new_owned_round() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("fast", 3, 2);
    assert_eq!(fixture.wait(&parent, 5).status.code(), Some(0));
    let parent_meta = fixture.paths(&parent).read_meta().unwrap();
    assert_eq!(
        parent_meta.lifecycle.as_ref().unwrap().state,
        WorkerLifecycleState::Completed
    );

    let output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let child = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(child.clone());
    assert_eq!(fixture.wait(&child, 5).status.code(), Some(0));
    let child_meta = fixture.paths(&child).read_meta().unwrap();
    assert_eq!(child_meta.parent_handle, Some(parent));
    let child_lifecycle = child_meta.lifecycle.unwrap();
    assert_eq!(child_lifecycle.round_timeout_secs, 3);
    assert_ne!(
        child_lifecycle.ownership_token,
        parent_meta.lifecycle.unwrap().ownership_token
    );
}

#[test]
fn computer_use_first_output_timeout_and_model_failure_are_distinct() {
    let mut fixture = ComputerUseFixture::new();
    let silent = fixture.launch("silent", 5, 1);
    let silent_wait = fixture.wait(&silent, 5);
    assert_eq!(silent_wait.status.code(), Some(137));
    let silent_meta = fixture.paths(&silent).read_meta().unwrap();
    let silent_lifecycle = silent_meta.lifecycle.unwrap();
    assert_eq!(
        silent_lifecycle.termination_reason,
        Some(WorkerTerminationReason::FirstOutputTimeout)
    );
    assert_eq!(silent_lifecycle.outcome, Some(WorkerOutcome::None));

    let failed = fixture.launch("fail", 5, 2);
    let failed_wait = fixture.wait(&failed, 5);
    assert_eq!(failed_wait.status.code(), Some(7));
    let failed_meta = fixture.paths(&failed).read_meta().unwrap();
    let failed_lifecycle = failed_meta.lifecycle.unwrap();
    assert_eq!(
        failed_lifecycle.termination_reason,
        Some(WorkerTerminationReason::ModelFailure)
    );
    assert_eq!(failed_lifecycle.outcome, Some(WorkerOutcome::Partial));
}

#[test]
fn computer_use_failed_startup_is_terminal_and_typed() {
    let fixture = ComputerUseFixture::new();
    fs::remove_file(fixture.bin.join("pi")).unwrap();
    let output = fixture.launch_output("fast", 3, 2);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("failed-startup"));

    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let exit = paths.read_exit().unwrap().unwrap();
    assert!(exit
        .reason
        .as_deref()
        .unwrap()
        .starts_with("failed-startup:"));
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert_eq!(lifecycle.state, WorkerLifecycleState::Failed);
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::FailedStartup)
    );
    assert_eq!(lifecycle.cleanup, WorkerCleanupState::Complete);
}

#[test]
fn computer_use_stale_process_identity_refuses_to_kill() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 30, 5);
    let paths = fixture.paths(&handle);
    let stale_start = paths
        .read_meta()
        .unwrap()
        .lifecycle
        .unwrap()
        .child_start_time_ticks
        .unwrap()
        .saturating_add(1);
    paths
        .modify_meta(|meta| {
            meta.lifecycle.as_mut().unwrap().child_start_time_ticks = Some(stale_start);
        })
        .unwrap();
    let output = fixture
        .command("ignored")
        .args(["cancel", &handle])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("no process was killed"));
    assert!(paths.read_exit().unwrap().is_some());
    assert_eq!(
        paths.read_meta().unwrap().lifecycle.unwrap().cleanup,
        WorkerCleanupState::Uncertain
    );
}

#[test]
fn computer_use_supervisor_crash_is_reconciled_without_process_listing() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 30, 5);
    let paths = fixture.paths(&handle);
    let supervisor_pid = paths
        .read_meta()
        .unwrap()
        .lifecycle
        .unwrap()
        .supervisor_pid
        .unwrap();
    assert!(Command::new("kill")
        .args(["-KILL", &supervisor_pid.to_string()])
        .status()
        .unwrap()
        .success());

    let mut status_output = None;
    for _ in 0..100 {
        let output = fixture
            .command("ignored")
            .args(["status", &handle])
            .output()
            .unwrap();
        if output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("supervisor-crash")
        {
            status_output = Some(output);
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(status_output.is_some());
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::SupervisorCrash)
    );
    assert_eq!(lifecycle.cleanup, WorkerCleanupState::Complete);
}
