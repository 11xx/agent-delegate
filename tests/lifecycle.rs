mod common;

use agent_delegate::{
    build_codex_invocation, deadline_from, spawn_detached_with_supervisor, CodexMode, CodexSandbox,
    Route, RunMeta, RunMode, RunStore, StdinSource, DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

static TEST_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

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
