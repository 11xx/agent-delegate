mod common;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use common::executable;

use agent_delegate::activity::DEFAULT_STALL_AFTER;
use agent_delegate::{deadline_from, RunMeta, RunMode, RunStore};
use chrono::Utc;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const NOTE: &str = "note:    Codex keeps git metadata read-only; the executor cannot stage or commit, so commit its changes yourself.";

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    brief: PathBuf,
    plain: PathBuf,
    checkout: PathBuf,
    worktree: PathBuf,
    bare: PathBuf,
    codex_log: PathBuf,
    pi_log: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/codex-boundaries-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let brief = root.join("brief.md");
        let plain = root.join("plain");
        let checkout = root.join("checkout");
        let worktree = root.join("worktree");
        let bare = root.join("bare.git");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&plain).unwrap();
        fs::write(&brief, "A bounded fixture run.\n").unwrap();

        run_git(None, &["init", "--quiet", checkout.to_str().unwrap()]);
        run_git(
            Some(&checkout),
            &[
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--allow-empty",
                "--quiet",
                "-m",
                "init",
            ],
        );
        run_git(
            Some(&checkout),
            &[
                "worktree",
                "add",
                "--quiet",
                "--detach",
                worktree.to_str().unwrap(),
                "HEAD",
            ],
        );
        run_git(None, &["init", "--bare", "--quiet", bare.to_str().unwrap()]);
        fs::create_dir_all(checkout.join("sub")).unwrap();

        let codex_route = r#"{"backend":"codex","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"}"#;
        let pi_route = r#"{"backend":"pi","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"}"#;
        executable::write_executable(&bin.join("agent-routing"), format!(
                "#!/bin/sh\nbackend=codex\nwhile [ \"$#\" -gt 0 ]; do\n  if [ \"$1\" = \"--backend\" ]; then backend=$2; fi\n  shift\ndone\ncase \"$backend\" in\n  pi) printf '%s\\n' '{pi_route}' ;;\n  *) printf '%s\\n' '{codex_route}' ;;\nesac\n"
            ));
        executable::write_executable(&bin.join("codex"), "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$FAKE_CODEX_LOG\"\nprintf 'session id: 00000000-0000-4000-8000-000000000002\\n'\n");
        executable::write_executable(&bin.join("pi"), "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$FAKE_PI_LOG\"\nprintf 'fixture run complete\\n'\n");
        // First artifact detection consults agent-status; an empty registry
        // makes stored runs hermetic rather than dependent on the host registry,
        // and a registry that answered is what lets absence be established.
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );

        let codex_log = state.join("codex.log");
        let pi_log = state.join("pi.log");

        Self {
            root,
            bin,
            state,
            brief,
            plain,
            checkout,
            worktree,
            bare,
            codex_log,
            pi_log,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        // The fixture root is inside the work tree that hosts this test; the
        // ceiling makes `plain` invisible to Git's repository search.
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("HOME", &self.root)
            .env("GIT_CEILING_DIRECTORIES", &self.root)
            .env("FAKE_CODEX_LOG", &self.codex_log)
            .env("FAKE_PI_LOG", &self.pi_log);
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "CLAUDE_CODE_MESSAGING_TOKEN",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn common_dir(&self) -> PathBuf {
        fs::canonicalize(self.checkout.join(".git")).unwrap()
    }

    fn run_codex(&self, repo: &Path, sandbox: &str) -> Output {
        self.command()
            .args([
                "run",
                "--no-steerable",
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--repo",
            ])
            .arg(repo)
            .args(["--sandbox", sandbox, "--brief"])
            .arg(&self.brief)
            .output()
            .unwrap()
    }

    fn run_pi(&self, repo: &Path) -> Output {
        self.command()
            .args([
                "run",
                "--no-steerable",
                "--profile",
                "implement",
                "--backend",
                "pi",
                "--repo",
            ])
            .arg(repo)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap()
    }

    fn follow_handle(&self, mode: &str, handle: &str) -> Output {
        self.command()
            .args([mode, handle, "--no-steerable", "--brief"])
            .arg(&self.brief)
            .output()
            .unwrap()
    }

    fn follow_raw(&self, mode: &str, session: &str, repo: &Path, sandbox: &str) -> Output {
        self.command()
            .args([
                mode,
                session,
                "--no-steerable",
                "--backend",
                "codex",
                "--profile",
                "implement",
                "--repo",
            ])
            .arg(repo)
            .args(["--sandbox", sandbox, "--brief"])
            .arg(&self.brief)
            .output()
            .unwrap()
    }

    fn finish(&self, handle: &str) {
        let output = self
            .command()
            .args(["wait", handle, "--timeout", "10"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "wait failed for {handle}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn stored_codex_run(
        &self,
        label: &str,
        repo: &Path,
        session: &str,
    ) -> agent_delegate::RunPaths {
        let paths = self.store().create_run(Some(label), "codex").unwrap();
        paths.write_brief("A stored fixture brief.\n").unwrap();
        let started = Utc::now() - chrono::Duration::seconds(120);
        let argv = vec![
            "exec".to_owned(),
            "-s".to_owned(),
            "workspace-write".to_owned(),
            "-C".to_owned(),
            repo.to_string_lossy().into_owned(),
            "-m".to_owned(),
            "fixture-model".to_owned(),
            "-c".to_owned(),
            "model_reasoning_effort=\"low\"".to_owned(),
            "-".to_owned(),
        ];
        paths
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
                route: common::resolved_route(
                    "implement",
                    "codex",
                    r#"{"backend":"codex","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"}"#,
                ),
                backend: "codex".to_owned(),
                mode: RunMode::Run,
                program: "codex".to_owned(),
                argv,
                cwd: repo.to_path_buf(),
                repo: repo.to_path_buf(),
                brief_path: paths.brief.clone(),
                brief_source: "-".to_owned(),
                label: label.to_owned(),
                caller: None,
                caller_candidates: Vec::new(),
                consumer: None,
                t3_thread: None,
                session_id: Some(session.to_owned()),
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
                first_output_deadline: deadline_from(started, 90),
                first_output_timeout_secs: 90,
                stall_after_secs: DEFAULT_STALL_AFTER,
                first_artifact: None,
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: true,
                arc: None,
                lifecycle: None,
                hosted: None,
            })
            .unwrap();
        paths
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn run_git(cwd: Option<&Path>, args: &[&str]) {
    let mut command = Command::new("git");
    if let Some(cwd) = cwd {
        command.arg("-C").arg(cwd);
    }
    let output = command.args(args).output().unwrap();
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn handle_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .expect("dispatch printed a handle")
        .to_owned()
}

fn assert_workspace_round(fixture: &Fixture, output: &Output, repo: &Path) -> String {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = handle_of(output);
    let meta = fixture.store().paths(&handle).unwrap().read_meta().unwrap();
    assert_eq!(meta.repo, fs::canonicalize(repo).unwrap());
    assert!(meta.argv.iter().any(|arg| arg == "--skip-git-repo-check"));
    assert!(meta
        .argv
        .windows(2)
        .any(|pair| pair == ["-s", "workspace-write"]));
    fixture.finish(&handle);
    handle
}

#[test]
fn workspace_write_accepts_directories_outside_a_git_work_tree() {
    let fixture = Fixture::new();
    for repo in [&fixture.plain, &fixture.bare] {
        let output = fixture.run_codex(repo, "workspace-write");
        let handle = assert_workspace_round(&fixture, &output, repo);
        assert!(!fixture
            .store()
            .paths(&handle)
            .unwrap()
            .read_meta()
            .unwrap()
            .argv
            .iter()
            .any(|arg| arg == "--add-dir"));
    }
}

#[test]
fn workspace_write_accepts_a_checkout_a_linked_worktree_and_a_subdirectory() {
    let fixture = Fixture::new();
    for repo in [&fixture.checkout, &fixture.checkout.join("sub")] {
        let output = fixture.run_codex(repo, "workspace-write");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = handle_of(&output);
        let meta = fixture.store().paths(&handle).unwrap().read_meta().unwrap();
        assert!(meta
            .argv
            .windows(2)
            .any(|pair| pair == ["-s", "workspace-write"]));
        assert!(
            !meta.argv.iter().any(|argument| argument == "--add-dir"),
            "a Git directory inside the workspace needs no additional root"
        );
        fixture.finish(&handle);
    }

    let output = fixture.run_codex(&fixture.worktree, "workspace-write");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = handle_of(&output);
    let meta = fixture.store().paths(&handle).unwrap().read_meta().unwrap();
    let common = fixture.common_dir();
    assert_eq!(
        meta.argv
            .windows(2)
            .filter(|pair| pair[0] == "--add-dir")
            .count(),
        1,
        "a linked worktree gets exactly one additional root"
    );
    assert!(meta
        .argv
        .windows(2)
        .any(|pair| pair == ["--add-dir", common.to_str().unwrap()]));
    fixture.finish(&handle);
}

#[test]
fn read_only_accepts_a_directory_outside_git_and_skips_the_repo_check() {
    let fixture = Fixture::new();
    let output = fixture.run_codex(&fixture.plain, "read-only");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = handle_of(&output);
    let meta = fixture.store().paths(&handle).unwrap().read_meta().unwrap();
    assert!(
        meta.argv
            .iter()
            .any(|argument| argument == "--skip-git-repo-check"),
        "argv: {:?}",
        meta.argv
    );
    fixture.finish(&handle);
}

#[test]
fn rerun_preserves_images_in_a_stored_non_git_workspace() {
    let fixture = Fixture::new();
    let paths = fixture.stored_codex_run(
        "stored-rerun",
        &fixture.plain,
        "00000000-0000-4000-8000-000000000010",
    );
    let image = fixture.plain.join("reference.png");
    fs::write(&image, "fixture image").unwrap();
    paths
        .modify_meta(|meta| {
            let end = meta.argv.len() - 1;
            meta.argv.splice(
                end..end,
                ["-i".to_owned(), image.to_str().unwrap().to_owned()],
            );
        })
        .unwrap();
    let output = fixture
        .command()
        .args(["rerun", "--no-steerable", &paths.handle])
        .output()
        .unwrap();
    let handle = assert_workspace_round(&fixture, &output, &fixture.plain);
    assert_eq!(
        agent_delegate::codex_images(
            &fixture
                .store()
                .paths(&handle)
                .unwrap()
                .read_meta()
                .unwrap()
                .argv
        ),
        [fs::canonicalize(image).unwrap()]
    );
    assert_eq!(
        paths.read_meta().unwrap().rerouted_to.as_deref(),
        Some(handle.as_str())
    );
}

#[test]
fn stored_handle_resume_and_fork_accept_non_git_workspaces() {
    let fixture = Fixture::new();
    let paths = fixture.stored_codex_run(
        "stored-follow-up",
        &fixture.plain,
        "00000000-0000-4000-8000-000000000011",
    );
    let parent = paths.read_meta().unwrap();
    for mode in ["resume", "fork"] {
        let output = fixture.follow_handle(mode, &paths.handle);
        assert_workspace_round(&fixture, &output, &fixture.plain);
        assert_eq!(paths.read_meta().unwrap(), parent);
        assert!(paths.read_exit().unwrap().is_none());
    }
}

#[test]
fn raw_session_resume_and_fork_accept_non_git_workspaces() {
    let fixture = Fixture::new();
    let session = "00000000-0000-4000-8000-000000000012";
    for mode in ["resume", "fork"] {
        let output = fixture.follow_raw(mode, session, &fixture.plain, "workspace-write");
        assert_workspace_round(&fixture, &output, &fixture.plain);
    }
}

#[test]
fn dispatch_note_names_the_commit_boundary_for_codex_workspace_write() {
    let fixture = Fixture::new();

    let workspace = fixture.run_codex(&fixture.checkout, "workspace-write");
    assert!(
        workspace.status.success(),
        "{}",
        String::from_utf8_lossy(&workspace.stderr)
    );
    let stdout = String::from_utf8_lossy(&workspace.stdout);
    assert!(stdout.lines().any(|line| line == NOTE), "stdout: {stdout}");
    fixture.finish(&handle_of(&workspace));

    let read_only = fixture.run_codex(&fixture.plain, "read-only");
    assert!(
        read_only.status.success(),
        "{}",
        String::from_utf8_lossy(&read_only.stderr)
    );
    let stdout = String::from_utf8_lossy(&read_only.stdout);
    assert!(
        !stdout.lines().any(|line| line.starts_with("note:")),
        "stdout: {stdout}"
    );
    fixture.finish(&handle_of(&read_only));

    let pi = fixture.run_pi(&fixture.plain);
    assert!(
        pi.status.success(),
        "{}",
        String::from_utf8_lossy(&pi.stderr)
    );
    let stdout = String::from_utf8_lossy(&pi.stdout);
    assert!(
        !stdout.lines().any(|line| line.starts_with("note:")),
        "stdout: {stdout}"
    );
    fixture.finish(&handle_of(&pi));
}
