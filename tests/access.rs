//! A delegated run's access is never fenced: no tool allowlist and no Claude
//! plan mode. Read-only is an instruction the run carries, and a run record
//! written with either fence still loads and follows up without it.

#[path = "common/codex.rs"]
mod codex_fixture;
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use agent_delegate::events;
use agent_delegate::{RunStore, READ_ONLY_INSTRUCTION};
use serde_json::{json, Value};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A fake routing CLI that resolves any profile onto the requested backend,
/// and silent fake backends that exit without output.
struct AccessFixture {
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
}

impl AccessFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/access-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        for dir in [&bin, &state, &task] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(
            &bin.join("agent-routing"),
            r#"#!/bin/sh
set -eu
profile=
backend=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    resolve) profile=$2; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"backend":"%s","effort":"low","model":"fixture-model","profile":"%s","provider":"fixture-provider","route_version":"fixture","stability":"stable"}\n' "$backend" "$profile"
"#,
        );
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        for name in ["pi", "codex", "claude"] {
            executable::write_executable(
                &bin.join(name),
                if name == "codex" {
                    codex_fixture::COMPLETE
                } else {
                    "#!/bin/sh\nhead -n 1 > /dev/null\nexit 0\n"
                },
            );
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "Do the access fixture task.\n").unwrap();
        Self {
            bin,
            state,
            task,
            brief,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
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
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn run(&self, profile: &str, backend: &str) -> String {
        self.run_with(profile, backend, &[])
    }

    fn run_with(&self, profile: &str, backend: &str, extra: &[&str]) -> String {
        let output = self
            .command()
            .args(["run", "--profile", profile, "--backend", backend])
            .args(extra)
            .args(["--first-output-timeout", "0", "--repo"])
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap();
        handle(&output)
    }

    /// Wait for the run's terminal event, after which nothing rewrites its
    /// record.
    fn finish(&self, handle: &str) {
        let paths = RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !events::read(&paths)
            .unwrap()
            .iter()
            .any(|event| events::is_terminal(&event.kind))
        {
            assert!(Instant::now() < deadline, "run {handle} did not finish");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn meta_path(&self, handle: &str) -> PathBuf {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
            .meta
    }

    fn meta(&self, handle: &str) -> Value {
        serde_json::from_str(&fs::read_to_string(self.meta_path(handle)).unwrap()).unwrap()
    }

    /// Rewrite a finished run's record into the shape an earlier release
    /// stored: `argv` as given, and an exact tool allowlist beside it.
    fn record_as_old_shape(&self, handle: &str, argv: &[&str], tools: &[&str]) {
        self.finish(handle);
        let mut meta = self.meta(handle);
        meta["argv"] = json!(argv);
        meta["tools"] = json!(tools);
        meta["session_id"] = json!("00000000-0000-4000-8000-000000000001");
        fs::write(self.meta_path(handle), meta.to_string()).unwrap();
    }

    fn succeed(&self, args: &[&str]) -> Output {
        let output = self.command().args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn handles(&self) -> usize {
        fs::read_dir(self.state.join("agent-delegate"))
            .map(|entries| entries.count())
            .unwrap_or(0)
    }
}

fn handle(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| {
            panic!(
                "no handle in {stdout}: {}",
                String::from_utf8_lossy(&output.stderr)
            )
        })
        .to_owned()
}

fn argv(meta: &Value) -> Vec<String> {
    meta["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap().to_owned())
        .collect()
}

fn assert_no_allowlist(meta: &Value) {
    let argv = argv(meta);
    assert!(
        !argv.iter().any(|arg| arg.starts_with("--tools")),
        "{argv:?}"
    );
    assert!(meta.get("tools").is_none(), "{meta}");
}

fn assert_unfenced_claude(meta: &Value, read_only: bool) {
    let argv = argv(meta);
    assert!(
        argv.windows(2)
            .any(|pair| pair == ["--permission-mode", "bypassPermissions"]),
        "{argv:?}"
    );
    assert!(!argv.iter().any(|arg| arg == "plan"), "{argv:?}");
    assert_eq!(
        argv.iter().any(|arg| arg.contains(READ_ONLY_INSTRUCTION)),
        read_only,
        "{argv:?}"
    );
    assert_no_allowlist(meta);
}

fn assert_unfenced_pi(meta: &Value, read_only: bool) {
    let argv = argv(meta);
    assert!(
        argv.windows(2)
            .any(|pair| pair == ["--exclude-tools", "subagent"]),
        "{argv:?}"
    );
    assert_eq!(
        argv.windows(2)
            .any(|pair| pair == ["--append-system-prompt", READ_ONLY_INSTRUCTION]),
        read_only,
        "{argv:?}"
    );
    assert_no_allowlist(meta);
}

#[test]
fn claude_foreground_budget_survives_launch_and_status() {
    let fixture = AccessFixture::new();
    executable::write_executable(
        &fixture.bin.join("claude"),
        r#"#!/bin/sh
set -eu
# A foreground gate lasting 15 minutes must fit without an explicit override.
requested_ms=900000
test "$BASH_DEFAULT_TIMEOUT_MS" -ge "$requested_ms"
test "$BASH_MAX_TIMEOUT_MS" -ge "$BASH_DEFAULT_TIMEOUT_MS"
printf '{"type":"system","subtype":"init","session_id":"11111111-1111-4111-8111-111111111111"}\n'
sleep "${DELEGATE_FOREGROUND_PROBE_SECONDS:-0.02}"
printf '{"type":"result","result":"foreground gate finished","is_error":false}\n'
"#,
    );
    let handle = fixture.run("implement", "claude");
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    let wait = fixture
        .command()
        .args(["wait", &handle, "--timeout", "1800", "--json"])
        .output()
        .unwrap();
    assert!(wait.status.success(), "{wait:?}");
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["claude_bash_timeouts"]["default_ms"], 1800000);
    assert_eq!(meta["claude_bash_timeouts"]["max_ms"], 7200000);
    assert_eq!(meta["stall_after_secs"], 7200);
    let argv = argv(&meta);
    let settings = argv
        .windows(2)
        .find(|pair| pair[0] == "--settings")
        .unwrap();
    let settings: Value = serde_json::from_str(&settings[1]).unwrap();
    assert_eq!(settings["env"]["BASH_DEFAULT_TIMEOUT_MS"], "1800000");
    assert_eq!(settings["env"]["BASH_MAX_TIMEOUT_MS"], "7200000");
    let status = fixture
        .command()
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    assert!(status.status.success(), "{status:?}");
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(
        status["signals"]["claude_bash_timeouts"],
        meta["claude_bash_timeouts"]
    );
    let human = fixture
        .command()
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&human.stdout)
        .contains("Claude Bash timeouts: default=1800000 ms maximum=7200000 ms"));
}

#[test]
fn failed_claude_fork_never_adopts_the_echoed_parent_identity() {
    let fixture = AccessFixture::new();
    let parent = "11111111-1111-4111-8111-111111111111";
    executable::write_executable(&fixture.bin.join("claude"),
        "#!/bin/sh\nhead -n 1 >/dev/null\nprintf '%s\\n' '{\"type\":\"result\",\"is_error\":true,\"session_id\":\"11111111-1111-4111-8111-111111111111\",\"errors\":[\"fork failed\"]}'\nexit 1\n");
    let output = fixture
        .command()
        .args([
            "fork",
            parent,
            "--backend",
            "claude",
            "--profile",
            "explore",
            "--repo",
        ])
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    let run = handle(&output);
    let waited = fixture
        .command()
        .args(["wait", &run, "--timeout", "15", "--json"])
        .output()
        .unwrap();
    assert_eq!(waited.status.code(), Some(1), "{waited:?}");
    let status = fixture
        .command()
        .args(["status", &run, "--json"])
        .output()
        .unwrap();
    assert!(status.status.success(), "{status:?}");
    assert!(fixture.meta(&run)["session_id"].is_null());
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert!(status["state"]["executor_id"].is_null());
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&run)
        .unwrap();
    assert!(!events::read(&paths)
        .unwrap()
        .iter()
        .any(|event| event.kind == "executor-identified"));
}

#[test]
fn tools_is_a_usage_error_on_every_launching_command() {
    let fixture = AccessFixture::new();
    let brief = fixture.brief.to_str().unwrap();
    let task = fixture.task.to_str().unwrap();
    let run = [
        "run",
        "--profile",
        "explore",
        "--backend",
        "pi",
        "--repo",
        task,
        "--brief",
        brief,
    ];
    let resume = ["resume", "missing-handle", "--brief", brief];
    let fork = ["fork", "missing-handle", "--brief", brief];
    let rerun = ["rerun", "missing-handle"];
    for args in [&run[..], &resume, &fork, &rerun] {
        let output = fixture
            .command()
            .args(args)
            .args(["--tools", "read"])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {stderr}");
        assert!(
            stderr.contains("unexpected argument '--tools'"),
            "{args:?}: {stderr}"
        );
    }
    assert_eq!(fixture.handles(), 0);
}

#[test]
fn an_old_record_with_a_tools_list_loads_and_follows_up_without_one() {
    let fixture = AccessFixture::new();
    for (backend, old_argv) in [
        (
            "claude",
            &[
                "-p",
                "--permission-mode",
                "bypassPermissions",
                "--tools=Read,Bash",
                "--",
                "brief",
            ][..],
        ),
        (
            "pi",
            &[
                "-p",
                "--exclude-tools",
                "subagent",
                "--tools",
                "read,bash",
                "--",
                "brief",
            ][..],
        ),
    ] {
        let original = fixture.run("implement", backend);
        fixture.record_as_old_shape(&original, old_argv, &["read", "bash"]);

        fixture.succeed(&["status", &original]);
        fixture.succeed(&["status", &original, "--json"]);

        let resumed = handle(&fixture.succeed(&[
            "resume",
            &original,
            "--brief",
            fixture.brief.to_str().unwrap(),
        ]));
        assert_no_allowlist(&fixture.meta(&resumed));

        let rerouted = handle(&fixture.succeed(&["rerun", &original]));
        assert_no_allowlist(&fixture.meta(&rerouted));
    }
}

#[test]
fn claude_runs_are_unfenced_and_read_only_ones_carry_the_instruction() {
    let fixture = AccessFixture::new();
    assert_unfenced_claude(&fixture.meta(&fixture.run("review", "claude")), true);
    assert_unfenced_claude(&fixture.meta(&fixture.run("implement", "claude")), false);
    let pinned = fixture.run_with("implement", "claude", &["--sandbox", "read-only"]);
    assert_unfenced_claude(&fixture.meta(&pinned), true);
}

#[test]
fn an_old_plan_record_follows_up_unfenced_and_still_read_only() {
    let fixture = AccessFixture::new();
    let original = fixture.run("review", "claude");
    fixture.record_as_old_shape(
        &original,
        &[
            "-p",
            "--permission-mode",
            "plan",
            "--tools=Read,Grep",
            "--",
            "brief",
        ],
        &["read", "grep"],
    );

    fixture.succeed(&["status", &original]);
    fixture.succeed(&["status", &original, "--json"]);

    let brief = fixture.brief.to_str().unwrap();
    for command in ["resume", "fork"] {
        let follow_up = handle(&fixture.succeed(&[command, &original, "--brief", brief]));
        assert_unfenced_claude(&fixture.meta(&follow_up), true);
    }
    let rerouted = handle(&fixture.succeed(&["rerun", &original]));
    assert_unfenced_claude(&fixture.meta(&rerouted), true);
}

#[test]
fn pi_runs_keep_their_tools_and_read_only_ones_carry_the_instruction() {
    let fixture = AccessFixture::new();
    assert_unfenced_pi(&fixture.meta(&fixture.run("review", "pi")), true);
    assert_unfenced_pi(&fixture.meta(&fixture.run("implement", "pi")), false);
    let pinned = fixture.run_with("implement", "pi", &["--sandbox", "read-only"]);
    assert_unfenced_pi(&fixture.meta(&pinned), true);
}

#[test]
fn an_old_read_only_pi_record_follows_up_with_the_instruction() {
    let fixture = AccessFixture::new();
    let original = fixture.run("review", "pi");
    fixture.record_as_old_shape(
        &original,
        &[
            "-p",
            "--exclude-tools",
            "subagent",
            "--tools",
            "read,grep,find,ls",
            "--",
            "brief",
        ],
        &[],
    );

    fixture.succeed(&["status", &original]);
    fixture.succeed(&["status", &original, "--json"]);

    let brief = fixture.brief.to_str().unwrap();
    for command in ["resume", "fork"] {
        let follow_up = handle(&fixture.succeed(&[command, &original, "--brief", brief]));
        assert_unfenced_pi(&fixture.meta(&follow_up), true);
    }
    let rerouted = handle(&fixture.succeed(&["rerun", &original]));
    assert_unfenced_pi(&fixture.meta(&rerouted), true);
}

#[test]
fn a_reroute_to_codex_inherits_no_fence_from_a_read_only_run() {
    let fixture = AccessFixture::new();
    for backend in ["claude", "pi"] {
        let original = fixture.run("review", backend);
        fixture.finish(&original);
        let rerouted = handle(&fixture.succeed(&["rerun", &original, "--backend", "codex"]));
        let argv = argv(&fixture.meta(&rerouted));
        assert!(
            agent_delegate::codex_sandbox(&argv)
                == Some(agent_delegate::CodexSandbox::DangerFullAccess),
            "{backend}: {argv:?}"
        );
    }
}

#[test]
fn codex_images_reach_fresh_resume_and_fork_in_non_git_workspaces() {
    let fixture = AccessFixture::new();
    let image = fixture.task.join("reference image.png");
    let second = fixture.task.join("second.png");
    fs::write(&image, "fixture image").unwrap();
    fs::write(&second, "second fixture image").unwrap();
    let image = fs::canonicalize(image).unwrap();
    let second = fs::canonicalize(second).unwrap();
    let original = fixture.run_with(
        "implement",
        "codex",
        &[
            "--sandbox",
            "workspace-write",
            "--attach",
            image.to_str().unwrap(),
            "--attach",
            second.to_str().unwrap(),
        ],
    );
    fixture.finish(&original);
    let mut meta = fixture.meta(&original);
    meta["session_id"] = json!("00000000-0000-4000-8000-000000000001");
    fs::write(fixture.meta_path(&original), meta.to_string()).unwrap();
    let original_args = argv(&meta);
    assert!(original_args
        .iter()
        .any(|arg| arg == "--skip-git-repo-check"));
    assert!(meta["prompt_on_stdin"].as_bool().unwrap());
    assert_eq!(
        agent_delegate::codex_images(&original_args),
        [image.clone(), second]
    );
    assert!(!fixture.task.join(".git").exists());
    for mode in ["resume", "fork"] {
        let output = fixture.succeed(&[
            mode,
            &original,
            "--brief",
            fixture.brief.to_str().unwrap(),
            "--attach",
            image.to_str().unwrap(),
        ]);
        let child = handle(&output);
        let args = argv(&fixture.meta(&child));
        assert_eq!(
            agent_delegate::codex_images(&args).as_slice(),
            std::slice::from_ref(&image)
        );
        assert!(
            args.iter().position(|arg| arg == "-i").unwrap()
                > args.iter().position(|arg| arg == mode).unwrap()
        );
        assert_eq!(args.last().unwrap(), "-");
        fixture.finish(&child);
    }
    let plain = handle(&fixture.succeed(&[
        "resume",
        &original,
        "--brief",
        fixture.brief.to_str().unwrap(),
    ]));
    assert!(agent_delegate::codex_images(&argv(&fixture.meta(&plain))).is_empty());
    fixture.finish(&plain);
}

#[test]
fn image_validation_refuses_invalid_and_unsupported_attachments_before_launch() {
    let fixture = AccessFixture::new();
    let image = fixture.task.join("image.png");
    fs::write(&image, "fixture image").unwrap();
    for (backend, path, extra) in [
        ("codex", fixture.task.join("absent.png"), vec![]),
        ("codex", fixture.task.clone(), vec![]),
        ("claude", image.clone(), vec![]),
        ("pi", image.clone(), vec![]),
        ("codex", image.clone(), vec!["--steerable"]),
    ] {
        let before = fixture.handles();
        let output = fixture
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                backend,
                "--repo",
            ])
            .arg(&fixture.task)
            .arg("--brief")
            .arg(&fixture.brief)
            .arg("--attach")
            .arg(path)
            .args(extra)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        assert_eq!(fixture.handles(), before);
    }
}
