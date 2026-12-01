mod common;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use common::executable;

use agent_delegate::{
    build_codex_invocation, cancel_computer_use_run, classify_watcher_identity,
    close_computer_use_playground, deadline_from, spawn_detached_with_supervisor, CodexMode,
    CodexSandbox, CompletionWatchState, ComputerUseContext, ComputerUseLifecycle, ComputerUseScope,
    ExitRecord, FirstArtifact, FirstArtifactKind, PlaygroundResource, PlaygroundRetention,
    PlaygroundState, Route, RunMeta, RunMode, RunPaths, RunStore, StdinSource,
    VerifiedCompletedEffect, WatcherLiveness, WorkerCleanupState, WorkerLifecycleState,
    WorkerOutcome, WorkerTerminationReason, DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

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
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&task).unwrap();
        // Host user-manager latency must not consume a fixture round's deadlines.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"computer-use-fake\",\"profile\":\"computer-use\",\"provider\":\"local\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(&bin.join("pi"), "#!/bin/sh\nprintf 'CU_SESSION=%s ARGV=%s\\n' \"${CU_SESSION-<unset>}\" \"$*\" >> \"${P06_WORKER_LOG:?}\"\ncat >> \"${P06_WORKER_LOG:?}\"\ncase \"${FAKE_WORKER_MODE:-loop}\" in\n  fast) printf 'completed fake round\\n'; exit 0 ;;\n  why) cu click --why 'clicking Save' >/dev/null; printf 'clicked with a reason\\n'; exit 0 ;;\n  gate) while [ ! -e \"${FAKE_WORKER_GATE:?}\" ]; do printf 'waiting at the gate\\n'; sleep 0.05; done; printf 'completed after the gate\\n'; exit 0 ;;\n  fail) printf 'partial fake round\\n'; exit 7 ;;\n  silent) sleep 30 ;;\n  *) counter=0; while :; do counter=$((counter + 1)); printf 'active fake output %s\\n' \"$counter\"; sleep 0.05; done ;;\nesac\n");
        executable::write_executable(
            &bin.join("cu"),
            r#"#!/bin/sh
set -eu
state=${P06_CU_STATE:?}
log=${P06_CU_LOG:?}
mkdir -p "$(dirname "$state")"
touch "$state" "$log"
printf '%s\n' "$*" >> "$log"
lock="$state.lock"
waited=0
while ! mkdir "$lock" 2>/dev/null; do
  if [ ! -d "$(dirname "$lock")" ]; then
    printf '%s\n' 'fake cu: state directory is gone' >&2
    exit 70
  fi
  waited=$((waited + 1))
  if [ "$waited" -gt 2000 ]; then
    printf '%s\n' 'fake cu: gave up waiting for the state lock' >&2
    exit 71
  fi
  sleep 0.005
done
trap 'rmdir "$lock" 2>/dev/null || true' EXIT
mode=${FAKE_CU_MODE:-normal}
prune() {
  [ "${FAKE_CU_KEEP_DEAD:-0}" = 1 ] && return
  [ -s "$state" ] || return 0
  temporary="$state.prune.$$"
  : > "$temporary"
  while IFS='|' read -r id pid detail; do
    [ -n "$id" ] || continue
    stat=$(cat "/proc/$pid/stat" 2>/dev/null) || continue
    case "${stat##*) }" in
      Z\ *|X\ *) ;;
      *) printf '%s|%s|%s\n' "$id" "$pid" "$detail" >> "$temporary" ;;
    esac
  done < "$state"
  mv "$temporary" "$state"
}

if [ "$#" -ge 2 ] && [ "$1" = session ] && [ "$2" = begin ]; then
  detail=
  pid=
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --why) detail=$2; shift 2 ;;
      --pid) pid=$2; shift 2 ;;
      *) shift ;;
    esac
  done
  prune
  case "$mode" in
    unavailable|acquire-fails) printf '%s\n' 'reservation unavailable' >&2; exit 45 ;;
  esac
  if [ -s "$state" ]; then
    printf '%s\n' 'another reservation owns the desktop' >&2
    exit 44
  fi
  counter="$state.counter"
  number=0
  [ -f "$counter" ] && number=$(awk 'NR == 1 { print $1 }' "$counter")
  number=$((number + 1))
  printf '%s\n' "$number" > "$counter"
  id="fake-cu-$number"
  printf '%s|%s|%s\n' "$id" "$pid" "$detail" >> "$state"
  printf '{"id":"%s","session":true,"exclusive":true,"agent_pid":%s,"detail":"%s"}\n' "$id" "$pid" "$detail"
  exit 0
fi

if [ "$#" -ge 2 ] && [ "$1" = session ] && [ "$2" = end ]; then
  session=
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --session) session=$2; shift 2 ;;
      *) shift ;;
    esac
  done
  case "$mode" in
    release-fails) printf '%s\n' 'release unavailable' >&2; exit 45 ;;
    release-hangs) sleep 60 ;;
  esac
  temporary="$state.end.$$"
  : > "$temporary"
  found=false
  while IFS='|' read -r id pid detail; do
    [ -n "$id" ] || continue
    if [ "$id" = "$session" ]; then
      found=true
    else
      printf '%s|%s|%s\n' "$id" "$pid" "$detail" >> "$temporary"
    fi
  done < "$state"
  mv "$temporary" "$state"
  printf '{"ended":"%s","was_open":%s,"remaining":0}\n' "$session" "$found"
  exit 0
fi

if [ "$1" = click ]; then
  why=
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --why) why=$2; shift 2 ;;
      *) shift ;;
    esac
  done
  session=${CU_SESSION:?}
  temporary="$state.click.$$"
  : > "$temporary"
  while IFS='|' read -r id pid detail; do
    [ -n "$id" ] || continue
    if [ "$id" = "$session" ] && [ -n "$why" ]; then
      detail=$why
    fi
    printf '%s|%s|%s\n' "$id" "$pid" "$detail" >> "$temporary"
  done < "$state"
  mv "$temporary" "$state"
  printf '{"clicked":true}\n'
  exit 0
fi

if [ "$1" = playground ]; then
  case "${FAKE_PLAYGROUND_MODE:-announce}" in
    startup-fails) printf '%s\n' 'playground unavailable' >&2; exit 46 ;;
    invalid) printf '%s\n' '{"not":"a playground"}'; exit 0 ;;
    serve)
      rmdir "$lock"
      trap - EXIT
      exec python3 -c '
import http.server, json
class Page(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"fake playground")
    def log_message(self, *args):
        pass
server = http.server.HTTPServer(("127.0.0.1", 0), Page)
print(json.dumps({"url": "http://127.0.0.1:%d/" % server.server_port, "suite": "native", "fixture": "cu-native-playground/1", "extension_required": False, "lifecycle": "foreground-until-interrupted"}), flush=True)
server.serve_forever()
' "$state" ;;
  esac
  printf '%s\n' '{"url":"http://127.0.0.1:43123/","suite":"native","fixture":"cu-native-playground/1","extension_required":false,"lifecycle":"foreground-until-interrupted"}'
  while :; do sleep 30; done
fi

if [ "$1" = status ]; then
  prune
  printf '{"active":'
  [ -s "$state" ] && printf true || printf false
  printf ',"aborted":false,"drivers":['
  separator=
  while IFS='|' read -r id pid detail; do
    [ -n "$id" ] || continue
    printf '%s{"id":"%s","session":true,"exclusive":true,"agent_pid":%s,"detail":"%s"}' "$separator" "$id" "$pid" "$detail"
    separator=,
  done < "$state"
  printf ']}\n'
  exit 0
fi

printf '%s\n' 'unexpected fake cu command' >&2
exit 2
"#,
        );

        std::os::unix::fs::symlink(
            env!("CARGO_BIN_EXE_agent-delegate"),
            bin.join("agent-delegate"),
        )
        .unwrap();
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
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("FAKE_WORKER_MODE", mode)
            .env("P06_CU_STATE", self.state.join("reservations"))
            .env("P06_CU_LOG", self.state.join("cu.log"))
            .env("P06_WORKER_LOG", self.state.join("worker.log"))
            .env("CU_SESSION", "stale-inherited-session")
            .env("FAKE_CU_KEEP_DEAD", "1")
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn launch(&mut self, mode: &str, round_timeout: u64, first_output_timeout: u64) -> String {
        self.launch_with_cu_mode(mode, "normal", round_timeout, first_output_timeout)
    }

    fn launch_with_cu_mode(
        &mut self,
        mode: &str,
        cu_mode: &str,
        round_timeout: u64,
        first_output_timeout: u64,
    ) -> String {
        let output = self
            .command(mode)
            .env("FAKE_CU_MODE", cu_mode)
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

    fn launch_output_with_cu_mode(
        &self,
        mode: &str,
        cu_mode: &str,
        round_timeout: u64,
        first_output_timeout: u64,
    ) -> std::process::Output {
        let mut command = self.command(mode);
        command
            .env("FAKE_CU_MODE", cu_mode)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()));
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

    fn launch_output(
        &self,
        mode: &str,
        round_timeout: u64,
        first_output_timeout: u64,
    ) -> std::process::Output {
        self.launch_output_with_cu_mode(mode, "normal", round_timeout, first_output_timeout)
    }

    fn launch_playground_output(
        &self,
        mode: &str,
        playground_mode: &str,
        retain: bool,
    ) -> std::process::Output {
        let mut command = self.command(mode);
        command
            .env("FAKE_CU_MODE", "normal")
            .env("FAKE_PLAYGROUND_MODE", playground_mode)
            .arg("run")
            .args(["--profile", "computer-use", "--backend", "pi"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .arg("--round-timeout")
            .arg("5")
            .arg("--first-output-timeout")
            .arg("2")
            .arg("--playground");
        if retain {
            command.arg("--retain-playground");
        }
        command.output().unwrap()
    }

    fn launch_serving_playground(&mut self, mode: &str, retain: bool) -> String {
        let mut command = self.command(mode);
        command
            .env("FAKE_PLAYGROUND_MODE", "serve")
            .arg("run")
            .args(["--profile", "computer-use", "--backend", "pi"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .args(["--round-timeout", "30", "--first-output-timeout", "5"])
            .arg("--playground");
        if retain {
            command.arg("--retain-playground");
        }
        let output = command.output().unwrap();
        self.adopt_handle(output)
    }

    fn resume_with_playground(&mut self, parent: &str, mode: &str) -> String {
        let output = self
            .command(mode)
            .env("FAKE_PLAYGROUND_MODE", "serve")
            .args(["resume", parent, "--playground", "--brief"])
            .arg(&self.brief)
            .args(["--round-timeout", "30"])
            .output()
            .unwrap();
        self.adopt_handle(output)
    }

    fn adopt_handle(&mut self, output: std::process::Output) -> String {
        assert!(
            output.status.success(),
            "computer-use dispatch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        self.handles.push(handle.clone());
        handle
    }

    fn playground(&self, handle: &str) -> PlaygroundResource {
        self.paths(handle)
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .playground
            .unwrap()
    }

    fn await_playground(&self, handle: &str, state: PlaygroundState) -> PlaygroundResource {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let resource = self.playground(handle);
            if resource.state == state {
                return resource;
            }
            assert!(
                Instant::now() < deadline,
                "{handle} playground stayed {resource:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait(&self, handle: &str, timeout: u64) -> std::process::Output {
        self.wait_with_cu_mode(handle, "normal", timeout)
    }

    fn wait_with_cu_mode(&self, handle: &str, cu_mode: &str, timeout: u64) -> std::process::Output {
        self.command("ignored")
            .env("FAKE_CU_MODE", cu_mode)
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
            let _ = close_computer_use_playground(&paths);
        }
        reap_processes_under(&self.root);
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Kill every process still referencing `root` in its command line.
///
/// A cancel only reaches runs whose metadata is readable, so a worker that died
/// before writing it stays alive and reparents to init. Removing the tree under
/// such a process strands it on paths that can never resolve, so the tree is
/// cleared of processes before it is deleted.
fn reap_processes_under(root: &Path) {
    // Anchored with a separator so fixture `…-8` cannot match `…-80`.
    let Some(needle) = root.to_str().map(|root| format!("{root}/")) else {
        return;
    };
    let mut killed = Vec::new();
    let Ok(entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let Ok(cmdline) = fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        if !String::from_utf8_lossy(&cmdline).contains(needle.as_str()) {
            continue;
        }
        unsafe { libc::kill(pid, libc::SIGKILL) };
        killed.push(pid);
    }
    // Reparented processes are not ours to wait on; give init a moment to reap
    // them so the directory removal that follows cannot race a live child.
    if !killed.is_empty() {
        thread::sleep(Duration::from_millis(50));
    }
}

fn guardian_pids_for(run_dir: &Path) -> Vec<i32> {
    let needle = run_dir.to_string_lossy();
    fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|entry| {
            let pid = entry.file_name().to_string_lossy().parse::<i32>().ok()?;
            let cmdline = fs::read(entry.path().join("cmdline")).ok()?;
            let line = String::from_utf8_lossy(&cmdline);
            (line.contains("__wait_guardian") && line.contains(needle.as_ref())).then_some(pid)
        })
        .collect()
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
    args.push("--skip-git-repo-check".to_owned());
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

/// A fresh directory that only the calling test owns, so a test may remove it
/// without disturbing a sibling.
fn test_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "target/lifecycle-tests-{}-{}",
        std::process::id(),
        TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    root
}

/// The test name of the isolated builder probe, spawned by
/// `linked_worktree_codex_write_invocations_have_one_canonical_git_root`.
const NON_REPOSITORY_PROBE: &str = "non_repository_directory_gets_no_additional_root";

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
        let invocation =
            build_codex_invocation(&route, &repo, CodexSandbox::WorkspaceWrite, mode, prompt)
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
            build_codex_invocation(&route, &repo, CodexSandbox::ReadOnly, mode, prompt).unwrap();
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
        "ordinary brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(&route, &ordinary, CodexSandbox::WorkspaceWrite, None, &[]),
        "ordinary brief",
    );
    assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));

    // A bare repository answers the probe without a work tree, so the builder
    // adds no root.
    let bare = std::env::temp_dir().join(format!(
        "agent-delegate-bare-{}-{}",
        std::process::id(),
        TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir_all(&bare).unwrap();
    let mut init_bare = Command::new("git");
    init_bare.args(["init", "--bare", "--quiet"]).arg(&bare);
    run_git(&mut init_bare);
    let invocation = build_codex_invocation(
        &route,
        &bare,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        "bare brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(&route, &bare, CodexSandbox::WorkspaceWrite, None, &[]),
        "bare brief",
    );
    assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));
    fs::remove_dir_all(bare).unwrap();

    // A directory Git cannot resolve at all exercises the probe's failed
    // command. The test tree sits inside the linked work tree that hosts the
    // tests, so the assertion runs as an isolated child process and bounds
    // discovery at the fixture root through that child's own environment.
    let non_repo = fixture.root.join("non-repo");
    fs::create_dir_all(&non_repo).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", NON_REPOSITORY_PROBE, "--nocapture"])
        .env("NON_REPO_DIR", &non_repo)
        .env("GIT_CEILING_DIRECTORIES", &fixture.root)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "isolated non-repository probe failed:\nstdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The isolated half of the non-repository builder probe.
///
/// The parent supplies `NON_REPO_DIR` and `GIT_CEILING_DIRECTORIES`, so Git
/// stops at the fixture root instead of answering with the linked work tree
/// that hosts the tests. Running in a child process keeps that environment
/// change out of the parent and its siblings.
#[test]
#[ignore]
fn non_repository_directory_gets_no_additional_root() {
    let repo = PathBuf::from(
        std::env::var_os("NON_REPO_DIR").expect("NON_REPO_DIR is set by the spawning test"),
    );
    let route = codex_route();
    let invocation = build_codex_invocation(
        &route,
        &repo,
        CodexSandbox::WorkspaceWrite,
        CodexMode::Fresh,
        "non-repo brief",
    )
    .unwrap();
    assert_codex_invocation(
        &invocation,
        expected_codex_args(&route, &repo, CodexSandbox::WorkspaceWrite, None, &[]),
        "non-repo brief",
    );
    assert!(!invocation.args.iter().any(|arg| arg == "--add-dir"));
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
        "initial brief",
    )
    .unwrap();

    let store = RunStore::new(fixture.root.join("store"));
    let paths = store.create_run(Some("codex"), "codex").unwrap();
    let start = Utc::now();
    paths
        .write_meta(&RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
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
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: Some("stored-session".to_owned()),
            child_pid: None,
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp: start,
            first_output_deadline: deadline_from(start, DEFAULT_FIRST_OUTPUT_TIMEOUT),
            first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
            stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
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
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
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
            start_timestamp: start,
            first_output_deadline: deadline_from(start, DEFAULT_FIRST_OUTPUT_TIMEOUT),
            first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
            stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            arc: None,
            lifecycle: None,
            hosted: None,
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
            // The supervisor writes its closing records after the exit
            // record, so the root is removed once it has ended.
            let supervisor = meta.supervisor_pid.expect("a recorded supervisor");
            for _ in 0..100 {
                if !process_state::is_alive(supervisor) {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            assert!(!process_state::is_alive(supervisor), "the supervisor ended");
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
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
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
                first_output_deadline: deadline_from(started, DEFAULT_FIRST_OUTPUT_TIMEOUT),
                first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
                stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
                first_artifact: Some(FirstArtifact {
                    kind: FirstArtifactKind::LogBytes,
                    appeared_at: started,
                }),
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                arc: None,
                lifecycle: None,
                hosted: None,
            })
            .unwrap();
        paths
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("XDG_STATE_HOME", &self.root)
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"));
        command
    }

    fn launch_sleep(&self) -> RunPaths {
        self.launch_command("/bin/sleep", vec!["30".into()])
    }

    fn launch_command(&self, program: &str, argv: Vec<String>) -> RunPaths {
        let paths = self.record("sleep", Utc::now());
        let meta = paths
            .modify_meta(|meta| {
                meta.program = program.into();
                meta.session_id = None;
                meta.argv = argv;
            })
            .unwrap();
        agent_delegate::events::dispatch(&paths, &meta).unwrap();
        spawn_detached_with_supervisor(Path::new(env!("CARGO_BIN_EXE_agent-delegate")), &paths)
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while paths.read_meta().unwrap().child_pid.is_none() {
            assert!(
                paths.read_exit().unwrap().is_none(),
                "backend never started"
            );
            assert!(Instant::now() < deadline, "backend remained queued");
            thread::sleep(Duration::from_millis(10));
        }
        paths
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
            kind: None,
            signal: None,
            status: 0,
            end_timestamp: recent_end,
            reason: None,
        })
        .unwrap();

    let old = fixture.record("old", now - chrono::Duration::days(4));
    old.write_exit(&ExitRecord {
        kind: None,
        signal: None,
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
            kind: None,
            signal: None,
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
fn json_listing_exposes_playground_identity_and_lifetime_separately() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("playground", Utc::now());
    let started = Utc::now();
    let deadline = deadline_from(started, 30);
    let mut lifecycle = ComputerUseLifecycle::new(30, deadline, "worker-owner".to_owned());
    let mut resource =
        PlaygroundResource::requested(&paths.handle, deadline, PlaygroundRetention::Job);
    resource.state = PlaygroundState::Closed;
    resource.url = Some("http://127.0.0.1:43123/".to_owned());
    resource.started_at = Some(started);
    resource.ready_at = Some(started);
    resource.closed_at = Some(Utc::now());
    resource.cleanup = WorkerCleanupState::Complete;
    lifecycle.state = WorkerLifecycleState::Completed;
    lifecycle.round = agent_delegate::WorkerRoundState::Completed;
    lifecycle.playground = Some(resource);
    paths
        .modify_meta(|meta| meta.lifecycle = Some(lifecycle))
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

    let listing = stdout_of(fixture.command().args(["list", "--json"]));
    let runs: Vec<serde_json::Value> = serde_json::from_str(&listing).unwrap();
    let run = runs
        .iter()
        .find(|run| run["handle"] == paths.handle.as_str())
        .unwrap();
    assert_eq!(run["playground_state"], "closed");
    assert_eq!(run["playground_id"], format!("playground:{}", paths.handle));
    assert_eq!(run["playground_url"], "http://127.0.0.1:43123/");
    assert_eq!(run["playground_retention"], "job");
    assert_eq!(run["playground_cleanup"], "complete");
    assert_eq!(run["playground_lifetime_deadline"], deadline.to_rfc3339());
    assert!(run.get("cu_session_id").is_none());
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
fn cancel_rejects_an_unstarted_ordinary_run_without_changing_it() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("coding", Utc::now());
    let output = fixture
        .command()
        .args(["cancel", &paths.handle])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("outcome: rejected"));
    assert!(paths.read_exit().unwrap().is_none());
}

#[test]
fn ordinary_cancel_is_terminal_and_command_ids_are_idempotent() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_sleep();
    let first = fixture
        .command()
        .args([
            "cancel",
            &paths.handle,
            "--command-id",
            "test-cancel",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let first_json: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(first_json["outcome"], "applied");
    let second = fixture
        .command()
        .args([
            "cancel",
            &paths.handle,
            "--command-id",
            "test-cancel",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(first.stdout, second.stdout);
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.status, 143);
    let group = paths.read_meta().unwrap().child_pid.unwrap() as i32;
    assert!(
        !process_state::group_is_alive(group),
        "the cancelled process group still has a live member"
    );
    let events = agent_delegate::events::read(&paths).unwrap();
    let requested = events
        .iter()
        .find(|event| event.kind == "cancel-requested")
        .unwrap();
    assert_eq!(requested.data["command_id"], "test-cancel");
    assert!(requested.data.get("requester").is_some());
    let cancelled = events
        .iter()
        .find(|event| event.kind == "cancelled")
        .unwrap();
    assert_eq!(cancelled.data["command_id"], "test-cancel");
    assert_eq!(cancelled.data["confirmed_by"], "supervisor");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "cancel-requested")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "cancelled")
            .count(),
        1
    );
    assert!(
        events
            .iter()
            .position(|event| event.kind == "cancel-requested")
            .unwrap()
            < events
                .iter()
                .position(|event| event.kind == "cancelled")
                .unwrap()
    );
    let finished = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&finished.stdout).unwrap()["outcome"],
        "rejected"
    );
    let waited = fixture
        .command()
        .args(["wait", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(waited.status.code(), Some(126));
}

#[test]
fn ordinary_cancel_refuses_a_reused_pid_identity() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_sleep();
    let original = paths.read_meta().unwrap().child_start_time_ticks.unwrap();
    paths
        .modify_meta(|meta| meta.child_start_time_ticks = Some(original + 1))
        .unwrap();
    let refused = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    let outcome: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(outcome["outcome"], "rejected");
    assert!(paths.read_exit().unwrap().is_none());
    paths
        .modify_meta(|meta| meta.child_start_time_ticks = Some(original))
        .unwrap();
    let cleanup = fixture
        .command()
        .args(["cancel", &paths.handle])
        .output()
        .unwrap();
    assert!(cleanup.status.success());
}

#[test]
fn graceful_term_exit_is_cancelled_with_its_real_status() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_command(
        "/bin/sh",
        vec![
            "-c".into(),
            "trap 'exit 0' TERM; while :; do sleep 0.05; done".into(),
        ],
    );
    let output = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["outcome"],
        "applied"
    );
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("cancelled"));
    assert_eq!(exit.status, 0);
    assert_eq!(exit.signal, None);
}

#[test]
fn graceful_cancellation_returns_unsuccessful_caller_exits() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_command(
        "/bin/sh",
        vec![
            "-c".into(),
            "trap 'exit 0' TERM; printf 'ready\\n'; while :; do sleep 0.05; done".into(),
        ],
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fs::read_to_string(&paths.log)
        .unwrap_or_default()
        .contains("ready")
    {
        assert!(
            Instant::now() < deadline,
            "child did not install its TERM trap"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let follow_output = fixture.root.join("live-follow.jsonl");
    let mut follower = fixture
        .command()
        .args(["follow", &paths.handle, "--consumer", "live", "--json"])
        .stdout(fs::File::create(&follow_output).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fs::read_to_string(&follow_output)
        .unwrap()
        .contains("\"kind\":\"header\"")
    {
        assert!(
            Instant::now() < deadline,
            "follower did not observe a live run"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let cancelled = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert!(cancelled.status.success());
    let retained = paths.read_exit().unwrap().unwrap();
    assert_eq!(retained.kind.as_deref(), Some("cancelled"));
    assert_eq!(retained.status, 0);
    assert_eq!(retained.signal, None);
    let deadline = Instant::now() + Duration::from_secs(5);
    let followed = loop {
        if let Some(status) = follower.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "follower did not finish");
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(followed.code(), Some(126));
    let rows: Vec<serde_json::Value> = fs::read_to_string(&follow_output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = rows.last().unwrap();
    assert_eq!(summary["kind"], "summary");
    assert_eq!(summary["terminal"], "cancelled");
    assert_eq!(summary["status"], 0);
    assert!(agent_delegate::events::pending(&paths, "live")
        .unwrap()
        .is_none());
    assert_terminal_callers(&fixture, &paths, 126);
}

fn assert_terminal_callers(fixture: &StoreFixture, paths: &RunPaths, expected: i32) {
    let retained = paths.read_exit().unwrap().unwrap();
    let terminal = retained.kind.as_deref().unwrap_or("exited");
    let mut caller_exits = Vec::new();
    for json in [false, true] {
        for command in ["follow", "wait-any", "wait"] {
            let consumer = format!("{command}-{json}");
            let mut caller = fixture.command();
            caller.arg(command);
            if command == "wait-any" {
                caller.arg("--run");
            }
            caller.arg(&paths.handle);
            if command != "wait" {
                caller.args(["--consumer", &consumer]);
            }
            if command != "follow" {
                caller.args(["--timeout", "0"]);
            }
            if json {
                caller.arg("--json");
            }
            let output = caller.output().unwrap();
            if json {
                let value: serde_json::Value = if command == "follow" {
                    let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
                        .unwrap()
                        .lines()
                        .map(|line| serde_json::from_str(line).unwrap())
                        .collect();
                    assert_eq!(
                        rows.iter().filter(|row| row["kind"] == "summary").count(),
                        1
                    );
                    let value = rows.last().unwrap().clone();
                    assert_eq!(value["kind"], "summary");
                    value
                } else {
                    serde_json::from_slice(&output.stdout).unwrap()
                };
                assert_eq!(value["terminal"], terminal, "{command}");
                assert_eq!(value["status"], retained.status, "{command}");
                assert_eq!(value["reason"], serde_json::json!(retained.reason));
                if command == "follow" {
                    assert_eq!(value["signal"], serde_json::json!(retained.signal));
                }
                assert_eq!(
                    value["schema"],
                    if command == "follow" {
                        "agent-delegate-follow/2"
                    } else {
                        "agent-delegate-wait/3"
                    }
                );
            } else if command == "follow" {
                let text = String::from_utf8(output.stdout).unwrap();
                assert!(
                    text.contains(&format!("{terminal} · status: {}", retained.status)),
                    "{text}"
                );
            } else if command == "wait-any" {
                assert_eq!(
                    String::from_utf8(output.stdout).unwrap().trim(),
                    paths.handle
                );
            }
            caller_exits.push((command, json, output.status.code()));
            let consumer = if command == "wait" {
                "collect"
            } else {
                &consumer
            };
            assert!(agent_delegate::events::pending(paths, consumer)
                .unwrap()
                .is_none());
        }
    }
    let status = fixture
        .command()
        .args(["status", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert!(status.status.success());
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["state"]["terminal"], terminal);
    assert_eq!(status["state"]["exit"]["status"], retained.status);
    assert_eq!(
        status["state"]["exit"]["signal"],
        serde_json::json!(retained.signal)
    );
    assert_eq!(paths.read_exit().unwrap().unwrap(), retained);
    assert!(
        caller_exits
            .iter()
            .all(|(_, _, code)| *code == Some(expected)),
        "{terminal} with child status {} must exit {expected}: {caller_exits:?}",
        retained.status
    );
}

#[test]
fn terminal_callers_preserve_exited_status_and_map_other_kinds() {
    let fixture = StoreFixture::new();
    for kind in [
        None,
        Some("exited"),
        Some("cancelled"),
        Some("executor-lost"),
        Some("launch-failed"),
    ] {
        for status in [0, 7, 124, 125, 126, 143] {
            let paths = fixture.record("terminal", Utc::now());
            agent_delegate::events::dispatch(&paths, &paths.read_meta().unwrap()).unwrap();
            let exit = ExitRecord {
                kind: kind.map(str::to_owned),
                signal: (status == 143).then_some(libc::SIGTERM),
                status,
                end_timestamp: Utc::now(),
                reason: Some("fixture terminal result".into()),
            };
            if kind.is_none() {
                fs::write(&paths.exit, serde_json::to_vec(&exit).unwrap()).unwrap();
            } else {
                paths.write_exit(&exit).unwrap();
            }
            let expected = match kind {
                None | Some("exited") => status,
                _ => 126,
            };
            assert_terminal_callers(&fixture, &paths, expected);
        }
    }
}

#[test]
fn an_unsent_cancel_request_does_not_classify_a_self_signal_as_cancelled() {
    let fixture = StoreFixture::new();
    let gate = fixture.root.join("self-term-gate");
    let script = format!(
        "while [ ! -e '{}' ]; do sleep 0.01; done; kill -TERM $$",
        gate.display()
    );
    let paths = fixture.launch_command("/bin/sh", vec!["-c".into(), script]);
    paths
        .modify_meta(|meta| meta.cancel_signal_command_id = Some("unsent".into()))
        .unwrap();
    fs::write(&gate, "go").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("exited"));
    assert_eq!(exit.signal, Some(libc::SIGTERM));
    let cancelled = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&cancelled.stdout).unwrap()["outcome"],
        "rejected"
    );
}

#[test]
fn a_child_that_exits_before_the_signal_is_not_cancelled() {
    struct ResumeOnDrop(Option<i32>);
    impl Drop for ResumeOnDrop {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                unsafe {
                    libc::kill(pid, libc::SIGCONT);
                }
            }
        }
    }

    let fixture = StoreFixture::new();
    let gate = fixture.root.join("exit-gate");
    let script = format!(
        "while [ ! -e '{}' ]; do sleep 0.01; done; exit 17",
        gate.display()
    );
    let paths = fixture.launch_command("/bin/sh", vec!["-c".into(), script]);
    let meta = paths.read_meta().unwrap();
    let supervisor = meta.supervisor_pid.unwrap() as i32;
    let child = meta.child_pid.unwrap();
    let mut resume = ResumeOnDrop(Some(supervisor));
    let locks: Vec<_> = [".lifecycle.lock", ".meta.lock", ".events.lock"]
        .into_iter()
        .map(|name| {
            OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(paths.dir.join(name))
                .unwrap()
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(3);
    let held = loop {
        assert_eq!(unsafe { libc::kill(supervisor, libc::SIGSTOP) }, 0);
        let acquired: Vec<_> = locks
            .iter()
            .map(
                |lock| unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
            )
            .collect();
        if acquired.iter().all(|value| *value) {
            for lock in &locks[1..] {
                assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
            }
            break true;
        }
        for (lock, acquired) in locks.iter().zip(acquired) {
            if acquired {
                assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
            }
        }
        unsafe {
            libc::kill(supervisor, libc::SIGCONT);
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::sleep(Duration::from_millis(10));
    };
    if !held {
        fs::write(&gate, "go").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        panic!("could not hold the lifecycle lock with the supervisor paused");
    }
    let canceller = fixture
        .command()
        .args([
            "cancel",
            &paths.handle,
            "--command-id",
            "zombie-race",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !paths
        .read_meta()
        .unwrap()
        .cancel_commands
        .iter()
        .any(|entry| entry.command_id == "zombie-race")
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    let in_flight = paths
        .read_meta()
        .unwrap()
        .cancel_commands
        .iter()
        .any(|entry| entry.command_id == "zombie-race" && entry.outcome == "in-flight");
    fs::write(&gate, "go").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let zombie = loop {
        let is_zombie = fs::read_to_string(format!("/proc/{child}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .map(|(_, fields)| fields.split_whitespace().next() == Some("Z"))
            })
            .unwrap_or(false);
        if is_zombie || Instant::now() >= deadline {
            break is_zombie;
        }
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(
        unsafe { libc::flock(locks[0].as_raw_fd(), libc::LOCK_UN) },
        0
    );
    drop(locks);
    unsafe {
        libc::kill(supervisor, libc::SIGCONT);
    }
    resume.0 = None;
    let output = canceller.wait_with_output().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(in_flight);
    assert!(zombie);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["outcome"], "rejected");
    assert_eq!(result["reason"], "run exited before the signal was sent");
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("exited"));
    assert_eq!(exit.status, 17);
    let terminal: Vec<_> = agent_delegate::events::read(&paths)
        .unwrap()
        .into_iter()
        .filter(|event| agent_delegate::events::is_terminal(&event.kind))
        .map(|event| event.kind)
        .collect();
    assert_eq!(terminal, ["exited"]);
}

#[test]
fn repeated_command_after_canceller_death_sends_one_term() {
    let fixture = StoreFixture::new();
    let count = fixture.root.join("term-count");
    let script = format!(
        "trap 'printf x >> {}; sleep 2; exit 0' TERM; while :; do sleep 0.05; done",
        count.display()
    );
    let paths = fixture.launch_command("/bin/sh", vec!["-c".into(), script]);
    let mut canceller = fixture
        .command()
        .args([
            "cancel",
            &paths.handle,
            "--command-id",
            "one-term",
            "--json",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while (!count.exists() || paths.read_meta().unwrap().cancel_signal_sent.is_none())
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(count.exists());
    assert!(paths.read_meta().unwrap().cancel_signal_sent.is_some());
    unsafe {
        libc::kill(canceller.id() as i32, libc::SIGKILL);
    }
    canceller.wait().unwrap();
    let repeated = fixture
        .command()
        .args([
            "cancel",
            &paths.handle,
            "--command-id",
            "one-term",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&repeated.stdout).unwrap()["outcome"],
        "accepted"
    );
    assert_eq!(fs::read(&count).unwrap(), b"x");
    let deadline = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        paths.read_exit().unwrap().unwrap().kind.as_deref(),
        Some("cancelled")
    );
}

#[test]
fn term_ignoring_child_is_escalated_after_the_bound() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_command(
        "/bin/sh",
        vec![
            "-c".into(),
            "trap '' TERM; while :; do sleep 0.05; done".into(),
        ],
    );
    let output = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["outcome"],
        "applied"
    );
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("cancelled"));
    assert_eq!(exit.signal, Some(libc::SIGKILL));
}

#[test]
fn ordinary_lost_executor_is_recorded_once() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_sleep();
    let meta = paths.read_meta().unwrap();
    let live = fixture
        .command()
        .args(["status", &paths.handle])
        .output()
        .unwrap();
    assert!(live.status.success());
    assert!(paths.read_exit().unwrap().is_none());
    unsafe {
        libc::kill(meta.supervisor_pid.unwrap() as i32, libc::SIGKILL);
        libc::kill(meta.child_pid.unwrap() as i32, libc::SIGKILL);
    }
    let output = fixture
        .command()
        .args(["wait", &paths.handle, "--timeout", "5"])
        .output()
        .unwrap();
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("timeout"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.status, 1);
    assert!(exit.reason.unwrap().starts_with("executor-lost:"));
    let json = fixture
        .command()
        .args(["status", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&json.stdout).unwrap()["state"]["terminal"],
        "executor-lost"
    );
    fixture
        .command()
        .args(["status", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(
        agent_delegate::events::read(&paths)
            .unwrap()
            .iter()
            .filter(|event| event.kind == "executor-lost")
            .count(),
        1
    );
}

#[test]
fn wait_hangup_cancels_on_term_and_kill_but_normal_return_preserves_run() {
    let fixture = StoreFixture::new();
    for signal in [libc::SIGTERM, libc::SIGKILL] {
        let paths = fixture.launch_sleep();
        let mut waiter = fixture
            .command()
            .args([
                "wait",
                &paths.handle,
                "--cancel-on-hangup",
                "--timeout",
                "20",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        thread::sleep(Duration::from_millis(200));
        unsafe {
            libc::kill(waiter.id() as i32, signal);
        }
        waiter.wait().unwrap();
        let deadline = Instant::now() + Duration::from_secs(7);
        while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        let exit = paths.read_exit().unwrap();
        assert!(
            exit.as_ref()
                .and_then(|exit| exit.reason.as_deref())
                .is_some_and(|reason| reason.starts_with("user-cancellation:")),
            "signal={signal}, exit={exit:?}, meta={:?}, guardians={:?}, log={}",
            paths.read_meta().unwrap().cancel_commands,
            guardian_pids_for(&paths.dir),
            fs::read_to_string(&paths.log).unwrap_or_default()
        );
    }
    let paths = fixture.launch_sleep();
    let normal = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--cancel-on-hangup",
            "--json",
            "--timeout",
            "0",
        ])
        .output()
        .unwrap();
    assert_eq!(normal.status.code(), Some(124));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&normal.stdout).unwrap()["outcome"],
        "timeout"
    );
    assert!(paths.read_exit().unwrap().is_none());
    fixture
        .command()
        .args(["cancel", &paths.handle])
        .output()
        .unwrap();
    let terminal = fixture
        .command()
        .args(["wait", &paths.handle, "--cancel-on-hangup"])
        .output()
        .unwrap();
    assert_eq!(terminal.status.code(), Some(126));
    assert!(guardian_pids_for(&paths.dir).is_empty());
}

#[test]
fn guardian_exits_on_terminal_run_while_waiter_is_stopped() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_sleep();
    let mut waiter = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--cancel-on-hangup",
            "--timeout",
            "20",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while guardian_pids_for(&paths.dir).is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let armed = !guardian_pids_for(&paths.dir).is_empty();
    unsafe {
        libc::kill(waiter.id() as i32, libc::SIGSTOP);
    }
    let cancelled = fixture
        .command()
        .args(["cancel", &paths.handle, "--json"])
        .output()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while !guardian_pids_for(&paths.dir).is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let gone = guardian_pids_for(&paths.dir).is_empty();
    unsafe {
        libc::kill(waiter.id() as i32, libc::SIGCONT);
    }
    let waited = waiter.wait().unwrap();
    assert!(armed);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&cancelled.stdout).unwrap()["outcome"],
        "applied"
    );
    assert_eq!(waited.code(), Some(126));
    assert!(gone);
}

/// An output-producing round expires as task-timeout, retains uncertainty,
/// and stays terminal after cancellation. Rejects a lost or misclassified deadline.
#[test]
fn computer_use_round_deadline_records_uncertain_output_and_is_idempotent() {
    let mut fixture = ComputerUseFixture::new();
    let round_timeout = Duration::from_secs(5)
        .mul_f64(run_wait::load_scale())
        .as_secs();
    let handle = fixture.launch("loop", round_timeout, round_timeout * 2);
    let waited = fixture.wait(&handle, round_timeout + 5);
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
fn computer_use_cancel_releases_before_the_next_worker() {
    let mut fixture = ComputerUseFixture::new();
    let cancelled = fixture.launch("loop", 30, 5);

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &cancelled, "--json"])
        .output()
        .unwrap();
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&cancel.stdout).unwrap()["outcome"],
        "applied"
    );
    let cancelled_meta = fixture.paths(&cancelled).read_meta().unwrap();
    assert_eq!(
        cancelled_meta.lifecycle.unwrap().state,
        WorkerLifecycleState::Aborted
    );
    let kinds: Vec<_> = agent_delegate::events::read(&fixture.paths(&cancelled))
        .unwrap()
        .into_iter()
        .map(|event| event.kind)
        .collect();
    let requested = kinds
        .iter()
        .position(|kind| kind == "cancel-requested")
        .unwrap();
    let terminal = kinds.iter().position(|kind| kind == "cancelled").unwrap();
    assert!(requested < terminal);
    assert_eq!(kinds.iter().filter(|kind| *kind == "cancelled").count(), 1);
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

    let retained = fixture.launch("loop", 30, 5);
    thread::sleep(Duration::from_millis(150));
    let retained_before = fs::metadata(&fixture.paths(&retained).log).unwrap().len();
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
fn computer_use_two_workers_do_not_share_an_exclusive_reservation() {
    let mut fixture = ComputerUseFixture::new();
    let first = fixture.launch("loop", 30, 5);
    let second = fixture.launch_output("loop", 30, 5);

    assert!(!second.status.success());
    assert!(String::from_utf8_lossy(&second.stderr).contains("reservation-unavailable"));
    assert!(fixture.paths(&first).read_exit().unwrap().is_none());
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(
        calls.matches("session begin").count(),
        2,
        "CU calls before cancellation: {calls}"
    );
    assert_eq!(calls.matches("session end").count(), 0);

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &first])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(
        calls.matches("session end").count(),
        1,
        "CU calls after cancellation: {calls}"
    );
}

#[test]
fn computer_use_rounds_get_fresh_cu_sessions_without_losing_backend_context() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("fast", 3, 2);
    assert_eq!(fixture.wait(&parent, 5).status.code(), Some(0));
    let parent_meta = fixture.paths(&parent).read_meta().unwrap();
    let parent_cu_session = parent_meta
        .lifecycle
        .as_ref()
        .unwrap()
        .cu_session_id
        .clone()
        .unwrap();
    let parent_backend_session = parent_meta.session_id.clone().unwrap();
    let parent_brief = fixture.paths(&parent).read_brief().unwrap();
    assert!(parent_brief.contains(&format!("CU_SESSION={parent_cu_session}")));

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
    let child_lifecycle = child_meta.lifecycle.as_ref().unwrap();
    let child_cu_session = child_lifecycle.cu_session_id.clone().unwrap();
    assert_ne!(child_cu_session, parent_cu_session);
    assert_eq!(
        child_meta.session_id.as_deref(),
        Some(parent_backend_session.as_str())
    );
    assert!(child_meta
        .argv
        .windows(2)
        .any(|pair| pair[0] == "--session" && pair[1] == parent_backend_session));
    let child_brief = fixture.paths(&child).read_brief().unwrap();
    assert!(child_brief.contains(&format!("CU_SESSION={child_cu_session}")));
    assert!(!child_brief.contains(&format!("CU_SESSION={parent_cu_session}")));

    let worker_log = fs::read_to_string(fixture.state.join("worker.log")).unwrap();
    assert!(worker_log.contains(&format!("CU_SESSION={parent_cu_session}")));
    assert!(worker_log.contains(&format!("CU_SESSION={child_cu_session}")));
    assert!(!worker_log.contains("CU_SESSION=stale-inherited-session"));
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 2);
    assert_eq!(calls.matches("session end").count(), 2);
}

/// Updating an action's explanation preserves reservation ownership and cleanup.
/// Rejects matching ownership against mutable action details.
#[test]
fn computer_use_release_survives_a_worker_action_that_explains_itself() {
    let mut fixture = ComputerUseFixture::new();
    let timeout = run_wait::QUIET.mul_f64(run_wait::load_scale()).as_secs();
    let handle = fixture.launch("why", timeout, timeout);
    let paths = fixture.paths(&handle);
    run_wait::until(
        &paths,
        "the worker action and reservation cleanup settle",
        || {
            paths.read_exit().unwrap().is_some()
                && paths
                    .read_meta()
                    .unwrap()
                    .lifecycle
                    .is_some_and(|lifecycle| {
                        lifecycle.cu_reservation_cleanup != Some(WorkerCleanupState::Pending)
                    })
        },
    );
    let waited = fixture.wait(&handle, 0);
    assert_eq!(
        waited.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&waited.stderr)
    );

    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.reason, None, "the round ends cleanly: {exit:?}");
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert_eq!(
        lifecycle.cu_reservation_cleanup,
        Some(WorkerCleanupState::Complete)
    );
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert!(calls.contains("click --why clicking Save"), "{calls}");
    assert_eq!(calls.matches("session end").count(), 1, "{calls}");
    assert_eq!(
        fs::read_to_string(fixture.state.join("reservations")).unwrap(),
        "",
        "the reservation is ended rather than left to expire"
    );
}

fn process_is_alive(pid: u32) -> bool {
    process_state::is_alive(pid)
}

#[test]
fn computer_use_warm_resume_takes_sole_ownership_of_the_playground() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch_serving_playground("fast", true);
    assert_eq!(fixture.wait(&parent, 10).status.code(), Some(0));
    let retained = fixture.await_playground(&parent, PlaygroundState::Retained);
    let playground_pid = retained.pid.unwrap();

    let child = fixture.resume_with_playground(&parent, "loop");
    let warm = fixture.await_playground(&child, PlaygroundState::Ready);
    assert_eq!(
        warm.pid,
        Some(playground_pid),
        "the follow-up reuses the process"
    );
    let handed_off = fixture.playground(&parent);
    assert_eq!(handed_off.state, PlaygroundState::HandedOff);
    assert_eq!(handed_off.handed_off_to.as_deref(), Some(child.as_str()));

    let close = fixture
        .command("ignored")
        .args(["close", &parent])
        .output()
        .unwrap();
    assert!(!close.status.success(), "the parent no longer owns it");
    assert!(
        String::from_utf8_lossy(&close.stderr).contains(&child),
        "the refusal names the owner: {}",
        String::from_utf8_lossy(&close.stderr)
    );
    let cancel = fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap();
    assert!(cancel.status.success());

    fixture
        .paths(&parent)
        .modify_meta(|meta| {
            let resource = meta
                .lifecycle
                .as_mut()
                .unwrap()
                .playground
                .as_mut()
                .unwrap();
            resource.lifetime_deadline = Utc::now() - chrono::Duration::seconds(1);
        })
        .unwrap();
    let list = fixture.command("ignored").arg("list").output().unwrap();
    assert!(list.status.success());
    for handle in [&parent, &child] {
        let status = fixture
            .command("ignored")
            .args(["status", handle.as_str()])
            .output()
            .unwrap();
        assert!(status.status.success());
    }

    assert!(
        process_is_alive(playground_pid),
        "no parent-scoped operation stops the follow-up's playground"
    );
    assert_eq!(fixture.playground(&child).state, PlaygroundState::Ready);
    assert!(fixture.paths(&child).read_exit().unwrap().is_none());

    // The playground is ready before the follow-up's backend starts; cancel
    // stops a round whose process identity is recorded.
    let running = Instant::now() + Duration::from_secs(10);
    while fixture
        .paths(&child)
        .read_meta()
        .unwrap()
        .lifecycle
        .unwrap()
        .state
        != WorkerLifecycleState::RunningRound
    {
        assert!(
            Instant::now() < running,
            "the follow-up never started its round"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let cancel_child = fixture
        .command("ignored")
        .args(["cancel", &child, "--json"])
        .output()
        .unwrap();
    assert!(
        cancel_child.status.success(),
        "cancel exited {:?}\nstdout: {}\nstderr: {}\nexit: {:?}\nlifecycle: {:?}",
        cancel_child.status.code(),
        String::from_utf8_lossy(&cancel_child.stdout),
        String::from_utf8_lossy(&cancel_child.stderr),
        fixture.paths(&child).read_exit(),
        fixture.paths(&child).read_meta().map(|meta| meta.lifecycle),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_is_alive(playground_pid) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!process_is_alive(playground_pid), "the owner closes it");
}

#[test]
fn computer_use_wait_timeout_fires_while_host_cleanup_hangs() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch_with_cu_mode("fast", "release-hangs", 5, 2);
    let paths = fixture.paths(&handle);
    let exited = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < exited, "the round never exited");
        thread::sleep(Duration::from_millis(20));
    }

    let started = Instant::now();
    let mut wait = fixture
        .command("ignored")
        .env("FAKE_CU_MODE", "release-hangs")
        .args(["wait", &handle, "--timeout", "1"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = loop {
        if let Some(status) = wait.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > Duration::from_secs(5) {
            let _ = wait.kill();
            let _ = wait.wait();
            panic!("wait --timeout 1 was still blocked after 5s of pending cleanup");
        }
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(124));
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut wait.stderr.take().unwrap(), &mut stderr).unwrap();
    assert!(stderr.contains("cleanup"), "{stderr}");
}

#[test]
fn computer_use_cancel_leaves_a_terminal_run_and_its_retained_playground_alone() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch_serving_playground("fast", true);
    assert_eq!(fixture.wait(&handle, 10).status.code(), Some(0));
    let retained = fixture.await_playground(&handle, PlaygroundState::Retained);
    let exit_before = fixture.paths(&handle).read_exit().unwrap();

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &handle])
        .output()
        .unwrap();
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    assert_eq!(fixture.paths(&handle).read_exit().unwrap(), exit_before);
    assert_eq!(fixture.playground(&handle), retained);
    assert!(process_is_alive(retained.pid.unwrap()));

    let close = fixture
        .command("ignored")
        .args(["close", &handle])
        .output()
        .unwrap();
    assert!(close.status.success());
    assert_eq!(fixture.playground(&handle).state, PlaygroundState::Closed);
}

#[test]
fn computer_use_changed_follow_up_queues_until_cancellation_cleanup() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("loop", 30, 5);
    let changed_brief = fixture.root.join("changed-brief.md");
    fs::write(
        &changed_brief,
        "Act on the explicitly current queue instead.\n",
    )
    .unwrap();

    let output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&changed_brief)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "an active round must queue a changed follow-up; current failure: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let child = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(child.clone());
    assert_eq!(
        fixture
            .paths(&child)
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .state,
        WorkerLifecycleState::AwaitingContext
    );
    assert_eq!(
        fs::read_to_string(fixture.state.join("cu.log"))
            .unwrap()
            .matches("session begin")
            .count(),
        1,
        "queued follow-up must not acquire CU while its parent is active"
    );

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap();
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    assert_eq!(fixture.wait(&child, 5).status.code(), Some(0));

    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 2);
    assert_eq!(calls.matches("session end").count(), 2);
    let worker_log = fs::read_to_string(fixture.state.join("worker.log")).unwrap();
    assert!(worker_log.contains("Act on the explicitly current queue instead."));
}

#[test]
fn computer_use_rounds_retain_verified_prefix_without_runtime_bindings() {
    let mut fixture = ComputerUseFixture::new();
    let context_path = fixture.root.join("context.json");
    let context = ComputerUseContext {
        version: 1,
        operator_intent: "complete the current queue form".to_owned(),
        lead_resolved_assumptions: vec!["the current queue is the operator's target".to_owned()],
        current_scope: ComputerUseScope {
            container: "current queue".to_owned(),
            application: Some("music".to_owned()),
            window: Some("player".to_owned()),
            pane: Some("queue".to_owned()),
            document: None,
        },
        permitted_targets: vec!["queue form".to_owned()],
        permitted_effects: vec!["fill form".to_owned()],
        task_id: "queue-form".to_owned(),
        task_version: 4,
        attempt: 1,
        verified_completed_prefix: vec![VerifiedCompletedEffect {
            description: "opened the current queue form".to_owned(),
            evidence: "receipt:form-opened".to_owned(),
            resource_identity: Some("queue-form".to_owned()),
        }],
        pending_exceptions: Vec::new(),
        requested_postconditions: vec!["form is complete".to_owned()],
        resource_references: vec![agent_delegate::ComputerUseResourceReference {
            kind: "document".to_owned(),
            identity: "queue-form".to_owned(),
            revision: Some("rev-4".to_owned()),
        }],
        omitted_assumptions: vec!["frame target is rebound each round".to_owned()],
    };
    fs::write(&context_path, serde_json::to_vec_pretty(&context).unwrap()).unwrap();

    let parent_output = fixture
        .command("fast")
        .args(["run", "--profile", "computer-use", "--backend", "pi"])
        .args(["--allow-experimental", "--repo"])
        .arg(&fixture.task)
        .args(["--brief"])
        .arg(&fixture.brief)
        .args(["--context"])
        .arg(&context_path)
        .args(["--round-timeout", "3", "--first-output-timeout", "2"])
        .output()
        .unwrap();
    assert!(parent_output.status.success());
    let parent = String::from_utf8(parent_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(parent.clone());
    assert_eq!(fixture.wait(&parent, 5).status.code(), Some(0));

    let parent_paths = fixture.paths(&parent);
    let stored = parent_paths.read_context().unwrap().unwrap();
    assert_eq!(
        stored.verified_completed_prefix,
        context.verified_completed_prefix
    );
    assert!(!serde_json::to_string(&stored)
        .unwrap()
        .contains("fake-cu-1"));
    assert!(parent_paths
        .read_brief()
        .unwrap()
        .contains("Fresh CU lease, frame and playground identifiers are runtime bindings"));

    let child_output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief)
        .args(["--context"])
        .arg(&context_path)
        .output()
        .unwrap();
    assert!(
        child_output.status.success(),
        "{}",
        String::from_utf8_lossy(&child_output.stderr)
    );
    let child = String::from_utf8(child_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(child.clone());
    assert_eq!(fixture.wait(&child, 5).status.code(), Some(0));
    let child_meta = fixture.paths(&child).read_meta().unwrap();
    assert_ne!(
        child_meta.lifecycle.as_ref().unwrap().cu_session_id,
        parent_paths
            .read_meta()
            .unwrap()
            .lifecycle
            .as_ref()
            .unwrap()
            .cu_session_id
    );
    let child_context = fixture.paths(&child).read_context().unwrap().unwrap();
    assert_eq!(child_context.attempt, 2);
    assert_eq!(
        child_context.verified_completed_prefix,
        context.verified_completed_prefix
    );
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 2);
    assert_eq!(calls.matches("session end").count(), 2);
}

/// Queue a computer-use round behind an active parent, replace the installed
/// executable that queued it, then end the parent. The queued round is
/// dispatched by the queuing binary's own image, which a reinstall unlinks
/// but cannot break or replace, so `replacement` never runs.
fn assert_queued_reinstall(replacement: &str, worker_mode: &str, expected_status: i32) {
    let mut fixture = ComputerUseFixture::new();
    let installed = fixture.bin.join("agent-delegate");
    fs::remove_file(&installed).unwrap();
    executable::write_executable(
        &installed,
        fs::read(env!("CARGO_BIN_EXE_agent-delegate")).unwrap(),
    );
    let parent = fixture.launch("loop", 30, 5);
    let environment = fixture.command(worker_mode);
    let mut command = Command::new(&installed);
    for (key, value) in environment.get_envs() {
        if let Some(value) = value {
            command.env(key, value);
        } else {
            command.env_remove(key);
        }
    }
    let marker = fixture.state.join("replacement-launch");
    command
        .env("PATH", format!("{}:/usr/bin:/bin", fixture.bin.display()))
        .env("REPLACEMENT_MARKER", &marker)
        .env("DELEGATE_TEST_BINARY", env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief);
    let child = fixture.adopt_handle(command.output().unwrap());
    let paths = fixture.paths(&child);
    assert!(paths.read_exit().unwrap().is_none());
    assert!(paths.read_meta().unwrap().supervisor_pid.is_none());
    fs::remove_file(&installed).unwrap();
    executable::write_executable(&installed, replacement);

    assert!(fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap()
        .status
        .success());
    assert_eq!(
        fixture.wait(&child, 10).status.code(),
        Some(expected_status)
    );
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("exited"), "{exit:?}");
    assert_eq!(exit.status, expected_status);
    assert!(!marker.exists(), "the reinstalled executable ran the round");
    assert!(paths.read_meta().unwrap().child_pid.is_some());
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert!(lifecycle.state.is_terminal());
    assert!(!agent_delegate::host_cleanup_pending(&lifecycle));
}

const REINSTALLED_SUPERVISOR: &str = "#!/bin/sh\nprintf '%s\\n' replacement > \"$REPLACEMENT_MARKER\"\nexec \"$DELEGATE_TEST_BINARY\" \"$@\"\n";

#[test]
fn computer_use_queued_reinstall_runs_child() {
    assert_queued_reinstall(REINSTALLED_SUPERVISOR, "fast", 0);
}

#[test]
fn computer_use_queued_reinstall_reports_backend_failure() {
    assert_queued_reinstall(REINSTALLED_SUPERVISOR, "fail", 7);
}

#[test]
fn computer_use_queued_round_survives_unexecutable_reinstall() {
    assert_queued_reinstall("#!/nonexistent-supervisor-interpreter\n", "fast", 0);
}

#[test]
fn computer_use_queued_round_survives_refusing_reinstall() {
    assert_queued_reinstall(
        "#!/bin/sh\nprintf 'supervisor-error: fixture refusal\\n'\n",
        "fast",
        0,
    );
}

#[test]
fn computer_use_queued_round_survives_silent_reinstall() {
    assert_queued_reinstall("#!/bin/sh\nexit 0\n", "fast", 0);
}

#[test]
fn computer_use_queue_keeper_preserves_current_queue_scope() {
    let mut fixture = ComputerUseFixture::new();
    let global_context_path = fixture.root.join("global-context.json");
    let current_context_path = fixture.root.join("current-context.json");
    let make_context = |intent: &str, container: &str| ComputerUseContext {
        version: 1,
        operator_intent: intent.to_owned(),
        lead_resolved_assumptions: Vec::new(),
        current_scope: ComputerUseScope {
            container: container.to_owned(),
            application: Some("music".to_owned()),
            window: Some("player".to_owned()),
            pane: Some("queue".to_owned()),
            document: None,
        },
        permitted_targets: vec!["the named track".to_owned()],
        permitted_effects: vec!["play it".to_owned()],
        task_id: "music-task".to_owned(),
        task_version: 1,
        attempt: 1,
        verified_completed_prefix: Vec::new(),
        pending_exceptions: Vec::new(),
        requested_postconditions: vec!["the requested item is playing".to_owned()],
        resource_references: Vec::new(),
        omitted_assumptions: Vec::new(),
    };
    let global = make_context("search the global catalog for Parade", "global catalog");
    let current = make_context("play Parade from the current queue", "current queue");
    fs::write(&global_context_path, serde_json::to_vec(&global).unwrap()).unwrap();
    fs::write(&current_context_path, serde_json::to_vec(&current).unwrap()).unwrap();

    let parent_output = fixture
        .command("loop")
        .args(["run", "--profile", "computer-use", "--backend", "pi"])
        .args(["--allow-experimental", "--repo"])
        .arg(&fixture.task)
        .args(["--brief"])
        .arg(&fixture.brief)
        .args(["--context"])
        .arg(&global_context_path)
        .args(["--round-timeout", "30", "--first-output-timeout", "5"])
        .output()
        .unwrap();
    assert!(parent_output.status.success());
    let parent = String::from_utf8(parent_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(parent.clone());

    let child_output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief)
        .args(["--context"])
        .arg(&current_context_path)
        .output()
        .unwrap();
    assert!(
        child_output.status.success(),
        "{}",
        String::from_utf8_lossy(&child_output.stderr)
    );
    let child = String::from_utf8(child_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(child.clone());
    let cancel = fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    assert_eq!(fixture.wait(&child, 5).status.code(), Some(0));
    let child_context = fixture.paths(&child).read_context().unwrap().unwrap();
    assert_eq!(child_context.current_scope.container, "current queue");
    assert_eq!(
        child_context.operator_intent,
        "play Parade from the current queue"
    );
    assert!(child_context.verified_completed_prefix.is_empty());
    let worker_log = fs::read_to_string(fixture.state.join("worker.log")).unwrap();
    assert!(worker_log.contains("global catalog"));
    assert!(worker_log.contains("current queue"));
}

#[test]
fn computer_use_changed_intent_after_cancellation_requires_fresh_observation() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("loop", 30, 5);
    let changed_context_path = fixture.root.join("changed-context.json");
    let changed_context = ComputerUseContext {
        version: 1,
        operator_intent: "inspect the current queue before acting".to_owned(),
        lead_resolved_assumptions: Vec::new(),
        current_scope: ComputerUseScope {
            container: "current queue".to_owned(),
            application: Some("music".to_owned()),
            window: Some("player".to_owned()),
            pane: Some("queue".to_owned()),
            document: None,
        },
        permitted_targets: vec!["queue".to_owned()],
        permitted_effects: vec!["inspect".to_owned()],
        task_id: "changed-queue-task".to_owned(),
        task_version: 2,
        attempt: 1,
        verified_completed_prefix: vec![VerifiedCompletedEffect {
            description: "old intent effect".to_owned(),
            evidence: "receipt:old".to_owned(),
            resource_identity: None,
        }],
        pending_exceptions: Vec::new(),
        requested_postconditions: vec!["fresh observation recorded".to_owned()],
        resource_references: Vec::new(),
        omitted_assumptions: Vec::new(),
    };
    fs::write(
        &changed_context_path,
        serde_json::to_vec(&changed_context).unwrap(),
    )
    .unwrap();

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    let child_output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief)
        .args(["--context"])
        .arg(&changed_context_path)
        .output()
        .unwrap();
    assert!(
        child_output.status.success(),
        "{}",
        String::from_utf8_lossy(&child_output.stderr)
    );
    let child = String::from_utf8(child_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(child.clone());
    assert_eq!(fixture.wait(&child, 5).status.code(), Some(0));
    let context = fixture.paths(&child).read_context().unwrap().unwrap();
    assert!(context.verified_completed_prefix.is_empty());
    assert!(context
        .pending_exceptions
        .iter()
        .any(|exception| exception.code == "uncertain-in-flight-effects"
            && exception.requires_fresh_observation));
}

fn verified_queue_form_context() -> ComputerUseContext {
    ComputerUseContext {
        version: 1,
        operator_intent: "complete the current queue form".to_owned(),
        lead_resolved_assumptions: Vec::new(),
        current_scope: ComputerUseScope {
            container: "current queue".to_owned(),
            application: Some("music".to_owned()),
            window: Some("player".to_owned()),
            pane: Some("queue".to_owned()),
            document: None,
        },
        permitted_targets: vec!["queue form".to_owned()],
        permitted_effects: vec!["fill form".to_owned()],
        task_id: "queue-form".to_owned(),
        task_version: 1,
        attempt: 1,
        verified_completed_prefix: vec![VerifiedCompletedEffect {
            description: "opened the current queue form".to_owned(),
            evidence: "receipt:form-opened".to_owned(),
            resource_identity: Some("queue-form".to_owned()),
        }],
        pending_exceptions: Vec::new(),
        requested_postconditions: vec!["form is complete".to_owned()],
        resource_references: Vec::new(),
        omitted_assumptions: Vec::new(),
    }
}

#[test]
fn computer_use_queued_round_inherits_uncertainty_from_a_cancelled_earlier_sibling() {
    let mut fixture = ComputerUseFixture::new();
    let context_path = fixture.root.join("context.json");
    fs::write(
        &context_path,
        serde_json::to_vec(&verified_queue_form_context()).unwrap(),
    )
    .unwrap();
    let gate = fixture.root.join("parent-may-finish");

    let parent_output = fixture
        .command("gate")
        .env("FAKE_WORKER_GATE", &gate)
        .args(["run", "--profile", "computer-use", "--backend", "pi"])
        .args(["--allow-experimental", "--repo"])
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--context")
        .arg(&context_path)
        .args(["--round-timeout", "30", "--first-output-timeout", "5"])
        .output()
        .unwrap();
    let parent = fixture.adopt_handle(parent_output);
    let queue = |fixture: &mut ComputerUseFixture, mode: &str| {
        let output = fixture
            .command(mode)
            .args(["resume", &parent, "--brief"])
            .arg(&fixture.brief)
            .arg("--context")
            .arg(&context_path)
            .output()
            .unwrap();
        fixture.adopt_handle(output)
    };
    let interrupted = queue(&mut fixture, "loop");
    let next = queue(&mut fixture, "fast");

    fs::write(&gate, "").unwrap();
    assert_eq!(fixture.wait(&parent, 5).status.code(), Some(0));
    let running = Instant::now() + Duration::from_secs(10);
    loop {
        let meta = fixture.paths(&interrupted).read_meta().unwrap();
        if meta.lifecycle.unwrap().state == WorkerLifecycleState::RunningRound
            && meta.first_artifact.is_some()
        {
            break;
        }
        assert!(Instant::now() < running, "the first queued round never ran");
        thread::sleep(Duration::from_millis(20));
    }
    let interrupted_context = fixture.paths(&interrupted).read_context().unwrap().unwrap();
    assert_eq!(
        interrupted_context.verified_completed_prefix,
        verified_queue_form_context().verified_completed_prefix,
        "a normally completed parent's prefix carries into the first round"
    );
    let cancel = fixture
        .command("ignored")
        .args(["cancel", &interrupted])
        .output()
        .unwrap();
    assert!(cancel.status.success());

    assert_eq!(fixture.wait(&next, 10).status.code(), Some(0));
    let context = fixture.paths(&next).read_context().unwrap().unwrap();
    assert!(
        context.verified_completed_prefix.is_empty(),
        "the cancelled sibling's effects are uncertain: {context:?}"
    );
    assert!(context
        .pending_exceptions
        .iter()
        .any(|exception| exception.code == "uncertain-in-flight-effects"
            && exception.requires_fresh_observation));
    assert_eq!(context.attempt, interrupted_context.attempt + 1);
}

fn queue_behind(fixture: &mut ComputerUseFixture, parent: &str, brief: &str) -> String {
    let brief_path = fixture.root.join(format!("{brief}.md"));
    fs::write(&brief_path, format!("{brief}\n")).unwrap();
    let output = fixture
        .command("fast")
        .args(["resume", parent, "--brief"])
        .arg(&brief_path)
        .output()
        .unwrap();
    fixture.adopt_handle(output)
}

fn set_lifecycle_state(paths: &RunPaths, state: WorkerLifecycleState) {
    paths
        .modify_meta(|meta| meta.lifecycle.as_mut().unwrap().state = state)
        .unwrap();
}

#[test]
fn computer_use_queued_cancel_and_supersede_decide_under_the_queue_lock() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("loop", 30, 5);
    let cancelled = queue_behind(&mut fixture, &parent, "cancelled");
    let dispatched = queue_behind(&mut fixture, &parent, "dispatched");
    let parent_paths = fixture.paths(&parent);

    let (mut cancel, blocked) = parent_paths
        .with_queue_lock(|| {
            let mut cancel = fixture
                .command("ignored")
                .args(["cancel", &cancelled])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            thread::sleep(Duration::from_millis(500));
            let blocked = cancel.try_wait().unwrap().is_none();
            Ok((cancel, blocked))
        })
        .unwrap();
    assert!(cancel.wait().unwrap().success());
    assert!(
        blocked,
        "cancelling a queued round waits for the lock dispatch holds"
    );
    assert_eq!(
        fixture
            .paths(&cancelled)
            .read_exit()
            .unwrap()
            .unwrap()
            .status,
        130
    );

    let replacement_brief = fixture.root.join("replacement.md");
    fs::write(&replacement_brief, "replacement\n").unwrap();
    let dispatched_paths = fixture.paths(&dispatched);
    let supersede = parent_paths
        .with_queue_lock(|| {
            let supersede = fixture
                .command("fast")
                .args(["resume", &parent, "--supersedes", &dispatched, "--brief"])
                .arg(&replacement_brief)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            thread::sleep(Duration::from_millis(500));
            // The keeper flips a round out of awaiting-context while it holds
            // this lock to dispatch it.
            set_lifecycle_state(&dispatched_paths, WorkerLifecycleState::Created);
            Ok(supersede)
        })
        .unwrap();
    let output = supersede.wait_with_output().unwrap();
    set_lifecycle_state(&dispatched_paths, WorkerLifecycleState::AwaitingContext);
    assert!(
        !output.status.success(),
        "a dispatched round cannot be superseded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("only a queued follow-up"));
    assert_eq!(
        dispatched_paths
            .read_follow_up()
            .unwrap()
            .unwrap()
            .superseded_by,
        None
    );
}

#[test]
fn computer_use_follow_up_to_a_terminal_parent_queues_behind_a_running_sibling() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("fast", 30, 5);
    assert_eq!(fixture.wait(&parent, 5).status.code(), Some(0));

    let running_brief = fixture.root.join("running.md");
    fs::write(&running_brief, "running sibling\n").unwrap();
    let running_output = fixture
        .command("loop")
        .args(["resume", &parent, "--brief"])
        .arg(&running_brief)
        .output()
        .unwrap();
    let running = fixture.adopt_handle(running_output);
    let started = Instant::now() + Duration::from_secs(10);
    while fixture
        .paths(&running)
        .read_meta()
        .unwrap()
        .first_artifact
        .is_none()
    {
        assert!(Instant::now() < started, "the first follow-up never ran");
        thread::sleep(Duration::from_millis(20));
    }

    let next = queue_behind(&mut fixture, &parent, "next");
    let next_paths = fixture.paths(&next);
    assert_eq!(
        next_paths.read_meta().unwrap().lifecycle.unwrap().state,
        WorkerLifecycleState::AwaitingContext,
        "the second follow-up waits for the running one"
    );
    thread::sleep(Duration::from_millis(200));
    assert!(next_paths.read_exit().unwrap().is_none());

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &running])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    assert_eq!(fixture.wait(&next, 10).status.code(), Some(0));
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 3, "{calls}");
}

#[test]
fn computer_use_queue_supersession_skips_old_intent_in_order() {
    let mut fixture = ComputerUseFixture::new();
    let parent = fixture.launch("loop", 30, 5);
    let first_brief = fixture.root.join("first-queued.md");
    let second_brief = fixture.root.join("second-queued.md");
    fs::write(&first_brief, "first queued intent\n").unwrap();
    fs::write(&second_brief, "second queued intent\n").unwrap();

    let first_output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&first_brief)
        .output()
        .unwrap();
    assert!(first_output.status.success());
    let first = String::from_utf8(first_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(first.clone());

    let second_output = fixture
        .command("fast")
        .args(["resume", &parent, "--brief"])
        .arg(&second_brief)
        .args(["--supersedes", &first])
        .output()
        .unwrap();
    assert!(
        second_output.status.success(),
        "{}",
        String::from_utf8_lossy(&second_output.stderr)
    );
    let second = String::from_utf8(second_output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.handles.push(second.clone());

    let cancel = fixture
        .command("ignored")
        .args(["cancel", &parent])
        .output()
        .unwrap();
    assert!(cancel.status.success());
    assert_eq!(fixture.wait(&first, 5).status.code(), Some(0));
    assert_eq!(fixture.wait(&second, 5).status.code(), Some(0));
    let first_exit = fixture.paths(&first).read_exit().unwrap().unwrap();
    assert!(first_exit.reason.unwrap().starts_with("superseded:"));
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 2);
    let worker_log = fs::read_to_string(fixture.state.join("worker.log")).unwrap();
    assert!(!worker_log.contains("first queued intent"));
    assert!(worker_log.contains("second queued intent"));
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
fn computer_use_releases_cu_session_on_every_terminal_path() {
    let mut fixture = ComputerUseFixture::new();
    let complete = fixture.launch("fast", 5, 2);
    assert_eq!(fixture.wait(&complete, 5).status.code(), Some(0));
    let model_failure = fixture.launch("fail", 5, 2);
    assert_eq!(fixture.wait(&model_failure, 5).status.code(), Some(7));
    let first_output_timeout = fixture.launch("silent", 5, 1);
    assert_eq!(
        fixture.wait(&first_output_timeout, 5).status.code(),
        Some(137)
    );
    let task_timeout = fixture.launch("loop", 1, 5);
    assert_eq!(fixture.wait(&task_timeout, 5).status.code(), Some(137));

    let cancelled = fixture.launch("loop", 30, 5);
    let cancel = fixture
        .command("ignored")
        .args(["cancel", &cancelled])
        .output()
        .unwrap();
    assert!(cancel.status.success());

    fs::remove_file(fixture.bin.join("pi")).unwrap();
    let startup = fixture.launch_output("fast", 5, 2);
    assert!(!startup.status.success());
    assert!(String::from_utf8_lossy(&startup.stderr).contains("failed-startup"));

    for _ in 0..100 {
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .list_paths()
            .unwrap();
        if paths.iter().all(|paths| {
            paths
                .read_meta()
                .ok()
                .and_then(|meta| meta.lifecycle)
                .is_some_and(|lifecycle| {
                    lifecycle.cu_reservation_cleanup != Some(WorkerCleanupState::Pending)
                })
        }) {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert_eq!(calls.matches("session begin").count(), 6);
    assert_eq!(calls.matches("session end").count(), 6);
    assert!(!fs::read_to_string(fixture.state.join("reservations"))
        .unwrap()
        .contains("fake-cu"));

    for paths in RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
    {
        let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
        assert_eq!(
            lifecycle.cu_reservation_cleanup,
            Some(WorkerCleanupState::Complete),
            "{} did not retain complete CU cleanup",
            paths.handle
        );
    }
}

#[test]
fn computer_use_reservation_unavailability_is_typed_and_abort_is_preserved() {
    let mut fixture = ComputerUseFixture::new();
    let abort = fixture.root.join("runtime/abort");
    fs::create_dir_all(abort.parent().unwrap()).unwrap();
    fs::write(&abort, "user-aborted\n").unwrap();

    let unavailable = fixture.launch_output_with_cu_mode("fast", "acquire-fails", 5, 2);
    assert!(!unavailable.status.success());
    let unavailable_paths = RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let unavailable_meta = unavailable_paths.read_meta().unwrap();
    let unavailable_lifecycle = unavailable_meta.lifecycle.unwrap();
    assert_eq!(
        unavailable_lifecycle.termination_reason,
        Some(WorkerTerminationReason::ReservationUnavailable)
    );
    assert_eq!(
        unavailable_lifecycle.cu_reservation_cleanup,
        Some(WorkerCleanupState::Uncertain)
    );
    assert!(unavailable_paths
        .read_exit()
        .unwrap()
        .unwrap()
        .reason
        .unwrap()
        .starts_with("reservation-unavailable:"));

    let completed = fixture.launch("fast", 5, 2);
    assert_eq!(fixture.wait(&completed, 5).status.code(), Some(0));
    assert!(
        abort.is_file(),
        "CU cleanup must not clear the user abort flag"
    );
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert!(!calls.contains("abort"));
}

#[test]
fn computer_use_release_unavailability_is_visible_and_uncertain() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch_with_cu_mode("fast", "release-fails", 5, 2);
    assert_eq!(
        fixture
            .wait_with_cu_mode(&handle, "release-fails", 5)
            .status
            .code(),
        Some(0)
    );

    let paths = fixture.paths(&handle);
    for _ in 0..100 {
        if paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .cu_reservation_cleanup
            == Some(WorkerCleanupState::Uncertain)
        {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let meta = paths.read_meta().unwrap();
    let lifecycle = meta.lifecycle.unwrap();
    assert_eq!(
        lifecycle.cu_reservation_cleanup,
        Some(WorkerCleanupState::Uncertain)
    );
    let exit = paths.read_exit().unwrap().unwrap();
    assert!(exit
        .reason
        .unwrap()
        .contains("cu-reservation-cleanup-uncertain: reservation-unavailable"));
    assert!(fs::read_to_string(fixture.state.join("cu.log"))
        .unwrap()
        .contains("session end --session fake-cu-1 --json"));
}

#[test]
fn computer_use_pending_reservation_after_exit_is_reconciled() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("fast", 5, 2);
    assert_eq!(fixture.wait(&handle, 5).status.code(), Some(0));
    let paths = fixture.paths(&handle);
    paths
        .modify_meta(|meta| {
            meta.lifecycle.as_mut().unwrap().cu_reservation_cleanup =
                Some(WorkerCleanupState::Pending);
        })
        .unwrap();

    let waited = fixture.wait(&handle, 5);
    assert!(waited.status.code().is_some(), "{waited:?}");
    assert_eq!(
        paths
            .read_meta()
            .unwrap()
            .lifecycle
            .unwrap()
            .cu_reservation_cleanup,
        Some(WorkerCleanupState::Complete)
    );
}

const ISOLATED_STALE_RESERVATION: &str =
    "isolated_stale_reservation_with_an_unreaped_supervisor_refuses_to_end_another_owner";

/// Claim: the first status after a computer-use supervisor dies reconciles the
/// run and refuses to end a reservation another owner holds, even while the
/// dead supervisor is a zombie its reaper has not collected.
/// Rejects: a zombie supervisor taken for a live one, which leaves the run
/// unreconciled and reports no stale session.
#[test]
fn computer_use_stale_reservation_refuses_to_end_another_owner() {
    run_isolated(ISOLATED_STALE_RESERVATION);
}

/// The isolated half of the stale-reservation test; see
/// [`hold_orphans_as_zombies`].
#[test]
#[ignore]
fn isolated_stale_reservation_with_an_unreaped_supervisor_refuses_to_end_another_owner() {
    hold_orphans_as_zombies();
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 30, 5);
    let paths = fixture.paths(&handle);
    let supervisor_pid = paths
        .read_meta()
        .unwrap()
        .lifecycle
        .as_ref()
        .unwrap()
        .supervisor_pid
        .unwrap();
    assert!(Command::new("kill")
        .args(["-KILL", &supervisor_pid.to_string()])
        .status()
        .unwrap()
        .success());
    // The supervisor writes no record once it is a zombie.
    await_zombies(|| vec![supervisor_pid]);

    let reservations = fixture.state.join("reservations");
    let mut state = fs::read_to_string(&reservations).unwrap();
    state.push_str("foreign-cu-1|1|other-owner\n");
    fs::write(&reservations, state).unwrap();
    paths
        .modify_meta(|meta| {
            let lifecycle = meta.lifecycle.as_mut().unwrap();
            lifecycle.cu_session_id = Some("foreign-cu-1".to_owned());
        })
        .unwrap();

    let waited = fixture.wait(&handle, 5);
    assert!(waited.status.code().is_some(), "{waited:?}");
    let output = fixture
        .command("ignored")
        .env("FAKE_CU_KEEP_DEAD", "1")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("stale-session"), "{stdout}");
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert_eq!(
        lifecycle.cu_reservation_cleanup,
        Some(WorkerCleanupState::Uncertain)
    );
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert!(!calls.contains("session end --session foreign-cu-1 --json"));
    assert!(fs::read_to_string(&reservations)
        .unwrap()
        .contains("foreign-cu-1|1|other-owner"));
}

#[test]
fn computer_use_first_output_timeout_and_model_failure_are_distinct() {
    let mut fixture = ComputerUseFixture::new();
    let silent = fixture.launch("silent", 5, 1);
    let silent_wait = fixture.wait(&silent, 15);
    assert_eq!(silent_wait.status.code(), Some(137));
    let silent_meta = fixture.paths(&silent).read_meta().unwrap();
    let silent_lifecycle = silent_meta.lifecycle.unwrap();
    assert_eq!(
        silent_lifecycle.termination_reason,
        Some(WorkerTerminationReason::FirstOutputTimeout)
    );
    assert_eq!(silent_lifecycle.outcome, Some(WorkerOutcome::None));

    let failed = fixture.launch("fail", 5, 2);
    let failed_wait = fixture.wait(&failed, 15);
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
    let kinds: Vec<_> = agent_delegate::events::read(&paths)
        .unwrap()
        .into_iter()
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        kinds.iter().filter(|kind| *kind == "launch-failed").count(),
        1
    );
}

#[test]
fn computer_use_stale_process_identity_refuses_to_kill() {
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 30, 5);
    let paths = fixture.paths(&handle);
    let recorded_start = paths
        .read_meta()
        .unwrap()
        .lifecycle
        .unwrap()
        .child_start_time_ticks
        .unwrap();
    let stale_start = recorded_start.saturating_add(1);
    paths
        .modify_meta(|meta| {
            meta.lifecycle.as_mut().unwrap().child_start_time_ticks = Some(stale_start);
        })
        .unwrap();
    let output = fixture
        .command("ignored")
        .args(["cancel", &handle, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let outcome: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(outcome["outcome"], "rejected");
    assert!(paths.read_exit().unwrap().is_none());
    paths
        .modify_meta(|meta| {
            meta.lifecycle.as_mut().unwrap().child_start_time_ticks = Some(recorded_start)
        })
        .unwrap();
    assert!(fixture
        .command("ignored")
        .args(["cancel", &handle])
        .status()
        .unwrap()
        .success());
}

const ISOLATED_SUPERVISOR_CRASH: &str =
    "isolated_supervisor_crash_with_unreaped_processes_has_complete_cleanup";

/// Claim: the first status after a computer-use supervisor dies reports the
/// supervisor crash with complete cleanup once its backend has exited, even
/// while the supervisor and the backend's process group are zombies their
/// reaper has not collected.
/// Rejects: a zombie supervisor taken for a live one, and zombie group
/// members taken for live processes of an unknown owner, whose cleanup is
/// recorded as uncertain for good.
#[test]
fn computer_use_supervisor_crash_is_reconciled_without_process_listing() {
    run_isolated(ISOLATED_SUPERVISOR_CRASH);
}

/// The isolated half of the supervisor-crash test; see
/// [`hold_orphans_as_zombies`].
#[test]
#[ignore]
fn isolated_supervisor_crash_with_unreaped_processes_has_complete_cleanup() {
    hold_orphans_as_zombies();
    let mut fixture = ComputerUseFixture::new();
    let handle = fixture.launch("loop", 30, 5);
    let paths = fixture.paths(&handle);
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    let supervisor_pid = lifecycle.supervisor_pid.unwrap();
    let group = lifecycle.process_group_id.unwrap();
    assert!(Command::new("kill")
        .args(["-KILL", &supervisor_pid.to_string()])
        .status()
        .unwrap()
        .success());
    // The backend dies with its parent; its shell's last `sleep` outlives it
    // briefly.
    await_zombies(|| {
        let mut pids = process_group(group);
        pids.push(supervisor_pid);
        pids
    });

    let waited = fixture.wait(&handle, 5);
    assert!(waited.status.code().is_some(), "{waited:?}");
    let output = fixture
        .command("ignored")
        .env("FAKE_CU_KEEP_DEAD", "1")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("supervisor-crash"), "{stdout}");
    let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::SupervisorCrash)
    );
    assert_eq!(lifecycle.cleanup, WorkerCleanupState::Complete);
    let calls = fs::read_to_string(fixture.state.join("cu.log")).unwrap();
    assert!(calls.contains("session end --session fake-cu-1 --json"));
}

/// Run `name`, an ignored test, alone in a child test process.
fn run_isolated(name: &str) {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            name,
            "--nocapture",
            "--test-threads=1",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "isolated {name} failed:\nstdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Make this process the reaper of its orphaned descendants and never wait
/// for them, so a dead supervisor and its backend's processes stay zombies.
/// A loaded host's user manager leaves them so for as long as it takes to be
/// scheduled. The flag is process-wide, so only an isolated test sets it.
fn hold_orphans_as_zombies() {
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0,
        "{}",
        std::io::Error::last_os_error()
    );
}

/// Each process's state and process group, from `/proc/<pid>/stat`.
fn process_stat(pid: u32) -> Option<(String, i32)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    let state = fields.next()?.to_owned();
    let group = fields.nth(1)?.parse().ok()?;
    Some((state, group))
}

fn process_group(group: i32) -> Vec<u32> {
    fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .filter(|pid| process_stat(*pid).is_some_and(|(_, member)| member == group))
        .collect()
}

/// Wait until every process `pids` names exists only as a zombie.
fn await_zombies(pids: impl Fn() -> Vec<u32>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let states: Vec<_> = pids()
            .into_iter()
            .map(|pid| (pid, process_stat(pid).map(|(state, _)| state)))
            .collect();
        if states
            .iter()
            .all(|(_, state)| state.as_deref() == Some("Z"))
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "processes did not exit: {states:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn computer_use_playground_startup_failure_is_typed_and_retained_in_status() {
    let fixture = ComputerUseFixture::new();
    let output = fixture.launch_playground_output("fast", "startup-fails", false);
    assert!(!output.status.success());
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let meta = paths.read_meta().unwrap();
    let lifecycle = meta.lifecycle.unwrap();
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::PlaygroundStartupFailed)
    );
    let playground = lifecycle.playground.unwrap();
    assert_eq!(playground.state, PlaygroundState::Failed);
    assert_eq!(playground.cleanup, WorkerCleanupState::Complete);
    assert!(playground.error.unwrap().contains("playground"));
    let exit = paths.read_exit().unwrap().unwrap();
    assert!(exit
        .reason
        .unwrap()
        .starts_with("playground-startup-failed:"));
    assert!(fs::read_to_string(fixture.state.join("cu.log"))
        .unwrap()
        .contains("playground --json --port 0"));
}

#[test]
fn computer_use_playground_readiness_failure_is_separate_from_startup() {
    let fixture = ComputerUseFixture::new();
    let output = fixture.launch_playground_output("fast", "announce", false);
    assert!(!output.status.success());
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .list_paths()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let meta = paths.read_meta().unwrap();
    let lifecycle = meta.lifecycle.unwrap();
    assert_eq!(
        lifecycle.termination_reason,
        Some(WorkerTerminationReason::PlaygroundReadinessFailed)
    );
    let playground = lifecycle.playground.unwrap();
    assert_eq!(playground.state, PlaygroundState::Failed);
    assert_eq!(playground.cleanup, WorkerCleanupState::Complete);
    assert_eq!(playground.url.as_deref(), Some("http://127.0.0.1:43123/"));
    assert!(playground.error.unwrap().contains("readiness"));
    let status = fixture
        .command("ignored")
        .args(["status", paths.handle.as_str()])
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_text = String::from_utf8_lossy(&status.stdout);
    assert!(status_text.contains("playground=failed"));
    assert!(status_text.contains("playground-url=http://127.0.0.1:43123/"));
}

fn fake_codex_for_watch(fixture: &StoreFixture) -> PathBuf {
    let bin = fixture.root.join("watch-bin");
    fs::create_dir_all(&bin).unwrap();
    let codex = bin.join("codex");
    executable::write_executable(
        &codex,
        r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$WATCH_CODEX_CALLS"
if [ "$1" = queue ] && [ "$2" = --help ]; then
  if [ "$WATCH_QUEUE_UNSUPPORTED" = 1 ]; then
    printf '%s\n' 'legacy codex queue has no thread target'
    exit 0
  fi
  printf '%s\n' 'Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>'
  exit 0
fi
if [ "$1" = queue ]; then
  if [ "$WATCH_QUEUE_FAIL" = 1 ]; then
    exit 9
  fi
  printf '%s\n' 'queued message id=fixture'
  exit 0
fi
exit 2
"#,
    );

    bin
}

fn write_codex_native_session(fixture: &StoreFixture, session_id: &str) -> PathBuf {
    let safe_id = session_id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    let path = fixture
        .root
        .join("codex-home/sessions/2026/09/24")
        .join(format!("rollout-2026-09-24T12-00-00-000Z-{safe_id}.jsonl"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let record = serde_json::json!({
        "type": "session_meta",
        "payload": {"id": session_id}
    });
    fs::write(&path, format!("{record}\n")).unwrap();
    path
}

fn write_claude_native_session(fixture: &StoreFixture, session_id: &str) {
    let path = fixture
        .root
        .join("claude-config/projects/project")
        .join(format!("{session_id}.jsonl"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        path,
        format!("{}\n", serde_json::json!({"sessionId": session_id})),
    )
    .unwrap();
}

fn write_pi_native_session(fixture: &StoreFixture, session_id: &str) {
    let path = fixture
        .root
        .join("pi-sessions")
        .join(format!("2026-09-24T12-00-00-000Z_{session_id}.jsonl"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        path,
        format!(
            "{}\n",
            serde_json::json!({"type": "session", "id": session_id})
        ),
    )
    .unwrap();
}

fn write_opencode_native_session(fixture: &StoreFixture, bin: &Path, session_id: &str) {
    let data = fixture.root.join("xdg-data/opencode");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("opencode-next.db"), b"SQLite format 3\0").unwrap();
    let opencode = bin.join("opencode2");
    executable::write_executable(&opencode, format!(
            "#!/bin/sh\nset -eu\ncase \"$4\" in\n  '/api/session?order=desc&limit=1000') printf '%s\\n' '{{\"data\":[{{\"id\":\"{session_id}\"}}]}}' ;;\n  '/api/session/{session_id}') printf '%s\\n' '{{\"data\":{{\"id\":\"{session_id}\"}}}}' ;;\n  *) printf '%s\\n' '{{\"data\":null}}' ;;\nesac\n"
        ));
}

fn watch_command_unseeded(
    fixture: &StoreFixture,
    bin: &Path,
    calls: &Path,
    handle: &str,
    session_query: &str,
    queue_fail: bool,
    rearm: bool,
) -> Command {
    let mut path = OsString::from(bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    let mut command = fixture.command();
    command
        .env("PATH", path)
        .env("HOME", fixture.root.join("isolated-home"))
        .env("CLAUDE_CONFIG_DIR", fixture.root.join("claude-config"))
        .env("CODEX_HOME", fixture.root.join("codex-home"))
        .env(
            "PI_CODING_AGENT_SESSION_DIR",
            fixture.root.join("pi-sessions"),
        )
        .env("XDG_DATA_HOME", fixture.root.join("xdg-data"))
        .env("WATCH_CODEX_CALLS", calls)
        .env("WATCH_QUEUE_FAIL", if queue_fail { "1" } else { "0" })
        .env("WATCH_QUEUE_UNSUPPORTED", "0")
        .args(["watch", handle, "--notify", session_query]);
    if rearm {
        command.arg("--rearm");
    }
    command
}

fn watch_command(
    fixture: &StoreFixture,
    bin: &Path,
    calls: &Path,
    handle: &str,
    session_id: &str,
    queue_fail: bool,
    rearm: bool,
) -> Command {
    write_codex_native_session(fixture, session_id);
    watch_command_unseeded(fixture, bin, calls, handle, session_id, queue_fail, rearm)
}

fn wait_for_watch(paths: &RunPaths) -> agent_delegate::CompletionWatch {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Some(watch) = paths.read_completion_watch().unwrap() {
            if matches!(
                watch.state,
                CompletionWatchState::Queued | CompletionWatchState::Failed
            ) {
                return watch;
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("completion watcher did not record a terminal notification state");
}

fn queue_call_count(calls: &Path) -> usize {
    fs::read_to_string(calls)
        .unwrap_or_default()
        .lines()
        .filter(|line| line.starts_with("queue --thread "))
        .count()
}

fn arm_live_watch(
    fixture: &StoreFixture,
    label: &str,
    thread: &str,
) -> (RunPaths, PathBuf, PathBuf) {
    let paths = fixture.record(label, Utc::now());
    let bin = fake_codex_for_watch(fixture);
    let calls = fixture.root.join(format!("{label}-codex-calls"));
    let output = watch_command(fixture, &bin, &calls, &paths.handle, thread, false, false)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let watch = paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(watch.state, CompletionWatchState::Armed);
    assert!(watch.watcher_pid.is_some());
    assert!(watch.watcher_boot_id.is_some());
    assert!(watch.watcher_start_time_ticks.is_some());
    (paths, bin, calls)
}

fn arm_direct_live_watch(
    fixture: &StoreFixture,
    label: &str,
    thread: &str,
) -> (RunPaths, std::process::Child) {
    let paths = fixture.record(label, Utc::now());
    let bin = fake_codex_for_watch(fixture);
    let calls = fixture.root.join(format!("{label}-direct-codex-calls"));
    let initial_watch = armed_watch(&paths, thread, 1);
    write_watch(&paths, &initial_watch);
    let mut path = OsString::from(&bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    let child = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .env("PATH", path)
        .env("WATCH_CODEX_CALLS", calls)
        .env("WATCH_QUEUE_FAIL", "0")
        .env("WATCH_QUEUE_UNSUPPORTED", "0")
        .args([
            "__watch",
            "--run-dir",
            paths.dir.to_str().unwrap(),
            "--attempt",
            "1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let marker_path = paths.dir.join(".watch.ready");
    let mut marker = None;
    for _ in 0..200 {
        if let Ok(published) = fs::read_to_string(&marker_path) {
            if let Ok(published) = serde_json::from_str::<serde_json::Value>(&published) {
                if published["state"] == "ready" {
                    marker = Some(published);
                    break;
                }
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    let marker = marker.expect("direct watcher published readiness");
    let mut watch = initial_watch;
    watch.watcher_pid = marker["watcher_pid"].as_u64().map(|pid| pid as u32);
    watch.watcher_boot_id = marker["watcher_boot_id"].as_str().map(str::to_owned);
    watch.watcher_start_time_ticks = marker["watcher_start_time_ticks"].as_u64();
    write_watch(&paths, &watch);
    assert_eq!(watch.watcher_pid, Some(child.id()));
    (paths, child)
}

fn finish_direct_live_watch(paths: &RunPaths, child: &mut std::process::Child, status: i32) {
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let watch = wait_for_watch(paths);
    assert_eq!(watch.state, CompletionWatchState::Queued);
    child.wait().unwrap();
}

fn finish_live_watch(paths: &RunPaths, status: i32) {
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let watch = wait_for_watch(paths);
    assert!(matches!(
        watch.state,
        CompletionWatchState::Queued | CompletionWatchState::Failed
    ));
}

fn write_watch(paths: &RunPaths, watch: &agent_delegate::CompletionWatch) {
    let pending = paths.completion_watch.with_extension("pending");
    fs::write(
        &pending,
        serde_json::to_vec(watch).expect("serialize completion watch fixture"),
    )
    .unwrap();
    fs::rename(pending, &paths.completion_watch).unwrap();
}

fn armed_watch(
    paths: &RunPaths,
    session_id: &str,
    attempt: u32,
) -> agent_delegate::CompletionWatch {
    agent_delegate::CompletionWatch {
        version: agent_delegate::COMPLETION_WATCH_VERSION,
        handle: paths.handle.clone(),
        notify_target: agent_delegate::NotificationTarget {
            session_id: session_id.to_owned(),
            harness: "codex".to_owned(),
        },
        state: CompletionWatchState::Armed,
        armed_at: Utc::now(),
        watcher_pid: None,
        watcher_boot_id: None,
        watcher_start_time_ticks: None,
        terminal_status: None,
        terminal_end_timestamp: None,
        queued_at: None,
        error: None,
        attempt,
        delivery_uncertain: false,
    }
}

/// Read the single-character process state from `/proc`, when the process
/// still exists.
fn process_state(pid: u32) -> Option<char> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, fields) = stat.rsplit_once(')')?;
    fields.split_whitespace().next()?.chars().next()
}

/// Spawn one detached watcher stopped before its first instruction, so a test
/// can record a failed startup before the delayed child acknowledges it.
fn spawn_stopped_watcher(paths: &RunPaths) -> std::process::Child {
    let mut child = Command::new("/bin/sh")
        .arg("-c")
        .arg("kill -STOP $$; exec \"$0\" \"$@\"")
        .arg(env!("CARGO_BIN_EXE_agent-delegate"))
        .args([
            "__watch",
            "--run-dir",
            paths.dir.to_str().unwrap(),
            "--attempt",
            "1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stopped = false;
    for _ in 0..200 {
        if process_state(child.id()) == Some('T') {
            stopped = true;
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    if !stopped {
        let _ = child.kill();
        let _ = child.wait();
        panic!("fixture watcher did not stop before its first instruction");
    }
    child
}

/// Record failed startup for one attempt the way the foreground arm does when
/// its readiness deadline expires.
fn record_failed_startup(paths: &RunPaths, attempt: u32, detail: &str) {
    agent_delegate::revoke_completion_watch_attempt(paths, attempt, detail).unwrap();
}

/// Release a stopped fixture watcher and report whether it exited in time.
fn release_and_await_exit(child: &mut std::process::Child, bound: Duration) -> bool {
    assert_eq!(
        unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGCONT) },
        0
    );
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    if child.try_wait().unwrap().is_some() {
        return true;
    }
    let _ = child.kill();
    let _ = child.wait();
    false
}

#[test]
fn the_map_and_the_completion_topic_teach_the_completion_workflow() {
    let map = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .output()
        .unwrap();
    assert!(map.status.success());
    let map = String::from_utf8(map.stdout).unwrap();
    assert!(map.contains("agent-delegate follow HANDLE --consumer NAME"));
    assert!(map.contains("Yield your turn"));
    assert!(map.contains("Topics: completion follow"));
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["guide", "completion"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let guide = String::from_utf8(output.stdout).unwrap();
    assert!(guide.contains("agent-delegate watch <HANDLE> --notify <SESSION-ID>"));
    assert!(guide.contains("Yield the supervising turn"));
    assert!(guide.contains("agent-delegate wait <HANDLE>"));
    assert!(guide.contains("queued means Codex accepted"));
}

#[test]
fn wait_refuses_a_live_watch_for_this_thread_with_typed_stderr() {
    let fixture = StoreFixture::new();
    let thread = "wait-refusal-thread";
    let (paths, mut watcher) = arm_direct_live_watch(&fixture, "wait-refusal", thread);

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(
        output.stdout.is_empty(),
        "refusal must not print a final report"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines: Vec<&str> = stderr.lines().collect();
    assert_eq!(lines.len(), 5);
    assert_eq!(
        lines[0],
        format!(
            "wait refused [completion-watch-active]: run {} is unfinished; watch attempt 1 is live and targets this Codex session {}.",
            paths.handle, thread
        )
    );
    assert_eq!(
        lines[1],
        "End this turn and await the completion notification. Do not poll wait or status for this run. Notification delivery is unverified."
    );
    assert_eq!(
        lines[2],
        format!(
            "For deliberate blocking or recovery, use: agent-delegate wait {} --allow-watched-wait --reason '<reason>'",
            paths.handle
        )
    );
    assert_eq!(
        lines[3],
        "This refusal does not stop the child or disarm the completion watch."
    );
    let refusal: serde_json::Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    assert_eq!(refusal["schema"], "agent-delegate-wait-refusal/2");
    assert_eq!(refusal["kind"], "completion-watch-active");
    assert_eq!(refusal["handle"], paths.handle);
    assert_eq!(refusal["notify_target"]["harness"], "codex");
    assert_eq!(refusal["notify_target"]["session_id"], thread);
    assert_eq!(refusal["attempt"], 1);
    assert!(refusal["child_status"].is_null());
    assert_eq!(refusal["override"], "--allow-watched-wait");
    assert!(paths.read_exit().unwrap().is_none());

    finish_direct_live_watch(&paths, &mut watcher, 0);
}

#[test]
fn wait_guard_matches_harness_and_canonical_session_id() {
    let fixture = StoreFixture::new();
    let session_id = "shared-current-session";
    let (paths, mut watcher) = arm_direct_live_watch(&fixture, "noncodex-guard", session_id);
    let mut watch = paths.read_completion_watch().unwrap().unwrap();
    watch.notify_target.harness = "future-harness".to_owned();
    write_watch(&paths, &watch);

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", session_id)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));

    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let failed = wait_for_watch(&paths);
    assert_eq!(failed.state, CompletionWatchState::Failed);
    assert!(failed
        .error
        .as_deref()
        .is_some_and(|error| error.contains("unsupported for native harness")));
    assert_eq!(
        queue_call_count(&fixture.root.join("noncodex-guard-direct-codex-calls")),
        0
    );
    watcher.wait().unwrap();
}

#[test]
fn wait_does_not_refuse_when_the_caller_is_absent_or_different() {
    let fixture = StoreFixture::new();
    let (absent, _bin, _calls) = arm_live_watch(&fixture, "missing-caller", "target-thread");
    let output = fixture
        .command()
        .env_remove("CODEX_THREAD_ID")
        .args(["wait", &absent.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_live_watch(&absent, 0);

    let (different, _bin, _calls) = arm_live_watch(&fixture, "different-caller", "target-thread");
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", "other-thread")
        .args(["wait", &different.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_live_watch(&different, 0);
}

#[test]
fn wait_collects_a_terminal_run_even_when_a_watch_targets_this_thread() {
    let fixture = StoreFixture::new();
    let thread = "terminal-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "terminal-watch", thread);
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 3,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    assert!(String::from_utf8_lossy(&output.stdout).contains("full log:"));
    let _ = wait_for_watch(&paths);
}

#[test]
fn wait_preserves_startup_stall_before_a_live_watch_refusal() {
    let fixture = StoreFixture::new();
    let thread = "startup-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "startup-watch", thread);
    paths
        .modify_meta(|meta| meta.first_artifact = None)
        .unwrap();
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--first-output-timeout", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(125));
    assert!(String::from_utf8_lossy(&output.stderr).contains("first-artifact stall"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_preserves_a_due_timeout_before_a_live_watch_refusal() {
    let fixture = StoreFixture::new();
    let thread = "timeout-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "timeout-watch", thread);
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_follow_does_not_override_a_live_watch_refusal() {
    let fixture = StoreFixture::new();
    let thread = "follow-thread";
    let (paths, mut watcher) = arm_direct_live_watch(&fixture, "follow-watch", thread);
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--follow", "--timeout", "5"])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_direct_live_watch(&paths, &mut watcher, 0);
}

#[test]
fn allow_watched_wait_requires_reason_and_keeps_synchronous_timeout() {
    let fixture = StoreFixture::new();
    let thread = "override-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "override-watch", thread);
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args([
            "wait",
            &paths.handle,
            "--allow-watched-wait",
            "--reason",
            "operator needs a synchronous result",
            "--timeout",
            "1",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("wait override [allow-watched-wait]: operator needs a synchronous result")
    );
    assert!(!stderr.contains("completion-watch-active"));

    let missing_reason = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--allow-watched-wait",
            "--timeout",
            "0",
        ])
        .output()
        .unwrap();
    assert!(!missing_reason.status.success());
    assert!(String::from_utf8_lossy(&missing_reason.stderr).contains("reason"));

    let blank_reason = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--allow-watched-wait",
            "--reason",
            "   ",
            "--timeout",
            "0",
        ])
        .output()
        .unwrap();
    assert!(!blank_reason.status.success());
    assert!(String::from_utf8_lossy(&blank_reason.stderr).contains("nonblank"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_does_not_confuse_a_child_status_three_with_a_watch_refusal() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("child-status-three", Utc::now());
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 3,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let output = fixture
        .command()
        .args(["wait", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("agent-delegate-wait-refusal/2"));
    assert!(String::from_utf8_lossy(&output.stdout).contains("full log:"));
}

#[test]
fn wait_does_not_refuse_before_the_first_artifact_is_observed() {
    let fixture = StoreFixture::new();
    let thread = "pending-start-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "pending-start", thread);
    paths
        .modify_meta(|meta| meta.first_artifact = None)
        .unwrap();
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("completion-watch-active"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_reports_uncertain_watch_identity_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "uncertain-watch-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "uncertain-watch", thread);
    let mut watch = paths.read_completion_watch().unwrap().unwrap();
    watch.watcher_boot_id = None;
    write_watch(&paths, &watch);
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("boot id"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_reports_mismatched_watch_identity_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "mismatched-watch-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "mismatched-watch", thread);
    let mut watch = paths.read_completion_watch().unwrap().unwrap();
    watch.watcher_start_time_ticks = Some(watch.watcher_start_time_ticks.unwrap() + 1);
    write_watch(&paths, &watch);
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("start-time ticks"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_reports_a_live_but_wrong_process_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "wrong-process-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "wrong-process", thread);
    let pid = std::process::id();
    let stat = fs::read_to_string("/proc/self/stat").unwrap();
    let (_, fields) = stat.rsplit_once(')').unwrap();
    let start_time_ticks: u64 = fields.split_whitespace().nth(19).unwrap().parse().unwrap();
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap()
        .trim()
        .to_owned();
    let mut watch = paths.read_completion_watch().unwrap().unwrap();
    watch.watcher_pid = Some(pid);
    watch.watcher_boot_id = Some(boot_id.clone());
    watch.watcher_start_time_ticks = Some(start_time_ticks);
    write_watch(&paths, &watch);
    let marker_path = paths.dir.join(".watch.ready");
    let mut marker: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&marker_path).unwrap()).unwrap();
    marker["watcher_pid"] = serde_json::json!(pid);
    marker["watcher_boot_id"] = serde_json::json!(boot_id);
    marker["watcher_start_time_ticks"] = serde_json::json!(start_time_ticks);
    fs::write(&marker_path, serde_json::to_vec(&marker).unwrap()).unwrap();

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("watcher pid"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_reports_a_dead_watcher_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "dead-watch-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "dead-watch", thread);
    let pid = paths
        .read_completion_watch()
        .unwrap()
        .unwrap()
        .watcher_pid
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) }, 0);
    thread::sleep(Duration::from_millis(50));
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("no longer present") || stderr.contains("dead"));
}

#[test]
fn wait_reports_a_stopped_watcher_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "stopped-watch-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "stopped-watch", thread);
    let pid = paths
        .read_completion_watch()
        .unwrap()
        .unwrap()
        .watcher_pid
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) }, 0);
    thread::sleep(Duration::from_millis(50));
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("stopped"));
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGCONT) }, 0);
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) }, 0);
}

#[test]
fn wait_reports_a_ready_marker_from_another_attempt_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "marker-attempt-thread";
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "marker-attempt", thread);
    let marker_path = paths.dir.join(".watch.ready");
    let mut marker: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&marker_path).unwrap()).unwrap();
    marker["attempt"] = serde_json::json!(99);
    fs::write(&marker_path, serde_json::to_vec(&marker).unwrap()).unwrap();
    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("attempt"));
    finish_live_watch(&paths, 0);
}

#[test]
fn wait_reports_a_zombie_watcher_without_refusing() {
    let fixture = StoreFixture::new();
    let thread = "zombie-watch-thread";
    let paths = fixture.record("zombie-watch", Utc::now());
    let initial_watch = agent_delegate::CompletionWatch {
        version: agent_delegate::COMPLETION_WATCH_VERSION,
        handle: paths.handle.clone(),
        notify_target: agent_delegate::NotificationTarget {
            session_id: thread.to_owned(),
            harness: "codex".to_owned(),
        },
        state: CompletionWatchState::Armed,
        armed_at: Utc::now(),
        watcher_pid: None,
        watcher_boot_id: None,
        watcher_start_time_ticks: None,
        terminal_status: None,
        terminal_end_timestamp: None,
        queued_at: None,
        error: None,
        attempt: 1,
        delivery_uncertain: false,
    };
    write_watch(&paths, &initial_watch);
    let mut child = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args([
            "__watch",
            "--run-dir",
            paths.dir.to_str().unwrap(),
            "--attempt",
            "1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let marker_path = paths.dir.join(".watch.ready");
    let mut marker = None;
    for _ in 0..200 {
        if let Ok(published) = fs::read_to_string(&marker_path) {
            if let Ok(published) = serde_json::from_str::<serde_json::Value>(&published) {
                if published["state"] == "ready" {
                    marker = Some(published);
                    break;
                }
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    let marker = marker.expect("direct watcher published readiness");
    let mut watch = initial_watch;
    watch.watcher_pid = marker["watcher_pid"].as_u64().map(|pid| pid as u32);
    watch.watcher_boot_id = marker["watcher_boot_id"].as_str().map(str::to_owned);
    watch.watcher_start_time_ticks = marker["watcher_start_time_ticks"].as_u64();
    write_watch(&paths, &watch);
    let pid = child.id();
    assert_eq!(watch.watcher_pid, Some(pid));
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) }, 0);

    let mut zombie = false;
    for _ in 0..100 {
        if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
            if stat
                .rsplit_once(')')
                .and_then(|(_, fields)| fields.split_whitespace().next())
                == Some("Z")
            {
                zombie = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        zombie,
        "the direct watcher child should remain a zombie until reaped"
    );

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", thread)
        .args(["wait", &paths.handle, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("completion watch uncertain"));
    assert!(stderr.contains("zombie"));
    child.wait().unwrap();
}

#[test]
fn watch_duplicate_arm_refuses_a_verified_live_identity() {
    let fixture = StoreFixture::new();
    let thread = "duplicate-live-thread";
    let (paths, mut watcher) = arm_direct_live_watch(&fixture, "duplicate-live", thread);
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("duplicate-live-arm-calls");
    let duplicate = watch_command(&fixture, &bin, &calls, &paths.handle, thread, false, false)
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("still held by watcher pid"));
    finish_direct_live_watch(&paths, &mut watcher, 0);
}

#[test]
fn watch_rearm_recovers_a_proved_dead_identity_but_not_unknown_liveness() {
    let fixture = StoreFixture::new();
    let thread = "rearm-identity-thread";
    let (dead, bin, calls) = arm_live_watch(&fixture, "rearm-dead", thread);
    let old_pid = dead
        .read_completion_watch()
        .unwrap()
        .unwrap()
        .watcher_pid
        .unwrap();
    assert_eq!(
        unsafe { libc::kill(old_pid as libc::pid_t, libc::SIGKILL) },
        0
    );
    thread::sleep(Duration::from_millis(50));
    let rearmed = watch_command(&fixture, &bin, &calls, &dead.handle, thread, false, true)
        .output()
        .unwrap();
    assert!(
        rearmed.status.success(),
        "{}",
        String::from_utf8_lossy(&rearmed.stderr)
    );
    assert_eq!(dead.read_completion_watch().unwrap().unwrap().attempt, 2);
    finish_live_watch(&dead, 0);

    let (unknown, bin, calls) = arm_live_watch(&fixture, "rearm-unknown", thread);
    let mut watch = unknown.read_completion_watch().unwrap().unwrap();
    watch.watcher_boot_id = None;
    write_watch(&unknown, &watch);
    let refused = watch_command(&fixture, &bin, &calls, &unknown.handle, thread, false, true)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("cannot determine whether completion watch"));
    assert!(stderr.contains("refusing a second watcher"));
    finish_live_watch(&unknown, 0);
}

#[test]
fn watch_handles_a_completion_racing_the_arm_and_notifies_once() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("race", Utc::now());
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let started = Instant::now();
    let output = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-race",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(started.elapsed() < Duration::from_secs(2));

    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: Some("private failure detail".to_owned()),
        })
        .unwrap();
    let watch = wait_for_watch(&paths);
    assert_eq!(watch.state, CompletionWatchState::Queued);
    assert_eq!(watch.terminal_status, Some(0));
    assert_eq!(queue_call_count(&calls), 1);
    let calls_text = fs::read_to_string(calls).unwrap();
    assert!(calls_text.contains("[agent-delegate] delegated work finished."));
    assert!(!calls_text.contains("status"));
    assert!(!calls_text.contains("private failure detail"));
}

#[test]
fn watch_notifies_a_finished_nonzero_run_with_the_fixed_wake_line() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("failed", Utc::now());
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 7,
            end_timestamp: Utc::now(),
            reason: Some("backend prompt and log content".to_owned()),
        })
        .unwrap();
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let output = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-failed",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let watch = wait_for_watch(&paths);
    assert_eq!(watch.state, CompletionWatchState::Queued);
    assert_eq!(watch.terminal_status, Some(7));
    let calls_text = fs::read_to_string(calls).unwrap();
    assert!(calls_text.contains("--caller-session parent-failed"));
    assert!(!calls_text.contains(paths.handle.as_str()));
    assert!(!calls_text.contains("backend prompt and log content"));
    let status = fixture
        .command()
        .args(["status", paths.handle.as_str()])
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_text = String::from_utf8_lossy(&status.stdout);
    assert!(status_text.contains("completion watch:"));
    assert!(status_text.contains("queued; delivery unverified"));
}

#[test]
fn watch_returns_only_after_its_watcher_subscribes() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("armed", Utc::now());
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let output = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-armed",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let marker = fs::read_to_string(paths.dir.join(".watch.ready")).expect(
        "watch reported an armed contract, so its watcher had already published a subscription",
    );
    let marker_json: serde_json::Value = serde_json::from_str(&marker).unwrap();
    assert_eq!(
        marker_json["version"],
        agent_delegate::COMPLETION_WATCH_VERSION
    );
    assert_eq!(marker_json["handle"], paths.handle);
    assert_eq!(marker_json["attempt"], 1);
    assert_eq!(marker_json["state"], "ready");
    assert!(marker_json["watcher_pid"].as_u64().is_some());
    assert!(marker_json["watcher_boot_id"].as_str().is_some());
    assert!(marker_json["watcher_start_time_ticks"].as_u64().is_some());
    let watch = paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(watch.state, CompletionWatchState::Armed);
    assert!(watch.watcher_pid.is_some());
    assert!(watch.watcher_boot_id.is_some());
    assert!(watch.watcher_start_time_ticks.is_some());
}

#[test]
fn watch_reports_a_watcher_that_cannot_publish_a_subscription() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("unpublishable", Utc::now());
    // Occupying the readiness path makes the detached watcher unable to
    // publish a subscription it would otherwise establish.
    fs::create_dir(paths.dir.join(".watch.ready")).unwrap();
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let output = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-unpublishable",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("watch armed"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("completion watcher"));
    assert_eq!(
        paths.read_completion_watch().unwrap().unwrap().state,
        CompletionWatchState::Failed
    );
    assert_eq!(queue_call_count(&calls), 0);
}

#[test]
fn watch_startup_timeout_exits_a_delayed_watcher_acknowledgement() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("delayed-ack", Utc::now());
    write_watch(&paths, &armed_watch(&paths, "parent-delayed", 1));
    let mut delayed = spawn_stopped_watcher(&paths);

    record_failed_startup(
        &paths,
        1,
        "completion watcher did not confirm a subscription within 5s",
    );

    assert!(
        release_and_await_exit(&mut delayed, Duration::from_secs(3)),
        "a watcher whose startup acknowledgement arrives after the failed arm must exit instead of waiting for the run to end"
    );
    assert!(paths.read_exit().unwrap().is_none());
}

#[test]
fn watch_startup_timeout_exits_an_already_subscribed_watcher() {
    let fixture = StoreFixture::new();
    let (paths, _bin, _calls) = arm_live_watch(&fixture, "subscribed-failure", "subscribed-thread");
    let armed = paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(armed.state, CompletionWatchState::Armed);
    assert!(armed.watcher_pid.is_some());

    record_failed_startup(
        &paths,
        1,
        "completion watcher did not confirm a subscription within 5s",
    );

    let mut released = false;
    for _ in 0..150 {
        if !matches!(
            classify_watcher_identity(&paths, &armed),
            WatcherLiveness::Live
        ) {
            released = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        released,
        "a subscribed watcher must observe the failed attempt and exit instead of waiting for the run to end"
    );
    assert!(paths.read_exit().unwrap().is_none());
}

#[test]
fn watch_startup_timeout_does_not_cancel_a_rearmed_attempt() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("rearm-after-failure", Utc::now());
    write_watch(&paths, &armed_watch(&paths, "rearm-thread", 1));
    let mut delayed = spawn_stopped_watcher(&paths);

    record_failed_startup(
        &paths,
        1,
        "completion watcher did not confirm a subscription within 5s",
    );
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("rearm-after-failure-calls");
    let rearmed = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "rearm-thread",
        false,
        true,
    )
    .output()
    .unwrap();
    assert!(
        rearmed.status.success(),
        "{}",
        String::from_utf8_lossy(&rearmed.stderr)
    );
    let current = paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(current.attempt, 2);
    assert_eq!(current.state, CompletionWatchState::Armed);

    assert!(
        release_and_await_exit(&mut delayed, Duration::from_secs(3)),
        "the superseded first attempt must exit instead of waiting for the run to end"
    );
    let current = paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(current.attempt, 2);
    assert_eq!(current.state, CompletionWatchState::Armed);
    assert!(current.watcher_pid.is_some());

    finish_live_watch(&paths, 0);
    let queued = wait_for_watch(&paths);
    assert_eq!(queued.state, CompletionWatchState::Queued);
    assert_eq!(queued.attempt, 2);
}

#[test]
fn watch_queue_failure_is_visible_and_requires_explicit_rearm() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("queue-fails", Utc::now());
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 3,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let output = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-retry",
        true,
        false,
    )
    .output()
    .unwrap();
    assert!(output.status.success());
    let failed = wait_for_watch(&paths);
    assert_eq!(failed.state, CompletionWatchState::Failed);
    assert!(failed.delivery_uncertain);
    assert!(failed.error.unwrap().contains("codex queue exited"));

    let status = fixture
        .command()
        .args(["status", paths.handle.as_str()])
        .output()
        .unwrap();
    let status_text = String::from_utf8_lossy(&status.stdout);
    assert!(status_text.contains("rearm may duplicate a queued message"));
    assert!(status_text.contains("codex queue exited"));

    let duplicate = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-retry",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("--rearm"));
    assert_eq!(queue_call_count(&calls), 1);

    let retry = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-retry",
        false,
        true,
    )
    .output()
    .unwrap();
    assert!(
        retry.status.success(),
        "{}",
        String::from_utf8_lossy(&retry.stderr)
    );
    let queued = wait_for_watch(&paths);
    assert_eq!(queued.state, CompletionWatchState::Queued);
    assert!(queued.delivery_uncertain);
    assert_eq!(queued.attempt, 2);
    assert_eq!(queue_call_count(&calls), 2);
}

#[test]
fn concurrent_watch_arms_at_most_one_notification() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("concurrent", Utc::now());
    paths
        .write_exit(&ExitRecord {
            kind: None,
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");

    let mut first = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-concurrent",
        false,
        false,
    );
    first.stdout(Stdio::piped()).stderr(Stdio::piped());
    let first = first.spawn().unwrap();
    let mut second = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-concurrent",
        false,
        false,
    );
    second.stdout(Stdio::piped()).stderr(Stdio::piped());
    let second = second.spawn().unwrap();
    let first = first.wait_with_output().unwrap();
    let second = second.wait_with_output().unwrap();
    assert!(first.status.success() || second.status.success());
    let armed = [first.stdout, second.stdout]
        .into_iter()
        .filter(|stdout| String::from_utf8_lossy(stdout).contains("watch armed"))
        .count();
    assert!(armed <= 1);
    assert_eq!(wait_for_watch(&paths).state, CompletionWatchState::Queued);
    assert_eq!(queue_call_count(&calls), 1);
}

#[test]
fn watch_rejects_unknown_run_handles_and_invalid_session_queries() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("invalid-watch", Utc::now());
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("invalid-watch-calls");
    let unknown = watch_command_unseeded(
        &fixture,
        &bin,
        &calls,
        "unknown-20260921T000000Z-0001",
        "parent",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!unknown.status.success());
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("unknown run handle"));

    let invalid = watch_command_unseeded(&fixture, &bin, &calls, &paths.handle, "", false, false)
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("non-empty"));
    assert!(paths.read_completion_watch().unwrap().is_none());
    assert!(!paths.dir.join(".watch.ready").exists());
    assert!(!calls.exists());
}

#[test]
fn watch_resolves_exact_and_unambiguous_prefix_to_one_canonical_target() {
    let fixture = StoreFixture::new();
    let session_id = "00000000-0000-4000-8000-000000000021";
    write_codex_native_session(&fixture, session_id);
    let bin = fake_codex_for_watch(&fixture);

    let exact_paths = fixture.record("exact-target", Utc::now());
    let exact_calls = fixture.root.join("exact-target-calls");
    let exact = watch_command_unseeded(
        &fixture,
        &bin,
        &exact_calls,
        &exact_paths.handle,
        session_id,
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        exact.status.success(),
        "{}",
        String::from_utf8_lossy(&exact.stderr)
    );
    let exact_watch = exact_paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(exact_watch.notify_target.harness, "codex");
    assert_eq!(exact_watch.notify_target.session_id, session_id);
    let prefix_duplicate = watch_command_unseeded(
        &fixture,
        &bin,
        &exact_calls,
        &exact_paths.handle,
        "00000000-0000-4000-8000-00000000002",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!prefix_duplicate.status.success());
    assert!(String::from_utf8_lossy(&prefix_duplicate.stderr).contains("still held by watcher"));
    finish_live_watch(&exact_paths, 0);

    let prefix_paths = fixture.record("prefix-target", Utc::now());
    let prefix_calls = fixture.root.join("prefix-target-calls");
    let prefix = watch_command_unseeded(
        &fixture,
        &bin,
        &prefix_calls,
        &prefix_paths.handle,
        "00000000-0000-4000-8000-00000000002",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        prefix.status.success(),
        "{}",
        String::from_utf8_lossy(&prefix.stderr)
    );
    let prefix_watch = prefix_paths.read_completion_watch().unwrap().unwrap();
    assert_eq!(prefix_watch.notify_target.harness, "codex");
    assert_eq!(prefix_watch.notify_target.session_id, session_id);
    finish_live_watch(&prefix_paths, 0);
}

#[test]
fn watch_refuses_unknown_ambiguous_and_incomplete_discovery_without_arming() {
    let fixture = StoreFixture::new();
    let bin = fake_codex_for_watch(&fixture);

    let unknown_paths = fixture.record("unknown-session", Utc::now());
    let unknown_calls = fixture.root.join("unknown-session-calls");
    let unknown = watch_command_unseeded(
        &fixture,
        &bin,
        &unknown_calls,
        &unknown_paths.handle,
        "session-does-not-exist",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!unknown.status.success());
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("not found"));
    assert!(unknown_paths.read_completion_watch().unwrap().is_none());
    assert!(!unknown_paths.dir.join(".watch.ready").exists());
    assert!(!unknown_calls.exists());

    write_codex_native_session(&fixture, "00000000-0000-4000-8000-000000000031");
    write_codex_native_session(&fixture, "00000000-0000-4000-8000-000000000032");
    let ambiguous_paths = fixture.record("ambiguous-session", Utc::now());
    let ambiguous_calls = fixture.root.join("ambiguous-session-calls");
    let ambiguous = watch_command_unseeded(
        &fixture,
        &bin,
        &ambiguous_calls,
        &ambiguous_paths.handle,
        "00000000-0000-4000-8000-00000000003",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!ambiguous.status.success());
    assert!(String::from_utf8_lossy(&ambiguous.stderr).contains("ambiguous"));
    assert!(ambiguous_paths.read_completion_watch().unwrap().is_none());
    assert!(!ambiguous_paths.dir.join(".watch.ready").exists());
    assert!(!ambiguous_calls.exists());

    let incomplete_fixture = StoreFixture::new();
    let incomplete_bin = fake_codex_for_watch(&incomplete_fixture);
    write_codex_native_session(&incomplete_fixture, "session-prefix-candidate");
    let malformed = incomplete_fixture
        .root
        .join("codex-home/sessions/2026/09/24")
        .join("rollout-2026-09-24T12-00-00-000Z-00000000-0000-4000-8000-000000000099.jsonl");
    fs::write(
        malformed,
        "{\"type\":\"session_meta\",\"payload\":{\"id\":null}}\n",
    )
    .unwrap();
    let incomplete_paths = incomplete_fixture.record("incomplete-session", Utc::now());
    let incomplete_calls = incomplete_fixture.root.join("incomplete-session-calls");
    let incomplete = watch_command_unseeded(
        &incomplete_fixture,
        &incomplete_bin,
        &incomplete_calls,
        &incomplete_paths.handle,
        "session-prefix",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(!incomplete.status.success());
    let incomplete_stderr = String::from_utf8_lossy(&incomplete.stderr);
    assert!(
        incomplete_stderr.contains("cannot prove"),
        "{incomplete_stderr}"
    );
    assert!(incomplete_paths.read_completion_watch().unwrap().is_none());
    assert!(!incomplete_paths.dir.join(".watch.ready").exists());
    assert!(!incomplete_calls.exists());
}

#[test]
fn watch_rejects_unsupported_native_harnesses_before_codex_capability_probe() {
    let fixture = StoreFixture::new();
    let bin = fake_codex_for_watch(&fixture);
    let claude_id = "claude-native-session";
    let pi_id = "pi-native-session";
    let opencode_id = "ses_open_code_native";
    write_claude_native_session(&fixture, claude_id);
    write_pi_native_session(&fixture, pi_id);
    write_opencode_native_session(&fixture, &bin, opencode_id);

    for (label, session_id, harness) in [
        ("claude", claude_id, "claude"),
        ("pi", pi_id, "pi"),
        ("opencode", opencode_id, "opencode"),
    ] {
        let paths = fixture.record(&format!("unsupported-{label}"), Utc::now());
        let calls = fixture.root.join(format!("unsupported-{label}-calls"));
        let output = watch_command_unseeded(
            &fixture,
            &bin,
            &calls,
            &paths.handle,
            session_id,
            false,
            false,
        )
        .output()
        .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("delivery is unsupported"), "{stderr}");
        assert!(stderr.contains(harness), "{stderr}");
        assert!(paths.read_completion_watch().unwrap().is_none());
        assert!(!paths.dir.join(".watch.ready").exists());
        assert!(!calls.exists());
    }
}

#[test]
fn completion_queues_the_pinned_target_after_native_source_disappears() {
    let fixture = StoreFixture::new();
    let session_id = "00000000-0000-4000-8000-000000000041";
    let source = write_codex_native_session(&fixture, session_id);
    let paths = fixture.record("source-disappears", Utc::now());
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("source-disappears-calls");
    let output = watch_command_unseeded(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "00000000-0000-4000-8000-00000000004",
        false,
        false,
    )
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        paths
            .read_completion_watch()
            .unwrap()
            .unwrap()
            .notify_target
            .session_id,
        session_id
    );
    fs::remove_file(source).unwrap();
    finish_live_watch(&paths, 0);
    let queued = fs::read_to_string(&calls).unwrap();
    assert!(queued.contains(&format!("queue --thread {session_id} --message")));
}

#[test]
fn watch_refuses_stale_completion_record_versions_without_migration() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("stale-watch", Utc::now());
    let mut stale = serde_json::to_value(armed_watch(&paths, "old-session", 1)).unwrap();
    stale["version"] = serde_json::json!(2);
    fs::write(&paths.completion_watch, serde_json::to_vec(&stale).unwrap()).unwrap();

    let error = paths.read_completion_watch().unwrap_err();
    assert!(format!("{error:#}").contains("stale completion watch version 2"));
    assert!(format!("{error:#}").contains("records are not migrated"));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(&paths.completion_watch).unwrap())
            .unwrap()["version"],
        2
    );
}

#[test]
fn watch_refuses_a_codex_cli_without_queue_capability() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("unsupported-watch", Utc::now());
    let bin = fake_codex_for_watch(&fixture);
    let calls = fixture.root.join("codex-calls");
    let mut command = watch_command(
        &fixture,
        &bin,
        &calls,
        &paths.handle,
        "parent-unsupported",
        false,
        false,
    );
    command.env("WATCH_QUEUE_UNSUPPORTED", "1");
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported"));
    assert!(paths.read_completion_watch().unwrap().is_none());
}

/// Caller-private variables a launch must not pass to a delegated child.
const CALLER_PRIVATE_ENV: [&str; 33] = [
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
    "T3CODE_THREAD_ID",
    "ARC_HARNESS",
    "ARC_SESSION",
    "ARC_MODEL",
    "ARC_ACTOR",
    "ARC_ROLE",
    "ARC_ON_BEHALF_OF",
    "ARC_SESSION_LINK",
    "CLAUDE_CODE_BRIDGE_SESSION_ID",
];

/// A launch fixture whose fake `pi` records the harness session variables it
/// can see and whose fake `agent-routing` answers the resolve a run performs
/// before any child exists.
struct ChildEnvironmentFixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
    observed: PathBuf,
}

impl ChildEnvironmentFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/child-environment-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&task).unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"environment-model\",\"profile\":\"implement\",\"provider\":\"fixture-provider\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        let observed = root.join("child-environment");
        let names = CALLER_PRIVATE_ENV.join(" ");
        executable::write_executable(
            &bin.join("pi"),
            format!(
                concat!(
                    "#!/bin/sh\n",
                    "{{\n",
                    "  for name in {}; do\n",
                    "    eval \"value=\\${{$name-<unset>}}\"\n",
                    "    printf '%s=%s\\n' \"$name\" \"$value\"\n",
                    "  done\n",
                    "  printf 'CONTROL=%s\\n' \"${{DELEGATE_CHILD_CONTROL-<unset>}}\"\n",
                    "}} > \"${{CHILD_ENVIRONMENT_LOG:?}}\"\n",
                    "exit 0\n"
                ),
                names
            ),
        );

        let brief = root.join("brief.md");
        fs::write(
            &brief,
            "Record the environment this child was launched with.\n",
        )
        .unwrap();
        Self {
            root,
            bin,
            state,
            task,
            brief,
            observed,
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
            .env("CHILD_ENVIRONMENT_LOG", &self.observed);
        for name in CALLER_PRIVATE_ENV {
            command.env_remove(name);
        }
        command
    }

    fn observed(&self) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(recorded) = fs::read_to_string(&self.observed) {
                if recorded.contains("CONTROL=") {
                    return recorded;
                }
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!(
            "the fake backend never recorded its environment under {}",
            self.root.display()
        );
    }
}

#[test]
fn a_backend_child_does_not_inherit_the_callers_private_environment() {
    let fixture = ChildEnvironmentFixture::new();
    let output = fixture
        .command()
        .env("CLAUDE_CODE_SESSION_ID", "sentinel-claude-code-session-id")
        .env("CLAUDE_SESSION_ID", "sentinel-claude-session-id")
        .env(
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "sentinel-claude-code-messaging-socket",
        )
        .env("CLAUDE_CODE_MESSAGING_TOKEN", "sentinel-messaging-token")
        .env(
            "CLAUDE_CODE_CHILD_SESSION",
            "sentinel-claude-code-child-session",
        )
        .env(
            "CLAUDE_CODE_SESSION_ATTENDED",
            "sentinel-claude-code-session-attended",
        )
        .env("CLAUDE_CODE_ENTRYPOINT", "sentinel-claude-code-entrypoint")
        .env("CLAUDE_CODE_EXECPATH", "sentinel-claude-code-execpath")
        .env("CLAUDECODE", "sentinel-claudecode")
        .env("CLAUDE_PID", "sentinel-claude-pid")
        .env("CLAUDE_EFFORT", "sentinel-claude-effort")
        .env("CODEX_THREAD_ID", "sentinel-codex-thread-id")
        .env("OPENCODE_SESSION", "sentinel-opencode-session")
        .env("PI_SESSION_ID", "sentinel-pi-session-id")
        .env(
            "ANTIGRAVITY_CONVERSATION_ID",
            "sentinel-antigravity-conversation-id",
        )
        .env(
            "ANTIGRAVITY_TRAJECTORY_ID",
            "sentinel-antigravity-trajectory-id",
        )
        .env("ANTIGRAVITY_AGENT", "sentinel-antigravity-agent")
        .env(
            "ANTIGRAVITY_AGENTAPI_EXE",
            "sentinel-antigravity-agentapi-exe",
        )
        .env(
            "ANTIGRAVITY_APP_DATA_DIR",
            "sentinel-antigravity-app-data-dir",
        )
        .env("ANTIGRAVITY_CSRF_TOKEN", "sentinel-antigravity-csrf-token")
        .env("ANTIGRAVITY_LS_ADDRESS", "sentinel-antigravity-ls-address")
        .env("ANTIGRAVITY_LS_VERSION", "sentinel-antigravity-ls-version")
        .env("ANTIGRAVITY_PROJECT_ID", "sentinel-antigravity-project-id")
        .env(
            "ANTIGRAVITY_SOURCE_METADATA",
            "sentinel-antigravity-source-metadata",
        )
        .env("T3CODE_THREAD_ID", "sentinel-t3code-thread-id")
        .env("ARC_HARNESS", "sentinel-arc-harness")
        .env("ARC_SESSION", "sentinel-arc-session")
        .env("ARC_MODEL", "sentinel-arc-model")
        .env("ARC_ACTOR", "sentinel-arc-actor")
        .env("ARC_ROLE", "sentinel-arc-role")
        .env("ARC_ON_BEHALF_OF", "sentinel-arc-on-behalf-of")
        .env("ARC_SESSION_LINK", "sentinel-arc-session-link")
        .env(
            "CLAUDE_CODE_BRIDGE_SESSION_ID",
            "sentinel-claude-code-bridge-session-id",
        )
        .env("DELEGATE_CHILD_CONTROL", "inherited")
        .arg("run")
        .args(["--profile", "implement", "--backend", "pi"])
        .arg("--repo")
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "launch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let observed = fixture.observed();
    assert!(
        observed.contains("CONTROL=inherited"),
        "the child did not inherit the launch environment at all: {observed}"
    );
    for name in CALLER_PRIVATE_ENV {
        assert!(
            observed.contains(&format!("{name}=<unset>")),
            "the child inherited {name}: {observed}"
        );
    }
}

#[test]
fn watcher_survives_fixture_record_republication() {
    let fixture = StoreFixture::new();
    let (paths, mut watcher) =
        arm_direct_live_watch(&fixture, "republished-watch", "fixture-thread");
    let watch = paths.read_completion_watch().unwrap().unwrap();
    for _ in 0..2000 {
        write_watch(&paths, &watch);
    }
    finish_direct_live_watch(&paths, &mut watcher, 0);
}

/// Claim: computer-use rounds create no report file and classify native
/// recording absence independently of their real exit and output evidence.
/// Rejects an unavailable message measured as zero or a failed partial round
/// classified as complete/empty because its recording cannot be read.
#[test]
fn computer_use_without_a_recording_preserves_outcomes_and_writes_no_report() {
    for (mode, status, outcome) in [
        ("fast", 0, WorkerOutcome::Complete),
        ("fail", 7, WorkerOutcome::Partial),
    ] {
        let mut fixture = ComputerUseFixture::new();
        let handle = fixture.launch(mode, 30, 10);
        let output = fixture.wait(&handle, 15);
        assert_eq!(output.status.code(), Some(status), "{output:?}");
        let paths = fixture.paths(&handle);
        assert!(!paths.dir.join("report").exists());
        let lifecycle = paths.read_meta().unwrap().lifecycle.unwrap();
        assert_eq!(lifecycle.outcome, Some(outcome));
        assert!(lifecycle.observed_output_bytes > 0);
        assert_eq!(lifecycle.observed_message_bytes, None);
        let output = fixture
            .command("ignored")
            .args(["status", &handle, "--json"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["state"]["exit"]["status"], status);
        assert!(result["message"].is_null());
        assert_eq!(result["message_unreadable"]["state"], "missing");
    }
}
