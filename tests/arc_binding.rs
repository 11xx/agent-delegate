//! Arc ceremonies of an Arc-enabled run, observed through a recording `arc`.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

const SESSION: &str = "00000000-0000-4000-8000-0000000000a1";
const FORK_SESSION: &str = "00000000-0000-4000-8000-0000000000b2";
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    arc_log: PathBuf,
    arc_cwds: PathBuf,
}

impl Fixture {
    /// `arc_body` answers one `arc` invocation after it is logged; `$2` is
    /// the `run` subcommand and `$ARC_FIXTURE_LOG` holds one line per call.
    fn new(arc_body: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/arc-binding-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo] {
            fs::create_dir_all(dir).unwrap();
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &bin.join("claude"),
            format!("#!/bin/sh\nprintf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{SESSION}\"}}' '{{\"type\":\"result\",\"session_id\":\"{SESSION}\",\"result\":\"done\"}}'\n"),
        );
        executable::write_executable(
            &bin.join("arc"),
            format!("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$ARC_FIXTURE_LOG\"\nprintf '%s %s\\n' \"$2\" \"$(pwd -P)\" >> \"$ARC_FIXTURE_CWDS\"\n{arc_body}\n"),
        );
        let arc_log = root.join("arc.log");
        let arc_cwds = root.join("arc.cwds");
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            arc_log,
            arc_cwds,
        }
    }

    /// An `arc` that knows every ceremony, numbering each dispatch.
    fn recording() -> Self {
        Self::new(
            "case \"$2\" in\n  dispatch) echo \"recorded event id: 01DISPATCH$(grep -c ' dispatch ' \"$ARC_FIXTURE_LOG\")\" ;;\n  bind) echo 01BIND ;;\nesac",
        )
    }

    fn ordering() -> Self {
        let fixture = Self::new(
            r#"if [ "$2" = dispatch ]; then
python3 - "$ARC_FIXTURE_LOG" "$XDG_STATE_HOME" "$@" <<'PY'
import json, pathlib, sys
args = sys.argv[3:]
handle = args[args.index('--note') + 1]
meta = json.loads((pathlib.Path(sys.argv[2]) / 'agent-delegate/runs' / handle / 'meta.json').read_text())
order = 'before' if meta.get('child_pid') is None and meta.get('supervisor_pid') is None else 'after'
with open(sys.argv[1], 'a') as log:
    log.write(f'dispatch-{order}-spawn {handle}\n')
PY
echo "01DISPATCH$(grep -c ' dispatch ' "$ARC_FIXTURE_LOG")"
elif [ "$2" = bind ]; then
echo 01BIND
fi"#,
        );
        fixture.trace_backend(false);
        fixture
    }

    fn trace_backend(&self, stall_first: bool) {
        executable::write_executable(
            &self.bin.join("claude"),
            format!(
                r#"#!/usr/bin/env python3
import json, os, time
blocked = False
if {stall_first}:
    try:
        fd = os.open(os.environ['ARC_FIXTURE_STALL'], os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
        blocked = True
with open(os.environ['ARC_FIXTURE_LOG'], 'a') as log: log.write('backend-start\n')
while blocked and os.path.exists(os.environ['ARC_FIXTURE_STALL']): time.sleep(.02)
print(json.dumps({{'type':'system','subtype':'init','session_id':'{SESSION}'}}), flush=True)
print(json.dumps({{'type':'result','session_id':'{SESSION}','result':'done'}}), flush=True)
"#,
                stall_first = if stall_first { "True" } else { "False" }
            ),
        );
    }

    fn assert_dispatch_before_spawn(&self, handle: &str) {
        let log = self.arc_calls();
        let marker = log
            .iter()
            .position(|line| line == &format!("dispatch-before-spawn {handle}"))
            .unwrap_or_else(|| panic!("dispatch did not precede spawn for {handle}: {log:?}"));
        let dispatch = calls(&log, "dispatch")
            .iter()
            .position(|line| line.ends_with(&format!("--note {handle}")))
            .unwrap();
        let started = log
            .iter()
            .enumerate()
            .filter(|(_, line)| line.as_str() == "backend-start")
            .nth(dispatch)
            .unwrap()
            .0;
        assert!(marker < started, "{log:?}");
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("ARC_FIXTURE_LOG", &self.arc_log)
            .env("ARC_FIXTURE_CWDS", &self.arc_cwds)
            .env("ARC_FIXTURE_FAIL", self.root.join("fail"))
            .env("ARC_FIXTURE_STALL", self.root.join("stall"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            );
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

    fn run(&self, args: &[&str]) -> Output {
        let output = self.command().args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn launch(&self, arc: &[&str]) -> (String, Output) {
        self.launch_in(&self.repo, arc)
    }

    fn launch_in(&self, repo: &Path, arc: &[&str]) -> (String, Output) {
        let brief = self.brief.to_str().unwrap();
        let repo = repo.to_str().unwrap();
        let mut args = vec![
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
            repo,
            "--brief",
            brief,
        ];
        args.extend_from_slice(arc);
        let output = self.run(&args);
        (handle(&output), output)
    }

    fn wait(&self, handle: &str) {
        self.run(&["wait", handle, "--timeout", "60"]);
    }

    fn arc_calls(&self) -> Vec<String> {
        fs::read_to_string(&self.arc_log)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.state.join("agent-delegate/runs").join(handle)
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        let path = self.run_dir(handle).join("meta.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    /// Make every `arc` call of `ceremony` fail while the flag is set.
    fn fail(&self, failing: bool) {
        let flag = self.root.join("fail");
        if failing {
            fs::write(flag, "").unwrap();
        } else {
            let _ = fs::remove_file(flag);
        }
    }

    /// The directory each `arc` call of `ceremony` ran in.
    fn cwds(&self, ceremony: &str) -> Vec<PathBuf> {
        fs::read_to_string(&self.arc_cwds)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.strip_prefix(&format!("{ceremony} ")))
            .map(PathBuf::from)
            .collect()
    }

    /// A main checkout with one linked worktree, both canonical.
    fn linked_worktree(&self) -> (PathBuf, PathBuf) {
        let main = self.root.join("main");
        let worktree = self.root.join("linked");
        fs::create_dir_all(&main).unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let output = Command::new("git")
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                ])
                .args(args)
                .current_dir(dir)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
        };
        git(&main, &["init", "--quiet"]);
        git(
            &main,
            &["commit", "--quiet", "--allow-empty", "-m", "fixture"],
        );
        git(&main, &["worktree", "add", "--quiet", "../linked"]);
        (
            main.canonicalize().unwrap(),
            worktree.canonicalize().unwrap(),
        )
    }

    /// A claude that removes `worktree` before it exits.
    fn claude_removing(&self, worktree: &Path) {
        executable::write_executable(
            &self.bin.join("claude"),
            format!("#!/bin/sh\nrm -rf '{}'\nprintf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{SESSION}\"}}' '{{\"type\":\"result\",\"session_id\":\"{SESSION}\",\"result\":\"done\"}}'\n", worktree.display()),
        );
    }

    /// An `arc` that answers every ceremony, failing `run end` and
    /// `run bind` while the fail flag is set, and holding a successful end.
    fn flaky() -> Self {
        Self::new(
            "case \"$2\" in\n  dispatch) echo \"recorded event id: 01DISPATCH$(grep -c ' dispatch ' \"$ARC_FIXTURE_LOG\")\" ;;\n  bind) [ -e \"$ARC_FIXTURE_FAIL\" ] && exit 1; echo 01BIND ;;\n  end) [ -e \"$ARC_FIXTURE_FAIL\" ] && exit 1; sleep 1 ;;\nesac",
        )
    }

    /// Wait until the supervisor's own ceremony attempt has settled: the
    /// ceremony was invoked and its claim is not held.
    fn settled(&self, handle: &str, ceremony: &str, attempts: usize) {
        wait_for(&format!("{ceremony} to settle"), || {
            calls(&self.arc_calls(), ceremony).len() >= attempts
                && !self
                    .run_dir(handle)
                    .join(format!(".arc-{ceremony}-claimed"))
                    .exists()
        });
    }

    fn strip_main_checkout(&self, handle: &str) {
        let path = self.run_dir(handle).join("meta.json");
        let mut meta: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert!(meta["arc"]["main_checkout"].is_string(), "{meta}");
        meta["arc"].as_object_mut().unwrap().remove("main_checkout");
        fs::write(path, meta.to_string()).unwrap();
    }
}

fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "timed out for {what}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn handle(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .expect("launch prints a handle")
        .to_owned()
}

fn calls<'a>(calls: &'a [String], ceremony: &str) -> Vec<&'a String> {
    calls
        .iter()
        .filter(|call| call.starts_with(&format!("run {ceremony} ")))
        .collect()
}

#[test]
fn fresh_dispatch_precedes_backend_spawn() {
    let fixture = Fixture::ordering();
    let (run, _) = fixture.launch(&["--arc"]);
    fixture.wait(&run);
    fixture.assert_dispatch_before_spawn(&run);
}

#[test]
fn resume_dispatch_precedes_backend_spawn() {
    let fixture = Fixture::ordering();
    let (parent, _) = fixture.launch(&["--arc"]);
    fixture.wait(&parent);
    let child = handle(&fixture.run(&[
        "resume",
        &parent,
        "--brief",
        fixture.brief.to_str().unwrap(),
    ]));
    fixture.wait(&child);
    fixture.assert_dispatch_before_spawn(&child);
}

#[test]
fn fork_dispatch_precedes_backend_spawn() {
    let fixture = Fixture::ordering();
    let (parent, _) = fixture.launch(&["--arc"]);
    fixture.wait(&parent);
    let child =
        handle(&fixture.run(&["fork", &parent, "--brief", fixture.brief.to_str().unwrap()]));
    fixture.wait(&child);
    fixture.assert_dispatch_before_spawn(&child);
}

#[test]
fn rerun_dispatch_precedes_backend_spawn() {
    let fixture = Fixture::ordering();
    fixture.trace_backend(true);
    let (parent, _) = fixture.launch(&["--arc"]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !fixture
        .arc_calls()
        .iter()
        .any(|line| line == "backend-start")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "backend never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&parent)
        .unwrap();
    paths
        .modify_meta(|meta| {
            meta.first_output_deadline = chrono::Utc::now() - chrono::Duration::seconds(1)
        })
        .unwrap();
    let child = handle(&fixture.run(&["rerun", &parent]));
    fixture.wait(&child);
    fixture.assert_dispatch_before_spawn(&child);
}

#[test]
fn journal_subject_dispatch_binds_the_identified_executor() {
    let fixture = Fixture::recording();
    let (handle, _) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    fixture.wait(&handle);

    let log = fixture.arc_calls();
    let dispatches = calls(&log, "dispatch");
    assert_eq!(dispatches.len(), 1, "{log:?}");
    assert!(
        dispatches[0].contains("--journal fixture-plan.md"),
        "{log:?}"
    );
    assert!(!dispatches[0].contains("--change"), "{log:?}");
    assert_eq!(
        calls(&log, "bind"),
        [&format!(
            "run bind 01DISPATCH1 --executor-harness claude --executor-session {SESSION} --handle {handle}"
        )],
        "{log:?}"
    );
    assert_eq!(calls(&log, "end").len(), 1, "{log:?}");

    let meta = fixture.meta(&handle);
    assert_eq!(meta["arc"]["journal"], "fixture-plan.md");
    assert_eq!(meta["arc"]["dispatch_event_id"], "01DISPATCH1");
    assert_eq!(meta["arc"]["bind_event_id"], "01BIND");
    assert_eq!(meta["arc"]["bound_session"], SESSION);
    assert!(meta["arc"].get("forked_from").is_none());
}

#[test]
fn a_claude_fork_binds_with_its_recorded_origin_session() {
    let fixture = Fixture::recording();
    let (parent, _) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    fixture.wait(&parent);
    executable::write_executable(
        &fixture.bin.join("claude"),
        format!("#!/bin/sh\ncase \"$*\" in *\"--resume {SESSION} --fork-session\"*) ;; *) exit 1 ;; esac\nprintf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{FORK_SESSION}\"}}' '{{\"type\":\"result\",\"session_id\":\"{FORK_SESSION}\",\"result\":\"done\"}}'\n"),
    );
    let child =
        handle(&fixture.run(&["fork", &parent, "--brief", fixture.brief.to_str().unwrap()]));
    fixture.wait(&child);

    let log = fixture.arc_calls();
    let binds = calls(&log, "bind");
    assert_eq!(binds.len(), 2, "{log:?}");
    assert_eq!(binds[1], &format!(
        "run bind 01DISPATCH2 --executor-harness claude --executor-session {FORK_SESSION} --handle {child} --forked-from {SESSION}"
    ));
    let meta = fixture.meta(&child);
    assert_eq!(meta["arc"]["forked_from"], SESSION);
    assert_eq!(meta["arc"]["bound_session"], FORK_SESSION);
}

#[test]
fn a_raw_session_fork_binds_with_its_supplied_origin_session() {
    let fixture = Fixture::recording();
    let child = handle(&fixture.run(&[
        "fork",
        FORK_SESSION,
        "--profile",
        "implement",
        "--backend",
        "claude",
        "--repo",
        fixture.repo.to_str().unwrap(),
        "--brief",
        fixture.brief.to_str().unwrap(),
        "--arc",
        "--journal",
        "fixture-plan.md",
    ]));
    fixture.wait(&child);
    let log = fixture.arc_calls();
    assert_eq!(calls(&log, "bind"), [&format!(
        "run bind 01DISPATCH1 --executor-harness claude --executor-session {SESSION} --handle {child} --forked-from {FORK_SESSION}"
    )], "{log:?}");
}

#[test]
fn a_fork_without_a_retained_origin_binds_without_inference() {
    let fixture = Fixture::recording();
    let (parent, _) = fixture.launch(&[]);
    fixture.wait(&parent);
    let (child, _) = fixture.launch(&[]);
    fixture.wait(&child);
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&child)
        .unwrap();
    paths
        .modify_meta(|meta| {
            meta.mode = agent_delegate::RunMode::Fork;
            meta.parent_handle = Some(parent.clone());
            meta.arc = Some(agent_delegate::ArcMeta {
                dispatch_event_id: Some("01LEGACY".into()),
                ..Default::default()
            });
        })
        .unwrap();
    fixture.run(&["wait", &child, "--timeout", "5"]);
    let log = fixture.arc_calls();
    assert_eq!(
        calls(&log, "bind"),
        [&format!(
        "run bind 01LEGACY --executor-harness claude --executor-session {SESSION} --handle {child}"
    )],
        "{log:?}"
    );
    assert_eq!(fixture.meta(&child)["mode"], "fork");
}

#[test]
fn a_non_fork_never_binds_a_retained_fork_origin() {
    let fixture = Fixture::recording();
    let (child, _) = fixture.launch(&[]);
    fixture.wait(&child);
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&child)
        .unwrap();
    paths
        .modify_meta(|meta| {
            meta.arc = Some(agent_delegate::ArcMeta {
                dispatch_event_id: Some("01NONFORK".into()),
                forked_from: Some(FORK_SESSION.into()),
                ..Default::default()
            });
        })
        .unwrap();
    fixture.run(&["wait", &child, "--timeout", "5"]);
    let log = fixture.arc_calls();
    assert_eq!(
        calls(&log, "bind"),
        [&format!(
        "run bind 01NONFORK --executor-harness claude --executor-session {SESSION} --handle {child}"
    )],
        "{log:?}"
    );
}

#[test]
fn a_follow_up_is_its_own_dispatch_with_the_inherited_subject_and_its_own_bind() {
    let fixture = Fixture::recording();
    let (parent, _) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    fixture.wait(&parent);
    let brief = fixture.brief.to_str().unwrap();
    let child = handle(&fixture.run(&["resume", &parent, "--brief", brief]));
    fixture.wait(&child);

    let log = fixture.arc_calls();
    let dispatches = calls(&log, "dispatch");
    assert_eq!(dispatches.len(), 2, "{log:?}");
    assert!(
        dispatches
            .iter()
            .all(|call| call.contains("--journal fixture-plan.md")),
        "{log:?}"
    );
    assert!(
        dispatches[1].contains(&format!("--note {child}")),
        "{log:?}"
    );
    let binds = calls(&log, "bind");
    assert_eq!(binds.len(), 2, "{log:?}");
    assert!(
        binds.iter().all(|call| !call.contains("--forked-from")),
        "{log:?}"
    );
    assert!(
        binds[1].starts_with(&format!(
            "run bind 01DISPATCH2 --executor-harness claude --executor-session {SESSION} --handle {child}"
        )),
        "{log:?}"
    );
    let meta = fixture.meta(&child);
    assert_eq!(meta["arc"]["journal"], "fixture-plan.md");
    assert_eq!(meta["arc"]["bound_session"], SESSION);
}

#[test]
fn a_follow_up_names_its_own_subject_over_the_parents() {
    let fixture = Fixture::recording();
    let (parent, _) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    fixture.wait(&parent);
    let brief = fixture.brief.to_str().unwrap();
    let child = handle(&fixture.run(&[
        "resume",
        &parent,
        "--brief",
        brief,
        "--arc",
        "--change",
        "fixture-change",
    ]));
    fixture.wait(&child);
    let meta = fixture.meta(&child);
    assert_eq!(meta["arc"]["change"], "fixture-change");
    assert!(meta["arc"].get("journal").is_none());
}

#[test]
fn an_arc_without_bind_or_journal_warns_and_never_fails_the_run() {
    let fixture = Fixture::new(
        "case \"$*\" in *' --journal '*) echo \"error: unexpected argument '--journal'\" >&2; exit 2 ;; esac\ncase \"$2\" in\n  bind) echo \"error: unrecognized subcommand 'bind'\" >&2; exit 2 ;;\n  dispatch) echo 'event id: 01OLD' ;;\nesac",
    );
    let (handle, output) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("warning: arc run dispatch unavailable or failed"),
        "{stderr}"
    );
    fixture.wait(&handle);
    assert!(calls(&fixture.arc_calls(), "bind").is_empty());

    let (handle, launched) = fixture.launch(&["--arc", "--change", "fixture-change"]);
    let output = fixture.run(&["wait", &handle, "--timeout", "60"]);
    let log = fixture.arc_calls();
    assert!(!calls(&log, "bind").is_empty(), "{log:?}");
    let meta = fixture.meta(&handle);
    assert_eq!(meta["arc"]["dispatch_event_id"], "01OLD");
    assert!(meta["arc"].get("bound_session").is_none());
    assert!(
        meta["arc"]["bind_failure"]
            .as_str()
            .unwrap()
            .contains("arc-command-failed"),
        "{meta}"
    );
    // Whether the launch or the background supervisor attempted the bind,
    // a foreground command reports its failure.
    let stderr = format!(
        "{}{}",
        String::from_utf8_lossy(&launched.stderr),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stderr.contains("warning: arc run bind unavailable or failed")
            && stderr.contains("arc-command-failed"),
        "{stderr}"
    );
    // A refused bind keeps no claim: a later observer attempts it again.
    assert!(!fixture.run_dir(&handle).join(".arc-bind-claimed").exists());
    let attempts = calls(&fixture.arc_calls(), "bind").len();
    fixture.run(&["wait", &handle, "--timeout", "5"]);
    assert_eq!(calls(&fixture.arc_calls(), "bind").len(), attempts + 1);
    assert!(output.status.success());
}

#[test]
fn journal_and_change_are_exclusive_subjects() {
    let fixture = Fixture::recording();
    let brief = fixture.brief.to_str().unwrap();
    let repo = fixture.repo.to_str().unwrap();
    let output = fixture
        .command()
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
            repo,
            "--brief",
            brief,
            "--arc",
            "--change",
            "fixture-change",
            "--journal",
            "fixture-plan.md",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot be used with"));
    let output = fixture
        .command()
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
            repo,
            "--brief",
            brief,
            "--journal",
            "fixture-plan.md",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(fixture.arc_calls().is_empty());
}

#[test]
fn an_automatic_follow_up_records_its_own_dispatch_and_bind() {
    let fixture = Fixture::ordering();
    let (parent, _) = fixture.launch(&["--arc", "--journal", "fixture-plan.md"]);
    fixture.wait(&parent);
    let brief = fixture.brief.to_str().unwrap();
    fixture.run(&[
        "follow-up",
        &parent,
        "--brief",
        brief,
        "--command-id",
        "next",
        "--json",
    ]);
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&parent)
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let child = loop {
        let applied = agent_delegate::events::read(&paths)
            .unwrap()
            .into_iter()
            .find(|event| event.kind == "follow-up" && event.data["outcome"] == "applied");
        if let Some(event) = applied {
            break event.data["new_handle"].as_str().unwrap().to_owned();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the follow-up never dispatched"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    fixture.wait(&child);

    fixture.assert_dispatch_before_spawn(&child);

    let log = fixture.arc_calls();
    let dispatches = calls(&log, "dispatch");
    assert_eq!(dispatches.len(), 2, "{log:?}");
    assert!(
        dispatches[1].contains(&format!("--journal fixture-plan.md --note {child}")),
        "{log:?}"
    );
    assert!(
        calls(&log, "bind")
            .iter()
            .any(|call| call.ends_with(&format!("--executor-session {SESSION} --handle {child}"))),
        "{log:?}"
    );
}

#[test]
fn arc_binding_releases_all_cancellation_locks_before_spawning() {
    for method in [
        "ordinary", "bounded", "nested", "fallible", "error", "direct",
    ] {
        let fixture = Fixture::new(
            "if [ \"$2\" = bind ]; then\n  if flock -n \"$ARC_PROBE_FIRST_LOCK\" true && flock -n \"$ARC_PROBE_SECOND_LOCK\" true; then echo locks-released >> \"$ARC_FIXTURE_LOG\"; else echo locks-held >> \"$ARC_FIXTURE_LOG\"; fi\n  echo 01BIND\nfi",
        );
        let probe_root = fixture.state.join("agent-delegate");
        let mut child = Command::new(std::env::current_exe().unwrap());
        for (name, value) in fixture.command().get_envs() {
            if let Some(value) = value {
                child.env(name, value);
            } else {
                child.env_remove(name);
            }
        }
        let output = child
            .args(["--exact", "cancellation_bind_probe_child", "--nocapture"])
            .env("AGENT_DELEGATE_CANCEL_BIND_PROBE", method)
            .env("ARC_PROBE_ROOT", &probe_root)
            .env("ARC_PROBE_REPO", &fixture.repo)
            .env(
                "ARC_PROBE_FIRST_LOCK",
                probe_root.join("runs/first/.cancel.lock"),
            )
            .env(
                "ARC_PROBE_SECOND_LOCK",
                probe_root.join("runs/second/.cancel.lock"),
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{method}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let log = fixture.arc_calls();
        assert!(
            !log.iter().any(|line| line == "locks-held"),
            "{method}: {log:?}"
        );
        assert_eq!(
            log.iter()
                .filter(|line| line.as_str() == "locks-released")
                .count(),
            1,
            "{method}: {log:?}"
        );
        assert_eq!(
            calls(&log, "bind").len(),
            1,
            "the deferred bind is still one attempt: {log:?}"
        );
    }
}

#[test]
fn cancellation_bind_probe_child() {
    let Ok(method) = std::env::var("AGENT_DELEGATE_CANCEL_BIND_PROBE") else {
        return;
    };
    let store = agent_delegate::RunStore::new(std::env::var_os("ARC_PROBE_ROOT").unwrap());
    let repo = PathBuf::from(std::env::var_os("ARC_PROBE_REPO").unwrap());
    let paths = store.paths("first").unwrap();
    let other = store.paths("second").unwrap();
    for run in [&paths, &other] {
        fs::create_dir_all(&run.dir).unwrap();
    }
    let now = chrono::Utc::now();
    let meta = serde_json::json!({
        "route":{"backend":"claude","effort":"low","model":"fixture-model","profile":"implement",
            "provider":"fixture","route_version":"fixture","stability":"stable"},
        "backend":"claude","mode":"run","program":"fixture","argv":[], "cwd":repo,"repo":repo,
        "brief_path":"/fixtures/brief.md","label":"fixture","session_id":null,
        "start_timestamp":now,"first_output_deadline":now,"child_pid":null,
        "arc":{"dispatch_event_id":"01DISPATCH"}
    });
    fs::write(&paths.meta, meta.to_string()).unwrap();
    let identify = || {
        paths
            .modify_meta(|meta| meta.session_id = Some(SESSION.into()))
            .map(|_| ())
    };
    let result = match method.as_str() {
        "ordinary" => paths.with_cancel_lock(identify),
        "direct" => paths.with_cancel_lock(|| {
            identify()?;
            agent_delegate::bind_identified_executor(&paths);
            Ok(())
        }),
        "bounded" => paths.with_cancel_lock_bounded(std::time::Duration::from_secs(1), identify),
        "nested" => paths.with_cancel_lock(|| other.with_cancel_lock(identify)),
        "fallible" => paths.with_cancel_lock(|| {
            paths
                .try_modify_meta(|meta| {
                    meta.session_id = Some(SESSION.into());
                    Ok(())
                })
                .map(|_| ())
        }),
        "error" => paths.with_cancel_lock(|| {
            identify()?;
            anyhow::bail!("operation-failed")
        }),
        _ => panic!("unknown probe"),
    };
    if method == "error" {
        assert!(result.is_err());
    } else {
        result.unwrap();
    }
    agent_delegate::bind_identified_executor(&paths);
}

#[test]
fn arc_bind_failures_retain_fixed_categories_without_private_locators() {
    let fixture = Fixture::new(
        "case \"$2\" in\n dispatch) echo 01DISPATCH ;;\n bind) echo 'cannot read /home/private/recording.jsonl' >&2; exit 2 ;;\nesac",
    );
    let (handle, launched) = fixture.launch(&["--arc"]);
    let collected = fixture.run(&["wait", &handle, "--timeout", "60"]);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["arc"]["bind_failure"], "arc-command-failed", "{meta}");
    let stderr = format!(
        "{}{}",
        String::from_utf8_lossy(&launched.stderr),
        String::from_utf8_lossy(&collected.stderr)
    );
    assert!(stderr.contains("arc-command-failed"), "{stderr}");
    assert!(!stderr.contains("/home/private/"), "{stderr}");
    assert!(!calls(&fixture.arc_calls(), "bind").is_empty());
}

#[test]
fn a_run_whose_worktree_is_gone_before_exit_records_its_end_without_an_observer() {
    let fixture = Fixture::recording();
    let (main, worktree) = fixture.linked_worktree();
    fixture.claude_removing(&worktree);
    let (handle, _) = fixture.launch_in(&worktree, &["--arc", "--change", "fixture-change"]);

    wait_for("the end ceremony", || !fixture.cwds("end").is_empty());
    assert!(!worktree.exists());
    assert_eq!(fixture.cwds("end"), std::slice::from_ref(&main));
    assert_eq!(
        calls(&fixture.arc_calls(), "end"),
        ["run end 01DISPATCH1 --outcome completed"]
    );
    wait_for("end_recorded", || {
        fixture.meta(&handle)["arc"]["end_recorded"] == true
    });
    assert_eq!(
        fixture.meta(&handle)["arc"]["main_checkout"],
        main.to_str().unwrap()
    );
}

#[test]
fn a_failed_end_stays_retryable_and_a_later_observer_records_it() {
    let fixture = Fixture::flaky();
    fixture.fail(true);
    let (handle, _) = fixture.launch(&["--arc"]);
    fixture.settled(&handle, "end", 1);
    assert_eq!(fixture.meta(&handle)["arc"]["end_recorded"], false);

    fixture.fail(false);
    fixture.run(&["wait", &handle, "--timeout", "5"]);
    assert_eq!(calls(&fixture.arc_calls(), "end").len(), 2);
    assert_eq!(fixture.meta(&handle)["arc"]["end_recorded"], true);
    assert!(fixture.run_dir(&handle).join(".arc-end-claimed").is_file());

    fixture.run(&["status", &handle]);
    assert_eq!(calls(&fixture.arc_calls(), "end").len(), 2);
}

#[test]
fn concurrent_observers_record_the_end_once() {
    let fixture = Fixture::flaky();
    fixture.fail(true);
    let (handle, _) = fixture.launch(&["--arc"]);
    fixture.settled(&handle, "end", 1);

    fixture.fail(false);
    let observers: Vec<_> = (0..3)
        .map(|_| {
            fixture
                .command()
                .args(["wait", &handle, "--timeout", "5"])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    for mut observer in observers {
        assert!(observer.wait().unwrap().success());
    }
    assert_eq!(calls(&fixture.arc_calls(), "end").len(), 2);
    assert_eq!(fixture.meta(&handle)["arc"]["end_recorded"], true);
}

#[test]
fn metadata_without_a_main_checkout_records_through_the_recorded_repo() {
    let fixture = Fixture::flaky();
    let (main, worktree) = fixture.linked_worktree();
    fixture.fail(true);
    let (handle, _) = fixture.launch_in(&worktree, &["--arc"]);
    fixture.settled(&handle, "end", 1);
    fixture.strip_main_checkout(&handle);

    fixture.fail(false);
    fixture.run(&["wait", &handle, "--timeout", "5"]);
    assert_eq!(fixture.cwds("end"), [worktree.clone(), worktree]);
    assert_eq!(fixture.meta(&handle)["arc"]["end_recorded"], true);
    assert!(main.exists());
}

#[test]
fn metadata_without_a_main_checkout_and_a_gone_repo_stays_retryable() {
    let fixture = Fixture::flaky();
    let (_, worktree) = fixture.linked_worktree();
    fixture.fail(true);
    let (handle, _) = fixture.launch_in(&worktree, &["--arc"]);
    fixture.settled(&handle, "end", 1);
    fixture.strip_main_checkout(&handle);
    fs::remove_dir_all(&worktree).unwrap();

    fixture.fail(false);
    let output = fixture.run(&["wait", &handle, "--timeout", "5"]);
    assert!(String::from_utf8_lossy(&output.stderr).contains("arc-command-unavailable"));
    assert_eq!(calls(&fixture.arc_calls(), "end").len(), 1);
    assert_eq!(fixture.meta(&handle)["arc"]["end_recorded"], false);
    assert!(!fixture.run_dir(&handle).join(".arc-end-claimed").exists());
}

#[test]
fn a_failed_bind_stays_retryable_and_a_later_observer_records_it() {
    let fixture = Fixture::flaky();
    fixture.fail(true);
    let (handle, _) = fixture.launch(&["--arc"]);
    fixture.settled(&handle, "end", 1);
    fixture.settled(&handle, "bind", 1);
    assert!(fixture.meta(&handle)["arc"].get("bound_session").is_none());

    fixture.fail(false);
    fixture.run(&["wait", &handle, "--timeout", "5"]);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["arc"]["bound_session"], SESSION, "{meta}");
    assert_eq!(meta["arc"]["bind_event_id"], "01BIND");
    assert!(fixture.run_dir(&handle).join(".arc-bind-claimed").is_file());
}

/// A retained dispatch has no executor binding until its backend starts.
/// Rejects binding a queued known-session resume, including one cancelled there.
#[test]
fn queued_dispatch_binds_only_after_a_backend_starts() {
    let fixture = Fixture::recording();
    let (parent, _) = fixture.launch(&["--arc"]);
    fixture.wait(&parent);
    fixture.run(&["admission", "caps", "backend", "claude", "0"]);
    let args = [
        "resume",
        &parent,
        "--brief",
        fixture.brief.to_str().unwrap(),
    ];
    let queued = handle(&fixture.run(&args));
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&queued)
        .unwrap();
    let before = paths.read_meta().unwrap();
    assert!(before.arc.as_ref().unwrap().dispatch_event_id.is_some());
    assert!(before.child_pid.is_none());
    fixture.run(&["cancel", &queued, "--json"]);
    let _ = fixture
        .command()
        .args(["wait", &queued, "--timeout", "1"])
        .output()
        .unwrap();
    assert!(
        before.arc.unwrap().bound_session.is_none(),
        "queued dispatch was bound before backend startup"
    );
    assert!(
        paths
            .read_meta()
            .unwrap()
            .arc
            .unwrap()
            .bound_session
            .is_none(),
        "cancelled queued dispatch acquired an executor"
    );
    let admitted = handle(&fixture.run(&args));
    fixture.run(&["admission", "caps", "backend", "claude", "1"]);
    fixture.wait(&admitted);
    let paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&admitted)
        .unwrap();
    assert_eq!(
        paths
            .read_meta()
            .unwrap()
            .arc
            .unwrap()
            .bound_session
            .as_deref(),
        Some(SESSION)
    );
}
