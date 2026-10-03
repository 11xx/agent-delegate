use agent_delegate::events;
use agent_delegate::RunStore;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One generous bound for every event a test waits on. Each wait polls the
/// event itself; the bound only catches an event that never arrives.
const EVENT_WAIT: Duration = Duration::from_secs(60);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dash-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo] {
            fs::create_dir_all(dir).unwrap();
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        fs::write(bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n").unwrap();
        fs::write(bin.join("claude"), "#!/bin/sh\nif [ -n \"${EVENT_GATE:-}\" ]; then while [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done; fi\nprintf '%s\\n' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n").unwrap();
        for name in ["agent-routing", "claude"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self {
            root,
            bin,
            state,
            repo,
            brief,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command.env("PATH", path).env("XDG_STATE_HOME", &self.state);
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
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
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn launch(&self, session: &str, gate: Option<&Path>) -> String {
        let mut command = self.command();
        command
            .args(["run", "--profile", "implement", "--backend", "claude"])
            .args(["--caller-harness", "claude", "--caller-session", session])
            .arg("--repo")
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief);
        if let Some(gate) = gate {
            command.env("EVENT_GATE", gate);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned()
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn await_exit(&self, handle: &str, deadline: Instant) {
        let paths = self.paths(handle);
        while paths.read_exit().unwrap().is_none() {
            assert!(
                Instant::now() < deadline,
                "run {handle} did not write its exit record within {EVENT_WAIT:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn dash(&self, args: &[&str]) -> String {
        let output = self.run(&[&["dash", "--once"], args].concat());
        String::from_utf8(output.stdout).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn label_of<'a>(output: &'a str, handle: &str) -> &'a str {
    output
        .lines()
        .find(|line| line.contains(handle))
        .unwrap_or_else(|| panic!("no row for {handle} in:\n{output}"))
        .split_whitespace()
        .next()
        .unwrap()
}

#[test]
fn once_labels_every_run_state_without_escapes() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let running = fixture.launch("s", Some(&gate));
    let cancelled = fixture.launch("s", Some(&gate));
    let collected = fixture.launch("s", None);
    fixture.await_exit(&collected, deadline);
    fixture.run(&["wait", &collected, "--timeout", "60"]);
    let ready = fixture.launch("s", None);
    fixture.await_exit(&ready, deadline);
    let malformed = fixture.launch("s", None);
    fixture.await_exit(&malformed, deadline);
    fs::write(fixture.paths(&malformed).events, "{malformed}\n").unwrap();
    fixture.run(&["cancel", &cancelled]);
    fixture.await_exit(&cancelled, deadline);
    assert!(
        events::pending(&fixture.paths(&ready), events::COLLECT_CONSUMER)
            .unwrap()
            .is_some()
    );

    let output = fixture.dash(&["--all"]);
    fs::write(&gate, "").unwrap();
    fixture.await_exit(&running, deadline);

    assert!(!output.contains('\x1b'), "{output}");
    assert_eq!(output.lines().count(), 5, "{output}");
    assert_eq!(label_of(&output, &running), "running");
    assert_eq!(label_of(&output, &collected), "collected");
    assert_eq!(label_of(&output, &ready), "ready");
    assert_eq!(label_of(&output, &cancelled), "cancelled");
    assert_eq!(label_of(&output, &malformed), "?");
    assert!(
        output
            .lines()
            .find(|line| line.contains(&collected))
            .unwrap()
            .contains("claude fixture-model#low"),
        "{output}"
    );
}

#[test]
fn caller_session_scopes_the_rows() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new();
    let mine = fixture.launch("mine", None);
    let theirs = fixture.launch("theirs", None);
    fixture.await_exit(&mine, deadline);
    fixture.await_exit(&theirs, deadline);
    let output = fixture.dash(&["--caller-session", "mine"]);
    assert!(output.contains(&mine), "{output}");
    assert!(!output.contains(&theirs), "{output}");
    let everything = fixture.dash(&["--all"]);
    assert!(everything.contains(&mine) && everything.contains(&theirs));
}
