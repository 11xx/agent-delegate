use agent_delegate::events::{self, RunEvent};
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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
            "target/surfaces-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&repo).unwrap();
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

    fn launch(&self, extra: &[&str], gate: Option<&Path>) -> String {
        let mut command = self.command();
        command
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(extra);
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

    fn finish(&self, handle: &str) {
        let output = self
            .command()
            .args(["wait", handle, "--timeout", "10"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn await_terminal(&self, handle: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !self
            .events(handle)
            .iter()
            .any(|event| events::is_terminal(&event.kind))
        {
            assert!(Instant::now() < deadline, "run {handle} did not finish");
            thread::sleep(Duration::from_millis(10));
        }
        // Terminal timestamps order wait-any; keep sibling runs distinct.
        thread::sleep(Duration::from_millis(20));
    }

    fn events(&self, handle: &str) -> Vec<RunEvent> {
        events::read(&self.paths(handle)).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn run(fixture: &Fixture, args: &[&str]) -> Output {
    fixture.command().args(args).output().unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn json_out(output: &Output) -> Value {
    serde_json::from_str(stdout(output).trim()).unwrap()
}

fn caller(session: &str) -> [&str; 4] {
    ["--caller-harness", "pi", "--caller-session", session]
}

fn summary(fixture: &Fixture, session: &str) -> Value {
    json_out(&run(
        fixture,
        &["list", "--summary", "--caller-session", session, "--json"],
    ))
}

fn files(path: &Path) -> BTreeSet<OsString> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

fn acknowledgements(fixture: &Fixture, handle: &str, consumer: &str) -> usize {
    fixture
        .events(handle)
        .iter()
        .filter(|event| event.kind == "acknowledged" && event.data["consumer"] == consumer)
        .count()
}

#[test]
fn status_json_reports_signals_and_folded_state() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let output = run(&fixture, &["status", &handle, "--json"]);
    assert!(output.status.success());
    let object = json_out(&output);
    assert_eq!(object["schema"], "agent-delegate-status/3");
    assert!(object["backend_session_file"]["state"].is_string());
    assert_eq!(object["signals"]["handle"], handle.as_str());
    assert!(object["signals"]["exit"].is_string());
    assert_eq!(object["state"]["terminal"], "exited");
    assert!(!run(&fixture, &["status", "--json"]).status.success());
}

#[test]
fn wait_json_prints_the_report_and_collects_once() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&caller("waiter"), None);
    let output = run(&fixture, &["wait", &handle, "--timeout", "10", "--json"]);
    assert_eq!(output.status.code(), Some(0));
    let object = json_out(&output);
    assert_eq!(object["schema"], "agent-delegate-wait/1");
    assert_eq!(object["handle"], handle.as_str());
    assert_eq!(object["terminal"], "exited");
    assert_eq!(object["status"], 0);
    assert!(object["report"].as_str().unwrap().contains("done"));
    assert_eq!(acknowledgements(&fixture, &handle, "collect"), 1);
    fixture.finish(&handle);
    assert_eq!(acknowledgements(&fixture, &handle, "collect"), 1);
    assert_eq!(summary(&fixture, "waiter")["ready"], 0);
}

#[test]
fn claude_background_warning_reaches_terminal_events_and_status() {
    let start = json!({"type":"assistant","message":{"content":[{"type":"tool_use","id":"bash-pending","name":"Bash","input":{"run_in_background":true,"command":"sleep 10"}}]}});
    let launch = json!({"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"bash-pending","content":"redacted"}]},"tool_use_result":{"stdout":"","stderr":"","interrupted":false,"backgroundTaskId":"shell-pending"}});
    let done = json!({"type":"system","subtype":"task_notification","task_id":"shell-pending","status":"completed"});
    for (stream, flagged) in [
        (format!("{start}"), true),
        (format!("{start}\n{launch}"), true),
        (format!("{start}\n{launch}\n{done}"), false),
        (String::new(), false),
    ] {
        let fixture = Fixture::new();
        fs::write(
            fixture.bin.join("claude"),
            format!("#!/bin/sh\ncat <<'STREAM'\n{stream}\nSTREAM\n"),
        )
        .unwrap();
        let handle = fixture.launch(&[], None);
        fixture.finish(&handle);
        let output = run(&fixture, &["status", &handle, "--json"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let status = json_out(&output);
        assert_eq!(status["schema"], "agent-delegate-status/3");
        assert_eq!(status["state"]["schema"], "agent-delegate-run-state/2");
        assert_eq!(status["state"]["terminal"], "exited");
        assert_eq!(status["state"]["exit"]["status"], 0);
        assert_eq!(
            status["state"]["exit"]["warnings"],
            if flagged {
                json!(["background-work-pending"])
            } else {
                json!([])
            }
        );
        let human = run(&fixture, &["status", &handle]);
        assert!(human.status.success());
        assert_eq!(stdout(&human).contains("background-work-pending"), flagged);
        if flagged {
            assert!(stdout(&human).contains("bash-pending"));
            assert_eq!(
                status["state"]["exit"]["pending_background_work"][0]["tool_use_id"],
                "bash-pending"
            );
        }
        let output = run(&fixture, &["events", "--run", &handle]);
        assert!(output.status.success());
        let terminal: Value = stdout(&output)
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|event| event["kind"] == "exited")
            .unwrap();
        assert_eq!(terminal["schema"], "agent-delegate-run-event/2");
        assert_eq!(terminal["data"], status["state"]["exit"]);
        let mut old = fixture.events(&handle);
        for event in &mut old {
            event.schema = "agent-delegate-run-event/1".into();
        }
        assert!(events::RunState::fold(&handle, &old).is_ok());
    }
}

#[test]
fn wait_json_reports_a_timeout_outcome() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    let output = run(&fixture, &["wait", &handle, "--timeout", "0", "--json"]);
    assert_eq!(output.status.code(), Some(124));
    assert_eq!(json_out(&output)["outcome"], "timeout");
    fs::write(&gate, "").unwrap();
    fixture.finish(&handle);
}

#[test]
fn list_caller_session_filters_and_summary_counts() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let finished = fixture.launch(&caller("lead"), None);
    fixture.await_terminal(&finished);
    let running = fixture.launch(&caller("lead"), Some(&gate));
    let stalled = fixture.launch(&caller("lead"), Some(&gate));
    let other = fixture.launch(&caller("other"), None);
    events::append(
        &fixture.paths(&stalled),
        "stalled",
        json!({"evidence": "fixture"}),
    )
    .unwrap();

    let listed = json_out(&run(
        &fixture,
        &["list", "--caller-session", "lead", "--json"],
    ));
    let handles: BTreeSet<_> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|run| run["handle"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        handles,
        BTreeSet::from([finished.clone(), running.clone(), stalled.clone()])
    );

    let counts = summary(&fixture, "lead");
    assert_eq!(counts["schema"], "agent-delegate-summary/1");
    assert_eq!(
        (
            &counts["running"],
            &counts["ready"],
            &counts["stalled"],
            &counts["total"]
        ),
        (&json!(2), &json!(1), &json!(1), &json!(3))
    );
    let line = stdout(&run(
        &fixture,
        &["list", "--summary", "--caller-session", "lead"],
    ));
    assert_eq!(line.trim(), "2 running · 1 ready · 1 stalled");

    fs::write(&gate, "").unwrap();
    for handle in [&running, &stalled, &other] {
        fixture.finish(handle);
    }
}

#[test]
fn ack_clears_pending_and_repeats_as_a_noop() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    let first = run(
        &fixture,
        &["ack", "--consumer", "hud", "--run", &handle, "--json"],
    );
    assert!(first.status.success());
    assert_eq!(json_out(&first), json!([handle]));
    assert!(events::pending(&fixture.paths(&handle), "hud")
        .unwrap()
        .is_none());
    let second = run(
        &fixture,
        &["ack", "--consumer", "hud", "--run", &handle, "--json"],
    );
    assert!(second.status.success());
    assert_eq!(json_out(&second), json!([]));
    assert_eq!(acknowledgements(&fixture, &handle, "hud"), 1);
    assert!(events::pending(&fixture.paths(&handle), "collect")
        .unwrap()
        .is_some());
}

#[test]
fn events_pending_ack_prints_each_terminal_once() {
    let fixture = Fixture::new();
    let first = fixture.launch(&caller("feed"), None);
    fixture.await_terminal(&first);
    let args = [
        "events",
        "--pending",
        "--consumer",
        "feed-reader",
        "--caller-session",
        "feed",
        "--ack",
    ];
    let printed = stdout(&run(&fixture, &args));
    let events: Vec<RunEvent> = printed
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].handle, first);
    assert!(events::is_terminal(&events[0].kind));

    let second = fixture.launch(&caller("feed"), None);
    fixture.await_terminal(&second);
    let printed = stdout(&run(&fixture, &args));
    let handles: Vec<_> = printed
        .lines()
        .map(|line| serde_json::from_str::<RunEvent>(line).unwrap().handle)
        .collect();
    assert_eq!(handles, [second]);
    assert!(stdout(&run(&fixture, &args)).is_empty());
    assert!(!run(
        &fixture,
        &["events", "--pending", "--consumer", "x", "--follow"]
    )
    .status
    .success());
}

#[test]
fn wait_any_collects_the_earliest_then_the_next() {
    let fixture = Fixture::new();
    let early = fixture.launch(&caller("any"), None);
    fixture.await_terminal(&early);
    let late = fixture.launch(&caller("any"), None);
    fixture.await_terminal(&late);

    let args = ["wait-any", "--caller-session", "any", "--timeout", "5"];
    let first = run(&fixture, &args);
    assert_eq!(first.status.code(), Some(0));
    assert_eq!(stdout(&first).trim(), early);
    assert_eq!(acknowledgements(&fixture, &early, "collect"), 1);

    let second = run(
        &fixture,
        &[
            "wait-any",
            "--caller-session",
            "any",
            "--timeout",
            "5",
            "--json",
        ],
    );
    assert_eq!(second.status.code(), Some(0));
    let object = json_out(&second);
    assert_eq!(object["schema"], "agent-delegate-wait/1");
    assert_eq!(object["handle"], late.as_str());

    let started = Instant::now();
    let idle = run(
        &fixture,
        &["wait-any", "--caller-session", "any", "--timeout", "1"],
    );
    assert_eq!(idle.status.code(), Some(124));
    assert!(stdout(&idle).is_empty());
    assert!(started.elapsed() >= Duration::from_secs(1));
}

#[test]
fn wait_any_wakes_when_a_selected_run_finishes() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    let waiter: Child = fixture
        .command()
        .args(["wait-any", "--run", &handle, "--timeout", "10"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(200));
    fs::write(&gate, "").unwrap();
    let output = waiter.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(stdout(&output).trim(), handle);
}

#[test]
fn legacy_run_is_never_pending_and_gains_no_files() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&caller("legacy"), None);
    fixture.finish(&handle);
    let paths = fixture.paths(&handle);
    fs::remove_file(&paths.events).unwrap();
    fs::remove_file(&paths.state).unwrap();
    let _ = fs::remove_file(paths.dir.join(".lifecycle.lock"));
    let before = files(&paths.dir);

    assert!(events::pending(&paths, "collect").unwrap().is_none());
    let ack = run(
        &fixture,
        &["ack", "--consumer", "collect", "--run", &handle, "--json"],
    );
    assert_eq!(json_out(&ack), json!([]));
    assert_eq!(summary(&fixture, "legacy")["ready"], 0);
    let status = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert_eq!(status["state"]["terminal"], "exited");
    let idle = run(&fixture, &["wait-any", "--run", &handle, "--timeout", "1"]);
    assert_eq!(idle.status.code(), Some(124));
    assert_eq!(files(&paths.dir), before);
}

fn corrupt_log(fixture: &Fixture, handle: &str) {
    let paths = fixture.paths(handle);
    let mut log = fs::read_to_string(&paths.events).unwrap();
    log.push_str("not json\n");
    fs::write(&paths.events, log).unwrap();
}

#[test]
fn wait_json_survives_a_malformed_event_log() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    corrupt_log(&fixture, &handle);
    let output = run(&fixture, &["wait", &handle, "--timeout", "10", "--json"]);
    assert_eq!(output.status.code(), Some(0));
    let object = json_out(&output);
    assert_eq!(object["status"], 0);
    assert_eq!(object["terminal"], "exited");
    assert!(object["report"].as_str().unwrap().contains("done"));
}

#[test]
fn summary_counts_despite_a_malformed_event_log() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let finished = fixture.launch(&caller("mixed"), None);
    fixture.await_terminal(&finished);
    let broken = fixture.launch(&caller("mixed"), None);
    fixture.await_terminal(&broken);
    corrupt_log(&fixture, &broken);
    let running = fixture.launch(&caller("mixed"), Some(&gate));
    let output = run(
        &fixture,
        &["list", "--summary", "--caller-session", "mixed", "--json"],
    );
    assert!(output.status.success());
    let counts = json_out(&output);
    assert_eq!(
        (
            &counts["running"],
            &counts["ready"],
            &counts["stalled"],
            &counts["total"]
        ),
        (&json!(1), &json!(1), &json!(0), &json!(3))
    );
    fs::write(&gate, "").unwrap();
    fixture.finish(&running);
}
