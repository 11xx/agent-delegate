#[path = "common/executable.rs"]
mod executable;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/slice_guard.rs"]
mod slice_guard;
#[path = "common/stage_writers.rs"]
mod stage_writers;
use agent_delegate::events::{self, RunEvent};
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;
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
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        // The fake records its session the way Claude does, so a result is
        // read from the recording.
        executable::write_executable(
            &bin.join("claude"),
            r#"#!/bin/sh
IFS= read -r prompt
session="$CLAUDE_CONFIG_DIR/projects/fixture/00000000-0000-4000-8000-000000000001.jsonl"
mkdir -p "${session%/*}"
printf '%s\n' "{\"type\":\"user\",\"uuid\":\"u$$\",\"sessionId\":\"00000000-0000-4000-8000-000000000001\",\"promptSource\":\"sdk\",\"message\":{\"role\":\"user\",\"content\":\"brief\"}}" >> "$session"
if [ -n "${EVENT_GATE:-}" ]; then while [ ! -e "$EVENT_GATE" ]; do sleep 0.02; done; fi
printf '%s\n' "{\"type\":\"assistant\",\"uuid\":\"a$$\",\"sessionId\":\"00000000-0000-4000-8000-000000000001\",\"message\":{\"id\":\"m$$\",\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"done\"}]}}" >> "$session"
printf '%s\n' '{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-000000000001"}' '{"type":"result","session_id":"00000000-0000-4000-8000-000000000001","result":"done"}'
"#,
        );
        // Room for the several live runs these surfaces list: this host shares
        // one ledger and charges each run its whole request.
        let config = root.join("config/agent-delegate");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("config.json"), r#"{"memory_total":"64G"}"#).unwrap();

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
        command
            .env("PATH", path)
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
        stage_writers::settle(&self.paths(handle).dir);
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
        for gate in ["follow-gate", "attach-gate", "future-gate"] {
            let _ = fs::write(self.root.join(gate), "");
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        if let Ok(paths) = RunStore::new(self.state.join("agent-delegate")).list_paths() {
            for paths in paths {
                while paths.read_exit().ok().flatten().is_none() && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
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
    assert_eq!(object["schema"], "agent-delegate-status/6");
    assert!(object["capacity"].is_object(), "{object}");
    assert!(object["admission"].is_object(), "{object}");
    assert!(
        object["enforcement"]["per_run_limits"].is_boolean()
            || object["enforcement"]["per_run_limits"].is_null(),
        "{object}"
    );
    assert!(object["enforcement"]["state"].is_string(), "{object}");
    assert!(object["backend_session_file"]["state"].is_string());
    assert_eq!(object["signals"]["handle"], handle.as_str());
    assert!(object["signals"]["exit"].is_string());
    assert_eq!(object["state"]["terminal"], "exited");
    assert!(!run(&fixture, &["status", "--json"]).status.success());
}

#[test]
fn wait_json_prints_the_last_message_and_collects_once() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&caller("waiter"), None);
    let output = run(&fixture, &["wait", &handle, "--timeout", "10", "--json"]);
    assert_eq!(output.status.code(), Some(0));
    let object = json_out(&output);
    assert_eq!(object["schema"], "agent-delegate-wait/3");
    assert_eq!(object["handle"], handle.as_str());
    assert_eq!(object["terminal"], "exited");
    assert_eq!(object["status"], 0);
    assert_eq!(object["message"], "done");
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
        executable::write_executable(
            &fixture.bin.join("claude"),
            format!("#!/bin/sh\nIFS= read -r prompt\ncat <<'STREAM'\n{stream}\nSTREAM\n"),
        );
        let handle = fixture.launch(&[], None);
        fixture.finish(&handle);
        let output = run(&fixture, &["status", &handle, "--json"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let status = json_out(&output);
        assert_eq!(status["schema"], "agent-delegate-status/6");
        assert_eq!(status["state"]["schema"], "agent-delegate-run-state/4");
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
        assert_eq!(terminal["schema"], "agent-delegate-run-event/4");
        assert_eq!(terminal["data"], status["state"]["exit"]);
        let mut old = fixture.events(&handle);
        for schema in ["agent-delegate-run-event/1", "agent-delegate-run-event/2"] {
            for event in &mut old {
                event.schema = schema.into();
            }
            assert!(events::RunState::fold(&handle, &old).is_ok());
        }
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
    assert_eq!(object["schema"], "agent-delegate-wait/3");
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
    assert_eq!(object["message"], "done");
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

fn await_text(path: &Path, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !fs::read_to_string(path)
        .unwrap_or_default()
        .contains(needle)
    {
        assert!(
            Instant::now() < deadline,
            "missing {needle} in {}: {:?}",
            path.display(),
            fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .filter(|line| line.contains("unavailable")
                    || line.starts_with("turn ")
                    || line.contains("forwarded"))
                .take(20)
                .collect::<Vec<_>>()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn native_follow_progress_status_and_collection() {
    let fixture = Fixture::new();
    executable::write_executable(&fixture.bin.join("claude"), "#!/bin/sh\nwhile [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done\nprintf '%s\\n' '{\"type\":\"result\",\"result\":\"private backend prose\"}'\nexit 7\n");
    let gate = fixture.root.join("follow-gate");
    let handle = fixture.launch(
        &[
            "--label",
            "impl",
            "--caller-harness",
            "claude",
            "--caller-session",
            "native",
        ],
        Some(&gate),
    );
    let output_path = fixture.root.join("follow-output");
    let mut child = fixture
        .command()
        .args(["follow", &handle, "--consumer", "native-row"])
        .stdout(fs::File::create(&output_path).unwrap())
        .spawn()
        .unwrap();
    await_text(&output_path, "fixture-model#low");
    let paths = fixture.paths(&handle);
    events::append(&paths, "activity", json!({"type":"turn-start"})).unwrap();
    for tool in ["exec", "exec", "read"] {
        events::append(&paths, "activity", json!({"type":"tool-call", "tool":tool})).unwrap();
    }
    events::append(&paths, "stalled", json!({"signal":"fixture"})).unwrap();
    events::append(&paths, "stall-cleared", json!({"signal":"fixture"})).unwrap();
    events::append(&paths, "cancel-requested", json!({"command_id":"fixture"})).unwrap();
    events::append(&paths, "rerouted", json!({"to":"replacement-fixture"})).unwrap();
    events::append(&paths, "activity", json!({"type":"turn-end"})).unwrap();
    fs::write(gate, "").unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(7));
    let text = fs::read_to_string(output_path).unwrap();
    for needle in [
        "impl",
        "claude",
        "repo:",
        "started",
        "first output",
        "turn 1 started",
        "turn 1 ended",
        "stalled",
        "stall cleared",
        "cancel requested",
        "rerouted → replacement-fixture",
        "3 calls (exec 2, read 1)",
        "exited",
        "status: 7",
        "duration:",
        "result: message unavailable",
        "warnings:",
        "pending background work:",
    ] {
        assert!(text.contains(needle), "missing {needle}: {text}");
    }
    assert!(!text.contains("private backend prose"));
    let output = fixture
        .command()
        .args([
            "wait-any",
            "--run",
            &handle,
            "--consumer",
            "native-row",
            "--timeout",
            "0",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124));
}

#[test]
fn native_follow_terminal_json_is_immediate_and_versioned() {
    let fixture = Fixture::new();
    let background = json!({"type":"assistant","message":{"content":[{"type":"tool_use","id":"pending-call","name":"Bash","input":{"run_in_background":true,"command":"sleep 10"}}]}});
    executable::write_executable(
        &fixture.bin.join("claude"),
        format!("#!/bin/sh\nIFS= read -r prompt\ncat <<'STREAM'\n{background}\nSTREAM\n"),
    );
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let paths = fixture.paths(&handle);
    paths
        .modify_meta(|meta| {
            meta.arc = Some(agent_delegate::ArcMeta {
                change: Some("fixture-change".into()),
                end_recorded: true,
                ..Default::default()
            });
        })
        .unwrap();
    let start = Instant::now();
    let output = run(
        &fixture,
        &["follow", &handle, "--consumer", "json-row", "--json"],
    );
    assert!(output.status.success());
    assert!(start.elapsed() < Duration::from_secs(5));
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(rows.iter().any(|row| row["kind"] == "exchange-unavailable"));
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|row| row["kind"] == "summary")
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["schema"], "agent-delegate-follow/2");
    assert_eq!(rows[0]["kind"], "summary");
    assert_eq!(rows[0]["terminal"], "exited");
    assert_eq!(rows[0]["arc_change"], "fixture-change");
    assert!(rows[0].get("report_path").is_none());
    assert!(rows[0]["message"].is_null());
    assert_eq!(rows[0]["message_unreadable"]["state"], "missing");
    assert_eq!(rows[0]["warnings"], json!(["background-work-pending"]));
    assert_eq!(
        rows[0]["pending_background_work"][0]["tool_use_id"],
        "pending-call"
    );
    assert!(rows[0]["duration_secs"].as_f64().unwrap() >= 0.0);
    assert!(events::pending(&fixture.paths(&handle), "json-row")
        .unwrap()
        .is_none());
    let output = run(&fixture, &["follow", &handle]);
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("exited"));
    assert!(!text.contains("started"));
}

#[test]
fn native_attach_lists_live_unfollowed_runs_and_excludes_old_terminal_runs() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("attach-gate");
    let args = ["--caller-harness", "claude", "--caller-session", "mine"];
    let live = fixture.launch(&args, Some(&gate));
    let followed = fixture.launch(&args, Some(&gate));
    let terminal = fixture.launch(&args, None);
    fixture.finish(&terminal);
    let other = fixture.launch(
        &["--caller-harness", "claude", "--caller-session", "other"],
        Some(&gate),
    );
    let output_path = fixture.root.join("claim-output");
    let mut follower = fixture
        .command()
        .args(["follow", &followed, "--consumer", "rows"])
        .stdout(fs::File::create(&output_path).unwrap())
        .spawn()
        .unwrap();
    await_text(&output_path, "fixture-model#low");
    let output = run(
        &fixture,
        &["attach", "--caller-session", "mine", "--consumer", "rows"],
    );
    assert!(output.status.success(), "{:?}", output);
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["handle"], live);
    assert_eq!(rows[0]["schema"], "agent-delegate-attach/1");
    assert_eq!(rows[0]["model"], "fixture-model");
    assert_eq!(rows[0]["effort"], "low");
    assert_eq!(rows[0]["backend"], "claude");
    assert!(rows[0]["arc_change"].is_null());
    assert_eq!(
        rows[0]["argv"],
        json!(["agent-delegate", "follow", live, "--consumer", "rows"])
    );
    assert!(rows[0]["title"]
        .as_str()
        .unwrap()
        .contains("fixture-model#low"));
    follower.kill().unwrap();
    follower.wait().unwrap();
    let output = run(
        &fixture,
        &["attach", "--caller-session", "mine", "--consumer", "rows"],
    );
    assert!(String::from_utf8(output.stdout)
        .unwrap()
        .contains(&followed));
    fs::write(gate, "").unwrap();
    for handle in [live, followed, other] {
        fixture.finish(&handle);
    }
}

#[test]
fn native_attach_follow_emits_new_dispatch_once() {
    let fixture = Fixture::new();
    let output_path = fixture.root.join("attach-output");
    let mut adapter = fixture
        .command()
        .args([
            "attach",
            "--caller-session",
            "future",
            "--consumer",
            "rows",
            "--follow",
        ])
        .stdout(fs::File::create(&output_path).unwrap())
        .spawn()
        .unwrap();
    let gate = fixture.root.join("future-gate");
    let handle = fixture.launch(
        &["--caller-harness", "claude", "--caller-session", "future"],
        Some(&gate),
    );
    await_text(&output_path, &handle);
    events::append(
        &fixture.paths(&handle),
        "activity",
        json!({"type":"turn-start"}),
    )
    .unwrap();
    fs::write(gate, "").unwrap();
    fixture.finish(&handle);
    adapter.kill().unwrap();
    adapter.wait().unwrap();
    let text = fs::read_to_string(output_path).unwrap();
    assert_eq!(text.lines().count(), 1, "{text}");
}

#[test]
fn native_adapter_help_and_guide_keep_dash() {
    let fixture = Fixture::new();
    for args in [&["--help"][..], &[][..]] {
        let output = run(&fixture, args);
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("follow") && text.contains("attach"));
        assert!(text.contains("dash"), "{text}");
    }
}

#[test]
fn native_follow_live_json_timer_and_claim_exclusivity() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("follow-gate");
    let handle = fixture.launch(&[], Some(&gate));
    let output_path = fixture.root.join("live-json");
    let mut follower = fixture
        .command()
        .args(["follow", &handle, "--consumer", "timer", "--json"])
        .stdout(fs::File::create(&output_path).unwrap())
        .spawn()
        .unwrap();
    await_text(&output_path, "header");
    let rejected = run(&fixture, &["follow", &handle, "--consumer", "timer"]);
    assert!(!rejected.status.success());
    let paths = fixture.paths(&handle);
    events::append(&paths, "activity", json!({"type":"turn-start"})).unwrap();
    for _ in 0..41 {
        events::append(
            &paths,
            "activity",
            json!({"type":"tool-call","tool":"exec"}),
        )
        .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while !fs::read_to_string(&output_path)
        .unwrap()
        .contains("\"kind\":\"tools\"")
    {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    }
    events::append(
        &paths,
        "activity",
        json!({"type":"tool-call","tool":"read"}),
    )
    .unwrap();
    fs::write(gate, "").unwrap();
    assert!(follower.wait().unwrap().success());
    let text = fs::read_to_string(output_path).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(rows
        .iter()
        .all(|row| row["schema"] == "agent-delegate-follow/2"));
    let tools: Vec<_> = rows.iter().filter(|row| row["kind"] == "tools").collect();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["turns"]["1"]["exec"], 41);
    assert_eq!(rows.last().unwrap()["remaining_tool_calls"]["1"]["read"], 1);
    let output = run(
        &fixture,
        &["follow", &handle, "--consumer", "timer", "--json"],
    );
    assert!(output.status.success());
}

/// Claim: a matching explicit consumer can discover its unacknowledged
/// completion even when the run finishes before the adapter first attaches.
/// Rejects losing a fast completion behind the discovery watermark, leaking
/// another consumer's result, or replaying an acknowledged result.
#[test]
fn native_attach_retains_completed_runs_for_their_explicit_consumer() {
    let fixture = Fixture::new();
    let caller = [
        "--caller-harness",
        "codex",
        "--caller-session",
        "mine",
        "--no-watch",
    ];
    let owned = fixture.launch(&[&caller[..], &["--consumer", "codex:mine"]].concat(), None);
    fixture.finish(&owned);
    let other = fixture.launch(
        &[&caller[..], &["--consumer", "claude:mine"]].concat(),
        None,
    );
    fixture.finish(&other);
    let plain = fixture.launch(&caller, None);
    fixture.finish(&plain);
    let attach = [
        "attach",
        "--caller-harness",
        "codex",
        "--caller-session",
        "mine",
        "--consumer",
        "rows",
    ];
    let output = run(&fixture, &attach);
    assert!(output.status.success(), "{output:?}");
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "the explicit consumer lost its completed run: {rows:?}"
    );
    assert_eq!(rows[0]["handle"], owned);
    events::acknowledge(&fixture.paths(&owned), "rows").unwrap();
    let output = run(&fixture, &attach);
    assert!(output.status.success(), "{output:?}");
    assert!(
        output.stdout.is_empty(),
        "an acknowledged result was rediscovered: {output:?}"
    );
}

#[test]
fn native_attach_recovers_unacknowledged_terminal_runs_since_first_attach() {
    let fixture = Fixture::new();
    let args = ["--caller-harness", "claude", "--caller-session", "mine"];
    let old = fixture.launch(&args, None);
    fixture.finish(&old);
    let attach_args = ["attach", "--caller-session", "mine", "--consumer", "rows"];
    assert!(run(&fixture, &attach_args).stdout.is_empty());
    let ended_before_discovery = fixture.launch(&args, None);
    fixture.finish(&ended_before_discovery);
    let gate = fixture.root.join("offline-gate");
    let offline = fixture.launch(&args, Some(&gate));
    fs::write(&gate, "").unwrap();
    fixture.finish(&offline);
    let acknowledged = fixture.launch(&args, None);
    fixture.finish(&acknowledged);
    events::acknowledge(&fixture.paths(&acknowledged), "rows").unwrap();
    let output = run(&fixture, &attach_args);
    assert!(output.status.success());
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 2);
    for handle in [&ended_before_discovery, &offline] {
        assert_eq!(
            rows.iter().filter(|row| row["handle"] == **handle).count(),
            1
        );
        assert!(run(&fixture, &["follow", handle, "--consumer", "rows"])
            .status
            .success());
    }
    assert!(run(&fixture, &attach_args).stdout.is_empty());
    assert!(run(
        &fixture,
        &[
            "attach",
            "--caller-session",
            "mine",
            "--consumer",
            "new-consumer"
        ]
    )
    .stdout
    .is_empty());
}

/// The JSON lines an `attach` invocation printed.
fn attach_lines(fixture: &Fixture, consumer: &str, extra: &[&str]) -> Vec<Value> {
    let mut args = vec!["attach", "--caller-session", "mine", "--consumer", consumer];
    args.extend_from_slice(extra);
    let output = run(fixture, &args);
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Claim: `attach --results` offers a run only once it has ended, as the
/// summary `follow` prints, and offering it acknowledges the consumer, so no
/// later invocation offers it again. Rejects a live run offered as a result,
/// and a result every attach offers again.
#[test]
fn attach_results_offer_an_ended_run_exactly_once() {
    let fixture = Fixture::new();
    let args = ["--caller-harness", "claude", "--caller-session", "mine"];
    assert!(attach_lines(&fixture, "lead", &["--results"]).is_empty());
    let gate = fixture.root.join("attach-gate");
    let handle = fixture.launch(&args, Some(&gate));
    assert!(
        attach_lines(&fixture, "lead", &["--results"]).is_empty(),
        "a live run was offered as a result"
    );
    assert_eq!(
        attach_lines(&fixture, "lead", &[])[0]["schema"],
        "agent-delegate-attach/1"
    );
    fs::write(&gate, "").unwrap();
    fixture.await_terminal(&handle);
    stage_writers::settle(&fixture.paths(&handle).dir);
    let lines = attach_lines(&fixture, "lead", &["--results"]);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["schema"], "agent-delegate-result/1");
    assert_eq!(lines[0]["handle"], handle.as_str());
    let summary = lines[0]["summary"].as_str().unwrap();
    assert!(summary.starts_with("exited · status: 0 · "), "{summary}");
    assert!(summary.contains("\nresult: done\n"), "{summary}");
    assert!(lines[0].get("argv").is_none());
    assert!(matches!(
        events::delivery(&fixture.paths(&handle), "lead").unwrap(),
        events::Delivery::Acknowledged(_)
    ));
    assert!(attach_lines(&fixture, "lead", &["--results"]).is_empty());
    assert!(attach_lines(&fixture, "lead", &[]).is_empty());
}

/// Claim: a result `wait` already took is settled for the consumer as
/// `collected` and never offered. Rejects a second delivery of a result the
/// lead collected itself.
#[test]
fn attach_results_settle_a_collected_result_without_offering_it() {
    let fixture = Fixture::new();
    let args = ["--caller-harness", "claude", "--caller-session", "mine"];
    assert!(attach_lines(&fixture, "lead", &["--results"]).is_empty());
    let handle = fixture.launch(&args, None);
    fixture.finish(&handle);
    assert!(attach_lines(&fixture, "lead", &["--results"]).is_empty());
    let events::Delivery::Acknowledged(event) =
        events::delivery(&fixture.paths(&handle), "lead").unwrap()
    else {
        panic!("the collected result stayed pending for the consumer");
    };
    assert_eq!(event.data["reason"], "collected");
}

/// Claim: a result still pending a day after its run ended is settled as
/// `expired`, named once in an `agent-delegate-attach-expired/1` line, and
/// offered neither as a row nor as a result, then or later. Rejects an old
/// result offered again by every attach.
#[test]
fn attach_expires_a_result_pending_past_the_offer_window() {
    for extra in [&[][..], &["--results"][..]] {
        let fixture = Fixture::new();
        let args = ["--caller-harness", "claude", "--caller-session", "mine"];
        assert!(attach_lines(&fixture, "lead", extra).is_empty());
        let old = fixture.launch(&args, None);
        fixture.await_terminal(&old);
        let fresh = fixture.launch(&args, None);
        fixture.await_terminal(&fresh);
        for handle in [&old, &fresh] {
            stage_writers::settle(&fixture.paths(handle).dir);
        }
        let backdate = |path: &Path, field: &str, hours: i64| {
            let mut value: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            value[field] = json!(chrono::Utc::now() - chrono::Duration::hours(hours));
            fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
        };
        backdate(&fixture.paths(&old).exit, "end_timestamp", 25);
        let watermark = fs::read_dir(fixture.state.join("agent-delegate"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                name.starts_with(".attach-") && name.ends_with(".json")
            })
            .unwrap();
        backdate(&watermark, "timestamp", 48);
        let lines = attach_lines(&fixture, "lead", extra);
        let expired: Vec<_> = lines
            .iter()
            .filter(|line| line["schema"] == "agent-delegate-attach-expired/1")
            .collect();
        assert_eq!(expired.len(), 1, "{lines:?}");
        assert_eq!(expired[0]["count"], 1);
        assert_eq!(expired[0]["handles"], json!([old]));
        let offered: Vec<_> = lines
            .iter()
            .filter(|line| line["schema"] != "agent-delegate-attach-expired/1")
            .map(|line| line["handle"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(offered, std::slice::from_ref(&fresh), "{lines:?}");
        let events::Delivery::Acknowledged(event) =
            events::delivery(&fixture.paths(&old), "lead").unwrap()
        else {
            panic!("the expired result stayed pending");
        };
        assert_eq!(event.data["reason"], "expired");
        let again = attach_lines(&fixture, "lead", extra);
        assert!(
            again.iter().all(|line| line["handle"] == fresh.as_str()),
            "{again:?}"
        );
    }
}

#[test]
fn attach_recovered_terminal_uses_retained_completion_time() {
    let fixture = Fixture::new();
    let args = ["--caller-harness", "claude", "--caller-session", "mine"];
    let old = fixture.launch(&args, None);
    fixture.finish(&old);
    let paths = fixture.paths(&old);
    let all = events::read(&paths).unwrap();
    let retained: String = all
        .iter()
        .take_while(|event| !events::is_terminal(&event.kind))
        .map(|event| format!("{}\n", serde_json::to_string(event).unwrap()))
        .collect();
    fs::write(&paths.events, retained).unwrap();
    assert!(run(
        &fixture,
        &[
            "attach",
            "--caller-session",
            "mine",
            "--consumer",
            "recovered"
        ]
    )
    .stdout
    .is_empty());
    assert!(events::pending(&paths, "recovered").unwrap().is_some());
    let recent = fixture.launch(&args, None);
    fixture.finish(&recent);
    let recent_paths = fixture.paths(&recent);
    let all = events::read(&recent_paths).unwrap();
    let retained: String = all
        .iter()
        .take_while(|event| !events::is_terminal(&event.kind))
        .map(|event| format!("{}\n", serde_json::to_string(event).unwrap()))
        .collect();
    fs::write(&recent_paths.events, retained).unwrap();
    let output = run(
        &fixture,
        &[
            "attach",
            "--caller-session",
            "mine",
            "--consumer",
            "recovered",
        ],
    );
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["handle"], recent);
    events::acknowledge(&recent_paths, "recovered").unwrap();
    assert!(run(
        &fixture,
        &[
            "attach",
            "--caller-session",
            "mine",
            "--consumer",
            "recovered"
        ]
    )
    .stdout
    .is_empty());
}

fn exchange_record(harness: &str, id: &str, text: &str) -> String {
    let ts = chrono::Utc::now().to_rfc3339();
    let value = if harness == "claude" {
        json!({"type":"assistant", "sessionId":id, "uuid":ts, "timestamp":ts,
            "cwd":"/fixtures/project", "message":{"role":"assistant", "content":[{"type":"text", "text":text}]}})
    } else {
        json!({"timestamp":ts,"type":"response_item","payload":{"type":"message", "role":"assistant",
            "content":[{"type":"output_text", "text":text}]}})
    };
    format!("{value}\n")
}

#[test]
fn native_follow_recorded_messages_are_ordered_sanitized_complete_and_scoped() {
    use std::io::Write;
    for harness in ["claude", "codex"] {
        for json_output in [false, true] {
            let fixture = Fixture::new();
            let gate = fixture.root.join("follow-gate");
            let handle = fixture.launch(&[], Some(&gate));
            let paths = fixture.paths(&handle);
            let id = "00000000-0000-4000-8000-000000000001";
            let home = fixture.root.join(harness);
            let directory = if harness == "claude" {
                home.join("projects/fixture")
            } else {
                home.join("sessions")
            };
            fs::create_dir_all(&directory).unwrap();
            let recording = directory.join(if harness == "codex" {
                format!("rollout-2026-01-01T10-00-00-{id}.jsonl")
            } else {
                format!("{id}.jsonl")
            });
            let header = if harness == "codex" {
                format!(
                    "{}\n",
                    json!({"type":"session_meta", "timestamp":chrono::Utc::now().to_rfc3339(),
                    "payload":{"id":id,"timestamp":chrono::Utc::now().to_rfc3339(),"cwd":"/fixtures/project"}})
                )
            } else {
                String::new()
            };
            let prior = exchange_record(harness, id, "another handle's history");
            fs::write(&recording, header + &prior).unwrap();
            paths
                .modify_meta(|meta| {
                    meta.backend = harness.into();
                    meta.session_id = Some(id.into());
                })
                .unwrap();
            fs::write(paths.dir.join("exchange-boundary.json"), json!({
                "schema":"agent-delegate-exchange-boundary/1", "backend":harness, "session_id":id,
                "path":recording,"offset":fs::metadata(&recording).unwrap().len()
            }).to_string()).unwrap();
            let output_path = fixture.root.join("messages-output");
            let mut command = fixture.command();
            command
                .env(
                    if harness == "claude" {
                        "CLAUDE_CONFIG_DIR"
                    } else {
                        "CODEX_HOME"
                    },
                    &home,
                )
                .args(["follow", &handle]);
            if json_output {
                command.arg("--json");
            }
            let mut child = command
                .stdout(fs::File::create(&output_path).unwrap())
                .spawn()
                .unwrap();
            await_text(&output_path, "fixture-model");
            events::append(&paths, "activity", json!({"type":"turn-start"})).unwrap();
            await_text(
                &output_path,
                if json_output {
                    "turn-start"
                } else {
                    "turn 1 started"
                },
            );
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(&recording)
                .unwrap();
            file.write_all(exchange_record(harness, id, "intermediate\x1b[2J\r\x07").as_bytes())
                .unwrap();
            await_text(&output_path, "intermediate");
            let long = format!(
                "summary\n{}",
                (0..100)
                    .map(|i| format!("detail {i}\n"))
                    .collect::<String>()
            );
            file.write_all(exchange_record(harness, id, &long).as_bytes())
                .unwrap();
            await_text(&output_path, "summary");
            file.write_all(
                exchange_record(
                    harness,
                    id,
                    &format!("wide-message {} wide-end", "界".repeat(3000)),
                )
                .as_bytes(),
            )
            .unwrap();
            await_text(&output_path, "wide-message");
            // The sibling owns every byte from its captured start onward.
            let sibling = fixture.launch(&[], Some(&gate));
            let sibling_paths = fixture.paths(&sibling);
            sibling_paths
                .modify_meta(|meta| {
                    meta.backend = harness.into();
                    meta.session_id = Some(id.into());
                })
                .unwrap();
            fs::write(sibling_paths.dir.join("exchange-boundary.json"), json!({
                "schema":"agent-delegate-exchange-boundary/1", "backend":harness,"session_id":id,
                "path":recording,"offset":fs::metadata(&recording).unwrap().len(),
                "started_at":chrono::Utc::now()
            }).to_string()).unwrap();
            file.write_all(exchange_record(harness, id, "sibling-only message").as_bytes())
                .unwrap();
            let sibling_output = fixture.root.join("sibling-output");
            let mut sibling_child = fixture
                .command()
                .env(
                    if harness == "claude" {
                        "CLAUDE_CONFIG_DIR"
                    } else {
                        "CODEX_HOME"
                    },
                    &home,
                )
                .args(["follow", &sibling])
                .stdout(fs::File::create(&sibling_output).unwrap())
                .spawn()
                .unwrap();
            await_text(&sibling_output, "sibling-only message");
            events::append(&paths, "activity", json!({"type":"turn-end"})).unwrap();
            await_text(
                &output_path,
                if json_output {
                    "turn-end"
                } else {
                    "turn 1 ended"
                },
            );
            fs::write(&gate, "").unwrap();
            assert!(child.wait().unwrap().success());
            assert!(sibling_child.wait().unwrap().success());
            let sibling_text = fs::read_to_string(sibling_output).unwrap();
            assert!(
                !sibling_text.contains("intermediate")
                    && !sibling_text.contains("detail 0")
                    && !sibling_text.contains("another handle's history"),
                "{sibling_text}"
            );
            let text = fs::read_to_string(&output_path).unwrap();
            assert!(
                !text.contains("another handle's history")
                    && !text.contains("sibling-only message"),
                "{text}"
            );
            assert!(!text.contains('\x1b') && !text.contains('\r') && !text.contains('\x07'));
            assert!(
                text.contains("␛[2J") && text.contains("␍") && text.contains("␇"),
                "{text}"
            );
            assert!(
                text.contains("detail 99")
                    && text.contains("wide-end")
                    && !text.contains("[message elided]"),
                "{text}"
            );
            assert!(
                text.find(if json_output {
                    "turn-start"
                } else {
                    "turn 1 started"
                })
                .unwrap()
                    < text.find("intermediate").unwrap()
            );
            assert!(text.find("intermediate").unwrap() < text.find("summary").unwrap());
            assert!(
                text.find("summary").unwrap()
                    < text
                        .find(if json_output {
                            "turn-end"
                        } else {
                            "turn 1 ended"
                        })
                        .unwrap()
            );
            if json_output {
                let rows: Vec<Value> = text
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                let messages: Vec<_> = rows.iter().filter(|row| row["kind"] == "message").collect();
                assert_eq!(messages.len(), 3);
                for row in messages {
                    assert_eq!(row["schema"], "agent-delegate-follow/2");
                    assert_eq!(row["role"], "assistant");
                    assert!(row["time"].is_string());
                    assert!(!row["text"].as_str().unwrap().contains("[message elided]"));
                }
            } else {
                assert_eq!(text.matches("intermediate").count(), 1);
            }
        }
    }
}

#[test]
fn native_follow_unavailable_exchange_notice_is_once() {
    for json_output in [false, true] {
        let fixture = Fixture::new();
        let gate = fixture.root.join("follow-gate");
        let handle = fixture.launch(&[], Some(&gate));
        let (home, recording, id) = claude_follow_recording(&fixture, &handle);
        fs::write(
            &recording,
            exchange_record("claude", id, "outside invalid span"),
        )
        .unwrap();
        let boundary_path = fixture.paths(&handle).dir.join("exchange-boundary.json");
        let mut boundary: Value =
            serde_json::from_slice(&fs::read(&boundary_path).unwrap()).unwrap();
        boundary["offset"] = json!(fs::metadata(&recording).unwrap().len() + 1);
        fs::write(boundary_path, boundary.to_string()).unwrap();
        let output_path = fixture.root.join("unavailable-output");
        let mut command = fixture.command();
        command
            .env("CLAUDE_CONFIG_DIR", home)
            .args(["follow", &handle]);
        if json_output {
            command.arg("--json");
        }
        let mut child = command
            .stdout(fs::File::create(&output_path).unwrap())
            .spawn()
            .unwrap();
        await_text(&output_path, "exchange unavailable");
        let paths = fixture.paths(&handle);
        events::append(&paths, "stalled", json!({"signal":"fixture"})).unwrap();
        await_text(&output_path, "stalled");
        events::append(&paths, "stall-cleared", json!({"signal":"fixture"})).unwrap();
        await_text(
            &output_path,
            if json_output {
                "stall-cleared"
            } else {
                "stall cleared"
            },
        );
        fs::write(&gate, "").unwrap();
        assert!(child.wait().unwrap().success());
        let text = fs::read_to_string(&output_path).unwrap();
        assert_eq!(text.matches("exchange unavailable").count(), 1);
        assert!(
            text.contains("exchange unavailable: the run's recording was replaced"),
            "{text}"
        );
        assert!(text.contains("exited"));
        if json_output {
            let rows: Vec<Value> = text
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let notices: Vec<_> = rows
                .iter()
                .filter(|row| row["kind"] == "exchange-unavailable")
                .collect();
            assert_eq!(notices.len(), 1);
            assert_eq!(notices[0]["state"], "replaced");
            assert_eq!(notices[0]["schema"], "agent-delegate-follow/2");
        }
    }
}

#[test]
fn legacy_claude_dot_directory_uses_status_recording() {
    use agent_delegate::exchange::Stores;
    use agent_delegate::timeline::{Timeline, View};
    use std::io::Write;
    if std::env::var_os("EXCHANGE_DOT_DIRECTORY_CHILD").is_none() {
        let fixture = Fixture::new();
        let home = fixture.root.join("home");
        fs::create_dir_all(&home).unwrap();
        for prefix in [false, true] {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "legacy_claude_dot_directory_uses_status_recording",
                    "--nocapture",
                ])
                .env("EXCHANGE_DOT_DIRECTORY_CHILD", "1")
                .env("EXCHANGE_PREFIX_CHILD", if prefix { "1" } else { "0" })
                .env("HOME", &home)
                .env("CLAUDE_CONFIG_DIR", fixture.root.join("observer-config"))
                .env("XDG_STATE_HOME", &fixture.state)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                stdout(&output),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    }
    let fixture = Fixture::new();
    // The run's recording is the legacy one this test writes, not the fake's.
    executable::write_executable(
        &fixture.bin.join("claude"),
        "#!/bin/sh\nIFS= read -r prompt\nwhile [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done\nprintf '%s\\n' '{\"type\":\"result\",\"result\":\"done\"}'\n",
    );
    let gate = fixture.root.join("follow-gate");
    let handle = fixture.launch(&[], Some(&gate));
    let paths = fixture.paths(&handle);
    let id = "00000000-0000-4000-8000-000000000004";
    let project = PathBuf::from(std::env::var_os("HOME").unwrap())
        .join(".claude/projects/-fixtures--worktrees-project");
    fs::create_dir_all(&project).unwrap();
    let recording = project.join(format!("{id}.jsonl"));
    let record = |text| {
        let mut value: Value = serde_json::from_str(&exchange_record("claude", id, text)).unwrap();
        value["cwd"] = json!("/fixtures/.worktrees/project");
        format!("{value}\n")
    };
    fs::write(&recording, record("legacy dot-directory message")).unwrap();
    paths
        .modify_meta(|meta| {
            meta.cwd = PathBuf::from("/fixtures/.worktrees/project");
            meta.repo = meta.cwd.clone();
            meta.session_id = Some(
                if std::env::var("EXCHANGE_PREFIX_CHILD").unwrap() == "1" {
                    &id[..28]
                } else {
                    id
                }
                .into(),
            );
        })
        .unwrap();
    fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
    let status = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert_eq!(status["backend_session_file"]["state"], "found");
    assert_eq!(
        status["backend_session_file"]["path"],
        recording.to_string_lossy().as_ref()
    );
    let stores = Stores::from_env();
    assert!(stores.session_file("claude", id).is_none());
    let reader = Timeline::run(&stores, &paths, View::Prose).unwrap();
    assert!(matches!(
        reader.scope(),
        agent_delegate::timeline::Scope::Conversation | agent_delegate::timeline::Scope::Run
    ));
    let initial = reader.newest(40).unwrap();
    assert_eq!(
        initial
            .items
            .iter()
            .map(|item| item.text.as_str())
            .collect::<Vec<_>>(),
        ["legacy dot-directory message"]
    );
    let mark = initial.end;
    fs::OpenOptions::new()
        .append(true)
        .open(&recording)
        .unwrap()
        .write_all(record("appended dot-directory message").as_bytes())
        .unwrap();
    let appended = reader.after(Some(&mark), 40).unwrap();
    assert_eq!(
        appended
            .items
            .iter()
            .map(|item| item.text.as_str())
            .collect::<Vec<_>>(),
        ["appended dot-directory message"]
    );
    fs::write(&gate, "").unwrap();
    fixture.finish(&handle);
}

#[test]
fn legacy_live_app_server_exchange_keeps_growing() {
    use agent_delegate::exchange::Stores;
    use agent_delegate::timeline::{Timeline, View};
    use std::io::Write;
    for shared in [false, true] {
        let fixture = Fixture::new();
        let gate = fixture.root.join("follow-gate");
        let handle = fixture.launch(&[], Some(&gate));
        let paths = fixture.paths(&handle);
        let id = "00000000-0000-4000-8000-000000000005";
        let home = fixture.root.join("codex-home");
        let root = home.join("sessions");
        fs::create_dir_all(&root).unwrap();
        let recording = root.join(format!("rollout-2026-01-01T10-00-00-{id}.jsonl"));
        let header = format!(
            "{}\n",
            json!({"type":"session_meta", "timestamp":chrono::Utc::now().to_rfc3339(),
            "payload":{"id":id,"cwd":"/fixtures/project"}})
        );
        fs::write(
            &recording,
            header + &exchange_record("codex", id, "initial legacy message"),
        )
        .unwrap();
        paths
            .modify_meta(|meta| {
                meta.backend = "codex".into();
                meta.argv = vec!["app-server".into()];
                meta.session_id = Some(id.into());
            })
            .unwrap();
        fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
        let peer = shared.then(|| fixture.launch(&[], Some(&gate)));
        if let Some(peer) = &peer {
            let peer_paths = fixture.paths(peer);
            peer_paths
                .modify_meta(|meta| {
                    meta.backend = "codex".into();
                    meta.session_id = Some(id.into());
                })
                .unwrap();
            fs::remove_file(peer_paths.dir.join("exchange-boundary.json")).unwrap();
        }
        let stores = Stores::rooted("codex", &root).unwrap();
        let reader = Timeline::run(&stores, &paths, View::Prose).unwrap();
        assert_eq!(
            reader.scope() == agent_delegate::timeline::Scope::Estimated,
            shared
        );
        let mut mark = reader.newest(40).unwrap().end;
        for index in 0..5 {
            let text = format!("legacy update {index}");
            fs::OpenOptions::new()
                .append(true)
                .open(&recording)
                .unwrap()
                .write_all(exchange_record("codex", id, &text).as_bytes())
                .unwrap();
            let update = reader.after(Some(&mark), 40).unwrap();
            mark = update.end;
            assert_eq!(
                update
                    .items
                    .iter()
                    .map(|item| item.text.as_str())
                    .collect::<Vec<_>>(),
                [text]
            );
        }
        let output_path = fixture.root.join("growing-legacy-output");
        let mut child = fixture
            .command()
            .env("CODEX_HOME", &home)
            .args(["follow", &handle])
            .stdout(fs::File::create(&output_path).unwrap())
            .spawn()
            .unwrap();
        await_text(&output_path, "legacy update 4");
        fs::OpenOptions::new()
            .append(true)
            .open(&recording)
            .unwrap()
            .write_all(exchange_record("codex", id, "follow legacy after initial read").as_bytes())
            .unwrap();
        await_text(&output_path, "follow legacy after initial read");
        assert!(!fs::read_to_string(&output_path)
            .unwrap()
            .contains("exchange unavailable"));
        fs::write(&gate, "").unwrap();
        assert!(child.wait().unwrap().success());
        fixture.finish(&handle);
        if let Some(peer) = peer {
            fixture.finish(&peer);
        }
    }
}

fn claude_follow_recording(fixture: &Fixture, handle: &str) -> (PathBuf, PathBuf, &'static str) {
    let id = "00000000-0000-4000-8000-000000000006";
    let home = fixture.root.join("claude-config");
    let project = home.join("projects/fixture");
    fs::create_dir_all(&project).unwrap();
    let recording = project.join(format!("{id}.jsonl"));
    let paths = fixture.paths(handle);
    paths
        .modify_meta(|meta| meta.session_id = Some(id.into()))
        .unwrap();
    fs::write(
        paths.dir.join("exchange-boundary.json"),
        json!({
            "schema":"agent-delegate-exchange-boundary/1","backend":"claude","session_id":id,
            "path":recording,"offset":0
        })
        .to_string(),
    )
    .unwrap();
    (home, recording, id)
}

#[test]
fn native_follow_waits_for_a_recording_that_appears_after_startup() {
    use std::io::Write;
    for harness in ["claude", "codex"] {
        let fixture = Fixture::new();
        let gate = fixture.root.join("follow-gate");
        let handle = fixture.launch(&[], Some(&gate));
        let paths = fixture.paths(&handle);
        let (mut home, mut recording, id) = claude_follow_recording(&fixture, &handle);
        if harness == "codex" {
            home = fixture.root.join("codex-home");
            fs::create_dir_all(home.join("sessions")).unwrap();
            recording = home.join(format!("sessions/rollout-2026-01-01T10-00-00-{id}.jsonl"));
            paths
                .modify_meta(|meta| {
                    meta.backend = "codex".into();
                    meta.argv = vec!["app-server".into()];
                })
                .unwrap();
            fs::write(
                paths.dir.join("exchange-boundary.json"),
                json!({
                    "schema":"agent-delegate-exchange-boundary/1","backend":"codex","session_id":id,
                    "path":recording,"offset":0
                })
                .to_string(),
            )
            .unwrap();
        }
        let output_path = fixture.root.join("delayed-recording-output");
        let mut child = fixture
            .command()
            .env(
                if harness == "claude" {
                    "CLAUDE_CONFIG_DIR"
                } else {
                    "CODEX_HOME"
                },
                &home,
            )
            .args(["follow", &handle])
            .stdout(fs::File::create(&output_path).unwrap())
            .spawn()
            .unwrap();
        await_text(&output_path, "fixture-model");
        events::append(&paths, "activity", json!({"type":"turn-start"})).unwrap();
        await_text(&output_path, "turn 1 started");
        thread::sleep(Duration::from_millis(200));
        assert!(!fs::read_to_string(&output_path)
            .unwrap()
            .contains("exchange unavailable"));
        if harness == "codex" {
            fs::write(
                &recording,
                format!(
                    "{}\n",
                    json!({"type":"session_meta","timestamp":chrono::Utc::now(),
                "payload":{"id":id,"cwd":"/fixtures/project"}})
                ),
            )
            .unwrap();
            events::append(&paths, "stalled", json!({"signal":"waiting-confirmation"})).unwrap();
            await_text(&output_path, "stalled");
            let boundary_path = paths.dir.join("exchange-boundary.json");
            let mut boundary: Value =
                serde_json::from_slice(&fs::read(&boundary_path).unwrap()).unwrap();
            boundary["turn_id"] = json!("delayed-turn");
            fs::write(boundary_path, boundary.to_string()).unwrap();
            events::append(
                &paths,
                "stall-cleared",
                json!({"signal":"waiting-native-start"}),
            )
            .unwrap();
            await_text(&output_path, "stall cleared");
            assert!(!fs::read_to_string(&output_path)
                .unwrap()
                .contains("exchange unavailable"));
            fs::OpenOptions::new()
                .append(true)
                .open(&recording)
                .unwrap()
                .write_all(
                    format!(
                        "{}\n{}",
                        json!({"type":"event_msg", "timestamp":chrono::Utc::now(),
                    "payload":{"type":"task_started","turn_id":"delayed-turn"}}),
                        exchange_record(harness, id, "delayed first message")
                    )
                    .as_bytes(),
                )
                .unwrap();
        } else {
            fs::write(
                &recording,
                exchange_record(harness, id, "delayed first message"),
            )
            .unwrap();
        }
        await_text(&output_path, "delayed first message");
        fs::OpenOptions::new()
            .append(true)
            .open(&recording)
            .unwrap()
            .write_all(exchange_record(harness, id, "delayed second message").as_bytes())
            .unwrap();
        await_text(&output_path, "delayed second message");
        fs::write(&gate, "").unwrap();
        assert!(child.wait().unwrap().success());
        assert!(!fs::read_to_string(&output_path)
            .unwrap()
            .contains("exchange unavailable"));
    }
}

#[test]
fn native_follow_keeps_lifecycle_order_separate_from_recording_order() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("follow-gate");
    let handle = fixture.launch(&[], Some(&gate));
    let paths = fixture.paths(&handle);
    let (home, recording, id) = claude_follow_recording(&fixture, &handle);
    let time = paths.read_meta().unwrap().start_timestamp;
    let ts = |millis| (time + chrono::Duration::milliseconds(millis)).to_rfc3339();
    let record = |millis, text| {
        let mut value: Value = serde_json::from_str(&exchange_record("claude", id, text)).unwrap();
        value["timestamp"] = json!(ts(millis));
        value["uuid"] = json!(ts(millis));
        format!("{value}\n")
    };
    fs::write(
        &recording,
        record(20, "timeline intermediate") + &record(40, "timeline final"),
    )
    .unwrap();
    // Source time precedes the append time of these retained events.
    events::append(
        &paths,
        "activity",
        json!({"type":"turn-start","source_ts":ts(10)}),
    )
    .unwrap();
    events::append(
        &paths,
        "activity",
        json!({"type":"tool-call","tool":"read","source_ts":ts(30)}),
    )
    .unwrap();
    events::append(
        &paths,
        "activity",
        json!({"type":"turn-end","source_ts":ts(40)}),
    )
    .unwrap();
    events::append(&paths, "first-output", json!({"artifact_kind":"log-bytes"})).unwrap();
    let output_path = fixture.root.join("timeline-output");
    let mut child = fixture
        .command()
        .env("CLAUDE_CONFIG_DIR", home)
        .args(["follow", &handle])
        .stdout(fs::File::create(&output_path).unwrap())
        .spawn()
        .unwrap();
    await_text(&output_path, "turn 1 ended");
    fs::write(&gate, "").unwrap();
    assert!(child.wait().unwrap().success());
    let text = fs::read_to_string(output_path).unwrap();
    let event_order = ["turn 1 started", "1 calls (read 1)", "turn 1 ended"];
    let positions: Vec<_> = event_order
        .iter()
        .map(|needle| text.find(needle).unwrap())
        .collect();
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]), "{text}");
    assert!(text.find("timeline intermediate").unwrap() < text.find("timeline final").unwrap());
    assert!(text.find("timeline final").unwrap() < text.find("exited · status:").unwrap());
    assert_eq!(text.matches("first output").count(), 1);
}

/// Claim: a run without an assistant message in its recording says so in
/// `wait`, with the recording's state, a bounded and normalized log excerpt
/// and the log's path, without changing the exit status or the collection.
/// Rejects: a wait that prints nothing, an unbounded raw log, or one that
/// says the recording has no message when it is missing.
#[test]
fn a_run_without_a_message_says_so_with_a_bounded_log_and_unchanged_exit() {
    for recorded in [false, true] {
        let fixture = Fixture::new();
        executable::write_executable(
            &fixture.bin.join("claude"),
            r#"#!/usr/bin/env python3
import json, os, sys
sys.stdin.readline() if '--input-format' in sys.argv else sys.stdin.read()
if os.environ.get('RECORDED') == '1':
    session = '00000000-0000-4000-8000-000000000002'
    project = os.path.join(os.environ['CLAUDE_CONFIG_DIR'], 'projects', 'fixture')
    os.makedirs(project, exist_ok=True)
    with open(os.path.join(project, session + '.jsonl'), 'a') as recording:
        recording.write(json.dumps({'type':'user','uuid':'u1','sessionId':session,'promptSource':'sdk','message':{'role':'user','content':'brief'}}) + '\n')
        recording.write(json.dumps({'type':'assistant','uuid':'a1','sessionId':session,'message':{'id':'m1','role':'assistant','content':[{'type':'tool_use','id':'t1','name':'Bash','input':{'command':'true'}}]}}) + '\n')
    print(json.dumps({'type':'system','subtype':'init','session_id':session}))
print(json.dumps({'type':'assistant','message':{'content':[{'type':'thinking','thinking':'opaque','signature':'signature-'+('x'*200000)}]}}))
print(json.dumps({'type':'assistant','message':{'content':[{'type':'text','text':'useful diagnostic'}, {'type':'tool_use','input':{'payload':'verbose-tool-payload'}}, {'type':'thinking','signature':'hidden-signature'}]}}))
print('error: executor ended')
sys.exit(137)
"#,
        );
        let mut command = fixture.command();
        command
            .args(["run", "--profile", "implement", "--backend", "claude"])
            .args(caller("no-message"))
            .arg("--repo")
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .env("RECORDED", if recorded { "1" } else { "0" });
        let launched = command.output().unwrap();
        assert!(
            launched.status.success(),
            "{}",
            String::from_utf8_lossy(&launched.stderr)
        );
        let handle = stdout(&launched)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        fixture.await_terminal(&handle);
        let paths = fixture.paths(&handle);
        let original_log = fs::read(&paths.log).unwrap();
        let output = run(&fixture, &["wait", &handle, "--timeout", "10"]);
        assert_eq!(output.status.code(), Some(137));
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.len() < 8192, "{} bytes", text.len());
        let state = if recorded {
            "no assistant message: the run's recording has none"
        } else {
            "no assistant message: the run's recording is missing"
        };
        for expected in [
            "status 137",
            state,
            "full log:",
            "useful diagnostic",
            "executor ended",
        ] {
            assert!(text.contains(expected), "{text}");
        }
        for hidden in ["signature-", "hidden-signature", "verbose-tool-payload"] {
            assert!(!text.contains(hidden), "{text}");
        }
        let output = run(&fixture, &["wait", &handle, "--json"]);
        assert_eq!(output.status.code(), Some(137));
        let object = json_out(&output);
        assert_eq!(object["schema"], "agent-delegate-wait/3");
        assert!(object["message"].is_null(), "{object}");
        if recorded {
            assert!(object["message_unreadable"].is_null(), "{object}");
        } else {
            assert_eq!(object["message_unreadable"]["state"], "missing", "{object}");
        }
        assert_eq!(object["log_path"], paths.log.to_str().unwrap());
        assert!(object["log_excerpt"].as_str().unwrap().len() <= 4096);
        assert_eq!(fs::read(&paths.log).unwrap(), original_log);
        assert_eq!(acknowledgements(&fixture, &handle, "collect"), 1);
    }
}

/// Claim: `wait` prints the run's last assistant message from its recording,
/// every part of it, rather than the backend's own result line.
/// Rejects: a wait that prints a separately captured result, or only the
/// last part of the message.
#[test]
fn wait_prints_the_runs_last_assistant_message_whole() {
    let fixture = Fixture::new();
    let session = "00000000-0000-4000-8000-000000000003";
    let project = fixture.state.join("claude/projects/fixture");
    fs::create_dir_all(&project).unwrap();
    executable::write_executable(
        &fixture.bin.join("claude"),
        format!(
            r#"#!/usr/bin/env python3
import json, os, sys
sys.stdin.readline() if '--input-format' in sys.argv else sys.stdin.read()
session = '{session}'
path = os.path.join(os.environ['CLAUDE_CONFIG_DIR'], 'projects', 'fixture', session + '.jsonl')
def record(entry):
    with open(path, 'a') as recording:
        recording.write(json.dumps(entry) + '\n')
record({{'type':'user','uuid':'u1','sessionId':session,'promptSource':'sdk','message':{{'role':'user','content':'brief'}}}})
print(json.dumps({{'type':'system','subtype':'init','session_id':session}}), flush=True)
record({{'type':'assistant','uuid':'a1','sessionId':session,'message':{{'id':'m1','role':'assistant','content':[{{'type':'text','text':'a progress note'}}]}}}})
record({{'type':'assistant','uuid':'a2','sessionId':session,'message':{{'id':'m2','role':'assistant','content':[{{'type':'tool_use','id':'t1','name':'Bash','input':{{'command':'true'}}}}]}}}})
record({{'type':'user','uuid':'r1','sessionId':session,'message':{{'role':'user','content':[{{'type':'tool_result','tool_use_id':'t1','content':'ok'}}]}}}})
record({{'type':'assistant','uuid':'a3','sessionId':session,'message':{{'id':'m3','role':'assistant','content':[{{'type':'text','text':'the final answer begins'}}]}}}})
record({{'type':'assistant','uuid':'a4','sessionId':session,'message':{{'id':'m3','role':'assistant','content':[{{'type':'text','text':'and ends here'}}]}}}})
print(json.dumps({{'type':'result','session_id':session,'result':'a separately captured result'}}))
"#
        ),
    );
    let handle = fixture.launch(&caller("whole"), None);
    fixture.await_terminal(&handle);
    let output = run(&fixture, &["wait", &handle, "--timeout", "10"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout(&output),
        "the final answer begins\n\nand ends here\n"
    );
    let output = run(&fixture, &["wait", &handle, "--json"]);
    let object = json_out(&output);
    assert_eq!(
        object["message"],
        "the final answer begins\n\nand ends here"
    );
    assert!(object["message_unreadable"].is_null(), "{object}");
    assert_eq!(object["log_excerpt"], "");
}

#[test]
fn terminal_excerpt_is_byte_bounded_for_multibyte_text() {
    let fixture = Fixture::new();
    let log = fixture.root.join("excerpt.log");
    fs::write(&log, format!("{}\n", "界".repeat(10_000))).unwrap();
    let excerpt = agent_delegate::log_excerpt(&log).unwrap();
    assert!(!excerpt.is_empty());
    assert!(excerpt.len() <= 4096);
    assert!(excerpt.chars().all(|character| character == '界'));
    fs::write(
        &log,
        format!("{{\"signature\":\"{}\"}}", "x".repeat(200_000)),
    )
    .unwrap();
    assert!(agent_delegate::log_excerpt(&log).unwrap().is_empty());
}

/// Claim: status exposes a complete native result only after exit and leaves
/// consumers pending. Rejects report-file fallback, clipped prose, live results
/// and a polling read that acknowledges or claims collection.
#[test]
fn status_reads_the_complete_timeline_result_without_collecting() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("status-gate");
    let handle = fixture.launch(&[], Some(&gate));
    let live = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert!(live.get("message").is_none(), "{live}");
    assert!(live.get("message_unreadable").is_none(), "{live}");
    fs::write(&gate, "").unwrap();
    fixture.await_terminal(&handle);
    let paths = fixture.paths(&handle);
    assert!(!paths.dir.join("report").exists());
    let recording = fixture
        .state
        .join("claude/projects/fixture/00000000-0000-4000-8000-000000000001.jsonl");
    let complete = "native result 界\n".repeat(1800);
    let bytes = fs::read_to_string(&recording)
        .unwrap()
        .replace("done", &complete.replace('\n', "\\n"));
    fs::write(&recording, bytes).unwrap();
    let mut boundary: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("exchange-boundary.json")).unwrap())
            .unwrap();
    boundary["end"] = fs::metadata(&recording).unwrap().len().into();
    fs::write(
        paths.dir.join("exchange-boundary.json"),
        boundary.to_string(),
    )
    .unwrap();
    fs::write(paths.dir.join("report"), "wrong artifact result").unwrap();
    let before = events::read(&paths).unwrap();
    for _ in 0..2 {
        let output = run(&fixture, &["status", &handle, "--json"]);
        assert!(output.status.success(), "{output:?}");
        let result = json_out(&output);
        assert_eq!(result["message"], complete, "{result}");
        assert!(result["message_unreadable"].is_null());
        for field in ["report_path", "message", "message_unreadable"] {
            assert!(
                result["state"]["exit"].get(field).is_none(),
                "retained {field}"
            );
        }
    }
    assert!(events::pending(&paths, "collect").unwrap().is_some());
    assert!(events::pending(&paths, "polling-adapter")
        .unwrap()
        .is_some());
    assert!(!fs::read_dir(&paths.dir).unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".follow-")));
    assert_eq!(events::read(&paths).unwrap(), before);
}

/// Claim: a native recording with no assistant prose yields typed missing in
/// status/follow while its real exit is retained. Rejects a null/null result
/// and stdout capture presented as the assistant's message.
#[test]
fn status_and_follow_name_no_assistant_message_without_changing_the_exit() {
    let fixture = Fixture::new();
    let source = fs::read_to_string(fixture.bin.join("claude")).unwrap();
    let source = source
        .lines()
        .filter(|line| !line.contains("\\\"type\\\":\\\"assistant"))
        .collect::<Vec<_>>()
        .join("\n")
        + "\nexit 7\n";
    executable::write_executable(&fixture.bin.join("claude"), source);
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    let result = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert_eq!(result["state"]["exit"]["status"], 7);
    assert!(result["message"].is_null());
    assert_eq!(result["message_unreadable"]["state"], "missing", "{result}");
    assert_eq!(
        result["message_unreadable"]["reason"], "the run has no assistant message",
        "{result}"
    );
    let output = run(&fixture, &["follow", &handle, "--json"]);
    assert_eq!(output.status.code(), Some(7));
    let rows: Vec<Value> = stdout(&output)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = rows.iter().find(|row| row["kind"] == "summary").unwrap();
    assert!(summary["message"].is_null());
    assert_eq!(summary["message_unreadable"]["state"], "missing");
    assert_eq!(
        fixture.paths(&handle).read_exit().unwrap().unwrap().status,
        7
    );
}

/// Claim: old metadata, snapshots and /3 event logs remain readable while the
/// result comes solely from Timeline. Rejects trusting an old report path,
/// exposing that path under a /4 fold, or deleting the historical artifact.
#[test]
fn old_run_records_read_the_timeline_and_leave_the_report_untouched() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    let paths = fixture.paths(&handle);
    let report = paths.dir.join("report");
    fs::write(&report, "wrong legacy result").unwrap();
    let mut meta: Value = serde_json::from_slice(&fs::read(&paths.meta).unwrap()).unwrap();
    meta["report_path"] = json!(report);
    fs::write(&paths.meta, meta.to_string()).unwrap();
    let mut rows = fixture.events(&handle);
    let mut snapshot =
        serde_json::to_value(events::RunState::fold(&handle, &rows).unwrap()).unwrap();
    for row in &mut rows {
        row.schema = "agent-delegate-run-event/3".into();
        if events::is_terminal(&row.kind) {
            let data = row.data.as_object_mut().unwrap();
            data.remove("message");
            data.remove("message_unreadable");
            data.insert("report_path".into(), json!(report));
        }
    }
    fs::write(
        &paths.events,
        rows.iter()
            .map(|row| serde_json::to_string(row).unwrap() + "\n")
            .collect::<String>(),
    )
    .unwrap();
    snapshot["schema"] = "agent-delegate-run-state/3".into();
    snapshot["exit"]["report_path"] = json!(report);
    fs::write(&paths.state, snapshot.to_string()).unwrap();
    assert!(run(&fixture, &["list", "--all", "--json"]).status.success());
    let output = run(&fixture, &["status", &handle, "--json"]);
    assert!(output.status.success(), "{output:?}");
    let status = json_out(&output);
    assert_eq!(status["message"], "done", "{status}");
    assert_eq!(status["state"]["schema"], "agent-delegate-run-state/4");
    assert!(status["state"]["exit"].get("report_path").is_none());
    let waited = json_out(&run(&fixture, &["wait", &handle, "--json"]));
    assert_eq!(waited["message"], "done");
    assert_eq!(fs::read_to_string(report).unwrap(), "wrong legacy result");
}

/// Claim: Codex exec receives no output-file flag and returns its native
/// message when collected. Ordinary completion interprets only its error
/// log. Rejects a report file, synchronous native-message interpretation or
/// recording availability changing the observed process status.
#[test]
fn codex_exec_has_no_report_file_and_keeps_real_outcomes_without_a_recording() {
    for recorded in [false, true] {
        let fixture = Fixture::new();
        executable::write_executable(&fixture.bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"codex\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &fixture.bin.join("codex"),
            r#"#!/usr/bin/env python3
import json, os, sys
sys.stdin.read()
if '-o' in sys.argv:
    open(sys.argv[sys.argv.index('-o')+1], 'w').write('wrong artifact result')
sid='11111111-2222-4333-8444-555555555555'
if os.environ['RECORDED']=='1':
    directory=os.path.join(os.environ['CODEX_HOME'],'sessions','2026','11','15')
    os.makedirs(directory,exist_ok=True)
    with open(os.path.join(directory,'rollout-2026-11-15T00-00-00-'+sid+'.jsonl'),'w') as f:
        f.write(json.dumps({'type':'session_meta','payload':{'id':sid,'cwd':os.getcwd()}})+'\n')
        f.write(json.dumps({'type':'response_item','payload':{'type':'message','role':'assistant','content':[{'type':'output_text','text':'ERROR: Selected model is at capacity.'}]}})+'\n')
print('session id: '+sid)
if os.environ['RECORDED']=='0': print('ERROR: Selected model is at capacity.',file=sys.stderr)
sys.exit(7)
"#,
        );
        let output = fixture
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--no-steerable",
                "--no-watch",
                "--repo",
            ])
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .env("RECORDED", if recorded { "1" } else { "0" })
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let handle = stdout(&output)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        fixture.await_terminal(&handle);
        let paths = fixture.paths(&handle);
        assert!(!paths.dir.join("report").exists());
        let output = run(&fixture, &["wait", &handle, "--json"]);
        assert_eq!(output.status.code(), Some(7), "{output:?}");
        let result = json_out(&output);
        assert_eq!(result["status"], 7);
        if recorded {
            assert!(
                result["reason"].is_null(),
                "native prose was read during completion: {result}"
            );
            assert_eq!(result["message"], "ERROR: Selected model is at capacity.");
        } else {
            assert!(
                result["reason"].as_str().unwrap().contains("capacity:"),
                "{result}"
            );
            assert!(result["message"].is_null());
            assert_eq!(result["message_unreadable"]["state"], "missing");
        }
    }
}

/// Claim: status and follow read a complete five-MiB native message while
/// lifecycle records stay small and contain no result. Rejects retained
/// copies, duplicate status fields and a false lifecycle record-size failure.
#[test]
fn large_results_are_read_fresh_without_lifecycle_copies() {
    let fixture = Fixture::new();
    executable::write_executable(
        &fixture.bin.join("claude"),
        r#"#!/usr/bin/env python3
import json, os, sys, time
sys.stdin.readline()
sid='00000000-0000-4000-8000-000000000001'
directory=os.path.join(os.environ['CLAUDE_CONFIG_DIR'],'projects','fixture')
os.makedirs(directory,exist_ok=True)
with open(os.path.join(directory,sid+'.jsonl'),'w') as out:
    out.write(json.dumps({'type':'user','uuid':'u1','sessionId':sid,'promptSource':'sdk','message':{'role':'user','content':'brief'}})+'\n')
print(json.dumps({'type':'system','subtype':'init','session_id':sid}),flush=True)
while not os.path.exists(os.environ['EVENT_GATE']): time.sleep(.01)
with open(os.path.join(directory,sid+'.jsonl'),'a') as out:
    out.write(json.dumps({'type':'assistant','uuid':'a1','sessionId':sid,'message':{'id':'m1','role':'assistant','content':[{'type':'text','text':'x'*(5*1024*1024)}]}})+'\n')
print(json.dumps({'type':'system','subtype':'init','session_id':sid}))
"#,
    );
    let gate = fixture.root.join("large-terminal-gate");
    let handle = fixture.launch(&[], Some(&gate));
    let followed = fixture.root.join("large-follow.jsonl");
    let mut child = fixture
        .command()
        .args(["follow", &handle, "--json"])
        .stdout(fs::File::create(&followed).unwrap())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    await_text(&followed, "\"kind\":\"header\"");
    fs::write(gate, "").unwrap();
    assert!(child.wait().unwrap().success());
    fixture.await_terminal(&handle);
    let paths = fixture.paths(&handle);
    let rows = events::read_recorded(&paths).unwrap();
    let terminal = rows
        .iter()
        .find(|row| events::is_terminal(&row.kind))
        .unwrap();
    let snapshot: Value = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    for field in ["report_path", "message", "message_unreadable"] {
        assert!(
            terminal.data.get(field).is_none(),
            "terminal retained {field}"
        );
        assert!(
            snapshot["exit"].get(field).is_none(),
            "state retained {field}"
        );
    }
    assert!(fs::metadata(&paths.events).unwrap().len() < 8192);
    let status = run(&fixture, &["status", &handle, "--json"]);
    assert!(status.status.success(), "{status:?}");
    assert!(
        status.stdout.len() < 6 * 1024 * 1024,
        "status repeated the five-MiB result"
    );
    let status = json_out(&status);
    assert_eq!(status["message"].as_str().unwrap().len(), 5 * 1024 * 1024);
    assert!(status["message_unreadable"].is_null());
    assert!(status["state"]["exit"].get("message").is_none());
    assert!(status["state"]["exit"].get("message_unreadable").is_none());
    let rows: Vec<Value> = fs::read_to_string(followed)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let unavailable: Vec<_> = rows
        .iter()
        .filter(|row| row["kind"] == "exchange-unavailable")
        .collect();
    assert!(unavailable.is_empty(), "{unavailable:?}");
    let summary = rows.iter().find(|row| row["kind"] == "summary").unwrap();
    assert_eq!(summary["message"], status["message"]);
    assert!(!paths.dir.join("report").exists());
}

struct RecordingOpens(fs::File);

impl RecordingOpens {
    fn watch(recording: &Path) -> Self {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0, "{}", std::io::Error::last_os_error());
        let events = unsafe { fs::File::from_raw_fd(fd) };
        let name = std::ffi::CString::new(recording.as_os_str().as_bytes()).unwrap();
        assert!(
            unsafe {
                libc::inotify_add_watch(fd, name.as_ptr(), libc::IN_OPEN | libc::IN_CLOSE_NOWRITE)
            } >= 0
        );
        Self(events)
    }

    fn count(&mut self) -> usize {
        use std::io::Read;
        let mut count = 0;
        let mut bytes = [0u8; 16384];
        loop {
            let length = match self.0.read(&mut bytes) {
                Ok(length) => length,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return count,
                Err(error) => panic!("{error}"),
            };
            assert!(length > 0);
            let mut offset = 0;
            while offset < length {
                let event = unsafe {
                    std::ptr::read_unaligned(
                        bytes.as_ptr().add(offset).cast::<libc::inotify_event>(),
                    )
                };
                assert_eq!(event.mask & libc::IN_Q_OVERFLOW, 0);
                count += usize::from(event.mask & libc::IN_OPEN != 0);
                offset += std::mem::size_of::<libc::inotify_event>() + event.len as usize;
            }
        }
    }
}

/// Claim: terminal emission and exit annotation open no native recording and
/// retain lifecycle facts only. Rejects synchronous result reads, including a
/// read whose availability or text is then copied into terminal state.
#[test]
fn terminal_emission_and_annotations_never_open_the_recording() {
    let fixture = Fixture::new();
    let seed = fixture.launch(&[], None);
    fixture.finish(&seed);
    let mut meta = fixture.paths(&seed).read_meta().unwrap();
    if let Some(pid) = meta.supervisor_pid {
        let deadline = Instant::now() + Duration::from_secs(10);
        while process_state::is_alive(pid) {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
    }
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .create_run(Some("terminal-read"), "claude")
        .unwrap();
    meta.memory = None;
    meta.child_pid = None;
    meta.child_start_time_ticks = None;
    meta.supervisor_pid = None;
    meta.supervisor_start_time_ticks = None;
    meta.arc = None;
    meta.label = paths.handle.clone();
    meta.brief_path = paths.brief.clone();
    paths.write_meta(&meta).unwrap();
    events::dispatch(&paths, &meta).unwrap();
    let recording = fixture
        .state
        .join("claude/projects/fixture/00000000-0000-4000-8000-000000000001.jsonl");
    fs::write(paths.dir.join("exchange-boundary.json"), json!({
        "schema":"agent-delegate-exchange-boundary/1", "backend":"claude", "session_id":meta.session_id,
        "path":recording, "offset":0, "end_path":recording, "end":fs::metadata(&recording).unwrap().len()
    }).to_string()).unwrap();
    let mut opens = RecordingOpens::watch(&recording);
    let mut exit = agent_delegate::ExitRecord {
        kind: None,
        status: 0,
        signal: None,
        end_timestamp: chrono::Utc::now(),
        reason: None,
    };
    paths.write_terminal_once(&exit, "exited").unwrap();
    assert_eq!(
        opens.count(),
        0,
        "terminal emission opened the native recording"
    );
    exit.reason = Some("diagnostic annotation".into());
    paths.write_exit(&exit).unwrap();
    assert_eq!(
        opens.count(),
        0,
        "exit annotation opened the native recording"
    );
    for row in events::read_recorded(&paths)
        .unwrap()
        .iter()
        .filter(|row| events::is_terminal(&row.kind) || row.kind == "exit-annotated")
    {
        for field in ["report_path", "message", "message_unreadable"] {
            assert!(
                row.data.get(field).is_none(),
                "{} retained {field}",
                row.kind
            );
        }
    }
}

/// Claim: status and follow retry the recording when asked after completion,
/// without retained result fields or a collection side effect from status.
/// Rejects a permanently cached missing result and nested result copies.
#[test]
fn status_and_follow_retry_recording_availability_after_completion() {
    let fixture = Fixture::new();
    executable::write_executable(
        &fixture.bin.join("claude"),
        r#"#!/bin/sh
IFS= read -r prompt
printf '%s\n' '{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-000000000001"}'
"#,
    );
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    let paths = fixture.paths(&handle);
    let missing = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert!(missing["message"].is_null());
    assert_eq!(missing["message_unreadable"]["state"], "missing");
    assert!(missing["state"]["exit"].get("message").is_none());
    assert!(missing["state"]["exit"].get("message_unreadable").is_none());
    let recording = fixture
        .state
        .join("claude/projects/fixture/00000000-0000-4000-8000-000000000001.jsonl");
    fs::create_dir_all(recording.parent().unwrap()).unwrap();
    let user = json!({"type":"user","uuid":"u1","sessionId":"00000000-0000-4000-8000-000000000001","promptSource":"sdk","message":{"role":"user","content":"brief"}});
    let assistant = json!({"type":"assistant","uuid":"a1","sessionId":"00000000-0000-4000-8000-000000000001","message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"late native result"}]}});
    fs::write(recording, format!("{user}\n{assistant}\n")).unwrap();
    let output = run(&fixture, &["status", &handle, "--json"]);
    assert!(output.status.success(), "{output:?}");
    let available = json_out(&output);
    assert_eq!(available["message"], "late native result");
    assert!(available["message_unreadable"].is_null());
    assert_eq!(stdout(&output).matches("late native result").count(), 1);
    assert!(events::pending(&paths, "collect").unwrap().is_some());
    let output = run(
        &fixture,
        &["follow", &handle, "--consumer", "fresh-reader", "--json"],
    );
    assert!(output.status.success(), "{output:?}");
    let rows: Vec<Value> = stdout(&output)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = rows.iter().find(|row| row["kind"] == "summary").unwrap();
    assert_eq!(summary["message"], "late native result");
    assert!(summary["message_unreadable"].is_null());
}

/// Claim: folds ignore result copies in retained records, and status reads
/// the native result. Rejects a stale event value reappearing in state or
/// being treated as the requested result.
#[test]
fn status_fold_ignores_retained_result_copies() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.await_terminal(&handle);
    let paths = fixture.paths(&handle);
    let mut rows = events::read_recorded(&paths).unwrap();
    let terminal = rows
        .iter_mut()
        .find(|row| events::is_terminal(&row.kind))
        .unwrap();
    terminal.data["message"] = json!("stale event copy");
    terminal.data["message_unreadable"] = json!({"state":"failed","reason":"old lookup failed"});
    fs::write(
        &paths.events,
        rows.iter()
            .map(|row| serde_json::to_string(row).unwrap() + "\n")
            .collect::<String>(),
    )
    .unwrap();
    let status = json_out(&run(&fixture, &["status", &handle, "--json"]));
    assert_eq!(status["message"], "done");
    assert!(status["state"]["exit"].get("message").is_none());
    assert!(status["state"]["exit"].get("message_unreadable").is_none());
}
