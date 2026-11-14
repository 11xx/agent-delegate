#[path = "common/executable.rs"]
mod executable;
#[allow(dead_code)]
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::dash::{
    self, Action, DashState, Detail, ExchangeView, Indicator, Key, Mode, Pane, Progress, Row,
    Scope, Scroll, SteerSupport, Theme,
};
use agent_delegate::events;
use agent_delegate::exchange::{self, Body, Limits, Speaker, Stores};
use agent_delegate::RunStore;
use chrono::{Duration as Span, Utc};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One generous bound for every event a test waits on. Each wait polls the
/// event itself; the bound only catches an event that never arrives.
const EVENT_WAIT: Duration = Duration::from_secs(60);

fn scratch(prefix: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "target/{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    root
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = scratch("dash-tests");
        let bin = root.join("bin");
        let output = Command::new("mktemp")
            .arg("-d")
            .arg(root.join("state-XXXXXX"))
            .output()
            .unwrap();
        assert!(output.status.success());
        let state = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo] {
            fs::create_dir_all(dir).unwrap();
        }
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(&bin.join("claude"), "#!/bin/sh\nIFS= read -r prompt\nif [ -n \"${EVENT_GATE:-}\" ]; then while [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done; fi\nprintf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"00000000-0000-4000-8000-000000000001\"}' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n");
        executable::write_executable(&bin.join("arc"), "#!/bin/sh\nexit 0\n");
        // Room for the several live runs a snapshot renders: this host shares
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
        self.launch_with(session, gate, &[])
    }

    fn launch_with(&self, session: &str, gate: Option<&Path>, extra: &[&str]) -> String {
        let mut command = self.command();
        command
            .args(["run", "--profile", "implement", "--backend", "claude"])
            .args(["--caller-harness", "claude", "--caller-session", session])
            .arg("--repo")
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

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        self.store().paths(handle).unwrap()
    }

    /// Wait until the run's supervisor has recorded its backend's start, after
    /// which a gated backend leaves the run's state unchanged.
    fn await_started(&self, handle: &str, deadline: Instant) {
        let paths = self.paths(handle);
        let started = |text: String| {
            text.lines().any(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .is_ok_and(|event| event["kind"] == "started")
            })
        };
        while !fs::read_to_string(&paths.events).is_ok_and(started) {
            assert!(
                Instant::now() < deadline,
                "run {handle} did not start within {EVENT_WAIT:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }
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

fn line_of<'a>(output: &'a str, handle: &str) -> &'a str {
    output
        .lines()
        .find(|line| line.contains(handle))
        .unwrap_or_else(|| panic!("no row for {handle} in:\n{output}"))
}

fn label_of<'a>(output: &'a str, handle: &str) -> &'a str {
    line_of(output, handle).split_whitespace().next().unwrap()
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
    let collected_line = line_of(&output, &collected);
    assert!(
        collected_line.contains("claude fixture-model#low"),
        "{output}"
    );
    assert!(
        collected_line.contains("collected · ") && collected_line.ends_with(" ago"),
        "a finished row says how long ago it ended: {collected_line}"
    );
    let first = output.lines().next().unwrap();
    assert!(
        first.contains(&running) || first.contains(&malformed),
        "live runs come first: {output}"
    );
}

#[test]
fn once_shows_label_route_arc_change_and_elapsed() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new();
    let handle = fixture.launch_with(
        "s",
        None,
        &["--label", "review", "--arc", "--change", "dash-fixture"],
    );
    fixture.await_exit(&handle, deadline);
    let output = fixture.dash(&["--all"]);
    let line = line_of(&output, &handle);
    let fields: Vec<&str> = line.split_whitespace().collect();
    assert_eq!(fields[0], "ready", "{line}");
    assert_eq!(fields[1], handle, "{line}");
    assert_eq!(
        &fields[2..5],
        ["claude", "fixture-model#low", "dash-fixture"],
        "{line}"
    );
    assert!(
        fields[5].ends_with('s') || fields[5].ends_with('m'),
        "elapsed is a duration: {line}"
    );
    let rows = dash::rows(&fixture.store(), &Scope::All);
    let row = rows.iter().find(|row| row.handle == handle).unwrap();
    assert_eq!(row.label, "review");
    assert_eq!(row.arc.as_deref(), Some("dash-fixture"));
    assert_eq!(row.indicator, Indicator::Ready);
    assert_eq!(row.activity, "done");
    assert!(row.ended.is_some());
    assert_eq!(
        row.session.as_deref(),
        Some("00000000-0000-4000-8000-000000000001")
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

#[test]
fn rows_say_whether_steer_can_reach_the_run() {
    let deadline = Instant::now() + EVENT_WAIT;
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let steerable = fixture.launch_with("s", Some(&gate), &["--steerable"]);
    let plain = fixture.launch_with("s", Some(&gate), &["--no-steerable"]);
    let finished = fixture.launch("s", None);
    fixture.await_exit(&finished, deadline);

    let rows = dash::rows(&fixture.store(), &Scope::All);
    let steer_of = |handle: &str| {
        rows.iter()
            .find(|row| row.handle == handle)
            .unwrap()
            .steer
            .clone()
    };
    assert_eq!(steer_of(&steerable), SteerSupport::Ready);
    assert_eq!(
        steer_of(&plain),
        SteerSupport::Blocked("live input is disabled for this run".into())
    );
    assert_eq!(
        steer_of(&finished),
        SteerSupport::Blocked("run has ended; f queues a follow-up".into())
    );

    fs::write(&gate, "").unwrap();
    fixture.await_exit(&steerable, deadline);
    fixture.await_exit(&plain, deadline);
}

/// A Claude Code recording: an operator prompt, a tool call and its result,
/// an answer, harness commands and notices, and an unanswered tool call.
const CLAUDE_SESSION: &str = r#"{"type":"user","sessionId":"session-claude","uuid":"user-1","parentUuid":null,"timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project","message":{"role":"user","content":"Inspect the fixture."}}
{"type":"ai-title","sessionId":"session-claude","aiTitle":"Fixture session"}
{"type":"assistant","sessionId":"session-claude","uuid":"assistant-1","requestId":"request-1","parentUuid":"user-1","timestamp":"2026-01-01T10:00:01Z","cwd":"/fixtures/project","message":{"role":"assistant","model":"claude-fixture","usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":33,"cache_creation_input_tokens":44,"output_tokens_details":{"thinking_tokens":55}},"content":[{"type":"thinking","thinking":"Consider the fixture.","signature":"fixture"},{"type":"tool_use","id":"tool-1","name":"fixture_tool","input":{"path":"fixture"}}]}}
{"type":"user","sessionId":"session-claude","uuid":"tool-result-1","parentUuid":"assistant-1","timestamp":"2026-01-01T10:00:02Z","cwd":"/fixtures/project","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1","content":"Tool complete."}]}}
{"type":"assistant","sessionId":"session-claude","uuid":"assistant-2","requestId":"request-1","parentUuid":"tool-result-1","timestamp":"2026-01-01T10:00:03Z","cwd":"/fixtures/project","message":{"role":"assistant","model":"claude-fixture","usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":33,"cache_creation_input_tokens":44,"output_tokens_details":{"thinking_tokens":55}},"content":[{"type":"text","text":"Fixture inspected."}]}}
{"type": "user", "sessionId": "session-claude", "uuid": "user-2", "parentUuid": "assistant-2", "timestamp": "2026-01-01T10:00:03.100Z", "cwd": "/fixtures/project", "origin": {"kind": "human"}, "promptSource": "typed", "message": {"role": "user", "content": "Check the ending."}}
{"type": "user", "sessionId": "session-claude", "uuid": "user-3", "parentUuid": "user-2", "timestamp": "2026-01-01T10:00:03.200Z", "cwd": "/fixtures/project", "origin": {"kind": "human"}, "promptSource": "typed", "message": {"role": "user", "content": "<command-name>/exit</command-name>"}}
{"type": "user", "sessionId": "session-claude", "uuid": "meta-hook", "parentUuid": "user-3", "timestamp": "2026-01-01T10:00:03.300Z", "cwd": "/fixtures/project", "isMeta": true, "message": {"role": "user", "content": "Fixture hook ran before the command."}}
{"type": "user", "sessionId": "session-claude", "uuid": "meta-caveat", "parentUuid": "meta-hook", "timestamp": "2026-01-01T10:00:03.400Z", "cwd": "/fixtures/project", "isMeta": true, "message": {"role": "user", "content": "<local-command-caveat>Caveat: the messages below were generated by the user while running local commands.</local-command-caveat>"}}
{"type": "user", "sessionId": "session-claude", "uuid": "command-low-priority", "parentUuid": "meta-caveat", "timestamp": "2026-01-01T10:00:03.500Z", "cwd": "/fixtures/project", "message": {"role": "user", "content": "<command-name>/low-priority</command-name>\n<command-message>low-priority</command-message>\n<command-args></command-args>"}}
{"type": "user", "sessionId": "session-claude", "uuid": "command-exit", "parentUuid": "command-low-priority", "timestamp": "2026-01-01T10:00:03.600Z", "cwd": "/fixtures/project", "message": {"role": "user", "content": "<command-name>/exit</command-name>\n<command-message>exit</command-message>\n<command-args></command-args>"}}
{"type": "user", "sessionId": "session-claude", "uuid": "command-exit-stdout", "parentUuid": "command-exit", "timestamp": "2026-01-01T10:00:03.700Z", "cwd": "/fixtures/project", "message": {"role": "user", "content": "<local-command-stdout>(no content)</local-command-stdout>"}}
{"type": "user", "sessionId": "session-claude", "uuid": "notice-task", "parentUuid": "command-exit-stdout", "timestamp": "2026-01-01T10:00:03.800Z", "cwd": "/fixtures/project", "origin": {"kind": "task-notification"}, "promptSource": "system", "message": {"role": "user", "content": "A background task finished."}}
{"type":"assistant","sessionId":"session-claude","uuid":"assistant-agent","parentUuid":"notice-task","timestamp":"2026-01-01T10:00:03.900Z","cwd":"/fixtures/project","message":{"role":"assistant","model":"claude-fixture","content":[{"type":"tool_use","id":"tool-agent-1","name":"Agent","input":{"subagent_type":"Explore","description":"Inspect the fixture subagent."}}]}}
{"type":"user","sessionId":"session-claude","uuid":"tool-result-agent","parentUuid":"assistant-agent","timestamp":"2026-01-01T10:00:03.950Z","cwd":"/fixtures/project","toolUseResult":{"status":"completed","agentId":"fixture","agentType":"Explore","resolvedModel":"claude-fixture-sonnet","totalDurationMs":1200,"totalTokens":345,"totalToolUseCount":2},"message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-agent-1","content":"Subagent complete."}]}}
{"type":"assistant","sessionId":"session-claude","uuid":"assistant-pending","parentUuid":"assistant-2","timestamp":"2026-01-01T10:00:04Z","cwd":"/fixtures/project","message":{"role":"assistant","model":"claude-fixture","content":[{"type":"tool_use","id":"tool-pending","name":"fixture_pending","input":{"path":"fixture-pending"}}]}}
{"type":"last-prompt","sessionId":"session-claude","lastPrompt":"Inspect the fixture.","leafUuid":"assistant-pending"}
{"type":"ai-title","sessionId":"session-claude","aiTitle":"Fixture session"}
{"type":"mode","sessionId":"session-claude","mode":"default"}
{"type":"permission-mode","sessionId":"session-claude","permissionMode":"default"}
{"type":"atis-latch","sessionId":"session-claude","atis":"fixture"}
"#;

/// A Codex rollout: an operator prompt, reasoning, a function call and its
/// output, an answer, and an unanswered custom tool call.
const CODEX_SESSION: &str = r#"{"timestamp":"2026-01-01T10:00:00Z","type":"session_meta","payload":{"id":"00000000-0000-0000-0000-000000000001","session_id":"00000000-0000-0000-0000-000000000001","timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project","model_provider":"openai"}}
{"timestamp":"2026-01-01T10:00:01Z","type":"turn_context","payload":{"cwd":"/fixtures/project","model":"gpt-fixture","effort":"high"}}
{"timestamp":"2026-01-01T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Inspect the fixture."}]}}
{"timestamp":"2026-01-01T10:00:03Z","type":"response_item","payload":{"type":"reasoning","id":"reasoning-1","summary":[{"type":"summary_text","text":"Consider the fixture."}],"encrypted_content":"fixture"}}
{"timestamp":"2026-01-01T10:00:04Z","type":"response_item","payload":{"type":"function_call","name":"fixture_tool","arguments":"{\"path\":\"fixture\"}","call_id":"call-1"}}
{"timestamp":"2026-01-01T10:00:04.500Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":500,"cached_input_tokens":0,"output_tokens":100,"reasoning_output_tokens":50,"total_tokens":600},"last_token_usage":{"input_tokens":500,"cached_input_tokens":0,"output_tokens":100,"reasoning_output_tokens":50,"total_tokens":600},"model_context_window":272000},"rate_limits":null}}
{"timestamp":"2026-01-01T10:00:05Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":"Tool complete."}}
{"timestamp":"2026-01-01T10:00:06Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Fixture inspected."}]}}
{"timestamp":"2026-01-01T10:00:06.500Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":1200,"cached_input_tokens":1000,"cache_write_input_tokens":0,"output_tokens":300,"total_tokens":1500},"last_token_usage":{"input_tokens":700,"cached_input_tokens":1000,"cache_write_input_tokens":0,"output_tokens":200,"total_tokens":900},"model_context_window":272000},"rate_limits":null}}
{"timestamp":"2026-01-01T10:00:06.700Z","type":"event_msg","payload":{"type":"token_count","info":null,"rate_limits":{"limit_id":"codex","primary":{"used_percent":12,"window_minutes":300,"resets_at":1767276000},"secondary":{"used_percent":92,"window_minutes":10080,"resets_at":1767607200},"credits":{"balance":"0","has_credits":false,"unlimited":false},"spend_control_reached":false,"rate_limit_reached":false,"rate_limit_reached_type":"primary","plan_type":"fixture"}}}
{"timestamp":"2026-01-01T10:00:06.800Z","type":"response_item","payload":{"type":"custom_tool_call","name":"fixture_pending","input":"check fixture","call_id":"call-pending","status":"completed","id":"ctc_fixture_pending"}}
{"timestamp":"2026-01-01T10:00:07Z","type":"event_msg","payload":{"type":"task_complete"}}
"#;

/// Recorded sessions laid out as their harnesses store them: Claude under a
/// project slug in its `projects` directory, Codex under a date path in its
/// `sessions` directory.
struct Recordings {
    root: PathBuf,
}

impl Recordings {
    fn new() -> Self {
        let root = scratch("dash-recordings");
        let claude = root.join("claude/-fixtures-project");
        fs::create_dir_all(&claude).unwrap();
        fs::write(claude.join("session-claude.jsonl"), CLAUDE_SESSION).unwrap();
        let codex = root.join("codex/2026/01/01");
        fs::create_dir_all(&codex).unwrap();
        fs::write(
            codex.join("rollout-2026-01-01T10-00-00-00000000-0000-0000-0000-000000000001.jsonl"),
            CODEX_SESSION,
        )
        .unwrap();
        Self { root }
    }

    fn read(&self, harness: &str, session: &str) -> exchange::Exchange {
        Stores::rooted(harness, self.root.join(harness))
            .unwrap()
            .read(harness, session, Limits::default())
            .unwrap()
    }
}

impl Drop for Recordings {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn message(entry: &exchange::Entry) -> Option<(Speaker, &str)> {
    match &entry.body {
        Body::Message(message) => Some((message.speaker, message.text.as_str())),
        Body::Tool(_) => None,
    }
}

fn tool(entry: &exchange::Entry) -> Option<&exchange::ToolAction> {
    match &entry.body {
        Body::Tool(action) => Some(action),
        Body::Message(_) => None,
    }
}

#[test]
fn exchange_reads_recordings_of_two_harnesses() {
    let recordings = Recordings::new();
    let claude = recordings.read("claude", "session-claude");
    assert_eq!(claude.harness, "claude");
    assert_eq!(claude.model.as_deref(), Some("claude-fixture"));
    assert_eq!(
        message(&claude.entries[0]),
        Some((Speaker::Operator, "Inspect the fixture."))
    );
    let call = tool(&claude.entries[1]).unwrap();
    assert_eq!(call.name, "fixture_tool");
    assert_eq!(call.input, "fixture");
    assert_eq!(
        call.result.as_ref().map(|result| result.text.as_str()),
        Some("Tool complete.")
    );
    assert_eq!(
        message(&claude.entries[2]),
        Some((Speaker::Assistant, "Fixture inspected."))
    );
    assert_eq!(
        message(&claude.entries[3]),
        Some((Speaker::Operator, "Check the ending."))
    );
    let agent = claude
        .entries
        .iter()
        .filter_map(tool)
        .find(|action| action.name == "Agent")
        .expect("the subagent call");
    assert_eq!(agent.input, "Inspect the fixture subagent.");
    let pending = tool(claude.entries.last().unwrap()).unwrap();
    assert_eq!(pending.name, "fixture_pending");
    assert_eq!(pending.result, None, "an unanswered call stays pending");
    assert_eq!(claude.omitted.get("reasoning"), Some(&1));
    assert_eq!(claude.omitted.get("control"), Some(&4));
    assert_eq!(claude.omitted.get("notice"), Some(&1));
    assert!(
        !claude.entries.iter().any(|entry| {
            message(entry).is_some_and(|(_, text)| text.contains("local-command-caveat"))
        }),
        "harness control messages are folded, not shown"
    );

    let codex = recordings.read("codex", "00000000-0000-0000-0000-000000000001");
    assert_eq!(codex.harness, "codex");
    assert_eq!(codex.model.as_deref(), Some("gpt-fixture (high)"));
    assert_eq!(
        message(&codex.entries[0]),
        Some((Speaker::Operator, "Inspect the fixture."))
    );
    let call = tool(&codex.entries[1]).unwrap();
    assert_eq!(
        (call.name.as_str(), call.input.as_str()),
        ("fixture_tool", "fixture")
    );
    assert_eq!(
        call.result.as_ref().map(|result| result.text.as_str()),
        Some("Tool complete.")
    );
    assert_eq!(
        message(&codex.entries[2]),
        Some((Speaker::Assistant, "Fixture inspected."))
    );
    let pending = tool(&codex.entries[3]).unwrap();
    assert_eq!(pending.name, "fixture_pending");
    assert_eq!(pending.input, "check fixture");
    assert_eq!(pending.result, None);
    assert_eq!(codex.omitted.get("reasoning"), Some(&1));

    let lines: Vec<String> = exchange::lines(&claude, 60)
        .into_iter()
        .map(|line| line.text)
        .collect();
    assert!(
        lines.iter().any(|line| line.starts_with("operator")),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"  Inspect the fixture.".to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"  ⚙ fixture_tool fixture → Tool complete.".to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"  ⚙ fixture_pending fixture-pending …".to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|line| line.contains("turns folded")),
        "{lines:?}"
    );
    assert_eq!(
        claude.latest(60).as_deref(),
        Some("⚙ fixture_pending fixture-pending …")
    );
}

#[test]
fn exchange_read_misses_name_an_absent_session() {
    let recordings = Recordings::new();
    let stores = Stores::rooted("codex", recordings.root.join("codex")).unwrap();
    let error = stores
        .read(
            "codex",
            "ffffffff-0000-0000-0000-000000000000",
            Limits::default(),
        )
        .unwrap_err();
    assert!(exchange::is_not_found(&error), "{error:#}");
    let wrong_store = stores
        .read("claude", "session-claude", Limits::default())
        .unwrap_err();
    assert!(!exchange::is_not_found(&wrong_store), "{wrong_store:#}");
    assert!(Stores::rooted("opencode", &recordings.root).is_err());
}

fn strip(line: &str) -> String {
    let mut text = String::new();
    let mut chars = line.chars();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            for next in chars.by_ref() {
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            text.push(ch);
        }
    }
    text
}

fn row(handle: &str, indicator: Indicator) -> Row {
    let now = Utc::now();
    let ended = (!indicator.live()).then(|| now - Span::seconds(30));
    Row {
        handle: handle.into(),
        label: handle
            .rsplit_once('-')
            .map_or(handle, |(label, _)| label)
            .into(),
        indicator,
        backend: "claude".into(),
        model: "fixture-model".into(),
        effort: "low".into(),
        arc: Some("dash-fixture".into()),
        dispatched: Some(now - Span::seconds(125)),
        ended,
        activity: if ended.is_some() {
            "done".into()
        } else {
            "⚙ Bash".into()
        },
        session: Some("session-claude".into()),
        progress: Progress::default(),
        steer: if indicator.live() {
            SteerSupport::Ready
        } else {
            SteerSupport::Blocked("run has ended; f queues a follow-up".into())
        },
    }
}

fn rows() -> Vec<Row> {
    vec![
        row("implement-1", Indicator::Running),
        row("review-2", Indicator::Stalled),
        row("explore-3", Indicator::Ready),
        row("explore-4", Indicator::Collected),
        row("implement-5", Indicator::Failed),
        row("review-6", Indicator::Cancelled),
        row("odd-7", Indicator::Unknown),
    ]
}

fn plain(frame: &dash::Frame) -> Vec<String> {
    frame.lines.iter().map(|line| strip(line)).collect()
}

#[test]
fn list_renders_glyphs_columns_and_truncation_at_several_widths() {
    let rows = rows();
    let state = DashState::default();
    let frame = dash::render(&rows, &state, None, 100, 12, Theme::COLOUR);
    let lines = plain(&frame);
    assert_eq!(lines.len(), 12);
    assert!(lines[0].starts_with("delegated runs"), "{}", lines[0]);
    assert!(lines[0].contains("1 running · 1 stalled · 1 ready · 7 shown"));
    let marks: Vec<char> = lines[1..8]
        .iter()
        .map(|line| line.chars().nth(1).unwrap())
        .collect();
    assert_eq!(marks, vec!['⣿', '!', '✓', '·', '✗', '⊘', '?']);
    assert!(
        lines[1].starts_with('›'),
        "the selected row is marked: {}",
        lines[1]
    );
    assert!(
        frame.lines[1].contains("\x1b[7m"),
        "the selected row is reversed"
    );
    assert!(
        frame.lines[3].contains("\x1b[1m\x1b[32m✓"),
        "ready glyph is bold green"
    );
    assert!(
        frame.lines[2].contains("\x1b[33m!"),
        "stalled glyph is yellow"
    );
    for line in &lines[1..8] {
        assert!(line.contains("claude fixture-model#low"), "{line}");
        assert!(line.contains("dash-fixture"), "{line}");
    }
    assert!(
        lines[1].contains(" 2m "),
        "elapsed since dispatch while live: {}",
        lines[1]
    );
    assert!(
        lines[3].contains(" 1m "),
        "dispatch to end once finished: {}",
        lines[3]
    );
    assert!(lines[1].contains("⚙ Bash"), "{}", lines[1]);
    assert!(lines[3].contains("done · 30s ago"), "{}", lines[3]);
    let column = |line: &str, needle: &str| line[..line.find(needle).unwrap()].chars().count();
    assert!(
        lines[1..8]
            .iter()
            .all(|line| column(line, "claude") == column(&lines[1], "claude")),
        "columns align: {lines:#?}"
    );
    assert!(
        lines[11].contains("j/k move") && lines[11].contains("s steer"),
        "{}",
        lines[11]
    );

    let spinning = dash::render(&rows, &state, None, 100, 12, Theme::COLOUR);
    assert_eq!(
        plain(&spinning)[1].chars().nth(1),
        Some('⣿'),
        "the truecolor running mark keeps its shape"
    );

    let narrow = plain(&dash::render(&rows, &state, None, 40, 12, Theme::PLAIN));
    for line in &narrow {
        assert!(line.chars().count() <= 40, "{line:?}");
    }
    assert!(
        !narrow[1].contains("dash-fixture"),
        "the arc column drops first: {}",
        narrow[1]
    );
    assert!(narrow[1].contains("implement"), "{}", narrow[1]);

    let mut long = rows.clone();
    long[0].label = "a-very-long-label-that-cannot-fit-the-column".into();
    let truncated = plain(&dash::render(&long, &state, None, 60, 12, Theme::PLAIN));
    assert!(
        truncated[1].contains("a-very-long… claude"),
        "a long label gives way before the route: {}",
        truncated[1]
    );
}

#[test]
fn list_bounds_the_rows_and_counts_the_hidden_ones() {
    let rows = rows();
    let mut state = DashState::default();
    let frame = dash::render(&rows, &state, None, 80, 6, Theme::PLAIN);
    let lines = plain(&frame);
    assert_eq!(lines.len(), 6);
    assert_eq!(
        frame.list_height, 3,
        "title, three rows, the hidden count and the footer"
    );
    assert!(
        lines[1].contains("implement-1") || lines[1].contains("implement"),
        "{}",
        lines[1]
    );
    assert_eq!(lines[4], "… 4 more runs");
    state.fit(&frame);
    for _ in 0..4 {
        state.handle(Key::Char('j'), &rows);
    }
    let scrolled = plain(&dash::render(&rows, &state, None, 80, 6, Theme::PLAIN));
    assert!(
        scrolled[3].starts_with('›'),
        "selection stays on screen: {scrolled:#?}"
    );
    assert!(scrolled[3].contains("implement"), "{}", scrolled[3]);
    assert_eq!(scrolled[4], "… 4 more runs");
    let tiny = plain(&dash::render(&rows, &state, None, 80, 3, Theme::PLAIN));
    assert_eq!(tiny.len(), 3, "no title below four lines: {tiny:#?}");
    assert!(tiny[0].starts_with('›'), "{tiny:#?}");
    assert_eq!(tiny[1], "… 6 more runs");
    let empty = plain(&dash::render(
        &[],
        &DashState::default(),
        None,
        80,
        5,
        Theme::PLAIN,
    ));
    assert_eq!(empty[1], "no runs");
}

fn detail(indicator: Indicator) -> Detail {
    let recordings = Recordings::new();
    let exchange = recordings.read("claude", "session-claude");
    let row = row("implement-1", indicator);
    Detail {
        row,
        exchange: ExchangeView::Loaded(exchange),
        report: Some("# Report\n\nAll good, nothing left.\n".into()),
    }
}

#[test]
fn detail_renders_the_exchange_and_the_report_a_key_away() {
    let rows = rows();
    let detail = detail(Indicator::Running);
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    let frame = dash::render(&rows, &state, Some(&detail), 80, 16, Theme::COLOUR);
    let lines = plain(&frame);
    assert_eq!(lines.len(), 16);
    assert!(
        lines[0].starts_with("⣿ implement-1  running · 2m  claude fixture-model#low  dash-fixture"),
        "{}",
        lines[0]
    );
    assert_eq!(lines[1], "  progress [p]   ▸ exchange [e]     report");
    let body = lines[2..15].join("\n");
    assert!(body.contains("operator"), "{body}");
    assert!(body.contains("  Inspect the fixture."), "{body}");
    assert!(
        body.contains("  ⚙ fixture_tool fixture → Tool complete."),
        "{body}"
    );
    assert!(body.contains("assistant"), "{body}");
    assert!(
        body.contains("  ⚙ fixture_pending fixture-pending …"),
        "{body}"
    );
    assert!(
        lines[15].contains("tab report") && lines[15].contains("j/k scroll"),
        "{}",
        lines[15]
    );
    assert!(frame.pane.0 > 0 && frame.pane.1 == 13, "{:?}", frame.pane);

    state.handle(Key::Tab, &rows);
    let report = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        80,
        16,
        Theme::PLAIN,
    ));
    assert_eq!(report[1], "  progress [p]     exchange [e]   ▸ report");
    assert!(
        report[2..]
            .iter()
            .any(|line| line == "All good, nothing left."),
        "{report:#?}"
    );
    assert!(report[15].contains("tab exchange"), "{}", report[15]);

    let waiting = Detail {
        exchange: ExchangeView::Waiting("the agent has not written to its session yet".into()),
        report: None,
        ..detail.clone()
    };
    state.handle(Key::Tab, &rows);
    let lines = plain(&dash::render(
        &rows,
        &state,
        Some(&waiting),
        80,
        8,
        Theme::PLAIN,
    ));
    assert_eq!(
        lines[2],
        "waiting: the agent has not written to its session yet"
    );
    state.handle(Key::Tab, &rows);
    let lines = plain(&dash::render(
        &rows,
        &state,
        Some(&waiting),
        80,
        8,
        Theme::PLAIN,
    ));
    assert_eq!(lines[2], "no report yet; the run is still going");

    let done = Detail {
        row: row("implement-1", Indicator::Ready),
        report: None,
        ..detail.clone()
    };
    let lines = plain(&dash::render(
        &rows,
        &state,
        Some(&done),
        80,
        8,
        Theme::PLAIN,
    ));
    assert!(lines[0].contains("ready · 1m · 30s ago"), "{}", lines[0]);
    assert_eq!(lines[2], "no report");

    let loading = plain(&dash::render(&rows, &state, None, 80, 8, Theme::PLAIN));
    assert_eq!(loading[2], "loading…");
}

#[test]
fn detail_wraps_scrolls_and_fits_small_screens() {
    let rows = rows();
    let detail = detail(Indicator::Running);
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    for (width, height) in [(80, 6), (30, 8), (20, 4), (12, 3), (5, 2)] {
        let frame = dash::render(&rows, &state, Some(&detail), width, height, Theme::COLOUR);
        assert_eq!(frame.lines.len(), height, "{width}x{height}");
        for line in &frame.lines {
            assert!(
                strip(line).chars().count() <= width,
                "{width}x{height}: {line:?}"
            );
        }
    }
    let frame = dash::render(&rows, &state, Some(&detail), 30, 10, Theme::PLAIN);
    let lines = plain(&frame);
    assert!(
        lines[2..9].iter().any(|line| line.ends_with("…")),
        "following the end shows the pending call last: {lines:#?}"
    );
    state.fit(&frame);
    state.handle(Key::Char('g'), &rows);
    let top = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        30,
        10,
        Theme::PLAIN,
    ));
    assert!(top[2].starts_with("("), "the fold note leads: {top:#?}");
    assert!(
        top[2..9].iter().any(|line| line.starts_with("operator")),
        "{top:#?}"
    );
    state.handle(Key::Char('j'), &rows);
    let down = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        30,
        10,
        Theme::PLAIN,
    ));
    assert_eq!(down[2], top[3], "one line down");
    state.handle(Key::Char('G'), &rows);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::Follow
        }
    );
}

#[test]
fn themes_keep_the_palette_or_only_attributes() {
    let rows = rows();
    let state = DashState::default();
    let colour = dash::render(&rows, &state, None, 80, 10, Theme::COLOUR);
    assert!(colour.lines.iter().any(|line| line.contains("\x1b[32m")));
    let plain_theme = dash::render(&rows, &state, None, 80, 10, Theme::PLAIN);
    assert!(
        !plain_theme.lines.iter().any(|line| line.contains("\x1b[3")),
        "no colour under NO_COLOR"
    );
    assert!(
        plain_theme.lines[1].contains("\x1b[7m"),
        "the selection still reverses"
    );
    assert!(
        plain_theme.lines[3].contains("\x1b[1m"),
        "ready rows stay bold"
    );
    let shape = |frame: &dash::Frame| -> Vec<String> {
        plain(frame)
            .iter()
            .map(|line| line.replace(['⣿', '⣯', '⣟'], "•"))
            .collect()
    };
    assert_eq!(
        shape(&colour),
        shape(&plain_theme),
        "styling changes no text beyond the running mark's frame"
    );
}

#[test]
fn list_keys_move_open_and_act() {
    let rows = rows();
    let mut state = DashState {
        list_height: 3,
        ..DashState::default()
    };
    assert_eq!(state.handle(Key::Char('k'), &rows), None);
    assert_eq!(state.selected, 0);
    assert_eq!(state.handle(Key::Char('j'), &rows), None);
    assert_eq!(state.handle(Key::Down, &rows), None);
    assert_eq!(state.selected, 2);
    assert_eq!(state.handle(Key::Up, &rows), None);
    assert_eq!(state.selected, 1);
    state.handle(Key::PageDown, &rows);
    assert_eq!((state.selected, state.first), (4, 2));
    state.handle(Key::PageUp, &rows);
    assert_eq!((state.selected, state.first), (1, 1));
    state.handle(Key::Char('G'), &rows);
    assert_eq!((state.selected, state.first), (6, 4));
    state.handle(Key::Char('g'), &rows);
    assert_eq!((state.selected, state.first), (0, 0));
    for _ in 0..20 {
        state.handle(Key::Char('j'), &rows);
    }
    assert_eq!(state.selected, 6, "movement clamps at the end");

    state.handle(Key::Char('g'), &rows);
    assert_eq!(state.handle(Key::Char('r'), &rows), Some(Action::Refresh));
    assert_eq!(
        state.handle(Key::Char('a'), &rows),
        Some(Action::Ack("implement-1".into()))
    );
    assert_eq!(
        state.handle(Key::Char('f'), &rows),
        Some(Action::Queue("implement-1".into()))
    );
    assert_eq!(
        state.handle(Key::Char('s'), &rows),
        Some(Action::Steer("implement-1".into()))
    );
    assert_eq!(state.handle(Key::Enter, &rows), None);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Progress,
            scroll: Scroll::Follow
        }
    );
    assert_eq!(state.handle(Key::Char('q'), &rows), Some(Action::Quit));
    assert_eq!(state.handle(Key::CtrlC, &rows), Some(Action::Quit));
    let mut listing = DashState::default();
    assert_eq!(listing.handle(Key::Char('q'), &rows), Some(Action::Quit));
    assert_eq!(listing.handle(Key::CtrlC, &rows), Some(Action::Quit));
    assert_eq!(
        listing.handle(Key::Char('x'), &rows),
        None,
        "unknown keys do nothing"
    );
    assert_eq!(listing.handle(Key::Enter, &[]), None);
    assert_eq!(listing.mode, Mode::List, "nothing to open without rows");
}

#[test]
fn steer_is_offered_only_where_it_can_reach() {
    let rows = rows();
    let mut state = DashState::default();
    assert!(
        state.footer(&rows, 120).contains("s steer"),
        "{}",
        state.footer(&rows, 120)
    );
    state.handle(Key::Char('j'), &rows);
    state.handle(Key::Char('j'), &rows);
    assert_eq!(state.selected, 2, "a finished run");
    assert!(
        !state.footer(&rows, 120).contains("s steer"),
        "{}",
        state.footer(&rows, 120)
    );
    assert_eq!(
        state.handle(Key::Char('s'), &rows),
        Some(Action::Steer("explore-3".into())),
        "the worker validates intent against current owner state"
    );
    assert_eq!(
        state.handle(Key::Char('f'), &rows),
        Some(Action::Queue("explore-3".into())),
        "queueing a follow-up is offered for every run"
    );
    assert!(
        state.footer(&rows, 120).starts_with("j/k move"),
        "the notice cleared on the key"
    );
}

#[test]
fn side_keys_open_and_return_like_enter_and_back() {
    let rows = rows();
    let mut state = DashState::default();
    assert_eq!(dash::parse_keys(b"\x1b[C"), vec![Key::Right]);
    assert_eq!(dash::parse_keys(b"\x1b[D"), vec![Key::Left]);
    for (open, back) in [(Key::Char('l'), Key::Char('h')), (Key::Right, Key::Left)] {
        state.handle(open, &rows);
        assert!(
            matches!(state.mode, Mode::Detail { .. }),
            "{open:?} opens the run"
        );
        state.handle(back, &rows);
        assert_eq!(state.mode, Mode::List, "{back:?} returns to the list");
    }
    assert_eq!(state.selected, 0, "the selection is kept");
}

#[test]
fn detail_keys_scroll_switch_panes_and_return_to_the_list() {
    let rows = rows();
    let mut state = DashState::default();
    state.handle(Key::Char('j'), &rows);
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    state.pane_extent = (40, 10);
    let opened = state.clone();
    assert_eq!(state.handle(Key::Char('k'), &rows), None);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::At(29)
        }
    );
    state.handle(Key::Up, &rows);
    state.handle(Key::Down, &rows);
    state.handle(Key::Char('j'), &rows);
    assert_eq!(
        state.mode, opened.mode,
        "back at the end means following it"
    );
    state.handle(Key::Tab, &rows);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Report,
            scroll: Scroll::Follow
        }
    );
    assert!(state.footer(&rows, 120).contains("tab exchange"));
    state.handle(Key::Tab, &rows);
    assert_eq!(state.mode, opened.mode);
    assert_eq!(state.handle(Key::Char('r'), &rows), Some(Action::Refresh));
    assert_eq!(
        state.handle(Key::Char('a'), &rows),
        Some(Action::Ack("review-2".into()))
    );
    assert_eq!(
        state.handle(Key::Char('s'), &rows),
        Some(Action::Steer("review-2".into()))
    );
    assert_eq!(
        state.handle(Key::Char('f'), &rows),
        Some(Action::Queue("review-2".into()))
    );
    assert_eq!(state.mode, opened.mode, "actions keep the detail open");

    for back in [Key::Esc, Key::Backspace, Key::Enter] {
        let mut state = opened.clone();
        assert_eq!(state.handle(back, &rows), None, "{back:?}");
        assert_eq!(state.mode, Mode::List, "{back:?}");
        assert_eq!(state.selected, 1, "{back:?}: the selection is kept");
    }
    let mut quitting = opened.clone();
    assert_eq!(quitting.handle(Key::Char('q'), &rows), Some(Action::Quit));
    assert_eq!(quitting.handle(Key::CtrlC, &rows), Some(Action::Quit));
}

#[test]
fn cancel_asks_first_and_declining_restores_the_state_exactly() {
    let rows = rows();
    for open in [false, true] {
        let mut state = DashState::default();
        state.handle(Key::Char('j'), &rows);
        if open {
            state.handle(Key::Enter, &rows);
            state.handle(Key::Char('e'), &rows);
            state.handle(Key::Tab, &rows);
        }
        let before = state.clone();
        assert_eq!(state.handle(Key::Char('c'), &rows), None);
        assert_eq!(state.confirm.as_deref(), Some("review-2"));
        assert_eq!(state.footer(&rows, 120), "cancel review-2? y/N");
        assert_eq!(state.mode, before.mode, "asking changes no mode");
        for decline in [Key::Char('n'), Key::Esc, Key::Enter, Key::Char('j')] {
            let mut state = state.clone();
            assert_eq!(state.handle(decline, &rows), None, "{decline:?}");
            assert_eq!(state, before, "{decline:?} restores the state exactly");
            assert_eq!(state.footer(&rows, 120), before.footer(&rows, 120));
        }
        assert_eq!(
            state.handle(Key::Char('y'), &rows),
            Some(Action::Cancel("review-2".into()))
        );
        assert_eq!(state.confirm, None);
        assert_eq!(state.mode, before.mode, "confirming keeps the mode");
    }
}

#[test]
fn notices_expire_while_pending_actions_keep_progress() {
    let rows = rows();
    let mut state = DashState::default();
    let hints = state.footer(&rows, 120);
    assert!(
        hints.starts_with("j/k move  enter open  c cancel  a collect"),
        "{hints}"
    );

    state.notify("queue: nothing written, nothing sent");
    assert_eq!(
        state.footer(&rows, 120),
        "queue: nothing written, nothing sent"
    );
    state.handle(Key::Char('k'), &rows);
    assert_eq!(state.footer(&rows, 120), hints, "any key clears a notice");

    state.notify("steer implement-1: applied");
    state.expire(Instant::now());
    assert_eq!(
        state.footer(&rows, 120),
        "steer implement-1: applied",
        "a fresh notice stays"
    );
    state.expire(Instant::now() + dash::NOTICE_TTL);
    assert_eq!(state.footer(&rows, 120), hints, "an expired notice goes");

    state
        .progress
        .insert("review-2".into(), "cancelling review-2".into());
    assert_eq!(state.footer(&rows, 120), "cancelling review-2…");
    state.handle(Key::Char('j'), &rows);
    assert_eq!(
        state.footer(&rows, 120),
        "cancelling review-2…",
        "a key leaves progress showing"
    );
    state.notify("steer implement-1: applied");
    assert_eq!(
        state.footer(&rows, 120),
        "steer implement-1: applied  ·  cancelling review-2…"
    );
}

#[test]
fn frames_keep_their_shape_across_mode_changes() {
    let rows = rows();
    let detail = detail(Indicator::Running);
    let mut state = DashState::default();
    // One instant for every frame: the running mark alternates with the clock.
    let now = Utc::now();
    let list = dash::render_at(&rows, &state, None, 80, 12, Theme::PLAIN, now);
    state.fit(&list);
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    let opened = dash::render_at(&rows, &state, Some(&detail), 80, 12, Theme::PLAIN, now);
    state.fit(&opened);
    state.handle(Key::Tab, &rows);
    let report = dash::render_at(&rows, &state, Some(&detail), 80, 12, Theme::PLAIN, now);
    state.handle(Key::Esc, &rows);
    let back = dash::render_at(&rows, &state, None, 80, 12, Theme::PLAIN, now);
    for frame in [&list, &opened, &report, &back] {
        assert_eq!(frame.lines.len(), 12);
    }
    assert_eq!(
        plain(&list)[1..11],
        plain(&back)[1..11],
        "the list returns as it was"
    );
    assert_eq!(plain(&list)[0], plain(&back)[0]);
    assert_ne!(
        plain(&list)[11],
        plain(&opened)[11],
        "the hints follow the mode"
    );
    assert_eq!(plain(&list)[11], plain(&back)[11]);
}

#[test]
fn hints_compact_to_the_width() {
    let rows = rows();
    let state = DashState::default();
    assert_eq!(
        state.footer(&rows, 120),
        "j/k move  enter open  c cancel  a collect  s steer  f queue  r refresh  q quit"
    );
    assert_eq!(
        state.footer(&rows, 72),
        "j/k move enter open c cancel a collect s steer f queue r refresh q quit"
    );
    assert_eq!(state.footer(&rows, 30), "j/k enter c a s f r q");
    let frame = dash::render(&rows, &state, None, 30, 5, Theme::PLAIN);
    assert_eq!(plain(&frame)[4], "j/k enter c a s f r q");
}

const HOSTILE: &str = "visible\x1b]0;owned\x07\x1b[2J\t\r\x08\u{009b}2J\x00end";

fn assert_terminal_safe(text: &str) {
    let mut rest = text;
    while let Some(index) = rest.find('\x1b') {
        assert!(rest[..index].chars().all(|ch| !ch.is_control()), "{text:?}");
        rest = &rest[index..];
        let mut allowed: Vec<String> = [
            "\x1b[0m", "\x1b[1m", "\x1b[2m", "\x1b[7m", "\x1b[31m", "\x1b[32m", "\x1b[33m",
            "\x1b[34m", "\x1b[35m", "\x1b[36m",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        if let Some(rgb) = rest.strip_prefix("\x1b[38;2;") {
            let end = rgb.find('m').unwrap_or(0);
            let channels: Vec<&str> = rgb[..end].split(';').collect();
            if channels.len() == 3 && channels.iter().all(|value| value.parse::<u8>().is_ok()) {
                allowed.push(format!("\x1b[38;2;{}m", &rgb[..end]));
            }
        }
        let style = allowed
            .iter()
            .find(|style| rest.starts_with(style.as_str()));
        assert!(style.is_some(), "run text emitted an escape: {text:?}");
        rest = &rest[style.unwrap().len()..];
    }
    assert!(rest.chars().all(|ch| !ch.is_control()), "{text:?}");
}

#[test]
fn regression_all_run_text_is_terminal_safe() {
    let mut run = row("safe-1", Indicator::Running);
    run.handle = HOSTILE.into();
    run.label = HOSTILE.into();
    run.backend = HOSTILE.into();
    run.model = HOSTILE.into();
    run.effort = HOSTILE.into();
    run.arc = Some(HOSTILE.into());
    run.activity = HOSTILE.into();
    run.progress.assistant = Some(HOSTILE.into());
    let runs = vec![run.clone()];
    let mut state = DashState::default();
    for line in dash::render(&runs, &state, None, 500, 10, Theme::COLOUR).lines {
        assert_terminal_safe(&line);
    }
    assert_terminal_safe(&dash::plain_line(&run, Utc::now()));
    let mut detail = detail(Indicator::Running);
    detail.row = run;
    detail.report = Some(HOSTILE.into());
    if let ExchangeView::Loaded(exchange) = &mut detail.exchange {
        exchange.notes.push(HOSTILE.into());
        exchange.omitted.insert(HOSTILE.into(), 1);
        for entry in &mut exchange.entries {
            match &mut entry.body {
                Body::Message(message) => message.text = HOSTILE.into(),
                Body::Tool(tool) => {
                    tool.name = HOSTILE.into();
                    tool.input = HOSTILE.into();
                    if let Some(result) = &mut tool.result {
                        result.text = HOSTILE.into();
                    }
                }
            }
        }
        for line in exchange::lines(exchange, 500) {
            assert_terminal_safe(&line.text);
        }
        assert_terminal_safe(&exchange.latest(500).unwrap());
    }
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    for pane in [Pane::Progress, Pane::Exchange, Pane::Report] {
        state.mode = Mode::Detail {
            pane,
            scroll: Scroll::At(0),
        };
        for line in dash::render(&runs, &state, Some(&detail), 500, 100, Theme::COLOUR).lines {
            assert_terminal_safe(&line);
        }
    }
    for exchange in [
        ExchangeView::Waiting(HOSTILE.into()),
        ExchangeView::Failed(HOSTILE.into()),
    ] {
        detail.exchange = exchange;
        state.mode = Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::Follow,
        };
        for line in dash::render(&runs, &state, Some(&detail), 500, 10, Theme::COLOUR).lines {
            assert_terminal_safe(&line);
        }
    }
    state.notify(HOSTILE);
    for line in dash::render(&runs, &state, Some(&detail), 500, 10, Theme::COLOUR).lines {
        assert_terminal_safe(&line);
    }
    state.notice = None;
    state.progress.insert("safe-1".into(), HOSTILE.into());
    for line in dash::render(&runs, &state, Some(&detail), 500, 10, Theme::COLOUR).lines {
        assert_terminal_safe(&line);
    }
    state.confirm = Some(HOSTILE.into());
    for line in dash::render(&runs, &state, Some(&detail), 500, 10, Theme::COLOUR).lines {
        assert_terminal_safe(&line);
    }
}

#[test]
fn regression_wide_and_combining_text_fits_tiny_frames() {
    let mut detail = detail(Indicator::Running);
    detail.row.label = "界界e\u{301}".repeat(30);
    detail.report = Some("界界e\u{301}".repeat(30));
    if let ExchangeView::Loaded(exchange) = &mut detail.exchange {
        for entry in &mut exchange.entries {
            if let Body::Message(message) = &mut entry.body {
                message.text = "界界e\u{301}".repeat(30);
            }
        }
    }
    let runs = vec![detail.row.clone()];
    let mut state = DashState::default();
    for mode in [
        Mode::List,
        Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::At(0),
        },
        Mode::Detail {
            pane: Pane::Report,
            scroll: Scroll::At(0),
        },
    ] {
        state.mode = mode;
        for width in 0..=40 {
            for line in plain(&dash::render(
                &runs,
                &state,
                Some(&detail),
                width,
                30,
                Theme::COLOUR,
            )) {
                let cells: usize = line
                    .chars()
                    .map(|ch| match ch {
                        '界' => 2,
                        '\u{301}' => 0,
                        _ => 1,
                    })
                    .sum();
                assert!(cells <= width, "width {width}, {cells} cells: {line:?}");
            }
        }
    }
}

#[test]
fn regression_detail_and_cancel_keep_identity_when_rows_change() {
    let mut runs = rows();
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    runs.swap(0, 1);
    state.handle(Key::Char('c'), &runs);
    assert_eq!(state.confirm.as_deref(), Some("implement-1"));
    assert_eq!(
        state.handle(Key::Char('y'), &runs),
        Some(Action::Cancel("implement-1".into()))
    );
    runs.retain(|run| run.handle != "implement-1");
    let frame = plain(&dash::render(&runs, &state, None, 100, 10, Theme::PLAIN));
    assert!(
        frame
            .iter()
            .any(|line| line.contains("implement-1") && line.contains("unavailable")),
        "{frame:?}"
    );
    assert_eq!(state.handle(Key::Char('c'), &runs), None);
    assert_eq!(state.confirm, None);
}

#[test]
fn regression_busy_run_refuses_second_composition() {
    let runs = rows();
    let mut state = DashState::default();
    state
        .progress
        .insert("implement-1".into(), "steer implement-1".into());
    for key in ['s', 'f', 'c', 'a'] {
        assert_eq!(state.handle(Key::Char(key), &runs), None);
        assert!(state.footer(&runs, 120).contains("pending"));
    }
}

#[test]
fn regression_steering_uses_channel_state() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch_with("s", Some(&gate), &["--steerable"]);
    let paths = fixture.paths(&handle);
    let mut meta = paths.read_meta().unwrap();
    meta.backend = "codex".into();
    meta.argv = vec!["app-server".into()];
    paths.write_meta(&meta).unwrap();
    fs::write(
        paths.dir.join("controls.json"),
        r#"{"codex_live_turn":{"thread_id":"fixture-thread","turn_id":"fixture-turn"}}"#,
    )
    .unwrap();
    let codex = dash::rows(&fixture.store(), &Scope::All).remove(0);
    meta.backend = "claude".into();
    meta.argv = vec![
        "claude".into(),
        "--input-format".into(),
        "stream-json".into(),
    ];
    paths.write_meta(&meta).unwrap();
    fs::write(paths.dir.join("controls.json"), r#"{"input_closed":true}"#).unwrap();
    let claude = dash::rows(&fixture.store(), &Scope::All).remove(0);
    fs::write(gate, "").unwrap();
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    assert_eq!(codex.steer, SteerSupport::Ready);
    assert!(
        matches!(claude.steer, SteerSupport::Blocked(reason) if reason.contains("input closed"))
    );
}

#[test]
fn regression_panes_keep_independent_scroll() {
    let runs = rows();
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    state.pane_extent = (40, 10);
    state.handle(Key::Char('g'), &runs);
    state.handle(Key::Down, &runs);
    let held = state.mode;
    state.handle(Key::Tab, &runs);
    state.handle(Key::Char('G'), &runs);
    state.handle(Key::Tab, &runs);
    assert_eq!(state.mode, held);
}

#[test]
fn regression_split_arrow_is_not_escape() {
    let mut decoder = dash::InputDecoder::default();
    let now = Instant::now();
    let mut keys = decoder.feed(b"\x1b", now);
    keys.extend(decoder.feed(b"[A", now + Duration::from_millis(5)));
    assert_eq!(keys, vec![Key::Up]);
}

#[test]
fn regression_quit_works_during_confirmation() {
    let runs = rows();
    for key in [Key::Char('q'), Key::CtrlC] {
        let mut state = DashState::default();
        state.handle(Key::Char('c'), &runs);
        assert_eq!(state.handle(key, &runs), Some(Action::Quit));
    }
}

#[test]
fn regression_input_decoder_retains_every_sequence_boundary() {
    for (sequence, expected) in [
        (b"\x1b[A".as_slice(), Key::Up),
        (b"\x1bOB".as_slice(), Key::Down),
        (b"\x1b[5~".as_slice(), Key::PageUp),
        (b"\x1b[6~".as_slice(), Key::PageDown),
    ] {
        for split in 1..sequence.len() {
            let now = Instant::now();
            let mut decoder = dash::InputDecoder::default();
            assert!(decoder.feed(&sequence[..split], now).is_empty());
            assert_eq!(
                decoder.feed(&sequence[split..], now + Duration::from_millis(5)),
                vec![expected]
            );
            assert!(decoder.expire(now + dash::ESC_TIMEOUT).is_empty());
        }
    }
    let now = Instant::now();
    let mut decoder = dash::InputDecoder::default();
    assert!(decoder.feed(b"\x1b", now).is_empty());
    assert!(decoder.expire(now + Duration::from_millis(5)).is_empty());
    assert_eq!(decoder.expire(now + dash::ESC_TIMEOUT), vec![Key::Esc]);
    assert!(decoder.feed(b"\x1b[", now + dash::ESC_TIMEOUT).is_empty());
    assert_eq!(
        decoder.feed(b"\x03", now + dash::ESC_TIMEOUT),
        vec![Key::CtrlC]
    );
}

#[test]
fn regression_confirmation_disappearance_never_retargets() {
    let mut runs = rows();
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    state.handle(Key::Char('c'), &runs);
    runs.swap(0, 1);
    assert_eq!(
        state.handle(Key::Char('y'), &runs),
        Some(Action::Cancel("implement-1".into()))
    );
    state.handle(Key::Char('c'), &runs);
    runs.retain(|run| run.handle != "implement-1");
    assert_eq!(state.handle(Key::Char('y'), &runs), None);
    assert!(state.footer(&runs, 120).contains("implement-1 unavailable"));
    state.handle(Key::Esc, &runs);
    assert!(state.footer(&runs, 120).contains("implement-1 unavailable"));
}

struct Pty {
    child: std::process::Child,
    master: fs::File,
    slave: fs::File,
    original: libc::termios,
    output: String,
}

impl Pty {
    fn start(fixture: &Fixture) -> Self {
        use std::os::fd::{AsRawFd, FromRawFd};
        use std::os::unix::process::CommandExt;
        let mut master = -1;
        let mut slave = -1;
        let size = libc::winsize {
            ws_row: 12,
            ws_col: 120,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null(),
                    &size,
                )
            },
            0
        );
        let master = unsafe { fs::File::from_raw_fd(master) };
        let slave = unsafe { fs::File::from_raw_fd(slave) };
        let mut original = std::mem::MaybeUninit::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), original.as_mut_ptr()) },
            0
        );
        let mut command = fixture.command();
        command
            .args(["dash", "--all"])
            .env("TERM", "xterm")
            .env("HOME", &fixture.root)
            .env("CODEX_HOME", fixture.root.join("codex"))
            .env("CLAUDE_CONFIG_DIR", fixture.root.join("claude"))
            .env("EDITOR", fixture.bin.join("editor"))
            .stdin(slave.try_clone().unwrap())
            .stdout(slave.try_clone().unwrap())
            .stderr(slave.try_clone().unwrap());
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        assert_ne!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) },
            -1
        );
        Self {
            child,
            master,
            slave,
            original: unsafe { original.assume_init() },
            output: String::new(),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        use std::io::Write;
        self.output.clear();
        self.master.write_all(bytes).unwrap();
    }

    fn read(&mut self) {
        use std::io::Read;
        let mut buffer = [0; 8192];
        loop {
            match self.master.read(&mut buffer) {
                Ok(0) => break,
                Ok(size) => self
                    .output
                    .push_str(&String::from_utf8_lossy(&buffer[..size])),
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.raw_os_error() == Some(libc::EIO) =>
                {
                    break
                }
                Err(error) => panic!("PTY read: {error}"),
            }
        }
    }

    fn wait_text(&mut self, text: &str) {
        self.wait_any_text(&[text]);
    }

    /// Wait until the output holds one of `texts`, returning its index.
    fn wait_any_text(&mut self, texts: &[&str]) -> usize {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            self.read();
            if let Some(found) = texts.iter().position(|text| self.output.contains(text)) {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "no {texts:?} in {:?}",
                self.output
            );
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "dash exited: {:?}",
                self.output
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn exited_within(&mut self, duration: Duration) -> bool {
        self.status_within(duration).is_some_and(|status| {
            assert!(status.success(), "{status}: {:?}", self.output);
            true
        })
    }

    fn status_within(&mut self, duration: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + duration;
        loop {
            self.read();
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn assert_restored(&mut self) {
        use std::os::fd::AsRawFd;
        self.read();
        let mut restored = std::mem::MaybeUninit::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(self.slave.as_raw_fd(), restored.as_mut_ptr()) },
            0
        );
        let restored = unsafe { restored.assume_init() };
        assert_eq!(restored.c_lflag, self.original.c_lflag);
        assert_eq!(restored.c_iflag, self.original.c_iflag);
        assert_eq!(restored.c_oflag, self.original.c_oflag);
        assert_eq!(restored.c_cc, self.original.c_cc);
        assert!(
            self.output.contains("\x1b[?25h") && self.output.contains("\x1b[?1049l"),
            "{:?}",
            self.output
        );
    }
}

impl Drop for Pty {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn owner_lock(paths: &agent_delegate::RunPaths, name: &str) -> fs::File {
    use std::os::fd::AsRawFd;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(paths.dir.join(name))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        assert!(Instant::now() < deadline, "could not hold {name}");
        thread::sleep(Duration::from_millis(5));
    }
    file
}

fn contended_owner_exit(keys: &[u8], signal: Option<i32>, control_change: bool, lock_name: &str) {
    use std::os::unix::process::ExitStatusExt;
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch_with("locked", Some(&gate), &["--steerable"]);
    let paths = fixture.paths(&handle);
    release.1 = Some(paths.clone());
    executable::write_executable(&fixture.bin.join("editor"), "#!/bin/sh\nexit 0\n");

    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    let lock = owner_lock(&paths, lock_name);
    if control_change {
        fs::write(paths.dir.join("controls.json"), r#"{"input_closed":true}"#).unwrap();
    }
    if keys == b"s\x03" {
        pty.send(b"s");
        thread::sleep(Duration::from_millis(100));
        pty.send(b"\x03");
    } else {
        pty.send(keys);
    }
    if let Some(signal) = signal {
        // Allow the action key to reach admission before sending the signal.
        thread::sleep(Duration::from_millis(100));
        assert_eq!(unsafe { libc::kill(pty.child.id() as i32, signal) }, 0);
    }
    let status = pty.status_within(Duration::from_secs(1));
    let responsive = status.is_some();
    drop(lock);
    let status = status
        .or_else(|| pty.status_within(Duration::from_secs(10)))
        .expect("dash did not exit after owner release");
    if let Some(signal) = signal {
        assert_eq!(status.signal(), Some(signal));
    } else {
        assert!(status.success(), "{status}: {:?}", pty.output);
    }
    pty.assert_restored();
    assert!(
        responsive,
        "owner lock blocked quit/signal: {:?}",
        pty.output
    );
}

#[test]
fn regression_owner_lock_steer_ctrl_c_restores_promptly() {
    contended_owner_exit(b"s\x03", None, false, ".lifecycle.lock");
}

#[test]
fn regression_owner_lock_steer_sigterm_restores_promptly() {
    contended_owner_exit(b"s", Some(libc::SIGTERM), false, ".lifecycle.lock");
}

#[test]
fn regression_owner_lock_refresh_quit_restores_promptly() {
    contended_owner_exit(b"rq", None, false, ".lifecycle.lock");
}

#[test]
fn regression_owner_lock_event_refresh_ctrl_c_restores_promptly() {
    contended_owner_exit(b"\x03", None, true, ".lifecycle.lock");
}

#[test]
fn regression_events_lock_steer_ctrl_c_restores_promptly() {
    contended_owner_exit(b"s\x03", None, false, ".events.lock");
}

#[test]
fn regression_contended_control_refresh_retries_without_another_event() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch_with("locked", Some(&gate), &["--steerable"]);
    let paths = fixture.paths(&handle);
    release.1 = Some(paths.clone());
    fixture.await_started(&handle, Instant::now() + EVENT_WAIT);
    // Held before the dash starts, the lock leaves no row read in flight that
    // could see the control change below without contending for it.
    let lock = owner_lock(&paths, ".lifecycle.lock");
    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    pty.output.clear();
    fs::write(paths.dir.join("controls.json"), r#"{"input_closed":true}"#).unwrap();
    // Each row read gives up on the lock after half a second. Holding it well
    // past the reads the write started leaves only a retry to see the release.
    let outlast = Instant::now() + Duration::from_millis(1500);
    let deadline = Instant::now() + EVENT_WAIT;
    while Instant::now() < outlast || pty.output.matches("\x1b[H").count() < 2 {
        assert!(Instant::now() < deadline, "redraws stopped");
        pty.read();
        thread::sleep(Duration::from_millis(5));
    }
    assert!(pty.output.contains("s steer"), "last known rows were lost");
    drop(lock);
    // The run rewrites its metadata a few seconds later; a dash that waited
    // for that event instead of retrying would miss this bound.
    let deadline = Instant::now() + Duration::from_secs(2).mul_f64(run_wait::load_scale());
    loop {
        pty.read();
        let frame = pty.output.rsplit("\x1b[H").next().unwrap();
        if frame.contains("q quit") && !frame.contains("s steer") {
            break;
        }
        assert!(Instant::now() < deadline, "control change was not retried");
        thread::sleep(Duration::from_millis(5));
    }
    pty.send(b"q");
    assert!(pty.exited_within(Duration::from_secs(1)));
    pty.assert_restored();
}

#[test]
fn regression_editor_message_file_read_is_bounded() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch_with("message-fifo", Some(&gate), &["--steerable"]);
    release.1 = Some(fixture.paths(&handle));
    executable::write_executable(&fixture.bin.join("editor"), "#!/bin/sh\npython3 -c 'import os, sys; os.unlink(sys.argv[1]); os.mkfifo(sys.argv[1])' \"$1\"\n");

    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    pty.send(b"s");
    pty.wait_text("steer failed: message file is not a regular file");
    pty.send(b"q");
    assert!(pty.exited_within(Duration::from_secs(1)));
    pty.assert_restored();
}

#[test]
fn regression_owner_lock_admission_is_pending_then_refuses_and_recovers() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch_with("locked", Some(&gate), &["--steerable"]);
    let paths = fixture.paths(&handle);
    release.1 = Some(paths.clone());
    let calls = fixture.root.join("editor-calls");
    executable::write_executable(
        &fixture.bin.join("editor"),
        format!("#!/bin/sh\nprintf 'call\\n' >> '{}'\n", calls.display()),
    );

    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    let lock = owner_lock(&paths, ".lifecycle.lock");
    // One write delivers both keys in one read, so `f` arrives while the
    // steer check is pending however late the dash gets to run.
    pty.send(b"sf");
    pty.wait_text(&format!("checking steer {handle}"));
    pty.wait_text(&format!("action pending for {handle}"));
    pty.wait_text("steer unavailable: run state is busy; try again");
    assert!(!calls.exists(), "editor opened during owner contention");
    drop(lock);
    let deadline = Instant::now() + EVENT_WAIT;
    loop {
        // Any key clears the last notice; the key hints show none is left to
        // be mistaken for this attempt's outcome.
        pty.send(b"j");
        pty.wait_text("s steer");
        pty.send(b"s");
        let outcome = pty.wait_any_text(&[
            "steer: nothing written, nothing sent",
            "steer unavailable: run state is busy; try again",
        ]);
        if outcome == 0 {
            break;
        }
        // A check that outlives its half-second bound is refused; the
        // documented recovery is to try again.
        assert!(Instant::now() < deadline, "admission never recovered");
    }
    assert_eq!(fs::read_to_string(calls).unwrap().lines().count(), 1);
    pty.send(b"q");
    assert!(pty.exited_within(Duration::from_secs(1)));
    pty.assert_restored();
}

#[test]
fn regression_nonregular_row_state_keeps_quit_responsive() {
    let fixture = Fixture::new();
    let handle = fixture.launch("fifo", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let meta = fs::read(&paths.meta).unwrap();
    fs::remove_file(&paths.meta).unwrap();
    let path = std::ffi::CString::new(paths.meta.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let mut pty = Pty::start(&fixture);
    pty.wait_text("1 shown");
    pty.send(b"q");
    let responsive = pty.exited_within(Duration::from_secs(1));
    fs::remove_file(&paths.meta).unwrap();
    fs::write(&paths.meta, meta).unwrap();
    if !responsive {
        assert!(pty.exited_within(Duration::from_secs(5)));
    }
    pty.assert_restored();
    assert!(responsive, "nonregular row state blocked quit");
}

#[test]
fn regression_nonregular_action_state_is_refused_and_keeps_quit_responsive() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch_with("control-fifo", Some(&gate), &["--steerable"]);
    let paths = fixture.paths(&handle);
    release.1 = Some(paths.clone());
    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    let control = paths.dir.join("controls.json");
    if control.exists() {
        fs::remove_file(&control).unwrap();
    }
    let path = std::ffi::CString::new(control.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    pty.send(b"s");
    pty.wait_text("steer unavailable: run state could not be read; try again");
    pty.send(b"q");
    let responsive = pty.exited_within(Duration::from_secs(1));
    fs::remove_file(&control).unwrap();
    fs::write(&control, "{}").unwrap();
    if !responsive {
        assert!(pty.exited_within(Duration::from_secs(5)));
    }
    pty.assert_restored();
    assert!(responsive, "nonregular control state blocked quit");
}

#[test]
fn regression_detail_io_keeps_quit_responsive() {
    use std::os::unix::fs::OpenOptionsExt;
    let fixture = Fixture::new();
    let handle = fixture.launch("s", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    fs::remove_file(&paths.report).unwrap();
    let path = std::ffi::CString::new(paths.report.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let mut pty = Pty::start(&fixture);
    pty.wait_text("enter open");
    pty.send(b"\r");
    pty.wait_text("no assistant line yet");
    let idle = fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&paths.report)
        .unwrap_err();
    assert_eq!(
        idle.raw_os_error(),
        Some(libc::ENXIO),
        "progress opened the report reader"
    );
    pty.send(b"e");
    let deadline = Instant::now() + EVENT_WAIT;
    let writer = loop {
        match fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&paths.report)
        {
            Ok(writer) => break writer,
            Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("FIFO writer: {error}"),
        }
    };
    pty.send(b"q");
    let responsive = pty.exited_within(Duration::from_secs(1));
    drop(writer);
    if !responsive {
        assert!(pty.exited_within(EVENT_WAIT));
    }
    pty.assert_restored();
    assert!(
        responsive,
        "detail IO blocked quit until the recording/report read finished"
    );
}

#[test]
fn regression_real_completion_clears_progress_through_loop() {
    let fixture = Fixture::new();
    let handle = fixture.launch("s", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let mut pty = Pty::start(&fixture);
    pty.wait_text("enter open");
    pty.send(b"a");
    pty.wait_text(&format!("collected {handle}"));
    pty.send(b"x");
    pty.wait_text("enter open");
    let last = pty.output.rsplit("\x1b[H").next().unwrap();
    assert!(!last.contains(&format!("collect {handle}…")), "{last:?}");
    pty.send(b"q");
    assert!(pty.exited_within(EVENT_WAIT));
    pty.assert_restored();
}
fn window_detail(recordings: &Recordings, start: usize, end: usize) -> Detail {
    let path = recordings
        .root
        .join("claude/-fixtures-project/session-claude.jsonl");
    let text = (0..end).map(|index| serde_json::json!({"type":"assistant", "sessionId":"session-claude", "uuid":format!("message-{index}"), "timestamp":"2026-01-01T10:00:00Z", "message":{"role":"assistant", "content":[{"type":"text", "text":format!("message {index:04} with a second wrapped line of text")}]}}).to_string() + "\n").collect::<String>();
    fs::write(path, text).unwrap();
    let mut exchange = recordings.read("claude", "session-claude");
    exchange.entries.retain(|entry| {
        message(entry).is_none_or(|(_, text)| text[8..12].parse::<usize>().unwrap() >= start)
    });
    Detail {
        row: row("implement-1", Indicator::Running),
        exchange: ExchangeView::Loaded(exchange),
        report: None,
    }
}

#[test]
fn regression_held_exchange_survives_rolling_window() {
    let runs = rows();
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    let recordings = Recordings::new();
    let detail = window_detail(&recordings, 10, 210);
    let frame = dash::render(&runs, &state, Some(&detail), 35, 10, Theme::PLAIN);
    state.fit(&frame);
    state.handle(Key::Char('g'), &runs);
    let target = match &detail.exchange {
        ExchangeView::Loaded(exchange) => {
            exchange::lines(exchange, 35)
                .iter()
                .position(|line| line.text.contains("message 0015"))
                .unwrap()
                + 1
        }
        _ => unreachable!(),
    };
    for _ in 0..target {
        state.handle(Key::Down, &runs);
    }
    let frame = dash::render(&runs, &state, Some(&detail), 35, 10, Theme::PLAIN);
    state.fit(&frame);
    let held = plain(&frame)[2..9].to_vec();
    let grown = window_detail(&recordings, 13, 213);
    let changed = dash::render(&runs, &state, Some(&grown), 35, 10, Theme::PLAIN);
    assert_eq!(plain(&changed)[2..9], held);
}

#[test]
fn regression_held_offset_survives_resize_hidden_pane_and_eviction() {
    let recordings = Recordings::new();
    let detail = window_detail(&recordings, 10, 210);
    let runs = vec![detail.row.clone()];
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    state.fit(&dash::render(
        &runs,
        &state,
        Some(&detail),
        35,
        10,
        Theme::PLAIN,
    ));
    state.handle(Key::Char('g'), &runs);
    let target = match &detail.exchange {
        ExchangeView::Loaded(exchange) => {
            exchange::lines(exchange, 35)
                .iter()
                .position(|line| line.text.contains("message 0015"))
                .unwrap()
                + 1
        }
        _ => unreachable!(),
    };
    for _ in 0..target {
        state.handle(Key::Down, &runs);
    }
    state.fit(&dash::render(
        &runs,
        &state,
        Some(&detail),
        35,
        10,
        Theme::PLAIN,
    ));
    let anchor = state.pane_anchors[0].clone().unwrap();
    assert!(anchor.offset > 0);
    state.handle(Key::Tab, &runs);
    let grown = window_detail(&recordings, 13, 213);
    state.fit(&dash::render(
        &runs,
        &state,
        Some(&grown),
        20,
        10,
        Theme::PLAIN,
    ));
    state.handle(Key::Tab, &runs);
    let resized = dash::render(&runs, &state, Some(&grown), 20, 10, Theme::PLAIN);
    let position = &resized.pane_positions[resized.pane_start];
    assert_eq!(position.entry, anchor.entry);
    assert_eq!(position.part, anchor.part);
    assert!(position.offset <= anchor.offset);
    assert!(resized.pane_positions[resized.pane_start + 1].offset > anchor.offset);
    state.fit(&resized);
    assert_eq!(state.pane_anchors[0].as_ref(), Some(&anchor));
    let restored_width = dash::render(&runs, &state, Some(&grown), 35, 10, Theme::PLAIN);
    assert_eq!(
        &restored_width.pane_positions[restored_width.pane_start],
        &anchor
    );
    let evicted = window_detail(&recordings, 20, 220);
    let oldest = dash::render(&runs, &state, Some(&evicted), 20, 10, Theme::PLAIN);
    assert_eq!(oldest.pane_start, 0);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::At(resized.pane_start)
        }
    );
}

#[test]
fn regression_confirmation_quit_restores_terminal_in_pty() {
    let fixture = Fixture::new();
    let handle = fixture.launch("s", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    for key in [b"q".as_slice(), b"\x03".as_slice()] {
        let mut pty = Pty::start(&fixture);
        pty.wait_text("enter open");
        pty.send(b"c");
        pty.wait_text(&format!("cancel {handle}?"));
        pty.send(key);
        assert!(pty.exited_within(Duration::from_secs(2)));
        pty.assert_restored();
    }
}

struct ReleaseGate(PathBuf, Option<agent_delegate::RunPaths>);
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = fs::write(&self.0, "");
        if let Some(paths) = &self.1 {
            let deadline = Instant::now() + Duration::from_secs(5);
            while paths.read_exit().ok().flatten().is_none() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

#[test]
fn regression_busy_run_never_opens_a_second_editor() {
    let fixture = Fixture::new();
    executable::write_executable(&fixture.bin.join("systemctl"), "#!/bin/sh\nexit 1\n");
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let ready = fixture.root.join("backend-ready");
    executable::write_executable(
        &fixture.bin.join("claude"),
        format!(
            r#"#!/usr/bin/env python3
import fcntl, json, os, time
fcntl.fcntl(0, fcntl.F_SETPIPE_SZ, 4096)
open({ready:?}, "w").close()
while not os.path.exists(os.environ["EVENT_GATE"]): time.sleep(.02)
print(json.dumps({{"type": "result", "result": "done"}}), flush=True)
"#,
            ready = ready.to_str().unwrap()
        ),
    );
    let handle = fixture.launch_with("s", Some(&gate), &["--steerable"]);
    release.1 = Some(fixture.paths(&handle));
    let deadline = Instant::now() + EVENT_WAIT;
    while !ready.exists() {
        assert!(
            Instant::now() < deadline,
            "backend did not publish pipe readiness"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let calls = fixture.root.join("editor-calls");
    let editor = fixture.bin.join("editor");
    executable::write_executable(
        &editor,
        format!(
            r#"#!/bin/sh
printf 'call\n' >> '{}'
python3 -c 'import sys; open(sys.argv[1], "w").write("x" * 60000)' "$1"
"#,
            calls.display()
        ),
    );

    let mut pty = Pty::start(&fixture);
    pty.wait_text("s steer");
    pty.send(b"s");
    pty.wait_text(&format!("steer {handle}…"));
    let control_path = fixture.paths(&handle).dir.join("controls.json");
    let deadline = Instant::now() + EVENT_WAIT;
    let controls = loop {
        let controls = fs::read(&control_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
        if let Some(controls) =
            controls.filter(|controls| controls["steer"][0]["outcome"] == "in-flight")
        {
            break controls;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    };
    for key in [b"s".as_slice(), b"f".as_slice()] {
        pty.send(b"x");
        let deadline = Instant::now() + EVENT_WAIT;
        loop {
            pty.read();
            let frame = pty.output.rsplit("\x1b[H").next().unwrap();
            if frame.contains(&format!("steer {handle}…")) && !frame.contains("action pending") {
                break;
            }
            assert!(Instant::now() < deadline, "pending notice was not cleared");
            thread::sleep(Duration::from_millis(5));
        }
        pty.output.clear();
        pty.send(key);
        pty.wait_text(&format!("action pending for {handle}"));
    }
    assert_eq!(fs::read_to_string(calls).unwrap().lines().count(), 1);
    assert_eq!(controls["steer"].as_array().unwrap().len(), 1);
    fixture
        .paths(&handle)
        .with_cancel_lock(|| {
            let mut controls: serde_json::Value =
                serde_json::from_slice(&fs::read(&control_path)?)?;
            controls["steer"][0]["outcome"] = "applied".into();
            let pending = control_path.with_extension("pending");
            fs::write(&pending, serde_json::to_vec(&controls)?)?;
            fs::rename(pending, &control_path)?;
            Ok(())
        })
        .unwrap();
    pty.wait_text(&format!("steer {handle}: applied"));
    pty.send(b"q");
    assert!(pty.exited_within(EVENT_WAIT));
    pty.assert_restored();
    drop(release);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
}

#[test]
fn regression_tab_then_scroll_uses_the_destination_viewport() {
    let runs = rows();
    let mut state = DashState::default();
    state.handle(Key::Enter, &runs);
    state.handle(Key::Char('e'), &runs);
    state.pane_extent = (40, 10);
    state.handle(Key::Char('g'), &runs);
    for _ in 0..5 {
        state.handle(Key::Down, &runs);
    }
    state.handle(Key::Tab, &runs);
    state.pane_extent = (2, 10);
    state.handle(Key::Tab, &runs);
    state.handle(Key::Down, &runs);
    assert_eq!(
        state.mode,
        Mode::Detail {
            pane: Pane::Exchange,
            scroll: Scroll::At(6)
        }
    );
}

#[test]
fn regression_codex_code_mode_shows_one_command_with_its_result() {
    let recordings = Recordings::new();
    let path = recordings.root.join(
        "codex/2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-0000-0000-000000000001.jsonl",
    );
    let mut text = CODEX_SESSION.lines().next().unwrap().to_owned() + "\n";
    for payload in [
        serde_json::json!({"type":"custom_tool_call", "name":"exec", "call_id":"wrapper-1", "input":"text(await tools.exec_command({cmd: \"printf owned-command\"}));"}),
        serde_json::json!({"type":"item_completed", "item":{"type":"CommandExecution", "id":"command-1", "command":["/bin/zsh", "-lc", "printf owned-command"], "status":"completed", "aggregated_output":"owned-command", "exit_code":0}}),
        serde_json::json!({"type":"custom_tool_call_output", "call_id":"wrapper-1", "output":"wrapper receipt"}),
    ] {
        let kind = if payload["type"] == "item_completed" {
            "event_msg"
        } else {
            "response_item"
        };
        text.push_str(&(serde_json::json!({"timestamp":"2026-01-01T10:00:04Z", "type":kind, "payload":payload}).to_string() + "\n"));
    }
    fs::write(path, text).unwrap();
    let exchange = recordings.read("codex", "00000000-0000-0000-0000-000000000001");
    let commands: Vec<_> = exchange.entries.iter().filter_map(tool).collect();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert_eq!(commands[0].input, "printf owned-command");
    assert_eq!(commands[0].name, "command");
    assert!(!commands[0].input.contains("tools.exec_command"));
    assert_eq!(commands[0].result.as_ref().unwrap().text, "owned-command");
}

fn shared_record(harness: &str, session: &str, index: usize, text: &str) -> String {
    let timestamp = format!("2026-01-01T10:00:{:02}Z", index + 1);
    let record = match harness {
        "claude" => {
            serde_json::json!({"type":"assistant","sessionId":session,"uuid":format!("entry-{index}"),"timestamp":timestamp,"cwd":"/fixtures/project","message":{"role":"assistant","content":[{"type":"text","text":text}]}})
        }
        "codex" => {
            serde_json::json!({"type":"response_item","timestamp":timestamp,"payload":{"type":"message","id":format!("entry-{index}"),"role":"assistant","content":[{"type":"output_text","text":text}]}})
        }
        "pi" => {
            serde_json::json!({"type":"message","id":format!("entry-{index}"),"timestamp":timestamp,"message":{"role":"assistant","content":[{"type":"text","text":text}],"stopReason":"stop"}})
        }
        _ => unreachable!(),
    };
    record.to_string() + "\n"
}

fn shared_session_runs(harness: &str) {
    if rerun_with_owned_host() {
        return;
    }
    let fixture = Fixture::new();
    let first = fixture.launch("shared", None);
    let second = fixture.launch("shared", None);
    fixture.await_exit(&first, Instant::now() + EVENT_WAIT);
    fixture.await_exit(&second, Instant::now() + EVENT_WAIT);
    let root = fixture.root.join("recordings");
    let session = if harness == "codex" {
        "00000000-0000-0000-0000-000000000001"
    } else {
        "shared-session"
    };
    let path = root.join(match harness {
        "claude" => "project/shared-session.jsonl",
        "pi" => "project/2026-01-01T10-00-00_shared-session.jsonl",
        "codex" => {
            "2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-0000-0000-000000000001.jsonl"
        }
        _ => unreachable!(),
    });
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let header = match harness {
        "codex" => CODEX_SESSION.lines().next().unwrap().to_owned() + "\n",
        "pi" => serde_json::json!({"type":"session","version":3,"id":session,"timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project"}).to_string() + "\n",
        _ => String::new(),
    };
    let first_record = shared_record(harness, session, 0, "first run only");
    let second_record = shared_record(harness, session, 1, "second run only");
    let first_end = (header.len() + first_record.len()) as u64;
    fs::write(&path, header.clone() + &first_record + &second_record).unwrap();
    let stores = Stores::rooted(harness, &root).unwrap();
    for (index, handle) in [&first, &second].iter().enumerate() {
        let paths = fixture.paths(handle);
        let mut meta = paths.read_meta().unwrap();
        meta.backend = harness.into();
        meta.session_id = Some(session.into());
        meta.mode = agent_delegate::RunMode::Resume;
        meta.start_timestamp = "2026-01-01T10:00:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap()
            + Span::seconds(index as i64);
        paths.write_meta(&meta).unwrap();
        fs::write(paths.dir.join("exchange-boundary.json"), serde_json::json!({
            "schema":"agent-delegate-exchange-boundary/1", "backend":harness,"session_id":session,"path":path,
            "offset":if index == 0 { header.len() as u64 } else { first_end },
            "end":if index == 0 { first_end } else { fs::metadata(&path).unwrap().len() },
        }).to_string()).unwrap();
        // The run reader must apply this handle's boundary before its tail limit.
        let exchange = stores.read_run(&paths, Limits::default()).unwrap();
        let texts: Vec<_> = exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect();
        let expected = if index == 0 {
            "first run only"
        } else {
            "second run only"
        };
        assert_eq!(texts, vec![expected], "{harness}, handle {index}");
    }
    let first_paths = fixture.paths(&first);
    let boundary_path = first_paths.dir.join("exchange-boundary.json");
    let mut boundary: serde_json::Value =
        serde_json::from_slice(&fs::read(&boundary_path).unwrap()).unwrap();
    boundary["end"] = serde_json::Value::Null;
    fs::write(boundary_path, boundary.to_string()).unwrap();
    fixture
        .paths(&second)
        .modify_meta(|meta| meta.start_timestamp -= Span::hours(1))
        .unwrap();
    let exchange = stores.read_run(&first_paths, Limits::default()).unwrap();
    assert_eq!(
        exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        vec!["first run only"],
        "next run's byte start must fence a pre-created follow-up"
    );
}

#[test]
fn regression_shared_claude_session_is_scoped_to_each_handle() {
    shared_session_runs("claude");
}
#[test]
fn regression_shared_pi_session_is_scoped_to_each_handle() {
    shared_session_runs("pi");
}
#[test]
fn regression_shared_codex_exec_session_is_scoped_to_each_handle() {
    shared_session_runs("codex");
}

#[test]
fn regression_shared_codex_app_server_uses_confirmed_turn_boundaries() {
    let fixture = Fixture::new();
    let first = fixture.launch("app", None);
    let second = fixture.launch("app", None);
    for handle in [&first, &second] {
        fixture.await_exit(handle, Instant::now() + EVENT_WAIT);
    }
    let recordings = Recordings::new();
    let session = "00000000-0000-0000-0000-000000000001";
    let path = recordings.root.join(
        "codex/2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-0000-0000-000000000001.jsonl",
    );
    let stores = Stores::rooted("codex", recordings.root.join("codex")).unwrap();
    let header = CODEX_SESSION.lines().next().unwrap().to_owned() + "\n";
    let marker = |kind: &str, id: &str| {
        serde_json::json!({"timestamp":"2026-01-01T10:00:00Z","type":"event_msg","payload":{"type":kind,"turn_id":id}}).to_string() + "\n"
    };
    let a = marker("task_started", "turn-a")
        + &shared_record("codex", session, 0, "first app turn")
        + &marker("task_complete", "turn-a");
    let b = marker("task_started", "turn-b")
        + &shared_record("codex", session, 1, "second app turn")
        + &marker("task_complete", "turn-b");
    fs::write(&path, header.clone() + &a + &b).unwrap();
    for (index, handle) in [&first, &second].iter().enumerate() {
        let paths = fixture.paths(handle);
        let mut meta = paths.read_meta().unwrap();
        meta.backend = "codex".into();
        meta.argv = vec!["app-server".into()];
        meta.session_id = Some(session.into());
        meta.start_timestamp = "2026-01-01T10:00:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap()
            + Span::seconds(index as i64);
        paths.write_meta(&meta).unwrap();
        fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
        fs::write(
            paths.dir.join("codex-activity-boundary.json"),
            serde_json::json!({
                "schema":"agent-delegate-codex-activity-boundary/1","thread_id":session,"path":path,
                "offset":if index == 0 { header.len() } else { header.len() + a.len() },
                "turn_id":if index == 0 { "turn-a" } else { "turn-b" }
            })
            .to_string(),
        )
        .unwrap();
        let exchange = stores.read_run(&paths, Limits::default()).unwrap();
        let texts: Vec<_> = exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect();
        assert_eq!(
            texts,
            vec![if index == 0 {
                "first app turn"
            } else {
                "second app turn"
            }]
        );
        paths
            .modify_meta(|meta| meta.session_id = Some("requested-parent".into()))
            .unwrap();
        assert!(stores
            .read_run(&paths, Limits::default())
            .unwrap_err()
            .to_string()
            .contains("another executor"));
    }
}

#[test]
fn regression_recorded_start_and_end_exclude_history_and_later_runs() {
    let fixture = Fixture::new();
    let handle = fixture.launch("bound", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let recordings = Recordings::new();
    let path = recordings
        .root
        .join("claude/-fixtures-project/session-claude.jsonl");
    let stores = Stores::rooted("claude", recordings.root.join("claude")).unwrap();
    let mut meta = paths.read_meta().unwrap();
    meta.mode = agent_delegate::RunMode::Resume;
    meta.session_id = Some("session-claude".into());
    paths.write_meta(&meta).unwrap();
    stores.record_start(&paths).unwrap();
    let own = shared_record("claude", "session-claude", 10, "owned span");
    use std::io::Write;
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(own.as_bytes())
        .unwrap();
    stores.record_end(&paths, Utc::now()).unwrap();
    let later = (0..300)
        .map(|index| shared_record("claude", "session-claude", index % 50, "later handle"))
        .collect::<String>();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(later.as_bytes())
        .unwrap();
    let exchange = stores
        .read_run(
            &paths,
            Limits {
                tail: 1,
                ..Limits::default()
            },
        )
        .unwrap();
    assert_eq!(
        exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        vec!["owned span"]
    );
    fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
    let recovered = stores.read_run(&paths, Limits::default()).unwrap();
    assert!(!recovered.estimated);
    assert!(recovered
        .entries
        .iter()
        .filter_map(message)
        .any(|(_, text)| text == "later handle"));
}

#[test]
fn regression_copied_fork_history_is_not_the_forks_exchange() {
    let fixture = Fixture::new();
    let handle = fixture.launch("fork", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let recordings = Recordings::new();
    let stores = Stores::rooted("claude", recordings.root.join("claude")).unwrap();
    let mut meta = paths.read_meta().unwrap();
    meta.mode = agent_delegate::RunMode::Fork;
    meta.session_id = None;
    meta.argv = vec![
        "--resume".into(),
        "session-claude".into(),
        "--fork-session".into(),
    ];
    paths.write_meta(&meta).unwrap();
    stores.record_start(&paths).unwrap();
    let forked = recordings
        .root
        .join("claude/-fixtures-project/forked-session.jsonl");
    let inherited = CLAUDE_SESSION.replace("session-claude", "forked-session");
    fs::write(
        &forked,
        inherited + &shared_record("claude", "forked-session", 20, "fork only"),
    )
    .unwrap();
    paths
        .modify_meta(|meta| meta.session_id = Some("forked-session".into()))
        .unwrap();
    stores.record_end(&paths, Utc::now()).unwrap();
    let exchange = stores.read_run(&paths, Limits::default()).unwrap();
    assert_eq!(
        exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        vec!["fork only"]
    );
}

#[test]
fn regression_codex_wrapper_folds_multiple_commands_and_empty_results() {
    let recordings = Recordings::new();
    let path = recordings.root.join(
        "codex/2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-0000-0000-000000000001.jsonl",
    );
    let mut text = CODEX_SESSION.lines().next().unwrap().to_owned() + "\n";
    for payload in [
        serde_json::json!({"type":"custom_tool_call","name":"exec","call_id":"wrapper","input":"text(await tools.exec_command({cmd:'sleep 1'})); text(await tools.exec_command({cmd:'false'}));"}),
        serde_json::json!({"type":"item_completed","item":{"type":"CommandExecution","id":"command-1","command":["sh","-c","sleep 1"],"status":"completed","aggregated_output":null,"exit_code":0}}),
        serde_json::json!({"type":"item_completed","item":{"type":"CommandExecution","id":"command-2","command":["sh","-c","false"],"status":"completed","aggregated_output":"failed","exit_code":7}}),
        serde_json::json!({"type":"custom_tool_call_output","call_id":"wrapper","output":"wrapper receipt"}),
    ] {
        text.push_str(&(serde_json::json!({"timestamp":"2026-01-01T10:00:01Z","type":if payload["type"] == "item_completed" { "event_msg" } else { "response_item" },"payload":payload}).to_string()+"\n"));
    }
    fs::write(path, text).unwrap();
    let exchange = recordings.read("codex", "00000000-0000-0000-0000-000000000001");
    let commands: Vec<_> = exchange.entries.iter().filter_map(tool).collect();
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0].input, "sleep 1");
    assert_eq!(commands[0].result.as_ref().unwrap().text, "");
    assert!(!commands[0].result.as_ref().unwrap().error);
    assert_eq!(commands[1].input, "false");
    assert!(commands[1].result.as_ref().unwrap().error);
}

#[test]
fn regression_terminal_time_excludes_late_untracked_records() {
    let fixture = Fixture::new();
    let handle = fixture.launch("terminal", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let recordings = Recordings::new();
    let stores = Stores::rooted("claude", recordings.root.join("claude")).unwrap();
    let path = recordings
        .root
        .join("claude/-fixtures-project/session-claude.jsonl");
    fs::write(
        &path,
        shared_record("claude", "session-claude", 0, "own final")
            + &shared_record("claude", "session-claude", 1, "late foreign"),
    )
    .unwrap();
    paths
        .modify_meta(|meta| meta.session_id = Some("session-claude".into()))
        .unwrap();
    let terminal = "2026-01-01T10:00:01Z"
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
    fs::write(paths.dir.join("exchange-boundary.json"), serde_json::json!({
        "schema":"agent-delegate-exchange-boundary/1","backend":"claude","session_id":"session-claude","path":path,"offset":0,"ended_at":terminal
    }).to_string()).unwrap();
    let exchange = stores.read_run(&paths, Limits::default()).unwrap();
    assert_eq!(
        exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        vec!["own final"]
    );
}

fn legacy_exchange_case(harness: &str, case: &str) {
    if rerun_with_owned_host() {
        return;
    }
    let fixture = Fixture::new();
    let handle = fixture.launch("legacy", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let recordings = Recordings::new();
    let (session, root) = if harness == "codex" {
        (
            "00000000-0000-0000-0000-000000000001",
            recordings.root.join("codex"),
        )
    } else {
        ("session-claude", recordings.root.join("claude"))
    };
    let stores = Stores::rooted(harness, root).unwrap();
    paths
        .modify_meta(|meta| {
            meta.backend = harness.into();
            meta.session_id = Some(session.into());
        })
        .unwrap();
    fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
    if case == "corrupt" {
        fs::write(paths.dir.join("exchange-boundary.json"), "{broken boundary").unwrap();
    }
    fs::write(&paths.report, "report remains available").unwrap();
    if case == "shared" {
        let other = fixture.launch("other", None);
        fixture.await_exit(&other, Instant::now() + EVENT_WAIT);
        fixture
            .paths(&other)
            .modify_meta(|meta| {
                meta.backend = harness.into();
                meta.session_id = Some(session.into());
            })
            .unwrap();
        let start = if harness == "claude" {
            "2026-01-01T10:00:03Z"
        } else {
            "2026-01-01T10:00:02Z"
        }
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
        let end = if harness == "claude" {
            "2026-01-01T10:00:03Z"
        } else {
            "2026-01-01T10:00:05Z"
        }
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
        paths
            .modify_meta(|meta| meta.start_timestamp = start - Span::hours(1))
            .unwrap();
        let mut events = events::read(&paths).unwrap();
        for event in &mut events {
            event.ts = if event.kind == "dispatched" {
                start
            } else {
                end
            };
        }
        fs::write(
            &paths.events,
            events
                .iter()
                .map(|event| serde_json::to_string(event).unwrap() + "\n")
                .collect::<String>(),
        )
        .unwrap();
        let mut exit = paths.read_exit().unwrap().unwrap();
        exit.end_timestamp = end;
        paths.write_exit(&exit).unwrap();
    }
    if case == "missing" {
        paths
            .modify_meta(|meta| meta.session_id = Some("missing-session".into()))
            .unwrap();
        let error = stores.read_run(&paths, Limits::default()).unwrap_err();
        assert_eq!(error.to_string(), "no exchange recorded for this run yet");
        let detail = Detail {
            row: row(&handle, Indicator::Ready),
            exchange: ExchangeView::Waiting(error.to_string()),
            report: Some("report remains available".into()),
        };
        let rows = vec![detail.row.clone()];
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        state.handle(Key::Char('e'), &rows);
        let screen = plain(&dash::render(
            &rows,
            &state,
            Some(&detail),
            160,
            12,
            Theme::PLAIN,
        ));
        assert!(screen
            .iter()
            .any(|line| line == "no exchange recorded for this run yet"));
        assert!(!screen.iter().any(|line| line.contains("os error")));
        state.handle(Key::Tab, &rows);
        let screen = plain(&dash::render(
            &rows,
            &state,
            Some(&detail),
            160,
            12,
            Theme::PLAIN,
        ));
        assert!(screen.iter().any(|line| line == "report remains available"));
        return;
    }
    let exchange = stores.read_run(&paths, Limits::default()).unwrap();
    let texts: Vec<_> = exchange
        .entries
        .iter()
        .filter_map(message)
        .map(|(_, text)| text)
        .collect();
    if case == "shared" {
        let expected = if harness == "codex" {
            "Inspect the fixture."
        } else {
            "Fixture inspected."
        };
        assert_eq!(texts, vec![expected]);
    } else {
        assert!(texts.contains(&"Inspect the fixture."));
        assert!(texts.contains(&"Fixture inspected."));
    }
    let mut row = row(&handle, Indicator::Ready);
    row.backend = harness.into();
    let detail = Detail {
        row: row.clone(),
        exchange: ExchangeView::Loaded(exchange),
        report: Some("report remains available".into()),
    };
    let rows = vec![row];
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    let frame = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        160,
        12,
        Theme::PLAIN,
    ));
    assert_eq!(
        frame[0].contains("estimated"),
        case == "shared",
        "{}",
        frame[0]
    );
    state.handle(Key::Tab, &rows);
    let report = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        160,
        12,
        Theme::PLAIN,
    ));
    assert!(report
        .iter()
        .any(|line| line.contains("report remains available")));
}

#[test]
fn regression_legacy_unshared_claude_exchange_is_available() {
    legacy_exchange_case("claude", "unshared");
}
#[test]
fn regression_legacy_shared_claude_exchange_is_estimated() {
    legacy_exchange_case("claude", "shared");
}
/// Set in a copy of this test binary that owns its host harness stores.
const OWNED_HOST: &str = "DASH_TEST_OWNED_HOST";

/// Rerun the calling test in a copy of this binary whose host harness stores
/// are empty scratch directories, and say whether the caller should return
/// because that copy already ran it. A Claude exchange read that misses the
/// observer's store falls back to the host's store, for a run's own
/// recording and for a peer's session, and that lookup walks every host
/// recording: against a host with live sessions, one that changes mid-walk
/// leaves the answer unproven. A test whose reads reach that fallback gets
/// the same answer every time only from a host store it owns.
fn rerun_with_owned_host() -> bool {
    if std::env::var_os(OWNED_HOST).is_some() {
        return false;
    }
    let current = thread::current();
    let test = current.name().expect("libtest names each test's thread");
    let home = scratch("dash-host");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--test-threads=1", "--nocapture"])
        .env(OWNED_HOST, "1")
        .env("HOME", &home)
        .env("CLAUDE_CONFIG_DIR", home.join(".claude"))
        .env("CODEX_HOME", home.join(".codex"))
        .env("PI_CODING_AGENT_DIR", home.join(".pi/agent"))
        .env(
            "PI_CODING_AGENT_SESSION_DIR",
            home.join(".pi/agent/sessions"),
        )
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&home);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

#[test]
fn regression_legacy_missing_claude_exchange_uses_plain_words() {
    legacy_exchange_case("claude", "missing");
}
#[test]
fn regression_legacy_unshared_codex_exchange_is_available() {
    legacy_exchange_case("codex", "unshared");
}
#[test]
fn regression_legacy_shared_codex_exchange_is_estimated() {
    legacy_exchange_case("codex", "shared");
}
#[test]
fn regression_legacy_missing_codex_exchange_uses_plain_words() {
    legacy_exchange_case("codex", "missing");
}

#[test]
fn regression_corrupt_claude_boundary_degrades_to_its_session() {
    legacy_exchange_case("claude", "corrupt");
}
#[test]
fn regression_corrupt_codex_boundary_degrades_to_its_session() {
    legacy_exchange_case("codex", "corrupt");
}

#[test]
fn regression_legacy_live_shared_exchange_uses_now_as_its_end() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut release = ReleaseGate(gate.clone(), None);
    let handle = fixture.launch("live-legacy", Some(&gate));
    let paths = fixture.paths(&handle);
    release.1 = Some(paths.clone());
    let other = fixture.launch("shared-peer", None);
    fixture.await_exit(&other, Instant::now() + EVENT_WAIT);
    for handle in [&handle, &other] {
        fixture
            .paths(handle)
            .modify_meta(|meta| meta.session_id = Some("session-claude".into()))
            .unwrap();
    }
    fs::remove_file(paths.dir.join("exchange-boundary.json")).unwrap();
    let start = Utc::now() - Span::seconds(5);
    let mut log = events::read(&paths).unwrap();
    for event in &mut log {
        if event.kind == "dispatched" {
            event.ts = start;
        }
    }
    fs::write(
        &paths.events,
        log.iter()
            .map(|event| serde_json::to_string(event).unwrap() + "\n")
            .collect::<String>(),
    )
    .unwrap();
    let recordings = Recordings::new();
    let mut own: serde_json::Value = serde_json::from_str(&shared_record(
        "claude",
        "session-claude",
        0,
        "live own message",
    ))
    .unwrap();
    own["timestamp"] = serde_json::json!(Utc::now() - Span::seconds(1));
    let mut future = own.clone();
    future["uuid"] = "future".into();
    future["timestamp"] = serde_json::json!(Utc::now() + Span::hours(1));
    future["message"]["content"][0]["text"] = "future message".into();
    fs::write(
        recordings
            .root
            .join("claude/-fixtures-project/session-claude.jsonl"),
        own.to_string() + "\n" + &future.to_string() + "\n",
    )
    .unwrap();
    let stores = Stores::rooted("claude", recordings.root.join("claude")).unwrap();
    let exchange = stores.read_run(&paths, Limits::default()).unwrap();
    assert!(exchange.estimated);
    assert_eq!(
        exchange
            .entries
            .iter()
            .filter_map(message)
            .map(|(_, text)| text)
            .collect::<Vec<_>>(),
        vec!["live own message"]
    );
    assert!(paths.read_exit().unwrap().is_none());
    drop(release);
}

#[test]
fn regression_empty_recorded_span_uses_the_common_absence_wording() {
    let fixture = Fixture::new();
    let handle = fixture.launch("empty-span", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    let recordings = Recordings::new();
    let stores = Stores::rooted("claude", recordings.root.join("claude")).unwrap();
    paths
        .modify_meta(|meta| {
            meta.mode = agent_delegate::RunMode::Resume;
            meta.session_id = Some("session-claude".into());
        })
        .unwrap();
    stores.record_start(&paths).unwrap();
    let result = stores.read_run(&paths, Limits::default());
    assert!(
        result.is_err(),
        "empty captured span was returned as content: {result:?}"
    );
    assert_eq!(
        result.unwrap_err().to_string(),
        "no exchange recorded for this run yet"
    );
    let mut detail = detail(Indicator::Running);
    if let ExchangeView::Loaded(exchange) = &mut detail.exchange {
        exchange.entries.clear();
        exchange.notes.clear();
        exchange.omitted.clear();
        exchange.earlier = 0;
    }
    detail.report = Some("report stays accessible".into());
    let rows = vec![detail.row.clone()];
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    let screen = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        100,
        12,
        Theme::PLAIN,
    ));
    assert!(screen
        .iter()
        .any(|line| line == "no exchange recorded for this run yet"));
    state.handle(Key::Tab, &rows);
    assert!(plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        100,
        12,
        Theme::PLAIN
    ))
    .iter()
    .any(|line| line == "report stays accessible"));
}

#[test]
fn regression_first_report_visit_batched_keys_use_its_prepared_viewport() {
    let mut detail = detail(Indicator::Running);
    detail.report = Some(
        (0..40)
            .map(|index| format!("report line {index:02}\n"))
            .collect(),
    );
    let rows = vec![detail.row.clone()];
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('e'), &rows);
    let frame = dash::render(&rows, &state, Some(&detail), 100, 12, Theme::PLAIN);
    state.fit(&frame);
    for key in [Key::Tab, Key::Char('g'), Key::Down, Key::Down, Key::Down] {
        state.handle(key, &rows);
    }
    let screen = plain(&dash::render(
        &rows,
        &state,
        Some(&detail),
        100,
        12,
        Theme::PLAIN,
    ));
    assert_eq!(screen[2], "report line 03");
}

#[test]
fn regression_first_report_visit_batches_navigation_in_the_loop() {
    let fixture = Fixture::new();
    let handle = fixture.launch("report-batch", None);
    fixture.await_exit(&handle, Instant::now() + EVENT_WAIT);
    let paths = fixture.paths(&handle);
    fs::write(
        &paths.report,
        (0..40)
            .map(|index| format!("report line {index:02}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let mut pty = Pty::start(&fixture);
    pty.wait_text("enter open");
    pty.send(b"\re");
    pty.wait_text("no exchange recorded for this run yet");
    pty.send(b"\tgjjj");
    pty.wait_text("report line 03");
    let last = pty.output.rsplit("\x1b[H").next().unwrap();
    let body: Vec<_> = last.split("\r\n").collect();
    assert!(body[2].contains("report line 03"), "{last:?}");
    pty.send(b"q");
    assert!(pty.exited_within(EVENT_WAIT));
    pty.assert_restored();
}

#[test]
fn regression_live_control_changes_refresh_steer_availability() {
    let fixture = Fixture::new();
    let seed = fixture.launch("control-template", None);
    fixture.await_exit(&seed, Instant::now() + EVENT_WAIT);
    let paths = fixture
        .store()
        .create_run(Some("controls"), "claude")
        .unwrap();
    let mut meta = fixture.paths(&seed).read_meta().unwrap();
    meta.supervisor_pid = Some(std::process::id());
    paths.write_meta(&meta).unwrap();
    for backend in ["claude", "codex"] {
        paths
            .modify_meta(|meta| {
                meta.backend = backend.into();
                meta.argv = if backend == "codex" {
                    vec!["app-server".into()]
                } else {
                    vec!["--input-format".into(), "stream-json".into()]
                };
            })
            .unwrap();
        let control = paths.dir.join("controls.json");
        fs::write(
            &control,
            r#"{"codex_live_turn":{"thread_id":"fixture-thread","turn_id":"fixture-turn"}}"#,
        )
        .unwrap();
        assert_eq!(
            dash::rows(&fixture.store(), &Scope::All)
                .iter()
                .find(|row| row.handle == paths.handle)
                .unwrap()
                .steer,
            SteerSupport::Ready
        );
        let monitor = events::EventMonitor::new(&fixture.store().runs_dir()).unwrap();
        monitor.watch(&paths.dir).unwrap();
        fs::write(
            &control,
            if backend == "claude" {
                r#"{"input_closed":true}"#
            } else {
                r#"{"codex_live_turn":null}"#
            },
        )
        .unwrap();
        let changes = monitor
            .wait_until(Some(Instant::now() + Duration::from_millis(200)))
            .unwrap();
        assert!(
            changes.is_some_and(|changes| changes.directories.contains(&paths.dir)),
            "{backend}: control changes were ignored"
        );
        let steer = dash::rows(&fixture.store(), &Scope::All)
            .iter()
            .find(|row| row.handle == paths.handle)
            .unwrap()
            .steer
            .clone();
        assert!(matches!(steer, SteerSupport::Blocked(_)));
    }
}
