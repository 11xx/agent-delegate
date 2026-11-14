//! `agent-delegate acp` driven over its stdio as an ACP client drives it.
//!
//! Each test starts the built binary with `acp`, a fake `agent-routing` on
//! `PATH`, and the scripted double behind the front's seam, which logs every
//! piece of work it is handed to a file the test reads. The T3 prompt
//! fixtures are the two text blocks T3 Code sends for a delegated task's
//! first prompt and for a later one.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const ANSWER_WAIT: Duration = Duration::from_secs(20);

const FIRST_PROMPT: &str = include_str!("fixtures/acp/t3-first-prompt.json");
const LATER_PROMPT: &str = include_str!("fixtures/acp/t3-later-prompt.json");
/// The task inside the first-prompt fixture's `<user_request>`, after its
/// `Act as ...` line.
const FIXTURE_TASK: &str = "spike: slow 45\nsteer and cancel probe";
const ACT_AS: &str = "Act as the test sub-agent for this task.";

const ROUTES: &str = r#"{"schema":"agent-routing-routes/1","route_version":"v1",
 "routes":[
  {"profile":"implement","variant":null,"backend":"claude","provider":"lab-a","model":"invented-alpha","effort":"high","stability":"stable","default":true},
  {"profile":"implement","variant":"deep","backend":"codex","provider":"lab-b","model":"invented-beta","effort":"xhigh","stability":"stable","default":false},
  {"profile":"explore","variant":null,"backend":"elsewhere","provider":"lab-c","model":"invented-gamma","effort":"low","stability":"stable","default":true},
  {"profile":"review","variant":null,"backend":"pi","provider":"lab-d","model":"invented-delta","effort":"max","stability":"stable","default":true},
  {"profile":"refused","variant":null,"backend":"claude","provider":"lab-a","model":"invented-alpha","effort":"low","stability":"stable","default":true}
 ],
 "prohibited":[{"model":"invented-delta","effort":"max","reason":"fixture tier"}]}"#;

/// The launchable, unprohibited values of [`ROUTES`], in its order.
const LAUNCHABLE: [&str; 3] = ["claude/implement", "codex/implement:deep", "claude/refused"];

const ROUTING: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$ROUTING_LOG"
case "$1" in
  routes) cat "$ROUTES_FILE" ;;
  resolve)
    profile=$2; shift 2; backend=
    while [ "$#" -gt 0 ]; do
      case "$1" in --backend) backend=$2; shift 2 ;; *) shift ;; esac
    done
    if [ "$profile" = refused ]; then
      echo 'routing refuses this route' >&2
      printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"fixture-refusal","message":"the fixture refuses this profile"}' >&2
      exit 2
    fi
    printf '{"backend":"%s","effort":"high","model":"invented-alpha","profile":"%s","provider":"lab-a","route_version":"v1","stability":"stable"}\n' "$backend" "$profile" ;;
  *) exit 64 ;;
esac
"#;

/// Variables a test host may carry that would change what the front sees.
const HOST_VARIABLES: [&str; 9] = [
    "T3CODE_THREAD_ID",
    "T3_ACP_MCP_AUTHORIZATION",
    "T3_ACP_MCP_ENDPOINT",
    "T3_ACP_MCP_NODE",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
];

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    cache: PathBuf,
    work: PathBuf,
    double_log: PathBuf,
    routing_log: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/acp-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let cache = root.join("cache");
        let work = root.join("work");
        for dir in [&bin, &state, &cache, &work] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        fs::write(root.join("routes.json"), ROUTES).unwrap();
        Self {
            double_log: root.join("double.jsonl"),
            routing_log: root.join("routing.log"),
            root,
            bin,
            state,
            cache,
            work,
        }
    }

    fn start(&self, environment: &[(&str, &str)]) -> Front {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .arg("acp")
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("ROUTES_FILE", self.root.join("routes.json"))
            .env("ROUTING_LOG", &self.routing_log)
            .env("AGENT_DELEGATE_ACP_DOUBLE", &self.double_log)
            .current_dir(&self.work)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        for variable in HOST_VARIABLES {
            command.env_remove(variable);
        }
        command.envs(environment.iter().copied());
        let mut child = command.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, messages) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                let message: Value = serde_json::from_str(&line).unwrap_or_else(|error| {
                    panic!("stdout carried a non-message {line:?}: {error}")
                });
                if sender.send(message).is_err() {
                    break;
                }
            }
        });
        Front {
            stdin: child.stdin.take(),
            child,
            messages,
            next_id: 100,
            notifications: Vec::new(),
        }
    }

    fn cwd(&self) -> String {
        self.work.display().to_string()
    }

    /// Every piece of work the double was handed, oldest first.
    fn double_calls(&self) -> Vec<Value> {
        fs::read_to_string(&self.double_log)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn turns(&self) -> Vec<Value> {
        self.double_calls()
            .into_iter()
            .filter(|call| call["call"] == "turn")
            .collect()
    }

    fn routes_calls(&self) -> usize {
        fs::read_to_string(&self.routing_log)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with("routes"))
            .count()
    }

    fn session_record(&self, session: &str) -> Option<Value> {
        let path = self
            .state
            .join("agent-delegate/acp/sessions")
            .join(session)
            .join("session.json");
        fs::read_to_string(path)
            .ok()
            .map(|text| serde_json::from_str(&text).unwrap())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Every file under `dir` and its bytes.
fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files.insert(path.clone(), Vec::new());
                pending.push(path);
            } else {
                files.insert(path.clone(), fs::read(&path).unwrap());
            }
        }
    }
    files
}

struct Front {
    child: Child,
    stdin: Option<ChildStdin>,
    messages: Receiver<Value>,
    next_id: u64,
    /// Notifications received so far, oldest first.
    notifications: Vec<Value>,
}

impl Front {
    fn write(&mut self, message: &Value) {
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
    }

    fn send(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.write(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        id
    }

    fn notify(&mut self, method: &str, params: Value) {
        self.write(&json!({"jsonrpc": "2.0", "method": method, "params": params}));
    }

    /// The response to request `id`, keeping the notifications before it.
    fn answer(&mut self, id: u64) -> Value {
        let deadline = Instant::now() + ANSWER_WAIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self
                .messages
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no answer to request {id}"));
            if message.get("id") == Some(&json!(id)) {
                assert_eq!(message["jsonrpc"], "2.0");
                return message;
            }
            assert!(
                message.get("id").is_none(),
                "an answer to another request: {message}"
            );
            self.notifications.push(message);
        }
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params);
        self.answer(id)
    }

    fn result(&mut self, method: &str, params: Value) -> Value {
        let answer = self.request(method, params);
        assert!(answer.get("error").is_none(), "{method} failed: {answer}");
        answer["result"].clone()
    }

    fn new_session(&mut self, cwd: &str) -> String {
        let result = self.result("session/new", json!({"cwd": cwd, "mcpServers": []}));
        result["sessionId"].as_str().unwrap().to_owned()
    }

    fn select(&mut self, session: &str, value: &str) -> Value {
        self.result(
            "session/set_config_option",
            json!({"sessionId": session, "configId": "model", "value": value}),
        )
    }

    fn prompt(&mut self, session: &str, prompt: Value) -> Value {
        self.result(
            "session/prompt",
            json!({"sessionId": session, "prompt": prompt}),
        )
    }

    /// The agent messages sent for `session`, joined.
    fn agent_text(&self, session: &str) -> String {
        self.notifications
            .iter()
            .filter(|note| {
                note["method"] == "session/update"
                    && note["params"]["sessionId"] == session
                    && note["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
            })
            .filter_map(|note| note["params"]["update"]["content"]["text"].as_str())
            .collect::<Vec<_>>()
            .join("")
    }

    /// Close stdin and wait for the process to exit.
    fn close(mut self) {
        drop(self.stdin.take());
        let deadline = Instant::now() + ANSWER_WAIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "acp exited with {status}");
                return;
            }
            assert!(Instant::now() < deadline, "acp outlived its stdin");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Front {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn text_prompt(text: &str) -> Value {
    json!([{"type": "text", "text": text}])
}

/// The T3 first-prompt fixture with its task replaced by `task`.
fn t3_first_prompt(task: &str) -> Value {
    assert!(FIRST_PROMPT.contains(&FIXTURE_TASK.replace('\n', "\\n")));
    serde_json::from_str(&FIRST_PROMPT.replace(
        &FIXTURE_TASK.replace('\n', "\\n"),
        &task.replace('\n', "\\n"),
    ))
    .unwrap()
}

fn model_values(options: &Value) -> Vec<String> {
    let model = options
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["id"] == "model")
        .expect("a model option");
    assert_eq!(model["category"], "model");
    assert_eq!(model["type"], "select");
    model["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|option| option["value"].as_str().unwrap().to_owned())
        .collect()
}

fn launch_plan(turn: &Value) -> &Value {
    assert_eq!(turn["work"]["work"], "launch", "{turn}");
    &turn["work"]
}

/// Claim: `initialize` answers ACP v1 with session loading and listing and
/// without an `info` key, `session/new` answers a session id and the model
/// option, an unknown method is method-not-found and an unknown notification
/// gets no answer, and none of it writes under the state directory. Rejects a
/// front that records a session, or writes anything else, on a health probe.
#[test]
fn a_probe_answers_and_leaves_the_state_directory_byte_identical() {
    let fixture = Fixture::new();
    let existing = fixture.state.join("agent-delegate/runs/existing");
    fs::create_dir_all(&existing).unwrap();
    fs::write(existing.join("meta.json"), "{}\n").unwrap();
    let before = snapshot(&fixture.state);

    let mut front = fixture.start(&[]);
    let initialized = front.result(
        "initialize",
        json!({"protocolVersion": 2, "clientCapabilities": {}, "clientInfo": {"name": "probe", "version": "0"}}),
    );
    assert_eq!(initialized["protocolVersion"], 1);
    assert!(initialized.get("info").is_none(), "{initialized}");
    assert_eq!(initialized["agentCapabilities"]["loadSession"], true);
    assert!(initialized["agentCapabilities"]["sessionCapabilities"]["list"].is_object());
    assert_eq!(initialized["authMethods"], json!([]));
    assert_eq!(initialized["agentInfo"]["name"], "agent-delegate");

    let cwd = fixture.cwd();
    let created = front.result("session/new", json!({"cwd": cwd, "mcpServers": []}));
    assert!(created["sessionId"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    assert_eq!(
        model_values(&created["configOptions"]).len(),
        LAUNCHABLE.len()
    );

    front.notify("example/unknown", json!({}));
    let unknown = front.request("example/unknown", json!({}));
    assert_eq!(unknown["error"]["code"], -32601, "{unknown}");
    assert!(front.notifications.is_empty(), "{:?}", front.notifications);
    front.close();

    assert_eq!(snapshot(&fixture.state), before);
}

/// Claim: the model option offers exactly routing's routes on a backend
/// this build launches, less any routing lists as prohibited, and a second
/// probe reads them from the cache without calling routing again. Rejects a
/// catalog that passes routes through unfiltered, or that calls routing on
/// every probe.
#[test]
fn the_model_option_lists_exactly_the_launchable_routes() {
    let fixture = Fixture::new();
    for _ in 0..2 {
        let mut front = fixture.start(&[]);
        let created = front.result(
            "session/new",
            json!({"cwd": fixture.cwd(), "mcpServers": []}),
        );
        assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
        assert_eq!(created["configOptions"][0]["currentValue"], "");
        front.close();
    }
    assert_eq!(fixture.routes_calls(), 1);
}

/// Claim: T3's wrapped first prompt yields the `<user_request>` task, its
/// directive and a brief holding the rest of the task, `Act as` line
/// included; a later prompt's text reaches the run as input without T3's
/// wrapper blocks; and a plain-text prompt yields its directive and brief.
/// Rejects a brief that keeps T3's instruction or runtime blocks, loses the
/// `Act as` line, or keeps the directive line.
#[test]
fn t3_and_plain_prompts_yield_task_directive_and_brief() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();

    let wrapped = front.new_session(&cwd);
    front.select(&wrapped, "claude/implement");
    let answer = front.prompt(
        &wrapped,
        t3_first_prompt(
            "agent-delegate: run --label t3-fixture\n\nFix the parser.\nKeep the tests.",
        ),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let brief_path = fixture
        .state
        .join("agent-delegate/acp/sessions")
        .join(&wrapped)
        .join("brief.md");
    let expected_brief = format!("{ACT_AS}\n\nFix the parser.\nKeep the tests.");
    let turns = fixture.turns();
    let plan = launch_plan(&turns[0]);
    assert_eq!(plan["brief"], expected_brief);
    assert_eq!(
        plan["args"],
        json!([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--label",
            "t3-fixture",
            "--brief",
            brief_path.display().to_string()
        ])
    );
    assert_eq!(plan["cwd"], cwd);
    assert_eq!(
        fs::read_to_string(&brief_path).unwrap(),
        format!("{expected_brief}\n")
    );

    let later: Value = serde_json::from_str(LATER_PROMPT).unwrap();
    front.prompt(&wrapped, later);
    assert_eq!(
        fixture.turns()[1]["work"],
        json!({"work": "input", "text": "this one is sent with auto mode while the turn runs"})
    );

    let verbatim = front.new_session(&cwd);
    front.select(&verbatim, "codex/implement:deep");
    front.prompt(&verbatim, serde_json::from_str(FIRST_PROMPT).unwrap());
    let turns = fixture.turns();
    let plan = launch_plan(&turns[2]);
    assert_eq!(plan["brief"], format!("{ACT_AS}\n\n{FIXTURE_TASK}"));
    assert_eq!(
        plan["args"].as_array().unwrap()[..7],
        json!([
            "run",
            "--profile",
            "implement",
            "--backend",
            "codex",
            "--variant",
            "deep"
        ])
        .as_array()
        .unwrap()[..]
    );
    assert_eq!(plan["args"].as_array().unwrap().len(), 9);

    let plain = front.new_session(&cwd);
    front.select(&plain, "claude/implement");
    front.prompt(
        &plain,
        text_prompt("agent-delegate: run --label plain\n\nDo the plain thing."),
    );
    let turns = fixture.turns();
    let plan = launch_plan(&turns[3]);
    assert_eq!(plan["brief"], "Do the plain thing.");
    assert_eq!(plan["args"][5], "--label");
    assert_eq!(plan["args"][6], "plain");
    front.close();
}

/// Claim: a directive naming a route flag is refused as an agent message
/// naming that flag, the turn ending normally with nothing recorded or
/// handed on; a directive line that is not first is task text. Rejects a
/// front that lets the task choose the route, answers the refusal as a
/// JSON-RPC error, or reads a directive anywhere in the task.
#[test]
fn a_route_flag_is_refused_and_a_later_directive_is_task_text() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();

    let refused = front.new_session(&cwd);
    front.select(&refused, "claude/implement");
    let answer = front.prompt(
        &refused,
        text_prompt("agent-delegate: run --model invented-alpha\n\nDo it."),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let text = front.agent_text(&refused);
    assert!(
        text.contains("--model") && text.contains("chosen in the client"),
        "{text}"
    );
    assert!(fixture.turns().is_empty());
    assert_eq!(fixture.session_record(&refused), None);

    let later = front.new_session(&cwd);
    front.select(&later, "claude/implement");
    front.prompt(
        &later,
        text_prompt("Do it first.\nagent-delegate: run --model invented-alpha"),
    );
    let turns = fixture.turns();
    let plan = launch_plan(&turns[0]);
    assert_eq!(
        plan["brief"],
        "Do it first.\nagent-delegate: run --model invented-alpha"
    );
    assert!(!plan["args"].as_array().unwrap().contains(&json!("--model")));
    front.close();
}

/// The first line of the error `run`'s own parser prints for `arguments`.
fn parser_error(arguments: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(arguments)
        .output()
        .unwrap();
    assert!(!output.status.success());
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .next()
        .unwrap()
        .to_owned()
}

/// Claim: a `run` directive's flags join the selected route in the argument
/// list `run` accepts, and a flag `run`'s parser rejects is refused with that
/// parser's own error. Rejects a plan built outside `run`'s parser, or one
/// handed on unchecked.
#[test]
fn the_run_directive_yields_arguments_run_accepts() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();

    let accepted = front.new_session(&cwd);
    front.select(&accepted, "codex/implement:deep");
    front.prompt(
        &accepted,
        text_prompt("agent-delegate: run --repo '/srv/a checkout' --arc --change acp-front --memory-max 4G --no-steerable\n\nDo it."),
    );
    let turns = fixture.turns();
    let plan = launch_plan(&turns[0]);
    let brief = plan["brief_path"].as_str().unwrap();
    assert_eq!(
        plan["args"],
        json!([
            "run",
            "--profile",
            "implement",
            "--backend",
            "codex",
            "--variant",
            "deep",
            "--repo",
            "/srv/a checkout",
            "--arc",
            "--change",
            "acp-front",
            "--memory-max",
            "4G",
            "--no-steerable",
            "--brief",
            brief
        ])
    );

    let invalid = front.new_session(&cwd);
    front.select(&invalid, "claude/implement");
    let answer = front.prompt(
        &invalid,
        text_prompt("agent-delegate: run --no-such-flag\n\nDo it."),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let expected = parser_error(&[
        "run",
        "--profile",
        "implement",
        "--backend",
        "claude",
        "--no-such-flag",
        "--brief",
        "x",
    ]);
    assert!(expected.contains("--no-such-flag"), "{expected}");
    let text = front.agent_text(&invalid);
    assert!(text.contains(&expected), "{text}");
    assert_eq!(fixture.turns().len(), 1);
    front.close();
}

/// Claim: refusals the user can correct (no route selected, a route routing
/// refuses, an unknown handle, a swarm) are agent messages ending the turn
/// with `end_turn`, and a known handle is fronted. Rejects refusals answered
/// as JSON-RPC errors or handed to the seam.
#[test]
fn refusals_are_agent_messages_that_end_the_turn() {
    let fixture = Fixture::new();
    let known = fixture.state.join("agent-delegate/runs/20261114-known");
    fs::create_dir_all(&known).unwrap();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();
    let cases = [
        (None, "Do it.", "No route is selected"),
        (
            Some("claude/refused"),
            "Do it.",
            "the fixture refuses this profile",
        ),
        (
            None,
            "agent-delegate: handle 20261114-missing",
            "no run has the handle 20261114-missing",
        ),
        (
            None,
            "agent-delegate: swarm s1",
            "not available in this build",
        ),
    ];
    for (route, task, expected) in cases {
        let session = front.new_session(&cwd);
        if let Some(route) = route {
            front.select(&session, route);
        }
        let answer = front.prompt(&session, text_prompt(task));
        assert_eq!(answer["stopReason"], "end_turn", "{task}");
        assert!(
            front.agent_text(&session).contains(expected),
            "{task}: {}",
            front.agent_text(&session)
        );
        assert_eq!(fixture.session_record(&session), None, "{task}");
    }
    assert!(fixture.turns().is_empty());

    let fronting = front.new_session(&cwd);
    front.prompt(
        &fronting,
        text_prompt("agent-delegate: handle 20261114-known"),
    );
    assert_eq!(
        fixture.turns()[0]["work"],
        json!({"work": "attach", "handle": "20261114-known"})
    );
    assert_eq!(
        fixture.session_record(&fronting).unwrap()["handles"],
        json!(["20261114-known"])
    );
    front.close();
}

/// Claim: `session/cancel` reaches the running turn, which answers
/// `cancelled`, and other requests are answered while it runs. Rejects a
/// front that serves requests one at a time or drops the cancel.
#[test]
fn a_cancel_ends_the_running_prompt_as_cancelled() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    let prompt = front.send(
        "session/prompt",
        json!({"sessionId": session, "prompt": text_prompt("double: wait until cancelled")}),
    );
    let listed = front.result("session/list", json!({}));
    assert!(listed["sessions"].is_array());
    let deadline = Instant::now() + ANSWER_WAIT;
    while fixture.turns().is_empty() {
        assert!(Instant::now() < deadline, "the turn never reached the seam");
        thread::sleep(Duration::from_millis(10));
    }
    front.notify("session/cancel", json!({"sessionId": session}));
    let answer = front.answer(prompt);
    assert_eq!(answer["result"]["stopReason"], "cancelled", "{answer}");
    front.close();
}

/// Claim: a session is recorded at its first accepted prompt and not
/// before, with its cwd, route, thread and the run it fronts; list finds it
/// by cwd; load in a new process restores its selection and replays it; and a
/// new session on the same thread adopts it instead of planning a second
/// launch. Rejects records written early, sessions lost across processes,
/// and a resent conversation that launches twice.
#[test]
fn sessions_are_recorded_at_first_prompt_and_found_again() {
    let fixture = Fixture::new();
    let thread = [("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Aone")];
    let cwd = fixture.cwd();
    let mut front = fixture.start(&thread);
    let session = front.new_session(&cwd);
    front.select(&session, "codex/implement:deep");
    assert_eq!(fixture.session_record(&session), None);
    front.prompt(&session, t3_first_prompt("Fix the parser."));
    let record = fixture.session_record(&session).expect("a session record");
    assert_eq!(record["cwd"], cwd);
    assert_eq!(record["route"], "codex/implement:deep");
    assert_eq!(record["t3_thread"], thread[0].1);
    assert_eq!(record["handles"], json!([format!("double-{session}")]));

    let listed = front.result("session/list", json!({"cwd": cwd}));
    assert_eq!(listed["sessions"][0]["sessionId"], session);
    assert_eq!(listed["sessions"][0]["title"], "Fix the parser.");
    let elsewhere = front.result("session/list", json!({"cwd": "/elsewhere"}));
    assert_eq!(elsewhere["sessions"], json!([]));
    front.close();

    let mut front = fixture.start(&thread);
    let loaded = front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": []}),
    );
    assert_eq!(
        loaded["configOptions"][0]["currentValue"],
        "codex/implement:deep"
    );
    assert!(front
        .agent_text(&session)
        .contains(&format!("replayed double-{session}")));
    let missing = front.request(
        "session/load",
        json!({"sessionId": "acp-missing", "cwd": cwd, "mcpServers": []}),
    );
    assert_eq!(missing["error"]["code"], -32002, "{missing}");
    front.close();

    let mut front = fixture.start(&thread);
    let resent = front.new_session(&cwd);
    front.select(&resent, "codex/implement:deep");
    front.prompt(&resent, t3_first_prompt("Fix the parser."));
    front.close();
    let launches = fixture
        .turns()
        .iter()
        .filter(|turn| turn["work"]["work"] == "launch")
        .count();
    assert_eq!(launches, 1);
    let adopted = fixture.session_record(&resent).expect("an adopted record");
    assert_eq!(adopted["adopted_from"], session);
    assert_eq!(adopted["handles"], record["handles"]);
    assert_eq!(fixture.turns().last().unwrap()["work"]["work"], "input");
}

/// Claim: no credential the client hands the front, in its environment or in
/// `mcpServers`, appears anywhere under the state directory after a session
/// that was given one was created, prompted, recorded and loaded. Rejects a
/// record, brief or index that carries a credential.
#[test]
fn no_credential_reaches_the_state_directory() {
    const SECRET: &str = "credential-value-6f1d2c";
    let fixture = Fixture::new();
    let environment = [
        ("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Atwo"),
        ("T3_ACP_MCP_AUTHORIZATION", SECRET),
        ("T3_ACP_MCP_ENDPOINT", "http://127.0.0.1:9/mcp"),
    ];
    let servers = json!([
        {"name": "t3-code", "command": "/bin/false", "args": ["acp-mcp-bridge"],
         "env": [{"name": "T3_ACP_MCP_AUTHORIZATION", "value": SECRET}]},
        {"type": "http", "name": "remote", "url": "http://127.0.0.1:9/mcp",
         "headers": [{"name": "Authorization", "value": format!("Bearer {SECRET}")}]}
    ]);
    let cwd = fixture.cwd();
    let mut front = fixture.start(&environment);
    let created = front.result("session/new", json!({"cwd": cwd, "mcpServers": servers}));
    let session = created["sessionId"].as_str().unwrap().to_owned();
    front.select(&session, "claude/implement");
    front.prompt(&session, t3_first_prompt("Fix the parser."));
    front.close();
    let mut front = fixture.start(&environment);
    front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": servers}),
    );
    front.close();

    let files = snapshot(&fixture.state);
    assert!(fixture.session_record(&session).is_some());
    for (path, bytes) in files {
        assert!(
            !String::from_utf8_lossy(&bytes).contains(SECRET),
            "{} carries the credential",
            path.display()
        );
    }
}

/// Claim: with routing unreachable and no cached catalog, `session/new`
/// fails with a JSON-RPC error naming the cause, and a cached catalog still
/// serves once routing fails. Rejects a session offered with an empty or
/// invented model list, and a cache that stops serving when routing does.
#[test]
fn without_routing_or_a_cache_a_new_session_fails_naming_the_cause() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("routes.json"), "not routing output").unwrap();
    let mut front = fixture.start(&[]);
    let failed = front.request(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    let message = failed["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("route catalog") && message.contains("agent-routing routes"),
        "{failed}"
    );
    front.close();

    fs::write(fixture.root.join("routes.json"), ROUTES).unwrap();
    let mut front = fixture.start(&[]);
    front.new_session(&fixture.cwd());
    front.close();
    let cache = fixture.cache.join("agent-delegate/acp/routes.json");
    let mut cached: Value = serde_json::from_str(&fs::read_to_string(&cache).unwrap()).unwrap();
    cached["fetched_at"] = json!("2000-01-01T00:00:00Z");
    fs::write(&cache, cached.to_string()).unwrap();
    fs::write(fixture.root.join("routes.json"), "not routing output").unwrap();
    let mut front = fixture.start(&[]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
}
