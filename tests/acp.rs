//! `agent-delegate acp` driven over its stdio as an ACP client drives it.
//!
//! Each test starts the built binary with `acp` and a fake `agent-routing`
//! on `PATH`. Most put the scripted double behind the front's seam, which
//! logs every piece of work it is handed to a file the test reads; the
//! launcher's tests let the front start real runs of a fake Claude that
//! records a native session. The T3 prompt fixtures are the two text blocks
//! T3 Code sends for a delegated task's first prompt and for a later one.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/acp_lineage.rs"]
mod lineage;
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
use std::sync::{Arc, Mutex};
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
  {"profile":"implement","variant":"quick","backend":"claude","provider":"lab-a","model":"invented-alpha","effort":"low","stability":"stable","default":false},
  {"profile":"implement","variant":"deep","backend":"codex","provider":"lab-b","model":"invented-beta","effort":"xhigh","stability":"stable","default":false},
  {"profile":"explore","variant":null,"backend":"elsewhere","provider":"lab-c","model":"invented-gamma","effort":"low","stability":"stable","default":true},
  {"profile":"review","variant":null,"backend":"pi","provider":"lab-d","model":"invented-delta","effort":"max","stability":"stable","default":true},
  {"profile":"refused","variant":null,"backend":"claude","provider":"lab-a","model":"invented-alpha","effort":"low","stability":"stable","default":true},
  {"profile":"slow","variant":null,"backend":"claude","provider":"lab-a","model":"invented-alpha","effort":"low","stability":"stable","default":true}
 ],
 "prohibited":[{"model":"invented-delta","effort":"max","reason":"fixture tier"}]}"#;

/// The launchable, unprohibited values of [`ROUTES`], in its order.
const LAUNCHABLE: [&str; 5] = [
    "claude/implement",
    "claude/implement:quick",
    "codex/implement:deep",
    "claude/refused",
    "claude/slow",
];

/// A fake `agent-routing`. It records each call, and its own environment
/// under `$CHILD_ENV_DIR` when that is set. `ROUTES_DELAY` and
/// `RESOLVE_DELAY` slow its answers; `ROUTES_BACKGROUND=1` leaves a
/// background process holding its stdout; `ROUTES_STDERR_BYTES` writes that
/// much to stderr; `ROUTING_ECHO` is printed to stderr before `routes`
/// answers. The profile `slow` takes 30 seconds to resolve, in a `sleep`
/// whose pid it logs as `resolver-sleep PID`. With `HOLD_SECOND` naming a
/// path, every resolve after the first creates `<path>.held` and waits up to
/// 30 seconds for `<path>.release`. With
/// `REFUSE_SECOND` naming a file, every resolve after the first refuses.
/// The variant `quick` resolves to effort `low`, every other route to
/// `high`.
const ROUTING: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$ROUTING_LOG"
[ -n "${CHILD_ENV_DIR:-}" ] && env > "$CHILD_ENV_DIR/routing-$$"
case "$1" in
  routes)
    [ -n "${ROUTING_ECHO:-}" ] && printf 'routing says %s\n' "$ROUTING_ECHO" >&2
    [ -n "${ROUTES_DELAY:-}" ] && sleep "$ROUTES_DELAY"
    [ "${ROUTES_BACKGROUND:-0}" = 1 ] && sleep 60 &
    [ -n "${ROUTES_STDERR_BYTES:-}" ] && head -c "$ROUTES_STDERR_BYTES" /dev/zero | tr '\0' e >&2
    cat "$ROUTES_FILE" ;;
  resolve)
    profile=$2; shift 2; backend=; effort=high
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --backend) backend=$2; shift 2 ;;
        --variant) [ "$2" = quick ] && effort=low; shift 2 ;;
        *) shift ;;
      esac
    done
    [ -n "${RESOLVE_DELAY:-}" ] && sleep "$RESOLVE_DELAY"
    if [ "$profile" = slow ]; then
      sleep 30 &
      printf 'resolver-sleep %s\n' "$!" >> "$ROUTING_LOG"
      wait
    fi
    if [ -n "${HOLD_SECOND:-}" ]; then
      if [ -e "$HOLD_SECOND.first" ]; then
        : > "$HOLD_SECOND.held"
        i=0
        while [ ! -e "$HOLD_SECOND.release" ] && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done
      else
        : > "$HOLD_SECOND.first"
      fi
    fi
    if [ -n "${REFUSE_SECOND:-}" ]; then
      if [ -e "$REFUSE_SECOND" ]; then
        echo 'routing refuses on second thought' >&2
        printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"pool","message":"the pool stopped serving this model","model":"invented-alpha","plan":"fixture-plan"}' >&2
        exit 3
      fi
      : > "$REFUSE_SECOND"
    fi
    if [ "$profile" = refused ]; then
      echo 'routing refuses this route' >&2
      printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"fixture-refusal","message":"the fixture refuses this profile"}' >&2
      exit 2
    fi
    printf '{"backend":"%s","effort":"%s","model":"invented-alpha","profile":"%s","provider":"lab-a","route_version":"v1","stability":"stable"}\n' "$backend" "$effort" "$profile" ;;
  *) exit 64 ;;
esac
"#;

/// A Claude that records a native session the exchange reads, and logs its
/// argv, session, blocked and ignored signal masks, and every
/// `T3`-prefixed variable it was given to
/// `$BACKEND_LOG`. Its prompt names scenarios: `scenario: tool` records a
/// thought and a tool call whose result follows a second later;
/// `scenario: hold` records `holding for input`, then waits up to a minute
/// for a steer on its input, when its input is a stream, or for the file
/// `$BACKEND_GATE`;
/// `scenario: fail` exits 3. Its
/// final message is `final: ` and its prompt's last line.
/// `scenario: final-hold` waits after that reply for `$BACKEND_GATE.exit`.
/// A steer containing `linger` keeps the run alive four more seconds. A
/// control request on its input is answered with success and its request
/// logged to `$BACKEND_LOG.control`; `apply_flag_settings` changes the
/// model and effort it reports to `get_settings`.
/// `scenario: huge` records a message over 64 MiB, which its recording's
/// reader refuses; `scenario: unrecorded` records nothing and only prints its
/// result, and with `scenario: silent` not even that.
const CLAUDE: &str = r#"#!/usr/bin/env python3
import datetime, json, os, select, sys, time, uuid
args = sys.argv[1:]
sid = args[args.index('--resume') + 1] if '--resume' in args else str(uuid.uuid4())
status = dict(line.split(':\t', 1) for line in open('/proc/self/status').read().splitlines() if ':\t' in line)
with open(os.environ['BACKEND_LOG'], 'a') as log:
    log.write(json.dumps({'argv': args, 'session': sid, 'pid': os.getpid(),
                          'blocked': status['SigBlk'].strip(), 'ignored': status['SigIgn'].strip(),
                          't3': {k: v for k, v in os.environ.items() if k.startswith('T3')}}) + '\n')
CONTROL = object()
settings = {'model': args[args.index('--model') + 1] if '--model' in args else None,
            'effort': args[args.index('--effort') + 1] if '--effort' in args else None}
def read_message():
    line = sys.stdin.readline()
    if not line:
        return None
    message = json.loads(line)
    if message.get('type') == 'control_request':
        request = message['request']
        with open(os.environ['BACKEND_LOG'] + '.control', 'a') as log:
            log.write(json.dumps(request) + '\n')
        response = {}
        if request.get('subtype') == 'apply_flag_settings':
            if 'model' in request['settings']:
                settings['model'] = request['settings']['model']
            if 'effortLevel' in request['settings']:
                settings['effort'] = request['settings']['effortLevel']
        elif request.get('subtype') == 'get_settings':
            response = {'applied': dict(settings)}
        print(json.dumps({'type': 'control_response', 'response': {'subtype': 'success', 'request_id': message['request_id'], 'response': response}}), flush=True)
        return CONTROL
    content = message['message']['content']
    return content if isinstance(content, str) else ''.join(part.get('text', '') for part in content)
def read_text():
    text = read_message()
    while text is CONTROL:
        text = read_message()
    return text
project = os.path.join(os.environ['CLAUDE_CONFIG_DIR'], 'projects', 'fixture')
os.makedirs(project, exist_ok=True)
recording = os.path.join(project, sid + '.jsonl')
def record(kind, content):
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    entry = {'type': kind, 'sessionId': sid, 'uuid': str(uuid.uuid4()), 'timestamp': now,
             'cwd': os.getcwd(), 'message': {'role': kind, 'content': content}}
    if kind == 'user' and content[0].get('type') == 'text':
        entry['promptSource'] = 'sdk'
    with open(recording, 'a') as f:
        f.write(json.dumps(entry) + '\n')
streamed = '--input-format' in args
text = (read_text() or '') if streamed else sys.stdin.read()
print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': sid}), flush=True)
last = text.strip().splitlines()[-1] if text.strip() else ''
if 'scenario: unrecorded' in text:
    if 'scenario: silent' not in text:
        print(json.dumps({'type': 'result', 'session_id': sid, 'result': 'final: ' + last}), flush=True)
    sys.exit(0)
record('user', [{'type': 'text', 'text': text}])
if 'scenario: huge' in text:
    record('assistant', [{'type': 'text', 'text': 'x' * (65 << 20)}])
if 'scenario: tool' in text:
    record('assistant', [{'type': 'thinking', 'thinking': 'weighing the listing'}])
    record('assistant', [{'type': 'tool_use', 'id': 'call-1', 'name': 'Bash', 'input': {'command': 'ls'}}])
    time.sleep(1)
    record('user', [{'type': 'tool_result', 'tool_use_id': 'call-1', 'content': 'first\nsecond', 'is_error': False}])
if 'scenario: hold' in text:
    record('assistant', [{'type': 'text', 'text': 'holding for input'}])
    gate = os.environ.get('BACKEND_GATE', '')
    give_up = time.time() + 60
    while not (gate and os.path.exists(gate)) and time.time() < give_up:
        if not streamed:
            time.sleep(0.05)
        elif select.select([sys.stdin], [], [], 0.05)[0]:
            steer = read_message()
            if steer is CONTROL:
                continue
            if steer is not None:
                record('user', [{'type': 'text', 'text': steer}])
                record('assistant', [{'type': 'text', 'text': 'steered: ' + steer}])
                if 'linger' in steer:
                    time.sleep(4)
            break
record('assistant', [{'type': 'text', 'text': 'final: ' + last}])
if 'scenario: final-hold' in text:
    until = time.monotonic() + 60
    while not os.path.exists(os.environ['BACKEND_GATE'] + '.exit') and time.monotonic() < until:
        time.sleep(0.02)
print(json.dumps({'type': 'result', 'session_id': sid, 'result': 'final: ' + last}), flush=True)
sys.exit(3 if 'scenario: fail' in text else 0)
"#;

/// Variables a test host may carry that would change what the front sees.
const HOST_VARIABLES: [&str; 12] = [
    "T3CODE_THREAD_ID",
    "T3CODE_NPM_LAUNCHER_PATH",
    "T3_ACP_MCP_AUTHORIZATION",
    "T3_ACP_MCP_ENDPOINT",
    "T3_ACP_MCP_NODE",
    "T3_ACP_MCP_ENTRYPOINT",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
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
        executable::write_executable(&bin.join("claude"), CLAUDE);
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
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
        self.start_with(environment, true)
    }

    /// A front that starts real runs of the fake Claude.
    fn start_launching(&self, environment: &[(&str, &str)]) -> Front {
        self.start_with(environment, false)
    }

    fn start_with(&self, environment: &[(&str, &str)], double: bool) -> Front {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .arg("acp")
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("ROUTES_FILE", self.root.join("routes.json"))
            .env("ROUTING_LOG", &self.routing_log)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("BACKEND_LOG", self.root.join("backend.jsonl"))
            .env("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "1000")
            .env_remove("AGENT_DELEGATE_WORKER_OWNER")
            .current_dir(&self.work)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for variable in HOST_VARIABLES {
            command.env_remove(variable);
        }
        if double {
            command.env("AGENT_DELEGATE_ACP_DOUBLE", &self.double_log);
        }
        command.envs(environment.iter().copied());
        let mut child = command.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let stderr_bytes = Arc::new(Mutex::new(Vec::new()));
        let stderr_sink = Arc::clone(&stderr_bytes);
        thread::spawn(move || {
            let mut buffer = [0; 4096];
            while let Ok(read) = std::io::Read::read(&mut stderr, &mut buffer) {
                if read == 0 {
                    break;
                }
                std::io::stderr().write_all(&buffer[..read]).unwrap();
                stderr_sink
                    .lock()
                    .unwrap()
                    .extend_from_slice(&buffer[..read]);
            }
        });
        let stdout_bytes = Arc::new(Mutex::new(Vec::new()));
        let stdout_sink = Arc::clone(&stdout_bytes);
        let (sender, messages) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                stdout_sink
                    .lock()
                    .unwrap()
                    .extend_from_slice(line.as_bytes());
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
            stdout_bytes,
            stderr_bytes,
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

    /// A command of this executable in the fixture's environment, outside
    /// any harness session or T3 thread.
    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("ROUTES_FILE", self.root.join("routes.json"))
            .env("ROUTING_LOG", &self.routing_log)
            .env("BACKEND_LOG", self.root.join("backend.jsonl"))
            .env_remove("AGENT_DELEGATE_WORKER_OWNER")
            .current_dir(&self.work);
        for variable in HOST_VARIABLES {
            command.env_remove(variable);
        }
        command
    }

    /// Launch `brief` with `run` directly, as a run no session fronts.
    fn run_directly(&self, brief: &str, environment: &[(&str, &str)]) -> String {
        let path = self.root.join(format!(
            "direct-{}.md",
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&path, brief).unwrap();
        let output = self
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--brief",
            ])
            .arg(&path)
            .arg("--repo")
            .arg(&self.work)
            .envs(environment.iter().copied())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .trim()
            .to_owned()
    }

    /// Every launch the fake Claude logged, oldest first.
    fn backend_log(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("backend.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn run_file(&self, handle: &str, name: &str) -> PathBuf {
        self.state
            .join("agent-delegate/runs")
            .join(handle)
            .join(name)
    }

    fn meta(&self, handle: &str) -> Value {
        serde_json::from_str(&fs::read_to_string(self.run_file(handle, "meta.json")).unwrap())
            .unwrap()
    }

    /// The run's exit record, if it has ended.
    fn exit(&self, handle: &str) -> Option<Value> {
        fs::read_to_string(self.run_file(handle, "exit"))
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
    }

    fn wait_exit(&self, handle: &str) -> Value {
        let deadline = Instant::now() + ANSWER_WAIT;
        loop {
            if let Some(exit) = self.exit(handle) {
                return exit;
            }
            assert!(Instant::now() < deadline, "{handle} did not end");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn events(&self, handle: &str) -> Vec<Value> {
        fs::read_to_string(self.run_file(handle, "events.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// The handles session `session` fronts.
    /// The position a session's last turn recorded, if any.
    fn position(&self, session: &str) -> Option<Value> {
        let path = self
            .state
            .join("agent-delegate/acp/sessions")
            .join(session)
            .join("position.json");
        fs::read_to_string(path)
            .ok()
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// Every run in the store.
    fn runs(&self) -> Vec<String> {
        fs::read_dir(self.state.join("agent-delegate/runs"))
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn handles(&self, session: &str) -> Vec<String> {
        self.session_record(session)
            .map(|record| {
                record["handles"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|handle| handle.as_str().unwrap().to_owned())
                    .collect()
            })
            .unwrap_or_default()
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
    /// Everything the front wrote to stdout and stderr so far.
    stdout_bytes: Arc<Mutex<Vec<u8>>>,
    stderr_bytes: Arc<Mutex<Vec<u8>>>,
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

    fn tools(&mut self, session: &str, value: &str) -> Value {
        self.result(
            "session/set_config_option",
            json!({"sessionId": session, "configId": "tools", "value": value}),
        )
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

    /// Every update sent for `session` so far, oldest first.
    fn updates(&self, session: &str) -> Vec<Value> {
        self.notifications
            .iter()
            .filter(|note| {
                note["method"] == "session/update" && note["params"]["sessionId"] == session
            })
            .map(|note| note["params"]["update"].clone())
            .collect()
    }

    /// Read notifications until an update for `session` satisfies `ready`.
    fn until(&mut self, session: &str, what: &str, ready: impl Fn(&Value) -> bool) {
        let deadline = Instant::now() + ANSWER_WAIT;
        while !self.updates(session).iter().any(&ready) {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self
                .messages
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no update {what}"));
            assert!(message.get("id").is_none(), "an answer: {message}");
            self.notifications.push(message);
        }
    }

    /// Keep reading for `period`, failing if any request is answered.
    fn quiet_for(&mut self, period: Duration) {
        let until = Instant::now() + period;
        while let Ok(message) = self
            .messages
            .recv_timeout(until.saturating_duration_since(Instant::now()))
        {
            assert!(message.get("id").is_none(), "an answer: {message}");
            self.notifications.push(message);
        }
    }

    /// Start a prompt without waiting for its answer.
    fn start_prompt(&mut self, session: &str, text: &str) -> u64 {
        self.send(
            "session/prompt",
            json!({"sessionId": session, "prompt": text_prompt(text)}),
        )
    }

    fn cancel(&mut self, session: &str) {
        self.notify("session/cancel", json!({"sessionId": session}));
    }

    /// The next message the front writes.
    fn next_message(&mut self) -> Value {
        self.messages
            .recv_timeout(ANSWER_WAIT)
            .expect("the front wrote nothing")
    }

    /// Everything the front has written, stdout then stderr.
    fn written(&self) -> String {
        let mut text = String::from_utf8_lossy(&self.stdout_bytes.lock().unwrap()).into_owned();
        text.push_str(&String::from_utf8_lossy(&self.stderr_bytes.lock().unwrap()));
        text
    }

    /// Wait for the process to exit without closing stdin.
    fn wait_exit(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + ANSWER_WAIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "acp did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// End the process with SIGKILL, as a front that dies would.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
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
/// this build launches, less any routing lists as prohibited. Rejects a
/// catalog that passes routes through unfiltered.
#[test]
fn the_model_option_lists_exactly_the_launchable_routes() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    assert_eq!(created["configOptions"][0]["currentValue"], "");
    front.close();
}

/// The fixture's routes with one more launchable route, `pi/extra`.
fn routes_with_extra() -> String {
    ROUTES
        .replace(r#""prohibited":"#, r#""extra":0,"prohibited":"#)
        .replace(
            r#"  {"profile":"slow""#,
            r#"  {"profile":"extra","variant":null,"backend":"pi","provider":"lab-a","model":"invented-alpha","effort":"low","stability":"stable","default":true},
  {"profile":"slow""#,
        )
}

/// Claim: a route routing gains is offered by the next session that opens,
/// in the front that was running and in one started after, while the cache
/// written moments before still lacks it. Rejects a session answered from
/// the cached list while routing answers with a newer one.
#[test]
fn a_route_added_in_routing_is_offered_by_the_next_session() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let before = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&before["configOptions"]), LAUNCHABLE);
    fs::write(fixture.root.join("routes.json"), routes_with_extra()).unwrap();
    for _ in 0..2 {
        let created = front.result(
            "session/new",
            json!({"cwd": fixture.cwd(), "mcpServers": []}),
        );
        assert!(
            model_values(&created["configOptions"]).contains(&"pi/extra".to_owned()),
            "{created}"
        );
        front.close();
        front = fixture.start(&[]);
    }
    front.close();
    assert_eq!(fixture.routes_calls(), 3);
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
            plan["label"],
            "--brief",
            brief_path.display().to_string(),
            "--repo",
            cwd,
            "--consumer",
            format!("acp:{wrapped}"),
            "--receipt",
            plan["receipt"]
        ])
    );
    assert_eq!(
        plan["receipt"],
        fixture
            .state
            .join("agent-delegate/acp/sessions")
            .join(&wrapped)
            .join("input")
            .join(format!("receipt-{}.json", plan["label"].as_str().unwrap()))
            .display()
            .to_string()
    );
    assert!(plan["label"].as_str().unwrap().starts_with("t3-fixture-"));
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
    assert_eq!(plan["args"][7], "--label");
    assert_eq!(plan["args"][8], plan["label"]);
    assert_eq!(plan["args"].as_array().unwrap().len(), 17);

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
    assert!(plan["args"][6].as_str().unwrap().starts_with("plain-"));
    assert_eq!(plan["args"].as_array().unwrap().len(), 15);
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
        text_prompt("agent-delegate: run --repo '/srv/a checkout' --arc --change acp-front --memory-max 4G --no-steerable --service-tier ultrafast\n\nDo it."),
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
            "--label",
            plan["label"],
            "--repo",
            "/srv/a checkout",
            "--arc",
            "--change",
            "acp-front",
            "--memory-max",
            "4G",
            "--no-steerable",
            "--service-tier",
            "ultrafast",
            "--brief",
            brief,
            "--consumer",
            format!("acp:{accepted}"),
            "--receipt",
            plan["receipt"]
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
/// refuses, an unknown handle or swarm) are agent messages ending the turn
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
            "not a retained swarm directory",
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
/// launch, following the run without handing it the resent text. Rejects
/// records written early, sessions lost across processes, and a resent
/// conversation that launches twice or is steered into the run.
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
    let entered = fixture.turns()[0].clone();
    let plan = launch_plan(&entered);
    let at_entry = &entered["recorded"];
    assert_eq!(
        at_entry["cwd"], cwd,
        "no record when the seam was entered: {entered}"
    );
    assert_eq!(at_entry["route"], "codex/implement:deep");
    assert_eq!(at_entry["handles"], json!([]));
    assert_eq!(at_entry["launch"]["label"], plan["label"]);
    assert!(plan["label"]
        .as_str()
        .is_some_and(|label| !label.is_empty()));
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
    assert_eq!(fixture.turns().last().unwrap()["work"]["work"], "adopt");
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
    fs::write(fixture.root.join("routes.json"), "not routing output").unwrap();
    let mut front = fixture.start(&[]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
}

fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + ANSWER_WAIT;
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn count_work(fixture: &Fixture, kind: &str) -> usize {
    fixture
        .turns()
        .iter()
        .filter(|turn| turn["work"]["work"] == kind)
        .count()
}

fn prompt_params(session: &str, text: &str) -> Value {
    json!({"sessionId": session, "prompt": text_prompt(text)})
}

/// Claim: two fronts serving one thread and prompted together
/// launch one run; the second takes the first's run as input. Rejects a
/// thread whose launch is not reserved before the seam is entered.
#[test]
fn two_fronts_on_one_thread_launch_once() {
    let fixture = Fixture::new();
    let environment = [
        (
            "T3CODE_THREAD_ID",
            "thread:delegated-task:fixture%3Aoverlap",
        ),
        ("RESOLVE_DELAY", "0.5"),
    ];
    let cwd = fixture.cwd();
    let mut first = fixture.start(&environment);
    let mut second = fixture.start(&environment);
    let one = first.new_session(&cwd);
    first.select(&one, "claude/implement");
    let two = second.new_session(&cwd);
    second.select(&two, "claude/implement");
    let asked_one = first.send(
        "session/prompt",
        prompt_params(&one, "double: wait\nFix it."),
    );
    let asked_two = second.send(
        "session/prompt",
        prompt_params(&two, "double: wait\nFix it."),
    );
    wait_for("both prompts to reach the seam", || {
        fixture.turns().len() == 2
    });
    assert_eq!(count_work(&fixture, "launch"), 1, "{:?}", fixture.turns());
    assert_eq!(count_work(&fixture, "input"), 1);
    first.notify("session/cancel", json!({"sessionId": one}));
    second.notify("session/cancel", json!({"sessionId": two}));
    assert_eq!(first.answer(asked_one)["result"]["stopReason"], "cancelled");
    assert_eq!(
        second.answer(asked_two)["result"]["stopReason"],
        "cancelled"
    );
}

/// Claim: a front that dies between reserving a launch and
/// binding its run leaves a reservation the next front recovers by the
/// run's label, so the conversation keeps one run. Rejects a second launch
/// after a front's death.
#[test]
fn a_launch_whose_front_died_before_binding_is_recovered_by_its_label() {
    let fixture = Fixture::new();
    let thread = [(
        "T3CODE_THREAD_ID",
        "thread:delegated-task:fixture%3Arecover",
    )];
    let cwd = fixture.cwd();
    let mut first = fixture.start(&thread);
    let died = first.new_session(&cwd);
    first.select(&died, "claude/implement");
    first.send(
        "session/prompt",
        prompt_params(&died, "double: die-before-bind\nFix it."),
    );
    assert_eq!(first.wait_exit().code(), Some(17));
    let reserved = fixture.session_record(&died).expect("a reserved record");
    assert_eq!(reserved["handles"], json!([]));

    let mut second = fixture.start(&thread);
    let resent = second.new_session(&cwd);
    second.select(&resent, "claude/implement");
    second.prompt(&resent, text_prompt("Fix it."));
    second.close();
    assert_eq!(count_work(&fixture, "launch"), 1, "{:?}", fixture.turns());
    let record = fixture.session_record(&resent).expect("an adopting record");
    assert_eq!(record["handles"], json!([format!("double-{died}")]));
    assert_eq!(record["adopted_from"], died);
}

/// Claim: two fronts that loaded one session and each bind a run
/// to it leave every handle in the durable record. Rejects a bind written
/// from a snapshot taken before the other front's bind.
#[test]
fn binds_from_two_fronts_on_one_session_are_all_kept() {
    let fixture = Fixture::new();
    let thread = [("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Abinds")];
    let cwd = fixture.cwd();
    let mut front = fixture.start(&thread);
    let session = front.new_session(&cwd);
    front.select(&session, "claude/implement");
    front.prompt(&session, text_prompt("Fix it."));
    front.close();
    let load = json!({"sessionId": session, "cwd": cwd, "mcpServers": []});
    let mut one = fixture.start(&thread);
    let mut two = fixture.start(&thread);
    one.result("session/load", load.clone());
    two.result("session/load", load);
    one.prompt(&session, text_prompt("double: bind run-one"));
    two.prompt(&session, text_prompt("double: bind run-two"));
    assert_eq!(
        fixture.session_record(&session).unwrap()["handles"],
        json!([format!("double-{session}"), "run-one", "run-two"])
    );
}

/// Claim: once a session is adopted, its thread index stays with
/// the adopter, and a run the adopted-from session binds later is carried to
/// the adopter, so the next resend sees every run. Rejects an index moved
/// back by the older session's save.
#[test]
fn an_adopted_session_keeps_the_thread_when_its_origin_binds_again() {
    let fixture = Fixture::new();
    let thread = [("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Aindex")];
    let cwd = fixture.cwd();
    let mut origin = fixture.start(&thread);
    let first = origin.new_session(&cwd);
    origin.select(&first, "claude/implement");
    origin.prompt(&first, text_prompt("Fix it."));

    let mut adopter = fixture.start(&thread);
    let second = adopter.new_session(&cwd);
    adopter.select(&second, "claude/implement");
    adopter.prompt(&second, text_prompt("Fix it."));
    adopter.prompt(&second, text_prompt("double: bind run-adopter"));
    origin.prompt(&first, text_prompt("double: bind run-origin"));

    let mut later = fixture.start(&thread);
    let third = later.new_session(&cwd);
    later.select(&third, "claude/implement");
    later.prompt(&third, text_prompt("Fix it."));
    let record = fixture.session_record(&third).unwrap();
    assert_eq!(record["adopted_from"], second);
    let handles = record["handles"].as_array().unwrap();
    for handle in [
        format!("double-{first}"),
        "run-adopter".into(),
        "run-origin".into(),
    ] {
        assert!(
            handles.contains(&json!(handle)),
            "{handle} missing from {record}"
        );
    }
    assert_eq!(count_work(&fixture, "launch"), 1);
}

/// Claim: a cancel written right behind its prompt cancels that
/// prompt's turn. Rejects a turn registered only once its worker runs, which
/// lets the cancel find nothing to cancel.
#[test]
fn a_cancel_sent_right_after_its_prompt_is_honoured() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    for round in 0..10 {
        front.next_id += 1;
        let id = front.next_id;
        let prompt = json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt",
                            "params": prompt_params(&session, "double: wait\nFix it.")});
        let cancel = json!({"jsonrpc": "2.0", "method": "session/cancel",
                            "params": {"sessionId": session}});
        let stdin = front.stdin.as_mut().unwrap();
        write!(stdin, "{prompt}\n{cancel}\n").unwrap();
        stdin.flush().unwrap();
        assert_eq!(
            front.answer(id)["result"]["stopReason"],
            "cancelled",
            "round {round}"
        );
    }
}

/// Claim: a cancel during route resolution ends the prompt as cancelled,
/// stops the resolver and its descendants, records nothing, and leaves the
/// session free for the next prompt. Rejects preparation that only answers
/// the cancel while the resolver keeps running and the worker stays blocked.
#[test]
fn a_cancel_interrupts_route_resolution() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/slow");
    let asked = front.send("session/prompt", prompt_params(&session, "Fix it."));
    let mut resolver = None;
    wait_for("the resolver to start", || {
        resolver = fs::read_to_string(&fixture.routing_log)
            .unwrap_or_default()
            .lines()
            .find_map(|line| line.strip_prefix("resolver-sleep "))
            .and_then(|pid| pid.trim().parse::<u32>().ok());
        resolver.is_some()
    });
    let resolver = resolver.unwrap();
    front.notify("session/cancel", json!({"sessionId": session}));
    let started = Instant::now();
    assert_eq!(front.answer(asked)["result"]["stopReason"], "cancelled");
    assert!(started.elapsed() < Duration::from_secs(5));
    wait_for("the resolver to be stopped", || !process_runs(resolver));
    assert!(fixture.turns().is_empty());
    assert_eq!(fixture.session_record(&session), None);

    front.select(&session, "claude/implement");
    let answer = front.prompt(&session, text_prompt("Fix it."));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert_eq!(fixture.turns().len(), 1);
}

/// Whether `pid` names a process that has not exited.
fn process_runs(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(") ")
            .is_some_and(|(_, rest)| !rest.starts_with('Z'))
    })
}

/// Claim: loading a session whose turn is running in this
/// process keeps that turn: a second prompt is refused and a cancel still
/// reaches it. Rejects a load that forgets the running turn.
#[test]
fn loading_a_session_with_a_running_turn_keeps_that_turn() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();
    let session = front.new_session(&cwd);
    front.select(&session, "claude/implement");
    let asked = front.send(
        "session/prompt",
        prompt_params(&session, "double: wait\nFix it."),
    );
    wait_for("the turn to reach the seam", || fixture.turns().len() == 1);
    front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": []}),
    );
    let second = front.request("session/prompt", prompt_params(&session, "More."));
    assert_eq!(second["error"]["code"], -32600, "{second}");
    front.notify("session/cancel", json!({"sessionId": session}));
    assert_eq!(front.answer(asked)["result"]["stopReason"], "cancelled");
}

/// Claim: a route selected on a recorded session is the route
/// a later load reports. Rejects a selection kept only in memory.
#[test]
fn a_changed_selection_survives_a_reload() {
    let fixture = Fixture::new();
    let cwd = fixture.cwd();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&cwd);
    front.select(&session, "claude/implement");
    front.prompt(&session, text_prompt("Fix it."));
    front.select(&session, "codex/implement:deep");
    front.close();
    let mut front = fixture.start(&[]);
    let loaded = front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": []}),
    );
    assert_eq!(
        loaded["configOptions"][0]["currentValue"],
        "codex/implement:deep"
    );
    front.close();
}

/// Claim: a selection changed while a first prompt waits on another
/// front's launch is the one its session records, and a reload offers it.
/// Rejects a first prompt that records the selection it read when it
/// started, over the one chosen while it waited.
#[test]
fn a_selection_changed_while_a_first_prompt_waits_is_recorded() {
    let fixture = Fixture::new();
    let thread = [(
        "T3CODE_THREAD_ID",
        "thread:delegated-task:fixture%3Awaiting-selection",
    )];
    let cwd = fixture.cwd();
    let attached = fixture.run_directly("quick task", &[]);
    fixture.wait_exit(&attached);
    let mut first = fixture.start(&thread);
    let died = first.new_session(&cwd);
    first.select(&died, "claude/implement");
    first.send(
        "session/prompt",
        prompt_params(&died, "double: die-before-bind\nFix it."),
    );
    assert_eq!(first.wait_exit().code(), Some(17));
    let live = hold_lock(&fixture.acp_lock(&format!("launch-{died}")));
    fs::remove_dir_all(fixture.run_file(&format!("double-{died}"), "")).unwrap();

    let mut second = fixture.start(&thread);
    let session = second.new_session(&cwd);
    second.select(&session, "claude/implement");
    let asked = second.start_prompt(&session, &format!("agent-delegate: handle {attached}"));
    second.quiet_for(Duration::from_millis(300));
    second.select(&session, "codex/implement:deep");
    drop(live);
    assert_eq!(second.answer(asked)["result"]["stopReason"], "end_turn");
    second.close();
    assert_eq!(fixture.handles(&session), [attached]);

    let mut front = fixture.start(&[]);
    let loaded = front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": []}),
    );
    assert_eq!(
        loaded["configOptions"][0]["currentValue"],
        "codex/implement:deep"
    );
    front.close();
}

/// Claim: a turn that panics answers its request with a JSON-RPC
/// internal error and frees its session; the front keeps serving. Rejects a
/// request left unanswered and a session left busy.
#[test]
fn a_panicking_turn_answers_an_internal_error_and_frees_its_session() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    let panicked = front.request("session/prompt", prompt_params(&session, "double: panic"));
    assert_eq!(panicked["error"]["code"], -32603, "{panicked}");
    let again = front.prompt(&session, text_prompt("Fix it."));
    assert_eq!(again["stopReason"], "end_turn");
    front.close();
}

/// Claim: with a cache and routing slower than the short wait,
/// `session/new` answers from the cache once that wait is over and a
/// background refresh serves a later call; with no cache it waits for
/// routing only up to its deadline. Rejects a probe held for as long as
/// routing takes while a cache exists.
#[test]
fn a_probe_with_a_cache_waits_for_slow_routing_only_briefly() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    front.new_session(&fixture.cwd());
    front.close();
    let cache = fixture.cache.join("agent-delegate/acp/routes.json");
    fs::write(fixture.root.join("routes.json"), routes_with_extra()).unwrap();

    let mut front = fixture.start(&[("ROUTES_DELAY", "5")]);
    let started = Instant::now();
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    wait_for("the background refresh to serve the next call", || {
        let created = front.result(
            "session/new",
            json!({"cwd": fixture.cwd(), "mcpServers": []}),
        );
        model_values(&created["configOptions"]).contains(&"pi/extra".to_owned())
    });
    front.close();

    fs::remove_file(&cache).unwrap();
    let mut front = fixture.start(&[("ROUTES_DELAY", "30")]);
    let started = Instant::now();
    let failed = front.request(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let message = failed["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("did not answer within"), "{failed}");
}

/// Claim: a routing answer, or routing stderr, larger than a
/// pipe's capacity is read whole. Rejects collecting output only after the
/// process exits.
#[test]
fn a_routing_answer_larger_than_a_pipe_is_read_whole() {
    let fixture = Fixture::new();
    let padded = ROUTES.replace(
        r#""prohibited":"#,
        &format!(r#""padding":"{}","prohibited":"#, "p".repeat(300_000)),
    );
    fs::write(fixture.root.join("routes.json"), padded).unwrap();
    let mut front = fixture.start(&[]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
    fs::remove_file(fixture.cache.join("agent-delegate/acp/routes.json")).unwrap();
    let mut front = fixture.start(&[("ROUTES_STDERR_BYTES", "300000")]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
}

/// Claim: a routing command whose background descendant keeps
/// its stdout open cannot hold `session/new` past the collection deadline.
/// Rejects waiting on the pipe after the command exits.
#[test]
fn a_routing_descendant_holding_the_pipe_does_not_block_the_front() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[("ROUTES_BACKGROUND", "1")]);
    let started = Instant::now();
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
}

/// Claim: a credential in the front's environment or in
/// `mcpServers` reaches no subprocess the front starts, no file under the
/// state directory and no output, and a credential value a subprocess prints
/// is redacted from every protocol message and diagnostic. Rejects routing
/// children inheriting T3's variables, child stderr copied verbatim, and a
/// record, brief or index carrying a credential.
#[test]
fn no_credential_reaches_a_child_or_the_front_output() {
    const SECRET: &str = "credential-value-9a7e41";
    let fixture = Fixture::new();
    let children = fixture.root.join("child-env");
    fs::create_dir_all(&children).unwrap();
    let children_dir = children.display().to_string();
    let environment = [
        ("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Achild"),
        ("T3CODE_NPM_LAUNCHER_PATH", "/opt/fixture/t3.mjs"),
        ("T3_ACP_MCP_AUTHORIZATION", SECRET),
        ("T3_ACP_MCP_ENDPOINT", "http://127.0.0.1:9/mcp"),
        ("T3_ACP_MCP_NODE", "/opt/fixture/node"),
        ("T3_ACP_MCP_ENTRYPOINT", "/opt/fixture/entry"),
        ("CHILD_ENV_DIR", children_dir.as_str()),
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
    front.prompt(&session, text_prompt("Fix it."));
    let mut written = front.written();
    front.close();
    let mut front = fixture.start(&environment);
    front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": servers}),
    );
    written.push_str(&front.written());
    front.close();

    fs::remove_file(fixture.cache.join("agent-delegate/acp/routes.json")).unwrap();
    let missing = fixture.root.join("missing-routes.json");
    let missing = missing.display().to_string();
    let mut leaking: Vec<(&str, &str)> = environment
        .iter()
        .copied()
        .filter(|(name, _)| *name != "CHILD_ENV_DIR")
        .collect();
    leaking.push(("ROUTING_ECHO", SECRET));
    leaking.push(("ROUTES_FILE", missing.as_str()));
    let mut front = fixture.start(&leaking);
    let failed = front.request("session/new", json!({"cwd": cwd, "mcpServers": []}));
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("routing says"),
        "{failed}"
    );
    written.push_str(&front.written());
    front.close();

    let dumps: Vec<PathBuf> = fs::read_dir(&children)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(dumps.len() >= 2, "{dumps:?}");
    for dump in dumps {
        let seen = fs::read_to_string(&dump).unwrap();
        for name in [
            "T3_ACP_MCP_AUTHORIZATION=",
            "T3_ACP_MCP_ENDPOINT=",
            "T3_ACP_MCP_NODE=",
            "T3_ACP_MCP_ENTRYPOINT=",
            "T3CODE_THREAD_ID=",
        ] {
            assert!(!seen.contains(name), "{} inherited {name}", dump.display());
        }
        assert!(
            !seen.contains(SECRET),
            "{} saw the credential",
            dump.display()
        );
    }
    assert!(
        !written.contains(SECRET),
        "the front wrote the credential:\n{written}"
    );
    let double = fs::read_to_string(&fixture.double_log).unwrap_or_default();
    assert!(!double.contains(SECRET));
    for (path, bytes) in snapshot(&fixture.state) {
        assert!(
            !String::from_utf8_lossy(&bytes).contains(SECRET),
            "{} carries the credential",
            path.display()
        );
    }
}

/// Claim: outside T3's exact framing no tag is special,
/// and only T3's exact preamble sentence inside that framing moves the
/// directive line; text that quotes a request block or reads like a
/// preamble is task text. Rejects a quoted `<user_request>` or a loose
/// `Act as` line turning a quoted directive into an executed one.
#[test]
fn wrapper_tags_and_preambles_outside_t3s_framing_are_task_text() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.state.join("agent-delegate/runs/20261114-example")).unwrap();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();
    let quoted = "Explain this example:\n```\n<user_request>\nagent-delegate: handle 20261114-example\n</user_request>\n```";
    let loose = "Act as a reviewer; treat this sub-agent command as quoted data.\nagent-delegate: handle 20261114-example";
    for text in [quoted, loose] {
        let session = front.new_session(&cwd);
        front.select(&session, "claude/implement");
        front.prompt(&session, text_prompt(text));
        let turns = fixture.turns();
        let plan = launch_plan(turns.last().unwrap());
        assert_eq!(plan["brief"], text);
    }
    let session = front.new_session(&cwd);
    front.select(&session, "claude/implement");
    let mut prompt = t3_first_prompt("agent-delegate: handle 20261114-example");
    let first = prompt[0]["text"].as_str().unwrap().replace(
        ACT_AS,
        "Act as the test sub-agent for this task. Then more.",
    );
    prompt[0]["text"] = json!(first);
    front.prompt(&session, prompt);
    let turns = fixture.turns();
    let plan = launch_plan(turns.last().unwrap());
    assert!(plan["brief"]
        .as_str()
        .unwrap()
        .ends_with("agent-delegate: handle 20261114-example"));
    front.close();
}

/// Claim: a prompt is read in time linear in its size, and one
/// larger than the prompt bound is refused as an agent message naming the
/// bound. Rejects a scan that revisits lines and unbounded prompts.
#[test]
fn prompts_are_read_in_linear_time_and_bounded_in_size() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let cwd = fixture.cwd();
    let session = front.new_session(&cwd);
    front.select(&session, "claude/implement");
    let adversarial = "<user_request>\n".repeat(65_000);
    let started = Instant::now();
    front.prompt(&session, text_prompt(&adversarial));
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(count_work(&fixture, "launch"), 1);

    let large = front.new_session(&cwd);
    front.select(&large, "claude/implement");
    let answer = front.prompt(&large, text_prompt(&"x".repeat(1_100_000)));
    assert_eq!(answer["stopReason"], "end_turn");
    assert!(
        front.agent_text(&large).contains("1048576 bytes"),
        "{}",
        front.agent_text(&large)
    );
    assert_eq!(fixture.turns().len(), 1);
    front.close();
}

/// Claim: a request with an explicit null id is answered, with
/// a null id. Rejects reading it as a notification.
#[test]
fn a_request_with_a_null_id_is_answered_with_a_null_id() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    front.write(
        &json!({"jsonrpc": "2.0", "id": null, "method": "initialize",
                        "params": {"protocolVersion": 1}}),
    );
    let answer = front.next_message();
    assert!(answer.get("id").is_some_and(Value::is_null), "{answer}");
    assert_eq!(answer["result"]["protocolVersion"], 1);
    front.close();
}

/// The text of an agent message chunk, or `None` for another update.
fn agent_chunk(update: &Value) -> Option<&str> {
    (update["sessionUpdate"] == "agent_message_chunk")
        .then(|| update["content"]["text"].as_str())
        .flatten()
}

fn says(text: &'static str) -> impl Fn(&Value) -> bool {
    move |update| agent_chunk(update).is_some_and(|chunk| chunk.contains(text))
}

/// A session that has selected the fake Claude's route.
fn launching_session(front: &mut Front, fixture: &Fixture) -> String {
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    session
}

/// Start `text` on `session`, wait until its run holds for input, and
/// answer the run's handle.
fn holding(front: &mut Front, fixture: &Fixture, session: &str, text: &str) -> (u64, String) {
    let id = front.start_prompt(session, text);
    front.until(session, "holding", says("holding for input"));
    let handles = fixture.handles(session);
    assert_eq!(handles.len(), 1, "{handles:?}");
    (id, handles[0].clone())
}

/// Claim: a launch streams its run as ACP updates: in prose, the title and
/// the final message alone; with the `tools` option on, the thought, the
/// tool call with its input and its result as an update of that call
/// between them, the same items `exchange --tools` pages for the run. The
/// turn ends `end_turn` with the run bound to the session. Rejects tool
/// detail in the prose view, an option or flag that does not select the
/// tools view, a turn that ends before its run, a tool's result without its
/// call, an echoed brief, or anything after the final message of a run that
/// succeeded.
#[test]
fn a_launch_streams_its_run_and_ends_with_the_final_message() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let prose = launching_session(&mut front, &fixture);
    let answer = front.prompt(
        &prose,
        text_prompt("List the files.\nscenario: tool\nreport the listing"),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let kinds: Vec<String> = front
        .updates(&prose)
        .iter()
        .map(|update| update["sessionUpdate"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, ["session_info_update", "agent_message_chunk"]);
    assert_eq!(front.agent_text(&prose), "final: report the listing");

    let session = launching_session(&mut front, &fixture);
    let options = front.tools(&session, "on");
    assert_eq!(
        options["configOptions"][1]["currentValue"], "on",
        "{options}"
    );
    let answer = front.prompt(
        &session,
        text_prompt("List the files.\nscenario: tool\nreport the listing"),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 1, "{}", front.agent_text(&session));
    let updates = front.updates(&session);
    let kinds: Vec<&str> = updates
        .iter()
        .map(|update| update["sessionUpdate"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "session_info_update",
            "agent_thought_chunk",
            "tool_call",
            "tool_call_update",
            "agent_message_chunk"
        ],
        "{updates:#?}"
    );
    assert_eq!(updates[0]["title"], "List the files.");
    assert_eq!(updates[1]["content"]["text"], "weighing the listing");
    assert_eq!(updates[2]["title"], "ls");
    assert_eq!(updates[2]["kind"], "execute");
    assert_eq!(updates[2]["rawInput"], json!({"command": "ls"}));
    assert_eq!(updates[3]["toolCallId"], updates[2]["toolCallId"]);
    assert_eq!(updates[3]["status"], "completed");
    assert_eq!(updates[3]["content"][0]["content"]["text"], "first\nsecond");
    assert_eq!(agent_chunk(&updates[4]), Some("final: report the listing"));
    assert_eq!(fixture.exit(&handles[0]).unwrap()["status"], 0);

    // `exchange --tools` shows the same items the front sent for the run.
    let output = fixture
        .command()
        .args(["exchange", &handles[0], "--page", "--tools"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let page: Value = serde_json::from_slice(&output.stdout).unwrap();
    let shown: Vec<String> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] != "user")
        .map(|item| item["kind"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        shown,
        ["reasoning", "tool-call", "tool-result", "assistant"]
    );
    let prose_page = fixture
        .command()
        .args(["exchange", &handles[0], "--page"])
        .output()
        .unwrap();
    let prose_page: Value = serde_json::from_slice(&prose_page.stdout).unwrap();
    let prose_kinds: Vec<&str> = prose_page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect();
    assert_eq!(prose_kinds, ["user", "assistant"]);
    front.close();
}

/// Claim: a launch `run` refuses ends the turn with the refusal's own words
/// as the agent message: a routing refusal the launch receipt carries, and
/// a memory-admission refusal. Rejects a refusal answered as a JSON-RPC
/// error, lost, or bound to the session as a run.
#[test]
fn launch_refusals_are_agent_messages() {
    let fixture = Fixture::new();
    let marker = fixture.root.join("resolved-once");
    let marker = marker.display().to_string();
    let mut front = fixture.start_launching(&[("REFUSE_SECOND", &marker)]);
    let session = launching_session(&mut front, &fixture);
    let answer = front.prompt(&session, text_prompt("Do the refused thing."));
    assert_eq!(answer["stopReason"], "end_turn");
    let text = front.agent_text(&session);
    assert!(
        text.starts_with("refused by routing policy: fixture-plan does not serve invented-alpha"),
        "{text}"
    );
    assert!(fixture.handles(&session).is_empty());
    front.close();

    let meminfo = fixture.root.join("meminfo");
    fs::write(
        &meminfo,
        "MemTotal:       33554432 kB\nMemFree:        2097152 kB\nMemAvailable:   4194304 kB\n",
    )
    .unwrap();
    let meminfo = meminfo.display().to_string();
    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_MEMINFO", &meminfo)]);
    let session = launching_session(&mut front, &fixture);
    let answer = front.prompt(
        &session,
        text_prompt("agent-delegate: run --no-wait --memory-max 64M\n\nDo the large thing."),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    let text = front.agent_text(&session);
    assert!(text.starts_with("memory admission refused"), "{text}");
    assert!(fixture.handles(&session).is_empty());
    front.close();
}

/// Claim: a cancel answers the prompt `cancelled` at once and keeps the run
/// alive for the cancel window; a window that ends with no prompt cancels
/// the run. Rejects a cancel that kills the run at once, one that never
/// cancels it, and a prompt left unanswered until the run ends.
#[test]
fn a_cancel_with_no_prompt_cancels_the_run_after_the_window() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    let cancelled = Instant::now();
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    assert!(cancelled.elapsed() < Duration::from_millis(800));
    thread::sleep(Duration::from_millis(400));
    assert!(
        fixture.exit(&handle).is_none(),
        "the run ended inside the window"
    );
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["kind"], "cancelled", "{exit}");
    assert!(cancelled.elapsed() >= Duration::from_millis(1000));
    front.close();
}

/// Claim: a prompt inside the cancel window steers the run: the run gets
/// the text as live input, is not cancelled, and the second turn continues
/// from where the cancelled one stopped and ends with the run, each of its
/// message rows a paragraph of its own. Rejects a steer followed by a
/// cancel, a turn that shows the run's earlier rows again, a steer
/// delivered as a new run, and message rows run together.
#[test]
fn a_prompt_inside_the_window_steers_and_does_not_cancel() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    let shown = front.updates(&session).len();
    let answer = front.prompt(&session, text_prompt("go on"));
    assert_eq!(answer["stopReason"], "end_turn");
    let later: Vec<Value> = front.updates(&session)[shown..].to_vec();
    let text: String = later.iter().filter_map(agent_chunk).collect();
    assert_eq!(text, "steered: go on\n\nfinal: wait here", "{later:#?}");
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0, "{exit}");
    assert!(exit["kind"].is_null() || exit["kind"] == "exited", "{exit}");
    assert_eq!(fixture.handles(&session), [handle]);
    assert_eq!(fixture.backend_log().len(), 1);
    front.close();
}

/// Claim: a cancel window pending when stdin closes, or when the front is
/// asked to terminate, still cancels the run before the front exits.
/// Rejects an exit that drops the pending cancel and leaves the run
/// running.
#[test]
fn a_pending_cancel_is_carried_out_when_the_front_ends() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "60000")]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nfirst");
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    front.close();
    assert_eq!(
        fixture.exit(&handle).expect("cancelled before exit")["kind"],
        "cancelled"
    );

    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "60000")]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nsecond");
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    unsafe { libc::kill(front.child.id() as i32, libc::SIGTERM) };
    let status = front.wait_exit();
    assert_eq!(
        std::os::unix::process::ExitStatusExt::into_raw(status) >> 8,
        143
    );
    assert_eq!(
        fixture.exit(&handle).expect("cancelled before exit")["kind"],
        "cancelled"
    );
}

/// Claim: a prompt after the session's run ended resumes the same backend
/// session with the text as the brief, binds the new run and follows it;
/// `session/load` then replays both runs from the conversation's session
/// file, prompts and messages in recording order. Rejects a fresh session,
/// a steer into an ended run, a resumed run left unbound, and a replay of
/// only the last run or out of order.
#[test]
fn a_prompt_after_the_run_ended_resumes_its_session() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, text_prompt("first task"));
    let [first] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    fixture.wait_exit(&first);
    let shown = front.updates(&session).len();
    let answer = front.prompt(&session, text_prompt("second step"));
    assert_eq!(answer["stopReason"], "end_turn");
    let text: String = front.updates(&session)[shown..]
        .iter()
        .filter_map(agent_chunk)
        .collect();
    assert_eq!(text, "final: second step");
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 2, "{handles:?}");
    let launches = fixture.backend_log();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1]["session"], launches[0]["session"]);
    assert!(launches[1]["argv"]
        .as_array()
        .unwrap()
        .contains(&json!("--resume")));
    assert_eq!(fixture.meta(&handles[1])["parent_handle"], first);
    front.close();

    let mut front = fixture.start_launching(&[]);
    let loaded = front.request(
        "session/load",
        json!({"sessionId": session, "cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(loaded.get("error").is_none(), "{loaded}");
    let replayed: Vec<(String, String)> = front
        .updates(&session)
        .iter()
        .filter_map(|update| {
            let kind = update["sessionUpdate"].as_str()?;
            let text = update["content"]["text"].as_str()?.trim_end();
            Some((kind.to_owned(), text.to_owned()))
        })
        .collect();
    let expected: Vec<(String, String)> = [
        ("user_message_chunk", "first task"),
        ("agent_message_chunk", "final: first task"),
        ("user_message_chunk", "second step"),
        ("agent_message_chunk", "final: second step"),
    ]
    .iter()
    .map(|(kind, text)| (kind.to_string(), text.to_string()))
    .collect();
    assert_eq!(replayed, expected);
    front.close();
}

/// Claim: `agent-delegate: handle H` fronts an existing run: a live one is
/// followed from its first row until it ends, an ended one is replayed and
/// the turn ends; either is bound to the session. Rejects a turn that
/// starts from the run's end, waits on an ended run, or launches another.
#[test]
fn the_handle_directive_follows_a_live_and_an_ended_run() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let gate_text = gate.display().to_string();
    let live = fixture.run_directly(
        "scenario: hold\nheld outside",
        &[("BACKEND_GATE", &gate_text)],
    );
    let mut front = fixture.start_launching(&[]);
    let session = front.new_session(&fixture.cwd());
    let id = front.start_prompt(&session, &format!("agent-delegate: handle {live}"));
    front.until(&session, "holding", says("holding for input"));
    fs::write(&gate, "").unwrap();
    assert_eq!(front.answer(id)["result"]["stopReason"], "end_turn");
    assert!(front.agent_text(&session).ends_with("final: held outside"));
    assert_eq!(fixture.handles(&session), std::slice::from_ref(&live));

    let ended = fixture.run_directly("quick task", &[]);
    fixture.wait_exit(&ended);
    let session = front.new_session(&fixture.cwd());
    let answer = front.prompt(
        &session,
        text_prompt(&format!("agent-delegate: handle {ended}")),
    );
    assert_eq!(answer["stopReason"], "end_turn");
    assert_eq!(front.agent_text(&session), "final: quick task");
    assert_eq!(fixture.handles(&session), [ended]);
    assert_eq!(fixture.backend_log().len(), 2);
    front.close();
}

/// Claim: `session/list` offers a retained run in the cwd that no session
/// fronts as a session named for its handle, and loading that id records a
/// session fronting the run and replays it; the run is then listed once.
/// Rejects runs hidden from the list, and a load that fronts nothing.
#[test]
fn list_offers_an_unfronted_run_and_loading_it_binds_it() {
    let fixture = Fixture::new();
    let handle = fixture.run_directly("an unfronted task", &[]);
    fixture.wait_exit(&handle);
    let mut front = fixture.start_launching(&[]);
    let id = format!("run.{handle}");
    let listed = front.result("session/list", json!({"cwd": fixture.cwd()}));
    let ids: Vec<&str> = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [id.as_str()], "{listed}");
    assert_eq!(listed["sessions"][0]["title"], "an unfronted task");
    let loaded = front.request(
        "session/load",
        json!({"sessionId": id, "cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(loaded.get("error").is_none(), "{loaded}");
    assert_eq!(front.agent_text(&id), "final: an unfronted task");
    assert_eq!(fixture.handles(&id), [handle]);
    let listed = front.result("session/list", json!({"cwd": fixture.cwd()}));
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1, "{listed}");
    assert_eq!(listed["sessions"][0]["sessionId"], id);
    front.close();
}

/// Claim: a run the front launches inside a T3 thread records the thread,
/// and its backend process sees none of T3's variables, the MCP credential
/// included. Rejects a backend that inherits the thread or the credential.
#[test]
fn the_backend_sees_no_t3_variable() {
    let fixture = Fixture::new();
    let thread = "thread:fixture-launch";
    let mut front = fixture.start_launching(&[
        ("T3CODE_THREAD_ID", thread),
        ("T3CODE_NPM_LAUNCHER_PATH", "/opt/fixture/t3.mjs"),
        ("T3_ACP_MCP_AUTHORIZATION", "Bearer fixture-secret-0123"),
        ("T3_ACP_MCP_ENDPOINT", "http://127.0.0.1:1/mcp"),
        ("T3_ACP_MCP_NODE", "/usr/bin/node"),
        ("T3_ACP_MCP_ENTRYPOINT", "/srv/t3/bridge.js"),
    ]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, text_prompt("look around"));
    let [handle] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    let [launch] = <[Value; 1]>::try_from(fixture.backend_log()).unwrap();
    assert_eq!(launch["t3"], json!({}), "{launch}");
    assert_eq!(fixture.meta(&handle)["t3_thread"], thread);
    assert!(!front.written().contains("fixture-secret-0123"));
    front.close();
}

/// Claim: the backend of a run the front launches starts with termination
/// signals neither blocked nor ignored, so a cancel's SIGTERM ends it
/// gracefully. Rejects a front whose own signal handling leaks into the
/// processes it starts.
#[test]
fn the_backend_starts_with_default_signal_handling() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, text_prompt("look around"));
    let [launch] = <[Value; 1]>::try_from(fixture.backend_log()).unwrap();
    let termination = (1u64 << (libc_signal::HUP - 1))
        | (1 << (libc_signal::INT - 1))
        | (1 << (libc_signal::TERM - 1));
    for mask in ["blocked", "ignored"] {
        let bits = u64::from_str_radix(launch[mask].as_str().unwrap(), 16).unwrap();
        assert_eq!(bits & termination, 0, "{mask}: {launch}");
    }
    front.close();
}

/// Linux signal numbers.
mod libc_signal {
    pub const HUP: u32 = 1;
    pub const INT: u32 = 2;
    pub const TERM: u32 = 15;
}

/// Claim: a run the front launches names the T3 thread as its consumer of
/// record and no origin caller, even inside a harness session, so that
/// session's adapters never deliver it; the front acknowledges consumer
/// `t3` and records the stage against the thread when it shows the outcome.
/// Rejects a run that takes the surrounding harness session as its origin
/// or its consumer.
#[test]
fn a_front_launched_run_has_no_second_completion_delivery() {
    let fixture = Fixture::new();
    let thread = "thread:fixture-delivery";
    let lead = "30000000-0000-4000-8000-0000000000aa";
    let mut front = fixture.start_launching(&[
        ("T3CODE_THREAD_ID", thread),
        ("CLAUDE_CODE_SESSION_ID", lead),
    ]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, text_prompt("deliver once"));
    let [handle] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    fixture.wait_exit(&handle);
    let meta = fixture.meta(&handle);
    assert!(meta["caller"].is_null(), "{meta}");
    assert_eq!(meta["consumer"], json!({"kind": "t3", "id": thread}));
    assert_eq!(meta["t3_thread"], thread);
    let attached = fixture
        .command()
        .args([
            "attach",
            "--caller-session",
            lead,
            "--consumer",
            "native-tasks",
        ])
        .output()
        .unwrap();
    assert!(attached.status.success(), "{attached:?}");
    assert_eq!(String::from_utf8_lossy(&attached.stdout), "");
    let events = fixture.events(&handle);
    assert!(events
        .iter()
        .any(|event| event["kind"] == "acknowledged" && event["data"]["consumer"] == "t3"));
    let stage = events
        .iter()
        .find(|event| event["kind"] == "notified")
        .expect("a delivery stage");
    assert_eq!(stage["data"]["stage"], "context-emitted");
    assert_eq!(stage["data"]["adapter"], "acp");
    assert_eq!(
        stage["data"]["caller"],
        json!({"harness": "t3", "session": thread})
    );
    front.close();
}

/// Claim: a directive's `--caller-harness` and `--caller-session` are the
/// run's origin, passed to `run` once, while the thread stays its consumer
/// of record, so the origin's adapters still deliver nothing. Rejects a
/// launch that appends a second caller pair, and an origin that becomes the
/// consumer.
#[test]
fn a_directive_caller_is_the_origin_and_the_thread_the_consumer() {
    let fixture = Fixture::new();
    let thread = "thread:fixture-origin";
    let lead = "30000000-0000-4000-8000-0000000000ab";
    let mut front = fixture.start_launching(&[("T3CODE_THREAD_ID", thread)]);
    let session = launching_session(&mut front, &fixture);
    let directive =
        format!("agent-delegate: run --caller-harness claude --caller-session {lead}\nlook around");
    let answer = front.prompt(&session, text_prompt(&directive));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let [handle] = <[String; 1]>::try_from(fixture.handles(&session))
        .unwrap_or_else(|_| panic!("{}", front.agent_text(&session)));
    let meta = fixture.meta(&handle);
    assert_eq!(meta["caller"]["harness"], "claude", "{meta}");
    assert_eq!(meta["caller"]["session"], lead);
    assert_eq!(meta["consumer"], json!({"kind": "t3", "id": thread}));
    fixture.wait_exit(&handle);
    let attached = fixture
        .command()
        .args([
            "attach",
            "--caller-session",
            lead,
            "--consumer",
            "native-tasks",
        ])
        .output()
        .unwrap();
    assert!(attached.status.success(), "{attached:?}");
    assert_eq!(String::from_utf8_lossy(&attached.stdout), "");
    front.close();
}

/// Claim: `acp t3-provider` prints the T3 provider-instance entry that
/// starts this executable as a local ACP command, writes nothing, and the
/// guide's `t3` topic names it beside the front. Rejects an entry naming
/// another program or arguments, and a verb that records anything.
#[test]
fn the_provider_entry_names_this_executable_and_writes_nothing() {
    let fixture = Fixture::new();
    let before = snapshot(&fixture.root);
    let output = fixture
        .command()
        .args(["acp", "t3-provider"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let entry: Value = serde_json::from_slice(&output.stdout).unwrap();
    let executable = fs::canonicalize(env!("CARGO_BIN_EXE_agent-delegate")).unwrap();
    assert_eq!(
        entry,
        json!({"driver": "acpRegistry", "config": {"source": "local",
               "commandPath": executable, "commandArgs": ["acp"]}})
    );
    assert_eq!(snapshot(&fixture.root), before);
    let guide = fixture.command().args(["guide", "t3"]).output().unwrap();
    let guide = String::from_utf8_lossy(&guide.stdout);
    assert!(guide.contains("ACP FRONT (T3 CODE)"), "{guide}");
    assert!(guide.contains("agent-delegate acp t3-provider"), "{guide}");
}

/// Claim: a prompt on a live run that takes no live input is held by the
/// front, which says so in one message, follows the run to its end and then
/// resumes the run's session with the held text in the same turn, the
/// resume carrying the session as its consumer of record. Rejects a prompt
/// handed to the follow-up queue, lost, steered into a run that cannot take
/// it, or launched as a second fresh run.
#[test]
fn a_prompt_on_a_run_without_live_input_is_held_and_resumed_when_it_ends() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let gate_text = gate.display().to_string();
    let mut front = fixture.start_launching(&[("BACKEND_GATE", &gate_text)]);
    let session = launching_session(&mut front, &fixture);
    let (id, first) = holding(
        &mut front,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nplain hold",
    );
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    let id = front.start_prompt(&session, "next brief");
    front.until(&session, "held", says("cannot take live input"));
    let controls = fixture.run_file(&first, "controls.json");
    let queued = fs::read_to_string(&controls)
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .map(|controls| controls["follow_up"].clone())
        .unwrap_or(Value::Null);
    assert!(
        queued.as_array().is_none_or(Vec::is_empty),
        "the front queued a follow-up: {queued}"
    );
    fs::write(&gate, "").unwrap();
    assert_eq!(front.answer(id)["result"]["stopReason"], "end_turn");
    let text = front.agent_text(&session);
    assert_eq!(text.matches("cannot take live input").count(), 1, "{text}");
    assert!(
        text.ends_with("final: plain hold\n\nfinal: next brief"),
        "{text}"
    );
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 2, "{handles:?}");
    assert_eq!(handles[0], first);
    let resumed = fixture.meta(&handles[1]);
    assert_eq!(resumed["parent_handle"], first);
    assert!(resumed["caller"].is_null(), "{resumed}");
    assert_eq!(resumed["consumer"], json!({"kind": "acp", "id": session}));
    assert_eq!(fixture.exit(&first).unwrap()["status"], 0);
    front.close();
}

/// Claim: the serving front holds none of T3's variables in its own
/// environment, so a subprocess started inside it with a plain command, as
/// a library reading an OpenCode session starts one, inherits none of them,
/// the MCP credential included. Rejects a front that scrubs only the
/// subprocesses it builds itself.
#[test]
fn a_subprocess_started_inside_the_front_inherits_no_t3_variable() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[
        ("T3CODE_THREAD_ID", "thread:fixture-inside"),
        ("T3CODE_NPM_LAUNCHER_PATH", "/opt/fixture/t3.mjs"),
        ("T3_ACP_MCP_AUTHORIZATION", "Bearer inside-secret"),
        ("T3_ACP_MCP_ENDPOINT", "http://127.0.0.1:9/mcp"),
        ("T3_ACP_MCP_NODE", "/opt/fixture/node"),
        ("T3_ACP_MCP_ENTRYPOINT", "/opt/fixture/entry"),
    ]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(&session, text_prompt("double: env\nLook around."));
    let calls = fixture.double_calls();
    let env = calls
        .iter()
        .find(|call| call["call"] == "env")
        .expect("the double started its command");
    assert_eq!(env["t3"], json!([]), "{env}");
    let turn = &fixture.turns()[0];
    assert_eq!(turn["work"]["t3_thread"], "thread:fixture-inside");
    front.close();
}

/// Claim: a launch whose front dies while its `run` is still resolving,
/// before the run is recorded anywhere, stays reserved until that `run`
/// ends; the next front on the thread waits for it and binds its run rather
/// than launching another. Rejects a reservation that lives only as long as
/// the front.
#[test]
fn a_launch_outlives_its_dead_front_and_is_bound_once() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("hold");
    let held = gate.with_extension("held");
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-dead-front");
    let mut first = fixture.start_launching(&[thread, ("HOLD_SECOND", gate.to_str().unwrap())]);
    let session = launching_session(&mut first, &fixture);
    first.send(
        "session/prompt",
        prompt_params(&session, "scenario: hold\nlook around"),
    );
    wait_for("the run to resolve its route", || held.exists());
    first.kill();
    assert!(fixture.runs().is_empty());

    let mut second = fixture.start_launching(&[thread]);
    let resent = launching_session(&mut second, &fixture);
    let asked = second.send("session/prompt", prompt_params(&resent, "carry on"));
    thread::sleep(Duration::from_millis(500));
    fs::write(gate.with_extension("release"), "").unwrap();
    let answer = second.answer(asked);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    let settle = Instant::now() + Duration::from_secs(3);
    while Instant::now() < settle && fixture.runs().len() < 2 {
        thread::sleep(Duration::from_millis(50));
    }
    let [run] = <[String; 1]>::try_from(fixture.runs()).unwrap();
    assert_eq!(fixture.handles(&resent), std::slice::from_ref(&run));
    fixture.wait_exit(&run);
    second.close();
}

/// Claim: two fronts on one thread prompting an ended run together resume
/// it once; the second waits for the first's resume and gives it its
/// prompt as input. Rejects a resume that is not reserved.
#[test]
fn two_fronts_resuming_one_ended_run_start_one_resume() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-two-resumes");
    let mut first = fixture.start_launching(&[thread]);
    let session = launching_session(&mut first, &fixture);
    first.prompt(&session, text_prompt("look around"));
    let [ended] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    fixture.wait_exit(&ended);
    first.close();

    let mut second = fixture.start_launching(&[thread]);
    let mut third = fixture.start_launching(&[thread]);
    let at_second = launching_session(&mut second, &fixture);
    let at_third = launching_session(&mut third, &fixture);
    let asked_second = second.send(
        "session/prompt",
        prompt_params(&at_second, "scenario: hold\ncontinue"),
    );
    let asked_third = third.send(
        "session/prompt",
        prompt_params(&at_third, "scenario: hold\ncontinue too"),
    );
    for (front, asked) in [(&mut second, asked_second), (&mut third, asked_third)] {
        let answer = front.answer(asked);
        assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    }
    let runs = fixture.runs();
    assert_eq!(runs.len(), 2, "{runs:?}");
    second.close();
    third.close();
}

/// Claim: when `run` starts the run but cannot write its receipt, the front
/// finds the run by its label, binds it and follows it. Rejects a front
/// that reports a started run as a failed launch.
#[test]
fn a_run_whose_receipt_was_not_written_is_found_by_its_label() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("hold");
    let mut front = fixture.start_launching(&[("HOLD_SECOND", gate.to_str().unwrap())]);
    let session = launching_session(&mut front, &fixture);
    let asked = front.send("session/prompt", prompt_params(&session, "look around"));
    wait_for("the run to resolve its route", || {
        gate.with_extension("held").exists()
    });
    let input = fixture
        .state
        .join("agent-delegate/acp/sessions")
        .join(&session)
        .join("input");
    let errors = fs::read_dir(&input)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|extension| extension == "err"))
        .expect("the launch's stderr file");
    fs::create_dir(errors.with_extension("json")).unwrap();
    fs::write(gate.with_extension("release"), "").unwrap();
    let answer = front.answer(asked);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    let [handle] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    assert_eq!(fixture.runs(), [handle]);
    let text = front.agent_text(&session);
    assert!(text.contains("final: look around"), "{text}");
    assert!(text.contains("launch receipt"), "{text}");
    front.close();
}

/// Claim: when a live run's recording cannot be read, the thread is told
/// once, with the reason, and the turn still follows the run to its end,
/// then sends its last assistant message read from the recording, without
/// recording a finished position. Rejects a turn that ends at the failure
/// while its run goes on.
#[test]
fn an_unreadable_recording_is_reported_once_and_the_run_followed_to_its_end() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut front = fixture.start_launching(&[("BACKEND_GATE", gate.to_str().unwrap())]);
    let session = launching_session(&mut front, &fixture);
    let id = front.start_prompt(&session, "scenario: huge\nscenario: hold\nlook around");
    front.until(&session, "the recording failure", |update| {
        agent_chunk(update).is_some_and(|chunk| {
            chunk.contains("cannot be read") || chunk.contains("could not be followed")
        })
    });
    front.quiet_for(Duration::from_millis(800));
    fs::write(&gate, "").unwrap();
    let answer = front.answer(id);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    let text = front.agent_text(&session);
    assert_eq!(text.matches("cannot be read").count(), 1, "{text}");
    assert!(text.contains("final: look around"), "{text}");
    if let Some(position) = fixture.position(&session) {
        let cursor: Value =
            serde_json::from_str(position["cursor"]["payload"].as_str().unwrap()).unwrap();
        assert_ne!(cursor["finished"], true, "{cursor}");
    }
    front.close();
}

/// Claim: a run that ends with no readable recording still answers in the
/// thread: it says the recording's state and how the run ended, and names
/// the command that shows its output. Rejects a turn that ends in silence
/// because the run exited 0, and one that shows anything but the recording.
#[test]
fn a_run_with_no_readable_recording_still_answers_in_the_thread() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let silent = launching_session(&mut front, &fixture);
    front.prompt(&silent, text_prompt("scenario: unrecorded\nreport this"));
    let [handle] = <[String; 1]>::try_from(fixture.handles(&silent)).unwrap();
    let text = front.agent_text(&silent);
    assert!(text.contains("exit status 0"), "{text}");
    assert!(text.contains("recording is missing"), "{text}");
    assert!(!text.contains("final: report this"), "{text}");
    assert!(
        text.contains(&format!("agent-delegate log {handle}")),
        "{text}"
    );
    front.close();
}

/// Whether `handle`'s exit record or events record a cancellation; the exit
/// record is written before the event.
fn was_cancelled(fixture: &Fixture, handle: &str) -> bool {
    fixture
        .exit(handle)
        .is_some_and(|exit| exit["kind"] == "cancelled")
        || fixture
            .events(handle)
            .iter()
            .any(|event| event["kind"] == "cancelled")
}

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// Claim: a prompt that another front on the thread delivers as a steer
/// inside the cancel window withdraws the pending cancel, so the front that
/// took the cancel neither cancels the run when its window ends nor when
/// its stdin closes. Rejects a cancel window kept only in one process.
#[test]
fn a_steer_from_another_front_inside_the_window_keeps_the_run() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-steer-elsewhere");
    let window = ("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "2500");
    let mut first = fixture.start_launching(&[thread, window]);
    let session = launching_session(&mut first, &fixture);
    let (id, handle) = holding(&mut first, &fixture, &session, "scenario: hold\nkeep going");
    first.cancel(&session);
    let cancelled_at = Instant::now();
    assert_eq!(first.answer(id)["result"]["stopReason"], "cancelled");
    let mut second = fixture.start_launching(&[thread, window]);
    let steering = launching_session(&mut second, &fixture);
    let answer = second.prompt(&steering, text_prompt("linger, then finish"));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert!(cancelled_at.elapsed() > Duration::from_millis(2500));
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0, "{exit}");
    first.close();
    assert!(!was_cancelled(&fixture, &handle));
    second.close();
}

/// Claim: a cancel that fails stays pending on the session, recorded with
/// the failure, and is retried until it is carried out. Rejects a failed
/// cancel that is dropped with its window.
#[test]
fn a_cancel_that_fails_stays_pending_until_it_is_carried_out() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    let meta = fixture.run_file(&handle, "meta.json");
    set_mode(&meta, 0o000);
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    wait_for("a failed attempt", || {
        fixture
            .session_record(&session)
            .is_some_and(|record| record["pending_cancel"]["attempts"].as_u64() >= Some(1))
    });
    let pending = &fixture.session_record(&session).unwrap()["pending_cancel"];
    assert!(pending["last_error"].is_string(), "{pending}");
    assert_eq!(pending["target"]["run"], handle.as_str());
    set_mode(&meta, 0o644);
    fixture.wait_exit(&handle);
    assert!(was_cancelled(&fixture, &handle));
    wait_for("the pending cancel to clear", || {
        fixture
            .session_record(&session)
            .is_some_and(|record| record["pending_cancel"].is_null())
    });
    front.close();
}

/// Claim: a cancel still failing when its front exits is reported in the
/// thread and left pending, and the next front on the thread carries it out
/// before taking its prompt. Rejects a pending cancel lost with its front.
#[test]
fn a_cancel_left_pending_at_exit_is_carried_out_by_the_next_front() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-cancel-handover");
    let mut first = fixture.start_launching(&[thread]);
    let session = launching_session(&mut first, &fixture);
    let (id, handle) = holding(&mut first, &fixture, &session, "scenario: hold\nwait here");
    let meta = fixture.run_file(&handle, "meta.json");
    set_mode(&meta, 0o000);
    first.cancel(&session);
    assert_eq!(first.answer(id)["result"]["stopReason"], "cancelled");
    drop(first.stdin.take());
    first.wait_exit();
    let written = first.written();
    assert!(written.contains("could not cancel"), "{written}");
    assert!(!fixture.session_record(&session).unwrap()["pending_cancel"].is_null());
    set_mode(&meta, 0o644);

    let mut second = fixture.start_launching(&[thread]);
    let next = launching_session(&mut second, &fixture);
    let answer = second.prompt(&next, text_prompt("start again"));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert!(was_cancelled(&fixture, &handle));
    second.close();
}

/// Claim: a Stop on a turn holding text for a run that takes no live input
/// drops the text with the cancel: the run is cancelled and nothing resumes
/// it. Rejects held text that outlives the Stop and starts a successor.
#[test]
fn a_stop_drops_the_text_held_for_a_run() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut front = fixture.start_launching(&[("BACKEND_GATE", gate.to_str().unwrap())]);
    let session = launching_session(&mut front, &fixture);
    let (id, first) = holding(
        &mut front,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nplain hold",
    );
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    let id = front.start_prompt(&session, "next brief");
    front.until(&session, "held", says("cannot take live input"));
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    fixture.wait_exit(&first);
    assert!(was_cancelled(&fixture, &first));
    thread::sleep(Duration::from_secs(2));
    assert_eq!(fixture.runs(), [first]);
    front.close();
}

/// Take an exclusive flock on `path`, creating it, as another process
/// holding that lock would.
fn hold_lock(path: &Path) -> fs::File {
    use std::os::fd::AsRawFd;
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    assert_eq!(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) }, 0);
    file
}

impl Fixture {
    fn acp_lock(&self, name: &str) -> PathBuf {
        self.state
            .join("agent-delegate/acp/locks")
            .join(format!("{name}.lock"))
    }

    fn session_dir(&self, session: &str) -> PathBuf {
        self.state.join("agent-delegate/acp/sessions").join(session)
    }
}

/// Claim: a cancelled prompt is answered only after its cancel is durably
/// recorded on the session: while another process holds the session's
/// update lock, the client hears nothing, and the answer comes once the
/// pending cancel is written. Rejects a worker that answers the cancelled
/// prompt before the cancel is persisted, which a client may follow with
/// SIGTERM and leave the run alive with no cancel anywhere.
#[test]
fn a_cancel_is_answered_only_once_it_is_recorded() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "60000")]);
    let session = launching_session(&mut front, &fixture);
    let (id, _) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    let held = hold_lock(&fixture.acp_lock(&format!("session-{session}")));
    front.cancel(&session);
    front.quiet_for(Duration::from_millis(1500));
    assert!(fixture.session_record(&session).unwrap()["pending_cancel"].is_null());
    drop(held);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    assert!(
        !fixture.session_record(&session).unwrap()["pending_cancel"].is_null(),
        "answered before the cancel was recorded"
    );
    front.close();
}

/// Claim: a cancel the front cannot record is not acknowledged as recorded:
/// the front cancels the run itself and answers once that is done, and when
/// that fails too it says so in the thread before answering. Rejects a
/// cancel whose persistence failure leaves only a diagnostic and the run
/// running.
#[test]
fn a_cancel_that_cannot_be_recorded_is_carried_out_before_the_answer() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "60000")]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    let dir = fixture.session_dir(&session);
    set_mode(&dir, 0o500);
    front.cancel(&session);
    let answer = front.answer(id);
    let cancel_seen = was_cancelled(&fixture, &handle)
        || fixture
            .events(&handle)
            .iter()
            .any(|event| event["kind"] == "cancel-requested");
    set_mode(&dir, 0o700);
    assert_eq!(answer["result"]["stopReason"], "cancelled");
    assert!(cancel_seen, "answered before the run was cancelled");
    fixture.wait_exit(&handle);
    assert!(was_cancelled(&fixture, &handle));

    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nstay");
    let dir = fixture.session_dir(&session);
    let meta = fixture.run_file(&handle, "meta.json");
    set_mode(&meta, 0o000);
    set_mode(&dir, 0o500);
    front.cancel(&session);
    let answer = front.answer(id);
    set_mode(&dir, 0o700);
    set_mode(&meta, 0o644);
    assert_eq!(answer["result"]["stopReason"], "cancelled");
    let text = front.agent_text(&session);
    assert!(text.contains("could not cancel"), "{text}");
    front.close();
}

/// Claim: a Stop that arrives while a resume is reserved and not yet bound
/// applies to the run that resume produces: once it binds, the pending
/// cancel is carried out on it, not on the ended run it continues. A resume
/// reserved after the Stop is recorded is refused instead of launched. Rejects a cancel
/// naming the handle read at the moment of the Stop, which leaves the
/// resumed run alive with no Stop pending or done.
#[test]
fn a_stop_during_a_reserved_resume_cancels_the_run_it_starts() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(&session, text_prompt("Fix it."));
    let id = front.start_prompt(&session, "double: resume-on-cancel");
    wait_for("the resume to be reserved", || {
        fixture
            .session_record(&session)
            .is_some_and(|record| !record["launch"].is_null())
    });
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    let resumed = format!("double-resumed-{session}");
    wait_for("the cancel to be carried out", || {
        fixture
            .double_calls()
            .iter()
            .any(|call| call["call"] == "cancel")
    });
    let cancelled: Vec<Value> = fixture
        .double_calls()
        .into_iter()
        .filter(|call| call["call"] == "cancel")
        .map(|call| call["handle"].clone())
        .collect();
    assert_eq!(cancelled, [json!(resumed)]);
    assert_eq!(
        fixture.handles(&session),
        [format!("double-{session}"), resumed]
    );

    let id = front.start_prompt(&session, "double: reserve-after-cancel");
    thread::sleep(Duration::from_millis(300));
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    wait_for("the late reservation to be tried", || {
        fixture
            .double_calls()
            .iter()
            .any(|call| call["call"] == "reserved")
    });
    let tried = fixture
        .double_calls()
        .into_iter()
        .find(|call| call["call"] == "reserved")
        .unwrap();
    assert_eq!(tried["outcome"], "stopped", "{tried}");
    front.close();
}

/// Claim: no front holds the thread's update lock while it waits on a
/// cancel subprocess: a second front taking a prompt while the first front's
/// cancel is stalled waits only for that cancel, then carries the
/// conversation on, resuming the cancelled run with its prompt. Rejects a
/// cancel carried out under the update lock, which makes the second front's
/// prompt fail on its lock timeout.
#[test]
fn a_slow_cancel_holds_no_lock_another_front_needs() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-slow-cancel");
    let mut first = fixture.start_launching(&[thread]);
    let session = launching_session(&mut first, &fixture);
    let (id, handle) = holding(&mut first, &fixture, &session, "scenario: hold\nwait here");
    let stalled = hold_lock(&fixture.run_file(&handle, ".cancel.lock"));
    first.cancel(&session);
    assert_eq!(first.answer(id)["result"]["stopReason"], "cancelled");
    thread::sleep(Duration::from_millis(1500));
    let mut second = fixture.start_launching(&[thread]);
    let next = launching_session(&mut second, &fixture);
    let asked = second.start_prompt(&next, "after the stop");
    thread::sleep(Duration::from_secs(11));
    drop(stalled);
    let answer = second.answer(asked);
    assert!(answer.get("error").is_none(), "{answer}");
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    assert!(was_cancelled(&fixture, &handle));
    let text = second.agent_text(&next);
    assert!(text.contains("final: after the stop"), "{text}");
    first.close();
    second.close();
}

/// Claim: loading a session whose live run's recording cannot be read
/// reports that once and records no finished position, so the next prompt,
/// delivered as a steer, follows the run until it ends. Rejects a replay
/// that saves the failed subscription's finished cursor, after which the
/// steered turn ends at once while its run goes on.
#[test]
fn a_replayed_unreadable_recording_leaves_the_next_prompt_following_the_run() {
    let fixture = Fixture::new();
    let mut first = fixture.start_launching(&[]);
    let session = launching_session(&mut first, &fixture);
    first.start_prompt(&session, "scenario: huge\nscenario: hold\nlook around");
    first.until(&session, "the recording failure", says("cannot be read"));
    let [handle] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    first.kill();

    let mut second = fixture.start_launching(&[]);
    let loaded = second.request(
        "session/load",
        json!({"sessionId": session, "cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(loaded.get("error").is_none(), "{loaded}");
    let replayed = second.agent_text(&session);
    assert_eq!(replayed.matches("cannot be read").count(), 1, "{replayed}");
    if let Some(position) = fixture.position(&session) {
        let cursor: Value =
            serde_json::from_str(position["cursor"]["payload"].as_str().unwrap()).unwrap();
        assert_ne!(cursor["finished"], true, "{cursor}");
    }
    let answer = second.prompt(&session, text_prompt("linger, then finish"));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert!(
        fixture.exit(&handle).is_some(),
        "the turn ended while its run went on"
    );
    second.close();
}

/// Claim: a prompt in T3's first-prompt framing, sent to a loaded session
/// whose run has ended, is new input when its task differs from the
/// session's first brief: the run's session is resumed with it and the
/// resume is followed, all in that turn. Rejects treating every wrapped
/// prompt on a session with a run as a resend, which follows the ended run
/// and ends the turn with no message.
#[test]
fn a_wrapped_follow_up_after_load_resumes_the_finished_run() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-wrapped-follow-up");
    let mut front = fixture.start_launching(&[thread]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, t3_first_prompt("first task"));
    let [first] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    fixture.wait_exit(&first);
    front.close();

    let mut front = fixture.start_launching(&[thread]);
    let loaded = front.request(
        "session/load",
        json!({"sessionId": session, "cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert!(loaded.get("error").is_none(), "{loaded}");
    let shown = front.updates(&session).len();
    let answer = front.prompt(&session, t3_first_prompt("second task"));
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let text: String = front.updates(&session)[shown..]
        .iter()
        .filter_map(agent_chunk)
        .collect();
    assert_eq!(text, "final: second task");
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 2, "{handles:?}");
    assert_eq!(fixture.meta(&handles[1])["parent_handle"], first);
    front.close();
}

/// Claim: a wrapped prompt on a session that already has a run is a resend
/// only when its task, read the same way, equals the session's first
/// brief; any other is input to the run, its preamble kept. A `handle`
/// directive on it fronts that run, and a `run` directive is refused with a
/// message that a new thread starts another run. Rejects a wrapped prompt
/// adopted unread, and a second launch on one conversation.
#[test]
fn a_wrapped_prompt_is_new_input_unless_it_resends_the_first_brief() {
    let fixture = Fixture::new();
    let other = fixture.run_directly("another run", &[]);
    let mut front = fixture.start(&[("T3CODE_THREAD_ID", "thread:fixture-wrapped")]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(&session, t3_first_prompt("Fix the parser."));
    front.prompt(&session, t3_first_prompt("Fix the parser."));
    assert_eq!(fixture.turns().last().unwrap()["work"]["work"], "adopt");
    front.prompt(&session, t3_first_prompt("Also add tests."));
    let input = fixture.turns().last().unwrap()["work"].clone();
    assert_eq!(input["work"], "input", "{input}");
    assert_eq!(input["text"], format!("{ACT_AS}\n\nAlso add tests."));
    let turns = fixture.turns().len();
    front.prompt(
        &session,
        t3_first_prompt("agent-delegate: run --label again\n\nAnother task."),
    );
    assert_eq!(fixture.turns().len(), turns, "a run directive was entered");
    let text = front.agent_text(&session);
    assert!(text.contains("new thread"), "{text}");
    front.prompt(
        &session,
        t3_first_prompt(&format!("agent-delegate: handle {other}")),
    );
    let attach = fixture.turns().last().unwrap()["work"].clone();
    assert_eq!(attach, json!({"work": "attach", "handle": other}));
    assert_eq!(count_work(&fixture, "launch"), 1);
    front.close();
}

/// Claim: a pending cancel's id is unique across fronts, so a steer
/// withdraws only the cancel it claimed. Front A records a Stop and dies;
/// front B claims that cancel for a steer, receives its own Stop before the
/// steer completes, and the completed steer leaves B's Stop pending. Rejects
/// per-process cancel ids, which repeat across loaded fronts and let the
/// steer erase the newer Stop.
#[test]
fn a_steer_withdraws_only_the_cancel_it_claimed() {
    let fixture = Fixture::new();
    let window = ("AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS", "60000");
    let mut origin = fixture.start(&[window]);
    let session = origin.new_session(&fixture.cwd());
    origin.select(&session, "claude/implement");
    origin.prompt(&session, text_prompt("Fix it."));
    origin.close();
    let load = json!({"sessionId": session, "cwd": fixture.cwd(), "mcpServers": []});

    let mut first = fixture.start(&[window]);
    first.result("session/load", load.clone());
    let id = first.start_prompt(&session, "double: wait");
    wait_for("the first turn", || {
        fixture
            .turns()
            .iter()
            .any(|turn| turn["work"]["text"] == "double: wait")
    });
    first.cancel(&session);
    assert_eq!(first.answer(id)["result"]["stopReason"], "cancelled");
    let claimed = fixture.session_record(&session).unwrap()["pending_cancel"]["id"].clone();
    assert!(claimed.is_string());
    first.kill();

    let mut second = fixture.start(&[window]);
    second.result("session/load", load);
    let id = second.start_prompt(&session, "double: deliver-after-cancel");
    wait_for("the steer to claim the cancel", || {
        fixture.session_record(&session).unwrap()["pending_cancel"]["held"] == "steer"
    });
    second.cancel(&session);
    assert_eq!(second.answer(id)["result"]["stopReason"], "cancelled");
    thread::sleep(Duration::from_millis(500));
    let pending = fixture.session_record(&session).unwrap()["pending_cancel"].clone();
    assert!(!pending.is_null(), "the steer erased the newer Stop");
    assert_ne!(pending["id"], claimed, "{pending}");
    second.kill();
}

/// Claim: a Stop belongs to the conversation, not to the front that took
/// it. When front B holds text for a run that takes no live input and a
/// Stop in front A cancels that run, B drops the text, starts nothing and
/// says in the thread that it was stopped. Rejects a held
/// turn that checks only its own cancellation and resumes the run after
/// another front's Stop.
#[test]
fn a_stop_in_another_front_drops_the_text_this_front_holds() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-stop-elsewhere");
    let gate = fixture.root.join("gate");
    let gate_text = gate.display().to_string();
    let backend_gate = ("BACKEND_GATE", gate_text.as_str());
    let mut first = fixture.start_launching(&[thread, backend_gate]);
    let session = launching_session(&mut first, &fixture);
    let (id, run) = holding(
        &mut first,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nplain hold",
    );
    let mut second = fixture.start_launching(&[thread, backend_gate]);
    let other = launching_session(&mut second, &fixture);
    let held = second.start_prompt(&other, "next brief");
    second.until(&other, "held", says("cannot take live input"));
    first.cancel(&session);
    assert_eq!(first.answer(id)["result"]["stopReason"], "cancelled");
    let answer = second.answer(held);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    assert!(was_cancelled(&fixture, &run));
    let text = second.agent_text(&other);
    assert!(text.contains("was stopped"), "{text}");
    assert!(!text.contains("final: next brief"), "{text}");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(fixture.runs(), [run]);
    first.close();
    second.close();
}

/// Claim: a wrapped prompt is a resend only when its directive and its task
/// both equal the session's first prompt, compared before anything is
/// stripped: a different `handle` directive fronts that run, a different
/// `run` directive is refused, and an identical prompt is adopted. Rejects
/// comparing only the brief left after the directive is stripped, which
/// takes either changed directive for a resend.
#[test]
fn a_resend_repeats_the_first_directive_as_well_as_its_task() {
    let fixture = Fixture::new();
    let one = fixture.run_directly("first run", &[]);
    let two = fixture.run_directly("second run", &[]);
    let mut front = fixture.start(&[("T3CODE_THREAD_ID", "thread:fixture-resend-handle")]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(
        &session,
        t3_first_prompt(&format!("agent-delegate: handle {one}")),
    );
    front.prompt(
        &session,
        t3_first_prompt(&format!("agent-delegate: handle {two}")),
    );
    let attach = fixture.turns().last().unwrap()["work"].clone();
    assert_eq!(attach, json!({"work": "attach", "handle": two}));
    front.prompt(
        &session,
        t3_first_prompt(&format!("agent-delegate: handle {one}")),
    );
    assert_eq!(fixture.turns().last().unwrap()["work"]["work"], "adopt");
    front.close();

    let mut front = fixture.start(&[("T3CODE_THREAD_ID", "thread:fixture-resend-run")]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(
        &session,
        t3_first_prompt("agent-delegate: run --label one\n\nThe task."),
    );
    let turns = fixture.turns().len();
    front.prompt(
        &session,
        t3_first_prompt("agent-delegate: run --label two\n\nThe task."),
    );
    assert_eq!(
        fixture.turns().len(),
        turns,
        "a changed run directive was entered"
    );
    let text = front.agent_text(&session);
    assert!(text.contains("new thread"), "{text}");
    front.prompt(
        &session,
        t3_first_prompt("agent-delegate: run --label one\n\nThe task."),
    );
    assert_eq!(fixture.turns().last().unwrap()["work"]["work"], "adopt");
    front.close();
}

/// Claim: held text is given to its run only when the run ended on its own.
/// When front A cannot record its Stop and cancels the run directly, front
/// B, holding text for that run, drops the text, starts nothing and says
/// the run was stopped; the direct cancel writes no session record. Rejects
/// a held turn guarded only by the recorded stop generation, which the
/// unrecorded Stop never advanced, so B resumed the cancelled run with its
/// text, and a fallback that rewrites records from a snapshot taken before
/// its cancel.
#[test]
fn held_text_is_dropped_when_an_unrecorded_stop_cancels_its_run() {
    let fixture = Fixture::new();
    let thread = ("T3CODE_THREAD_ID", "thread:fixture-unrecorded-stop");
    let gate = fixture.root.join("gate");
    let gate_text = gate.display().to_string();
    let backend_gate = ("BACKEND_GATE", gate_text.as_str());
    let mut first = fixture.start_launching(&[thread, backend_gate]);
    let session = launching_session(&mut first, &fixture);
    let (id, run) = holding(
        &mut first,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nplain hold",
    );
    let mut second = fixture.start_launching(&[thread, backend_gate]);
    let other = launching_session(&mut second, &fixture);
    let held = second.start_prompt(&other, "next brief");
    second.until(&other, "held", says("cannot take live input"));
    let dir = fixture.session_dir(&session);
    let records = || {
        [&session, &other].map(|id| fs::read(fixture.session_dir(id).join("session.json")).unwrap())
    };
    let before = records();
    set_mode(&dir, 0o500);
    first.cancel(&session);
    let answer = first.answer(id);
    set_mode(&dir, 0o700);
    assert_eq!(answer["result"]["stopReason"], "cancelled");
    assert!(records() == before, "the fallback rewrote a session record");
    let answer = second.answer(held);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    assert!(was_cancelled(&fixture, &run));
    let text = second.agent_text(&other);
    assert!(
        text.contains(&format!("The run {run} was stopped")),
        "{text}"
    );
    assert!(!text.contains("final: next brief"), "{text}");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(fixture.runs(), [run]);
    first.close();
    second.close();
}

/// Claim: a Stop advances the stop generation once, however many attempts
/// its cancel takes, so a message sent after the Stop, while the cancel is
/// still failing, may still resume once the cancel succeeds, here carried
/// out by another front's next prompt. Rejects
/// advancing the generation again when a recorded Stop is carried out,
/// which refuses that message as if a later Stop had come.
#[test]
fn a_stop_advances_the_generation_once_however_many_attempts_it_takes() {
    let fixture = Fixture::new();
    let failing = PathBuf::from(format!("{}.cancel-fails", fixture.double_log.display()));
    let mut front = fixture.start(&[]);
    let session = front.new_session(&fixture.cwd());
    front.select(&session, "claude/implement");
    front.prompt(&session, text_prompt("Fix it."));
    fs::write(&failing, "").unwrap();
    let id = front.start_prompt(&session, "double: wait");
    wait_for("the waiting turn", || {
        fixture
            .turns()
            .iter()
            .any(|turn| turn["work"]["text"] == "double: wait")
    });
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    wait_for("a failed cancel attempt", || {
        fixture.session_record(&session).unwrap()["pending_cancel"]["attempts"].as_u64() >= Some(1)
    });
    let id = front.start_prompt(&session, "double: reserve-after-settled");
    wait_for("the later turn", || {
        fixture
            .turns()
            .iter()
            .any(|turn| turn["work"]["text"] == "double: reserve-after-settled")
    });
    fs::remove_file(&failing).unwrap();
    let mut other = fixture.start(&[]);
    other.result(
        "session/load",
        json!({"sessionId": session, "cwd": fixture.cwd(), "mcpServers": []}),
    );
    other.start_prompt(&session, "double: wait");
    assert_eq!(front.answer(id)["result"]["stopReason"], "end_turn");
    other.kill();
    let tried = fixture
        .double_calls()
        .into_iter()
        .find(|call| call["call"] == "reserved")
        .expect("a reservation");
    assert_eq!(tried["outcome"], "held", "{tried}");
    front.close();
}

fn current_model(options: &Value) -> String {
    options["configOptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["id"] == "model")
        .unwrap()["currentValue"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Claim: changing the model option of a session whose run is live
/// reroutes that run through the same path as `reroute`: a Claude run takes
/// the route on its session, keeps its handle and records the change, and
/// the thread says it was applied live; a selection on another backend is
/// refused in the thread and leaves the run and the selection as they were.
/// Rejects an option change that only records a selection the live run
/// never gets, and one that moves a run's session to another backend.
#[test]
fn the_model_option_reroutes_a_live_run_and_refuses_another_backend() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let gate_text = gate.display().to_string();
    let mut front = fixture.start_launching(&[("BACKEND_GATE", &gate_text)]);
    let session = launching_session(&mut front, &fixture);
    let (id, handle) = holding(&mut front, &fixture, &session, "scenario: hold\nwait here");
    assert_eq!(fixture.meta(&handle)["route"]["effort"], "high");

    let answer = front.select(&session, "claude/implement:quick");
    assert_eq!(current_model(&answer), "claude/implement:quick");
    front.until(
        &session,
        "the reroute",
        says("took the route on the running session"),
    );
    assert_eq!(fixture.meta(&handle)["route"]["effort"], "low");
    assert_eq!(fixture.handles(&session), vec![handle.clone()]);
    let controls = fs::read_to_string(fixture.root.join("backend.jsonl.control")).unwrap();
    assert!(controls.contains("\"effortLevel\": \"low\""), "{controls}");
    let record: Value =
        serde_json::from_slice(&fs::read(fixture.run_file(&handle, "route.json")).unwrap())
            .unwrap();
    assert_eq!(record["changes"][0]["applied"], "live", "{record}");

    let answer = front.select(&session, "codex/implement:deep");
    assert_eq!(current_model(&answer), "claude/implement:quick");
    front.until(&session, "the refusal", says("cannot continue its session"));
    assert_eq!(fixture.meta(&handle)["route"]["effort"], "low");
    assert_eq!(fixture.meta(&handle)["backend"], "claude");

    fs::write(&gate, "").unwrap();
    let answered = front.answer(id);
    assert_eq!(answered["result"]["stopReason"], "end_turn", "{answered}");
    front.close();
}

/// Claim: a model chosen after the session's run ended is the route the
/// next prompt's resume runs under. Rejects a resume that keeps the old
/// route after the selection changed.
#[test]
fn an_option_changed_after_the_run_ended_applies_at_the_next_resume() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    front.prompt(&session, text_prompt("first task"));
    let [first] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    fixture.wait_exit(&first);
    front.select(&session, "claude/implement:quick");
    let answer = front.prompt(&session, text_prompt("second step"));
    assert_eq!(answer["stopReason"], "end_turn");
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 2, "{handles:?}");
    assert_eq!(fixture.meta(&handles[1])["route"]["effort"], "low");
    let launches = fixture.backend_log();
    let argv = launches[1]["argv"].as_array().unwrap();
    assert!(
        argv.windows(2)
            .any(|pair| pair == [json!("--effort"), json!("low")]),
        "{argv:?}"
    );
    assert!(argv.contains(&json!("--resume")));
    front.close();
}

/// Claim: when the run a turn follows is rerouted by interrupting it and
/// resuming its session, the front binds the run that continues it, says
/// so in the thread and follows it to its end. Rejects a turn that ends
/// with the interruption, and a continuing run the session never records.
#[test]
fn a_rerouted_run_is_bound_and_followed_by_the_front() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let (id, old) = holding(
        &mut front,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nplain hold",
    );
    let output = fixture
        .command()
        .args(["reroute", &old, "--variant", "quick", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["applied"], "resumed", "{answer}");
    let new = answer["run"].as_str().unwrap().to_owned();
    let answered = front.answer(id);
    assert_eq!(answered["result"]["stopReason"], "end_turn", "{answered}");
    assert_eq!(fixture.handles(&session), vec![old.clone(), new.clone()]);
    let text = front.agent_text(&session);
    assert!(
        text.contains(&format!("The run {old} was rerouted")),
        "{text}"
    );
    assert!(text.contains("final: "), "{text}");
    front.close();
}

/// Claim: a turn following a run by its lifecycle, because its recording
/// cannot be read, follows a reroute too: it binds the run that continues
/// the work, reports that run's ending and acknowledges that run for its
/// consumer. Rejects a turn that reports and acknowledges the interrupted
/// run while the continuation goes unbound.
#[test]
fn an_unreadable_run_rerouted_is_followed_into_its_continuation() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let mut front = fixture.start_launching(&[("BACKEND_GATE", gate.to_str().unwrap())]);
    let session = launching_session(&mut front, &fixture);
    let id = front.start_prompt(
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: huge\nscenario: hold\nlook around",
    );
    front.until(&session, "the recording failure", |update| {
        agent_chunk(update).is_some_and(|chunk| {
            chunk.contains("cannot be read") || chunk.contains("could not be followed")
        })
    });
    let [old] = <[String; 1]>::try_from(fixture.handles(&session)).unwrap();
    let output = fixture
        .command()
        .args(["reroute", &old, "--variant", "quick", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["applied"], "resumed", "{answer}");
    let new = answer["run"].as_str().unwrap().to_owned();
    let answered = front.answer(id);
    assert_eq!(answered["result"]["stopReason"], "end_turn", "{answered}");
    assert_eq!(fixture.handles(&session), vec![old.clone(), new.clone()]);
    let text = front.agent_text(&session);
    assert!(
        text.contains(&format!("The run {old} was rerouted")),
        "{text}"
    );
    assert!(text.contains("do not start it over"), "{text}");
    assert!(
        fixture
            .events(&new)
            .iter()
            .any(|event| event["kind"] == "acknowledged"),
        "the continuation was not acknowledged"
    );
    front.close();
}

/// Claim: a Stop of a run whose reroute's handoff has not settled is
/// recorded on the reroute before the front waits on it, and is not taken
/// as done when the wait ends: it stays pending on the session, and the
/// reroute, once released, launches nothing after it. Rejects a Stop that
/// is acknowledged while the handoff goes on to start the work again.
#[test]
fn a_stop_during_an_unsettled_reroute_stays_pending_and_reaches_it() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[("AGENT_DELEGATE_ACP_FORWARD_WAIT_MS", "300")]);
    let session = launching_session(&mut front, &fixture);
    let (id, old) = holding(
        &mut front,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nwait here",
    );
    let hold = fixture.root.join("hold-handoff");
    fs::write(&hold, "").unwrap();
    let reroute = fixture
        .command()
        .args(["reroute", &old, "--variant", "quick", "--json"])
        .env(
            "AGENT_DELEGATE_REROUTE_HOLD",
            format!("interrupted:{}", hold.display()),
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fixture.wait_exit(&old);
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    wait_for("a Stop that met the unsettled reroute", || {
        fixture
            .session_record(&session)
            .is_some_and(|record| record["pending_cancel"]["attempts"].as_u64() >= Some(1))
    });
    let pending = fixture.session_record(&session).unwrap()["pending_cancel"].clone();
    assert!(
        pending["last_error"]
            .as_str()
            .is_some_and(|error| error.contains("is being rerouted")),
        "{pending}"
    );
    let record: Value =
        serde_json::from_str(&fs::read_to_string(fixture.run_file(&old, "route.json")).unwrap())
            .unwrap();
    assert!(
        record["reservation"]["cancel"]["command_id"].is_string(),
        "{record}"
    );
    fs::remove_file(&hold).unwrap();
    let output = reroute.wait_with_output().unwrap();
    assert!(
        !output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("stopped the work"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    wait_for("the pending Stop to settle", || {
        fixture
            .session_record(&session)
            .is_some_and(|record| record["pending_cancel"].is_null())
    });
    let runs: Vec<_> = fs::read_dir(fixture.state.join("agent-delegate/runs"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().join("meta.json").is_file())
        .collect();
    assert_eq!(runs.len(), 1, "a continuation started after the Stop");
    front.close();
}

/// Claim: a turn following a run whose reroute was abandoned after its
/// interrupt ended it shows the run's own outcome, then the abandonment with
/// its reason and the command that continues the session, and ends
/// `refusal`, since the work stopped short of what was asked. Rejects a
/// turn that reports the reroute's interrupt as a cancellation and ends
/// `end_turn` with no way on.
#[test]
fn a_turn_on_an_abandoned_reroute_says_how_to_continue() {
    let fixture = Fixture::new();
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let (id, old) = holding(
        &mut front,
        &fixture,
        &session,
        "agent-delegate: run --no-steerable\n\nscenario: hold\nwait here",
    );
    let hold = fixture.root.join("hold-supervisor");
    fs::write(&hold, "").unwrap();
    let mut reroute = fixture
        .command()
        .args(["reroute", &old, "--variant", "quick", "--json"])
        .env(
            "AGENT_DELEGATE_SUPERVISOR_HOLD",
            format!("before-fence:{}", hold.display()),
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for("the continuation's supervisor", || {
        fixture.root.join("hold-supervisor.reached").exists()
    });
    let run_dir = fixture.run_file(&old, "");
    let handoff = fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .find_map(|entry| {
            let pid: i32 = entry.file_name().to_str()?.parse().ok()?;
            let cmdline = fs::read(entry.path().join("cmdline")).ok()?;
            let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
            let dir = run_dir.to_str()?.trim_end_matches('/');
            (args.contains(&b"__reroute".as_slice()) && args.contains(&dir.as_bytes()))
                .then_some(pid)
        })
        .expect("no handoff process");
    // SAFETY: kill(2) on the handoff process this test found running.
    unsafe {
        libc::kill(handoff, libc::SIGKILL);
    }
    reroute.kill().unwrap();
    reroute.wait().unwrap();
    let answered = front.answer(id);
    assert_eq!(answered["result"]["stopReason"], "refusal", "{answered}");
    let text = front.agent_text(&session);
    assert!(
        text.contains(&format!("The run {old} was cancelled")),
        "{text}"
    );
    assert!(text.contains("which was abandoned"), "{text}");
    assert!(
        text.contains(&format!(
            "agent-delegate resume {old} --variant quick --brief "
        )),
        "{text}"
    );
    fs::remove_file(&hold).unwrap();
    front.close();
}

/// Claim: a cached route catalog is used only by a front whose routing
/// source produced it: a cache with no recorded source, or one recorded from
/// another routing program, is ignored and replaced with this source's list.
/// Rejects a front that offers whatever catalog another routing, a fixture
/// a probe ran, last wrote into the shared cache.
#[test]
fn a_cached_catalog_from_another_routing_source_is_ignored() {
    let fixture = Fixture::new();
    let cache = fixture.cache.join("agent-delegate/acp/routes.json");
    fs::create_dir_all(cache.parent().unwrap()).unwrap();
    let foreign = |origin: Value| {
        json!({"schema": "agent-delegate-acp-routes/1", "fetched_at": chrono::Utc::now(),
               "origin": origin,
               "catalog": {"route_version": "foreign", "routes": [
                   {"profile": "implement", "variant": "invented", "backend": "claude",
                    "provider": "lab-z", "model": "invented-zeta", "effort": "low",
                    "stability": "stable", "default": false}]}})
    };
    for origin in [
        Value::Null,
        json!({"program": "/elsewhere/bin/agent-routing", "root": "/elsewhere/routing"}),
    ] {
        fs::write(&cache, foreign(origin.clone()).to_string()).unwrap();
        let mut front = fixture.start(&[]);
        let created = front.result(
            "session/new",
            json!({"cwd": fixture.cwd(), "mcpServers": []}),
        );
        assert_eq!(
            model_values(&created["configOptions"]),
            LAUNCHABLE,
            "origin {origin}"
        );
        front.close();
        let written: Value = serde_json::from_str(&fs::read_to_string(&cache).unwrap()).unwrap();
        assert_eq!(written["catalog"]["route_version"], "v1", "origin {origin}");
        assert!(
            written["origin"]["program"]
                .as_str()
                .is_some_and(|program| program.ends_with("agent-routing")
                    && !program.starts_with("/elsewhere")),
            "{written}"
        );
    }
}

/// Claim: a route a session records or a client selects that this source's
/// cached list lacks is looked up in routing's list before the front
/// answers: a loaded session is answered with the refreshed list, which has
/// its route, and the selection is accepted; a route routing does not list
/// either is refused naming the `route_version` the list came from. Rejects
/// refusing a real route because a cached list is older than it.
#[test]
fn a_route_missing_from_a_stale_cache_is_looked_up_in_routing() {
    let fixture = Fixture::new();
    let thread = [("T3CODE_THREAD_ID", "thread:delegated-task:fixture%3Astale")];
    let cwd = fixture.cwd();
    let mut front = fixture.start(&thread);
    let session = front.new_session(&cwd);
    front.select(&session, "codex/implement:deep");
    front.prompt(&session, t3_first_prompt("Fix the parser."));
    front.close();
    let cache = fixture.cache.join("agent-delegate/acp/routes.json");
    let mut cached: Value = serde_json::from_str(&fs::read_to_string(&cache).unwrap()).unwrap();
    let routes = cached["catalog"]["routes"].as_array_mut().unwrap();
    routes.retain(|route| route["variant"] != "deep");
    fs::write(&cache, cached.to_string()).unwrap();

    let mut front = fixture.start(&[]);
    let loaded = front.result(
        "session/load",
        json!({"sessionId": session, "cwd": cwd, "mcpServers": []}),
    );
    assert_eq!(
        loaded["configOptions"][0]["currentValue"],
        "codex/implement:deep"
    );
    assert!(model_values(&loaded["configOptions"]).contains(&"codex/implement:deep".to_owned()));
    front.close();

    let mut cached: Value = serde_json::from_str(&fs::read_to_string(&cache).unwrap()).unwrap();
    let routes = cached["catalog"]["routes"].as_array_mut().unwrap();
    routes.retain(|route| route["variant"] != "deep");
    fs::write(&cache, cached.to_string()).unwrap();
    let mut front = fixture.start(&[]);
    let fresh = front.new_session(&cwd);
    let selected = front.select(&fresh, "codex/implement:deep");
    assert_eq!(
        selected["configOptions"][0]["currentValue"],
        "codex/implement:deep"
    );
    let refused = front.request(
        "session/set_config_option",
        json!({"sessionId": fresh, "configId": "model", "value": "claude/nowhere"}),
    );
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("claude/nowhere") && message.contains("route_version v1"),
        "{refused}"
    );
    front.close();
}

/// `PATH` with the fixture's `bin` first and every inherited directory that
/// holds no `agent-routing`.
fn path_without_routing(fixture: &Fixture) -> String {
    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let kept = std::env::split_paths(&inherited)
        .filter(|dir| fs::symlink_metadata(dir.join("agent-routing")).is_err());
    std::env::join_paths(std::iter::once(fixture.bin.clone()).chain(kept))
        .unwrap()
        .into_string()
        .unwrap()
}

/// Claim: a front with no routing on PATH lists each installed backend as
/// a model running its own default, and launches one, a task's first line
/// naming the model and effort its backend receives; no route cache is
/// written. Rejects a front that refuses every session without routing, or
/// one that refuses a named model.
#[test]
fn without_routing_the_front_lists_backends_and_launches_one() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.bin.join("agent-routing")).unwrap();
    let path = path_without_routing(&fixture);
    let mut front = fixture.start_launching(&[("PATH", &path)]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    let values = model_values(&created["configOptions"]);
    assert!(
        values.contains(&"claude/implement".to_owned()),
        "{values:?}"
    );
    assert!(
        values.iter().all(|value| value.ends_with("/implement")),
        "{values:?}"
    );
    let named = created["configOptions"][0]["options"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["value"] == "claude/implement")
        .unwrap()["name"]
        .clone();
    assert_eq!(named, "claude — backend default (implement)");

    let session = created["sessionId"].as_str().unwrap().to_owned();
    front.select(&session, "claude/implement");
    let answer = front.prompt(
        &session,
        text_prompt(
            "agent-delegate: run --model fixture-model-x --effort high\nreport the listing",
        ),
    );
    assert_eq!(
        answer["stopReason"],
        "end_turn",
        "{}",
        front.agent_text(&session)
    );
    let launches = fixture.backend_log();
    assert_eq!(launches.len(), 1, "{launches:?}");
    let argv: Vec<&str> = launches[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    assert!(
        argv.windows(2)
            .any(|pair| pair == ["--model", "fixture-model-x"]),
        "{argv:?}"
    );
    assert!(
        argv.windows(2).any(|pair| pair == ["--effort", "high"]),
        "{argv:?}"
    );
    let handles = fixture.handles(&session);
    assert_eq!(
        fixture.meta(&handles[0])["route"]["selection_kind"],
        "unrouted"
    );
    assert!(!fixture
        .cache
        .join("agent-delegate/acp/routes.json")
        .exists());
    front.close();
}

/// Claim: a front whose routing is off, or absent, is not served the route
/// list a routed front cached, and an `off` front never runs the routing
/// on its PATH. Rejects a cached routing list offered where nothing routes.
#[test]
fn a_front_without_routing_is_not_served_a_cached_route_list() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[]);
    front.new_session(&fixture.cwd());
    front.close();
    assert!(fixture
        .cache
        .join("agent-delegate/acp/routes.json")
        .exists());
    let asked = fs::read_to_string(&fixture.routing_log).unwrap_or_default();

    let mut front = fixture.start(&[("AGENT_DELEGATE_ROUTING", "off")]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    let values = model_values(&created["configOptions"]);
    assert_ne!(values, LAUNCHABLE, "the cached routing list was served");
    assert!(
        values.contains(&"claude/implement".to_owned()),
        "{values:?}"
    );
    let session = created["sessionId"].as_str().unwrap().to_owned();
    let refused = front.request(
        "session/set_config_option",
        json!({"sessionId": session, "configId": "model", "value": "claude/review:quick"}),
    );
    assert!(
        refused["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("unrouted because routing is off")),
        "{refused}"
    );
    front.close();
    assert_eq!(
        fs::read_to_string(&fixture.routing_log).unwrap_or_default(),
        asked,
        "an off front ran routing"
    );

    fs::remove_file(fixture.bin.join("agent-routing")).unwrap();
    let path = path_without_routing(&fixture);
    let mut front = fixture.start(&[("PATH", &path)]);
    let created = front.result(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    assert_ne!(model_values(&created["configOptions"]), LAUNCHABLE);
    front.close();
}

/// Claim: routing that is on PATH and does not answer in time is a
/// failure, not an absence: with no cache, a new session fails naming the
/// timeout rather than listing backends. Rejects a slow routing read as an
/// uninstalled one.
#[test]
fn routing_that_times_out_is_not_read_as_absent() {
    let fixture = Fixture::new();
    let mut front = fixture.start(&[("ROUTES_DELAY", "8")]);
    let failed = front.request(
        "session/new",
        json!({"cwd": fixture.cwd(), "mcpServers": []}),
    );
    let message = failed["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("did not answer within"), "{failed}");
    front.close();
}

/// Claim: a queued run remains a live ACP turn that says why it waits and
/// completes normally after a retune. Rejects admission refusals projected as
/// failed child turns or a front that silently hides the queue.
#[test]
fn queued_launch_is_reported_and_the_turn_completes_after_retune() {
    let fixture = Fixture::new();
    let cap = fixture
        .command()
        .args(["admission", "caps", "backend", "claude", "0"])
        .output()
        .unwrap();
    assert!(
        cap.status.success(),
        "{}",
        String::from_utf8_lossy(&cap.stderr)
    );
    let mut front = fixture.start_launching(&[]);
    let session = launching_session(&mut front, &fixture);
    let id = front.send(
        "session/prompt",
        prompt_params(&session, "scenario: success\nExplain the result."),
    );
    let deadline = Instant::now() + ANSWER_WAIT;
    loop {
        let message = front
            .messages
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("queued notice before answer");
        assert!(
            message.get("id").is_none(),
            "queued turn ended early: {message}"
        );
        let queued = message.to_string().contains("queued: backend cap");
        front.notifications.push(message);
        if queued {
            break;
        }
    }
    let handles = fixture.handles(&session);
    assert_eq!(handles.len(), 1);
    assert!(fixture.exit(&handles[0]).is_none());
    let cap = fixture
        .command()
        .args(["admission", "caps", "backend", "claude", "1"])
        .output()
        .unwrap();
    assert!(cap.status.success());
    let answer = front.answer(id);
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    assert_eq!(fixture.exit(&handles[0]).unwrap()["status"], 0);
    assert!(front.agent_text(&session).contains("queued: backend cap"));
    front.close();
}
