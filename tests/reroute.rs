//! `reroute`: changing the route of a live run.
//!
//! Each test starts real runs of fake backends through the built binary,
//! with a fake `agent-routing` that resolves the `implement` profile's
//! variants of an invented model, and a fake `arc` that logs its calls. The
//! fake Claude reads stream-json input and answers control requests; the
//! fake Codex is an `exec` run with no live channel, which a reroute
//! interrupts and resumes.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/process_state.rs"]
mod process_state;
#[allow(dead_code)]
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Resolves `implement` and its variants: none is the profile's own route,
/// `high` and `medium` other efforts, `other-model` another model of the
/// same provider, `other-provider` a route another provider pays for, and
/// `prohibited` a tier routing refuses. `validate` refuses the model
/// `banned-model` and accepts any other tuple.
const ROUTING: &str = r#"#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.path.join(os.environ['FAKE_DIR'], 'routing.jsonl'), 'a') as f:
    f.write(json.dumps(args) + '\n')
def opt(name):
    return args[args.index(name) + 1] if name in args else None
if args[0] == 'resolve':
    profile = args[1].split(':')[0]
    variant = opt('--variant') or (args[1].split(':')[1] if ':' in args[1] else None)
    if variant == 'prohibited':
        sys.stderr.write('agent-routing: invented-model#max is a prohibited tier\n')
        sys.exit(2)
    table = {None: ('invented-model', 'low', 'fixture'),
             'high': ('invented-model', 'high', 'fixture'),
             'medium': ('invented-model', 'medium', 'fixture'),
             'other-model': ('invented-model-b', 'high', 'fixture'),
             'other-provider': ('invented-model', 'high', 'elsewhere')}
    model, effort, provider = table[variant]
    print(json.dumps({'backend': opt('--backend'), 'effort': effort, 'model': model,
                      'profile': profile + ':' + (variant or 'default'), 'provider': provider,
                      'route_version': 'fixture', 'stability': 'stable'}))
elif args[0] == 'validate':
    if opt('--model') == 'banned-model':
        sys.stderr.write('agent-routing: banned-model is banned\n')
        sys.exit(2)
    print(json.dumps({'backend': opt('--backend'), 'backend_model': opt('--model'),
                      'base_profile': opt('--profile'), 'canonical_model': opt('--model'),
                      'effort': opt('--effort'), 'provider': opt('--provider'),
                      'reason': opt('--reason'), 'route_version': 'fixture',
                      'stability': 'stable', 'selection_kind': 'operator-directed'}))
else:
    sys.exit(64)
"#;

/// A stream-json Claude that answers control requests: `apply_flag_settings`
/// changes the settings in force, after `apply-delay` seconds when that file
/// holds a number, and steps a requested model down to `invented-lesser`
/// while `step-down` exists; `get_settings` reports the settings in force,
/// which `claude-state.json` also holds. Every request is refused while
/// `refuse-control` exists. It logs its launches and input, and ends when
/// `gate` exists.
const CLAUDE: &str = r#"#!/usr/bin/env python3
import json, os, sys, threading, time
d = os.environ['FAKE_DIR']
args = sys.argv[1:]
def log(name, value):
    with open(os.path.join(d, name), 'a') as f:
        f.write(json.dumps(value) + '\n')
log('launches.jsonl', {'backend': 'claude', 'argv': args, 'pid': os.getpid()})
sid = args[args.index('--resume') + 1] if '--resume' in args else '00000000-0000-4000-8000-0000000000c1'
state = {'model': args[args.index('--model') + 1], 'effort': args[args.index('--effort') + 1]}
def save():
    with open(os.path.join(d, 'claude-state.json'), 'w') as f:
        json.dump(state, f)
save()
log('input.jsonl', json.loads(sys.stdin.readline()))
print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': sid}), flush=True)
def answer(record):
    request = record['request']
    if os.path.exists(os.path.join(d, 'refuse-control')):
        return {'subtype': 'error', 'request_id': record['request_id'], 'error': 'the fixture refuses'}
    if request['subtype'] == 'apply_flag_settings':
        delay = os.path.join(d, 'apply-delay')
        if os.path.exists(delay):
            time.sleep(float(open(delay).read() or 0))
        settings = request['settings']
        if 'model' in settings:
            state['model'] = 'invented-lesser' if os.path.exists(os.path.join(d, 'step-down')) else settings['model']
        if 'effortLevel' in settings:
            state['effort'] = settings['effortLevel']
        save()
        return {'subtype': 'success', 'request_id': record['request_id'], 'response': {}}
    if request['subtype'] == 'get_settings':
        return {'subtype': 'success', 'request_id': record['request_id'],
                'response': {'applied': dict(state)}}
    return {'subtype': 'success', 'request_id': record['request_id'], 'response': {}}
def serve():
    for line in sys.stdin:
        record = json.loads(line)
        log('input.jsonl', record)
        if record.get('type') == 'control_request':
            print(json.dumps({'type': 'control_response', 'response': answer(record)}), flush=True)
threading.Thread(target=serve, daemon=True).start()
while not os.path.exists(os.path.join(d, 'gate')):
    time.sleep(0.02)
print(json.dumps({'type': 'result', 'session_id': sid, 'result': 'done'}), flush=True)
"#;

/// A Codex `exec`: it logs its launch and prompt, names its session, and
/// ends when `gate` exists, or `gate-resume` for a resume, which exits with
/// the status `resume-status` holds when it exists. While `slow-term` exists
/// it ends two seconds after SIGTERM rather than at once. As `codex queue` it
/// logs the call to `queue.jsonl` and accepts it; while `hold-watch-arm`
/// exists, its `--help` probe, which arming a completion watch makes, marks
/// `watch-arm-waiting` and waits. As `codex app-server`, which a queued
/// follow-up resumes the session with, it ends when `gate-resume` exists.
const CODEX: &str = r#"#!/usr/bin/env python3
import json, os, signal, sys, time
d = os.environ['FAKE_DIR']
args = sys.argv[1:]
if args and args[0] == 'queue':
    hold = os.path.join(d, 'hold-watch-arm')
    if '--help' in args and os.path.exists(hold):
        open(os.path.join(d, 'watch-arm-waiting'), 'w').close()
        while os.path.exists(hold):
            time.sleep(0.02)
    with open(os.path.join(d, 'queue.jsonl'), 'a') as f:
        f.write(json.dumps(args) + '\n')
    if '--help' in args:
        print('Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>')
    else:
        print('queued message id=fixture')
    sys.exit(0)
if args and args[0] == 'app-server':
    while not os.path.exists(os.path.join(d, 'gate-resume')):
        time.sleep(0.02)
    sys.exit(0)
resumed = 'resume' in args
prompt = sys.stdin.read()
with open(os.path.join(d, 'launches.jsonl'), 'a') as f:
    f.write(json.dumps({'backend': 'codex', 'argv': args, 'pid': os.getpid(), 'prompt': prompt}) + '\n')
sid = args[args.index('resume') + 1] if resumed else '00000000-0000-4000-8000-0000000000c2'
print('session id: ' + sid, flush=True)
print('resumed run' if resumed else 'first run', flush=True)
terminated = []
if os.path.exists(os.path.join(d, 'slow-term')):
    signal.signal(signal.SIGTERM, lambda *_: terminated.append(time.time()))
gate = os.path.join(d, 'gate-resume' if resumed else 'gate')
while not os.path.exists(gate):
    if terminated and time.time() - terminated[0] > 2:
        sys.exit(143)
    time.sleep(0.02)
if '-o' in args:
    with open(args[args.index('-o') + 1], 'w') as f:
        f.write('report')
status = os.path.join(d, 'resume-status')
if resumed and os.path.exists(status):
    sys.exit(int(open(status).read()))
"#;

/// A Pi in RPC mode that, as Pi does, serves each command line as it reads
/// it: `set_model` answers after 0.4 seconds and resets the thinking level to
/// the model's default, `medium`; `set_thinking_level` and `get_state` answer
/// at once. `pi-state.json` holds the state in force. It ends when `gate`
/// exists.
const PI: &str = r#"#!/usr/bin/env python3
import json, os, sys, threading, time
d = os.environ['FAKE_DIR']
args = sys.argv[1:]
def arg(name):
    return args[args.index(name) + 1] if name in args else None
def log(name, value):
    with open(os.path.join(d, name), 'a') as f:
        f.write(json.dumps(value) + '\n')
log('launches.jsonl', {'backend': 'pi', 'argv': args, 'pid': os.getpid()})
state = {'model': arg('--model'), 'provider': arg('--provider'), 'thinking': arg('--thinking')}
out = threading.Lock()
def respond(value):
    with out:
        print(json.dumps(value), flush=True)
def save():
    with open(os.path.join(d, 'pi-state.json'), 'w') as f:
        json.dump(state, f)
save()
first = json.loads(sys.stdin.readline())
log('input.jsonl', first)
respond({'type': 'response', 'id': first.get('id'), 'command': 'prompt', 'success': True,
         'data': {'disposition': 'started'}})
def set_model(record):
    time.sleep(0.4)
    state.update(model=record['modelId'], provider=record['provider'], thinking='medium')
    save()
    respond({'type': 'response', 'id': record['id'], 'command': 'set_model', 'success': True,
             'data': {'id': record['modelId'], 'provider': record['provider']}})
def serve():
    for line in sys.stdin:
        record = json.loads(line)
        log('input.jsonl', record)
        kind = record.get('type')
        if kind == 'set_model':
            threading.Thread(target=set_model, args=(record,)).start()
        elif kind == 'set_thinking_level':
            state['thinking'] = record['level']
            save()
            respond({'type': 'response', 'id': record['id'], 'command': kind, 'success': True})
        elif kind == 'get_state':
            respond({'type': 'response', 'id': record['id'], 'command': kind, 'success': True,
                     'data': {'model': {'id': state['model'], 'provider': state['provider']},
                              'thinkingLevel': state['thinking']}})
        else:
            respond({'type': 'response', 'id': record.get('id'), 'command': kind, 'success': True})
threading.Thread(target=serve, daemon=True).start()
while not os.path.exists(os.path.join(d, 'gate')):
    time.sleep(0.02)
respond({'type': 'agent_settled'})
"#;

/// An `arc` that logs each call and names a dispatch event. While
/// `block-dispatch` exists, a dispatch marks `at-dispatch` and waits.
const ARC: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$FAKE_DIR/arc.log"
if [ "$2" = dispatch ]; then
  if [ -e "$FAKE_DIR/block-dispatch" ]; then
    : > "$FAKE_DIR/at-dispatch"
    while [ -e "$FAKE_DIR/block-dispatch" ]; do sleep 0.02; done
  fi
  printf 'event: 01DISPATCH%s\n' "$(wc -l < "$FAKE_DIR/arc.log" | tr -d ' ')"
fi
exit 0
"#;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    /// The slice of the host's user manager runs start their memory scopes
    /// under, when the fixture uses it in place of one that never answers.
    slice: Option<String>,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/reroute-tests-{}-{}",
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
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(&bin.join("claude"), CLAUDE);
        executable::write_executable(&bin.join("codex"), CODEX);
        executable::write_executable(&bin.join("pi"), PI);
        executable::write_executable(&bin.join("arc"), ARC);
        let brief = root.join("brief.md");
        fs::write(&brief, "the task").unwrap();
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            slice: None,
        }
    }

    /// A fixture whose runs start their backends in memory scopes of the
    /// host's user manager, under a slice of their own; `None` where the
    /// host has no manager that starts one.
    fn with_user_manager() -> Option<Self> {
        let started = Command::new("systemd-run")
            .args([
                "--user",
                "--scope",
                "--quiet",
                "-p",
                "MemoryMax=32M",
                "--",
                "true",
            ])
            .output()
            .is_ok_and(|output| output.status.success());
        if !started {
            return None;
        }
        let mut fixture = Self::new();
        fs::remove_file(fixture.bin.join("systemctl")).unwrap();
        fixture.slice = Some(format!(
            "agent-delegate-test-reroute{}_{}.slice",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        Some(fixture)
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("HOME", &self.root)
            .env("CODEX_HOME", self.root.join(".codex"))
            .env("CLAUDE_CONFIG_DIR", self.root.join(".claude"))
            .env("FAKE_DIR", &self.root)
            .current_dir(&self.repo);
        if let Some(slice) = &self.slice {
            command.env("AGENT_DELEGATE_SLICE", slice);
        }
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "T3CODE_THREAD_ID",
            "ARC_SESSION",
        ] {
            command.env_remove(name);
        }
        command
    }

    /// Start a run of the `implement` profile on `backend`, answering its
    /// handle.
    fn run(&self, backend: &str, flags: &[&str]) -> String {
        let output = self
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                backend,
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(flags)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        let handle = text(&output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        self.wait_for("the run's session", || {
            self.meta(&handle)["session_id"].is_string()
                || fs::read_to_string(self.run_dir(&handle).join("log"))
                    .is_ok_and(|log| log.contains("session id: "))
        });
        handle
    }

    fn invoke(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn reroute(&self, handle: &str, args: &[&str]) -> Output {
        let mut all = vec!["reroute", handle];
        all.extend_from_slice(args);
        self.invoke(&all)
    }

    fn reroute_json(&self, handle: &str, args: &[&str]) -> Value {
        let mut all = args.to_vec();
        all.push("--json");
        let output = self.reroute(handle, &all);
        assert!(output.status.success(), "{}", text(&output.stderr));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.store().paths(handle).unwrap().dir
    }

    fn meta(&self, handle: &str) -> Value {
        serde_json::from_slice(&fs::read(self.run_dir(handle).join("meta.json")).unwrap()).unwrap()
    }

    fn exit(&self, handle: &str) -> Option<Value> {
        fs::read(self.run_dir(handle).join("exit"))
            .ok()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
    }

    fn record(&self, handle: &str) -> Value {
        fs::read(self.run_dir(handle).join("route.json"))
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .unwrap_or(Value::Null)
    }

    fn events(&self, handle: &str) -> Vec<Value> {
        fs::read_to_string(self.run_dir(handle).join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn runs(&self) -> Vec<String> {
        let mut runs: Vec<String> = fs::read_dir(self.state.join("agent-delegate/runs"))
            .unwrap()
            .flatten()
            .filter(|entry| entry.path().join("meta.json").is_file())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        runs.sort();
        runs
    }

    fn lines(&self, name: &str) -> Vec<Value> {
        fs::read_to_string(self.root.join(name))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn arc_calls(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("arc.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn open(&self, gate: &str) {
        fs::write(self.root.join(gate), "").unwrap();
    }

    fn status(&self, handle: &str) -> Value {
        let output = self.invoke(&["status", handle, "--json"]);
        assert!(output.status.success(), "{}", text(&output.stderr));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Start `args` in the background, capturing its output.
    fn spawn(&self, args: &[&str]) -> Child {
        self.command()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// The JSON object the fixture file `name` holds.
    fn json(&self, name: &str) -> Value {
        serde_json::from_slice(&fs::read(self.root.join(name)).unwrap()).unwrap()
    }

    /// Start `wait HANDLE --json` in the background.
    fn spawn_wait(&self, handle: &str) -> Child {
        self.command()
            .args([
                "wait",
                handle,
                "--json",
                "--allow-watched-wait",
                "--reason",
                "test",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// The process carrying out a reservation of run `handle`.
    fn handoff_pid(&self, handle: &str) -> Option<i32> {
        let dir = self.run_dir(handle);
        fs::read_dir("/proc").ok()?.flatten().find_map(|entry| {
            let pid: i32 = entry.file_name().to_str()?.parse().ok()?;
            let cmdline = fs::read(entry.path().join("cmdline")).ok()?;
            let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
            (args.contains(&b"__reroute".as_slice())
                && args.contains(&dir.as_os_str().as_encoded_bytes()))
            .then_some(pid)
        })
    }

    fn wait_for(&self, what: &str, mut ready: impl FnMut() -> bool) {
        let limit = Duration::from_secs(20).mul_f64(run_wait::load_scale());
        let started = Instant::now();
        while !ready() {
            assert!(started.elapsed() < limit, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for hold in [
            "block-dispatch",
            "hold-watch-arm",
            "hold-handoff",
            "hold-supervisor",
        ] {
            let _ = fs::remove_file(self.root.join(hold));
        }
        for gate in ["gate", "gate-resume"] {
            let _ = fs::write(self.root.join(gate), "");
        }
        if let Some(slice) = &self.slice {
            for verb in ["stop", "revert"] {
                let _ = Command::new("systemctl")
                    .args(["--user", verb, slice])
                    .output();
            }
        }
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn is_alive(pid: u64) -> bool {
    process_state::is_alive(u32::try_from(pid).expect("a process id fits in u32"))
}

/// Captured output must drain while a child runs, even beyond its pipe capacity.
/// Rejects waiting for exit before reading a full stdout or stderr pipe.
#[test]
fn finish_drains_captured_pipes_before_waiting_for_exit() {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    let mut child = Command::new("python3")
        .args(["-c", "import sys; sys.stdin.buffer.read(1); sys.stdout.buffer.write(b'x'*65536); sys.stdout.flush(); sys.stderr.buffer.write(b'y'*65536); sys.stderr.flush()"])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    for fd in [
        child.stdout.as_ref().unwrap().as_raw_fd(),
        child.stderr.as_ref().unwrap().as_raw_fd(),
    ] {
        // Both descriptors belong to this test, and its child has not written yet.
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, 4096) }, 4096);
    }
    child.stdin.take().unwrap().write_all(b"x").unwrap();
    let output = finish(child, Duration::from_secs(2)).expect("captured output blocked child exit");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, vec![b'x'; 65536]);
    assert_eq!(output.stderr, vec![b'y'; 65536]);
}

fn drain_output<R: std::io::Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            pipe.read_to_end(&mut bytes).unwrap();
        }
        bytes
    })
}

/// Drain captured output while waiting up to `limit` for `child` to exit.
fn finish(mut child: Child, limit: Duration) -> Option<Output> {
    let stdout = drain_output(child.stdout.take());
    let stderr = drain_output(child.stderr.take());
    let started = Instant::now();
    while started.elapsed() < limit {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(Output {
                status,
                stdout: stdout.join().unwrap(),
                stderr: stderr.join().unwrap(),
            });
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

fn still_running(child: &mut Child) -> bool {
    child.try_wait().unwrap().is_none()
}

/// Kill process `pid` at once.
fn kill(pid: i32) {
    // SAFETY: kill(2) with a pid the test found running.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
}

/// Wait up to `limit` for each of `children` to exit, answering their
/// outputs; one still running then is killed and the test fails.
fn finish_all(children: Vec<Child>, limit: Duration, what: &str) -> Vec<Output> {
    let started = Instant::now();
    let mut outputs = Vec::new();
    for mut child in children {
        let left = limit.saturating_sub(started.elapsed());
        let pid = child.id();
        match finish_ref(&mut child, left) {
            Some(()) => outputs.push(child.wait_with_output().unwrap()),
            None => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{what} {pid} never returned");
            }
        }
    }
    outputs
}

fn finish_ref(child: &mut Child, limit: Duration) -> Option<()> {
    let started = Instant::now();
    while started.elapsed() < limit {
        if child.try_wait().unwrap().is_some() {
            return Some(());
        }
        thread::sleep(Duration::from_millis(20));
    }
    None
}

/// Claim: a route routing refuses (a prohibited tier), another backend and
/// another provider are each refused, and the run keeps its process, route
/// and record. Rejects a reroute that touches the run before its route is
/// known to be allowed, and one that lets a session continue under another
/// backend or provider.
#[test]
fn a_refused_route_leaves_the_run_untouched() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &[]);
    let pid = fixture.meta(&handle)["child_pid"].as_u64().unwrap();
    for (args, refusal) in [
        (vec!["--variant", "prohibited"], "prohibited tier"),
        (
            vec!["--backend", "codex", "--variant", "high"],
            "keeps the backend",
        ),
        (vec!["--variant", "other-provider"], "keeps the provider"),
        (
            vec![
                "--model",
                "banned-model",
                "--effort",
                "high",
                "--provider",
                "fixture",
                "--reason",
                "test",
            ],
            "banned",
        ),
    ] {
        let output = fixture.reroute(&handle, &args);
        assert!(!output.status.success(), "{args:?} was accepted");
        assert!(
            text(&output.stderr).contains(refusal),
            "{args:?}: {}",
            text(&output.stderr)
        );
    }
    let meta = fixture.meta(&handle);
    assert_eq!(meta["route"]["effort"], "low");
    assert_eq!(meta["child_pid"].as_u64(), Some(pid));
    assert!(is_alive(pid));
    assert!(fixture.exit(&handle).is_none());
    assert!(fixture.record(&handle).is_null());
    assert_eq!(fixture.runs(), vec![handle.clone()]);
    assert!(
        !fixture
            .lines("input.jsonl")
            .iter()
            .any(|input| input["type"] == "control_request"),
        "a refused route reached the backend"
    );
}

/// Claim: a Claude stream-json run takes a new effort on its live session:
/// the backend gets one `apply_flag_settings` request and then a
/// `get_settings` that reads the route back, the run keeps its handle and
/// process, and the run records the route in force, the change and a
/// `route-changed` event. Rejects a live-capable run being restarted, and a
/// change applied without being recorded.
#[test]
fn a_live_claude_run_switches_on_its_session_and_keeps_its_process() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &[]);
    let pid = fixture.meta(&handle)["child_pid"].as_u64().unwrap();
    let answer = fixture.reroute_json(&handle, &["--variant", "high"]);
    assert_eq!(answer["applied"], "live", "{answer}");
    assert_eq!(answer["run"], handle);
    assert_eq!(answer["to"]["effort"], "high");
    let controls: Vec<Value> = fixture
        .lines("input.jsonl")
        .into_iter()
        .filter(|input| input["type"] == "control_request")
        .collect();
    assert_eq!(controls.len(), 2, "{controls:?}");
    assert_eq!(controls[0]["request"]["subtype"], "apply_flag_settings");
    assert_eq!(controls[1]["request"]["subtype"], "get_settings");
    assert_eq!(
        controls[0]["request"]["settings"],
        serde_json::json!({"effortLevel": "high"})
    );
    let meta = fixture.meta(&handle);
    assert_eq!(meta["child_pid"].as_u64(), Some(pid));
    assert!(is_alive(pid));
    assert!(fixture.exit(&handle).is_none());
    assert_eq!(meta["route"]["effort"], "high");
    assert_eq!(fixture.runs(), vec![handle.clone()]);
    let record = fixture.record(&handle);
    assert_eq!(record["changes"].as_array().unwrap().len(), 1, "{record}");
    assert_eq!(record["changes"][0]["applied"], "live");
    assert_eq!(record["changes"][0]["from"]["effort"], "low");
    assert!(fixture
        .events(&handle)
        .iter()
        .any(|event| event["kind"] == "route-changed"));
    let status = fixture.status(&handle);
    assert_eq!(status["route"]["in_force"]["effort"], "high", "{status}");
    assert_eq!(status["route"]["changes"].as_array().unwrap().len(), 1);
}

/// Claim: a live change the backend refuses is not recorded as live: the
/// run's recorded route stays as it was, and the reroute falls back to
/// interrupting the run and resuming its session under the whole requested
/// route, saying so and why. Rejects recording a route the backend never
/// took, and a failed reroute that leaves the change undone.
#[test]
fn a_live_change_the_backend_refuses_is_resumed_under_the_route() {
    let fixture = Fixture::new();
    let old = fixture.run("claude", &["--no-watch"]);
    fixture.open("refuse-control");
    let answer = fixture.reroute_json(&old, &["--variant", "high"]);
    assert_eq!(answer["applied"], "resumed", "{answer}");
    assert!(
        answer["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("the fixture refuses")),
        "{answer}"
    );
    assert_eq!(fixture.meta(&old)["route"]["effort"], "low");
    let new = answer["run"].as_str().unwrap();
    let launch = &fixture.lines("launches.jsonl")[1];
    let argv: Vec<&str> = launch["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    assert!(
        argv.windows(2).any(|pair| pair == ["--effort", "high"]),
        "{argv:?}"
    );
    assert!(
        argv.windows(2).any(|pair| pair[0] == "--resume"),
        "{argv:?}"
    );
    let record = fixture.record(new);
    let changes = record["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 1, "{record}");
    assert_eq!(changes[0]["applied"], "resumed");
}

/// Claim: a live change the backend acknowledges but answers with another
/// model in force, as Claude does when it steps a model down, is not
/// reported live; the run records the route the backend reported, as a
/// `partial` change, and is resumed under the requested model. Rejects
/// reporting a route that is not running as applied, and a record that
/// names a route the backend no longer runs.
#[test]
fn a_substituted_model_is_resumed_not_reported_live() {
    let fixture = Fixture::new();
    let old = fixture.run("claude", &["--no-watch"]);
    fixture.open("step-down");
    let answer = fixture.reroute_json(&old, &["--variant", "other-model"]);
    assert_eq!(answer["applied"], "resumed", "{answer}");
    assert!(
        answer["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("invented-lesser")),
        "{answer}"
    );
    assert_eq!(fixture.meta(&old)["route"]["model"], "invented-lesser");
    let record = fixture.record(&old);
    let changes = record["changes"].as_array().unwrap();
    assert_eq!(changes[0]["applied"], "partial", "{record}");
    assert_eq!(changes[0]["to"]["model"], "invented-lesser", "{record}");
    assert_eq!(
        changes[0]["requested"]["model"], "invented-model-b",
        "{record}"
    );
    assert_eq!(changes[1]["applied"], "resumed", "{record}");
    let launch = &fixture.lines("launches.jsonl")[1];
    assert!(
        launch["argv"]
            .as_array()
            .unwrap()
            .windows(2)
            .any(|pair| pair == ["--model", "invented-model-b"]),
        "{launch}"
    );
}

/// Claim: a reroute of a live run started while another is in flight is
/// carried out after it, built on and confirmed against the route the first
/// left, so the route the run records is the route the backend runs.
/// Rejects two concurrent patches combining into a tuple nobody asked for,
/// recorded as another.
#[test]
fn concurrent_reroutes_of_one_run_are_confirmed_one_at_a_time() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &["--no-watch"]);
    fs::write(fixture.root.join("apply-delay"), "0.5").unwrap();
    let first = fixture.spawn(&["reroute", &handle, "--variant", "other-model", "--json"]);
    fixture.wait_for("the model change in flight", || {
        fixture.lines("input.jsonl").iter().any(|input| {
            input["request"]["subtype"] == "apply_flag_settings"
                && input["request"]["settings"]["model"] == "invented-model-b"
        })
    });
    let second = fixture.spawn(&["reroute", &handle, "--variant", "medium", "--json"]);
    for child in [first, second] {
        let output = finish(child, Duration::from_secs(60)).expect("a reroute never returned");
        assert!(output.status.success(), "{}", text(&output.stderr));
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer["applied"], "live", "{answer}");
    }
    let running = fixture.json("claude-state.json");
    let recorded = fixture.meta(&handle)["route"].clone();
    assert_eq!(
        (&recorded["model"], &recorded["effort"]),
        (&running["model"], &running["effort"]),
        "recorded {recorded} while the backend runs {running}"
    );
    let record = fixture.record(&handle);
    let changes = record["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{record}");
    assert_eq!(changes[1]["from"], changes[0]["to"], "{record}");
}

/// Claim: a Pi route change is sent one command at a time, each once the
/// one before it is answered, and confirmed by the state Pi reports after
/// the last, so a model switch that completes late does not undo the
/// thinking level set after it. Rejects writing every command at once,
/// which lets Pi apply them out of order.
#[test]
fn a_pi_route_change_is_sent_one_command_at_a_time() {
    let fixture = Fixture::new();
    let handle = fixture.run("pi", &["--no-watch"]);
    let answer = fixture.reroute_json(&handle, &["--variant", "other-model"]);
    assert_eq!(answer["applied"], "live", "{answer}");
    let state = fixture.json("pi-state.json");
    assert_eq!(state["model"], "invented-model-b", "{state}");
    assert_eq!(state["thinking"], "high", "{state}");
    let kinds: Vec<String> = fixture
        .lines("input.jsonl")
        .iter()
        .filter_map(|input| input["type"].as_str().map(str::to_owned))
        .filter(|kind| kind != "prompt")
        .collect();
    assert_eq!(kinds, ["set_model", "set_thinking_level", "get_state"]);
    assert_eq!(fixture.meta(&handle)["route"]["model"], "invented-model-b");
}

/// Claim: a run with no live channel is interrupted and exactly one new run
/// resumes the same backend session under the new route, inheriting the
/// repository, memory cap, sandbox, caller and consumer, with a brief saying
/// to continue; the old handle forwards; a `wait` started before the
/// reroute returns only when the new run ends, with its outcome, here a
/// failing status; and status on either handle shows the history. Rejects a
/// reroute that starts a fresh session, a second run, a waiter released by
/// the interruption, a waiter that reports success whatever the work's
/// outcome, and a history visible on one handle only.
#[test]
fn a_run_without_a_live_channel_is_resumed_once_and_its_handle_forwards() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--memory-max",
            "2G",
            "--caller-harness",
            "claude",
            "--caller-session",
            "caller-1",
            "--consumer",
            "acp:session-1",
            "--no-watch",
        ],
    );
    let old_meta = fixture.meta(&old);
    let mut waiter = fixture.spawn_wait(&old);
    thread::sleep(Duration::from_millis(300));
    let answer = fixture.reroute_json(&old, &["--variant", "high", "--message", "and add a test"]);
    assert_eq!(answer["applied"], "resumed", "{answer}");
    let new = answer["run"].as_str().unwrap().to_owned();
    assert_ne!(new, old);

    let runs = fixture.runs();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let launches = fixture.lines("launches.jsonl");
    assert_eq!(launches.len(), 2, "{launches:?}");
    let resume = &launches[1];
    let argv: Vec<&str> = resume["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    let recorded = fixture.meta(&old);
    let session = recorded["session_id"].as_str().unwrap();
    assert!(
        argv.windows(2).any(|pair| pair == ["resume", session]),
        "{argv:?}"
    );
    assert!(
        argv.contains(&"model_reasoning_effort=\"high\""),
        "{argv:?}"
    );
    let first: Vec<&str> = launches[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    let sandbox = |argv: &[&str]| {
        argv.windows(2)
            .find(|pair| pair[0] == "-s")
            .map(|pair| pair[1].to_owned())
    };
    assert_eq!(sandbox(&argv), sandbox(&first));
    let prompt = resume["prompt"].as_str().unwrap();
    assert!(prompt.contains("do not start it over"), "{prompt}");
    assert!(prompt.contains("and add a test"), "{prompt}");
    assert!(
        prompt.starts_with("tapes-parent: claude:caller-1"),
        "{prompt}"
    );

    let new_meta = fixture.meta(&new);
    assert_eq!(new_meta["repo"], old_meta["repo"]);
    assert_eq!(
        new_meta["memory"]["requested_bytes"],
        old_meta["memory"]["requested_bytes"]
    );
    assert_eq!(new_meta["caller"], old_meta["caller"]);
    assert_eq!(new_meta["consumer"], old_meta["consumer"]);
    assert_eq!(new_meta["route"]["effort"], "high");
    assert_eq!(fixture.exit(&old).unwrap()["kind"], "cancelled");
    assert_eq!(fixture.record(&old)["forwarded_to"], new);
    assert_eq!(fixture.record(&new)["forwarded_from"], old);

    thread::sleep(Duration::from_millis(500));
    assert!(
        still_running(&mut waiter),
        "the wait returned when the turn was interrupted"
    );
    for handle in [&old, &new] {
        let status = fixture.status(handle);
        assert_eq!(status["state"]["handle"], new.as_str(), "{status}");
        assert_eq!(status["route"]["in_force"]["effort"], "high");
        let changes = status["route"]["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["applied"], "resumed");
        assert_eq!(changes[0]["continued_by"], new.as_str());
    }

    fs::write(fixture.root.join("resume-status"), "3").unwrap();
    fixture.open("gate-resume");
    let output = finish(waiter, Duration::from_secs(20)).expect("the wait never returned");
    assert_eq!(output.status.code(), Some(3), "{}", text(&output.stderr));
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["handle"], new.as_str(), "{result}");
    assert!(text(&output.stderr).contains("was rerouted"));
}

/// Claim: a second reroute through the first handle reroutes the run doing
/// the work, and the first handle then forwards through both, for wait,
/// status and cancel: a cancel through the first handle cancels the third
/// run. Rejects forwarding that stops after one hop, and a cancel that
/// reaches only the interrupted run.
#[test]
fn a_reroute_of_a_reroute_forwards_through_both_and_cancel_reaches_the_work() {
    let fixture = Fixture::new();
    let first = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let second = fixture.reroute_json(&first, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    fixture.wait_for("the second run's session", || {
        fs::read_to_string(fixture.run_dir(&second).join("log"))
            .is_ok_and(|log| log.contains("session id: "))
    });
    let answer = fixture.reroute_json(&first, &["--variant", "medium"]);
    assert_eq!(answer["handle"], second.as_str(), "{answer}");
    let third = answer["run"].as_str().unwrap().to_owned();
    assert_eq!(fixture.runs().len(), 3);
    assert_eq!(fixture.exit(&second).unwrap()["kind"], "cancelled");

    let status = fixture.status(&first);
    assert_eq!(status["state"]["handle"], third.as_str());
    let changes = status["route"]["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{status}");
    assert_eq!(changes[0]["to"]["effort"], "high");
    assert_eq!(changes[1]["to"]["effort"], "medium");

    fixture.wait_for("the third run's process", || {
        fixture.meta(&third)["child_pid"].is_u64()
    });
    let output = fixture.invoke(&["cancel", &first, "--json"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let cancelled: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(cancelled["handle"], third.as_str(), "{cancelled}");
    fixture.wait_for("the third run's end", || fixture.exit(&third).is_some());
    assert_eq!(fixture.exit(&third).unwrap()["kind"], "cancelled");
}

/// Claim: an Arc-bound run's records follow its route: a resumed reroute
/// ends the old dispatch, and the new run's dispatch names the new route
/// and the `--on-behalf-of` coordinate rewritten to it, which the
/// continuation brief tells the executor to carry; a live reroute ends the
/// run's dispatch and dispatches and binds a new one under the new
/// coordinate. Rejects later commits being attributed to the old effort.
#[test]
fn an_arc_bound_run_records_the_new_coordinate_for_the_continuation() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
            "--on-behalf-of",
            "codex:invented-model#low",
        ],
    );
    let answer = fixture.reroute_json(&old, &["--variant", "high"]);
    assert_eq!(answer["applied"], "resumed");
    assert_eq!(answer["on_behalf_of"], "codex:invented-model#high");
    let new = answer["run"].as_str().unwrap();
    let calls = fixture.arc_calls();
    let old_dispatch = fixture.meta(&old)["arc"]["dispatch_event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let end = calls
        .iter()
        .position(|call| call.starts_with(&format!("run end {old_dispatch} ")))
        .unwrap_or_else(|| panic!("no end of {old_dispatch}: {calls:?}"));
    let dispatch = calls
        .iter()
        .position(|call| {
            call.starts_with("run dispatch --route invented-model#high via codex")
                && call.contains("--on-behalf-of codex:invented-model#high")
                && call.contains("--change change-1")
        })
        .unwrap_or_else(|| panic!("no dispatch of the new coordinate: {calls:?}"));
    assert!(end < dispatch, "{calls:?}");
    assert_eq!(
        fixture.meta(new)["arc"]["on_behalf_of"],
        "codex:invented-model#high"
    );
    let prompt = fixture.lines("launches.jsonl")[1]["prompt"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        prompt.contains("`Implemented-by: codex:invented-model#high`"),
        "{prompt}"
    );

    let live = fixture.run(
        "claude",
        &[
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
            "--on-behalf-of",
            "claude:invented-model#low",
        ],
    );
    fixture.wait_for("the live run's binding", || {
        fixture.meta(&live)["arc"]["bound_session"].is_string()
    });
    let before = fixture.meta(&live)["arc"]["dispatch_event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let answer = fixture.reroute_json(&live, &["--variant", "high"]);
    assert_eq!(answer["applied"], "live");
    let arc = fixture.meta(&live)["arc"].clone();
    assert_eq!(arc["on_behalf_of"], "claude:invented-model#high", "{arc}");
    let after = arc["dispatch_event_id"].as_str().unwrap();
    assert_ne!(after, before);
    let calls = fixture.arc_calls();
    assert!(calls
        .iter()
        .any(|call| call.starts_with(&format!("run end {before} --outcome stopped"))));
    assert!(calls
        .iter()
        .any(|call| call.starts_with(&format!("run bind {after} "))));
    let notice = fixture
        .lines("input.jsonl")
        .into_iter()
        .rfind(|input| input["type"] == "user")
        .unwrap();
    assert!(
        notice
            .to_string()
            .contains("Implemented-by: claude:invented-model#high"),
        "{notice}"
    );
}

/// Claim: an ended run, a run with a queued follow-up and a request for the
/// route the run already has are refused, each saying what to do instead.
/// Rejects rerouting work that is over or that another launch will resume.
#[test]
fn ended_runs_and_queued_follow_ups_are_refused_with_what_to_do() {
    let fixture = Fixture::new();
    let handle = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let output = fixture.reroute(&handle, &[]);
    assert!(
        text(&output.stderr).contains("already runs"),
        "{}",
        text(&output.stderr)
    );
    let follow_up = fixture.root.join("follow-up.md");
    fs::write(&follow_up, "then this").unwrap();
    let queued = fixture.invoke(&[
        "follow-up",
        &handle,
        "--brief",
        follow_up.to_str().unwrap(),
        "--json",
    ]);
    assert!(queued.status.success(), "{}", text(&queued.stderr));
    let output = fixture.reroute(&handle, &["--variant", "high"]);
    assert!(!output.status.success());
    assert!(
        text(&output.stderr).contains("has a follow-up queued"),
        "{}",
        text(&output.stderr)
    );
    assert!(fixture.exit(&handle).is_none());

    let other = Fixture::new();
    let ended = other.run("codex", &["--no-steerable", "--no-watch"]);
    other.open("gate");
    other.wait_for("the run's end", || other.exit(&ended).is_some());
    let output = other.reroute(&ended, &["--variant", "high"]);
    assert!(!output.status.success());
    assert!(
        text(&output.stderr).contains("has ended; resume its session"),
        "{}",
        text(&output.stderr)
    );
    let resumed = other.invoke(&[
        "resume",
        &ended,
        "--variant",
        "high",
        "--brief",
        other.brief.to_str().unwrap(),
        "--no-steerable",
        "--no-watch",
    ]);
    assert!(resumed.status.success(), "{}", text(&resumed.stderr));
    other.wait_for("the resume's launch", || {
        other.lines("launches.jsonl").len() == 2
    });
    let launches = other.lines("launches.jsonl");
    assert!(launches[1]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .any(|arg| arg == "model_reasoning_effort=\"high\""));
}

/// Wait until run `handle` has been signalled by a reroute's interrupt.
fn await_interrupt(fixture: &Fixture, handle: &str) {
    fixture.wait_for("the reroute's interrupt", || {
        fixture.meta(handle)["cancel_signal_command_id"]
            .as_str()
            .is_some_and(|command| command.ends_with("-interrupt"))
    });
}

/// Claim: a cancel of the old handle that arrives while a reroute is
/// interrupting the run is a cancel of the work: the reroute launches no
/// continuation and says why, and the run ends cancelled. Rejects a reroute
/// that takes another command's cancel for its own interruption and starts
/// the work again after it was cancelled.
#[test]
fn a_cancel_during_the_interrupt_stops_the_work() {
    let fixture = Fixture::new();
    fixture.open("slow-term");
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    await_interrupt(&fixture, &old);
    let cancelled = fixture.invoke(&["cancel", &old, "--json"]);
    assert!(cancelled.status.success(), "{}", text(&cancelled.stderr));
    let cancel: Value = serde_json::from_slice(&cancelled.stdout).unwrap();
    let output = finish(reroute, Duration::from_secs(60)).expect("the reroute never returned");
    assert!(!output.status.success(), "{}", text(&output.stdout));
    assert!(
        text(&output.stderr).contains(cancel["command_id"].as_str().unwrap()),
        "{}",
        text(&output.stderr)
    );
    assert_eq!(fixture.runs(), vec![old.clone()]);
    assert_eq!(fixture.exit(&old).unwrap()["kind"], "cancelled");
    assert!(fixture.record(&old)["forwarded_to"].is_null());
}

/// Claim: a cancel that meets a reroute after its continuation started
/// cancels the continuation, whichever of the two settles first. Rejects a
/// cancel that reaches only the interrupted run while the work goes on.
#[test]
fn a_cancel_during_the_handoff_cancels_the_continuation() {
    let fixture = Fixture::new();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let reroute = {
        let mut command = fixture.command();
        command
            .args(["reroute", &old, "--variant", "high", "--json"])
            .env("AGENT_DELEGATE_REROUTE_FAULT", "launched")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.spawn().unwrap()
    };
    fixture.wait_for("the continuation", || fixture.runs().len() == 2);
    let cancelled = fixture.invoke(&["cancel", &old, "--json"]);
    assert!(cancelled.status.success(), "{}", text(&cancelled.stderr));
    let _ = finish(reroute, Duration::from_secs(60)).expect("the reroute never returned");
    let new = fixture
        .runs()
        .into_iter()
        .find(|handle| *handle != old)
        .unwrap();
    fixture.wait_for("the continuation's end", || fixture.exit(&new).is_some());
    assert_eq!(fixture.exit(&new).unwrap()["kind"], "cancelled");
    assert_eq!(fixture.runs().len(), 2);
}

/// Claim: while a reroute is carrying a run over, a follow-up cannot be
/// queued on it, and the refusal says so; the reroute then starts the one
/// continuation. Rejects a follow-up whose keeper resumes the session beside
/// the reroute's own continuation.
#[test]
fn a_follow_up_is_refused_while_a_reroute_is_reserved() {
    let fixture = Fixture::new();
    fixture.open("slow-term");
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    await_interrupt(&fixture, &old);
    let follow_up = fixture.root.join("follow-up.md");
    fs::write(&follow_up, "then this").unwrap();
    let queued = fixture.invoke(&[
        "follow-up",
        &old,
        "--brief",
        follow_up.to_str().unwrap(),
        "--json",
    ]);
    assert!(!queued.status.success(), "{}", text(&queued.stdout));
    assert!(
        text(&queued.stderr).contains("is being rerouted"),
        "{}",
        text(&queued.stderr)
    );
    let output = finish(reroute, Duration::from_secs(60)).expect("the reroute never returned");
    assert!(output.status.success(), "{}", text(&output.stderr));
    thread::sleep(Duration::from_millis(500));
    assert_eq!(fixture.runs().len(), 2);
    assert_eq!(fixture.lines("launches.jsonl").len(), 2);
}

/// Claim: the reroute command's death once the run is reserved does not
/// strand the work: the handoff carries on, starts the continuation and
/// binds it. Rejects a reroute whose interrupted run is left with nothing
/// doing its work.
#[test]
fn the_handoff_outlives_the_reroute_command() {
    let fixture = Fixture::new();
    fixture.open("slow-term");
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let mut reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    await_interrupt(&fixture, &old);
    reroute.kill().unwrap();
    reroute.wait().unwrap();
    fixture.wait_for("the forward", || {
        fixture.record(&old)["forwarded_to"].is_string()
    });
    let new = fixture.record(&old)["forwarded_to"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(fixture.meta(&new)["route"]["effort"], "high");
    assert_eq!(fixture.runs().len(), 2);
}

/// Claim: a handoff that ends at any of its steps is concluded from the
/// reservation it left, never launched again: before the interrupt the run
/// keeps its route; after the interrupt and before the launch the reroute is
/// abandoned on the run, which says that resuming its session continues the
/// work; after the launch the continuation that started is bound. Rejects a
/// second launch of one reroute, and a reservation nothing concludes.
#[test]
fn a_handoff_ended_at_any_step_is_concluded() {
    for step in ["reserved", "interrupted", "launched"] {
        let fixture = Fixture::new();
        let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
        let output = fixture
            .command()
            .args(["reroute", &old, "--variant", "high", "--json"])
            .env("AGENT_DELEGATE_REROUTE_FAULT", step)
            .output()
            .unwrap();
        let record = fixture.record(&old);
        assert!(record["reservation"].is_null(), "{step}: {record}");
        if step == "launched" {
            assert!(output.status.success(), "{step}: {}", text(&output.stderr));
            let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(answer["applied"], "resumed", "{step}: {answer}");
            let new = answer["run"].as_str().unwrap();
            assert_eq!(record["forwarded_to"], new, "{step}");
            assert_eq!(fixture.runs().len(), 2, "{step}");
            assert_eq!(fixture.lines("launches.jsonl").len(), 2, "{step}");
            continue;
        }
        assert!(!output.status.success(), "{step}: {}", text(&output.stdout));
        assert_eq!(fixture.runs(), vec![old.clone()], "{step}");
        assert_eq!(fixture.lines("launches.jsonl").len(), 1, "{step}");
        let abandoned = &record["abandoned"][0];
        if step == "reserved" {
            assert!(
                text(&output.stderr).contains("before it interrupted the run"),
                "{step}: {}",
                text(&output.stderr)
            );
            assert!(fixture.exit(&old).is_none(), "{step}");
            assert_eq!(abandoned["interrupted"], false, "{step}: {record}");
        } else {
            assert!(
                text(&output.stderr).contains(&format!("agent-delegate resume {old}")),
                "{step}: {}",
                text(&output.stderr)
            );
            assert_eq!(fixture.exit(&old).unwrap()["kind"], "cancelled", "{step}");
            assert_eq!(abandoned["interrupted"], true, "{step}: {record}");
        }
    }
}

/// Claim: a handoff that ends once the continuation's metadata is published
/// and before its launch records a supervisor and child, with the reroute
/// command gone too, is concluded by the readers that come next: the
/// continuation that never started ends launch-failed, the reroute is
/// abandoned on the old run, and two waiters on the old handle both return
/// in bounded time, saying the reroute was abandoned. Rejects forwarding to
/// a run that never ran, which leaves every waiter waiting forever.
#[test]
fn a_continuation_that_never_finished_launching_is_failed_not_forwarded_to() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
        ],
    );
    fixture.open("block-dispatch");
    let mut reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    fixture.wait_for("the continuation's dispatch", || {
        fixture.root.join("at-dispatch").exists()
    });
    let handoff = fixture.handoff_pid(&old).expect("no handoff process");
    kill(handoff);
    reroute.kill().unwrap();
    reroute.wait().unwrap();
    fixture.wait_for("the handoff's end", || !is_alive(handoff as u64));
    let [new] = <[String; 1]>::try_from(
        fixture
            .runs()
            .into_iter()
            .filter(|handle| *handle != old)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert!(fixture.meta(&new)["supervisor_pid"].is_null());
    let waiters = vec![fixture.spawn_wait(&old), fixture.spawn_wait(&old)];
    for output in finish_all(waiters, Duration::from_secs(30), "a waiter") {
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer["handle"], old.as_str(), "{answer}");
        assert!(
            text(&output.stderr).contains("which was abandoned"),
            "{}",
            text(&output.stderr)
        );
    }
    assert_eq!(fixture.exit(&new).unwrap()["kind"], "launch-failed");
    let record = fixture.record(&old);
    assert!(record["forwarded_to"].is_null(), "{record}");
    assert!(record["reservation"].is_null(), "{record}");
    assert_eq!(record["abandoned"][0]["interrupted"], true, "{record}");
    assert_eq!(fixture.lines("launches.jsonl").len(), 1);
}

/// Claim: on a run whose reroute was abandoned after its interrupt ended
/// it, every terminal view keeps the run's own outcome and adds the
/// abandonment from the run's record, with its reason and the exact command
/// that continues the session, and that command does: `wait --json`,
/// `follow --json`'s summary, `exchange` (snapshot and `--follow`, the run
/// subscription's terminal item) and `status --json`; the resumed run is
/// dispatched to Arc for the run's change under the coordinate the reroute
/// rewrote. Rejects views that show the reroute's own interrupt as a plain
/// cancellation with no way on, and a resume recorded under the old
/// coordinate.
#[test]
fn terminal_views_of_an_abandoned_reroute_say_how_to_continue() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
            "--on-behalf-of",
            "codex:invented-model#low",
        ],
    );
    fixture.open("block-dispatch");
    let mut reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    fixture.wait_for("the continuation's dispatch", || {
        fixture.root.join("at-dispatch").exists()
    });
    let handoff = fixture.handoff_pid(&old).expect("no handoff process");
    kill(handoff);
    reroute.kill().unwrap();
    reroute.wait().unwrap();
    fixture.wait_for("the handoff's end", || !is_alive(handoff as u64));
    let resume = format!(
        "agent-delegate resume {old} --variant high --arc --change change-1 --on-behalf-of codex:invented-model#high --brief "
    );
    let carries = |notice: &Value, view: &str| {
        assert!(
            notice["resume"]
                .as_str()
                .is_some_and(|command| command.starts_with(&resume)),
            "{view}: {notice}"
        );
        let message = notice["message"].as_str().unwrap_or_default();
        assert!(message.contains("which was abandoned"), "{view}: {notice}");
        assert!(message.contains(&resume), "{view}: {notice}");
    };

    let waited = finish_all(
        vec![fixture.spawn_wait(&old)],
        Duration::from_secs(30),
        "wait",
    )
    .remove(0);
    let answer: Value = serde_json::from_slice(&waited.stdout).unwrap();
    carries(&answer["abandoned_reroute"], "wait");
    assert!(
        text(&waited.stderr).contains(&resume),
        "{}",
        text(&waited.stderr)
    );

    let followed = fixture.invoke(&["follow", &old, "--json"]);
    let summary: Value = text(&followed.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|row| row["kind"] == "summary")
        .unwrap_or_else(|| panic!("no summary: {}", text(&followed.stdout)));
    assert_eq!(summary["terminal"], "cancelled", "{summary}");
    carries(&summary["abandoned_reroute"], "follow");

    for args in [
        vec!["exchange", &old, "--json"],
        vec!["exchange", &old, "--follow", "--json"],
    ] {
        let shown = fixture.invoke(&args);
        let row: Value = text(&shown.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|row| row["kind"] == "abandoned-reroute")
            .unwrap_or_else(|| panic!("{args:?}: {}", text(&shown.stdout)));
        carries(&row, &format!("{args:?}"));
    }

    let status = fixture.status(&old);
    carries(&status["route"]["abandoned_reroute"], "status");
    let shown = fixture.invoke(&["status", &old]);
    assert!(
        text(&shown.stdout).contains(&resume),
        "{}",
        text(&shown.stdout)
    );

    // The command as printed, run by a shell that finds agent-delegate on
    // PATH.
    let command = answer["abandoned_reroute"]["resume"].as_str().unwrap();
    let binary = Path::new(env!("CARGO_BIN_EXE_agent-delegate"));
    let mut path = OsString::from(binary.parent().unwrap());
    path.push(":");
    path.push(&fixture.bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    fs::remove_file(fixture.root.join("block-dispatch")).unwrap();
    let before = fixture.runs();
    let resumed = Command::new("sh")
        .arg("-c")
        .arg(format!("{command} --no-steerable --no-watch"))
        .envs(
            fixture
                .command()
                .get_envs()
                .filter_map(|(key, value)| Some((key.to_owned(), value?.to_owned()))),
        )
        .env("PATH", path)
        .current_dir(&fixture.repo)
        .output()
        .unwrap();
    assert!(resumed.status.success(), "{}", text(&resumed.stderr));
    fixture.wait_for("the resumed launch", || {
        fixture.lines("launches.jsonl").len() == 2
    });
    let launch = &fixture.lines("launches.jsonl")[1];
    let argv: Vec<&str> = launch["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    assert!(argv.contains(&"resume"), "{argv:?}");
    assert!(
        argv.contains(&"model_reasoning_effort=\"high\""),
        "{argv:?}"
    );
    assert!(
        launch["prompt"]
            .as_str()
            .unwrap()
            .contains("do not start it over"),
        "{launch}"
    );
    let handle = fixture
        .runs()
        .into_iter()
        .find(|handle| !before.contains(handle))
        .expect("no resumed run");
    let arc = &fixture.meta(&handle)["arc"];
    assert_eq!(arc["change"], "change-1", "{arc}");
    assert_eq!(arc["on_behalf_of"], "codex:invented-model#high", "{arc}");
    let line: usize = arc["dispatch_event_id"]
        .as_str()
        .and_then(|event| event.strip_prefix("01DISPATCH"))
        .and_then(|line| line.parse().ok())
        .unwrap_or_else(|| panic!("no Arc dispatch: {arc}"));
    let dispatch = &fixture.arc_calls()[line - 1];
    assert!(
        dispatch.starts_with("run dispatch --route invented-model#high via codex")
            && dispatch.contains("--change change-1")
            && dispatch.contains("--on-behalf-of codex:invented-model#high"),
        "{dispatch}"
    );
}

/// Claim: a continuation's supervisor that is still starting when its
/// handoff dies, held after its first check that the run has not ended and
/// before its launch fence, starts no backend once recovery has abandoned
/// the reroute, with or without a Stop recorded on the reservation: the
/// fenced check finds the run ended. Rejects a backend that starts after
/// the run doing its work was failed and the reroute abandoned.
#[test]
fn a_launch_held_before_its_fence_starts_no_backend_once_abandoned() {
    for stop in [false, true] {
        let fixture = Fixture::new();
        let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
        let hold = fixture.root.join("hold-supervisor");
        fs::write(&hold, "").unwrap();
        let mut reroute = fixture
            .command()
            .args(["reroute", &old, "--variant", "high", "--json"])
            .env(
                "AGENT_DELEGATE_SUPERVISOR_HOLD",
                format!("before-fence:{}", hold.display()),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        fixture.wait_for("the supervisor at its fence", || {
            fixture.root.join("hold-supervisor.reached").exists()
        });
        let new = fixture
            .runs()
            .into_iter()
            .find(|handle| *handle != old)
            .unwrap();
        let supervisor = fixture.meta(&new)["supervisor_pid"].as_u64().unwrap();
        if stop {
            let mut cancel =
                fixture.spawn(&["cancel", &old, "--command-id", "operator-stop", "--json"]);
            fixture.wait_for("the Stop on the reservation", || {
                fixture.record(&old)["reservation"]["cancel"]["command_id"] == "operator-stop"
            });
            cancel.kill().unwrap();
            cancel.wait().unwrap();
        }
        let handoff = fixture.handoff_pid(&old).expect("no handoff process");
        kill(handoff);
        reroute.kill().unwrap();
        reroute.wait().unwrap();
        fixture.wait_for("the handoff's end", || !is_alive(handoff as u64));
        finish_all(
            vec![fixture.spawn_wait(&old)],
            Duration::from_secs(30),
            "wait",
        );
        assert_eq!(
            fixture.exit(&new).unwrap()["kind"],
            "launch-failed",
            "stop {stop}"
        );
        assert!(
            fixture.record(&old)["abandoned"][0].is_object(),
            "stop {stop}"
        );
        fs::remove_file(&hold).unwrap();
        fixture.wait_for("the supervisor's end", || !is_alive(supervisor));
        assert_eq!(fixture.lines("launches.jsonl").len(), 1, "stop {stop}");
        assert!(fixture.meta(&new)["child_pid"].is_null(), "stop {stop}");
    }
}

/// Claim: a continuation's supervisor whose handoff dies while it holds its
/// launch fence, between its last check and recording its child, keeps
/// recovery from concluding the reservation until it records the child;
/// the reroute is then forwarded to the run it started, and a Stop recorded
/// on the reservation reaches that run. Rejects a recovery that fails the
/// run and abandons the reroute while its backend is about to start.
#[test]
fn a_launch_inside_its_fence_is_waited_for_and_bound() {
    for stop in [false, true] {
        let fixture = Fixture::new();
        let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
        let hold = fixture.root.join("hold-supervisor");
        fs::write(&hold, "").unwrap();
        let mut reroute = fixture
            .command()
            .args(["reroute", &old, "--variant", "high", "--json"])
            .env(
                "AGENT_DELEGATE_SUPERVISOR_HOLD",
                format!("fenced:{}", hold.display()),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        fixture.wait_for("the supervisor inside its fence", || {
            fixture.root.join("hold-supervisor.reached").exists()
        });
        let new = fixture
            .runs()
            .into_iter()
            .find(|handle| *handle != old)
            .unwrap();
        if stop {
            let mut cancel =
                fixture.spawn(&["cancel", &old, "--command-id", "operator-stop", "--json"]);
            fixture.wait_for("the Stop on the reservation", || {
                fixture.record(&old)["reservation"]["cancel"]["command_id"] == "operator-stop"
            });
            cancel.kill().unwrap();
            cancel.wait().unwrap();
        }
        let handoff = fixture.handoff_pid(&old).expect("no handoff process");
        kill(handoff);
        reroute.kill().unwrap();
        reroute.wait().unwrap();
        fixture.wait_for("the handoff's end", || !is_alive(handoff as u64));
        let held = fixture.invoke(&[
            "wait",
            &old,
            "--json",
            "--timeout",
            "2",
            "--allow-watched-wait",
            "--reason",
            "test",
        ]);
        let answer: Value = serde_json::from_slice(&held.stdout).unwrap();
        assert_eq!(answer["outcome"], "timeout", "stop {stop}: {answer}");
        assert!(fixture.exit(&new).is_none(), "stop {stop}");
        assert!(
            fixture.record(&old)["reservation"].is_object(),
            "stop {stop}"
        );
        fs::remove_file(&hold).unwrap();
        // A pending-events read concludes the reservation once the fence
        // is free.
        fixture.wait_for("the forward", || {
            fixture.invoke(&[
                "events",
                "--run",
                &old,
                "--pending",
                "--consumer",
                "test",
                "--json",
            ]);
            fixture.record(&old)["forwarded_to"] == new.as_str()
        });
        let backend = fixture.lines("launches.jsonl")[1]["pid"].as_u64().unwrap();
        if stop {
            fixture.wait_for("the continuation's end", || fixture.exit(&new).is_some());
            assert_eq!(fixture.exit(&new).unwrap()["kind"], "cancelled");
            fixture.wait_for("the backend's end", || !is_alive(backend));
        } else {
            assert!(
                is_alive(backend),
                "the continuation's backend is not running"
            );
        }
    }
}

/// Claim: a continuation's supervisor that dies after starting its backend
/// and before recording it leaves no backend running once recovery has
/// failed the launch and abandoned the reroute: a direct backend dies with
/// its supervisor, and a scoped one with the scope recovery stops. Rejects
/// a backend no recoverer can find that keeps working after the run doing
/// its work was failed.
#[test]
fn a_backend_started_but_unrecorded_ends_with_its_supervisor() {
    abandoned_after_an_unrecorded_backend(Fixture::new(), false);
}

/// The scoped form of
/// [`a_backend_started_but_unrecorded_ends_with_its_supervisor`].
#[test]
fn a_scoped_backend_started_but_unrecorded_ends_with_its_scope() {
    let Some(fixture) = Fixture::with_user_manager() else {
        eprintln!("skipping scoped launch test: no user manager starts a memory scope here");
        return;
    };
    abandoned_after_an_unrecorded_backend(fixture, true);
}

fn abandoned_after_an_unrecorded_backend(fixture: Fixture, scoped: bool) {
    let (old, new, started) = orphan_an_unrecorded_backend(&fixture, scoped);
    finish_all(
        vec![fixture.spawn_wait(&old)],
        Duration::from_secs(60),
        "wait",
    );
    assert_eq!(fixture.exit(&new).unwrap()["kind"], "launch-failed");
    assert!(fixture.record(&old)["abandoned"][0].is_object());
    fixture.wait_for("the backend's end", || {
        started.iter().all(|pid| !is_alive(u64::from(*pid)))
    });
}

/// Claim: recovery of a scoped launch from a reader that cannot reach the
/// user manager ends the launch failed and abandons the reroute only once
/// no process is left in the launch's scope, killing the scope through its
/// control group when the manager cannot stop it; failing that, the
/// reservation stands and says why. Rejects a recovery that ignores a
/// failed stop and reports the work stopped while its backend lives.
#[test]
fn a_scoped_launch_recovered_without_the_bus_fails_only_once_its_scope_is_empty() {
    let Some(fixture) = Fixture::with_user_manager() else {
        eprintln!("skipping scoped launch test: no user manager starts a memory scope here");
        return;
    };
    let (old, new, started) = orphan_an_unrecorded_backend(&fixture, true);
    let waited = fixture
        .command()
        .args(["wait", &old, "--json", "--timeout", "10"])
        .args(["--allow-watched-wait", "--reason", "test"])
        .env_remove("XDG_RUNTIME_DIR")
        .env_remove("DBUS_SESSION_BUS_ADDRESS")
        .output()
        .unwrap();
    let alive: Vec<_> = started
        .iter()
        .filter(|pid| is_alive(u64::from(**pid)))
        .collect();
    let record = fixture.record(&old);
    if record["reservation"]["held"].is_object() {
        eprintln!("the scope was retained: {}", record["reservation"]["held"]);
        let answer: Value = serde_json::from_slice(&waited.stdout).unwrap();
        assert_eq!(answer["outcome"], "timeout", "{answer}");
        assert!(answer["held_reroute"].is_object(), "{answer}");
        assert!(record["abandoned"].is_null(), "{record}");
    } else {
        eprintln!("the scope was emptied by the bus-less reader");
        assert!(
            alive.is_empty(),
            "scope processes {alive:?} outlived the abandonment"
        );
        assert_eq!(fixture.exit(&new).unwrap()["kind"], "launch-failed");
        assert!(record["abandoned"][0].is_object(), "{record}");
    }
}

/// Claim: a scoped launch whose scope recovery cannot empty or show empty
/// holds the reroute: the reservation stands recording the scope and what
/// failed, `wait` returns at its timeout and,
/// like `status` and the run subscription's terminal item, says the reroute
/// is held, what failed and how to empty the scope; once the scope can be
/// emptied, the next recovery concludes it. Rejects abandoning the reroute,
/// or reporting the work stopped, while a process of the scope may live.
#[test]
fn a_scoped_launch_whose_scope_cannot_be_emptied_holds_the_reroute() {
    let Some(fixture) = Fixture::with_user_manager() else {
        eprintln!("skipping scoped launch test: no user manager starts a memory scope here");
        return;
    };
    let (old, new, started) = orphan_an_unrecorded_backend(&fixture, true);
    let meta = fixture.meta(&new);
    let unit = meta["memory"]["unit"].as_str().unwrap().to_owned();
    let cgroup = meta["memory"]["cgroup"].as_str().unwrap().to_owned();
    // With the scope's cgroup.kill and cgroup.procs closed to this user,
    // nothing can empty the scope.
    let scope = Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/'));
    let restrict = |kill: u32, procs: u32| {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(scope.join("cgroup.kill"), fs::Permissions::from_mode(kill)).unwrap();
        fs::set_permissions(
            scope.join("cgroup.procs"),
            fs::Permissions::from_mode(procs),
        )
        .unwrap();
    };
    restrict(0o000, 0o000);
    let unreachable = |args: &[&str]| {
        fixture
            .command()
            .args(args)
            .env_remove("XDG_RUNTIME_DIR")
            .env_remove("DBUS_SESSION_BUS_ADDRESS")
            .output()
            .unwrap()
    };

    let waited = unreachable(&[
        "wait",
        &old,
        "--json",
        "--timeout",
        "2",
        "--allow-watched-wait",
        "--reason",
        "test",
    ]);
    let answer: Value = serde_json::from_slice(&waited.stdout).unwrap();
    assert_eq!(answer["outcome"], "timeout", "{answer}");
    let held = &answer["held_reroute"];
    assert_eq!(held["run"], new.as_str(), "{held}");
    assert_eq!(held["unit"], unit.as_str(), "{held}");
    let failure = held["failure"].as_str().unwrap();
    assert!(failure.contains("cgroup.kill"), "{failure}");
    assert!(failure.contains("cgroup.procs"), "{failure}");
    let message = held["message"].as_str().unwrap();
    assert!(message.contains("is held"), "{message}");
    assert!(
        message.contains(&format!("systemctl --user stop {unit}.scope")),
        "{message}"
    );
    let stderr = text(&waited.stderr);
    assert!(stderr.contains("is held"), "{stderr}");
    assert!(!stderr.contains("stopped the work"), "{stderr}");
    let record = fixture.record(&old);
    assert!(record["abandoned"].is_null(), "{record}");
    assert_eq!(record["reservation"]["held"]["unit"], unit.as_str());
    assert!(
        started.iter().any(|pid| is_alive(u64::from(*pid))),
        "the backend is not running in its scope"
    );

    let status = unreachable(&["status", &old, "--json"]);
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert!(
        status["route"]["held_reroute"]["message"]
            .as_str()
            .is_some_and(|text| text.contains("is held")),
        "{status}"
    );
    let shown = text(&unreachable(&["status", &old]).stdout);
    assert!(shown.contains("is held"), "{shown}");
    let followed = text(&unreachable(&["exchange", &old, "--follow", "--json"]).stdout);
    assert!(
        followed
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|row| row["kind"] == "held-reroute" && row["unit"] == unit.as_str()),
        "{followed}"
    );

    restrict(0o200, 0o644);
    finish_all(
        vec![fixture.spawn_wait(&old)],
        Duration::from_secs(60),
        "wait",
    );
    assert_eq!(fixture.exit(&new).unwrap()["kind"], "launch-failed");
    assert!(fixture.record(&old)["abandoned"][0].is_object());
    assert!(started.iter().all(|pid| !is_alive(u64::from(*pid))));
}

/// Claim: recovery acts only on the scope generation the launch started.
/// With that scope stopped and a separate process started in a new scope of
/// the same name, at the same control group path, recovery from the
/// untouched old record, with or without the user bus, leaves the separate
/// process running and, finding the launch's own scope gone, ends the launch
/// launch-failed and abandons the reroute. Rejects cleanup that kills
/// whatever scope now carries the recorded name or path.
#[test]
fn recovery_from_a_stale_record_spares_a_scope_started_again_under_its_name() {
    for bus in [true, false] {
        let Some(fixture) = Fixture::with_user_manager() else {
            eprintln!("skipping scoped launch test: no user manager starts a memory scope here");
            return;
        };
        let (old, new, started) = orphan_an_unrecorded_backend(&fixture, true);
        let meta = fixture.meta(&new);
        let unit = meta["memory"]["unit"].as_str().unwrap().to_owned();
        let cgroup = meta["memory"]["cgroup"].as_str().unwrap().to_owned();
        let recorded: Value = serde_json::from_slice(
            &fs::read(fixture.run_dir(&new).join("scope-identity")).unwrap(),
        )
        .unwrap();
        let stopped = Command::new("systemctl")
            .args(["--user", "stop", &format!("{unit}.scope")])
            .output()
            .unwrap();
        assert!(stopped.status.success(), "{}", text(&stopped.stderr));
        fixture.wait_for("the original scope's end", || {
            started.iter().all(|pid| !is_alive(u64::from(*pid)))
        });
        let mut replacement = None;
        fixture.wait_for("a new scope under the same name", || {
            let mut child = Command::new("systemd-run")
                .args(["--user", "--scope", "--quiet"])
                .arg(format!("--unit={unit}"))
                .arg("-p")
                .arg(format!("Slice={}", fixture.slice.as_deref().unwrap()))
                .args(["--", "sleep", "300"])
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let pid = child.id();
            let joined = (0..100).any(|_| {
                thread::sleep(Duration::from_millis(20));
                fs::read_to_string(format!("/proc/{pid}/cgroup"))
                    .is_ok_and(|line| line.trim() == format!("0::{cgroup}"))
                    && fs::read_to_string(format!("/proc/{pid}/comm"))
                        .is_ok_and(|comm| comm.trim() == "sleep")
            });
            if joined {
                replacement = Some(Replacement(child, unit.clone()));
            } else {
                let _ = child.kill();
                let _ = child.wait();
            }
            joined
        });
        let replacement = replacement.unwrap();
        let identity = {
            use std::os::unix::fs::MetadataExt;
            let found =
                fs::metadata(Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/')))
                    .unwrap();
            (found.dev(), found.ino())
        };
        assert_ne!(
            (
                recorded["dev"].as_u64().unwrap(),
                recorded["ino"].as_u64().unwrap()
            ),
            identity,
            "the new scope shares the recorded identity"
        );

        let mut recover = fixture.command();
        recover
            .args(["wait", &old, "--json", "--timeout", "30"])
            .args(["--allow-watched-wait", "--reason", "test"]);
        if !bus {
            recover
                .env_remove("XDG_RUNTIME_DIR")
                .env_remove("DBUS_SESSION_BUS_ADDRESS");
        }
        let waited = recover.output().unwrap();
        let answer: Value = serde_json::from_slice(&waited.stdout).unwrap();
        assert!(
            is_alive(u64::from(replacement.0.id())),
            "bus {bus}: recovery killed the process of another scope"
        );
        assert_eq!(answer["terminal"], "cancelled", "bus {bus}: {answer}");
        assert_eq!(
            fixture.exit(&new).unwrap()["kind"],
            "launch-failed",
            "bus {bus}"
        );
        assert!(
            fixture.record(&old)["abandoned"][0].is_object(),
            "bus {bus}: {}",
            fixture.record(&old)
        );
    }
}

/// A process in a scope a test started, stopped with its scope.
struct Replacement(Child, String);

impl Drop for Replacement {
    fn drop(&mut self) {
        let _ = Command::new("systemctl")
            .args(["--user", "stop", &format!("{}.scope", self.1)])
            .output();
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Start a reroute of a new run whose continuation's supervisor is killed
/// after starting its backend and before recording it, with the reroute's
/// handoff and requester killed too: the old run, the continuation and the
/// processes the supervisor had started. The handoff ends before the
/// supervisor, so it cannot recover the launch and empty its scope. A scoped
/// backend stays alive until the test's reader recovers it.
fn orphan_an_unrecorded_backend(fixture: &Fixture, scoped: bool) -> (String, String, Vec<u32>) {
    let old = fixture.run(
        "codex",
        &["--no-steerable", "--no-watch", "--memory-overcommit"],
    );
    let hold = fixture.root.join("hold-supervisor");
    fs::write(&hold, "").unwrap();
    let mut reroute = fixture
        .command()
        .args(["reroute", &old, "--variant", "high", "--json"])
        .env(
            "AGENT_DELEGATE_SUPERVISOR_HOLD",
            format!("spawned:{}", hold.display()),
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fixture.wait_for("the supervisor with its backend started", || {
        fixture.root.join("hold-supervisor.reached").exists()
    });
    let new = fixture
        .runs()
        .into_iter()
        .find(|handle| *handle != old)
        .unwrap();
    let meta = fixture.meta(&new);
    assert!(meta["child_pid"].is_null(), "{meta}");
    assert_eq!(meta["memory"]["unit"].is_string(), scoped, "{meta}");
    if scoped {
        let reported = fs::read_to_string(fixture.run_dir(&new).join("scope-cgroup")).unwrap();
        assert_eq!(meta["memory"]["cgroup"], reported.trim(), "{meta}");
    }
    let supervisor = meta["supervisor_pid"].as_u64().unwrap() as u32;
    let started = descendants(supervisor);
    assert!(!started.is_empty(), "the supervisor started no backend");
    let handoff = fixture.handoff_pid(&old).expect("no handoff process");
    kill(handoff);
    fixture.wait_for("the handoff's end", || !is_alive(handoff as u64));
    reroute.kill().unwrap();
    reroute.wait().unwrap();
    kill(supervisor as i32);
    fixture.wait_for("the supervisor's end", || !is_alive(u64::from(supervisor)));
    assert!(
        fixture.exit(&new).is_none(),
        "the launch was already failed"
    );
    assert!(fixture.record(&old)["reservation"].is_object());
    if scoped {
        let backend: Value = serde_json::from_slice(
            &fs::read(fixture.run_dir(&new).join("scope-child.json")).unwrap(),
        )
        .unwrap();
        assert!(
            is_alive(backend["pid"].as_u64().unwrap()),
            "the scoped backend died before recovery"
        );
    }
    (old, new, started)
}

/// Every process descending from `pid`.
fn descendants(pid: u32) -> Vec<u32> {
    let mut found = Vec::new();
    let mut pending = vec![pid];
    while let Some(parent) = pending.pop() {
        let Ok(tasks) = fs::read_dir(format!("/proc/{parent}/task")) else {
            continue;
        };
        for task in tasks.flatten() {
            let children = fs::read_to_string(task.path().join("children")).unwrap_or_default();
            for child in children
                .split_whitespace()
                .filter_map(|pid| pid.parse().ok())
            {
                found.push(child);
                pending.push(child);
            }
        }
    }
    found
}

/// Claim: a cancel recorded on the reservation while the handoff is binding
/// the continuation reaches the continuation after the cancel's own command
/// is gone: the publication moves the cancel onto the old run's record, and
/// the continuation is cancelled from it. Rejects a publication that clears
/// the reservation with the cancel it held, leaving the work running.
#[test]
fn a_cancel_recorded_during_publication_reaches_the_continuation() {
    const THREAD: &str = "019f0000-0000-7000-8000-0000000000c8";
    let fixture = Fixture::new();
    let rollout = fixture
        .root
        .join(".codex/sessions/2026/10/24")
        .join(format!("rollout-2026-10-24T12-00-00-000Z-{THREAD}.jsonl"));
    fs::create_dir_all(rollout.parent().unwrap()).unwrap();
    fs::write(
        &rollout,
        format!(
            "{}\n",
            serde_json::json!({"type": "session_meta", "payload": {"id": THREAD}})
        ),
    )
    .unwrap();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let watched = fixture.invoke(&["watch", &old, "--notify", THREAD]);
    assert!(watched.status.success(), "{}", text(&watched.stderr));
    fixture.open("hold-watch-arm");
    let reroute = fixture.spawn(&["reroute", &old, "--variant", "high", "--json"]);
    fixture.wait_for("the watch's arming", || {
        fixture.root.join("watch-arm-waiting").exists()
    });
    let mut cancel = fixture.spawn(&["cancel", &old, "--command-id", "operator-stop", "--json"]);
    fixture.wait_for("the cancel on the reservation", || {
        fixture.record(&old)["reservation"]["cancel"]["command_id"] == "operator-stop"
    });
    cancel.kill().unwrap();
    cancel.wait().unwrap();
    fs::remove_file(fixture.root.join("hold-watch-arm")).unwrap();
    let output = finish(reroute, Duration::from_secs(60)).expect("the reroute never returned");
    assert!(output.status.success(), "{}", text(&output.stderr));
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    let new = answer["run"].as_str().unwrap();
    fixture.wait_for("the continuation's end", || fixture.exit(new).is_some());
    assert_eq!(fixture.exit(new).unwrap()["kind"], "cancelled");
    assert_eq!(
        fixture.record(&old)["cancel"]["command_id"],
        "operator-stop"
    );
}

/// Claim: everything an interrupt-and-resume fallback needs is established
/// before the first live command, so a reroute whose continuation would not
/// be admitted is refused with the backend untouched, even where the live
/// switch would have stepped the model down. Rejects a partial live switch
/// left behind a refusal, with the run recording a route it does not run.
#[test]
fn a_reroute_whose_fallback_would_not_be_admitted_changes_nothing() {
    let fixture = Fixture::new();
    let old = fixture.run("claude", &["--no-watch"]);
    fixture.open("step-down");
    let meminfo = fixture.root.join("low-meminfo");
    fs::write(&meminfo, "MemAvailable: 1 kB\n").unwrap();
    let output = fixture
        .command()
        .args(["reroute", &old, "--variant", "other-model", "--json"])
        .env("AGENT_DELEGATE_MEMINFO", &meminfo)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", text(&output.stdout));
    assert!(
        text(&output.stderr).contains("would not be admitted"),
        "{}",
        text(&output.stderr)
    );
    let state = fixture.json("claude-state.json");
    assert_eq!(
        (&state["model"], &state["effort"]),
        (&"invented-model".into(), &"low".into())
    );
    assert!(!fixture
        .lines("input.jsonl")
        .iter()
        .any(|input| input["type"] == "control_request"));
    assert_eq!(fixture.meta(&old)["route"]["model"], "invented-model");
    assert!(fixture.record(&old).is_null());
}

/// Claim: when a live switch changed the backend and the reroute then does
/// not complete, the run records the route the backend runs, with the
/// reason. Rejects a run whose record names the route it had before a
/// substitution it is running.
#[test]
fn a_partial_switch_left_by_an_abandoned_reroute_is_recorded() {
    let fixture = Fixture::new();
    let old = fixture.run("claude", &["--no-watch"]);
    fixture.open("step-down");
    let output = fixture
        .command()
        .args(["reroute", &old, "--variant", "other-model", "--json"])
        .env("AGENT_DELEGATE_REROUTE_FAULT", "reserved")
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", text(&output.stdout));
    assert!(fixture.exit(&old).is_none());
    let running = fixture.json("claude-state.json");
    let recorded = fixture.meta(&old)["route"].clone();
    assert_eq!(
        (&recorded["model"], &recorded["effort"]),
        (&running["model"], &running["effort"]),
        "recorded {recorded} while the backend runs {running}"
    );
    let record = fixture.record(&old);
    assert_eq!(record["changes"][0]["applied"], "partial", "{record}");
    assert!(
        record["changes"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("invented-lesser")),
        "{record}"
    );
}

/// Claim: `status` shows a standing reservation, how far its interrupt got
/// and whether its handoff process is alive. Rejects a reservation that
/// shows nowhere until a reader concludes it.
#[test]
fn status_shows_a_standing_reservation_and_its_handoff() {
    let fixture = Fixture::new();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let hold = fixture.root.join("hold-handoff");
    fs::write(&hold, "").unwrap();
    let reroute = fixture
        .command()
        .args(["reroute", &old, "--variant", "high", "--json"])
        .env(
            "AGENT_DELEGATE_REROUTE_HOLD",
            format!("interrupted:{}", hold.display()),
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fixture.wait_for("the interrupt", || fixture.exit(&old).is_some());
    let reservation = fixture.status(&old)["route"]["reservation"].clone();
    assert_eq!(reservation["handoff"], "running", "{reservation}");
    assert_eq!(reservation["stage"], "interrupted", "{reservation}");
    let shown = fixture.invoke(&["status", &old]);
    assert!(
        text(&shown.stdout).contains("reroute reserved:"),
        "{}",
        text(&shown.stdout)
    );
    fs::remove_file(&hold).unwrap();
    let output = finish(reroute, Duration::from_secs(60)).expect("the reroute never returned");
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(fixture.status(&old)["route"]["reservation"].is_null());
}

/// Claim: the continuation is watched for exactly the session the old run
/// was watched for, a manually armed one included, and a run with no watch
/// leaves its continuation unwatched; the result is queued once, to that
/// session, when the work ends. Rejects a continuation that derives a new
/// target from its caller, or drops the watch the old run had.
#[test]
fn a_pinned_watch_moves_to_the_continuation() {
    const THREAD: &str = "019f0000-0000-7000-8000-0000000000b7";
    let fixture = Fixture::new();
    let rollout = fixture
        .root
        .join(".codex/sessions/2026/10/24")
        .join(format!("rollout-2026-10-24T12-00-00-000Z-{THREAD}.jsonl"));
    fs::create_dir_all(rollout.parent().unwrap()).unwrap();
    fs::write(
        &rollout,
        format!(
            "{}\n",
            serde_json::json!({"type": "session_meta", "payload": {"id": THREAD}})
        ),
    )
    .unwrap();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let watched = fixture.invoke(&["watch", &old, "--notify", THREAD]);
    assert!(watched.status.success(), "{}", text(&watched.stderr));
    let new = fixture.reroute_json(&old, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    let watch: Value =
        serde_json::from_slice(&fs::read(fixture.run_dir(&new).join("watch.json")).unwrap())
            .unwrap();
    assert_eq!(watch["notify_target"]["session_id"], THREAD, "{watch}");
    fixture.open("gate-resume");
    fixture.wait_for("the notification", || {
        fixture
            .lines("queue.jsonl")
            .iter()
            .any(|call| call.to_string().contains(THREAD) && !call.to_string().contains("--help"))
    });
    thread::sleep(Duration::from_millis(500));
    let queued: Vec<Value> = fixture
        .lines("queue.jsonl")
        .into_iter()
        .filter(|call| !call.to_string().contains("--help"))
        .collect();
    assert_eq!(queued.len(), 1, "{queued:?}");

    let unwatched = Fixture::new();
    let old = unwatched.run("codex", &["--no-steerable", "--no-watch"]);
    let new = unwatched.reroute_json(&old, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!unwatched.run_dir(&new).join("watch.json").exists());
}

/// Claim: `events --follow`, `log --follow` and `follow` started on a run
/// before it is rerouted carry on into the continuation, say so, and end
/// when the work ends. Rejects followers that stop at the interruption.
#[test]
fn followers_started_before_a_reroute_follow_the_continuation() {
    let fixture = Fixture::new();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let events = fixture.spawn(&["events", "--run", &old, "--follow"]);
    let log = fixture.spawn(&["log", &old, "--follow"]);
    let follow = fixture.spawn(&["follow", &old, "--json"]);
    thread::sleep(Duration::from_millis(500));
    let new = fixture.reroute_json(&old, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut followers = [events, log, follow];
    thread::sleep(Duration::from_millis(1000));
    for follower in followers.iter_mut() {
        assert!(
            still_running(follower),
            "a follower ended at the interruption"
        );
    }
    fixture.open("gate-resume");
    let [events, log, follow] = followers;
    let events = finish(events, Duration::from_secs(30)).expect("events never ended");
    assert!(
        text(&events.stdout).contains(&format!("\"handle\":\"{new}\"")),
        "{}",
        text(&events.stdout)
    );
    assert!(text(&events.stderr).contains("was rerouted"));
    let log = finish(log, Duration::from_secs(30)).expect("log never ended");
    assert!(
        text(&log.stdout).contains("resumed run"),
        "{}",
        text(&log.stdout)
    );
    assert!(text(&log.stderr).contains("was rerouted"));
    let follow = finish(follow, Duration::from_secs(30)).expect("follow never ended");
    assert!(
        text(&follow.stdout).contains("\"kind\":\"forwarded\""),
        "{}",
        text(&follow.stdout)
    );
}
