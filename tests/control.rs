#[path = "common/executable.rs"]
mod executable;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::events;
use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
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
    gate: PathBuf,
}

impl Fixture {
    fn new(backend: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/control-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&repo).unwrap();
        // Protocol fixtures do not depend on host user-manager state or latency.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "initial brief").unwrap();
        let gate = root.join("gate");
        let route = format!("{{\"backend\":\"{backend}\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"extract\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}}");
        executable::write_executable(
            &bin.join("agent-routing"),
            format!("#!/bin/sh\nprintf '%s\\n' '{route}'\n"),
        );
        let claude = r#"#!/usr/bin/env python3
import json, os, sys, time
args = sys.argv[1:]
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(args) + '\n')
if '--input-format' in args:
    first = json.loads(sys.stdin.readline())
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(first) + '\n')
    if os.path.exists(os.environ['FAKE_SCENARIO']) and open(os.environ['FAKE_SCENARIO']).read() == 'long-preamble':
        for _ in range(50):
            print(json.dumps({'type':'system','subtype':'hook_response','output':'x' * 4096}), flush=True)
            time.sleep(.01)
    print(json.dumps({'type':'system','subtype':'init','session_id':'00000000-0000-4000-8000-000000000001'}), flush=True)
    if '--resume' not in args or os.environ.get('FAKE_STEER_FOLLOW') == '1':
        second = json.loads(sys.stdin.readline())
        with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(second) + '\n')
    print(json.dumps({'type':'result','session_id':'00000000-0000-4000-8000-000000000001','result':'done'}), flush=True)
else:
    text = sys.stdin.read()
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps({'prompt':text}) + '\n')
    print(json.dumps({'type':'system','subtype':'init','session_id':'00000000-0000-4000-8000-000000000001'}), flush=True)
    while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
    print(json.dumps({'type':'result','session_id':'00000000-0000-4000-8000-000000000001','result':'done'}), flush=True)
"#;
        let pi = r#"#!/usr/bin/env python3
import json, os, sys, datetime, time
args = sys.argv[1:]
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(args) + '\n')
sid = args[args.index('--session-id') + 1]
if '--mode' not in args:
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(sys.stdin.read())
    while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
    sys.exit(0)
late = os.path.exists(os.environ['FAKE_SCENARIO']) and open(os.environ['FAKE_SCENARIO']).read() == 'pi-late-recording'
first = json.loads(sys.stdin.readline())
with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(first) + '\n')
slug = '--' + os.getcwd().strip('/').replace('/', '-') + '--'
directory = os.path.join(os.environ['HOME'], '.pi', 'agent', 'sessions', slug)
os.makedirs(directory, exist_ok=True)
recording = os.path.join(directory, '2026-01-01T10-00-00_' + sid + '.jsonl')
def initial_recording():
    with open(recording, 'w') as f:
        f.write(json.dumps({'type':'session','version':3,'id':sid,'timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'cwd':os.getcwd()}) + '\n')
        f.write(json.dumps({'type':'message','timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'message':{'role':'user','content':[{'type':'text','text':first['message']}]}}) + '\n')
if not late: initial_recording()
second = json.loads(sys.stdin.readline())
if late: initial_recording()
with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(second) + '\n')
with open(recording, 'a') as f:
    f.write(json.dumps({'type':'message','timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'message':{'role':'user','content':[{'type':'text','text':second['message']}]}}) + '\n')
print(json.dumps({'type':'response','id':second['id'],'command':'steer','success':True}), flush=True)
while not late and not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
print(json.dumps({'type':'agent_settled'}), flush=True)
"#;
        let codex = r#"#!/usr/bin/env python3
import json, os, sys, time, datetime, threading, shutil
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\n')
if 'queue' in sys.argv:
    if '--help' in sys.argv: print('legacy queue' if os.path.exists(os.path.join(os.environ['HOME'], 'queue-unsupported')) else '--thread --message')
    else:
        notice = os.path.join(os.environ['HOME'], 'notice')
        with open(notice + '.tmp', 'w') as f: f.write(sys.argv[sys.argv.index('--message') + 1])
        os.replace(notice + '.tmp', notice)
    sys.exit(0)
if 'app-server' not in sys.argv:
    while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
    print('session id: 00000000-0000-4000-8000-000000000002', flush=True)
    sys.exit(0)
def emit(v): print(json.dumps(v), flush=True)
scenario = open(os.environ['FAKE_SCENARIO']).read() if os.path.exists(os.environ['FAKE_SCENARIO']) else ''
directory = os.path.join(os.environ['CODEX_HOME'], 'sessions', '2026', '01', '01')
os.makedirs(directory, exist_ok=True)
rollout = os.path.join(directory, 'rollout-2026-01-01T10-00-00-00000000-0000-4000-8000-000000000002.jsonl')
def canonicalize(path, sid):
    with open(path) as f: records = f.readlines()
    with open(path, 'w') as f:
        f.write(json.dumps({'type':'session_meta','timestamp':'2026-01-01T10:00:00Z','payload':{'id':sid,'cwd':os.getcwd()}}) + '\n')
        f.writelines(record for record in records if json.loads(record).get('type') != 'session_meta')
def native(kind, payload):
    timestamp = '2020-01-01T00:00:00Z' if scenario in ['active-parent', 'delayed-history'] and sid != '00000000-0000-4000-8000-000000000002' else datetime.datetime.now(datetime.timezone.utc).isoformat()
    with open(rollout, 'a') as f: f.write(json.dumps({'type':kind,'payload':payload,'timestamp':timestamp}) + '\n')
def parent_activity():
    while not os.path.exists(os.environ['FAKE_GATE']):
        native('response_item', {'type':'function_call','name':'parent_probe','call_id':'parent-call'})
        time.sleep(.01)
for line in sys.stdin:
    r = json.loads(line)
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(r) + '\n')
    method = r['method']
    if method == 'initialized': continue
    if method == 'initialize':
        if scenario in ['init-fail', 'quota-init-fail']:
            emit({'id':r['id'],'error':{'code':-32600,'message':"You've hit your usage limit" if scenario == 'quota-init-fail' else 'initialization failed'}})
            sys.exit(0)
        if scenario == 'unconfirmed-header':
            print('session id: 00000000-0000-4000-8000-000000000002', flush=True)
            sys.exit(0)
        result = {}
    elif method in ['thread/start', 'thread/resume', 'thread/fork']:
        if scenario == 'thread-fail':
            emit({'id':r['id'],'error':{'code':-32600,'message':'thread startup failed'}})
            sys.exit(0)
        if method == 'thread/fork' and scenario == 'fork-fail':
            emit({'id':r['id'],'error':{'code':-32600,'message':'fork failed'}})
            sys.exit(0)
        sid = {'thread/start':'00000000-0000-4000-8000-000000000002', 'thread/resume':'00000000-0000-4000-8000-000000000003', 'thread/fork':'00000000-0000-4000-8000-000000000004'}[method]
        if method in ['thread/fork', 'thread/resume']:
            time.sleep(.4)
        rollout = os.path.join(directory, 'rollout-2026-01-01T10-00-00-' + sid + '.jsonl')
        if method in ['thread/fork', 'thread/resume']:
            with open(rollout, 'w') as f: f.write(json.dumps({'type':'event_msg','payload':{'type':'task_started'},'timestamp':'2020-01-01T00:00:00Z'}) + '\n')
        if method == 'thread/fork' and scenario in ['active-parent', 'delayed-history']:
            parent_rollout = os.path.join(directory, 'rollout-2026-01-01T10-00-00-' + r['params']['threadId'] + '.jsonl')
            if scenario == 'active-parent': shutil.copyfile(parent_rollout, rollout)
            else: os.unlink(rollout)
        if os.path.exists(rollout): canonicalize(rollout, sid)
        elif method == 'thread/start':
            open(rollout, 'w').close()
            canonicalize(rollout, sid)
        if scenario == 'advertised-path':
            advertised = os.path.join(os.environ['HOME'], 'advertised-rollout.jsonl')
            shutil.move(rollout, advertised)
            rollout = advertised
        tid = 'turn-1' if sid.endswith('002') else 'turn-' + sid[-1]
        result = {'thread':{'id':sid,'path':rollout}}
        if 'serviceTier' in r['params'] and scenario != 'drop-service-tier':
            result['serviceTier'] = r['params']['serviceTier']
    elif method == 'turn/start':
        if scenario == 'turn-refused':
            emit({'id':r['id'],'error':{'code':-32600,'message':'initial turn refused'}})
            sys.exit(0)
        if scenario == 'idle':
            while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
        if scenario == 'disconnect': sys.exit(0)
        if scenario == 'delayed-history' and sid.endswith('004'):
            shutil.copyfile(parent_rollout, rollout)
            canonicalize(rollout, sid)
        native('event_msg', {'type':'task_started','turn_id':tid})
        if scenario in ['active-parent', 'delayed-history'] and sid.endswith('002'):
            threading.Thread(target=parent_activity, daemon=True).start()
        result = {'turn':{'id':tid,'status':'inProgress'}}
        emit({'method':'turn/started','params':{'threadId':sid,'turn':result['turn']}})
    elif method == 'turn/steer':
        assert r['params']['expectedTurnId'] == tid
        if scenario == 'reject':
            emit({'id':r['id'],'error':{'code':-32600,'message':'turn is not active'}})
            continue
        if scenario not in ['trailing', 'trailing-reject', 'trailing-applied', 'trailing-missing', 'trailing-wrong-turn']: emit({'id':r['id'],'result':{'turnId':tid}})
        if scenario == 'applied':
            emit({'method':'item/completed','params':{'threadId':r['params']['threadId'],'turnId':tid,'item':{'type':'userMessage','clientId':r['params']['clientUserMessageId'],'content':r['params']['input']}}})
        if scenario == 'activity-drain':
            for n in range(600): native('event_msg', {'type':'task_started','turn_id':tid})
        native('response_item', {'type':'message','id':'message-1','role':'assistant','content':[{'type':'output_text','text':'steered report'}]})
        native('event_msg', {'type':'task_complete','turn_id':tid})
        emit({'method':'item/completed','params':{'threadId':r['params']['threadId'],'turnId':tid,'item':{'type':'agentMessage','id':'message-1','text':'steered report','phase':'final_answer'}}})
        emit({'method':'turn/completed','params':{'threadId':r['params']['threadId'],'turn':{'id':tid,'status':'failed' if scenario == 'failed' else 'completed','error':{'message':'fixture failed'} if scenario == 'failed' else None}}})
        if scenario in ['trailing', 'trailing-reject', 'trailing-applied', 'trailing-missing', 'trailing-wrong-turn']:
            if scenario == 'trailing-reject': emit({'id':r['id'],'error':{'code':-32600,'message':'late rejection'}})
            elif scenario != 'trailing-missing': emit({'id':r['id'],'result':{'turnId':'turn-0' if scenario == 'trailing-wrong-turn' else tid}})
            if scenario == 'trailing-applied': emit({'method':'item/completed','params':{'threadId':sid,'turnId':tid,'item':{'type':'userMessage','clientId':r['params']['clientUserMessageId']}}})
            for n in range(512): emit({'method':'thread/status/changed','params':{'threadId':r['params']['threadId'],'status':{'type':'idle'},'sequence':n}})
            emit({'method':'thread/status/changed','params':{'shutdownMarker':'drained'}})
        continue
    else: raise Exception(method)
    emit({'id':r['id'],'result':result})
"#;
        executable::write_executable(&bin.join("claude"), claude);
        executable::write_executable(&bin.join("pi"), pi);
        executable::write_executable(&bin.join("codex"), codex);

        std::os::unix::fs::symlink(
            env!("CARGO_BIN_EXE_agent-delegate"),
            bin.join("agent-delegate"),
        )
        .unwrap();
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            gate,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        cmd.env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("HOME", &self.root)
            .env("FAKE_GATE", &self.gate)
            .env("FAKE_SCENARIO", self.root.join("scenario"))
            .env("CODEX_HOME", self.root.join(".codex"))
            .env("FAKE_LAUNCH_LOG", self.root.join("launch.jsonl"))
            .env("FAKE_INPUT_LOG", self.root.join("input.jsonl"));
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
        ] {
            cmd.env_remove(name);
        }
        cmd
    }

    fn run(&self, backend: &str, steerable: bool) -> String {
        self.run_with(
            backend,
            &[if steerable {
                "--steerable"
            } else {
                "--no-steerable"
            }],
        )
    }

    fn run_with(&self, backend: &str, flags: &[&str]) -> String {
        let mut cmd = self.command();
        cmd.args([
            "run",
            "--profile",
            "extract",
            "--backend",
            backend,
            "--repo",
        ])
        .arg(&self.repo)
        .arg("--brief")
        .arg(&self.brief);
        cmd.args(flags);
        let output = cmd.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let receipt = String::from_utf8(output.stdout).unwrap();
        fs::write(self.root.join("last-receipt"), &receipt).unwrap();
        let handle = receipt
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        if backend == "pi" && flags.contains(&"--steerable") {
            let paths = self.paths(&handle);
            run_wait::until(&paths, "pi activity", || {
                events::read(&paths)
                    .unwrap()
                    .iter()
                    .any(|event| event.kind == "activity")
            });
        }
        handle
    }

    fn control(&self, args: &[&str]) -> Value {
        let output = self.command().args(args).arg("--json").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn follow_up(&self, handle: &str, brief: &Path, id: &str, supersedes: Option<&str>) -> Value {
        let mut args = vec![
            "follow-up",
            handle,
            "--brief",
            brief.to_str().unwrap(),
            "--command-id",
            id,
        ];
        if let Some(id) = supersedes {
            args.extend(["--supersedes", id]);
        }
        self.control(&args)
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn applied(&self, handle: &str, id: &str) -> Value {
        let paths = self.paths(handle);
        self.wait_for(|| {
            events::read(&paths).unwrap().iter().any(|event| {
                event.kind == "follow-up"
                    && event.data["command_id"] == id
                    && event.data["outcome"] == "applied"
            })
        });
        events::read(&paths)
            .unwrap()
            .into_iter()
            .find(|event| {
                event.kind == "follow-up"
                    && event.data["command_id"] == id
                    && event.data["outcome"] == "applied"
            })
            .unwrap()
            .data
    }

    /// Wait for `condition` up to ten seconds, scaled by the host's load.
    fn wait_for(&self, mut condition: impl FnMut() -> bool) {
        let started = Instant::now();
        while !condition() {
            assert!(
                started.elapsed() < Duration::from_secs(10).mul_f64(run_wait::load_scale()),
                "timed out"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn config(&self) -> PathBuf {
        self.root.join("config/agent-delegate/config.json")
    }

    /// Hold the next launch's read of its memory configuration until
    /// `release_launch` answers it.
    fn hold_launch(&self) {
        fs::create_dir_all(self.config().parent().unwrap()).unwrap();
        let path = std::ffi::CString::new(self.config().into_os_string().into_vec()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    }

    /// Answer a held launch: `None` lets it proceed, `Some(diagnostic)` makes
    /// it refuse with an invalid memory size that quotes `diagnostic`.
    fn release_launch(&self, diagnostic: Option<&str>) {
        fs::write(self.config(), launch_config(diagnostic)).unwrap();
    }

    /// Make every later launch refuse with `diagnostic`.
    fn reject_launches(&self, diagnostic: &str) {
        fs::create_dir_all(self.config().parent().unwrap()).unwrap();
        fs::write(self.config(), launch_config(Some(diagnostic))).unwrap();
    }

    /// Whether a `resume` of `handle` is running, such as one held by
    /// `hold_launch`.
    fn resume_running(&self, handle: &str) -> bool {
        let Ok(entries) = fs::read_dir("/proc") else {
            return false;
        };
        entries.flatten().any(|entry| {
            fs::read(entry.path().join("cmdline")).is_ok_and(|cmdline| {
                let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
                args.windows(2)
                    .any(|pair| pair[0] == b"resume" && pair[1] == handle.as_bytes())
            })
        })
    }

    fn follow_up_state(&self, handle: &str) -> String {
        let controls: Value = serde_json::from_slice(
            &fs::read(self.paths(handle).dir.join("controls.json")).unwrap(),
        )
        .unwrap();
        controls["follow_up"][0]["outcome"]
            .as_str()
            .unwrap()
            .to_owned()
    }
}

fn launch_config(diagnostic: Option<&str>) -> String {
    match diagnostic {
        // A size suffix that is no unit makes the whole value the diagnostic.
        Some(diagnostic) => serde_json::json!({ "memory_max": format!("{diagnostic} x") }),
        None => serde_json::json!({}),
    }
    .to_string()
}

// Claim: an ordinary Claude dispatch accepts a correction without an opt-in.
// Rejects the plain-stdin default that makes a live correction undeliverable.
#[test]
fn claude_default_accepts_live_input_and_reports_availability() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run_with("claude", &[]);
    let paths = fixture.paths(&handle);
    assert!(fs::read_to_string(fixture.root.join("last-receipt"))
        .unwrap()
        .contains("steering: enabled"));
    let status = fixture.control(&["status", &handle]);
    assert_eq!(status["signals"]["steering"]["available"], true);
    let outcome = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "default-correction",
        "--command-id",
        "default",
    ]);
    fs::write(&fixture.gate, "ready").unwrap();
    assert!(
        outcome["outcome"] == "accepted" || outcome["outcome"] == "applied",
        "{outcome}"
    );
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    assert_eq!(
        fs::read_to_string(fixture.root.join("input.jsonl"))
            .unwrap()
            .matches("default-correction")
            .count(),
        1
    );
    let status = fixture.control(&["status", &handle]);
    assert_eq!(status["signals"]["steering"]["enabled"], true);
    assert_eq!(status["signals"]["steering"]["available"], false);
    assert!(status["signals"]["steering"]["reason"]
        .as_str()
        .unwrap()
        .contains("terminal"));
}

/// Claim: a fresh Claude run records its session, with an
/// `executor-identified` event, as soon as its stream's `init` line names
/// it, while the run is still live, so its exchange can be read as it runs.
/// Rejects a session recorded only when the run exits.
#[test]
fn a_claude_run_is_identified_while_it_runs() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run_with("claude", &[]);
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| paths.read_meta().unwrap().session_id.is_some());
    assert!(
        paths.read_exit().unwrap().is_none(),
        "identified only at exit"
    );
    assert_eq!(
        paths.read_meta().unwrap().session_id.as_deref(),
        Some("00000000-0000-4000-8000-000000000001")
    );
    assert!(events::read(&paths)
        .unwrap()
        .iter()
        .any(|event| event.kind == "executor-identified"));
    fixture.control(&[
        "steer",
        &handle,
        "--message",
        "finish",
        "--command-id",
        "end",
    ]);
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
}

/// Claim: a Claude run is identified while it runs however far into its
/// stream the `init` line comes. Rejects identification that only looks at
/// a fixed prefix of the stream.
#[test]
fn a_claude_run_with_a_long_preamble_is_identified_while_it_runs() {
    let fixture = Fixture::new("claude");
    fs::write(fixture.root.join("scenario"), "long-preamble").unwrap();
    let handle = fixture.run_with("claude", &[]);
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| paths.read_meta().unwrap().session_id.is_some());
    assert!(
        paths.read_exit().unwrap().is_none(),
        "identified only at exit"
    );
    assert!(fs::metadata(&paths.log).unwrap().len() > 128 * 1024);
    fixture.control(&[
        "steer",
        &handle,
        "--message",
        "finish",
        "--command-id",
        "end",
    ]);
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
}

/// Claim: a queued follow-up and a resume run under the memory cap of the
/// run they continue unless given their own. Rejects a continuation that
/// falls back to the default cap.
#[test]
fn continuations_keep_the_parent_memory_cap() {
    let fixture = Fixture::new("claude");
    let parent = fixture.run_with("claude", &["--no-steerable", "--memory-max", "512M"]);
    let cap = |handle: &str| {
        fixture
            .paths(handle)
            .read_meta()
            .unwrap()
            .memory
            .unwrap()
            .requested_bytes
    };
    assert_eq!(cap(&parent), 512 << 20);
    let brief = fixture.root.join("follow-up.md");
    fs::write(&brief, "continue").unwrap();
    assert_eq!(
        fixture.follow_up(&parent, &brief, "next", None)["outcome"],
        "accepted"
    );
    fs::write(&fixture.gate, "ready").unwrap();
    let queued = fixture.applied(&parent, "next")["new_handle"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(cap(&queued), 512 << 20, "the queued follow-up");
    let paths = fixture.paths(&queued);
    run_wait::until(&paths, "follow-up exit", || {
        paths.read_exit().unwrap().is_some()
    });

    let output = fixture
        .command()
        .args(["resume", &queued, "--brief"])
        .arg(&brief)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let resumed = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: ").map(str::to_owned))
        .unwrap();
    assert_eq!(cap(&resumed), 512 << 20, "the resume");
    let paths = fixture.paths(&resumed);
    run_wait::until(&paths, "resume exit", || {
        paths.read_exit().unwrap().is_some()
    });

    let output = fixture
        .command()
        .args(["resume", &resumed, "--memory-max", "256M", "--brief"])
        .arg(&brief)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let own = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: ").map(str::to_owned))
        .unwrap();
    assert_eq!(cap(&own), 256 << 20, "a resume given its own cap");
    let paths = fixture.paths(&own);
    run_wait::until(&paths, "resume exit", || {
        paths.read_exit().unwrap().is_some()
    });
}

fn assert_default_backend_steering(backend: &str) {
    let fixture = Fixture::new(backend);
    if backend == "pi" {
        fs::write(fixture.root.join("scenario"), "pi-late-recording").unwrap();
    }
    let handle = fixture.run_with(
        backend,
        &[
            "--caller-harness",
            "claude",
            "--caller-session",
            "30000000-0000-4000-8000-000000000001",
            "--no-watch",
        ],
    );
    let paths = fixture.paths(&handle);
    assert_eq!(
        agent_delegate::control::steer_support(&paths.read_meta().unwrap()),
        Some(backend)
    );
    run_wait::until(&paths, "live input", || {
        agent_delegate::control::steer_unavailable(&paths)
            .unwrap()
            .is_none()
    });
    let outcome = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "default-correction",
        "--command-id",
        "default",
    ]);
    assert!(
        outcome["outcome"] == "accepted" || outcome["outcome"] == "applied",
        "{outcome}"
    );
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    let controls: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
    assert_eq!(
        controls["steer"][0]["outcome"],
        if backend == "pi" {
            "applied"
        } else {
            "accepted"
        }
    );
    let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
    let records: Vec<Value> = input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let brief = if backend == "codex" {
        records
            .iter()
            .find(|record| record["method"] == "turn/start")
            .unwrap()["params"]["input"][0]["text"]
            .as_str()
            .unwrap()
    } else {
        records[0]["message"].as_str().unwrap()
    };
    assert_eq!(
        brief,
        "tapes-parent: claude:30000000-0000-4000-8000-000000000001\ninitial brief"
    );
    let status = fixture.control(&["status", &handle]);
    assert_eq!(status["signals"]["steering"]["enabled"], true);
    assert_eq!(status["signals"]["steering"]["available"], false);
}

// Claim: a no-flag Codex run accepts live correction and reaches a terminal turn.
// Rejects defaulting to exec, which cannot receive the correction.
#[test]
fn codex_default_accepts_live_input() {
    assert_default_backend_steering("codex");
}

// Claim: default Pi steering confirms a native user turn even at immediate exit.
// Rejects plain input and a cached startup miss surviving the final drain.
#[test]
fn pi_default_confirms_a_late_recording_at_exit() {
    assert_default_backend_steering("pi");
}

fn assert_pi_prompt_outcome(accepted: bool, handled: bool, expected_status: i32) {
    let fixture = Fixture::new("pi");
    executable::write_executable(
        &fixture.bin.join("pi"),
        format!(
            r#"#!/usr/bin/env python3
import json, sys
sys.stdin.readline()
print(json.dumps({{'type':'response','command':'prompt','success':{},'data':{{'disposition':'{}'}}}}), flush=True)
sys.stdin.read()
"#,
            if accepted { "True" } else { "False" },
            if handled { "handled" } else { "started" }
        ),
    );
    let handle = fixture.run_with("pi", &[]);
    let paths = fixture.paths(&handle);
    let timeout = run_wait::QUIET
        .mul_f64(run_wait::load_scale())
        .as_secs()
        .to_string();
    let _ = fixture
        .command()
        .args(["wait", &handle, "--timeout", &timeout, "--json"])
        .output()
        .unwrap();
    let exit = paths.read_exit().unwrap();
    if exit.is_none() {
        let _ = fixture
            .command()
            .args(["cancel", &handle])
            .output()
            .unwrap();
    }
    assert_eq!(
        exit.expect("a prompt with no model run must terminate")
            .status,
        expected_status
    );
}

// Claim: an extension-handled Pi prompt finishes without an agent_settled event.
// Rejects waiting forever for a model run that the prompt response did not start.
#[test]
fn pi_handled_prompt_ends_without_an_agent_run() {
    assert_pi_prompt_outcome(true, true, 0);
}

// Claim: a rejected initial Pi prompt is a retained failure even if shutdown is clean.
// Rejects a protocol refusal being reported as a successful process exit.
#[test]
fn pi_rejected_prompt_is_a_failed_terminal_run() {
    assert_pi_prompt_outcome(false, false, 1);
}

// Claim: raw-session and stored-handle follow-ups use the ordinary default.
// Rejects resume or fork silently selecting the plain transport.
#[test]
fn claude_default_follow_ups_accept_live_input() {
    for operation in ["resume", "fork"] {
        for stored in [false, true] {
            let fixture = Fixture::new("claude");
            let parent = if stored {
                let parent = fixture.run_with("claude", &["--no-steerable"]);
                fs::write(&fixture.gate, "ready").unwrap();
                let paths = fixture.paths(&parent);
                run_wait::until(&paths, "parent exit", || {
                    paths.read_exit().unwrap().is_some()
                });
                parent
            } else {
                "00000000-0000-4000-8000-000000000001".to_owned()
            };
            let mut command = fixture.command();
            command
                .env("FAKE_STEER_FOLLOW", "1")
                .args([operation, &parent, "--brief"])
                .arg(&fixture.brief);
            if !stored {
                command
                    .args(["--backend", "claude", "--profile", "extract", "--repo"])
                    .arg(&fixture.repo);
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{output:?}");
            let receipt = String::from_utf8(output.stdout).unwrap();
            let handle = receipt
                .lines()
                .find_map(|line| line.strip_prefix("handle: "))
                .unwrap();
            let result = fixture.control(&["steer", handle, "--message", "follow-correction"]);
            assert!(
                result["outcome"] == "accepted" || result["outcome"] == "applied",
                "{result}"
            );
            let paths = fixture.paths(handle);
            run_wait::until(&paths, "follow-up exit", || {
                paths.read_exit().unwrap().is_some()
            });
            assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
        }
    }
}

// Claim: callers can choose the plain transport and receive an honest refusal.
// Rejects an opt-out that still delivers input to the backend.
#[test]
fn plain_input_opt_out_rejects_live_input() {
    for backend in ["claude", "pi"] {
        let fixture = Fixture::new(backend);
        let handle = fixture.run_with(backend, &["--no-steerable"]);
        let status = fixture.control(&["status", &handle]);
        assert_eq!(status["signals"]["steering"]["enabled"], false);
        assert_eq!(status["signals"]["steering"]["available"], false);
        let outcome = fixture.control(&["steer", &handle, "--message", "undeliverable"]);
        fs::write(&fixture.gate, "ready").unwrap();
        assert_eq!(outcome["outcome"], "rejected");
        let paths = fixture.paths(&handle);
        run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
        assert!(!fs::read_to_string(fixture.root.join("input.jsonl"))
            .unwrap()
            .contains("undeliverable"));
    }
}

// Claim: a stream backend that fails at startup leaves its brief and failure.
// Rejects a dispatch whose terminal state or initial task disappears.
#[test]
fn claude_default_startup_failure_retains_brief_and_exit() {
    let fixture = Fixture::new("claude");
    executable::write_executable(&fixture.bin.join("claude"), "#!/bin/sh\nexit 17\n");
    let handle = fixture.run_with("claude", &[]);
    let paths = fixture.paths(&handle);
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 17);
    assert_eq!(paths.read_brief().unwrap(), "initial brief");
    assert_eq!(
        agent_delegate::control::steer_support(&paths.read_meta().unwrap()),
        Some("claude")
    );
}

#[test]
fn terminal_steer_rejects_and_names_resume() {
    let fixture = Fixture::new("claude");
    fs::write(&fixture.gate, "ready").unwrap();
    let handle = fixture.run("claude", false);
    fixture.wait_for(|| {
        fixture
            .command()
            .args(["status", &handle])
            .output()
            .is_ok_and(|o| String::from_utf8_lossy(&o.stdout).contains("exit:"))
    });
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    let outcome = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "later",
        "--command-id",
        "terminal",
    ]);
    assert_eq!(outcome["outcome"], "rejected");
    assert!(outcome["detail"].as_str().unwrap().contains("resume"));
}

#[test]
fn codex_opt_out_rejects_without_delivery() {
    let fixture = Fixture::new("codex");
    let handle = fixture.run_with("codex", &["--no-steerable", "--service-tier", "priority"]);
    assert!(fs::read_to_string(fixture.root.join("last-receipt"))
        .unwrap()
        .contains("steering: disabled"));
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .is_ok_and(|argv| argv.contains(r#"service_tier=\"priority\""#))
    });
    assert_eq!(
        fixture.control(&["status", &handle])["signals"]["steering"]["enabled"],
        false
    );
    assert_eq!(
        agent_delegate::control::steer_support(
            &RunStore::new(fixture.state.join("agent-delegate"))
                .paths(&handle)
                .unwrap()
                .read_meta()
                .unwrap()
        ),
        None
    );
    let outcome = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "change",
        "--command-id",
        "unsupported",
    ]);
    assert_eq!(outcome["outcome"], "rejected");
    assert!(outcome["detail"].as_str().unwrap().contains("unsupported"));
    assert!(!fixture.root.join("input.jsonl").exists());
    fs::write(&fixture.gate, "ready").unwrap();
}

#[test]
fn fake_streamed_backends_deliver_once_and_record_outcome() {
    for backend in ["claude", "pi"] {
        let fixture = Fixture::new(backend);
        let handle = fixture.run(backend, true);
        let marker = format!("{backend}-steer-marker");
        let first = fixture.control(&[
            "steer",
            &handle,
            "--message",
            &marker,
            "--command-id",
            "same",
        ]);
        assert!(first["outcome"] == "accepted" || first["outcome"] == "applied");
        let again = fixture.control(&[
            "steer",
            &handle,
            "--message",
            &marker,
            "--command-id",
            "same",
        ]);
        assert!(again["outcome"] == "accepted" || again["outcome"] == "applied");
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .paths(&handle)
            .unwrap();
        if backend == "pi" {
            run_wait::until(&paths, "applied steer", || {
                events::read(&paths)
                    .unwrap()
                    .iter()
                    .any(|event| event.kind == "steer" && event.data["outcome"] == "applied")
            });
            assert!(paths.read_exit().unwrap().is_none());
            fs::write(&fixture.gate, "ready").unwrap();
        }
        run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
        let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
        assert_eq!(input.matches(&marker).count(), 1);
        let events = events::read(&paths).unwrap();
        assert!(events
            .iter()
            .any(|event| event.kind == "steer" && event.data["outcome"] == "accepted"));
    }
}

#[test]
fn queued_follow_up_preserves_both_briefs_in_one_resume() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    let old = fixture.root.join("old.md");
    let new = fixture.root.join("new.md");
    fs::write(&old, "old follow-up").unwrap();
    fs::write(&new, "new follow-up").unwrap();
    assert_eq!(
        fixture.control(&[
            "follow-up",
            &handle,
            "--brief",
            old.to_str().unwrap(),
            "--command-id",
            "old"
        ])["outcome"],
        "accepted"
    );
    assert_eq!(
        fixture.control(&[
            "follow-up",
            &handle,
            "--brief",
            new.to_str().unwrap(),
            "--command-id",
            "new"
        ])["outcome"],
        "accepted"
    );
    let retry = fixture.follow_up(&handle, &old, "old", None);
    assert_eq!(retry["outcome"], "accepted");
    assert!(retry["detail"].as_str().unwrap().contains("queued"));
    fs::write(&fixture.gate, "ready").unwrap();
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    fixture.wait_for(|| {
        events::read(&paths).unwrap().iter().any(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "new"
                && event.data["outcome"] == "applied"
        })
    });
    let events = events::read(&paths).unwrap();
    let applied = events
        .iter()
        .find(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "new"
                && event.data["outcome"] == "applied"
        })
        .unwrap();
    let resumed = fixture.paths(applied.data["new_handle"].as_str().unwrap());
    run_wait::until(&resumed, "resumed exit", || {
        resumed.read_exit().unwrap().is_some()
    });
    let launches = fs::read_to_string(fixture.root.join("launch.jsonl")).unwrap();
    assert_eq!(launches.lines().count(), 2);
    assert!(!launches.contains("new follow-up"));
    assert!(!launches.contains("old follow-up"));
    let inputs = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
    assert!(inputs.contains("new follow-up"));
    assert!(
        inputs.contains("old follow-up"),
        "first queued brief was lost"
    );
    assert!(inputs.find("old follow-up").unwrap() < inputs.find("new follow-up").unwrap());
    assert!(events.iter().any(|event| event.kind == "follow-up"
        && event.data["command_id"] == "old"
        && event.data["outcome"] == "applied"
        && event.data["new_handle"] == applied.data["new_handle"]));
    assert_eq!(
        applied.data["command_ids"],
        serde_json::json!(["old", "new"])
    );
    let child = fixture.paths(applied.data["new_handle"].as_str().unwrap());
    let brief = fs::read_to_string(child.brief).unwrap();
    assert!(brief.contains("Follow-up command \"old\""));
    assert!(brief.contains("Follow-up command \"new\""));
    assert!(brief.find("old follow-up").unwrap() < brief.find("new follow-up").unwrap());
    let again = fixture.follow_up(&handle, &new, "old", None);
    assert_eq!(again["outcome"], "applied");
    assert_eq!(again["new_handle"], applied.data["new_handle"]);
    assert_eq!(again["command_ids"], applied.data["command_ids"]);
    for id in ["old", "new"] {
        let history: Vec<_> = events
            .iter()
            .filter(|event| event.kind == "follow-up" && event.data["command_id"] == id)
            .map(|event| event.data["outcome"].as_str().unwrap())
            .collect();
        assert_eq!(history, ["accepted", "dispatching", "applied"]);
    }
}

#[test]
fn queued_follow_up_supersedes_only_named_command_and_deduplicates_replacement() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    let old = fixture.root.join("old.md");
    let keep = fixture.root.join("keep.md");
    let replacement = fixture.root.join("replacement.md");
    fs::write(&old, "discarded brief").unwrap();
    fs::write(&keep, "unrelated brief").unwrap();
    fs::write(&replacement, "replacement brief").unwrap();
    assert_eq!(
        fixture.follow_up(&handle, &old, "old", None)["outcome"],
        "accepted"
    );
    assert_eq!(
        fixture.follow_up(&handle, &keep, "keep", None)["outcome"],
        "accepted"
    );
    assert_eq!(
        fixture.follow_up(&handle, &replacement, "replacement", Some("old"))["outcome"],
        "accepted"
    );
    let superseded = fixture.follow_up(&handle, &old, "old", None);
    assert_eq!(superseded["outcome"], "superseded");
    assert_eq!(superseded["superseded_by"], "replacement");
    assert_eq!(
        fixture.follow_up(&handle, &old, "replacement", Some("keep"))["outcome"],
        "accepted"
    );
    for (id, target) in [("unknown-target", "missing"), ("superseded-target", "old")] {
        let rejected = fixture.follow_up(&handle, &old, id, Some(target));
        assert_eq!(rejected["outcome"], "rejected");
        assert!(rejected["detail"]
            .as_str()
            .unwrap()
            .contains("queued command under this parent"));
    }
    fs::write(&fixture.gate, "ready").unwrap();
    let applied = fixture.applied(&handle, "replacement");
    assert_eq!(
        applied["command_ids"],
        serde_json::json!(["keep", "replacement"])
    );
    assert_eq!(
        fixture.applied(&handle, "keep")["new_handle"],
        applied["new_handle"]
    );
    let child = fixture.paths(applied["new_handle"].as_str().unwrap());
    let brief = fs::read_to_string(child.brief).unwrap();
    assert!(!brief.contains("discarded brief"));
    assert!(brief.find("unrelated brief").unwrap() < brief.find("replacement brief").unwrap());
    let retry = fixture.follow_up(&handle, &old, "replacement", Some("keep"));
    assert_eq!(retry["new_handle"], applied["new_handle"]);
    let events = events::read(&fixture.paths(&handle)).unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "follow-up" && event.data["command_id"] == "old")
            .map(|event| event.data["outcome"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["accepted", "superseded"]
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "follow-up"
                && event.data["command_id"] == "replacement"
                && event.data["outcome"] == "applied")
            .count(),
        1
    );
}

#[test]
fn dispatching_follow_up_cannot_be_superseded_or_retried_into_another_resume() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "one", None);
    fixture.follow_up(&handle, &fixture.brief, "two", None);
    let paths = fixture.paths(&handle);
    let blocked_brief = paths.dir.join("control-follow-up-0.md");
    fs::remove_file(&blocked_brief).unwrap();
    assert!(Command::new("mkfifo")
        .arg(&blocked_brief)
        .status()
        .unwrap()
        .success());
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| {
        events::read(&paths).unwrap().iter().any(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "one"
                && event.data["outcome"] == "dispatching"
        })
    });
    let retry = fixture.follow_up(&handle, &fixture.brief, "one", None);
    assert_eq!(retry["outcome"], "accepted");
    assert_eq!(retry["command_ids"], serde_json::json!(["one", "two"]));
    assert_eq!(
        fixture.follow_up(&handle, &fixture.brief, "replace", Some("one"))["outcome"],
        "rejected"
    );
    fs::write(&blocked_brief, "initial brief").unwrap();
    let applied = fixture.applied(&handle, "two");
    assert_eq!(
        fixture.applied(&handle, "one")["new_handle"],
        applied["new_handle"]
    );
    assert_eq!(
        fixture.follow_up(&handle, &fixture.brief, "replace-terminal", Some("one"))["outcome"],
        "rejected"
    );
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .is_ok_and(|text| text.lines().count() == 2)
    });
    assert_eq!(
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[test]
fn queued_follow_up_cancel_and_competing_keepers_dispatch_once() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    let paths = fixture.paths(&handle);
    fixture
        .wait_for(|| fs::read_to_string(&paths.log).is_ok_and(|text| text.contains("session_id")));
    fixture.follow_up(&handle, &fixture.brief, "one", None);
    fixture.follow_up(&handle, &fixture.brief, "two", None);
    let mut keepers = Vec::new();
    for _ in 0..4 {
        keepers.push(
            fixture
                .command()
                .args(["__follow_up_keeper", "--run-dir"])
                .arg(&paths.dir)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    let cancelled = fixture.control(&["cancel", &handle, "--command-id", "cancel-parent"]);
    assert!(matches!(
        cancelled["outcome"].as_str(),
        Some("accepted" | "applied")
    ));
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    assert_eq!(
        paths.read_exit().unwrap().unwrap().kind.as_deref(),
        Some("cancelled")
    );
    fs::write(&fixture.gate, "ready").unwrap();
    let applied = fixture.applied(&handle, "two");
    assert_eq!(
        fixture.applied(&handle, "one")["new_handle"],
        applied["new_handle"]
    );
    for mut keeper in keepers {
        assert!(keeper.wait().unwrap().success());
    }
    assert!(fixture
        .command()
        .args(["__follow_up_keeper", "--run-dir"])
        .arg(&paths.dir)
        .output()
        .unwrap()
        .status
        .success());
    fixture.follow_up(&handle, &fixture.brief, "one", None);
    fixture.follow_up(&handle, &fixture.brief, "two", None);
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .is_ok_and(|text| text.lines().count() == 2)
    });
    let events = events::read(&paths).unwrap();
    for id in ["one", "two"] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.kind == "follow-up"
                    && event.data["command_id"] == id
                    && event.data["outcome"] == "applied")
                .count(),
            1
        );
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.kind.as_str(), "exited" | "cancelled"))
            .count(),
        1
    );
    assert_eq!(
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[test]
fn queued_follow_up_read_failure_rejects_every_brief_without_delivery() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "one", None);
    fixture.follow_up(&handle, &fixture.brief, "two", None);
    let paths = fixture.paths(&handle);
    fs::remove_file(paths.dir.join("control-follow-up-0.md")).unwrap();
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| {
        events::read(&paths).unwrap().iter().any(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "two"
                && event.data["outcome"] == "rejected"
        })
    });
    for id in ["one", "two"] {
        let outcome = fixture.follow_up(&handle, &fixture.brief, id, None);
        assert_eq!(outcome["outcome"], "rejected");
        assert_eq!(outcome["command_ids"], serde_json::json!(["one", "two"]));
        assert!(outcome["detail"]
            .as_str()
            .unwrap()
            .contains("read retained follow-up brief"));
        assert!(outcome.get("new_handle").is_none());
    }
    assert!(fixture
        .command()
        .args(["__follow_up_keeper", "--run-dir"])
        .arg(&paths.dir)
        .output()
        .unwrap()
        .status
        .success());
    assert_eq!(
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );
}

#[test]
fn terminal_follow_up_resumes_now_and_deduplicates() {
    let fixture = Fixture::new("claude");
    fs::write(&fixture.gate, "ready").unwrap();
    let handle = fixture.run("claude", false);
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    let next = fixture.root.join("next.md");
    fs::write(&next, "terminal follow-up").unwrap();
    let arguments = [
        "follow-up",
        &handle,
        "--brief",
        next.to_str().unwrap(),
        "--command-id",
        "one",
    ];
    let first = fixture.control(&arguments);
    assert_eq!(first["outcome"], "applied");
    let again = fixture.control(&arguments);
    assert_eq!(again["new_handle"], first["new_handle"]);
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .is_ok_and(|text| text.lines().count() == 2)
    });
}

/// Claim: A steerable Codex run exposes its native message without a report file.
/// Rejects artifact creation and protocol text used as a second result source.
#[test]
fn fake_codex_app_server_delivers_mid_turn_and_reads_its_native_result() {
    let fixture = Fixture::new("codex");
    let handle = fixture.run_with("codex", &["--service-tier", "ultrafast"]);
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("input.jsonl")).is_ok_and(|s| s.contains("turn/start"))
            && fs::read_to_string(
                fixture
                    .state
                    .join("agent-delegate")
                    .join("runs")
                    .join(&handle)
                    .join("controls.json"),
            )
            .is_ok_and(|s| s.contains("turn-1"))
    });
    let first = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "correct premise",
        "--command-id",
        "codex-steer",
    ]);
    assert_eq!(first["outcome"], "accepted");
    let again = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "correct premise",
        "--command-id",
        "codex-steer",
    ]);
    assert_eq!(again["outcome"], "accepted");
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    assert!(!paths.dir.join("report").exists());
    let output = fixture
        .command()
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["message"], "steered report", "{result}");
    assert_eq!(result["service_tier_requested"], "ultrafast");
    assert_eq!(
        paths.read_meta().unwrap().session_id.as_deref(),
        Some("00000000-0000-4000-8000-000000000002")
    );
    assert_eq!(
        agent_delegate::control::steer_support(&paths.read_meta().unwrap()),
        Some("codex")
    );
    fixture.wait_for(|| {
        events::read(&paths)
            .unwrap()
            .iter()
            .any(|e| e.kind == "activity" && e.data["type"] == "turn-end")
    });
    assert!(fixture
        .root
        .join(
            ".codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-4000-8000-000000000002.jsonl"
        )
        .exists());
    let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
    assert_eq!(input.matches("correct premise").count(), 1);
    let messages: Vec<Value> = input
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let start = messages
        .iter()
        .find(|m| m["method"] == "thread/start")
        .unwrap();
    assert_eq!(start["params"]["model"], "fixture-model");
    assert_eq!(start["params"]["serviceTier"], "ultrafast");
    assert_eq!(start["params"]["approvalPolicy"], "never");
    let terminal = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "too late",
        "--command-id",
        "late",
    ]);
    assert_eq!(terminal["outcome"], "rejected");
    assert!(events::read(&paths)
        .unwrap()
        .iter()
        .any(|e| e.kind == "steer" && e.data["outcome"] == "accepted"));
}

/// Claim: A requested tier must be confirmed before Codex sees the brief.
/// Rejects starting a Standard turn after Codex drops an Ultrafast request.
#[test]
fn codex_refuses_to_start_when_the_thread_drops_the_service_tier() {
    let fixture = Fixture::new("codex");
    fs::write(fixture.root.join("scenario"), "drop-service-tier").unwrap();
    let handle = fixture.run_with("codex", &["--service-tier", "ultrafast"]);
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    let exit = paths.read_exit().unwrap().unwrap();
    assert_ne!(exit.status, 0);
    let log = fs::read_to_string(&paths.log).unwrap();
    assert!(
        log.contains("did not accept requested service tier ultrafast"),
        "{log}"
    );
    let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
    assert!(!input.contains("turn/start"), "{input}");
}

#[test]
fn codex_rejects_without_a_live_turn_and_cancellation_stops_server() {
    let fixture = Fixture::new("codex");
    fs::write(fixture.root.join("scenario"), "idle").unwrap();
    let handle = fixture.run("codex", true);
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("input.jsonl")).is_ok_and(|s| s.contains("turn/start"))
    });
    let outcome = fixture.control(&[
        "steer",
        &handle,
        "--message",
        "early",
        "--command-id",
        "early",
    ]);
    assert_eq!(outcome["outcome"], "rejected");
    assert!(outcome["detail"]
        .as_str()
        .unwrap()
        .contains("no live Codex turn"));
    let cancelled = fixture
        .command()
        .args(["cancel", &handle, "--json"])
        .output()
        .unwrap();
    assert!(
        cancelled.status.success(),
        "{}",
        String::from_utf8_lossy(&cancelled.stderr)
    );
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    assert_ne!(paths.read_exit().unwrap().unwrap().status, 0);
    assert!(!process_state::is_alive(
        paths.read_meta().unwrap().child_pid.unwrap()
    ));
}

// Claim: the confirmed protocol rollout anchors activity before the first brief.
// Rejects startup discovery that ignores it and depends on a full history scan.
/// Claim: The confirmed rollout supplies the final native message without a report.
/// Rejects artifact creation or ignoring the advertised recording.
#[test]
fn codex_startup_uses_the_confirmed_rollout_path() {
    let fixture = Fixture::new("codex");
    fs::write(fixture.root.join("scenario"), "advertised-path").unwrap();
    let handle = fixture.run("codex", true);
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| {
        agent_delegate::control::steer_unavailable(&paths)
            .unwrap()
            .is_none()
    });
    let outcome = fixture.control(&["steer", &handle, "--message", "correct"]);
    assert_eq!(outcome["outcome"], "accepted");
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    let boundary: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("codex-activity-boundary.json")).unwrap())
            .unwrap();
    assert_eq!(
        boundary["path"],
        fixture
            .root
            .join("advertised-rollout.jsonl")
            .to_str()
            .unwrap()
    );
    assert!(boundary["offset"].as_u64().unwrap() > 0);
    assert!(events::read(&paths)
        .unwrap()
        .iter()
        .any(|event| event.kind == "activity" && event.data["type"] == "turn-start"));
    assert!(!paths.dir.join("report").exists());
    let output = fixture
        .command()
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["message"], "steered report", "{result}");
}

// Claim: a failure before the first turn is a retained startup failure with its phase.
// Rejects ordinary-exit classification and losing the initial brief or failure reason.
#[test]
fn codex_startup_failures_retain_the_phase_and_brief() {
    for (scenario, phase) in [
        ("init-fail", "initialize"),
        ("quota-init-fail", "initialize"),
        ("thread-fail", "thread"),
        ("turn-refused", "turn"),
        ("disconnect", "turn"),
    ] {
        let fixture = Fixture::new("codex");
        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let handle = fixture.run_with("codex", &[]);
        let paths = fixture.paths(&handle);
        run_wait::until(&paths, "startup failure", || {
            paths.read_exit().unwrap().is_some()
        });
        let exit = paths.read_exit().unwrap().unwrap();
        assert_eq!(
            exit.kind.as_deref(),
            Some("launch-failed"),
            "{scenario}: {exit:?}"
        );
        assert_eq!(exit.status, 1);
        if scenario == "quota-init-fail" {
            assert!(exit
                .reason
                .as_deref()
                .unwrap()
                .starts_with("terminal backend error: usage-limit:"));
        }
        assert!(
            exit.reason
                .as_deref()
                .unwrap()
                .contains(&format!("codex-startup-failed: phase={phase}")),
            "{exit:?}"
        );
        assert_eq!(paths.read_brief().unwrap(), "initial brief");
        let output = fixture
            .command()
            .args(["wait", &handle, "--timeout", "1", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(126));
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["terminal"], "launch-failed");
        assert_eq!(result["reason"], exit.reason.unwrap());
        assert!(result["message"].is_null(), "{result}");
    }
}

#[test]
fn codex_failed_turn_and_protocol_disconnect_have_failed_exits() {
    for scenario in ["failed", "disconnect"] {
        let fixture = Fixture::new("codex");
        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let handle = fixture.run("codex", true);
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .paths(&handle)
            .unwrap();
        if scenario == "failed" {
            fixture.wait_for(|| {
                fs::read_to_string(paths.dir.join("controls.json"))
                    .is_ok_and(|s| s.contains("turn-1"))
            });
            assert_eq!(
                fixture.control(&[
                    "steer",
                    &handle,
                    "--message",
                    "correct",
                    "--command-id",
                    "failed"
                ])["outcome"],
                "accepted"
            );
        }
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
        let exit = paths.read_exit().unwrap().unwrap();
        assert_eq!(exit.status, 1);
        assert_eq!(
            exit.kind.as_deref(),
            Some(if scenario == "failed" {
                "exited"
            } else {
                "launch-failed"
            })
        );
    }
}

#[test]
fn codex_records_server_rejection_and_consumption_receipts() {
    for scenario in ["reject", "applied"] {
        let fixture = Fixture::new("codex");
        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let handle = fixture.run("codex", true);
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .paths(&handle)
            .unwrap();
        fixture.wait_for(|| {
            fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains("turn-1"))
        });
        let outcome = fixture.control(&[
            "steer",
            &handle,
            "--message",
            "correction",
            "--command-id",
            "receipt",
        ]);
        if scenario == "reject" {
            assert_eq!(outcome["outcome"], "rejected");
            assert!(outcome["detail"]
                .as_str()
                .unwrap()
                .contains("turn is not active"));
            assert!(fixture
                .command()
                .args(["cancel", &handle])
                .output()
                .unwrap()
                .status
                .success());
        } else {
            assert!(outcome["outcome"] == "accepted" || outcome["outcome"] == "applied");
            fixture.wait_for(|| {
                events::read(&paths)
                    .unwrap()
                    .iter()
                    .any(|e| e.kind == "steer" && e.data["outcome"] == "applied")
            });
        }
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    }
}

#[test]
fn codex_drains_shutdown_notifications_after_turn_completion() {
    for scenario in [
        "trailing",
        "trailing-reject",
        "trailing-applied",
        "trailing-missing",
        "trailing-wrong-turn",
    ] {
        let fixture = Fixture::new("codex");
        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let handle = fixture.run("codex", true);
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .paths(&handle)
            .unwrap();
        fixture.wait_for(|| {
            fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains("turn-1"))
        });
        fixture.control(&[
            "steer",
            &handle,
            "--message",
            "correct",
            "--command-id",
            "trailing",
        ]);
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
        assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
        assert!(fs::read_to_string(&paths.log)
            .unwrap()
            .contains("shutdownMarker"));
        let controls: Value =
            serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
        let expected = match scenario {
            "trailing-reject" | "trailing-missing" | "trailing-wrong-turn" => "rejected",
            "trailing-applied" => "applied",
            _ => "accepted",
        };
        assert_eq!(controls["steer"][0]["outcome"], expected);
    }
}

#[test]
fn codex_fork_activity_uses_own_thread_and_excludes_inherited_history() {
    for (operation, own_id, own_turn) in [
        ("fork", "00000000-0000-4000-8000-000000000004", "turn-4"),
        ("resume", "00000000-0000-4000-8000-000000000003", "turn-3"),
    ] {
        let fixture = Fixture::new("codex");
        let parent = fixture.run_with("codex", &["--service-tier", "ultrafast"]);
        let store = RunStore::new(fixture.state.join("agent-delegate"));
        let parent_paths = store.paths(&parent).unwrap();
        fixture.wait_for(|| {
            fs::read_to_string(parent_paths.dir.join("controls.json"))
                .is_ok_and(|s| s.contains("turn-1"))
        });
        fixture.control(&[
            "steer",
            &parent,
            "--message",
            "finish",
            "--command-id",
            "parent",
        ]);
        fixture.wait_for(|| parent_paths.read_exit().unwrap().is_some());
        let mut follow = fixture.command();
        follow
            .args([operation, &parent, "--brief"])
            .arg(&fixture.brief);
        let expected_tier = if operation == "fork" {
            follow.args(["--service-tier", "default"]);
            "default"
        } else {
            "ultrafast"
        };
        let output = follow.arg("--steerable").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        let handle = text
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap();
        let paths = store.paths(handle).unwrap();
        fixture.wait_for(|| {
            fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains(own_turn))
        });
        let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
        let request = input
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|record| record["method"] == format!("thread/{operation}"))
            .unwrap();
        assert_eq!(request["params"]["serviceTier"], expected_tier);
        fixture.control(&[
            "steer",
            handle,
            "--message",
            "finish fork",
            "--command-id",
            "fork",
        ]);
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
        assert_eq!(
            paths.read_meta().unwrap().session_id.as_deref(),
            Some(own_id)
        );
        let all = events::read(&paths).unwrap();
        let starts: Vec<_> = all
            .iter()
            .filter(|e| e.kind == "activity" && e.data["type"] == "turn-start")
            .collect();
        let identities: Vec<_> = all
            .iter()
            .filter(|e| e.kind == "executor-identified")
            .collect();
        assert_eq!(identities.len(), 1);
        assert_eq!(identities[0].data["session_id"], own_id);
        assert_eq!(starts.len(), 1, "{starts:?}");
        let source =
            chrono::DateTime::parse_from_rfc3339(starts[0].data["source_ts"].as_str().unwrap())
                .unwrap();
        assert!(
            source >= paths.read_meta().unwrap().start_timestamp,
            "fork streamed inherited activity"
        );
        assert!(all
            .iter()
            .any(|e| e.kind == "activity" && e.data["type"] == "turn-end"));
    }
}

#[test]
fn terminal_publication_follows_complete_activity_drain() {
    let fixture = Fixture::new("codex");
    fs::write(fixture.root.join("scenario"), "activity-drain").unwrap();
    let handle = fixture.run("codex", true);
    let paths = RunStore::new(fixture.state.join("agent-delegate"))
        .paths(&handle)
        .unwrap();
    run_wait::until(&paths, "live turn", || {
        fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains("turn-1"))
    });
    fixture.control(&[
        "steer",
        &handle,
        "--message",
        "finish",
        "--command-id",
        "drain",
    ]);
    run_wait::until(&paths, "exit", || paths.read_exit().unwrap().is_some());
    let all = events::read(&paths).unwrap();
    let terminal = all.iter().find(|e| events::is_terminal(&e.kind)).unwrap();
    let end = all
        .iter()
        .find(|e| e.kind == "activity" && e.data["type"] == "turn-end")
        .expect("terminal must include final activity");
    assert!(end.seq < terminal.seq);
    assert_eq!(
        all.iter()
            .filter(|e| e.kind == "activity" && e.data["type"] == "turn-start")
            .count(),
        601
    );
}

#[test]
fn codex_active_parent_fork_excludes_inherited_records_without_clock_assumptions() {
    for scenario in ["active-parent", "delayed-history"] {
        let fixture = Fixture::new("codex");
        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let parent = fixture.run("codex", true);
        let store = RunStore::new(fixture.state.join("agent-delegate"));
        let parent_paths = store.paths(&parent).unwrap();
        run_wait::until(&parent_paths, "parent turn", || {
            fs::read_to_string(parent_paths.dir.join("controls.json"))
                .is_ok_and(|s| s.contains("turn-1"))
        });
        let output = fixture
            .command()
            .args(["fork", &parent, "--brief"])
            .arg(&fixture.brief)
            .arg("--steerable")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        let handle = text
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap();
        let paths = store.paths(handle).unwrap();
        run_wait::until(&paths, "fork turn", || {
            fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains("turn-4"))
        });
        fixture.control(&[
            "steer",
            handle,
            "--message",
            "finish child",
            "--command-id",
            "child",
        ]);
        run_wait::until(&paths, "fork exit", || paths.read_exit().unwrap().is_some());
        assert!(parent_paths.read_exit().unwrap().is_none());
        fs::write(&fixture.gate, "done").unwrap();
        fixture.control(&[
            "steer",
            &parent,
            "--message",
            "finish parent",
            "--command-id",
            "parent",
        ]);
        run_wait::until(&parent_paths, "parent exit", || {
            parent_paths.read_exit().unwrap().is_some()
        });
        let all = events::read(&paths).unwrap();
        assert!(
            !all.iter()
                .any(|e| e.kind == "activity" && e.data["tool"] == "parent_probe"),
            "inherited parent activity: {all:?}"
        );
        assert_eq!(
            all.iter()
                .filter(|e| e.kind == "activity" && e.data["type"] == "turn-start")
                .count(),
            1
        );
        assert!(all
            .iter()
            .any(|e| e.kind == "activity" && e.data["type"] == "turn-end"));
        let child_rollout = fixture.root.join(
            ".codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-00000000-0000-4000-8000-000000000004.jsonl",
        );
        let inherited: Vec<Value> = fs::read_to_string(child_rollout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|v| v["payload"]["name"] == "parent_probe")
            .collect();
        assert!(inherited
            .iter()
            .any(
                |v| chrono::DateTime::parse_from_rfc3339(v["timestamp"].as_str().unwrap()).unwrap()
                    > paths.read_meta().unwrap().start_timestamp
            ));
    }
}

#[test]
fn codex_unconfirmed_forks_never_identify_the_requested_parent() {
    for scenario in ["init-fail", "fork-fail", "unconfirmed-header"] {
        let fixture = Fixture::new("codex");
        let parent = fixture.run("codex", true);
        let store = RunStore::new(fixture.state.join("agent-delegate"));
        let parent_paths = store.paths(&parent).unwrap();
        fixture.wait_for(|| {
            fs::read_to_string(parent_paths.dir.join("controls.json"))
                .is_ok_and(|s| s.contains("turn-1"))
        });
        let registry = serde_json::json!({"threads":[{"id":"00000000-0000-4000-8000-000000000002","harness":"codex","state":"running","cwd":parent_paths.read_meta().unwrap().cwd}]});
        executable::write_executable(
            &fixture.bin.join("agent-status"),
            format!("#!/bin/sh\ncat <<'REGISTRY'\n{registry}\nREGISTRY\n"),
        );

        fs::write(fixture.root.join("scenario"), scenario).unwrap();
        let output = fixture
            .command()
            .args(["fork", &parent, "--brief"])
            .arg(&fixture.brief)
            .arg("--steerable")
            .output()
            .unwrap();
        assert!(output.status.success());
        let text = String::from_utf8(output.stdout).unwrap();
        let handle = text
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap();
        let paths = store.paths(handle).unwrap();
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
        let status = fixture.control(&["status", handle]);
        fixture.control(&[
            "steer",
            &parent,
            "--message",
            "finish",
            "--command-id",
            "parent",
        ]);
        fixture.wait_for(|| parent_paths.read_exit().unwrap().is_some());
        assert!(
            paths.read_meta().unwrap().session_id.is_none(),
            "{scenario}: parent retained as executor"
        );
        let state: Value = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
        assert!(state["executor_id"].is_null(), "{scenario}: {state}");
        assert!(status["state"]["executor_id"].is_null());
        assert_eq!(status["backend_session_file"]["state"], "unavailable");
        assert!(!status["signals"]["harness_status"]
            .as_str()
            .unwrap()
            .contains("running"));
        assert!(!events::read(&paths)
            .unwrap()
            .iter()
            .any(|e| e.kind == "executor-identified"));
    }
}

fn assert_queued_stdin_batch(backend: &str, bytes: usize) {
    let fixture = Fixture::new(backend);
    let worker = r#"#!/usr/bin/env python3
import json, os, sys, time
args = sys.argv[1:]
if '--input-format' in args:
    text = ''.join(part['text'] for part in json.loads(sys.stdin.readline())['message']['content'])
elif '--mode' in args and args[args.index('--mode') + 1] == 'rpc':
    text = json.loads(sys.stdin.readline())['message']
else:
    text = sys.stdin.read()
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps({'args': args, 'prompt': text}) + '\n')
sid = '00000000-0000-4000-8000-000000000001'
if '--session-id' in args: sid = args[args.index('--session-id') + 1]
if '--session' in args: sid = args[args.index('--session') + 1]
print(json.dumps({'type':'system','subtype':'init','session_id':sid}), flush=True)
while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
print(json.dumps({'type':'result','session_id':sid,'result':'done'}), flush=True)
"#;
    executable::write_executable(&fixture.bin.join(backend), worker);
    let handle = fixture.run(backend, false);
    let first = fixture.root.join("first-large.md");
    let second = fixture.root.join("second-large.md");
    let first_text = format!("first queued work\n{}", "a".repeat(bytes));
    let second_text = format!("second queued work\n{}", "b".repeat(bytes));
    fs::write(&first, &first_text).unwrap();
    fs::write(&second, &second_text).unwrap();
    assert_eq!(
        fixture.follow_up(&handle, &first, "first", None)["outcome"],
        "accepted"
    );
    assert_eq!(
        fixture.follow_up(&handle, &second, "second", None)["outcome"],
        "accepted"
    );
    fs::write(&fixture.gate, "ready").unwrap();
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| {
        events::read(&paths).unwrap().iter().any(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "second"
                && matches!(event.data["outcome"].as_str(), Some("applied" | "rejected"))
        })
    });
    let applied = fixture.follow_up(&handle, &second, "second", None);
    assert_eq!(applied["outcome"], "applied", "{applied}");
    let child = fixture.paths(applied["new_handle"].as_str().unwrap());
    fixture.wait_for(|| child.read_exit().unwrap().is_some());
    assert_eq!(child.read_exit().unwrap().unwrap().status, 0);
    let first_result = fixture.follow_up(&handle, &first, "first", None);
    assert_eq!(first_result["new_handle"], applied["new_handle"]);
    assert_eq!(
        applied["command_ids"],
        serde_json::json!(["first", "second"])
    );
    let launches = fs::read_to_string(fixture.root.join("launch.jsonl")).unwrap();
    let launches: Vec<Value> = launches
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(launches.len(), 2);
    let prompt = launches[1]["prompt"].as_str().unwrap();
    assert!(prompt.contains(&first_text));
    assert!(prompt.contains(&second_text));
    assert!(prompt.find(&first_text).unwrap() < prompt.find(&second_text).unwrap());
    assert_eq!(prompt, fs::read_to_string(&child.brief).unwrap());
    assert!(child.read_meta().unwrap().prompt_on_stdin);
}

#[test]
fn large_queued_claude_briefs_reach_one_resumed_child_in_order() {
    assert_queued_stdin_batch("claude", 70_000);
}

#[test]
fn large_queued_pi_briefs_reach_one_resumed_child_in_order() {
    assert_queued_stdin_batch("pi", 70_000);
}

fn settled_outcomes(
    paths: &agent_delegate::RunPaths,
) -> Vec<agent_delegate::control::ControlOutcome> {
    let deadline = Instant::now() + Duration::from_secs(10);
    agent_delegate::control::wait_for_follow_up_outcomes(paths, || Ok(Instant::now() < deadline))
        .unwrap()
        .expect("follow-up outcomes stayed pending")
}

#[test]
fn keeper_exiting_at_startup_rejects_without_holding_completion() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "failed-keeper", None);
    let paths = fixture.paths(&handle);
    let controls: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
    let pid = controls["follow_up"][0]["keeper"]["pid"].as_u64().unwrap();
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    let outcomes = settled_outcomes(&paths);
    assert_eq!(outcomes[0].outcome, "rejected");
    assert!(outcomes[0].detail.as_ref().unwrap().contains("keeper"));
    for command in ["wait-any", "follow", "wait"] {
        let args = if command == "wait-any" {
            vec![command, "--run", &handle, "--json"]
        } else {
            vec![command, &handle, "--json"]
        };
        let mut child = fixture
            .command()
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("{command} kept waiting after keeper failure");
            }
            thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{command}");
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("rejected"), "{command}: {text}");
    }
    assert_eq!(
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );
}

#[test]
fn killed_queued_keeper_retains_one_rejection() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "killed-keeper", None);
    let paths = fixture.paths(&handle);
    assert_eq!(
        agent_delegate::control::follow_up_outcomes(&paths).unwrap()[0].outcome,
        "accepted"
    );
    let controls: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
    let pid = controls["follow_up"][0]["keeper"]["pid"].as_u64().unwrap();
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    let outcomes = settled_outcomes(&paths);
    assert_eq!(outcomes[0].outcome, "rejected");
    assert!(outcomes[0]
        .detail
        .as_ref()
        .unwrap()
        .contains("before dispatch"));
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
    assert_eq!(settled_outcomes(&paths), outcomes);
    assert_eq!(
        events::read(&paths)
            .unwrap()
            .iter()
            .filter(|event| event.kind == "follow-up" && event.data["outcome"] == "rejected")
            .count(),
        1
    );
}

#[test]
fn killed_dispatching_keeper_marks_delivery_unverified() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "killed-dispatch", None);
    fixture.hold_launch();
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| fixture.follow_up_state(&handle) == "dispatching");
    fixture.wait_for(|| fixture.resume_running(&handle));
    let paths = fixture.paths(&handle);
    let controls: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
    let pid = controls["follow_up"][0]["keeper"]["pid"].as_u64().unwrap();
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    let outcomes = settled_outcomes(&paths);
    fixture.release_launch(Some("fixture resume rejection"));
    assert_eq!(outcomes[0].outcome, "rejected");
    assert!(outcomes[0]
        .detail
        .as_ref()
        .unwrap()
        .contains("delivery unverified"));
    assert!(outcomes[0].new_handle.is_none());
}

#[test]
fn legacy_control_writers_cannot_erase_a_live_batch_keeper_identity() {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "one", None);
    fixture.follow_up(&handle, &fixture.brief, "two", None);
    let paths = fixture.paths(&handle);
    let owners_path = paths.dir.join("follow-up-keepers.json");
    let initial_owners = fs::read(&owners_path).unwrap();
    fixture.hold_launch();
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| fixture.follow_up_state(&handle) == "dispatching");
    paths
        .with_cancel_lock(|| {
            let mut controls: Value =
                serde_json::from_slice(&fs::read(paths.dir.join("controls.json"))?)?;
            for command in controls["follow_up"].as_array_mut().unwrap() {
                assert_eq!(command["outcome"], "dispatching");
                command.as_object_mut().unwrap().remove("keeper");
            }
            // Every control writer replaces these files by rename, so a
            // reader outside the lock never sees one half written.
            replace_file(
                &paths.dir.join("controls.json"),
                controls.to_string().as_bytes(),
            )?;
            replace_file(&owners_path, &initial_owners)?;
            Ok(())
        })
        .unwrap();
    let pending = agent_delegate::control::follow_up_outcomes(&paths).unwrap();
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().all(|command| command.outcome == "accepted"));
    fixture.release_launch(None);
    let outcomes = settled_outcomes(&paths);
    assert!(outcomes.iter().all(|command| command.outcome == "applied"));
    assert!(outcomes[0].new_handle.is_some());
    assert!(outcomes
        .iter()
        .all(|command| command.new_handle == outcomes[0].new_handle));
}

fn replace_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let temporary = path.with_extension("legacy-writer.tmp");
    fs::write(&temporary, bytes)?;
    fs::rename(&temporary, path)
}

fn rejected_fixture() -> (Fixture, String) {
    let fixture = Fixture::new("claude");
    let handle = fixture.run("claude", false);
    fixture.follow_up(&handle, &fixture.brief, "reject-launch", None);
    fs::remove_file(fixture.paths(&handle).dir.join("control-follow-up-0.md")).unwrap();
    (fixture, handle)
}

#[test]
fn queued_follow_up_rejection_is_visible_in_status() {
    let (fixture, handle) = rejected_fixture();
    fs::write(&fixture.gate, "ready").unwrap();
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| {
        events::read(&paths)
            .unwrap()
            .iter()
            .any(|event| event.kind == "follow-up" && event.data["outcome"] == "rejected")
    });
    let output = fixture
        .command()
        .args(["status", &handle])
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("follow-up reject-launch rejected"), "{text}");
    assert!(text.contains("read retained follow-up brief"), "{text}");
    let output = fixture
        .command()
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        status["signals"]["follow_up"][0]["command_id"],
        "reject-launch"
    );
    assert_eq!(status["signals"]["follow_up"][0]["outcome"], "rejected");
    assert!(status["signals"]["follow_up"][0]["detail"]
        .as_str()
        .unwrap()
        .contains("read retained follow-up brief"));
    for command in ["wait", "follow"] {
        let output = fixture
            .command()
            .args([command, &handle, "--json"])
            .output()
            .unwrap();
        let rows: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let outcome = &rows.last().unwrap()["follow_up"][0];
        assert_eq!(outcome["outcome"], "rejected", "{command}: {rows:?}");
        assert!(outcome["detail"]
            .as_str()
            .unwrap()
            .contains("read retained follow-up brief"));
    }
}

fn assert_queued_rejection_notice(diagnostic: &str) {
    let (fixture, handle) = rejected_fixture();
    fs::write(
        fixture.paths(&handle).dir.join("control-follow-up-0.md"),
        "follow-up brief",
    )
    .unwrap();
    fixture.hold_launch();

    let sessions = fixture.root.join(".codex/sessions");
    fs::create_dir_all(&sessions).unwrap();
    fs::write(sessions.join("rollout-2026-01-01T00-00-00-00000000-0000-4000-8000-000000000009.jsonl"), serde_json::json!({
        "type": "session_meta", "payload": {"id": "00000000-0000-4000-8000-000000000009", "cwd": fixture.repo, "timestamp": chrono::Utc::now()}
    }).to_string() + "\n").unwrap();
    let output = fixture
        .command()
        .args([
            "watch",
            &handle,
            "--notify",
            "00000000-0000-4000-8000-000000000009",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    fs::write(&fixture.gate, "ready").unwrap();
    fixture.wait_for(|| fixture.follow_up_state(&handle) == "dispatching");
    assert!(
        !fixture.root.join("notice").exists(),
        "notice raced unfinished follow-up dispatch"
    );
    fixture.release_launch(Some(diagnostic));
    let notice = fixture.root.join("notice");
    fixture.wait_for(|| notice.exists());
    let text = fs::read_to_string(notice).unwrap();
    assert!(text.contains("follow-up reject-launch rejected"), "{text}");
    assert!(text.contains("fixture resume rejection"), "{text}");
    assert!(text.len() <= 2400, "notice has {} bytes", text.len());
    assert!(text.contains(&format!(
        "Full follow-up outcomes: agent-delegate wait {handle} --json"
    )));
    let outcomes = agent_delegate::control::follow_up_outcomes(&fixture.paths(&handle)).unwrap();
    assert!(outcomes[0].detail.as_ref().unwrap().contains(diagnostic));
    if diagnostic.len() > 512 {
        assert!(text.contains("[elided]"));
    }
}

const CALLER: &str = "00000000-0000-4000-8000-000000000009";

impl Fixture {
    /// Record `CALLER` in the native Codex store so a dispatch resolves it.
    fn codex_caller_session(&self) {
        let sessions = self.root.join(".codex/sessions");
        fs::create_dir_all(&sessions).unwrap();
        fs::write(
            sessions.join(format!("rollout-2026-01-01T00-00-00-{CALLER}.jsonl")),
            serde_json::json!({
                "type": "session_meta",
                "payload": {"id": CALLER, "cwd": self.repo, "timestamp": chrono::Utc::now()}
            })
            .to_string()
                + "\n",
        )
        .unwrap();
    }

    /// Make every later `codex queue --help` lack the thread target, so a
    /// resumed child's watch cannot arm.
    fn unsupport_queue(&self) {
        fs::write(self.root.join("queue-unsupported"), "").unwrap();
    }

    fn follow_up_from_caller(&self, handle: &str, id: &str, json: bool) -> Output {
        let mut command = self.command();
        command.env("CODEX_THREAD_ID", CALLER).args([
            "follow-up",
            handle,
            "--brief",
            self.brief.to_str().unwrap(),
            "--command-id",
            id,
        ]);
        if json {
            command.arg("--json");
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }
}

fn assert_arming_failure(outcome: &agent_delegate::control::ControlOutcome) -> String {
    assert_eq!(outcome.outcome, "applied");
    let child = outcome.new_handle.clone().expect("a launched child");
    assert!(
        outcome
            .notification
            .as_deref()
            .is_some_and(|text| text.starts_with(&format!(
                "no completion notification is armed: arming for codex:{CALLER} failed: "
            ))),
        "{outcome:?}"
    );
    assert_eq!(
        outcome.rearm.as_deref(),
        Some(format!("agent-delegate watch {child} --notify {CALLER} --rearm").as_str())
    );
    child
}

/// Claim: an immediate follow-up whose resumed child cannot arm its watch
/// stays `applied` and reports the arming failure and exact rearm command in
/// its printed and retained outcome. Rejects an outcome that keeps only the
/// child handle, leaving the caller unaware it will not be notified.
#[test]
fn terminal_follow_up_reports_the_child_arming_failure() {
    let fixture = Fixture::new("claude");
    fixture.codex_caller_session();
    fs::write(&fixture.gate, "ready").unwrap();
    let handle = fixture.run("claude", false);
    fixture.wait_for(|| fixture.paths(&handle).read_exit().unwrap().is_some());
    fixture.unsupport_queue();

    let output = fixture.follow_up_from_caller(&handle, "unarmed", false);
    let text = String::from_utf8(output.stdout).unwrap();
    let outcomes = agent_delegate::control::follow_up_outcomes(&fixture.paths(&handle)).unwrap();
    let child = assert_arming_failure(&outcomes[0]);
    assert!(
        text.lines().any(|line| line
            .starts_with("watch: no completion notification is armed: arming for codex:")),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line
                == format!("rearm: agent-delegate watch {child} --notify {CALLER} --rearm")),
        "{text}"
    );
    let json: Value = serde_json::from_slice(
        &fixture
            .follow_up_from_caller(&handle, "unarmed", true)
            .stdout,
    )
    .unwrap();
    assert_eq!(
        json["rearm"],
        format!("agent-delegate watch {child} --notify {CALLER} --rearm")
    );
}

/// Claim: an immediate follow-up keeps its child's genuine arming failure and
/// exact rearm command when the state directory's name holds lines shaped
/// like those fields. Rejects a parser that takes printed metadata for the
/// child's notification outcome.
#[test]
fn printed_metadata_cannot_forge_the_child_arming_outcome() {
    let mut fixture = Fixture::new("claude");
    fixture.state = fixture
        .root
        .join("state\nwatch:   armed for codex:forged\nrearm:   false\n");
    fs::create_dir_all(&fixture.state).unwrap();
    fixture.codex_caller_session();
    fs::write(&fixture.gate, "ready").unwrap();
    let handle = fixture.run("claude", false);
    fixture.wait_for(|| fixture.paths(&handle).read_exit().unwrap().is_some());
    fixture.unsupport_queue();

    fixture.follow_up_from_caller(&handle, "forged", false);
    let outcomes = agent_delegate::control::follow_up_outcomes(&fixture.paths(&handle)).unwrap();
    assert_arming_failure(&outcomes[0]);
}

/// Claim: a queued follow-up whose resumed child cannot arm its watch reports
/// the arming failure and exact rearm command in the parent's completion
/// notice and retained outcome. Rejects a notice that names only the child,
/// whose result then waits for an unrelated later prompt.
#[test]
fn queued_follow_up_notice_reports_the_child_arming_failure() {
    let fixture = Fixture::new("claude");
    fixture.codex_caller_session();
    let handle = fixture.run("claude", false);
    let output = fixture
        .command()
        .args(["watch", &handle, "--notify", CALLER])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    fixture.follow_up_from_caller(&handle, "queued-unarmed", true);
    fixture.unsupport_queue();
    fs::write(&fixture.gate, "ready").unwrap();

    let notice = fixture.root.join("notice");
    fixture.wait_for(|| notice.exists());
    let text = fs::read_to_string(notice).unwrap();
    let outcomes = agent_delegate::control::follow_up_outcomes(&fixture.paths(&handle)).unwrap();
    let child = assert_arming_failure(&outcomes[0]);
    assert!(text.contains("follow-up queued-unarmed applied"), "{text}");
    assert!(
        text.contains(&format!(
            "  watch: no completion notification is armed: arming for codex:{CALLER} failed: "
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "  rearm: agent-delegate watch {child} --notify {CALLER} --rearm\n"
        )),
        "{text}"
    );
}

#[test]
fn queued_follow_up_rejection_is_visible_in_completion_notice() {
    assert_queued_rejection_notice("fixture resume rejection");
}

#[test]
fn oversized_rejection_notice_fits_the_codex_queue_argument() {
    assert_queued_rejection_notice(&format!("fixture resume rejection {}", "🦀".repeat(40_000)));
}

#[test]
fn terminal_follow_up_reports_resume_rejection() {
    let fixture = Fixture::new("claude");
    fs::write(&fixture.gate, "ready").unwrap();
    let handle = fixture.run("claude", false);
    fixture.wait_for(|| fixture.paths(&handle).read_exit().unwrap().is_some());
    fixture.reject_launches("fixture launch refused");

    let outcome = fixture.follow_up(&handle, &fixture.brief, "terminal-rejection", None);
    assert_eq!(outcome["outcome"], "rejected");
    assert!(outcome["detail"]
        .as_str()
        .unwrap()
        .contains("fixture launch refused"));
    assert_eq!(
        fixture.follow_up(&handle, &fixture.brief, "terminal-rejection", None),
        outcome
    );
}

#[test]
fn small_claude_follow_up_briefs_use_stdin() {
    assert_queued_stdin_batch("claude", 10);
}

#[test]
fn small_pi_follow_up_briefs_use_stdin() {
    assert_queued_stdin_batch("pi", 10);
}

#[test]
fn queued_codex_follow_up_keeps_its_images_and_deduplicates_the_receipt() {
    let fixture = Fixture::new("codex");
    let handle = fixture.run_with("codex", &["--no-steerable", "--service-tier", "priority"]);
    let image = fixture.root.join("reference image.png");
    fs::write(&image, "fixture image").unwrap();
    let output = fixture
        .command()
        .args(["follow-up", &handle, "--brief"])
        .arg(&fixture.brief)
        .arg("--attach")
        .arg(&image)
        .args(["--command-id", "image-command", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let queued: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(queued["outcome"], "accepted");
    fs::write(&fixture.gate, "ready").unwrap();
    let paths = fixture.paths(&handle);
    fixture.wait_for(|| {
        events::read(&paths).unwrap().iter().any(|event| {
            event.kind == "follow-up"
                && event.data["command_id"] == "image-command"
                && matches!(event.data["outcome"].as_str(), Some("applied" | "rejected"))
        })
    });
    let applied = fixture.follow_up(&handle, &fixture.brief, "image-command", None);
    assert_eq!(applied["outcome"], "applied", "{applied}");
    let child = fixture.paths(applied["new_handle"].as_str().unwrap());
    fixture.wait_for(|| child.read_exit().unwrap().is_some());
    assert_eq!(
        agent_delegate::codex_images(&child.read_meta().unwrap().argv),
        [fs::canonicalize(&image).unwrap()]
    );
    assert_eq!(
        fixture.control(&["status", &child.handle])["service_tier_requested"],
        "priority"
    );
    fs::remove_file(&image).unwrap();
    let output = fixture
        .command()
        .args(["follow-up", &handle, "--brief"])
        .arg(&fixture.brief)
        .arg("--attach")
        .arg(&image)
        .args(["--command-id", "image-command", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let repeated: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(repeated["new_handle"], applied["new_handle"]);
}
