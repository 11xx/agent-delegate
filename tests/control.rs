use agent_delegate::events;
use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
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
        let brief = root.join("brief.md");
        fs::write(&brief, "initial brief").unwrap();
        let gate = root.join("gate");
        let route = format!("{{\"backend\":\"{backend}\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"extract\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}}");
        fs::write(
            bin.join("agent-routing"),
            format!("#!/bin/sh\nprintf '%s\\n' '{route}'\n"),
        )
        .unwrap();
        let claude = r#"#!/usr/bin/env python3
import json, os, sys, time
args = sys.argv[1:]
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(args) + '\n')
if '--input-format' in args:
    first = json.loads(sys.stdin.readline())
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(first) + '\n')
    print(json.dumps({'type':'system','subtype':'init','session_id':'00000000-0000-4000-8000-000000000001'}), flush=True)
    second = json.loads(sys.stdin.readline())
    with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(second) + '\n')
    print(json.dumps({'type':'result','session_id':'00000000-0000-4000-8000-000000000001','result':'done'}), flush=True)
else:
    while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
    print(json.dumps({'type':'result','session_id':'00000000-0000-4000-8000-000000000001','result':'done'}), flush=True)
"#;
        let pi = r#"#!/usr/bin/env python3
import json, os, sys, datetime
args = sys.argv[1:]
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(args) + '\n')
sid = args[args.index('--session-id') + 1]
first = json.loads(sys.stdin.readline())
with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(first) + '\n')
second = json.loads(sys.stdin.readline())
with open(os.environ['FAKE_INPUT_LOG'], 'a') as f: f.write(json.dumps(second) + '\n')
slug = '--' + os.getcwd().strip('/').replace('/', '-') + '--'
directory = os.path.join(os.environ['HOME'], '.pi', 'agent', 'sessions', slug)
os.makedirs(directory, exist_ok=True)
with open(os.path.join(directory, 'fixture_' + sid + '.jsonl'), 'w') as f:
    f.write(json.dumps({'type':'message','timestamp':datetime.datetime.now(datetime.timezone.utc).isoformat(),'message':{'role':'user','content':[{'type':'text','text':second['message']}]}}) + '\n')
print(json.dumps({'type':'response','id':second['id'],'command':'steer','success':True}), flush=True)
print(json.dumps({'type':'agent_settled'}), flush=True)
"#;
        let codex = r#"#!/usr/bin/env python3
import json, os, sys, time, datetime, threading, shutil
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\n')
if 'app-server' not in sys.argv:
    while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
    print('session id: 00000000-0000-4000-8000-000000000002', flush=True)
    sys.exit(0)
def emit(v): print(json.dumps(v), flush=True)
scenario = open(os.environ['FAKE_SCENARIO']).read() if os.path.exists(os.environ['FAKE_SCENARIO']) else ''
directory = os.path.join(os.environ['CODEX_HOME'], 'sessions', '2026', '01', '01')
os.makedirs(directory, exist_ok=True)
rollout = os.path.join(directory, 'rollout-fixture-00000000-0000-4000-8000-000000000002.jsonl')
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
        if scenario == 'init-fail':
            emit({'id':r['id'],'error':{'code':-32600,'message':'initialization failed'}})
            sys.exit(0)
        if scenario == 'unconfirmed-header':
            print('session id: 00000000-0000-4000-8000-000000000002', flush=True)
            sys.exit(0)
        result = {}
    elif method in ['thread/start', 'thread/resume', 'thread/fork']:
        if method == 'thread/fork' and scenario == 'fork-fail':
            emit({'id':r['id'],'error':{'code':-32600,'message':'fork failed'}})
            sys.exit(0)
        sid = {'thread/start':'00000000-0000-4000-8000-000000000002', 'thread/resume':'00000000-0000-4000-8000-000000000003', 'thread/fork':'00000000-0000-4000-8000-000000000004'}[method]
        if method in ['thread/fork', 'thread/resume']:
            time.sleep(.4)
        rollout = os.path.join(directory, 'rollout-fixture-' + sid + '.jsonl')
        if method in ['thread/fork', 'thread/resume']:
            with open(rollout, 'w') as f: f.write(json.dumps({'type':'event_msg','payload':{'type':'task_started'},'timestamp':'2020-01-01T00:00:00Z'}) + '\n')
        if method == 'thread/fork' and scenario in ['active-parent', 'delayed-history']:
            parent_rollout = os.path.join(directory, 'rollout-fixture-' + r['params']['threadId'] + '.jsonl')
            if scenario == 'active-parent': shutil.copyfile(parent_rollout, rollout)
            else: os.unlink(rollout)
        tid = 'turn-1' if sid.endswith('002') else 'turn-' + sid[-1]
        result = {'thread':{'id':sid}}
    elif method == 'turn/start':
        if scenario == 'idle':
            while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
        if scenario == 'disconnect': sys.exit(0)
        if scenario == 'delayed-history' and sid.endswith('004'): shutil.copyfile(parent_rollout, rollout)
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
        fs::write(bin.join("claude"), claude).unwrap();
        fs::write(bin.join("pi"), pi).unwrap();
        fs::write(bin.join("codex"), codex).unwrap();
        for name in ["agent-routing", "claude", "pi", "codex"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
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
        ] {
            cmd.env_remove(name);
        }
        cmd
    }

    fn run(&self, backend: &str, steerable: bool) -> String {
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
        if steerable {
            cmd.arg("--steerable");
        }
        let output = cmd.output().unwrap();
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
            .into()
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

    fn wait_for(&self, mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out");
            thread::sleep(Duration::from_millis(20));
        }
    }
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
fn unsupported_backend_rejects_without_delivery() {
    let fixture = Fixture::new("codex");
    let handle = fixture.run("codex", false);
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
        let input = fs::read_to_string(fixture.root.join("input.jsonl")).unwrap();
        assert_eq!(input.matches(&marker).count(), 1);
        let paths = RunStore::new(fixture.state.join("agent-delegate"))
            .paths(&handle)
            .unwrap();
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
        let events = events::read(&paths).unwrap();
        assert!(events
            .iter()
            .any(|event| event.kind == "steer" && event.data["outcome"] == "accepted"));
        if backend == "pi" {
            fixture.wait_for(|| {
                events::read(&paths)
                    .unwrap()
                    .iter()
                    .any(|event| event.kind == "steer" && event.data["outcome"] == "applied")
            });
        }
    }
}

#[test]
fn queued_follow_up_replaces_and_launches_one_resume() {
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
    assert!(applied.data["new_handle"].as_str().is_some());
    assert!(events.iter().any(|event| event.kind == "follow-up"
        && event.data["command_id"] == "old"
        && event.data["outcome"] == "rejected"));
    fixture.wait_for(|| {
        fs::read_to_string(fixture.root.join("launch.jsonl"))
            .is_ok_and(|text| text.lines().count() == 2)
    });
    let launches = fs::read_to_string(fixture.root.join("launch.jsonl")).unwrap();
    assert_eq!(launches.lines().count(), 2);
    assert!(launches.contains("new follow-up"));
    assert!(!launches.contains("old follow-up"));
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

#[test]
fn fake_codex_app_server_delivers_mid_turn_and_retains_report() {
    let fixture = Fixture::new("codex");
    let handle = fixture.run("codex", true);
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
    assert_eq!(fs::read_to_string(&paths.report).unwrap(), "steered report");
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
            ".codex/sessions/2026/01/01/rollout-fixture-00000000-0000-4000-8000-000000000002.jsonl"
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
    assert!(!agent_delegate::is_process_alive(
        paths.read_meta().unwrap().child_pid.unwrap()
    ));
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
        assert_eq!(paths.read_exit().unwrap().unwrap().status, 1);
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
        let parent = fixture.run("codex", true);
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
        let output = fixture
            .command()
            .args([operation, &parent, "--brief"])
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
        fixture.wait_for(|| {
            fs::read_to_string(paths.dir.join("controls.json")).is_ok_and(|s| s.contains(own_turn))
        });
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
    fixture.wait_for(|| {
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
    fixture.wait_for(|| paths.read_exit().unwrap().is_some());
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
        fixture.wait_for(|| {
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
        fixture.wait_for(|| {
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
        fixture.wait_for(|| paths.read_exit().unwrap().is_some());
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
        fixture.wait_for(|| parent_paths.read_exit().unwrap().is_some());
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
            ".codex/sessions/2026/01/01/rollout-fixture-00000000-0000-4000-8000-000000000004.jsonl",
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
        fs::write(
            fixture.bin.join("agent-status"),
            format!("#!/bin/sh\ncat <<'REGISTRY'\n{registry}\nREGISTRY\n"),
        )
        .unwrap();
        fs::set_permissions(
            fixture.bin.join("agent-status"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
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
