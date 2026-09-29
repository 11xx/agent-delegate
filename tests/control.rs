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
import os, time
with open(os.environ['FAKE_LAUNCH_LOG'], 'a') as f: f.write('codex\n')
while not os.path.exists(os.environ['FAKE_GATE']): time.sleep(.02)
print('session id: 00000000-0000-4000-8000-000000000002', flush=True)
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
