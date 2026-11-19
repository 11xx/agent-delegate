#[path = "common/executable.rs"]
mod executable;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::{events, RunStore};
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    mode: &'static str,
}

impl Fixture {
    fn new(mode: &'static str) -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/daemon-tests-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::write(root.join("brief.md"), "Do the fixture task").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"codex\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &bin.join("codex"),
            r#"#!/usr/bin/env python3
import json, os, sys, time
mode = os.environ['DAEMON_FIXTURE_MODE']
thread_id = '11111111-1111-4111-8111-111111111111'
turn_id = 'turn-1'
assert sys.argv[1:3] == ['app-server', 'proxy'], sys.argv
def emit(v):
    print(json.dumps(v), flush=True)
def notice(method, **params):
    emit({'method':method,'params':dict(threadId=thread_id, **params)})
def done(status):
    notice('item/completed',turnId=turn_id,item={'type':'agentMessage','text':'fixture report'})
    notice('turn/completed',turn={'id':turn_id,'status':status,'items':[]})
for line in sys.stdin:
    q = json.loads(line)
    with open(os.environ['DAEMON_FIXTURE_REQUESTS'], 'a') as log: log.write(json.dumps(q)+'\n')
    method = q['method']
    if method == 'initialize': emit({'id':q['id'],'result':{'userAgent':'codex-fixture/1'}})
    elif method == 'thread/start':
        assert q['params']['threadSource'] == 'agent-delegate'
        tier = None if mode == 'drop-service-tier' else q['params'].get('serviceTier')
        emit({'id':q['id'],'result':{'thread':{'id':thread_id},'serviceTier':tier}})
    elif method == 'turn/start':
        assert q['params']['turnTrigger'] == 'delegation'
        assert q['params']['approvalPolicy'] if 'approvalPolicy' in q['params'] else True
        emit({'id':q['id'],'result':{'turn':{'id':turn_id,'status':'inProgress'}}})
        if mode != 'no-start-notification': notice('turn/started', turn={'id':turn_id,'status':'inProgress'})
        if mode == 'lost': sys.exit(0)
        if mode == 'unrelated':
            emit({'method':'turn/completed','params':{'threadId':'foreign','turn':{'id':turn_id,'status':'completed'}}})
            notice('turn/completed', turn={'id':'old-turn','status':'completed'})
        if mode not in ['held','silent','held-linger']:
            notice('item/agentMessage/delta',turnId=turn_id,delta='report')
            done('failed' if mode == 'failed' else 'completed')
    elif method == 'turn/interrupt':
        emit({'id':q['id'],'result':{}})
        done('interrupted')
    elif method == 'thread/archive':
        emit({'id':q['id'],'error':{'code':-1,'message':'fixture archive refused'}} if mode == 'archive-failed' else {'id':q['id'],'result':{}})
if mode == 'held-linger': time.sleep(30)
"#,
        );
        Self {
            root,
            bin,
            state,
            mode,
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
            .env("CODEX_HOME", self.state.join("codex"))
            .env("DAEMON_FIXTURE_MODE", self.mode)
            .env("DAEMON_FIXTURE_REQUESTS", self.root.join("requests.jsonl"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"));
        command
    }
    fn launch(&self) -> String {
        self.launch_with_timeout("90")
    }

    fn launch_with_timeout(&self, timeout: &str) -> String {
        self.launch_with_flags(&["--first-output-timeout", timeout])
    }

    fn launch_with_flags(&self, flags: &[&str]) -> String {
        let output = self
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--codex-daemon",
                "--repo",
            ])
            .arg(&self.root)
            .arg("--brief")
            .arg(self.root.join("brief.md"))
            .args(flags)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: ").map(str::to_owned))
            .unwrap()
    }
    fn wait(&self, handle: &str) -> Output {
        self.command()
            .args(["wait", handle, "--timeout", "15", "--json"])
            .output()
            .unwrap()
    }
    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }
    fn requests(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("requests.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Claim: A daemon turn ends successfully without a readable native recording or
/// report file. Rejects inventing a message or changing its real turn outcome.
#[test]
fn completion_uses_turn_evidence_and_archives_only_at_collection() {
    let fixture = Fixture::new("unrelated");
    let handle = fixture.launch_with_flags(&["--service-tier", "ultrafast"]);
    let paths = fixture.paths(&handle);
    let waited = fixture.wait(&handle);
    assert!(waited.status.success(), "{waited:?}");
    let meta = paths.read_meta().unwrap();
    let daemon = meta.codex_daemon.unwrap();
    assert_eq!(daemon.daemon_version.as_deref(), Some("codex-fixture/1"));
    assert_eq!(daemon.turn_ids, vec!["turn-1"]);
    assert_eq!(daemon.turn_status.as_deref(), Some("completed"));
    assert_eq!(daemon.archive_outcome.as_deref(), Some("archived"));
    assert!(!meta.memory.unwrap().applied);
    let log = events::read(&paths).unwrap();
    assert_eq!(log.iter().filter(|e| e.kind == "exited").count(), 1);
    let start = log.iter().find(|e| e.kind == "started").unwrap();
    assert!(start.data["process_group"].is_null());
    assert!(log.iter().any(|e| e.kind == "first-output"));
    let terminal = log.iter().find(|e| e.kind == "exited").unwrap();
    assert_eq!(terminal.data["status_source"], "codex-turn");
    assert!(terminal.data["native_exit_status"].is_null());
    assert!(!paths.dir.join("report").exists());
    let result: Value = serde_json::from_slice(&waited.stdout).unwrap();
    assert!(result["message"].is_null());
    assert_eq!(result["message_unreadable"]["state"], "missing");
    assert_eq!(result["status"], 0);
    let requests = fixture.requests();
    let start = requests
        .iter()
        .find(|r| r["method"] == "thread/start")
        .unwrap();
    assert_eq!(start["params"]["serviceTier"], "ultrafast");
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|r| r["method"] == "thread/archive")
            .count(),
        1
    );
    fixture.wait(&handle);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|r| r["method"] == "thread/archive")
            .count(),
        1
    );
}

/// Claim: The daemon refuses the launch when it cannot honor the requested tier.
/// Rejects starting a turn or treating a known refusal as executor loss.
#[test]
fn daemon_reports_a_dropped_service_tier_as_launch_failure() {
    let fixture = Fixture::new("drop-service-tier");
    let handle = fixture.launch_with_flags(&["--service-tier", "ultrafast"]);
    let output = fixture.wait(&handle);
    assert!(!output.status.success(), "{output:?}");
    let exit = fixture.paths(&handle).read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("launch-failed"));
    assert!(exit
        .reason
        .unwrap()
        .contains("did not accept requested service tier ultrafast"));
    assert!(!fixture
        .requests()
        .iter()
        .any(|r| r["method"] == "turn/start"));
    assert!(fixture
        .requests()
        .iter()
        .any(|r| r["method"] == "thread/archive"));
}

#[test]
fn disconnect_is_an_unknown_executor_outcome_without_retry() {
    let fixture = Fixture::new("lost");
    let handle = fixture.launch();
    let output = fixture.wait(&handle);
    assert_eq!(output.status.code(), Some(126), "{output:?}");
    let exit = fixture.paths(&handle).read_exit().unwrap().unwrap();
    assert_eq!(exit.kind.as_deref(), Some("executor-lost"));
    assert!(exit.reason.unwrap().contains("unknown"));
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|r| r["method"] == "thread/start")
            .count(),
        1
    );
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|r| r["method"] == "thread/archive")
            .count(),
        1
    );
    assert!(fixture
        .paths(&handle)
        .read_meta()
        .unwrap()
        .codex_daemon
        .unwrap()
        .turn_status
        .is_none());
}

#[test]
fn failed_turn_is_not_a_successful_proxy_exit() {
    let fixture = Fixture::new("failed");
    let handle = fixture.launch();
    let output = fixture.wait(&handle);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        fixture
            .paths(&handle)
            .read_meta()
            .unwrap()
            .codex_daemon
            .unwrap()
            .turn_status
            .as_deref(),
        Some("failed")
    );
}

#[test]
fn confirmed_turn_identity_survives_a_missing_start_notification() {
    let fixture = Fixture::new("no-start-notification");
    let handle = fixture.launch();
    assert!(fixture.wait(&handle).status.success());
    assert_eq!(
        fixture
            .paths(&handle)
            .read_meta()
            .unwrap()
            .codex_daemon
            .unwrap()
            .turn_ids,
        vec!["turn-1"]
    );
}

#[test]
fn initialization_is_not_output_and_a_notification_deadline_is_unknown() {
    let fixture = Fixture::new("silent");
    let handle = fixture.launch_with_timeout("1");
    let output = fixture.wait(&handle);
    assert_eq!(output.status.code(), Some(126), "{output:?}");
    let paths = fixture.paths(&handle);
    assert_eq!(
        paths.read_exit().unwrap().unwrap().kind.as_deref(),
        Some("executor-lost")
    );
    assert!(paths.read_meta().unwrap().first_artifact.is_none());
    assert!(!events::read(&paths)
        .unwrap()
        .iter()
        .any(|event| event.kind == "first-output"));
}

#[test]
fn failed_archival_remains_unconfirmed_without_implicit_retry() {
    let fixture = Fixture::new("archive-failed");
    let handle = fixture.launch();
    assert!(fixture.wait(&handle).status.success());
    assert_eq!(
        fixture
            .paths(&handle)
            .read_meta()
            .unwrap()
            .codex_daemon
            .unwrap()
            .archive_outcome
            .as_deref(),
        Some("unconfirmed")
    );
    assert!(fixture.wait(&handle).status.success());
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|record| record["method"] == "thread/archive")
            .count(),
        1
    );
}

#[test]
fn logical_cancel_waits_for_the_interrupted_notification() {
    let fixture = Fixture::new("held");
    let handle = fixture.launch();
    let output = fixture
        .command()
        .args([
            "cancel",
            &handle,
            "--command-id",
            "fixture-cancel",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let output = fixture.wait(&handle);
    assert_eq!(output.status.code(), Some(126), "{output:?}");
    assert_eq!(
        fixture
            .paths(&handle)
            .read_exit()
            .unwrap()
            .unwrap()
            .kind
            .as_deref(),
        Some("cancelled")
    );
    assert!(fixture
        .requests()
        .iter()
        .any(|r| r["method"] == "turn/interrupt"));
}

/// Admission readers preserve an unknown shared turn after supervisor loss.
/// Rejects describing a started daemon turn as a launch that never happened.
#[test]
fn supervisor_loss_is_unknown_even_while_the_proxy_survives() {
    let fixture = Fixture::new("held-linger");
    let handle = fixture.launch();
    let paths = fixture.paths(&handle);
    let deadline = Instant::now() + Duration::from_secs(10);
    let meta = loop {
        let meta = paths.read_meta().unwrap();
        if meta
            .codex_daemon
            .as_ref()
            .is_some_and(|daemon| !daemon.turn_ids.is_empty())
        {
            break meta;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    };
    let proxy = meta.codex_daemon.unwrap().proxy_pid.unwrap();
    assert!(process_state::is_alive(proxy));
    assert!(Command::new("kill")
        .args(["-KILL", &meta.supervisor_pid.unwrap().to_string()])
        .status()
        .unwrap()
        .success());
    while process_state::is_alive(meta.supervisor_pid.unwrap()) {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    let admission = fixture.command().arg("admission").output().unwrap();
    assert!(admission.status.success(), "{admission:?}");
    let premature = paths.read_exit_stored().unwrap();
    if premature.is_some() {
        let _ = Command::new("kill")
            .args(["-KILL", &proxy.to_string()])
            .status();
    }
    assert!(
        premature.is_none(),
        "admission reclassified a started shared turn: {premature:?}"
    );
    let exit = loop {
        if let Some(exit) = agent_delegate::reconcile_lost_executor(&paths).unwrap() {
            break exit;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(exit.kind.as_deref(), Some("executor-lost"));
    assert!(exit.reason.unwrap().contains("unknown"));
    assert!(process_state::is_alive(proxy));
    let _ = Command::new("kill")
        .args(["-KILL", &proxy.to_string()])
        .status();
}

#[test]
fn daemon_opt_in_refuses_other_backends_memory_budgets_and_attachments() {
    let fixture = Fixture::new("held");
    for extra in [
        vec!["--backend", "claude"],
        vec!["--backend", "codex", "--memory-max", "1G"],
        vec!["--backend", "codex", "--attach", "brief.md"],
    ] {
        let output = fixture
            .command()
            .args(["run", "--profile", "implement", "--codex-daemon", "--repo"])
            .arg(&fixture.root)
            .arg("--brief")
            .arg(fixture.root.join("brief.md"))
            .args(extra)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("--codex-daemon requires"));
    }
}
