#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const CONVERSATION_ID: &str = "4f7bfda6-e078-4c60-8b0d-15f76a97dc27";

struct Fixture {
    root: PathBuf,
    repo: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    gemini_home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/antigravity-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let repo = root.join("repo");
        let bin = root.join("bin");
        let state = root.join("state");
        let gemini_home = root.join("gemini-home");
        fs::create_dir_all(&repo).unwrap();
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&gemini_home).unwrap();
        executable::write_executable(&bin.join("systemctl"), "#!/bin/sh\nexit 1\n");
        executable::write_executable(&bin.join("agent-status"), "#!/bin/sh\nprintf '[]\\n'\n");
        executable::write_executable(
            &bin.join("agent-routing"),
            r#"#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
def opt(flag, default):
    return args[args.index(flag) + 1] if flag in args else default
if args[0] == "resolve":
    print(json.dumps({
        "backend": opt("--backend", "antigravity"),
        "effort": "high",
        "model": "fixture-model",
        "profile": args[1],
        "provider": "fixture-provider",
        "route_version": "fixture-v1",
        "stability": "stable",
    }))
elif args[0] == "routes":
    print(json.dumps({
        "schema": "agent-routing-routes/1",
        "route_version": "fixture-v1",
        "routes": [{
            "profile": "implement",
            "variant": None,
            "backend": "antigravity",
            "provider": "fixture-provider",
            "model": "fixture-model",
            "effort": "high",
            "stability": "stable",
            "default": True,
        }],
        "prohibited": [],
    }))
else:
    sys.exit(1)
"#,
        );
        Self {
            root,
            repo,
            bin,
            state,
            gemini_home,
        }
    }

    fn write_fake_agy(&self, body: &str) {
        executable::write_executable(&self.bin.join("agy"), body);
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        cmd.env(
            "PATH",
            format!("{}:{}", self.bin.display(), std::env::var("PATH").unwrap()),
        )
        .env("HOME", &self.root)
        .env("GEMINI_HOME", &self.gemini_home)
        .env("XDG_STATE_HOME", &self.state)
        .env("XDG_CONFIG_HOME", self.root.join("config"))
        .env("XDG_CACHE_HOME", self.root.join("cache"))
        .env("AGY_FIXTURE_ROOT", &self.root)
        .env_remove("AGY_ACP_FORCE_FILE_STORAGE")
        .env_remove("ANTIGRAVITY_APP_DATA_DIR")
        .env_remove("ANTIGRAVITY_CONVERSATION_ID")
        .env_remove("ANTIGRAVITY_TRAJECTORY_ID")
        .env_remove("ANTIGRAVITY_AGENT")
        .env_remove("ANTIGRAVITY_AGENTAPI_EXE")
        .env_remove("ANTIGRAVITY_CSRF_TOKEN")
        .env_remove("ANTIGRAVITY_LS_ADDRESS")
        .env_remove("ANTIGRAVITY_LS_VERSION")
        .env_remove("ANTIGRAVITY_PROJECT_ID")
        .env_remove("ANTIGRAVITY_SOURCE_METADATA")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("CODEX_THREAD_ID")
        .env_remove("PI_SESSION_ID")
        .env_remove("OPENCODE_SESSION")
        .env_remove("SSH_CONNECTION")
        .env_remove("AGENT_DELEGATE_CPU_QUOTA_PERCENT")
        .env_remove("AGENT_DELEGATE_CPU_QUOTA_BEST_EFFORT")
        .current_dir(&self.repo);
        cmd
    }

    fn run_cli(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn write_brief(&self, name: &str, text: &str) -> PathBuf {
        let path = self.root.join(name);
        fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn succeeded(output: &Output) -> String {
    assert!(
        output.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn parse_handle(stdout: &str) -> String {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle:").map(str::trim))
        .expect("output should contain handle:")
        .to_owned()
}

fn transcript_path(gemini_home: &Path, id: &str) -> PathBuf {
    gemini_home
        .join("antigravity-cli/brain")
        .join(id)
        .join(".system_generated/logs/transcript_full.jsonl")
}

#[test]
fn antigravity_full_lifecycle_status_exchange_resume_and_fork_refusal() {
    let f = Fixture::new();
    f.write_fake_agy(&format!(
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys
from datetime import datetime, timezone

conv_id = "{CONVERSATION_ID}"
args = sys.argv[1:]
root = pathlib.Path(os.environ["AGY_FIXTURE_ROOT"])
gemini_home = pathlib.Path(os.environ.get("GEMINI_HOME") or (pathlib.Path.home() / ".gemini"))

record = {{"argv": args}}
if "--input-format" in args:
    raw_line = sys.stdin.readline()
    msg = json.loads(raw_line)
    assert msg["event"] == "user", f"unexpected event: {{msg}}"
    prompt = msg["message"]["content"]
    record["stream_input"] = msg
else:
    p_idx = args.index("-p")
    prompt = args[p_idx + 1]
record["prompt"] = prompt

inv_log = root / "invocations.jsonl"
with open(inv_log, "a") as out:
    out.write(json.dumps(record) + "\n")

is_resume = "--conversation" in args
transcript = gemini_home / "antigravity-cli" / "brain" / conv_id / ".system_generated" / "logs" / "transcript_full.jsonl"
transcript.parent.mkdir(parents=True, exist_ok=True)

now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
print(json.dumps({{"event": "init", "conversation_id": conv_id, "init": {{"cwd": os.getcwd()}}}}), flush=True)

if not is_resume:
    steps = [
        {{"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": now, "content": prompt}},
        {{"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": now, "model": "fixture-model", "input_tokens": 100, "cache_read_tokens": 20, "output_tokens": 30, "thinking": "Checking repository state.", "tool_calls": [{{"id": "call-1", "name": "run_command", "args": {{"CommandLine": "echo hi"}}}}]}},
        {{"step_index": 2, "source": "MODEL", "type": "GENERIC", "status": "DONE", "created_at": now, "content": "hi\n"}},
        {{"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": now, "model": "fixture-model", "input_tokens": 120, "cache_read_tokens": 40, "output_tokens": 15, "content": "First turn completed cleanly."}},
    ]
    reply = "First turn completed cleanly."
else:
    steps = [
        {{"step_index": 4, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": now, "content": prompt}},
        {{"step_index": 5, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": now, "model": "fixture-model", "input_tokens": 140, "cache_read_tokens": 60, "output_tokens": 18, "content": "Follow-up turn verified."}},
    ]
    reply = "Follow-up turn verified."

with open(transcript, "a") as out:
    for step in steps:
        out.write(json.dumps(step) + "\n")

print(json.dumps({{"event": "step_update", "step_update": {{"conversation_id": conv_id, "step_index": 3, "state": "DONE", "step_type": "agent_response", "text_delta": reply}}}}), flush=True)
print(json.dumps({{"event": "result", "result": {{"conversation_id": conv_id, "status": "SUCCESS", "response": reply, "num_turns": 2 if is_resume else 1, "usage": {{"input_tokens": 120, "output_tokens": 15, "cache_read_tokens": 40, "total_tokens": 135}}}}}}), flush=True)
"#
    ));

    // 1. Fresh default (steerable) write run
    let brief1 = f.write_brief("brief1.md", "Implement the initial task.");
    let run_out = succeeded(&f.run_cli(&[
        "run",
        "--profile",
        "implement",
        "--backend",
        "antigravity",
        "--repo",
        f.repo.to_str().unwrap(),
        "--brief",
        brief1.to_str().unwrap(),
        "--no-watch",
    ]));
    let handle1 = parse_handle(&run_out);

    let wait_out = succeeded(&f.run_cli(&["wait", &handle1, "--timeout", "30"]));
    assert!(
        wait_out.contains("First turn completed cleanly."),
        "wait_out={wait_out}"
    );

    // 2. status --json reports executor_id, backend_session_file, and message
    let status_raw = succeeded(&f.run_cli(&["status", &handle1, "--json"]));
    let status: Value = serde_json::from_str(&status_raw).unwrap();
    assert_eq!(status["state"]["executor_id"], CONVERSATION_ID);
    assert_eq!(status["message"], "First turn completed cleanly.");
    assert_eq!(status["backend_session_file"]["state"], "found");
    assert!(
        status["backend_session_file"]["path"]
            .as_str()
            .unwrap_or_default()
            .contains("transcript_full.jsonl"),
        "status={status}"
    );
    assert!(transcript_path(&f.gemini_home, CONVERSATION_ID).is_file());

    // 3. exchange (prose) and exchange --tools (reasoning + tool-call + tool-result)
    let exchange_prose = succeeded(&f.run_cli(&["exchange", &handle1]));
    assert!(exchange_prose.contains("Implement the initial task."));
    assert!(exchange_prose.contains("First turn completed cleanly."));
    assert!(!exchange_prose.contains("Checking repository state."));

    let exchange_tools_raw = succeeded(&f.run_cli(&["exchange", &handle1, "--tools", "--page"]));
    let page: Value = serde_json::from_str(&exchange_tools_raw).unwrap();
    let kinds: Vec<&str> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["user", "reasoning", "tool-call", "tool-result", "assistant"]
    );

    // 4. resume / follow-up uses --conversation and bounds its exchange to the new span
    let brief2 = f.write_brief("brief2.md", "Now verify the follow-up.");
    let resume_out = succeeded(&f.run_cli(&[
        "resume",
        &handle1,
        "--brief",
        brief2.to_str().unwrap(),
        "--no-watch",
    ]));
    let handle2 = parse_handle(&resume_out);
    let wait2 = succeeded(&f.run_cli(&["wait", &handle2, "--timeout", "30"]));
    assert!(wait2.contains("Follow-up turn verified."), "wait2={wait2}");

    let exchange2 = succeeded(&f.run_cli(&["exchange", &handle2]));
    assert!(exchange2.contains("Now verify the follow-up."));
    assert!(exchange2.contains("Follow-up turn verified."));
    assert!(
        !exchange2.contains("First turn completed cleanly."),
        "resumed run span should exclude the first run's items: {exchange2}"
    );

    let invocations: Vec<Value> = fs::read_to_string(f.root.join("invocations.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(invocations.len(), 2);
    let second_argv: Vec<&str> = invocations[1]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(second_argv
        .windows(2)
        .any(|pair| pair == ["--conversation", CONVERSATION_ID]));

    // 5. fork is refused explicitly without creating a child run
    let fork_brief = f.write_brief("fork.md", "Try to fork.");
    let fork_out = f.run_cli(&[
        "fork",
        &handle1,
        "--brief",
        fork_brief.to_str().unwrap(),
        "--no-watch",
    ]);
    assert!(!fork_out.status.success());
    let fork_err = String::from_utf8_lossy(&fork_out.stderr);
    assert!(
        fork_err.contains("fork"),
        "expected clear fork refusal, got: {fork_err}"
    );
}

#[test]
fn antigravity_no_steerable_read_only_and_env_scrubbing() {
    let f = Fixture::new();
    f.write_fake_agy(&format!(
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys

conv_id = "{CONVERSATION_ID}"
args = sys.argv[1:]
root = pathlib.Path(os.environ["AGY_FIXTURE_ROOT"])
env_dump = {{
    "AGY_ACP_FORCE_FILE_STORAGE": os.environ.get("AGY_ACP_FORCE_FILE_STORAGE"),
    "ANTIGRAVITY_APP_DATA_DIR": os.environ.get("ANTIGRAVITY_APP_DATA_DIR"),
    "ANTIGRAVITY_CONVERSATION_ID": os.environ.get("ANTIGRAVITY_CONVERSATION_ID"),
    "GEMINI_HOME": os.environ.get("GEMINI_HOME"),
    "SSH_CONNECTION": os.environ.get("SSH_CONNECTION"),
    "AGY_CLI_DISABLE_AUTO_UPDATE": os.environ.get("AGY_CLI_DISABLE_AUTO_UPDATE"),
    "BROWSER": os.environ.get("BROWSER"),
}}
(root / "observed.json").write_text(json.dumps({{"argv": args, "env": env_dump}}))

# Write transcript under $HOME/.gemini/antigravity-cli (since T3 GEMINI_HOME was scrubbed)
transcript = pathlib.Path(os.environ["HOME"]) / ".gemini" / "antigravity-cli" / "brain" / conv_id / ".system_generated" / "logs" / "transcript_full.jsonl"
transcript.parent.mkdir(parents=True, exist_ok=True)
p_idx = args.index("-p")
prompt = args[p_idx + 1]
with open(transcript, "w") as out:
    out.write(json.dumps({{"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": "2026-12-01T14:00:00Z", "content": prompt}}) + "\n")
    out.write(json.dumps({{"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-12-01T14:00:01Z", "model": "fixture-model", "content": "Review complete."}}) + "\n")

print(json.dumps({{"event": "init", "conversation_id": conv_id, "init": {{"cwd": os.getcwd()}}}}), flush=True)
print(json.dumps({{"event": "result", "result": {{"conversation_id": conv_id, "status": "SUCCESS", "response": "Review complete."}}}}), flush=True)
"#
    ));

    let brief = f.write_brief("review.md", "Audit this change read-only.");
    let mut cmd = f.command();
    // Simulate launching from inside an isolated T3 Antigravity session
    cmd.env("AGY_ACP_FORCE_FILE_STORAGE", "1")
        .env("ANTIGRAVITY_APP_DATA_DIR", "/t3/isolated/antigravity-acp")
        .env("ANTIGRAVITY_CONVERSATION_ID", "caller-conv-123")
        .env("GEMINI_HOME", "/t3/isolated/profile")
        .env("SSH_CONNECTION", "127.0.0.1 0 127.0.0.1 0")
        .args([
            "run",
            "--profile",
            "review",
            "--backend",
            "antigravity",
            "--repo",
            f.repo.to_str().unwrap(),
            "--brief",
            brief.to_str().unwrap(),
            "--no-steerable",
            "--no-watch",
        ]);
    let run_out = succeeded(&cmd.output().unwrap());
    let handle = parse_handle(&run_out);

    // Wait and status even while caller STILL has T3's GEMINI_HOME set!
    let mut wait_cmd = f.command();
    wait_cmd
        .env("AGY_ACP_FORCE_FILE_STORAGE", "1")
        .env("ANTIGRAVITY_APP_DATA_DIR", "/t3/isolated/antigravity-acp")
        .env("GEMINI_HOME", "/t3/isolated/profile")
        .args(["wait", &handle, "--timeout", "30"]);
    let wait_out = succeeded(&wait_cmd.output().unwrap());
    assert!(wait_out.contains("Review complete."), "wait_out={wait_out}");

    let observed: Value =
        serde_json::from_str(&fs::read_to_string(f.root.join("observed.json")).unwrap()).unwrap();
    let argv: Vec<&str> = observed["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(argv.windows(2).any(|pair| pair == ["--mode", "plan"]));
    assert!(!argv.contains(&"--dangerously-skip-permissions"));
    assert!(!argv.contains(&"--input-format"));
    let prompt_arg = argv.last().unwrap();
    assert!(prompt_arg.starts_with("tapes-parent: antigravity:caller-conv-123\n"));
    assert!(prompt_arg.contains("This run is read-only:"));

    let env = &observed["env"];
    assert!(env["AGY_ACP_FORCE_FILE_STORAGE"].is_null());
    assert!(env["ANTIGRAVITY_APP_DATA_DIR"].is_null());
    assert!(env["ANTIGRAVITY_CONVERSATION_ID"].is_null());
    assert!(env["GEMINI_HOME"].is_null());
    assert!(env["SSH_CONNECTION"].is_null());
    assert_eq!(env["AGY_CLI_DISABLE_AUTO_UPDATE"], "true");
    assert_eq!(env["BROWSER"], "false");
}

#[test]
fn antigravity_policy_error_records_policy_terminal_reason() {
    let f = Fixture::new();
    f.write_fake_agy(
        r#"#!/usr/bin/env python3
import json, sys
if "--input-format" in sys.argv:
    sys.stdin.readline()
print(json.dumps({
    "event": "result",
    "result": {
        "conversation_id": "",
        "status": "ERROR",
        "response": "",
        "error": "HTTP 403 TOS_VIOLATION: account disabled for violation of terms of service"
    }
}), flush=True)
sys.exit(1)
"#,
    );

    let brief = f.write_brief("brief.md", "Do work.");
    let run_out = succeeded(&f.run_cli(&[
        "run",
        "--profile",
        "implement",
        "--backend",
        "antigravity",
        "--repo",
        f.repo.to_str().unwrap(),
        "--brief",
        brief.to_str().unwrap(),
        "--no-watch",
    ]));
    let handle = parse_handle(&run_out);

    let wait = f.run_cli(&["wait", &handle, "--timeout", "30"]);
    assert!(!wait.status.success());

    let status_raw = succeeded(&f.run_cli(&["status", &handle, "--json"]));
    let status: Value = serde_json::from_str(&status_raw).unwrap();
    let exit_reason = status["state"]["exit"]["reason"]
        .as_str()
        .unwrap_or_default();
    assert!(
        exit_reason.contains("policy:"),
        "expected policy terminal reason in status exit, got: {status}"
    );
}

#[test]
fn antigravity_steerable_run_delivers_live_steer_and_confirms_receipt() {
    let f = Fixture::new();
    f.write_fake_agy(&format!(
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys
from datetime import datetime, timezone

conv_id = "{CONVERSATION_ID}"
root = pathlib.Path(os.environ["AGY_FIXTURE_ROOT"])
gemini_home = pathlib.Path(os.environ["GEMINI_HOME"])
transcript = gemini_home / "antigravity-cli" / "brain" / conv_id / ".system_generated" / "logs" / "transcript_full.jsonl"
transcript.parent.mkdir(parents=True, exist_ok=True)

first = json.loads(sys.stdin.readline())
assert first["event"] == "user"
now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
with open(transcript, "a") as out:
    out.write(json.dumps({{"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": now, "content": first["message"]["content"]}}) + "\n")

print(json.dumps({{"event": "init", "conversation_id": conv_id, "init": {{"cwd": os.getcwd()}}}}), flush=True)
(root / "ready").write_text("ready")

second_line = sys.stdin.readline()
second = json.loads(second_line)
assert second["event"] == "user"
now2 = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
with open(transcript, "a") as out:
    out.write(json.dumps({{"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": now2, "content": second["message"]["content"]}}) + "\n")
    out.write(json.dumps({{"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": now2, "model": "fixture-model", "content": "Steered answer."}}) + "\n")

print(json.dumps({{"event": "result", "result": {{"conversation_id": conv_id, "status": "SUCCESS", "response": "Steered answer."}}}}), flush=True)
"#
    ));

    let brief = f.write_brief("steer.md", "Start long task.");
    let run_out = succeeded(&f.run_cli(&[
        "run",
        "--profile",
        "implement",
        "--backend",
        "antigravity",
        "--repo",
        f.repo.to_str().unwrap(),
        "--brief",
        brief.to_str().unwrap(),
        "--no-watch",
    ]));
    let handle = parse_handle(&run_out);

    let deadline = Instant::now() + Duration::from_secs(15);
    while !f.root.join("ready").exists() {
        assert!(Instant::now() < deadline, "fake agy never became ready");
        std::thread::sleep(Duration::from_millis(20));
    }

    let steer_out = succeeded(&f.run_cli(&[
        "steer",
        &handle,
        "--message",
        "Also cover empty input.",
        "--json",
    ]));
    let steer: Value = serde_json::from_str(&steer_out).unwrap();
    assert!(
        matches!(steer["outcome"].as_str(), Some("accepted" | "applied")),
        "unexpected steer outcome: {steer}"
    );

    let wait_out = succeeded(&f.run_cli(&["wait", &handle, "--timeout", "30"]));
    assert!(wait_out.contains("Steered answer."), "wait_out={wait_out}");
}
