#[path = "common/executable.rs"]
mod executable;
use agent_delegate::events::{self, COLLECT_CONSUMER};
use agent_delegate::{RunPaths, RunStore};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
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
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/codex-hook-tests-{}-{}",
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
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(&bin.join("claude"), "#!/bin/sh\nprintf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"00000000-0000-4000-8000-000000000001\"}' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n");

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

    fn paths(&self, handle: &str) -> RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    /// Launch a run for `thread` and wait until it is finished without
    /// collecting it.
    fn finished_run(&self, thread: &str) -> String {
        let output = self
            .command()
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
            .args(["--caller-harness", "codex", "--caller-session", thread])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        let paths = self.paths(&handle);
        let deadline = Instant::now() + Duration::from_secs(10);
        while events::pending(&paths, COLLECT_CONSUMER)
            .ok()
            .flatten()
            .is_none()
        {
            assert!(Instant::now() < deadline, "run {handle} did not finish");
            thread::sleep(Duration::from_millis(10));
        }
        handle
    }

    fn hook(&self, stdin: &str) -> Output {
        let mut child = self
            .command()
            .args(["hook", "codex"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(stdin.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        output
    }

    fn hook_stdout(&self, thread: &str) -> String {
        let output = self.hook(&format!("{{\"session_id\":\"{thread}\"}}"));
        hook_context(&output.stdout)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn block_handles(output: &str) -> Vec<String> {
    output
        .lines()
        .filter_map(|line| line.strip_prefix("[agent-delegate] run "))
        .map(|rest| rest.split(' ').next().unwrap().to_owned())
        .collect()
}

fn hook_context(stdout: &[u8]) -> String {
    if stdout.is_empty() {
        return String::new();
    }
    let payload: serde_json::Value = serde_json::from_slice(stdout).unwrap();
    assert_eq!(
        payload["hookSpecificOutput"]["hookEventName"],
        "UserPromptSubmit"
    );
    payload["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn pending_result_uses_codex_user_prompt_json_context() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let report = fixture.paths(&handle).report;
    fs::write(report, "A quoted \"result\"\nand another line.\n").unwrap();
    let output = fixture.hook("{\"session_id\":\"T1\"}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json["hookSpecificOutput"]["hookEventName"],
        "UserPromptSubmit"
    );
    let context = json["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(context.contains(&format!("[agent-delegate] run {handle}")));
    assert!(context.contains("A quoted \"result\"\nand another line."));
}

#[test]
fn failed_stdout_write_keeps_the_result_pending() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let mut child = fixture
        .command()
        .args(["hook", "codex"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"session_id\":\"T1\"}")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("Broken pipe"));
    assert!(events::pending(&fixture.paths(&handle), "codex-hook")
        .unwrap()
        .is_some());
}

#[test]
fn reports_once_oldest_first() {
    let fixture = Fixture::new();
    let first = fixture.finished_run("T1");
    let second = fixture.finished_run("T1");
    let output = fixture.hook_stdout("T1");
    assert_eq!(block_handles(&output), vec![first.clone(), second]);
    assert!(output.contains(&format!(
        "collect the full result with: agent-delegate wait {first}"
    )));
    assert!(output.contains("reason: "));
    assert!(output.contains("report: "));
    assert_eq!(fixture.hook_stdout("T1"), "");
}

#[test]
fn collected_run_is_not_reported() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let output = fixture
        .command()
        .args(["wait", &handle, "--timeout", "10"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(fixture.hook_stdout("T1"), "");
}

#[test]
fn other_thread_is_not_reported() {
    let fixture = Fixture::new();
    fixture.finished_run("T2");
    assert_eq!(fixture.hook_stdout("T1"), "");
    assert_eq!(block_handles(&fixture.hook_stdout("T2")).len(), 1);
}

#[test]
fn malformed_stdin_is_silent() {
    let fixture = Fixture::new();
    fixture.finished_run("T1");
    for input in ["not json", "{}", "{\"session_id\":7}"] {
        let output = fixture.hook(input);
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}

#[test]
fn bounded_output_leaves_the_rest_pending() {
    let fixture = Fixture::new();
    let mut handles = Vec::new();
    for _ in 0..12 {
        let handle = fixture.finished_run("T1");
        let paths = fixture.paths(&handle);
        let report = paths
            .read_meta()
            .unwrap()
            .report_path
            .unwrap_or_else(|| paths.report.clone());
        fs::write(report, "x".repeat(2048)).unwrap();
        handles.push(handle);
    }
    let first = fixture.hook_stdout("T1");
    assert!(first.len() <= 8000 + 200);
    let printed = block_handles(&first);
    assert!(!printed.is_empty() && printed.len() < 12);
    let remaining = 12 - printed.len();
    assert!(first.contains(&format!(
        "[agent-delegate] {remaining} more finished runs: agent-delegate events --pending --consumer codex-hook --caller-session T1"
    )));
    let mut seen = printed;
    while seen.len() < 12 {
        let next = block_handles(&fixture.hook_stdout("T1"));
        assert!(!next.is_empty());
        seen.extend(next);
    }
    assert_eq!(seen, handles);
    assert_eq!(fixture.hook_stdout("T1"), "");
}

#[test]
fn hook_skips_an_unreadable_log() {
    let fixture = Fixture::new();
    let healthy = fixture.finished_run("T1");
    let broken = fixture.finished_run("T1");
    let log = fixture.paths(&broken).events;
    let mut text = fs::read_to_string(&log).unwrap();
    text.push_str("{not json}\n");
    fs::write(&log, text).unwrap();
    let output = fixture.hook("{\"session_id\":\"T1\"}");
    assert_eq!(block_handles(&hook_context(&output.stdout)), vec![healthy]);
    assert!(String::from_utf8(output.stderr).unwrap().contains(&broken));
}

#[test]
fn hook_context_includes_rejected_automatic_follow_up() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    fs::write(paths.dir.join("controls.json"), serde_json::json!({
        "follow_up": [{"command_id": "rejected-brief", "requester": null, "digest": "fixture", "outcome": "rejected", "detail": "fixture launch refused"}]
    }).to_string()).unwrap();
    let context = fixture.hook_stdout("T1");
    assert!(
        context.contains("follow-up rejected-brief rejected: fixture launch refused"),
        "{context}"
    );
}

#[test]
fn hook_defers_live_launch_outcomes_and_delivers_the_final_rejection_once() {
    for outcome in ["accepted", "dispatching"] {
        let fixture = Fixture::new();
        let handle = fixture.finished_run("T1");
        let paths = fixture.paths(&handle);
        let stat = fs::read_to_string(format!("/proc/{}/stat", std::process::id())).unwrap();
        let start: u64 = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .nth(19)
            .unwrap()
            .parse()
            .unwrap();
        let mut controls = serde_json::json!({
            "follow_up": [{"command_id": "pending-launch", "requester": null, "digest": "fixture", "outcome": outcome,
                "detail": "launch pending", "keeper": {"pid": std::process::id(),
                    "boot_id": fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap().trim(),
                    "start_time_ticks": start}}]
        });
        fs::write(paths.dir.join("controls.json"), controls.to_string()).unwrap();
        let later = fixture.finished_run("T1");
        assert_eq!(block_handles(&fixture.hook_stdout("T1")), vec![later]);
        assert!(events::pending(&paths, "codex-hook").unwrap().is_some());
        assert!(events::pending(&paths, COLLECT_CONSUMER).unwrap().is_some());
        controls["follow_up"][0]["outcome"] = "rejected".into();
        controls["follow_up"][0]["detail"] = "resume failed after parent exit".into();
        fs::write(paths.dir.join("controls.json"), controls.to_string()).unwrap();
        let context = fixture.hook_stdout("T1");
        assert_eq!(block_handles(&context), vec![handle]);
        assert!(
            context.contains("follow-up pending-launch rejected: resume failed after parent exit")
        );
        assert!(events::pending(&paths, "codex-hook").unwrap().is_none());
        assert_eq!(fixture.hook_stdout("T1"), "");
    }
}

#[test]
fn hook_keeps_completion_pending_when_follow_up_outcomes_are_unreadable() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    fs::write(paths.dir.join("controls.json"), "{broken").unwrap();
    let output = fixture.hook("{\"session_id\":\"T1\"}");
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains(&format!("defer {handle}")));
    assert!(events::pending(&paths, "codex-hook").unwrap().is_some());
}

#[test]
fn oversized_follow_up_outcomes_do_not_starve_later_completions() {
    let fixture = Fixture::new();
    let first = fixture.finished_run("T1");
    let paths = fixture.paths(&first);
    let diagnostic = format!("fixture resume rejection {}", "🦀".repeat(3000));
    let mut outcomes = vec![
        serde_json::json!({"command_id": "oversized", "requester": null,
        "digest": "fixture", "outcome": "rejected", "detail": diagnostic}),
    ];
    for _ in 0..40 {
        outcomes.push(serde_json::json!({"command_id": "界".repeat(3000), "requester": null,
            "digest": "fixture", "outcome": "rejected", "detail": "large retained diagnostic".repeat(500),
            "new_handle": "child".repeat(3000)}));
    }
    let controls = serde_json::json!({"follow_up": outcomes}).to_string();
    fs::write(paths.dir.join("controls.json"), &controls).unwrap();
    fs::write(&paths.report, "界".repeat(1500)).unwrap();
    let later = fixture.finished_run("T1");
    let context = fixture.hook_stdout("T1");
    assert_eq!(block_handles(&context), vec![first.clone(), later]);
    assert!(context.len() <= 8000 + 200);
    assert!(context.contains("follow-up oversized rejected: fixture resume rejection"));
    assert!(context.contains("[elided]"));
    assert!(context.contains("follow-up outcomes elided"));
    assert!(context.contains("[context elided]"));
    assert!(context.contains(&format!(
        "Full follow-up outcomes: agent-delegate wait {first} --json"
    )));
    assert!(context.contains(&format!(
        "collect the full result with: agent-delegate wait {first}"
    )));
    assert_eq!(
        fs::read_to_string(paths.dir.join("controls.json")).unwrap(),
        controls
    );
    let output = fixture
        .command()
        .args(["wait", &first, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["follow_up"][0]["detail"], diagnostic);
    assert_eq!(result["follow_up"].as_array().unwrap().len(), 41);
    assert_eq!(fixture.hook_stdout("T1"), "");
}
