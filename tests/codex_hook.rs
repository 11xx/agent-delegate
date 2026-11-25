#[path = "common/executable.rs"]
mod executable;
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;
#[path = "common/stage_writers.rs"]
mod stage_writers;
use agent_delegate::control::{render_follow_up_notice, ControlOutcome};
use agent_delegate::events::{self, COLLECT_CONSUMER};
use agent_delegate::{completion_notification_message, RunPaths, RunStore};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    hold: PathBuf,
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
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        let hold = root.join("hold");
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &bin.join("claude"),
            format!(
                "#!/bin/sh\nIFS= read -r prompt\nwhile [ -e '{}' ]; do sleep 0.05; done\n",
                hold.display()
            ) + "printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"00000000-0000-4000-8000-000000000001\"}' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n",
        );

        Self {
            root,
            bin,
            state,
            repo,
            brief,
            hold,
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
            "ANTIGRAVITY_CONVERSATION_ID",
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
        let handle = self.launch(thread);
        self.await_finished(&handle);
        handle
    }

    /// Launch a run for `thread` whose backend stays running, with no exit
    /// record and no terminal event, until [`Self::release`].
    fn held_run(&self, thread: &str) -> String {
        fs::write(&self.hold, "").unwrap();
        self.launch(thread)
    }

    fn release(&self) {
        fs::remove_file(&self.hold).unwrap();
    }

    fn launch(&self, thread: &str) -> String {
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
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned()
    }

    fn await_finished(&self, handle: &str) {
        let paths = self.paths(handle);
        run_wait::until(&paths, "finished run", || {
            events::pending(&paths, COLLECT_CONSUMER)
                .ok()
                .flatten()
                .is_some()
        });
    }

    fn message(&self, handle: &str, text: &str) {
        let paths = self.paths(handle);
        let session = format!(
            "00000000-0000-4000-8000-{:012x}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let project = self.state.join("claude/projects/fixture");
        fs::create_dir_all(&project).unwrap();
        let path = project.join(format!("{session}.jsonl"));
        let record = serde_json::json!({"type":"assistant","uuid":"a1","sessionId":session,
            "message":{"id":"m1","role":"assistant","content":[{"type":"text","text":text}]}});
        fs::write(&path, format!("{record}\n")).unwrap();
        paths
            .modify_meta(|meta| meta.session_id = Some(session.clone()))
            .unwrap();
        fs::write(
            paths.dir.join("exchange-boundary.json"),
            serde_json::json!({
                "schema":"agent-delegate-exchange-boundary/1", "backend":"claude", "session_id":session, "path":path, "offset":0,
                "end_path":path, "end":fs::metadata(&path).unwrap().len()
            })
            .to_string(),
        )
        .unwrap();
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
        stage_writers::settle(&self.root);
        output
    }

    fn hook_stdout(&self, thread: &str) -> String {
        let output = self.hook(&format!("{{\"session_id\":\"{thread}\"}}"));
        hook_context(&output.stdout)
    }

    /// Submit `prompt` to the hook as Codex does for a `UserPromptSubmit`.
    fn submit(&self, thread: &str, prompt: &str) -> Output {
        self.hook(
            &serde_json::json!({
                "hook_event_name": "UserPromptSubmit",
                "session_id": thread,
                "prompt": prompt,
            })
            .to_string(),
        )
    }

    /// Submit the bare wake line a completion watcher queues for `thread`.
    fn wake(&self, thread: &str) -> Output {
        self.submit(thread, &completion_notification_message(thread))
    }

    /// Report a finished tool call to the hook as Codex does for a
    /// `PostToolUse`, with every field its input schema requires.
    fn tool_use(&self, thread: &str) -> Output {
        self.hook(&tool_use_payload(thread).to_string())
    }

    /// The context a `PostToolUse` carried for `thread`, empty when it
    /// printed nothing.
    fn carried(&self, thread: &str) -> String {
        carried_context(&self.tool_use(thread).stdout)
    }
}

fn tool_use_payload(thread: &str) -> serde_json::Value {
    serde_json::json!({
        "hook_event_name": "PostToolUse",
        "session_id": thread,
        "turn_id": "turn-1",
        "transcript_path": null,
        "cwd": "/",
        "model": "fixture-model",
        "permission_mode": "default",
        "tool_name": "Bash",
        "tool_use_id": "call-1",
        "tool_input": {"command": "true"},
        "tool_response": "",
    })
}

/// The `additionalContext` of a `PostToolUse` answer, which names its own
/// event and never decides on the tool call.
fn carried_context(stdout: &[u8]) -> String {
    if stdout.is_empty() {
        return String::new();
    }
    let payload: serde_json::Value = serde_json::from_slice(stdout).unwrap();
    assert!(
        payload.get("decision").is_none(),
        "a tool call was decided: {payload}"
    );
    assert_eq!(
        payload["hookSpecificOutput"]["hookEventName"], "PostToolUse",
        "{payload}"
    );
    payload["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap()
        .to_owned()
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

/// The reason of a `decision: block` answer, which never carries context.
fn rejection(stdout: &[u8]) -> Option<String> {
    if stdout.is_empty() {
        return None;
    }
    let payload: serde_json::Value = serde_json::from_slice(stdout).unwrap();
    payload.get("decision")?;
    assert_eq!(payload["decision"], "block", "{payload}");
    assert!(
        payload.get("hookSpecificOutput").is_none(),
        "a rejection carried context: {payload}"
    );
    Some(payload["reason"].as_str().unwrap().to_owned())
}

/// Controls holding one automatic follow-up launch in `outcome`, kept by this
/// test process so that reading them leaves the launch unresolved.
fn pending_launch_controls(outcome: &str) -> serde_json::Value {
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
    serde_json::json!({
        "follow_up": [{"command_id": "pending-launch", "requester": null, "digest": "fixture", "outcome": outcome,
            "detail": "launch pending", "keeper": {"pid": std::process::id(),
                "boot_id": fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap().trim(),
                "start_time_ticks": start}}]
    })
}

/// Append a line no event parser accepts, returning the log as it was.
fn break_log(paths: &RunPaths) -> String {
    let text = fs::read_to_string(&paths.events).unwrap();
    fs::write(&paths.events, format!("{text}{{not json}}\n")).unwrap();
    text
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

/// Claim: A hook carries the native last message, including quotes and newlines.
/// Rejects report-file bytes or a result omitted from developer context.
#[test]
fn pending_result_uses_codex_user_prompt_json_context() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    fixture.message(&handle, "A quoted \"result\"\nand another line.\n");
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

/// Claim: A hook names typed recording absence and reports pending runs once.
/// Rejects a report pathname or missing result availability.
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
    assert!(output.contains("message unavailable (missing)"));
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
        fixture.message(&handle, &"x".repeat(2048));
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
        let mut controls = pending_launch_controls(outcome);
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
    fixture.message(&first, &"界".repeat(1500));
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

/// A bare wake whose only result the hook already attached is consumed with a
/// reason instead of reaching the model with nothing to deliver, and the
/// rejection records only its `suppressed` stage: it acknowledges nothing.
#[test]
fn bare_wake_after_the_hook_reported_the_run_is_rejected() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    assert_eq!(
        block_handles(&fixture.hook_stdout("T1")),
        vec![handle.clone()]
    );
    let paths = fixture.paths(&handle);
    let before = events::read(&paths).unwrap();
    let reason = rejection(&fixture.wake("T1").stdout).expect("the stale wake was not rejected");
    assert!(!reason.trim().is_empty());
    let after = events::read(&paths).unwrap();
    assert_eq!(after[..before.len()], before[..]);
    let added: Vec<_> = after[before.len()..]
        .iter()
        .map(|event| (event.kind.as_str(), event.data["stage"].as_str()))
        .collect();
    assert_eq!(added, [("notified", Some("suppressed"))]);
}

/// A bare wake for a result the caller already collected with `wait` is
/// rejected, and the rejection acknowledges nothing for the hook.
#[test]
fn bare_wake_after_wait_collected_the_run_is_rejected() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let output = fixture
        .command()
        .args(["wait", &handle, "--timeout", "10"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let reason = rejection(&fixture.wake("T1").stdout).expect("the stale wake was not rejected");
    assert!(!reason.trim().is_empty());
    assert!(events::pending(&fixture.paths(&handle), "codex-hook")
        .unwrap()
        .is_some());
}

/// A bare wake with a finished result attaches it as context, without a
/// rejection, and acknowledges it.
#[test]
fn bare_wake_with_a_finished_run_attaches_it_without_rejecting() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let output = fixture.wake("T1");
    assert_eq!(rejection(&output.stdout), None);
    assert_eq!(
        block_handles(&hook_context(&output.stdout)),
        vec![handle.clone()]
    );
    assert!(events::pending(&fixture.paths(&handle), "codex-hook")
        .unwrap()
        .is_none());
}

/// Only a `UserPromptSubmit` whose entire prompt is its own thread's wake line
/// can be rejected. Every other prompt reaches the model, including a decorated
/// wake, and an ordinary prompt still collects.
#[test]
fn only_the_exact_wake_line_of_the_thread_can_be_rejected() {
    let fixture = Fixture::new();
    let reported = fixture.finished_run("T1");
    fixture.hook_stdout("T1");
    fixture.finished_run("T2");
    fixture.hook_stdout("T2");
    assert!(rejection(&fixture.wake("T1").stdout).is_some());
    assert!(rejection(&fixture.wake("T2").stdout).is_some());
    let wake = completion_notification_message("T1");
    let notice = render_follow_up_notice(
        &fixture.paths(&reported),
        &[ControlOutcome {
            handle: reported.clone(),
            command_id: "rejected-brief".into(),
            outcome: "rejected".into(),
            detail: Some("fixture launch refused".into()),
            new_handle: None,
            notification: None,
            rearm: None,
            command_ids: Vec::new(),
            superseded_by: None,
        }],
    );
    let payload_with = |fields: serde_json::Value| {
        let mut payload = serde_json::json!({
            "hook_event_name": "UserPromptSubmit",
            "session_id": "T1",
        });
        for (name, value) in fields.as_object().unwrap() {
            if value.is_null() {
                payload.as_object_mut().unwrap().remove(name);
            } else {
                payload[name] = value.clone();
            }
        }
        payload
    };
    let prompts = [
        "continue".to_owned(),
        completion_notification_message("T2"),
        format!("\"{wake}\""),
        format!("> {wake}"),
        format!("Why did this arrive?\n{wake}"),
        format!("{wake}\nWhy did this arrive?"),
        format!("{wake}\n"),
        format!(" {wake}"),
        wake.trim_end_matches(" --ack").to_owned(),
        format!("{wake}\n{notice}"),
    ];
    let mut payloads: Vec<_> = prompts
        .iter()
        .map(|prompt| payload_with(serde_json::json!({ "prompt": prompt })))
        .collect();
    payloads.extend([
        payload_with(serde_json::json!({})),
        payload_with(serde_json::json!({ "prompt": 7 })),
        payload_with(serde_json::json!({ "prompt": wake, "hook_event_name": null })),
        payload_with(serde_json::json!({ "prompt": wake, "hook_event_name": "Stop" })),
        payload_with(serde_json::json!({ "prompt": wake, "session_id": "T2" })),
    ]);
    for payload in payloads {
        let output = fixture.hook(&payload.to_string());
        assert!(
            output.stdout.is_empty(),
            "{payload}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    let output = fixture
        .hook(&payload_with(serde_json::json!({ "prompt": wake, "session_id": null })).to_string());
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());

    let later = fixture.finished_run("T1");
    let output = fixture.submit("T1", "continue");
    assert_eq!(rejection(&output.stdout), None);
    assert_eq!(block_handles(&hook_context(&output.stdout)), vec![later]);
}

/// A scan that cannot settle a run never rejects the wake: an unreadable log,
/// a launch still in flight or unreadable launch outcomes all keep it, a
/// healthy result beside them is still attached and acknowledged, and the
/// uncertain runs stay pending.
#[test]
fn uncertain_scans_keep_the_wake_and_still_attach_healthy_results() {
    let fixture = Fixture::new();
    let broken = fixture.finished_run("T1");
    break_log(&fixture.paths(&broken));
    let output = fixture.wake("T1");
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8(output.stderr).unwrap().contains(&broken));

    let controls = [
        pending_launch_controls("accepted").to_string(),
        pending_launch_controls("dispatching").to_string(),
        "{broken".to_owned(),
    ];
    for controls in &controls {
        let fixture = Fixture::new();
        let deferred = fixture.finished_run("T1");
        let paths = fixture.paths(&deferred);
        fs::write(paths.dir.join("controls.json"), controls).unwrap();
        assert!(fixture.wake("T1").stdout.is_empty(), "{controls}");
        assert!(events::pending(&paths, "codex-hook").unwrap().is_some());

        let fixture = Fixture::new();
        let reported = fixture.finished_run("T1");
        fixture.hook_stdout("T1");
        let paths = fixture.paths(&reported);
        fs::write(paths.dir.join("controls.json"), controls).unwrap();
        assert!(fixture.wake("T1").stdout.is_empty(), "{controls}");
    }

    let fixture = Fixture::new();
    let broken = fixture.finished_run("T1");
    let deferred = fixture.finished_run("T1");
    let healthy = fixture.finished_run("T1");
    let log = break_log(&fixture.paths(&broken));
    fs::write(
        fixture.paths(&deferred).dir.join("controls.json"),
        pending_launch_controls("accepted").to_string(),
    )
    .unwrap();
    let output = fixture.wake("T1");
    assert_eq!(rejection(&output.stdout), None);
    assert_eq!(
        block_handles(&hook_context(&output.stdout)),
        vec![healthy.clone()]
    );
    assert!(events::pending(&fixture.paths(&healthy), "codex-hook")
        .unwrap()
        .is_none());
    assert!(fixture.wake("T1").stdout.is_empty());
    assert!(events::pending(&fixture.paths(&deferred), "codex-hook")
        .unwrap()
        .is_some());
    fs::write(fixture.paths(&broken).events, log).unwrap();
    assert!(events::pending(&fixture.paths(&broken), "codex-hook")
        .unwrap()
        .is_some());
}

/// An exit record whose terminal event the hook cannot see never lets the wake
/// be rejected. A log that lost its terminal event is backfilled from the exit
/// record and attached; a run with no event log keeps the wake.
#[test]
fn an_exit_record_without_a_visible_terminal_event_keeps_the_wake() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    let text = fs::read_to_string(&paths.events).unwrap();
    let unterminated: String = text
        .split_inclusive('\n')
        .take_while(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            !events::is_terminal(event["kind"].as_str().unwrap())
        })
        .collect();
    assert!(unterminated.len() < text.len());
    fs::write(&paths.events, unterminated).unwrap();
    let output = fixture.wake("T1");
    assert_eq!(rejection(&output.stdout), None);
    assert_eq!(block_handles(&hook_context(&output.stdout)), vec![handle]);

    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    fs::remove_file(&paths.events).unwrap();
    assert!(paths.read_exit_stored().unwrap().is_some());
    assert!(events::pending(&paths, "codex-hook").unwrap().is_none());
    let output = fixture.wake("T1");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// A run directory without metadata cannot be attributed: an abandoned
/// dispatch holding no result leaves a stale wake rejected, while one holding
/// an exit record keeps the wake.
#[test]
fn a_run_without_metadata_keeps_the_wake_only_while_it_could_hold_a_result() {
    let fixture = Fixture::new();
    fixture.finished_run("T1");
    fixture.hook_stdout("T1");
    let abandoned = fixture.paths("claude-20260101T000000Z-0000");
    fs::create_dir_all(&abandoned.dir).unwrap();
    fs::write(&abandoned.log, "").unwrap();
    assert!(rejection(&fixture.wake("T1").stdout).is_some());

    let unattributed = fixture.finished_run("T1");
    let paths = fixture.paths(&unattributed);
    fs::remove_file(&paths.meta).unwrap();
    assert!(paths.read_exit_stored().unwrap().is_some());
    assert!(fixture.wake("T1").stdout.is_empty());
}

/// Rejecting a stale wake while another run is still live consumes nothing:
/// that run's result is attached by the wake its completion brings, and the
/// wake after that is rejected again.
#[test]
fn a_run_finishing_after_a_rejection_is_attached_by_the_next_wake() {
    let fixture = Fixture::new();
    fixture.finished_run("T1");
    fixture.hook_stdout("T1");
    let live = fixture.held_run("T1");
    assert!(fixture.paths(&live).read_exit_stored().unwrap().is_none());
    assert!(rejection(&fixture.wake("T1").stdout).is_some());
    fixture.release();
    fixture.await_finished(&live);
    let output = fixture.wake("T1");
    assert_eq!(rejection(&output.stdout), None);
    assert_eq!(block_handles(&hook_context(&output.stdout)), vec![live]);
    assert!(rejection(&fixture.wake("T1").stdout).is_some());
}

/// A watcher on one of the thread's runs queued the wake, so a store holding
/// none of the thread's runs cannot prove it stale: the wake is kept, also
/// when only other threads' runs are there.
#[test]
fn a_store_without_the_threads_runs_keeps_the_wake() {
    let fixture = Fixture::new();
    let output = fixture.wake("T1");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    fixture.finished_run("T2");
    fixture.hook_stdout("T2");
    assert!(rejection(&fixture.wake("T2").stdout).is_some());
    let output = fixture.wake("T1");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// Claim: a `PostToolUse` carries a finished, unacknowledged result into the
/// busy turn as `PostToolUse` context, acknowledges it for `codex-hook` and
/// records its `context-emitted` stage from the `codex-hook` adapter, exactly
/// as a prompt does. Rejects context labelled for another event, which the
/// hook schema of the tool call does not describe, and a carry that leaves
/// the result pending or unrecorded.
#[test]
fn post_tool_use_carries_a_finished_result_into_the_turn() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    fixture.message(&handle, "Carried while the lead was busy.\n");
    let before = events::read(&paths).unwrap();
    let context = fixture.carried("T1");
    assert_eq!(block_handles(&context), vec![handle.clone()]);
    assert!(context.contains("Carried while the lead was busy."));
    assert!(context.contains(&format!(
        "collect the full result with: agent-delegate wait {handle}"
    )));
    assert!(events::pending(&paths, "codex-hook").unwrap().is_none());
    let after = events::read(&paths).unwrap();
    let added: Vec<_> = after[before.len()..]
        .iter()
        .map(|event| {
            (
                event.kind.as_str(),
                event.data["consumer"].as_str(),
                event.data["stage"].as_str(),
                event.data["adapter"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        added,
        [
            ("acknowledged", Some("codex-hook"), None, None),
            (
                "notified",
                Some("codex-hook"),
                Some("context-emitted"),
                Some("codex-hook")
            ),
        ]
    );
    assert_eq!(fixture.carried("T1"), "");
    assert_eq!(fixture.hook_stdout("T1"), "");
}

/// Claim: once a tool call carried the thread's only result, the bare wake
/// its watcher queued is rejected as stale, so the carry costs the thread no
/// separate request. Rejects a carry the stale-wake guard does not count as
/// a report.
#[test]
fn bare_wake_after_a_post_tool_use_carry_is_rejected() {
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    assert_eq!(block_handles(&fixture.carried("T1")), vec![handle.clone()]);
    let reason = rejection(&fixture.wake("T1").stdout).expect("the stale wake was not rejected");
    assert!(!reason.trim().is_empty());
    assert_eq!(
        stage_names(&fixture.paths(&handle)),
        ["context-emitted", "suppressed"]
    );
}

/// Claim: a `PostToolUse` with nothing to carry prints nothing and exits 0,
/// and no `PostToolUse` ever decides on the tool call, not even one whose
/// payload repeats the thread's wake line while the scan shows nothing owed.
/// Rejects a tool call answered with a block or with an empty context.
#[test]
fn post_tool_use_with_nothing_to_carry_prints_nothing() {
    let fixture = Fixture::new();
    assert!(fixture.tool_use("T1").stdout.is_empty());
    let live = fixture.held_run("T1");
    assert!(fixture.tool_use("T1").stdout.is_empty());
    fixture.release();
    fixture.await_finished(&live);
    fixture.hook_stdout("T1");
    fixture.finished_run("T2");
    assert!(rejection(&fixture.wake("T1").stdout).is_some());
    let mut wake_shaped = tool_use_payload("T1");
    wake_shaped["prompt"] = completion_notification_message("T1").into();
    for payload in [tool_use_payload("T1"), wake_shaped] {
        let output = fixture.hook(&payload.to_string());
        assert!(
            output.stdout.is_empty(),
            "{payload}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
}

/// Claim: a `PostToolUse` bounds its context and names the overflow command
/// as a prompt does, and the runs it leaves out are carried by later tool
/// calls, oldest first, each once. Rejects an unbounded carry and one that
/// acknowledges runs it did not print.
#[test]
fn post_tool_use_bounds_its_context_and_leaves_the_rest_pending() {
    let fixture = Fixture::new();
    let mut handles = Vec::new();
    for _ in 0..12 {
        let handle = fixture.finished_run("T1");
        fixture.message(&handle, &"x".repeat(2048));
        handles.push(handle);
    }
    let first = fixture.carried("T1");
    assert!(first.len() <= 8000 + 200);
    let printed = block_handles(&first);
    assert!(!printed.is_empty() && printed.len() < 12);
    let remaining = 12 - printed.len();
    assert!(first.contains(&format!(
        "[agent-delegate] {remaining} more finished runs: agent-delegate events --pending --consumer codex-hook --caller-session T1"
    )));
    for handle in &handles[printed.len()..] {
        assert!(events::pending(&fixture.paths(handle), "codex-hook")
            .unwrap()
            .is_some());
    }
    let mut seen = printed;
    while seen.len() < 12 {
        let next = block_handles(&fixture.carried("T1"));
        assert!(!next.is_empty());
        seen.extend(next);
    }
    assert_eq!(seen, handles);
    assert_eq!(fixture.carried("T1"), "");
}

/// Claim: a payload naming any event other than `PostToolUse`, or none, is
/// answered as a `UserPromptSubmit`: its context names that event, it is
/// acknowledged, and only a `UserPromptSubmit` wake line can be rejected.
/// Rejects a dispatch that treats every event but `UserPromptSubmit` as a
/// tool call.
#[test]
fn other_events_are_answered_as_a_prompt() {
    let fixture = Fixture::new();
    for event in [
        Some("Stop"),
        Some("SessionStart"),
        Some("FutureEvent"),
        None,
    ] {
        let handle = fixture.finished_run("T1");
        let mut payload = serde_json::json!({
            "session_id": "T1",
            "prompt": completion_notification_message("T1"),
        });
        if let Some(event) = event {
            payload["hook_event_name"] = event.into();
        }
        let output = fixture.hook(&payload.to_string());
        assert_eq!(rejection(&output.stdout), None, "{event:?}");
        assert_eq!(
            block_handles(&hook_context(&output.stdout)),
            vec![handle.clone()],
            "{event:?}"
        );
        assert!(events::pending(&fixture.paths(&handle), "codex-hook")
            .unwrap()
            .is_none());
        let output = fixture.hook(&payload.to_string());
        assert!(output.stdout.is_empty(), "{event:?}");
    }
}

/// The run's `codex-hook` stages, as `stage` names.
fn stage_names(paths: &RunPaths) -> Vec<String> {
    events::read(paths)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "notified" && event.data["adapter"] == "codex-hook")
        .map(|event| event.data["stage"].as_str().unwrap().to_owned())
        .collect()
}

/// Claim: a tool call's scan reads only the runs its own thread dispatched,
/// so another caller's run, even one whose record cannot be read, neither
/// slows nor stops the carry. Rejects a carry that scans every run in the
/// store.
#[test]
fn post_tool_use_reads_only_the_threads_runs() {
    let fixture = Fixture::new();
    let other = fixture.finished_run("T2");
    fs::write(fixture.paths(&other).meta, "{broken").unwrap();
    let handle = fixture.finished_run("T1");
    assert_eq!(block_handles(&fixture.carried("T1")), vec![handle]);
}

/// Claim: a run the caller index does not list, such as one whose dispatch
/// wrote no entry, is carried by tool calls once a prompt of its
/// thread has scanned the store and indexed it. Rejects a prompt scan that
/// leaves the index as it found it.
#[test]
fn a_prompt_indexes_the_threads_unlisted_runs_for_tool_calls() {
    let fixture = Fixture::new();
    let handle = fixture.held_run("T1");
    let entry = fixture
        .state
        .join("agent-delegate/callers/T1")
        .join(&handle);
    fs::remove_file(&entry).unwrap();
    assert!(fixture.submit("T1", "continue").stdout.is_empty());
    fixture.release();
    fixture.await_finished(&handle);
    assert_eq!(block_handles(&fixture.carried("T1")), vec![handle]);
}

/// Claim: a tool call meeting a run whose lock another process holds waits
/// no longer than the scan's 1.5-second budget, prints nothing for it and
/// leaves it pending, and a later tool call carries it once the lock is
/// free. Rejects a carry that waits on the lock, which holds the tool call
/// up until Codex times the hook out.
#[test]
fn a_locked_run_holds_a_tool_call_no_longer_than_the_scan_budget() {
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};
    let fixture = Fixture::new();
    let handle = fixture.finished_run("T1");
    let paths = fixture.paths(&handle);
    let lock = fs::File::open(paths.dir.join(".lifecycle.lock")).unwrap();
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    let mut child = fixture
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
        .write_all(tool_use_payload("T1").to_string().as_bytes())
        .unwrap();
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > Duration::from_secs(4) {
            let _ = child.kill();
            panic!("the tool call waited on the run's lock");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("skip {handle}")));
    drop(lock);
    assert!(events::pending(&paths, "codex-hook").unwrap().is_some());
    assert_eq!(block_handles(&fixture.carried("T1")), vec![handle]);
}
