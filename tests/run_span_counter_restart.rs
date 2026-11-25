//! A Codex session two runs share, where the resumed process restarts the
//! cumulative token total: the runs' spans and the remainder still conserve
//! the split's session figure.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

const CODEX_SESSION: &str = "00000000-0000-7000-8000-00000000a6e1";
const COUNTERS: [&str; 5] = ["input", "output", "reasoning", "cache_read", "cache_write"];
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One request's usage as Codex writes it: the request alone, and the
/// process's cumulative total.
fn usage(input: u64, cached: u64, output: u64, reasoning: u64) -> Value {
    json!({"input_tokens":input,"cached_input_tokens":cached,"cache_write_input_tokens":0,
        "output_tokens":output,"reasoning_output_tokens":reasoning,"total_tokens":input + output})
}

/// Two `codex exec` processes on one thread. Each attributes its requests in
/// a `token_usage_record` and follows each with a `token_count` whose
/// `total_token_usage` is cumulative for that process only, so the second
/// process's total starts again from its first request.
fn codex_recording() -> String {
    let mut records = vec![
        json!({"timestamp":"2026-01-01T10:00:00.000Z","type":"session_meta",
        "payload":{"session_id":CODEX_SESSION,"id":CODEX_SESSION,"timestamp":"2026-01-01T10:00:00.000Z",
            "cwd":"/fixtures/project","originator":"codex_exec","source":"exec","model_provider":"openai"}}),
    ];
    let mut thread = [0_u64; 4];
    // (start, process requests as (at, input, cached, output, reasoning))
    let processes = [
        (
            "2026-01-01T10:00:00.100Z",
            "turn-a",
            [
                ("2026-01-01T10:01:00.000Z", 1000, 0, 50, 10),
                ("2026-01-01T10:02:00.000Z", 1500, 900, 70, 20),
            ],
        ),
        (
            "2026-01-01T12:00:00.100Z",
            "turn-b",
            [
                ("2026-01-01T12:01:00.000Z", 1200, 800, 40, 15),
                ("2026-01-01T12:02:00.000Z", 1400, 1100, 30, 5),
            ],
        ),
    ];
    for (n, (start, turn, requests)) in processes.into_iter().enumerate() {
        records.push(json!({"timestamp":start,"type":"event_msg",
            "payload":{"type":"task_started","turn_id":turn,"model_context_window":272000}}));
        records.push(json!({"timestamp":start,"type":"turn_context",
            "payload":{"turn_id":turn,"cwd":"/fixtures/project","model":"codex-fixture","effort":"high"}}));
        records.push(
            json!({"timestamp":start,"type":"response_item","payload":{"type":"message",
            "role":"user","content":[{"type":"input_text","text":"Work on the fixture."}]}}),
        );
        let mut process = [0_u64; 4];
        for (r, (at, input, cached, output, reasoning)) in requests.into_iter().enumerate() {
            for (sum, value) in process.iter_mut().zip([input, cached, output, reasoning]) {
                *sum += value;
            }
            for (sum, value) in thread.iter_mut().zip([input, cached, output, reasoning]) {
                *sum += value;
            }
            let last = usage(input, cached, output, reasoning);
            records.push(
                json!({"timestamp":at,"type":"token_usage_record","payload":{
                "thread_id":CODEX_SESSION,"session_id":CODEX_SESSION,"turn_id":turn,
                "response_id":format!("resp_fixture_{n}_{r}"),"usage":last,"turn_token_usage":last,
                "thread_token_usage":usage(thread[0], thread[1], thread[2], thread[3])}}),
            );
            records.push(
                json!({"timestamp":at,"type":"event_msg","payload":{"type":"token_count",
                "info":{"total_token_usage":usage(process[0], process[1], process[2], process[3]),
                    "last_token_usage":last,"model_context_window":272000}}}),
            );
        }
        let done = if n == 0 {
            "2026-01-01T10:03:00.000Z"
        } else {
            "2026-01-01T12:03:00.000Z"
        };
        records.push(json!({"timestamp":done,"type":"event_msg",
            "payload":{"type":"task_complete","turn_id":turn,"last_agent_message":"Done."}}));
    }
    records.iter().map(|record| format!("{record}\n")).collect()
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/run-span-counter-restart-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        fs::create_dir_all(&bin).unwrap();
        // Harness registration is not under test; a failing authority keeps
        // status from consulting the host's.
        executable::write_executable(&bin.join("agent-status"), "#!/bin/sh\nexit 1\n");
        let recording = state.join(format!(
            "codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-{CODEX_SESSION}.jsonl"
        ));
        fs::create_dir_all(recording.parent().unwrap()).unwrap();
        fs::write(recording, codex_recording()).unwrap();
        for (handle, mode, start, end) in [
            (
                "origin",
                "run",
                "2026-01-01T10:00:00Z",
                "2026-01-01T10:05:00Z",
            ),
            (
                "resumed",
                "resume",
                "2026-01-01T12:00:00Z",
                "2026-01-01T12:05:00Z",
            ),
        ] {
            let dir = state.join("agent-delegate/runs").join(handle);
            fs::create_dir_all(&dir).unwrap();
            let meta = json!({
                "route":{"backend":"codex","effort":"low","model":"fixture-model","profile":"implement",
                    "provider":"fixture","route_version":"fixture","stability":"stable"},
                "backend":"codex","mode":mode,"program":"fixture","argv":[],
                "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
                "label":"series","session_id":CODEX_SESSION,
                "start_timestamp":start,"first_output_deadline":start,"child_pid":null
            });
            fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
            fs::write(
                dir.join("exit"),
                json!({"kind":"exited","status":0,"end_timestamp":end}).to_string(),
            )
            .unwrap();
        }
        Self { root, bin, state }
    }

    fn usage(&self, handle: &str) -> Value {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(["status", handle, "--json"])
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("OPENCODE_DATA_DIR", self.root.join("opencode"))
            .env_remove("TAPES_PRICES")
            .env_remove("CODEX_THREAD_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["usage"].clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn tokens(measurement: &Value, counter: &str) -> u64 {
    measurement["tokens"][counter].as_u64().unwrap_or(0)
}

/// Claim: when the resumed run's process restarts Codex's cumulative total,
/// each run's span is its own requests and the spans plus the remainder equal
/// `split.session` on every counter. Rejects a `split.session` that is only
/// the total recorded since the restart, which the runs' spans exceed.
#[test]
fn spans_and_remainder_conserve_a_session_whose_codex_counter_restarts() {
    let fixture = Fixture::new();
    let origin = fixture.usage("origin");
    let resumed = fixture.usage("resumed");
    let split = &resumed["split"];
    assert_eq!(
        tokens(&origin["run_span"]["measurement"], "input"),
        2500,
        "{origin}"
    );
    assert_eq!(
        tokens(&resumed["run_span"]["measurement"], "input"),
        2600,
        "{resumed}"
    );
    assert_eq!(split["remainder"]["requests"], 0, "{split}");
    assert_eq!(split["session"]["requests"], 4, "{split}");
    for counter in COUNTERS {
        let spans: u64 = split["spans"]
            .as_array()
            .unwrap()
            .iter()
            .map(|span| tokens(&span["measurement"], counter))
            .sum();
        assert_eq!(
            spans + tokens(&split["remainder"]["measurement"], counter),
            tokens(&split["session"]["measurement"], counter),
            "{counter}: the runs' spans and the remainder conserve the session: {split}"
        );
    }
    assert_eq!(tokens(&split["session"]["measurement"], "input"), 5100);
}
