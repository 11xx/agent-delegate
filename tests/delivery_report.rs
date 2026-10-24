//! The delivery report's attribution of a Codex caller's provider requests,
//! read from recorded stages and the caller's own rollouts.
//!
//! Each fixture writes finished runs' event logs and the thread's rollouts
//! directly, at fixed times, and reads them back through
//! `agent-delegate delivery --json`.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const THREAD: &str = "019f0000-0000-7000-8000-0000000000d1";

const CALLER_VARIABLES: [&str; 6] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
];

/// A time `seconds` after 2026-10-24T12:00:00Z.
fn ts(seconds: f64) -> String {
    format!("2026-10-24T12:00:{seconds:06.3}Z")
}

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/delivery-report-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    /// A finished run of the thread, collected, whose log then holds
    /// `stages`: (seconds, stage, adapter) each.
    fn run(&self, handle: &str, stages: &[(f64, &str, &str)]) {
        let dir = self.root.join("state/agent-delegate/runs").join(handle);
        fs::create_dir_all(&dir).unwrap();
        let caller = json!({"harness": "codex", "session": THREAD});
        let end = json!({"status": 0, "reason": null, "end_timestamp": ts(0.0), "signal": null});
        let event = |seq: usize, kind: &str, at: f64, data: Value| {
            json!({"schema": "agent-delegate-run-event/2", "handle": handle, "seq": seq,
                "id": format!("{handle}#{seq}"), "ts": ts(at), "attempt": 1, "kind": kind,
                "caller": caller, "data": data, "synthesized": false})
        };
        let mut events = vec![
            event(1, "dispatched", 0.0, json!({})),
            event(2, "exited", 0.0, end.clone()),
            event(
                3,
                "acknowledged",
                0.0,
                json!({"consumer": "collect", "through_seq": 2}),
            ),
        ];
        for (at, stage, adapter) in stages {
            events.push(event(
                events.len() + 1,
                "notified",
                *at,
                json!({"consumer": "codex-hook", "stage": stage, "adapter": adapter,
                    "caller": caller, "detail": null}),
            ));
        }
        let log: String = events.iter().map(|event| format!("{event}\n")).collect();
        fs::write(dir.join("events.jsonl"), log).unwrap();
        fs::write(dir.join("exit"), end.to_string()).unwrap();
        fs::write(dir.join("log"), "").unwrap();
        fs::write(dir.join("report"), "done\n").unwrap();
        let meta = json!({
            "route": {"backend": "claude", "effort": "low", "model": "fixture", "profile": "implement",
                "provider": "fixture", "route_version": "fixture", "stability": "stable"},
            "backend": "claude", "mode": "run", "program": "true", "argv": [],
            "cwd": self.root, "repo": self.root, "brief_path": dir.join("brief"), "label": handle,
            "caller": caller, "start_timestamp": ts(0.0), "first_output_deadline": ts(0.0),
        });
        fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
    }

    /// Write a rollout of the thread named `name`, its session header first,
    /// last modified `modified` seconds after the epoch.
    fn rollout(&self, name: &str, records: &[Value], modified: u64) {
        let path = self.root.join("codex/sessions/2026/10/24").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let header =
            json!({"timestamp": ts(0.0), "type": "session_meta", "payload": {"id": THREAD}});
        let text: String = std::iter::once(&header)
            .chain(records)
            .map(|record| format!("{record}\n"))
            .collect();
        fs::write(&path, text).unwrap();
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(modified))
            .unwrap();
    }

    fn report(&self) -> Value {
        self.report_with(&[])
    }

    /// [`Fixture::report`] with only stages observed `seconds` or more
    /// after 2026-10-24T12:00:00Z shown, through `--since`.
    fn report_since(&self, seconds: i64) -> Value {
        let anchor: DateTime<Utc> = ts(0.0).parse().unwrap();
        let window = (Utc::now() - anchor).num_seconds() - seconds;
        self.report_with(&["--since", &format!("{window}s")])
    }

    fn report_with(&self, args: &[&str]) -> Value {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args(["delivery", "--caller-session", THREAD, "--json"])
            .args(args)
            .env("HOME", self.root.join("home"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env("PI_CODING_AGENT_DIR", self.root.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"));
        for name in CALLER_VARIABLES {
            command.env_remove(name);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "delivery failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["callers"].as_array().unwrap().len(), 1, "{report:#}");
        report["callers"][0].clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn record(at: f64, kind: &str, payload: Value) -> Value {
    json!({"timestamp": ts(at), "type": kind, "payload": payload})
}

fn queue_turn(at: f64, turn: &str) -> Value {
    record(
        at,
        "event_msg",
        json!({"type": "task_started", "turn_id": turn, "turn_attribution": {"turn_trigger": "queue"}}),
    )
}

fn complete(at: f64, turn: &str) -> Value {
    record(
        at,
        "event_msg",
        json!({"type": "task_complete", "turn_id": turn}),
    )
}

fn tokens(at: f64, total: u64) -> Value {
    record(
        at,
        "event_msg",
        json!({"type": "token_count", "info": {
            "total_token_usage": {"input_tokens": total, "output_tokens": 0, "total_tokens": total},
            "last_token_usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}}}),
    )
}

fn usage_record(at: f64, turn: &str, response: &str) -> Value {
    let usage = json!({"input_tokens": 1000, "cached_input_tokens": 0, "output_tokens": 10,
        "reasoning_output_tokens": 0, "total_tokens": 1010});
    record(
        at,
        "token_usage_record",
        json!({"thread_id": THREAD, "turn_id": turn, "response_id": response,
            "usage": usage, "turn_token_usage": usage, "thread_token_usage": usage}),
    )
}

fn rollout_name(stamp: &str, suffix: Option<&str>) -> String {
    match suffix {
        Some(suffix) => format!("rollout-2026-10-24T{stamp}-{THREAD}_{suffix}.jsonl"),
        None => format!("rollout-2026-10-24T{stamp}-{THREAD}.jsonl"),
    }
}

/// Each wake turn as (turn, run, requests, outcome).
fn wakes(caller: &Value) -> Vec<(String, Value, u64, String)> {
    caller["wakes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|wake| {
            (
                wake["turn"].as_str().unwrap().to_owned(),
                wake["run"].clone(),
                wake["requests"].as_u64().unwrap(),
                wake["outcome"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Each run as (run, requests, reason).
fn runs(caller: &Value) -> Vec<(String, Value, Value)> {
    caller["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|run| {
            (
                run["run"].as_str().unwrap().to_owned(),
                run["requests"].clone(),
                run.get("requests_reason").cloned().unwrap_or(Value::Null),
            )
        })
        .collect()
}

/// Claim: a pre-sampling remote compaction in a wake turn the hook then
/// blocked is one provider request, counted from its usage record although
/// Codex's cumulative `token_count` total stands still for it. Rejects a
/// count of total advances alone, which reports a blocked wake that paid for
/// a compaction as costing nothing.
#[test]
fn a_compaction_before_a_blocked_wake_counts_as_a_request() {
    let fixture = Fixture::new();
    fixture.run(
        "run-compact",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
            (4.0, "suppressed", "codex-hook"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            tokens(0.5, 100),
            queue_turn(3.0, "compact-turn"),
            usage_record(3.1, "compact-turn", "resp_compaction"),
            record(
                3.2,
                "compacted",
                json!({"message": "", "compaction_response_id": "resp_compaction", "replacement_history": []}),
            ),
            tokens(3.3, 100),
            complete(5.0, "compact-turn"),
        ],
        1000,
    );

    let caller = fixture.report();
    assert_eq!(caller["requests"], 1, "{caller:#}");
    assert_eq!(caller["carrying_nothing_new"], 1, "{caller:#}");
    assert_eq!(caller["request_basis"], "usage-records", "{caller:#}");
    assert_eq!(
        wakes(&caller),
        [(
            "compact-turn".to_owned(),
            json!("run-compact"),
            1,
            "suppressed".to_owned()
        )]
    );
}

/// Claim: where the rollout holds usage records, a turn's requests are its
/// distinct response ids: a repeated record is one request, and the
/// `token_count` events mirroring the same requests add none. Rejects
/// counting both records and their mirrors.
#[test]
fn usage_records_count_once_beside_their_token_count_mirrors() {
    let fixture = Fixture::new();
    fixture.run(
        "run-wake",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
            (3.05, "context-emitted", "codex-hook"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(3.0, "wake-turn"),
            usage_record(3.1, "wake-turn", "resp_1"),
            tokens(3.2, 1010),
            usage_record(3.3, "wake-turn", "resp_2"),
            tokens(3.4, 2020),
            usage_record(3.5, "wake-turn", "resp_2"),
            complete(3.6, "wake-turn"),
        ],
        1000,
    );

    let caller = fixture.report();
    assert_eq!(caller["requests"], 2, "{caller:#}");
    assert_eq!(caller["carrying_nothing_new"], 0, "{caller:#}");
}

/// Claim: a rollout without usage records counts the `token_count` events
/// that advance the cumulative total, and says that is its basis. Rejects a
/// legacy recording read as costing nothing, or read without naming the
/// weaker basis.
#[test]
fn a_rollout_without_usage_records_counts_total_advances() {
    let fixture = Fixture::new();
    fixture.run(
        "run-wake",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(3.0, "wake-turn"),
            tokens(3.1, 10),
            tokens(3.2, 10),
            tokens(3.3, 20),
            complete(3.4, "wake-turn"),
        ],
        1000,
    );

    let caller = fixture.report();
    assert_eq!(caller["requests"], 2, "{caller:#}");
    assert_eq!(
        caller["request_basis"], "token-count-advances",
        "{caller:#}"
    );
}

/// Claim: once a thread continues in a newer rollout, a wake released before
/// it claims its turn in the earlier rollout, and the newer rollout's turn
/// stays with the wake that opened it. Rejects reading only the newest
/// occurrence, which lets an old wake take a resumed thread's new turn and
/// leaves the new wake unattributed.
#[test]
fn an_earlier_wake_keeps_its_turn_in_the_earlier_rollout() {
    let fixture = Fixture::new();
    fixture.run(
        "run-old",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.run(
        "run-new",
        &[
            (10.0, "released", "codex-watch"),
            (11.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(3.0, "old-turn"),
            tokens(3.1, 10),
            complete(3.2, "old-turn"),
        ],
        1000,
    );
    fixture.rollout(
        &rollout_name("12-00-10", Some("019f0000-0000-7000-8000-0000000000d2")),
        &[
            queue_turn(12.0, "new-turn"),
            tokens(12.1, 20),
            tokens(12.2, 30),
            complete(12.3, "new-turn"),
        ],
        2000,
    );

    let caller = fixture.report();
    assert_eq!(
        wakes(&caller),
        [
            (
                "old-turn".to_owned(),
                json!("run-old"),
                1,
                "nothing".to_owned()
            ),
            (
                "new-turn".to_owned(),
                json!("run-new"),
                2,
                "nothing".to_owned()
            ),
        ],
        "{caller:#}"
    );
    assert_eq!(caller["requests"], 3, "{caller:#}");
    assert_eq!(
        runs(&caller),
        [
            ("run-new".to_owned(), json!(2), Value::Null),
            ("run-old".to_owned(), json!(1), Value::Null),
        ]
    );
}

/// Claim: wakes whose queue submissions overlap in time, with no recorded
/// identity tying a wake to its turn, have their turns counted for the
/// caller but owned by neither run: each run reads `ambiguous`. Rejects
/// assigning turns in release order, which swaps the requests of a watcher
/// that released first and queued last.
#[test]
fn overlapping_submissions_read_as_ambiguous() {
    let fixture = Fixture::new();
    fixture.run(
        "run-a",
        &[
            (1.0, "released", "codex-watch"),
            (5.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.run(
        "run-b",
        &[
            (2.0, "released", "codex-watch"),
            (3.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(4.0, "b-first"),
            tokens(4.1, 10),
            complete(4.2, "b-first"),
            queue_turn(6.0, "a-second"),
            tokens(6.1, 20),
            tokens(6.2, 30),
            complete(6.3, "a-second"),
        ],
        1000,
    );

    let caller = fixture.report();
    assert_eq!(caller["requests"], 3, "{caller:#}");
    assert_eq!(
        runs(&caller),
        [
            ("run-a".to_owned(), Value::Null, json!("ambiguous")),
            ("run-b".to_owned(), Value::Null, json!("ambiguous")),
        ],
        "{caller:#}"
    );
    for wake in caller["wakes"].as_array().unwrap() {
        assert_eq!(wake["run"], Value::Null, "{caller:#}");
        assert_eq!(wake["ambiguous_among"], json!(["run-a", "run-b"]));
    }
}

/// Claim: wakes whose submissions do not overlap keep their own turns, in
/// order. Rejects an ambiguity rule that withholds attribution from every
/// pair of wakes.
#[test]
fn sequential_submissions_keep_their_own_turns() {
    let fixture = Fixture::new();
    fixture.run(
        "run-a",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.run(
        "run-b",
        &[
            (3.0, "released", "codex-watch"),
            (4.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(2.5, "a-turn"),
            tokens(2.6, 10),
            complete(2.7, "a-turn"),
            queue_turn(5.0, "b-turn"),
            tokens(5.1, 20),
            tokens(5.2, 30),
            complete(5.3, "b-turn"),
        ],
        1000,
    );

    let caller = fixture.report();
    assert_eq!(
        runs(&caller),
        [
            ("run-a".to_owned(), json!(1), Value::Null),
            ("run-b".to_owned(), json!(2), Value::Null),
        ],
        "{caller:#}"
    );
}

/// Claim: a `--since` cutoff falling inside one wake's submission leaves the
/// overlapping submissions ambiguous, as the whole history reads, while the
/// release before the cutoff is not shown. Rejects matching turns on only
/// the stages within the cutoff, which reads the cut-off wake's submission
/// as starting at its acceptance and swaps the two runs' turns with exact
/// counts.
#[test]
fn a_cutoff_inside_a_submission_keeps_it_ambiguous() {
    let fixture = Fixture::new();
    fixture.run(
        "run-a",
        &[
            (1.0, "released", "codex-watch"),
            (30.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.run(
        "run-b",
        &[
            (10.0, "released", "codex-watch"),
            (20.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(25.0, "a-first"),
            tokens(25.1, 10),
            complete(25.2, "a-first"),
            queue_turn(35.0, "b-second"),
            tokens(35.1, 20),
            tokens(35.2, 30),
            complete(35.3, "b-second"),
        ],
        1000,
    );

    let caller = fixture.report_since(5);
    assert_eq!(caller["requests"], 3, "{caller:#}");
    assert_eq!(
        runs(&caller),
        [
            ("run-a".to_owned(), Value::Null, json!("ambiguous")),
            ("run-b".to_owned(), Value::Null, json!("ambiguous")),
        ],
        "{caller:#}"
    );
    for wake in caller["wakes"].as_array().unwrap() {
        assert_eq!(wake["run"], Value::Null, "{caller:#}");
        assert_eq!(wake["ambiguous_among"], json!(["run-a", "run-b"]));
    }
    let shown: Vec<_> = caller["runs"][0]["stages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stage| stage["stage"].as_str().unwrap())
        .collect();
    assert_eq!(shown, ["transport-accepted"], "{caller:#}");
}

/// Claim: a wake wholly before a `--since` cutoff keeps the turn it opened
/// after the cutoff, so a later wake shown in the window owns only its own.
/// Rejects matching turns on only the stages within the cutoff, which hands
/// the earlier wake's turn to the later one.
#[test]
fn a_wake_before_the_cutoff_keeps_its_later_turn() {
    let fixture = Fixture::new();
    fixture.run(
        "run-c",
        &[
            (1.0, "released", "codex-watch"),
            (2.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.run(
        "run-d",
        &[
            (7.0, "released", "codex-watch"),
            (8.0, "transport-accepted", "codex-watch"),
        ],
    );
    fixture.rollout(
        &rollout_name("12-00-00", None),
        &[
            queue_turn(8.5, "c-turn"),
            tokens(8.6, 10),
            complete(8.7, "c-turn"),
            queue_turn(9.0, "d-turn"),
            tokens(9.1, 20),
            tokens(9.2, 30),
            complete(9.3, "d-turn"),
        ],
        1000,
    );

    let caller = fixture.report_since(5);
    assert_eq!(
        runs(&caller),
        [("run-d".to_owned(), json!(2), Value::Null)],
        "{caller:#}"
    );
    assert_eq!(
        wakes(&caller),
        [("d-turn".to_owned(), json!("run-d"), 2, "nothing".to_owned())],
        "{caller:#}"
    );
}
