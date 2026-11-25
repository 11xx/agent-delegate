//! Which sessions a fleet usage total sums and which it bounds, read from
//! synthetic native recordings that relate some sessions and not others.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use chrono::{Duration as Span, Utc};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

const FIRST: &str = "00000000-0000-4000-8000-0000000000a1";
const SECOND: &str = "00000000-0000-4000-8000-0000000000a2";
const THIRD: &str = "00000000-0000-4000-8000-0000000000a3";
const FORK: &str = "00000000-0000-4000-8000-0000000000af";
const PI_PARENT: &str = "00000000-0000-4000-8000-0000000000b1";
const PI_FORK: &str = "00000000-0000-4000-8000-0000000000bf";
const PI_OTHER: &str = "00000000-0000-4000-8000-0000000000b2";
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Claude records of one conversation: two requests, the first `10 * scale`
/// tokens per unit and the second `scale`. `tag` names its message uuids and
/// request ids, so conversations with distinct tags share none.
fn claude_records(session: &str, tag: &str, scale: u64) -> Vec<Value> {
    let request = |n: usize, parent: &str, at: &str, tokens: u64| {
        json!({"type":"assistant","sessionId":session,"uuid":format!("{tag}-a{n}"),
            "requestId":format!("req-{tag}-{n}"),"parentUuid":parent,"timestamp":at,
            "cwd":"/fixtures/project","message":{"id":format!("msg-{tag}-{n}"),"role":"assistant",
            "model":"claude-fixture","usage":{"input_tokens":tokens,"output_tokens":2*tokens,
            "cache_read_input_tokens":3*tokens,"cache_creation_input_tokens":4*tokens},
            "content":[{"type":"text","text":"Fixture step."}]}})
    };
    let user = |n: usize, parent: Value, at: &str| {
        json!({"type":"user","sessionId":session,"uuid":format!("{tag}-u{n}"),"parentUuid":parent,
            "timestamp":at,"cwd":"/fixtures/project",
            "message":{"role":"user","content":"Continue the fixture."}})
    };
    vec![
        user(1, Value::Null, "2026-01-01T10:00:00Z"),
        request(1, &format!("{tag}-u1"), "2026-01-01T10:00:01Z", 10 * scale),
        user(2, json!(format!("{tag}-a1")), "2026-01-01T10:00:02Z"),
        request(2, &format!("{tag}-u2"), "2026-01-01T10:00:03Z", scale),
    ]
}

/// A Claude fork: its origin's records unchanged but for the session id, as
/// Claude writes a forked conversation, then one request of its own.
fn claude_fork(origin: &[Value], session: &str, tokens: u64) -> Vec<Value> {
    let mut records: Vec<Value> = origin
        .iter()
        .map(|record| {
            let mut copy = record.clone();
            copy["sessionId"] = json!(session);
            copy
        })
        .collect();
    records.push(
        json!({"type":"user","sessionId":session,"uuid":"fork-u3","parentUuid":"one-a2",
        "timestamp":"2026-01-01T11:00:00Z","cwd":"/fixtures/project",
        "message":{"role":"user","content":"Continue the fork."}}),
    );
    records.push(
        json!({"type":"assistant","sessionId":session,"uuid":"fork-a3",
        "requestId":"req-fork-3","parentUuid":"fork-u3","timestamp":"2026-01-01T11:00:01Z",
        "cwd":"/fixtures/project","message":{"id":"msg-fork-3","role":"assistant",
        "model":"claude-fixture","usage":{"input_tokens":tokens,"output_tokens":2*tokens,
        "cache_read_input_tokens":3*tokens,"cache_creation_input_tokens":4*tokens},
        "content":[{"type":"text","text":"Fork step."}]}}),
    );
    records
}

/// A Pi session's entries after its header: one request costing `cost`.
fn pi_entries(tag: &str, tokens: u64, cost: f64) -> Vec<Value> {
    vec![
        json!({"type":"model_change","id":format!("{tag}-model"),"parentId":null,
            "timestamp":"2026-01-01T10:00:00Z","provider":"fixture","modelId":"pi-fixture"}),
        json!({"type":"message","id":format!("{tag}-user"),"parentId":format!("{tag}-model"),
            "timestamp":"2026-01-01T10:00:01Z","message":{"role":"user",
            "content":[{"type":"text","text":"Inspect the fixture."}]}}),
        json!({"type":"message","id":format!("{tag}-assistant"),"parentId":format!("{tag}-user"),
            "timestamp":"2026-01-01T10:00:02Z","message":{"role":"assistant","provider":"fixture",
            "model":"pi-fixture","usage":{"input":tokens,"output":2*tokens,"cacheRead":3*tokens,
            "cacheWrite":0,"totalTokens":6*tokens,"cost":{"total":cost}},
            "content":[{"type":"text","text":"Fixture step."}]}}),
    ]
}

fn pi_header(session: &str, parent: Option<&Path>) -> Value {
    let mut header = json!({"type":"session","version":3,"id":session,
        "timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project"});
    if let Some(parent) = parent {
        header["parentSession"] = json!(parent.display().to_string());
    }
    header
}

fn lines(records: &[Value]) -> String {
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
            "target/fleet-usage-overlap-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        // Harness registration is not under test; a failing authority keeps
        // the read from consulting the host's.
        executable::write_executable(&bin.join("agent-status"), "#!/bin/sh\nexit 1\n");
        Self { root, bin, state }
    }

    fn claude(&self, session: &str, records: &[Value]) {
        self.record(
            &format!("claude/projects/project/{session}.jsonl"),
            &lines(records),
        );
    }

    /// Write a Pi session under Pi's `<timestamp>_<uuid>.jsonl` naming,
    /// answering its path.
    fn pi(&self, session: &str, records: &[Value]) -> PathBuf {
        self.record(
            &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{session}.jsonl"),
            &lines(records),
        )
    }

    fn record(&self, relative: &str, body: &str) -> PathBuf {
        let path = self.state.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, body).unwrap();
        path
    }

    /// A run that executed in `session` and exited.
    fn run(&self, handle: &str, backend: &str, session: &str) {
        let dir = self.state.join("agent-delegate/runs").join(handle);
        fs::create_dir_all(&dir).unwrap();
        let now = Utc::now();
        let started = now - Span::minutes(30);
        let meta = json!({
            "route":{"backend":backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":backend,"mode":"run","program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":"fixture","session_id":session,"parent_handle":null,
            "start_timestamp":started,"first_output_deadline":started + Span::minutes(1),
            "child_pid":null
        });
        fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
        fs::write(
            dir.join("exit"),
            json!({"kind":"exited","status":0,"end_timestamp":now - Span::minutes(20)}).to_string(),
        )
        .unwrap();
    }

    /// Round prices, no vendor's: a cache write of unrecorded TTL lies
    /// between the 5-minute and the 1-hour rate.
    fn prices(&self) -> PathBuf {
        let path = self.root.join("prices.toml");
        fs::write(
            &path,
            "schema = \"tapes-price-table/1\"\ncurrency = \"USD\"\n\n[[models]]\n\
             id = \"claude-fixture\"\neffective = 2026-01-01\nsource = \"fixture\"\n\
             per_million = { uncached_input = 1.0, cache_read = 1.0, cache_write_5m = 1.0, \
             cache_write_1h = 2.0, output = 1.0 }\n",
        )
        .unwrap();
        path
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args(args)
            .env("PATH", path)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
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
            .env_remove("TAPES_PRICES");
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

    fn stdout(&self, args: &[&str]) -> Vec<u8> {
        let output = self.command(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    }

    fn fleet(&self, extra: &[&str]) -> Value {
        let mut args = vec!["list", "--usage", "--all", "--json"];
        args.extend(extra);
        serde_json::from_slice(&self.stdout(&args)).unwrap()
    }

    fn text(&self) -> String {
        String::from_utf8(self.stdout(&["list", "--usage", "--all"])).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn total<'a>(fleet: &'a Value, harness: &str) -> &'a Value {
    fleet["totals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|total| total["harness"] == harness)
        .unwrap_or_else(|| panic!("no {harness} total in {fleet}"))
}

fn notes(total: &Value) -> Vec<&str> {
    total["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect()
}

/// Claim: sessions whose recordings declare no relation and share no id are
/// summed exactly, with disjointness stated as inferred from absent copy
/// evidence. Rejects bounding every partition of more than one session from
/// its largest session to the sum.
#[test]
fn unrelated_sessions_sum_exactly_with_inferred_disjointness() {
    let fixture = Fixture::new();
    for (handle, session, tag, scale) in [
        ("first", FIRST, "one", 1),
        ("second", SECOND, "two", 10),
        ("third", THIRD, "three", 100),
    ] {
        fixture.claude(session, &claude_records(session, tag, scale));
        fixture.run(handle, "claude", session);
    }
    let fleet = fixture.fleet(&[]);
    let claude = total(&fleet, "claude");
    assert_eq!(claude["sessions"], 3, "{claude}");
    let input = &claude["counters"]["input"];
    assert_eq!(input["amount"], 11 + 110 + 1100, "{claude}");
    assert_eq!(input["at_least"], 1221, "{claude}");
    assert_eq!(input["at_most"], 1221, "{claude}");
    assert_eq!(input["complete"], true, "{claude}");
    assert_eq!(claude["tokens"]["input"], 1221, "{claude}");
    assert_eq!(claude["coverage"]["overlapping"], 0, "{claude}");
    assert_eq!(
        claude["overlap"],
        json!({"disjointness":"inferred-from-absent-copy-evidence"}),
        "{claude}"
    );
    assert!(!notes(claude).contains(&"session-overlap-unresolved"));
    let tokens = &fleet["token_totals"][0]["categories"]["uncached_input"];
    assert_eq!(tokens["amount"], 1221, "{fleet}");
    assert_eq!(fleet["schema"], "agent-delegate-usage/3");
    let text = fixture.text();
    assert!(
        text.contains("input 1221 (complete)")
            && text.contains("sessions disjoint inferred-from-absent-copy-evidence"),
        "{text}"
    );
}

/// Claim: a Claude fork, whose copied history shares its origin's message
/// uuids and request ids, forms an overlap group with its origin, and only
/// that group is bounded: from its larger member plus the unrelated session,
/// up to the sum. Rejects both summing the pair and bounding the unrelated
/// session with it, which takes the largest session alone as the floor.
#[test]
fn a_claude_fork_pair_bounds_only_that_pair() {
    let fixture = Fixture::new();
    let origin = claude_records(FIRST, "one", 1);
    fixture.claude(FIRST, &origin);
    fixture.claude(FORK, &claude_fork(&origin, FORK, 5));
    fixture.claude(THIRD, &claude_records(THIRD, "three", 100));
    for (handle, session) in [("origin", FIRST), ("fork", FORK), ("other", THIRD)] {
        fixture.run(handle, "claude", session);
    }
    let fleet = fixture.fleet(&[]);
    let claude = total(&fleet, "claude");
    let input = &claude["counters"]["input"];
    // The origin holds 11, the fork 11 + 5 and the unrelated session 1100.
    assert!(input["amount"].is_null(), "{claude}");
    assert!(input["known_subtotal"].is_null(), "{claude}");
    assert_eq!(input["at_least"], 16 + 1100, "{claude}");
    assert_eq!(input["at_most"], 11 + 16 + 1100, "{claude}");
    assert_eq!(claude["coverage"]["overlapping"], 2, "{claude}");
    let overlap = &claude["overlap"];
    assert_eq!(
        overlap["disjointness"], "inferred-from-absent-copy-evidence",
        "{overlap}"
    );
    let related = &overlap["related"];
    assert_eq!(related.as_array().map(Vec::len), Some(1), "{overlap}");
    assert_eq!(related[0]["sessions"], json!([FIRST, FORK]), "{overlap}");
    assert_eq!(
        related[0]["evidence"],
        json!(["shared-request-id", "shared-message-uuid"]),
        "{overlap}"
    );
    assert_eq!(related[0]["union"], "withheld", "{overlap}");
    assert!(notes(claude).contains(&"session-overlap-unresolved"));
    let tokens = &fleet["token_totals"][0]["categories"]["uncached_input"];
    assert_eq!(tokens["at_least"], 1116, "{fleet}");
    let text = fixture.text();
    assert!(
        text.contains("overlap group of 2 sessions by shared-request-id+shared-message-uuid"),
        "{text}"
    );
}

/// Claim: a Pi fork whose header names its parent's recording is grouped with
/// that parent alone, and harness money is bounded per group: at least the
/// larger member plus the unrelated session, at most the sum of the members'
/// complete amounts. Rejects taking the largest session alone as the floor.
/// The upper bound is the sum of complete amounts whether or not sessions
/// overlap, so it is given wherever every member's amount is complete.
#[test]
fn a_pi_fork_bounds_money_by_its_pair_and_adds_the_unrelated_session() {
    let fixture = Fixture::new();
    let mut parent = vec![pi_header(PI_PARENT, None)];
    parent.extend(pi_entries("parent", 10, 0.5));
    let parent_path = fixture.pi(PI_PARENT, &parent);
    // A Pi fork keeps the parent's entries and names the parent's recording
    // in its header.
    let mut fork = vec![pi_header(PI_FORK, Some(&parent_path))];
    fork.extend(pi_entries("parent", 10, 0.5));
    let mut own = pi_entries("fork", 1, 0.25);
    own[0]["parentId"] = json!("parent-assistant");
    fork.extend(own);
    fixture.pi(PI_FORK, &fork);
    let mut other = vec![pi_header(PI_OTHER, None)];
    other.extend(pi_entries("other", 100, 2.0));
    fixture.pi(PI_OTHER, &other);
    for (handle, session) in [
        ("parent", PI_PARENT),
        ("fork", PI_FORK),
        ("other", PI_OTHER),
    ] {
        fixture.run(handle, "pi", session);
    }
    let fleet = fixture.fleet(&[]);
    let pi = total(&fleet, "pi");
    let money = &pi["money"][0];
    assert!(money["amount"].is_null(), "{money}");
    assert!(money["known_subtotal"].is_null(), "{money}");
    assert_eq!(money["at_least"], 0.75 + 2.0, "{money}");
    assert_eq!(money["at_most"], 0.5 + 0.75 + 2.0, "{money}");
    let related = &pi["overlap"]["related"];
    assert_eq!(related.as_array().map(Vec::len), Some(1), "{pi}");
    assert_eq!(related[0]["sessions"], json!([PI_PARENT, PI_FORK]), "{pi}");
    assert_eq!(related[0]["evidence"], json!(["declared-fork"]), "{pi}");
}

/// Claim: a list-price estimate whose only qualification is a cache write of
/// unrecorded TTL, priced between its rates, keeps its upper bound in the
/// total, so the total's upper bound is the sum of the figures' upper bounds
/// wherever the token counters' bound is given. Rejects withholding the
/// total's upper bound because a figure is bounded rather than exact.
#[test]
fn a_list_price_between_rates_keeps_the_total_upper_bound() {
    let fixture = Fixture::new();
    for (handle, session, tag, scale) in [("first", FIRST, "one", 1), ("second", SECOND, "two", 10)]
    {
        fixture.claude(session, &claude_records(session, tag, scale));
        fixture.run(handle, "claude", session);
    }
    let prices = fixture.prices();
    let fleet = fixture.fleet(&["--prices", prices.to_str().unwrap()]);
    let claude = total(&fleet, "claude");
    assert_eq!(claude["counters"]["cache_write"]["at_most"], 44 + 440);
    let estimate = &claude["list_price_estimate"];
    // Per million tokens: 1 for every category but a 1-hour cache write,
    // which costs 2. The sessions hold 121 uncached input, 242 output, 363
    // cache read and 484 cache write tokens.
    let low = (121.0 + 242.0 + 363.0 + 484.0) / 1e6;
    let high = (121.0 + 242.0 + 363.0 + 2.0 * 484.0) / 1e6;
    let close = |value: &Value, expected: f64| {
        value
            .as_f64()
            .is_some_and(|value| (value - expected).abs() < 1e-12)
    };
    assert!(close(&estimate["at_least"], low), "{estimate}");
    assert!(close(&estimate["at_most"], high), "{estimate}");
    assert!(estimate["amount"].is_null(), "{estimate}");
    assert_eq!(estimate["missing"], 0, "{estimate}");
}
