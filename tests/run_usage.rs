//! What each delegated run consumed, read from synthetic native recordings.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use chrono::{Duration as Span, Utc};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

const CLAUDE_SESSION: &str = "00000000-0000-4000-8000-0000000000c1";
const OTHER_CLAUDE_SESSION: &str = "00000000-0000-4000-8000-0000000000c2";
const PI_SESSION: &str = "00000000-0000-4000-8000-0000000000e1";
const CODEX_SESSION: &str = "00000000-0000-4000-8000-0000000000d1";
static NEXT: AtomicUsize = AtomicUsize::new(0);

fn claude_recording(session: &str, scale: u64) -> String {
    let request = |uuid: &str, parent: &str, request: &str, at: &str, n: u64| {
        json!({"type":"assistant","sessionId":session,"uuid":uuid,"requestId":request,"parentUuid":parent,
            "timestamp":at,"cwd":"/fixtures/project","message":{"id":format!("msg-{uuid}"),"role":"assistant",
            "model":"claude-fixture","usage":{"input_tokens":n,"output_tokens":2*n,"cache_read_input_tokens":3*n,
            "cache_creation_input_tokens":4*n},"content":[{"type":"text","text":"Fixture step."}]}})
    };
    let user = |uuid: &str, parent: Value, at: &str| {
        json!({"type":"user","sessionId":session,"uuid":uuid,"parentUuid":parent,"timestamp":at,
            "cwd":"/fixtures/project","message":{"role":"user","content":"Continue the fixture."}})
    };
    [
        user("u1", Value::Null, "2026-01-01T10:00:00Z"),
        request("a1", "u1", "req-1", "2026-01-01T10:00:01Z", 10 * scale),
        user("u2", json!("a1"), "2026-01-01T10:00:02Z"),
        request("a2", "u2", "req-2", "2026-01-01T10:00:03Z", scale),
    ]
    .iter()
    .map(|record| format!("{record}\n"))
    .collect()
}

fn pi_recording() -> String {
    let assistant = |id: &str, parent: &str, at: &str, n: u64, cost: f64| {
        json!({"type":"message","id":id,"parentId":parent,"timestamp":at,"message":{"role":"assistant",
            "provider":"fixture","model":"pi-fixture","usage":{"input":n,"output":2*n,"reasoning":n,
            "cacheRead":3*n,"cacheWrite":4*n,"totalTokens":10*n,"cost":{"total":cost}},
            "content":[{"type":"text","text":"Fixture step."}]}})
    };
    [
        json!({"type":"session","version":3,"id":PI_SESSION,"timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project"}),
        json!({"type":"model_change","id":"model-1","parentId":null,"timestamp":"2026-01-01T10:00:00Z","provider":"fixture","modelId":"pi-fixture"}),
        json!({"type":"thinking_level_change","id":"thinking-1","parentId":"model-1","timestamp":"2026-01-01T10:00:00Z","thinkingLevel":"low"}),
        json!({"type":"message","id":"user-1","parentId":"thinking-1","timestamp":"2026-01-01T10:00:01Z","message":{"role":"user","content":[{"type":"text","text":"Inspect the fixture."}]}}),
        assistant("assistant-1", "user-1", "2026-01-01T10:00:02Z", 10, 0.125),
        json!({"type":"message","id":"user-2","parentId":"assistant-1","timestamp":"2026-01-01T10:00:03Z","message":{"role":"user","content":[{"type":"text","text":"Continue."}]}}),
        assistant("assistant-2", "user-2", "2026-01-01T10:00:04Z", 1, 0.25),
    ]
    .iter()
    .map(|record| format!("{record}\n"))
    .collect()
}

fn codex_recording() -> String {
    [
        json!({"timestamp":"2026-01-01T10:00:00Z","type":"session_meta","payload":{"id":CODEX_SESSION,
            "session_id":CODEX_SESSION,"timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project"}}),
        json!({"timestamp":"2026-01-01T10:00:01Z","type":"turn_context","payload":{"cwd":"/fixtures/project","model":"codex-fixture"}}),
        json!({"timestamp":"2026-01-01T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user",
            "content":[{"type":"input_text","text":"Inspect the fixture."}]}}),
        json!({"timestamp":"2026-01-01T10:00:03Z","type":"event_msg","payload":{"type":"token_count","info":{
            "total_token_usage":{"input_tokens":500,"cached_input_tokens":100,"output_tokens":50,"total_tokens":550},
            "last_token_usage":{"input_tokens":500,"cached_input_tokens":100,"output_tokens":50,"total_tokens":550}}}}),
    ]
    .iter()
    .map(|record| format!("{record}\n"))
    .collect()
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
}

struct Run<'a> {
    handle: &'a str,
    backend: &'a str,
    session: Option<&'a str>,
    label: &'a str,
    change: Option<&'a str>,
    mode: &'a str,
    parent: Option<&'a str>,
    /// Minutes before now the run was dispatched.
    started: i64,
    /// Terminal kind and minutes before now the run ended; none while live.
    ended: Option<(&'a str, i64)>,
}

impl Default for Run<'_> {
    fn default() -> Self {
        Self {
            handle: "fixture",
            backend: "claude",
            session: Some(CLAUDE_SESSION),
            label: "fixture",
            change: None,
            mode: "run",
            parent: None,
            started: 30,
            ended: Some(("exited", 20)),
        }
    }
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/run-usage-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        // Harness registration is not under test; a failing authority keeps
        // status from consulting the host's.
        executable::write_executable(&bin.join("agent-status"), "#!/bin/sh\nexit 1\n");
        let fixture = Self { root, bin, state };
        fixture.record(
            &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
            &claude_recording(CLAUDE_SESSION, 1),
        );
        fixture.record(
            &format!("claude/projects/project/{OTHER_CLAUDE_SESSION}.jsonl"),
            &claude_recording(OTHER_CLAUDE_SESSION, 100),
        );
        fixture.record(
            &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{PI_SESSION}.jsonl"),
            &pi_recording(),
        );
        fixture.record(
            &format!("codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-{CODEX_SESSION}.jsonl"),
            &codex_recording(),
        );
        fixture
    }

    fn record(&self, relative: &str, body: &str) {
        let path = self.state.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, body).unwrap();
    }

    fn add(&self, run: Run<'_>) {
        let dir = self.state.join("agent-delegate/runs").join(run.handle);
        fs::create_dir_all(&dir).unwrap();
        let now = Utc::now();
        let started = now - Span::minutes(run.started);
        let mut meta = json!({
            "route":{"backend":run.backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":run.backend,"mode":run.mode,"program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":run.label,"session_id":run.session,"parent_handle":run.parent,
            "start_timestamp":started,"first_output_deadline":started + Span::minutes(1),
            "child_pid":null
        });
        if let Some(change) = run.change {
            meta["arc"] = json!({"change":change,"end_recorded":true});
        }
        fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
        if let Some((kind, ended)) = run.ended {
            fs::write(
                dir.join("exit"),
                json!({"kind":kind,"status":if kind == "exited" { 0 } else { 130 },
                    "end_timestamp":now - Span::minutes(ended)})
                .to_string(),
            )
            .unwrap();
        }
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
            .env("OPENCODE_DATA_DIR", self.root.join("opencode"));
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

    fn run(&self, args: &[&str]) -> Output {
        let output = self.command(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_slice(&self.run(args).stdout).unwrap()
    }

    fn text(&self, args: &[&str]) -> String {
        String::from_utf8(self.run(args).stdout).unwrap()
    }

    fn usage(&self, handle: &str) -> Value {
        self.json(&["status", handle, "--json"])["usage"].clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn harness<'a>(totals: &'a Value, name: &str) -> &'a Value {
    totals
        .as_array()
        .unwrap()
        .iter()
        .find(|total| total["harness"] == name)
        .unwrap_or_else(|| panic!("no {name} total in {totals}"))
}

#[test]
fn status_json_for_a_finished_run_carries_usage_with_coverage() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "finished",
        ..Run::default()
    });

    let usage = fixture.usage("finished");
    assert_eq!(usage["observation"], "final", "{usage}");
    assert_eq!(usage["harness"], "claude");
    assert_eq!(usage["session_id"], CLAUDE_SESSION);
    assert_eq!(
        usage["scope"],
        json!({"kind":"backend-session","runs":["finished"],"shared":false})
    );
    let measurement = &usage["measurement"];
    assert_eq!(measurement["source"], "tapes");
    assert_eq!(
        measurement["accounting"],
        json!({"basis":"summed-requests","coverage":"session"})
    );
    assert_eq!(
        measurement["tokens"],
        json!({"input":11,"output":22,"cache_read":33,"cache_write":44})
    );
    assert_eq!(measurement["models"][0]["model"], "claude-fixture");
    assert_eq!(measurement["truncated"], false);
    assert!(measurement["frontier"]["source_length"].as_u64().unwrap() > 0);
    // A recording without a dollar figure has no money, not a zero.
    assert!(measurement.get("money").is_none(), "{measurement}");
    assert!(!measurement.to_string().contains("usd"), "{measurement}");

    let text = fixture.text(&["status", "finished"]);
    let line = text
        .lines()
        .find(|line| line.starts_with("usage: "))
        .unwrap_or_else(|| panic!("no usage line: {text}"));
    assert!(line.contains("final"), "{line}");
    assert!(line.contains("summed-requests/session"), "{line}");
    assert!(line.contains("input 11"), "{line}");
    assert!(!line.contains('$'), "{line}");
}

#[test]
fn a_live_run_carries_no_usage_until_it_ends() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "live",
        ended: None,
        ..Run::default()
    });
    let status = fixture.json(&["status", "live", "--json"]);
    assert!(status["usage"].is_null(), "{status}");
}

#[test]
fn a_harness_dollar_figure_is_labelled_a_harness_calculated_estimate() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let usage = fixture.usage("pi-run");
    let money = &usage["measurement"]["money"];
    assert_eq!(money.as_array().unwrap().len(), 1, "{usage}");
    assert_eq!(money[0]["kind"], "harness-calculated-estimate");
    assert_eq!(money[0]["currency"], "USD");
    assert_eq!(money[0]["amount"], 0.375);
    assert_eq!(money[0]["pricing_basis"], "unknown");
    assert_eq!(money[0]["scope"], "backend-session");
    assert_eq!(money[0]["source"], "pi recording");
    let model = &usage["measurement"]["models"][0];
    assert_eq!(model["model"], "pi-fixture");
    assert_eq!(model["variant"], "low");
    assert_eq!(model["money"]["kind"], "harness-calculated-estimate");

    let line = fixture
        .text(&["status", "pi-run"])
        .lines()
        .find(|line| line.starts_with("usage: "))
        .unwrap()
        .to_owned();
    assert!(
        line.contains("harness-calculated estimate USD 0.375"),
        "{line}"
    );
}

#[test]
fn a_cancelled_run_reports_its_latest_observation_as_partial() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "cancelled",
        ended: Some(("cancelled", 20)),
        ..Run::default()
    });
    let usage = fixture.usage("cancelled");
    assert_eq!(usage["observation"], "partial", "{usage}");
    assert_eq!(usage["measurement"]["tokens"]["input"], 11);
    let line = fixture
        .text(&["status", "cancelled"])
        .lines()
        .find(|line| line.starts_with("usage: "))
        .unwrap()
        .to_owned();
    assert!(line.contains("partial"), "{line}");
}

#[test]
fn a_run_without_a_readable_session_is_unmeasured_not_zero() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "unknown-session",
        session: None,
        ..Run::default()
    });
    let usage = fixture.usage("unknown-session");
    assert_eq!(usage["observation"], "unavailable", "{usage}");
    assert!(usage["reason"].as_str().unwrap().contains("session"));
    assert!(usage.get("measurement").is_none(), "{usage}");
}

#[test]
fn a_resumed_session_is_one_shared_scope_and_counts_once() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "parent",
        label: "series",
        started: 50,
        ended: Some(("exited", 40)),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "child",
        label: "series",
        mode: "resume",
        parent: Some("parent"),
        started: 30,
        ended: Some(("exited", 20)),
        ..Run::default()
    });

    for handle in ["parent", "child"] {
        let usage = fixture.usage(handle);
        assert_eq!(
            usage["scope"],
            json!({"kind":"backend-session","runs":["parent","child"],"shared":true}),
            "{usage}"
        );
    }
    let text = fixture.text(&["status", "child"]);
    assert!(
        text.contains("backend session shared by 2 runs"),
        "a whole-session figure is never presented as one run's own: {text}"
    );

    let fleet = fixture.json(&["list", "--usage", "--label", "series", "--json"]);
    assert_eq!(fleet["schema"], "agent-delegate-usage/3");
    let claude = harness(&fleet["totals"], "claude");
    assert_eq!(claude["sessions"], 1, "{fleet}");
    assert_eq!(claude["runs"], 2);
    // The fixture's requests were recorded before either run started, so
    // both runs' own spans are empty and the remainder holds the session.
    assert_eq!(claude["spans"], 2, "{fleet}");
    assert_eq!(fleet["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(fleet["sessions"][0]["runs"], json!(["parent", "child"]));
    let split = &fleet["sessions"][0]["split"];
    assert_eq!(split["remainder"]["requests"], 2, "{fleet}");
    assert_eq!(split["remainder"]["measurement"]["tokens"]["input"], 11);
    assert_eq!(split["session"]["measurement"]["tokens"]["input"], 11);
}

#[test]
fn fleet_totals_by_label_and_by_change_per_harness() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "review-a",
        label: "review",
        change: Some("change-a"),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "review-b",
        label: "review",
        change: Some("change-b"),
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "implement-pi",
        label: "implement",
        change: Some("change-a"),
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });

    let by_label = fixture.json(&["list", "--usage", "--by", "label", "--json"]);
    // Raw token counts are never summed across harnesses: every total is one
    // harness's.
    assert!(by_label["totals"].is_array(), "{by_label}");
    assert_eq!(by_label["totals"].as_array().unwrap().len(), 2);
    assert_eq!(
        harness(&by_label["totals"], "claude")["counters"]["input"]["at_least"],
        1100
    );
    assert_eq!(harness(&by_label["totals"], "claude")["sessions"], 2);
    assert!(harness(&by_label["totals"], "claude")["tokens"].is_null());
    assert_eq!(
        harness(&by_label["totals"], "claude")["coverage"]["overlapping"],
        2
    );
    assert_eq!(harness(&by_label["totals"], "pi")["tokens"]["input"], 11);
    assert_eq!(
        harness(&by_label["totals"], "pi")["money"][0]["known_subtotal"],
        0.375
    );
    assert!(harness(&by_label["totals"], "claude")
        .get("money")
        .is_none());
    let groups = by_label["groups"].as_array().unwrap();
    let review = groups
        .iter()
        .find(|group| group["key"] == "review")
        .unwrap();
    assert_eq!(review["by"], "label");
    assert_eq!(review["runs"], json!(["review-a", "review-b"]));
    assert_eq!(
        harness(&review["totals"], "claude")["counters"]["input"]["at_least"],
        1100
    );
    assert_eq!(review["totals"].as_array().unwrap().len(), 1);

    let change = fixture.json(&["list", "--usage", "--change", "change-a", "--json"]);
    assert_eq!(change["selection"]["change"], "change-a");
    assert_eq!(harness(&change["totals"], "claude")["tokens"]["input"], 11);
    assert_eq!(harness(&change["totals"], "pi")["tokens"]["input"], 11);
    assert_eq!(change["groups"].as_array().unwrap().len(), 0);

    let by_change = fixture.json(&["list", "--usage", "--by", "change", "--json"]);
    let keys: Vec<_> = by_change["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["key"].clone())
        .collect();
    assert_eq!(keys, [json!("change-a"), json!("change-b")]);

    let text = fixture.text(&["list", "--usage", "--by", "label"]);
    assert!(text.contains("label review"), "{text}");
    assert!(text.contains("claude: 2 sessions"), "{text}");
    assert!(!text.contains("total input"), "{text}");
}

#[test]
fn fleet_window_follows_the_listing_window() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "recent",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "old",
        session: Some(OTHER_CLAUDE_SESSION),
        started: 60 * 24 * 3,
        ended: Some(("exited", 60 * 24 * 2)),
        ..Run::default()
    });
    let recent = fixture.json(&["list", "--usage", "--json"]);
    assert_eq!(harness(&recent["totals"], "claude")["tokens"]["input"], 11);
    assert!(recent["selection"]["window"]["since"].is_string());
    let all = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert_eq!(
        harness(&all["totals"], "claude")["counters"]["input"]["at_least"],
        1100
    );
    assert!(all["selection"]["window"].is_null());
    let wide = fixture.json(&["list", "--usage", "--since", "7d", "--json"]);
    assert_eq!(harness(&wide["totals"], "claude")["sessions"], 2);
}

#[test]
fn fleet_reports_unmeasured_runs_and_withholds_completeness() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "measured",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "unmeasured",
        session: None,
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--json"]);
    let claude = harness(&fleet["totals"], "claude");
    assert_eq!(claude["complete"], false, "{fleet}");
    assert_eq!(claude["coverage"]["unmeasured_runs"], 1);
    assert_eq!(fleet["unmeasured"][0]["handle"], "unmeasured");
}

#[test]
fn the_completion_notice_carries_the_runs_usage() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "notice",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let output = fixture.run(&["follow", "notice", "--consumer", "notice-json", "--json"]);
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = rows.iter().find(|row| row["kind"] == "summary").unwrap();
    assert_eq!(summary["usage"]["observation"], "final", "{summary}");
    assert_eq!(
        summary["usage"]["measurement"]["money"][0]["kind"],
        "harness-calculated-estimate"
    );
    let text = fixture.text(&["follow", "notice", "--consumer", "notice-text"]);
    assert!(text.contains("usage: final"), "{text}");
    let collected = fixture.json(&["wait", "notice", "--json"]);
    assert_eq!(collected["schema"], "agent-delegate-wait/3");
    assert_eq!(
        collected["usage"]["measurement"]["money"][0]["amount"],
        0.375
    );
}

#[test]
fn a_forked_session_is_flagged_as_possibly_repeating_its_origin() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "origin",
        started: 50,
        ended: Some(("exited", 40)),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "branch",
        mode: "fork",
        parent: Some("origin"),
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let usage = fixture.usage("branch");
    assert_eq!(usage["scope"]["forked"], true, "{usage}");
    assert!(fixture.usage("origin")["scope"].get("forked").is_none());
    let fleet = fixture.json(&["list", "--usage", "--json"]);
    let claude = harness(&fleet["totals"], "claude");
    assert_eq!(claude["sessions"], 2);
    assert_eq!(claude["coverage"]["forked"], 1);
    assert_eq!(claude["complete"], false, "{fleet}");
    let text = fixture.text(&["status", "branch"]);
    assert!(text.contains("forked session"), "{text}");
}

#[test]
fn copied_fork_history_has_bounds_instead_of_a_consumption_sum() {
    let fixture = Fixture::new();
    let origin = claude_recording(CLAUDE_SESSION, 1);
    let mut fork = origin.replace(CLAUDE_SESSION, OTHER_CLAUDE_SESSION);
    fork.push_str(&format!("{}\n", json!({"type":"assistant","sessionId":OTHER_CLAUDE_SESSION,
        "uuid":"a3","requestId":"req-3","parentUuid":"a2","timestamp":"2026-01-01T10:00:05Z",
        "message":{"role":"assistant","model":"claude-fixture","content":[{"type":"text","text":"Branch."}],
        "usage":{"input_tokens":5,"output_tokens":10}}})));
    fixture.record(
        &format!("claude/projects/project/{OTHER_CLAUDE_SESSION}.jsonl"),
        &fork,
    );
    fixture.add(Run {
        handle: "origin",
        label: "family",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "fork",
        label: "family",
        mode: "fork",
        parent: Some("origin"),
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    for totals in [&fleet["totals"], &fleet["groups"][0]["totals"]] {
        let total = harness(totals, "claude");
        assert!(total["tokens"]["input"].is_null(), "{total}");
        assert_eq!(total["counters"]["input"]["at_least"], 16, "{total}");
        // tapes counts every request of both sessions as recording input, so
        // the union is at most the sessions' sum; it is never that sum itself.
        assert_eq!(total["counters"]["input"]["at_most"], 27, "{total}");
        assert_eq!(total["counters"]["input"]["complete"], false, "{total}");
        assert!(
            total["counters"]["input"]["known_subtotal"].is_null(),
            "{total}"
        );
    }
    let figures: Vec<_> = fleet["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["measurement"]["tokens"]["input"].as_u64().unwrap())
        .collect();
    assert_eq!(figures, [11, 16]);
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(text.contains("at least 16"), "{text}");
    assert!(text.contains("upper bound unestablished"), "{text}");
}

#[test]
fn pi_rewind_counts_every_branch_through_typed_consumption() {
    let fixture = Fixture::new();
    let mut records: Vec<Value> = pi_recording()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    records[4]["message"]["usage"]["cost"]["total"] = json!(9.0);
    records[5]["parentId"] = json!("user-1");
    records[6]["message"]["usage"]["cost"]["total"] = json!(0.01);
    fixture.record(
        &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{PI_SESSION}.jsonl"),
        &records.iter().map(|r| format!("{r}\n")).collect::<String>(),
    );
    fixture.add(Run {
        handle: "rewind",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let usage = fixture.usage("rewind");
    let measurement = &usage["measurement"];
    assert_eq!(measurement["tokens"]["input"], 11, "{usage}");
    assert_eq!(measurement["counters"]["input"]["amount"], 11, "{usage}");
    let cost = measurement["money"][0]["amount"].as_f64().unwrap();
    assert!((cost - 9.01).abs() < 1e-9, "{usage}");
    assert_eq!(measurement["accounting"]["basis"], "summed-requests");
    assert_eq!(measurement["accounting"]["selection"], "retained-branches");
    assert_eq!(
        measurement["consumption_events"],
        json!({"counted":2,"active_branch":1,"other_branches":1,"repeats":0}),
        "{usage}"
    );
    assert_eq!(measurement["complete"], true, "{usage}");
    let notes = measurement["notes"].as_array().unwrap();
    assert!(!notes.contains(&json!("abandoned-branch")), "{usage}");
    assert!(!notes.contains(&json!("source-accounting-note")), "{usage}");
    assert!(
        notes.contains(&json!("served-models-active-branch")),
        "{usage}"
    );
    let fleet = fixture.json(&["list", "--usage", "--json"]);
    let total = harness(&fleet["totals"], "pi");
    assert_eq!(total["complete"], true, "{total}");
    assert_eq!(total["counters"]["input"]["amount"], 11, "{total}");
    let waited = fixture.json(&["wait", "rewind", "--json"]);
    assert_eq!(waited["usage"]["measurement"]["tokens"]["input"], 11);
}

#[test]
fn pi_consumption_keeps_a_missing_counter_a_known_subtotal() {
    let fixture = Fixture::new();
    let mut records: Vec<Value> = pi_recording()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    records[4]["message"]["usage"]
        .as_object_mut()
        .unwrap()
        .remove("reasoning");
    records[5]["parentId"] = json!("user-1");
    fixture.record(
        &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{PI_SESSION}.jsonl"),
        &records.iter().map(|r| format!("{r}\n")).collect::<String>(),
    );
    fixture.add(Run {
        handle: "gap",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let usage = fixture.usage("gap");
    let counters = &usage["measurement"]["counters"];
    assert_eq!(counters["reasoning"]["complete"], false, "{usage}");
    assert_eq!(counters["reasoning"]["missing"], 1, "{usage}");
    assert_eq!(counters["reasoning"]["counted"], 1, "{usage}");
    assert!(counters["reasoning"]["amount"].is_null(), "{usage}");
    assert_eq!(counters["reasoning"]["known_subtotal"], 1, "{usage}");
    assert_eq!(counters["input"]["complete"], true, "{usage}");
    assert_eq!(usage["measurement"]["complete"], false, "{usage}");
}

#[test]
fn pi_consumption_qualifies_every_figure_when_a_record_cannot_be_read() {
    let fixture = Fixture::new();
    let mut recording = pi_recording();
    recording.push_str("{not json\n");
    fixture.record(
        &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{PI_SESSION}.jsonl"),
        &recording,
    );
    fixture.add(Run {
        handle: "torn",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let usage = fixture.usage("torn");
    let measurement = &usage["measurement"];
    assert_eq!(measurement["complete"], false, "{usage}");
    assert_eq!(measurement["source_complete"], false, "{usage}");
    assert_eq!(
        measurement["counters"]["input"]["complete"], false,
        "{usage}"
    );
    assert_eq!(
        measurement["counters"]["input"]["known_subtotal"], 11,
        "{usage}"
    );
    assert_eq!(measurement["money"][0]["complete"], false, "{usage}");
    assert!(measurement["notes"]
        .as_array()
        .unwrap()
        .contains(&json!("source-consumption-incomplete")));
}

/// The Claude fixture with `extra` records appended.
fn claude_with(extra: &[Value]) -> String {
    claude_recording(CLAUDE_SESSION, 1)
        + &extra
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>()
}

#[test]
fn attachment_records_without_usage_leave_a_claude_session_complete() {
    let fixture = Fixture::new();
    let attachments: Vec<Value> = ["date", "model", "session_context"]
        .iter()
        .enumerate()
        .map(|(index, kind)| {
            json!({"type":"attachment","sessionId":CLAUDE_SESSION,"uuid":format!("att-{index}"),
                "parentUuid":"a2","timestamp":"2026-01-01T10:00:04Z",
                "attachment":{"type":kind,"content":"Fixture."}})
        })
        .collect();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &claude_with(&attachments),
    );
    fixture.add(Run {
        handle: "attached",
        ..Run::default()
    });
    let measurement = &fixture.usage("attached")["measurement"];
    assert_eq!(measurement["source_complete"], true, "{measurement}");
    assert!(measurement.get("notes").is_none(), "{measurement}");
    for counter in ["input", "output", "cache_read", "cache_write"] {
        assert_eq!(
            measurement["counters"][counter]["complete"], true,
            "{counter} {measurement}"
        );
    }
}

#[test]
fn an_unknown_record_carrying_usage_qualifies_the_figure() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &claude_with(&[
            json!({"type":"system","sessionId":CLAUDE_SESSION,"uuid":"unknown",
            "parentUuid":"a2","timestamp":"2026-01-01T10:00:04Z",
            "message":{"role":"system","usage":{"input_tokens":5,"output_tokens":7}}}),
        ]),
    );
    fixture.add(Run {
        handle: "unknown",
        ..Run::default()
    });
    let measurement = &fixture.usage("unknown")["measurement"];
    assert_eq!(measurement["complete"], false, "{measurement}");
    let notes = measurement["notes"].as_array().unwrap();
    assert!(
        notes.contains(&json!("source-unrecognized-usage")),
        "{measurement}"
    );
    for counter in ["input", "output", "cache_read", "cache_write"] {
        assert_eq!(
            measurement["counters"][counter]["complete"], false,
            "{counter} {measurement}"
        );
    }
    assert_eq!(measurement["counters"]["input"]["known_subtotal"], 11);
    assert!(measurement["counters"]["input"]["amount"].is_null());
}

fn token_total<'a>(fleet: &'a Value, basis: &str) -> &'a Value {
    fleet["token_totals"]
        .as_array()
        .unwrap_or_else(|| panic!("no token_totals in {fleet}"))
        .iter()
        .find(|total| total["basis"] == basis)
        .unwrap_or_else(|| panic!("no {basis} token total in {fleet}"))
}

#[test]
fn fleet_token_totals_add_across_harnesses_through_disjoint_categories() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "claude-run",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = token_total(&fleet, "summed-requests");
    assert_eq!(total["sessions"], 2, "{total}");
    let conventions = total["conventions"].as_object().unwrap();
    assert!(
        conventions.contains_key("claude") && conventions.contains_key("pi"),
        "{total}"
    );
    let figure = |name: &str, key: &str| total["categories"][name][key].clone();
    assert_eq!(figure("uncached_input", "known_subtotal"), 22, "{total}");
    assert_eq!(figure("cache_read", "known_subtotal"), 66, "{total}");
    assert_eq!(figure("cache_write", "known_subtotal"), 88, "{total}");
    assert_eq!(figure("output", "known_subtotal"), 44, "{total}");
    assert_eq!(figure("total", "known_subtotal"), 220, "{total}");
    // tapes counts each Claude and Pi request as recording input, cache and
    // output, so those categories are complete; only Pi recorded reasoning,
    // which leaves the whole total's reasoning a known subtotal.
    for (name, amount) in [
        ("uncached_input", 22),
        ("cache_read", 66),
        ("cache_write", 88),
        ("output", 44),
        ("total", 220),
    ] {
        assert_eq!(figure(name, "complete"), true, "{name} {total}");
        assert_eq!(figure(name, "amount"), amount, "{name} {total}");
    }
    assert_eq!(figure("reasoning", "complete"), false, "{total}");
    assert!(figure("reasoning", "amount").is_null(), "{total}");
    assert_eq!(figure("reasoning", "known_subtotal"), 11, "{total}");
    assert_eq!(figure("reasoning", "missing"), 1, "{total}");
    // Raw input is never summed across harnesses.
    assert!(total.get("tokens").is_none() && total["categories"].get("input").is_none());
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(text.contains("uncached_input 22"), "{text}");
}

#[test]
fn fleet_token_totals_bound_overlapping_sessions_and_partition_bases() {
    let fixture = Fixture::new();
    for (handle, session) in [("one", CLAUDE_SESSION), ("two", OTHER_CLAUDE_SESSION)] {
        fixture.add(Run {
            handle,
            session: Some(session),
            ..Run::default()
        });
    }
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    let total = token_total(&fleet, "summed-requests");
    let input = &total["categories"]["uncached_input"];
    // The two Claude sessions may share events: bounds, never a sum. Every
    // request recorded input, so the sessions' sum bounds the union above.
    assert!(input["known_subtotal"].is_null(), "{total}");
    assert_eq!(input["at_least"], 1111, "{total}");
    assert_eq!(input["at_most"], 1122, "{total}");
    assert_eq!(input["complete"], false, "{total}");
    assert!(total["notes"]
        .as_array()
        .unwrap()
        .contains(&json!("session-overlap-unresolved")));
    let grouped = &fleet["groups"][0];
    assert_eq!(
        token_total(grouped, "summed-requests")["categories"]["uncached_input"]["at_least"],
        1111
    );
}

#[test]
fn fleet_token_totals_never_add_across_accounting_bases() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{OTHER_CLAUDE_SESSION}.jsonl"),
        &(claude_recording(OTHER_CLAUDE_SESSION, 1) + &cost_state(OTHER_CLAUDE_SESSION)),
    );
    fixture.add(Run {
        handle: "recorded",
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let totals = fleet["token_totals"].as_array().unwrap();
    assert_eq!(totals.len(), 2, "{fleet}");
    let recorded = token_total(&fleet, "recorded-total");
    assert_eq!(recorded["sessions"], 1, "{recorded}");
    assert_eq!(recorded["categories"]["uncached_input"]["amount"], 100);
    let summed = token_total(&fleet, "summed-requests");
    assert_eq!(summed["sessions"], 1, "{summed}");
    assert_eq!(summed["categories"]["uncached_input"]["amount"], 11);
    assert_eq!(summed["categories"]["uncached_input"]["complete"], true);
}

#[test]
fn an_unmeasured_run_qualifies_only_the_token_totals_holding_its_harness() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "no-session",
        session: None,
        ..Run::default()
    });
    fixture.add(Run {
        handle: "claude-run",
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = token_total(&fleet, "summed-requests");
    assert_eq!(total["unmeasured_runs"], 1, "{total}");
    let input = &total["categories"]["uncached_input"];
    assert!(
        input["amount"].is_null() && input["at_most"].is_null(),
        "{total}"
    );
    assert_eq!(input["known_subtotal"], 22, "{total}");

    let healthy = Fixture::new();
    healthy.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let fleet = healthy.json(&["list", "--usage", "--all", "--json"]);
    let total = token_total(&fleet, "summed-requests");
    assert_eq!(total["unmeasured_runs"], 0, "{total}");
    assert_eq!(
        total["categories"]["uncached_input"]["amount"], 11,
        "{total}"
    );
}

#[test]
fn an_unmeasured_run_qualifies_each_token_total_its_harness_can_produce() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "claude-run",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "codex-run",
        backend: "codex",
        session: Some(CODEX_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "unmeasured-claude",
        session: None,
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    // Claude records either basis, so the run may belong to both totals.
    for basis in ["summed-requests", "recorded-total"] {
        let total = token_total(&fleet, basis);
        assert_eq!(total["unmeasured_runs"], 1, "{total}");
        let cache_read = &total["categories"]["cache_read"];
        assert!(
            cache_read["amount"].is_null() && cache_read["at_most"].is_null(),
            "{total}"
        );
        assert_eq!(cache_read["complete"], false, "{total}");
    }

    // Pi records only summed requests: its unmeasured run leaves the
    // recorded total complete.
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "codex-run",
        backend: "codex",
        session: Some(CODEX_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "unmeasured-pi",
        backend: "pi",
        session: None,
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert_eq!(token_total(&fleet, "summed-requests")["unmeasured_runs"], 1);
    let recorded = token_total(&fleet, "recorded-total");
    assert_eq!(recorded["unmeasured_runs"], 0, "{recorded}");
    assert_eq!(recorded["categories"]["cache_read"]["amount"], 100);
    assert_eq!(recorded["categories"]["cache_read"]["complete"], true);
}

/// A run whose harness no token total holds has an unknown basis: it
/// qualifies every total and keeps their known figures.
fn assert_qualified_by_a_run_of_no_held_harness(fixture: &Fixture) {
    for args in [
        &["list", "--usage", "--all", "--json"][..],
        &["list", "--usage", "--all", "--by", "label", "--json"][..],
    ] {
        let fleet = fixture.json(args);
        let mut totals = vec![token_total(&fleet, "summed-requests")];
        if let Some(group) = fleet["groups"].get(0) {
            totals.push(token_total(group, "summed-requests"));
        }
        for total in totals {
            assert_eq!(total["unmeasured_runs"], 1, "{total}");
            assert_eq!(total["complete"], false, "{total}");
            let input = &total["categories"]["uncached_input"];
            assert!(
                input["amount"].is_null() && input["at_most"].is_null(),
                "{total}"
            );
            assert_eq!(input["known_subtotal"], 11, "{total}");
        }
    }
}

#[test]
fn a_run_without_a_session_qualifies_every_token_total_when_its_harness_holds_none() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "no-session",
        session: None,
        ..Run::default()
    });
    assert_qualified_by_a_run_of_no_held_harness(&fixture);
}

#[test]
fn a_run_with_an_unreadable_exit_qualifies_every_token_total_when_its_harness_holds_none() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "bad-exit",
        session: Some(CLAUDE_SESSION),
        ..Run::default()
    });
    fs::write(
        fixture.state.join("agent-delegate/runs/bad-exit/exit"),
        "invalid",
    )
    .unwrap();
    assert_qualified_by_a_run_of_no_held_harness(&fixture);
}

#[test]
fn an_unreadable_record_qualifies_every_token_total_but_keeps_known_figures() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "pi-run",
        backend: "pi",
        session: Some(PI_SESSION),
        ..Run::default()
    });
    let broken = fixture.state.join("agent-delegate/runs/broken");
    fs::create_dir_all(&broken).unwrap();
    fs::write(broken.join("meta.json"), "{").unwrap();
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = token_total(&fleet, "summed-requests");
    assert_eq!(total["unmeasured_runs"], 1, "{total}");
    let input = &total["categories"]["uncached_input"];
    assert!(
        input["amount"].is_null() && input["at_most"].is_null(),
        "{total}"
    );
    assert_eq!(input["known_subtotal"], 11, "{total}");
    assert_eq!(total["complete"], false, "{total}");
}

#[test]
fn optional_counters_have_independent_absence_and_completeness() {
    let fixture = Fixture::new();
    let mut records: Vec<Value> = claude_recording(CLAUDE_SESSION, 1)
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    records[1]["message"]["usage"]["output_tokens_details"] = json!({"thinking_tokens":7});
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &records.iter().map(|r| format!("{r}\n")).collect::<String>(),
    );
    fixture.add(Run {
        handle: "thinking",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "no-thinking",
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = harness(&fleet["totals"], "claude");
    let usage = fixture.usage("thinking");
    assert_eq!(
        usage["measurement"]["counters"]["reasoning"]["complete"], false,
        "one request omitted the detail: {usage}"
    );
    assert_eq!(total["counters"]["reasoning"]["complete"], false, "{total}");
    assert_eq!(total["counters"]["reasoning"]["counted"], 1, "{total}");
    assert_eq!(total["counters"]["reasoning"]["missing"], 1, "{total}");
    assert_eq!(total["counters"]["input"]["missing"], 0, "{total}");
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(
        text.contains("reasoning") && text.contains("1 missing"),
        "{text}"
    );
}

fn cost_state(session: &str) -> String {
    format!(
        "{}\n",
        json!({"type":"cost-state","sessionId":session,"timestamp":"2026-01-01T10:00:06Z",
        "totalCostUSD":0.5,"modelUsage":{"claude-fixture":{"inputTokens":100,"outputTokens":200,
        "cacheReadInputTokens":300,"cacheCreationInputTokens":400}}})
    )
}

#[test]
fn mixed_accounting_bases_stay_partitioned_in_every_group() {
    let fixture = Fixture::new();
    let recording = claude_recording(OTHER_CLAUDE_SESSION, 1) + &cost_state(OTHER_CLAUDE_SESSION);
    fixture.record(
        &format!("claude/projects/project/{OTHER_CLAUDE_SESSION}.jsonl"),
        &recording,
    );
    fixture.add(Run {
        handle: "requests",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "recorded",
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    for totals in [&fleet["totals"], &fleet["groups"][0]["totals"]] {
        assert_eq!(totals.as_array().unwrap().len(), 2, "{totals}");
        let recorded = totals
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["basis"] == "recorded-total")
            .unwrap();
        assert_eq!(recorded["tokens"]["input"], 100, "{recorded}");
        assert_eq!(
            recorded["counters"]["input"]["complete"], true,
            "{recorded}"
        );
        assert_eq!(
            recorded["counters"]["reasoning"]["complete"], false,
            "{recorded}"
        );
    }
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(
        text.contains("recorded-total") && text.contains("summed-requests"),
        "{text}"
    );
}

#[test]
fn unreadable_metadata_cannot_disappear_from_a_selected_fleet() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "healthy",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "broken",
        ..Run::default()
    });
    fs::write(
        fixture.state.join("agent-delegate/runs/broken/meta.json"),
        "invalid",
    )
    .unwrap();
    let listed = fixture.json(&["list", "--all", "--json"]);
    assert_eq!(listed.as_array().unwrap().len(), 2);
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert_eq!(fleet["selection"]["possibly_incomplete"], true, "{fleet}");
    assert_eq!(fleet["unmeasured"][0]["handle"], "broken");
    assert_eq!(fleet["unmeasured"][0]["reason"], "metadata-unreadable");
    assert_eq!(harness(&fleet["totals"], "claude")["tokens"]["input"], 11);
}

#[test]
fn unreadable_run_records_preserve_filtered_fleet_figures_and_qualify_totals() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &cost_state(CLAUDE_SESSION)),
    );
    fixture.add(Run {
        handle: "healthy",
        label: "selected",
        change: Some("chosen"),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "bad-meta",
        label: "outside",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "bad-exit",
        label: "selected",
        change: Some("chosen"),
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    fs::write(
        fixture.state.join("agent-delegate/runs/bad-meta/meta.json"),
        "invalid",
    )
    .unwrap();
    fs::write(
        fixture.state.join("agent-delegate/runs/bad-exit/exit"),
        "invalid",
    )
    .unwrap();
    for filter in [
        vec!["--label", "selected"],
        vec!["--change", "chosen"],
        vec!["--label", "selected", "--by", "label"],
    ] {
        let mut args = vec!["list", "--usage", "--json"];
        args.extend(filter);
        let fleet = fixture.json(&args);
        assert_eq!(fleet["selection"]["possibly_incomplete"], true, "{fleet}");
        assert_eq!(
            fleet["sessions"][0]["measurement"]["tokens"]["input"], 100,
            "{fleet}"
        );
        assert_eq!(fleet["unmeasured"].as_array().unwrap().len(), 2, "{fleet}");
        for (handle, reason) in [
            ("bad-meta", "metadata-unreadable"),
            ("bad-exit", "exit-unreadable"),
        ] {
            assert!(
                fleet["unmeasured"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["handle"] == handle && row["reason"] == reason),
                "{fleet}"
            );
        }
        let totals = std::iter::once(&fleet["totals"]).chain(
            fleet["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| &group["totals"]),
        );
        for totals in totals {
            let total = harness(totals, "claude");
            assert_eq!(total["complete"], false, "{total}");
            assert_eq!(total["counters"]["input"]["complete"], false, "{total}");
            assert!(total["counters"]["input"]["amount"].is_null(), "{total}");
            assert!(total["counters"]["input"]["at_most"].is_null(), "{total}");
            assert_eq!(total["counters"]["input"]["known_subtotal"], 100, "{total}");
            assert_eq!(total["money"][0]["complete"], false, "{total}");
            assert!(total["money"][0]["amount"].is_null(), "{total}");
            assert_eq!(total["money"][0]["known_subtotal"], 0.5, "{total}");
        }
        assert!(
            !fleet.to_string().contains(fixture.root.to_str().unwrap()),
            "{fleet}"
        );
    }
    let text = fixture.text(&["list", "--usage", "--label", "selected"]);
    for expected in [
        "possibly incomplete",
        "bad-meta",
        "metadata-unreadable",
        "bad-exit",
        "exit-unreadable",
        "known subtotal",
    ] {
        assert!(text.contains(expected), "{text}");
    }
    let empty = fixture.json(&["list", "--usage", "--label", "absent", "--json"]);
    assert_eq!(empty["selection"]["possibly_incomplete"], true);
    assert!(empty["sessions"].as_array().unwrap().is_empty());
    assert_eq!(empty["unmeasured"].as_array().unwrap().len(), 1);
}

#[test]
fn unreadable_related_exit_qualifies_lifecycle_without_hiding_measurement() {
    let fixture = Fixture::new();
    for handle in ["healthy", "peer"] {
        fixture.add(Run {
            handle,
            ..Run::default()
        });
    }
    fs::write(
        fixture.state.join("agent-delegate/runs/peer/exit"),
        "invalid",
    )
    .unwrap();
    let usage = fixture.json(&["status", "healthy", "--json"])["usage"].clone();
    assert_eq!(usage["measurement"]["tokens"]["input"], 11, "{usage}");
    assert_eq!(usage["observation"], "partial", "{usage}");
    assert_eq!(usage["scope"]["shared"], true, "{usage}");
    assert!(usage["scope"]["membership_incomplete"].is_null(), "{usage}");
    assert_eq!(
        usage["scope"]["unmeasured"][0]["reason"], "exit-unreadable",
        "{usage}"
    );
}

#[test]
fn unreadable_named_records_fail_status_and_wait() {
    for record in ["meta.json", "exit"] {
        let fixture = Fixture::new();
        fixture.add(Run {
            handle: "broken",
            ..Run::default()
        });
        fs::write(
            fixture
                .state
                .join("agent-delegate/runs/broken")
                .join(record),
            "invalid",
        )
        .unwrap();
        for args in [
            vec!["status", "broken", "--json"],
            vec!["wait", "broken", "--json", "--timeout", "1"],
        ] {
            let output = fixture.command(&args).output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(1),
                "{record}: {args:?}: {output:?}"
            );
            assert!(output.stdout.is_empty(), "{record}: {args:?}: {output:?}");
        }
    }
}

#[test]
fn a_run_store_that_cannot_be_listed_still_refuses_usage() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.state.join("agent-delegate")).unwrap();
    fs::write(fixture.state.join("agent-delegate/runs"), "not a directory").unwrap();
    let output = fixture
        .command(&["list", "--usage", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("run-store-unreadable"), "{error}");
    assert!(!error.contains(fixture.root.to_str().unwrap()), "{error}");
}

#[test]
fn copied_fork_cost_has_finite_bounds_without_an_exact_amount() {
    let fixture = Fixture::new();
    for (session, input, amount) in [(CLAUDE_SESSION, 11, 0.02), (OTHER_CLAUDE_SESSION, 16, 0.05)] {
        let mut cost: Value = serde_json::from_str(cost_state(session).trim()).unwrap();
        cost["totalCostUSD"] = json!(amount);
        cost["modelUsage"]["claude-fixture"]["inputTokens"] = json!(input);
        let copied = claude_recording(CLAUDE_SESSION, 1).replace(CLAUDE_SESSION, session);
        fixture.record(
            &format!("claude/projects/project/{session}.jsonl"),
            &(copied + &format!("{cost}\n")),
        );
    }
    fixture.add(Run {
        handle: "origin",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "fork",
        mode: "fork",
        parent: Some("origin"),
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = harness(&fleet["totals"], "claude");
    let money = &total["money"][0];
    assert!(
        money["amount"].is_null() && money["known_subtotal"].is_null(),
        "{money}"
    );
    assert_eq!(money["at_least"], 0.05, "{money}");
    assert!(
        (money["at_most"].as_f64().unwrap() - 0.07).abs() < 1e-12,
        "{money}"
    );
    assert_eq!(total["counters"]["input"]["at_least"], 16);
    assert_eq!(total["counters"]["input"]["at_most"], 27);
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(text.contains("at most 27"), "{text}");
    assert!(!text.contains("known subtotal"), "{text}");
}

#[test]
fn zero_cost_with_usage_and_missing_model_details_stay_incomplete() {
    let fixture = Fixture::new();
    let mut cost: Value = serde_json::from_str(cost_state(CLAUDE_SESSION).trim()).unwrap();
    cost["totalCostUSD"] = json!(0.0);
    cost["modelUsage"]["claude-fixture"]["thinkingTokens"] = json!(7);
    cost["modelUsage"]["second-model"] = json!({"inputTokens":1,"outputTokens":2});
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &format!("{cost}\n")),
    );
    fixture.add(Run {
        handle: "zero",
        ..Run::default()
    });
    let usage = fixture.usage("zero");
    let measurement = &usage["measurement"];
    assert!(measurement["money"].is_null(), "{measurement}");
    assert_eq!(measurement["counters"]["input"]["complete"], true);
    assert_eq!(measurement["counters"]["output"]["complete"], true);
    assert_eq!(measurement["counters"]["reasoning"]["complete"], false);
    assert_eq!(measurement["counters"]["reasoning"]["known_subtotal"], 7);
    assert_eq!(measurement["complete"], false);
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = harness(&fleet["totals"], "claude");
    assert_eq!(total["money_missing_sessions"], 1);
    assert!(total["money"].is_null());
    let text = fixture.text(&["status", "zero"]);
    assert!(
        text.contains("money unpriced") && text.contains("input 101 (complete)"),
        "{text}"
    );
}

#[test]
fn a_setup_zero_without_usage_stays_unmeasured_on_every_surface() {
    let fixture = Fixture::new();
    let user = claude_recording(CLAUDE_SESSION, 1)
        .lines()
        .next()
        .unwrap()
        .to_owned();
    let cost = json!({"type":"cost-state","sessionId":CLAUDE_SESSION,
        "timestamp":"2026-01-01T10:00:06Z","totalCostUSD":0,"modelUsage":{}});
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &format!("{user}\n{cost}\n"),
    );
    fixture.add(Run {
        handle: "setup",
        label: "selected",
        change: Some("chosen"),
        ..Run::default()
    });
    let exit_path = fixture.state.join("agent-delegate/runs/setup/exit");
    let mut exit: Value = serde_json::from_slice(&fs::read(&exit_path).unwrap()).unwrap();
    exit["status"] = json!(1);
    fs::write(exit_path, exit.to_string()).unwrap();
    let usage = fixture.usage("setup");
    assert!(usage["measurement"]["money"].is_null(), "{usage}");
    assert_eq!(
        usage["measurement"]["money_status"], "unmeasured",
        "{usage}"
    );
    assert_eq!(usage["measurement"]["complete"], false, "{usage}");
    let wait = fixture
        .command(&["wait", "setup", "--json"])
        .output()
        .unwrap();
    assert_eq!(wait.status.code(), Some(1));
    let waited: Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(
        waited["usage"]["measurement"]["money_status"], "unmeasured",
        "{waited}"
    );
    assert!(
        waited["usage"]["measurement"]["money"].is_null(),
        "{waited}"
    );
    let follow = fixture
        .command(&["follow", "setup", "--json"])
        .output()
        .unwrap();
    let summary: Value = String::from_utf8(follow.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|row| row["kind"] == "summary")
        .unwrap();
    assert_eq!(
        summary["usage"]["measurement"]["money_status"], "unmeasured",
        "{summary}"
    );
    for by in ["label", "change"] {
        let fleet = fixture.json(&["list", "--usage", "--all", "--by", by, "--json"]);
        for totals in std::iter::once(&fleet["totals"]).chain(
            fleet["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| &group["totals"]),
        ) {
            let total = harness(totals, "claude");
            assert!(total["money"].is_null(), "{total}");
            assert_eq!(total["money_missing_sessions"], 1, "{total}");
            assert_eq!(total["complete"], false, "{total}");
        }
    }
    for args in [vec!["status", "setup"], vec!["list", "--usage", "--all"]] {
        let text = fixture.text(&args);
        assert!(text.contains("money unmeasured"), "{text}");
        assert!(!text.contains("estimate USD 0"), "{text}");
    }
}

#[test]
fn zero_money_beside_pi_usage_is_unpriced_for_session_and_models() {
    let fixture = Fixture::new();
    let recording = pi_recording()
        .replace("\"total\":0.125", "\"total\":0")
        .replace("\"total\":0.25", "\"total\":0");
    fixture.record(
        &format!("pi/sessions/project/2026-01-01T10-00-00-000Z_{PI_SESSION}.jsonl"),
        &recording,
    );
    fixture.add(Run {
        handle: "zero",
        backend: "pi",
        session: Some(PI_SESSION),
        label: "selected",
        ..Run::default()
    });
    let usage = fixture.usage("zero");
    let measurement = &usage["measurement"];
    assert_eq!(measurement["money_status"], "unpriced", "{measurement}");
    assert!(measurement["money"].is_null(), "{measurement}");
    assert_eq!(
        measurement["models"][0]["money_status"], "unpriced",
        "{measurement}"
    );
    assert!(measurement["models"][0]["money"].is_null(), "{measurement}");
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    for totals in [&fleet["totals"], &fleet["groups"][0]["totals"]] {
        let total = harness(totals, "pi");
        assert!(total["money"].is_null(), "{total}");
        assert_eq!(total["money_unpriced_sessions"], 1, "{total}");
    }
    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(text.contains("money unpriced"), "{text}");
}

#[test]
fn an_unmeasured_zero_preserves_healthy_prices_without_establishing_an_upper_bound() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &cost_state(CLAUDE_SESSION)),
    );
    let user = claude_recording(OTHER_CLAUDE_SESSION, 1)
        .lines()
        .next()
        .unwrap()
        .to_owned();
    let cost = json!({"type":"cost-state","sessionId":OTHER_CLAUDE_SESSION,"timestamp":"2026-01-01T10:00:06Z","totalCostUSD":0,"modelUsage":{}});
    fixture.record(
        &format!("claude/projects/project/{OTHER_CLAUDE_SESSION}.jsonl"),
        &format!("{user}\n{cost}\n"),
    );
    fixture.add(Run {
        handle: "healthy",
        label: "selected",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "setup",
        label: "selected",
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    let healthy = fixture.usage("healthy");
    assert_eq!(
        healthy["measurement"]["money"][0]["amount"], 0.5,
        "{healthy}"
    );
    assert_eq!(
        healthy["measurement"]["money"][0]["complete"], true,
        "{healthy}"
    );
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    for totals in [&fleet["totals"], &fleet["groups"][0]["totals"]] {
        let total = harness(totals, "claude");
        assert_eq!(total["money_missing_sessions"], 1, "{total}");
        assert_eq!(total["money"][0]["at_least"], 0.5, "{total}");
        assert!(total["money"][0]["amount"].is_null(), "{total}");
        assert!(total["money"][0]["at_most"].is_null(), "{total}");
    }
}

#[test]
fn unreadable_sessions_and_source_notes_export_fixed_reasons_only() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "missing-recording",
        session: Some("00000000-0000-4000-8000-000000000099"),
        ..Run::default()
    });
    let usage = fixture.usage("missing-recording");
    assert_eq!(usage["reason"], "backend-session-unreadable");
    fixture.add(Run {
        handle: "skipped",
        ..Run::default()
    });
    let path = format!("claude/projects/project/{CLAUDE_SESSION}.jsonl");
    fixture.record(
        &path,
        &(claude_recording(CLAUDE_SESSION, 1) + "invalid json\n"),
    );
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert!(
        !fleet.to_string().contains(fixture.root.to_str().unwrap()),
        "{fleet}"
    );
    let total = harness(&fleet["totals"], "claude");
    assert_eq!(total["complete"], false, "{total}");
    assert!(
        total["notes"]
            .as_array()
            .unwrap()
            .contains(&json!("source-accounting-note")),
        "{total}"
    );
}

#[test]
fn healthy_named_measurements_survive_pending_and_corrupt_peer_records() {
    for kind in ["pending", "corrupt"] {
        let fixture = Fixture::new();
        fixture.add(Run {
            handle: "healthy",
            backend: "pi",
            session: Some(PI_SESSION),
            ..Run::default()
        });
        assert_eq!(
            fixture.usage("healthy")["measurement"]["money"][0]["amount"],
            0.375
        );
        if kind == "pending" {
            let dir = fixture.state.join("agent-delegate/runs/peer");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("log"), "").unwrap();
        } else {
            fixture.add(Run {
                handle: "peer",
                session: Some(OTHER_CLAUDE_SESSION),
                ..Run::default()
            });
            fs::write(
                fixture.state.join("agent-delegate/runs/peer/meta.json"),
                "invalid",
            )
            .unwrap();
        }
        let usage = fixture.usage("healthy");
        assert_eq!(
            usage["measurement"]["tokens"]["input"], 11,
            "{kind}: {usage}"
        );
        assert_eq!(
            usage["measurement"]["money"][0]["amount"], 0.375,
            "{kind}: {usage}"
        );
        assert_eq!(usage["scope"]["membership_incomplete"], true, "{usage}");
        assert_eq!(usage["scope"]["unmeasured"][0]["handle"], "peer", "{usage}");
        assert_eq!(usage["observation"], "partial", "{usage}");
        let waited = fixture.json(&["wait", "healthy", "--json"]);
        assert_eq!(
            waited["usage"]["measurement"]["money"][0]["amount"], 0.375,
            "{waited}"
        );
        let followed = fixture.text(&["follow", "healthy", "--consumer", kind, "--json"]);
        let summary: Value = followed
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|row| row["kind"] == "summary")
            .unwrap();
        assert_eq!(
            summary["usage"]["measurement"]["money"][0]["amount"], 0.375,
            "{summary}"
        );
        let text = fixture.text(&["status", "healthy"]);
        assert!(
            text.contains("peer membership incomplete") && text.contains("USD 0.375"),
            "{text}"
        );
        assert!(!usage.to_string().contains(fixture.root.to_str().unwrap()));
    }
}

#[test]
fn known_unrelated_exit_failures_do_not_qualify_healthy_figures() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &cost_state(CLAUDE_SESSION)),
    );
    fixture.add(Run {
        handle: "healthy",
        label: "selected",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "unrelated",
        label: "outside",
        session: Some(OTHER_CLAUDE_SESSION),
        ..Run::default()
    });
    fs::write(
        fixture.state.join("agent-delegate/runs/unrelated/exit"),
        "invalid",
    )
    .unwrap();
    let usage = fixture.usage("healthy");
    assert_eq!(usage["measurement"]["tokens"]["input"], 100, "{usage}");
    assert_eq!(
        usage["measurement"]["money"][0]["complete"], true,
        "{usage}"
    );
    assert_eq!(usage["observation"], "final", "{usage}");
    assert!(
        usage["scope"].get("membership_incomplete").is_none(),
        "{usage}"
    );
    let fleet = fixture.json(&["list", "--usage", "--label", "selected", "--json"]);
    assert_eq!(fleet["selection"]["possibly_incomplete"], false, "{fleet}");
    assert_eq!(
        harness(&fleet["totals"], "claude")["money"][0]["complete"],
        true,
        "{fleet}"
    );
}

#[test]
fn a_known_unreadable_run_qualifies_only_its_harness_and_group() {
    let fixture = Fixture::new();
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &cost_state(CLAUDE_SESSION)),
    );
    fixture.add(Run {
        handle: "healthy",
        label: "selected",
        ..Run::default()
    });
    fixture.add(Run {
        handle: "bad-exit",
        backend: "pi",
        session: Some(PI_SESSION),
        label: "outside",
        ..Run::default()
    });
    fs::write(
        fixture.state.join("agent-delegate/runs/bad-exit/exit"),
        "invalid",
    )
    .unwrap();
    let fleet = fixture.json(&["list", "--usage", "--all", "--by", "label", "--json"]);
    assert_eq!(
        harness(&fleet["totals"], "claude")["money"][0]["complete"],
        true,
        "{fleet}"
    );
    let selected = fleet["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["key"] == "selected")
        .unwrap();
    assert_eq!(
        harness(&selected["totals"], "claude")["money"][0]["complete"],
        true,
        "{fleet}"
    );
    assert_eq!(
        fleet["unmeasured"][0]["reason"], "exit-unreadable",
        "{fleet}"
    );
}

#[test]
fn an_unlistable_peer_inventory_does_not_hide_a_named_recording() {
    let fixture = Fixture::new();
    fixture.add(Run::default());
    let mut paths = agent_delegate::RunStore::new(fixture.state.join("agent-delegate"))
        .paths("fixture")
        .unwrap();
    let blocked = fixture.root.join("blocked");
    fs::create_dir_all(&blocked).unwrap();
    fs::write(blocked.join("runs"), "not a directory").unwrap();
    paths.dir = blocked.join("runs/fixture");
    let stores =
        agent_delegate::exchange::Stores::rooted("claude", fixture.state.join("claude/projects"))
            .unwrap();
    let usage = agent_delegate::usage::run_usage_with(&stores, &paths).unwrap();
    assert_eq!(usage.measurement.unwrap().tokens.unwrap().input, Some(11));
    assert!(usage.scope.membership_incomplete);
    assert_eq!(usage.scope.notes, ["peer-store-unreadable"]);
}

#[test]
fn a_component_zero_beside_usage_leaves_a_priced_total_a_known_subtotal() {
    let fixture = Fixture::new();
    let mut cost: Value = serde_json::from_str(cost_state(CLAUDE_SESSION).trim()).unwrap();
    cost["modelUsage"]["claude-fixture"]["costUSD"] = json!(0.5);
    cost["modelUsage"]["second-model"] = json!({"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":0,
            "cacheCreationInputTokens":0,"costUSD":0});
    fixture.record(
        &format!("claude/projects/project/{CLAUDE_SESSION}.jsonl"),
        &(claude_recording(CLAUDE_SESSION, 1) + &format!("{cost}\n")),
    );
    fixture.add(Run {
        handle: "partial",
        ..Run::default()
    });
    let usage = fixture.usage("partial");
    let measurement = &usage["measurement"];
    let money = &measurement["money"][0];
    assert_eq!(
        money["kind"], "harness-calculated-estimate",
        "{measurement}"
    );
    assert_eq!(money["amount"], 0.5, "{measurement}");
    assert_eq!(money["complete"], false, "{measurement}");
    assert_eq!(
        measurement["cost_coverage"],
        json!({"complete":false,"zero_written_requests":0,"zero_written_observations":1}),
        "{measurement}"
    );
    let second = measurement["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["model"] == "second-model")
        .unwrap();
    assert_eq!(second["money_status"], "unpriced", "{second}");
    assert_eq!(
        second["cost_coverage"]["zero_written_observations"], 1,
        "{second}"
    );
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let total = harness(&fleet["totals"], "claude");
    assert_eq!(total["money"][0]["kind"], "harness-calculated-estimate");
    assert_eq!(total["money"][0]["complete"], false, "{total}");
    assert!(total["money"][0]["amount"].is_null(), "{total}");
    assert_eq!(total["money"][0]["known_subtotal"], 0.5, "{total}");
    assert_eq!(
        total["cost_coverage"]["zero_written_observations"], 1,
        "{total}"
    );
    let text = fixture.text(&["status", "partial"]);
    assert!(text.contains("known subtotal"), "{text}");
    assert!(text.contains("money-coverage-incomplete"), "{text}");
}
