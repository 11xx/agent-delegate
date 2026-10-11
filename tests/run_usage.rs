//! What each delegated run consumed, read from synthetic native recordings.
#[path = "common/executable.rs"]
mod executable;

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
    assert_eq!(fleet["schema"], "agent-delegate-usage/1");
    let claude = harness(&fleet["totals"], "claude");
    assert_eq!(claude["sessions"], 1, "{fleet}");
    assert_eq!(claude["runs"], 2);
    assert_eq!(claude["tokens"]["input"], 11, "{fleet}");
    assert_eq!(claude["tokens"]["output"], 22);
    assert_eq!(fleet["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(fleet["sessions"][0]["runs"], json!(["parent", "child"]));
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
        harness(&by_label["totals"], "claude")["tokens"]["input"],
        1111
    );
    assert_eq!(harness(&by_label["totals"], "claude")["sessions"], 2);
    assert_eq!(harness(&by_label["totals"], "pi")["tokens"]["input"], 11);
    assert_eq!(
        harness(&by_label["totals"], "pi")["money"][0]["amount"],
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
        harness(&review["totals"], "claude")["tokens"]["input"],
        1111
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
    assert_eq!(harness(&all["totals"], "claude")["tokens"]["input"], 1111);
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
    assert_eq!(collected["schema"], "agent-delegate-wait/1");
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
    let output = fixture
        .command(&["list", "--usage", "--all", "--json"])
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("metadata-unreadable") && error.contains("broken"),
        "{error}"
    );
    assert!(!error.contains(fixture.root.to_str().unwrap()), "{error}");
}
