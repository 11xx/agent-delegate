//! Each run's own share of a backend session other runs resumed, read from
//! synthetic native recordings: the runs' spans and the remainder conserve the
//! session, and a fleet counts the session once, by its selected runs' spans.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

const CLAUDE_SESSION: &str = "00000000-0000-4000-8000-00000000a6c1";
const CODEX_SESSION: &str = "00000000-0000-4000-8000-00000000a6d1";
const COUNTERS: [&str; 4] = ["input", "output", "cache_read", "cache_write"];
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A Claude session one run started and two resumes continued: each process
/// appends its requests to the one recording and writes the session's
/// cumulative cost-state total, and a request a later process made after the
/// last run ended belongs to none of them. The newest total covers every
/// request, so the session's own figure is the recorded total.
fn claude_recording() -> String {
    let request = |n: u64, at: &str| {
        json!({"type":"assistant","sessionId":CLAUDE_SESSION,"uuid":format!("a{n}"),
            "requestId":format!("req-{n}"),"parentUuid":format!("u{n}"),"timestamp":at,
            "cwd":"/fixtures/project","message":{"id":format!("msg-{n}"),"role":"assistant",
            "model":"claude-fixture","usage":{"input_tokens":n,"output_tokens":10*n,
            "cache_read_input_tokens":100*n,"cache_creation_input_tokens":1000*n},
            "content":[{"type":"text","text":"Fixture step."}]}})
    };
    let user = |n: u64, at: &str| {
        json!({"type":"user","sessionId":CLAUDE_SESSION,"uuid":format!("u{n}"),
            "parentUuid":if n == 1 { Value::Null } else { json!(format!("a{}", n - 1)) },
            "timestamp":at,"cwd":"/fixtures/project",
            "message":{"role":"user","content":"Continue the fixture."}})
    };
    let cost_state = |n: u64| {
        json!({"type":"cost-state","sessionId":CLAUDE_SESSION,"startTime":1_767_261_600_000_u64,
            "totalCostUSD":0.01 * n as f64,"modelUsage":{"claude-fixture":{"inputTokens":n,"outputTokens":10*n,
            "cacheReadInputTokens":100*n,"cacheCreationInputTokens":1000*n}}})
    };
    [
        user(1, "2026-01-01T10:00:30Z"),
        request(1, "2026-01-01T10:01:00Z"),
        user(2, "2026-01-01T10:02:00Z"),
        request(2, "2026-01-01T10:03:00Z"),
        cost_state(3),
        user(3, "2026-01-01T10:10:30Z"),
        request(3, "2026-01-01T10:11:00Z"),
        cost_state(6),
        user(4, "2026-01-01T10:20:30Z"),
        request(4, "2026-01-01T10:21:00Z"),
        user(5, "2026-01-01T10:22:00Z"),
        request(5, "2026-01-01T10:23:00Z"),
        cost_state(15),
        user(6, "2026-01-01T10:40:00Z"),
        request(6, "2026-01-01T10:41:00Z"),
        cost_state(25),
    ]
    .iter()
    .map(|record| format!("{record}\n"))
    .collect()
}

/// A Codex session resumed once: each token count carries the cumulative
/// total, so a run's share is how far the total moved inside its span.
fn codex_recording() -> String {
    let count = |at: &str, total: u64, cached: u64, output: u64, last: [u64; 3]| {
        json!({"timestamp":at,"type":"event_msg","payload":{"type":"token_count","info":{
            "total_token_usage":{"input_tokens":total,"cached_input_tokens":cached,
                "cache_write_input_tokens":0,"output_tokens":output,"reasoning_output_tokens":0,
                "total_tokens":total + output},
            "last_token_usage":{"input_tokens":last[0],"cached_input_tokens":last[1],
                "cache_write_input_tokens":0,"output_tokens":last[2],"reasoning_output_tokens":0,
                "total_tokens":last[0] + last[2]}}}})
    };
    [
        json!({"timestamp":"2026-01-01T10:00:10Z","type":"session_meta","payload":{"id":CODEX_SESSION,
            "session_id":CODEX_SESSION,"timestamp":"2026-01-01T10:00:10Z","cwd":"/fixtures/project"}}),
        json!({"timestamp":"2026-01-01T10:00:20Z","type":"turn_context","payload":{"cwd":"/fixtures/project","model":"codex-fixture"}}),
        json!({"timestamp":"2026-01-01T10:00:30Z","type":"response_item","payload":{"type":"message","role":"user",
            "content":[{"type":"input_text","text":"Inspect the fixture."}]}}),
        count("2026-01-01T10:01:00Z", 500, 100, 50, [500, 100, 50]),
        count("2026-01-01T10:02:00Z", 1200, 400, 80, [700, 300, 30]),
        json!({"timestamp":"2026-01-01T10:10:30Z","type":"response_item","payload":{"type":"message","role":"user",
            "content":[{"type":"input_text","text":"Continue."}]}}),
        count("2026-01-01T10:11:00Z", 2000, 900, 130, [800, 500, 50]),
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
    session: &'a str,
    mode: &'a str,
    start: &'a str,
    /// The terminal record's end; none while the run is live.
    end: Option<&'a str>,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/run-span-usage-tests-{}-{}",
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
            &format!("claude/projects/-fixtures-project/{CLAUDE_SESSION}.jsonl"),
            &claude_recording(),
        );
        fixture.record(
            &format!("codex/sessions/2026/01/01/rollout-2026-01-01T10-00-10-{CODEX_SESSION}.jsonl"),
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
        let meta = json!({
            "route":{"backend":run.backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":run.backend,"mode":run.mode,"program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":"series","session_id":run.session,
            "start_timestamp":run.start,"first_output_deadline":run.start,"child_pid":null
        });
        fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
        if let Some(end) = run.end {
            fs::write(
                dir.join("exit"),
                json!({"kind":"exited","status":0,"end_timestamp":end}).to_string(),
            )
            .unwrap();
        }
    }

    fn claude_series(&self) {
        for (handle, mode, start, end) in [
            (
                "first",
                "run",
                "2026-01-01T10:00:00Z",
                "2026-01-01T10:05:00Z",
            ),
            (
                "second",
                "resume",
                "2026-01-01T10:10:00Z",
                "2026-01-01T10:15:00Z",
            ),
            (
                "third",
                "resume",
                "2026-01-01T10:20:00Z",
                "2026-01-01T10:25:00Z",
            ),
        ] {
            self.add(Run {
                handle,
                backend: "claude",
                session: CLAUDE_SESSION,
                mode,
                start,
                end: Some(end),
            });
        }
    }

    fn prices(&self) -> PathBuf {
        let path = self.root.join("prices.toml");
        // Round prices chosen so an estimate can be checked by hand; they are
        // no vendor's prices.
        fs::write(
            &path,
            "schema = \"tapes-price-table/1\"\ncurrency = \"USD\"\n\n[[models]]\n\
             id = \"claude-fixture\"\neffective = 2026-01-01\nsource = \"fixture\"\n\
             per_million = { uncached_input = 1.0, cache_read = 1.0, cache_write_5m = 1.0, \
             cache_write_1h = 1.0, output = 1.0 }\n",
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

fn tokens(measurement: &Value, counter: &str) -> u64 {
    measurement["tokens"][counter].as_u64().unwrap_or(0)
}

/// Claim: a run resuming a shared Claude session reports its own span beside
/// the session's figure, and the runs' spans with the remainder conserve the
/// session. Rejects every run reporting the session's growing total as its
/// own, and spans that drop or double-count a request.
#[test]
fn three_runs_of_a_resumed_claude_session_conserve_it() {
    let fixture = Fixture::new();
    fixture.claude_series();

    let usages: Vec<Value> = ["first", "second", "third"]
        .iter()
        .map(|handle| fixture.usage(handle))
        .collect();
    for usage in &usages {
        assert_eq!(usage["scope"]["shared"], true, "{usage}");
        let session = &usage["measurement"];
        assert_eq!(
            session["accounting"]["basis"], "recorded-total",
            "the session figure stays the session's for every run: {usage}"
        );
        assert_eq!(tokens(session, "input"), 25, "{usage}");
        assert!(usage.get("run_span_reason").is_none(), "{usage}");
    }
    let own: Vec<&Value> = usages
        .iter()
        .map(|usage| &usage["run_span"]["measurement"])
        .collect();
    assert_eq!(
        usages
            .iter()
            .map(|usage| usage["run_span"]["requests"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [2, 1, 2]
    );
    assert_eq!(
        own.iter()
            .map(|figure| tokens(figure, "input"))
            .collect::<Vec<_>>(),
        [3, 3, 9],
        "each run's figure is its own requests"
    );
    assert_eq!(usages[1]["run_span"]["handle"], "second");
    assert_eq!(usages[1]["run_span"]["from"], "2026-01-01T10:10:00Z");
    assert_eq!(usages[1]["run_span"]["to"], "2026-01-01T10:15:00Z");

    let split = &usages[0]["split"];
    assert_eq!(split["schema"], "tapes-usage-spans/6");
    assert_eq!(split["remainder"]["requests"], 1, "{split}");
    assert_eq!(split["session"]["requests"], 6);
    let whole = &split["session"]["measurement"];
    assert_eq!(whole["accounting"]["basis"], "summed-requests");
    for counter in COUNTERS {
        let spans: u64 = own.iter().map(|figure| tokens(figure, counter)).sum();
        assert_eq!(
            spans + tokens(&split["remainder"]["measurement"], counter),
            tokens(whole, counter),
            "{counter}: the runs' spans and the remainder conserve the session"
        );
    }
    assert_eq!(tokens(whole, "input"), 21);
    assert!(
        own.iter().all(|figure| figure["source_complete"] == true),
        "the reader's note on how it divides the recording qualifies no figure: {split}"
    );
    assert_eq!(split["notes"], json!(["span-reader-note"]));

    let text = fixture.text(&["status", "second"]);
    assert!(text.contains("whole-session figure"), "{text}");
    assert!(
        text.contains("this run's own span 2026-01-01T10:10:00Z..2026-01-01T10:15:00Z: 1 requests"),
        "{text}"
    );
    assert!(
        text.contains("outside every run's span: 1 of 6 session requests"),
        "{text}"
    );
}

/// Claim: `list --usage` counts a session several selected runs share once,
/// split among those runs' own spans, and reports the remainder they leave.
/// Rejects counting the shared session's whole figure, once or per run.
#[test]
fn a_fleet_counts_a_shared_session_once_by_its_runs_spans() {
    let fixture = Fixture::new();
    fixture.claude_series();

    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert_eq!(fleet["schema"], "agent-delegate-usage/3");
    let sessions = fleet["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "{fleet}");
    let split = &sessions[0]["split"];
    let spans: Vec<&str> = split["spans"]
        .as_array()
        .unwrap()
        .iter()
        .map(|span| span["handle"].as_str().unwrap())
        .collect();
    assert_eq!(spans, ["first", "second", "third"]);
    assert_eq!(split["remainder"]["requests"], 1, "{split}");

    let claude = &fleet["totals"][0];
    assert_eq!(claude["harness"], "claude");
    assert_eq!(claude["sessions"], 1, "{fleet}");
    assert_eq!(claude["figures"], 3);
    assert_eq!(claude["spans"], 3);
    assert_eq!(claude["runs"], 3);
    assert_eq!(claude["basis"], "summed-requests");
    for (counter, selected) in [("input", 15), ("output", 150), ("cache_read", 1500)] {
        assert_eq!(
            claude["counters"][counter]["amount"], selected,
            "{counter}: the selected runs' spans, without the remainder: {claude}"
        );
        assert_eq!(
            selected + tokens(&split["remainder"]["measurement"], counter),
            tokens(&split["session"]["measurement"], counter),
        );
    }

    let text = fixture.text(&["list", "--usage", "--all"]);
    assert!(
        text.contains("claude: 1 session, 3 runs · 3 run spans of shared sessions"),
        "{text}"
    );
    assert!(
        text.contains("outside the selected runs' spans: 1 of 6 session requests"),
        "{text}"
    );
}

/// Claim: a Codex session resumed once gives two run figures that conserve
/// the session, each the move of the cumulative total inside its span.
/// Rejects a run reporting the cumulative total it ended at.
#[test]
fn two_runs_of_a_resumed_codex_session_conserve_it() {
    let fixture = Fixture::new();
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
            "2026-01-01T10:10:00Z",
            "2026-01-01T10:15:00Z",
        ),
    ] {
        fixture.add(Run {
            handle,
            backend: "codex",
            session: CODEX_SESSION,
            mode,
            start,
            end: Some(end),
        });
    }
    let origin = fixture.usage("origin");
    let resumed = fixture.usage("resumed");
    assert_eq!(tokens(&origin["measurement"], "input"), 2000, "{origin}");
    assert_eq!(tokens(&origin["run_span"]["measurement"], "input"), 1200);
    assert_eq!(tokens(&resumed["run_span"]["measurement"], "input"), 800);
    assert_eq!(tokens(&resumed["run_span"]["measurement"], "output"), 50);
    let split = &resumed["split"];
    for counter in ["input", "output", "cache_read"] {
        assert_eq!(
            tokens(&origin["run_span"]["measurement"], counter)
                + tokens(&resumed["run_span"]["measurement"], counter)
                + tokens(&split["remainder"]["measurement"], counter),
            tokens(&split["session"]["measurement"], counter),
            "{counter}: {split}"
        );
    }
    assert_eq!(split["remainder"]["requests"], 0);
}

/// Claim: a run whose span is not established keeps only the session figure,
/// with a fixed reason, and a fleet holding one counts that session whole.
/// Rejects inventing a span from boundaries the run's records do not give.
#[test]
fn a_run_without_established_boundaries_keeps_only_the_session_figure() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "origin",
        backend: "claude",
        session: CLAUDE_SESSION,
        mode: "run",
        start: "2026-01-01T10:00:00Z",
        end: Some("2026-01-01T10:05:00Z"),
    });
    fixture.add(Run {
        handle: "inverted",
        backend: "claude",
        session: CLAUDE_SESSION,
        mode: "resume",
        start: "2026-01-01T10:20:00Z",
        end: Some("2026-01-01T10:10:00Z"),
    });
    let usage = fixture.usage("inverted");
    assert!(usage["measurement"].is_object(), "{usage}");
    assert!(usage.get("run_span").is_none(), "{usage}");
    assert!(usage.get("split").is_none(), "{usage}");
    assert_eq!(usage["run_span_reason"], "run-boundaries-inverted");
    let text = fixture.text(&["status", "inverted"]);
    assert!(
        text.contains("own span unestablished (run-boundaries-inverted); session figure only"),
        "{text}"
    );

    // The origin's own span stands, and the inverted run's requests stay in
    // the remainder it names.
    let origin = fixture.usage("origin");
    assert_eq!(origin["run_span"]["requests"], 2, "{origin}");
    assert_eq!(
        origin["split"]["unsplit"],
        json!([{"handle":"inverted","reason":"run-boundaries-inverted"}])
    );

    fixture.add(Run {
        handle: "live",
        backend: "claude",
        session: CLAUDE_SESSION,
        mode: "resume",
        start: "2026-01-01T10:30:00Z",
        end: None,
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    let session = &fleet["sessions"][0];
    assert!(session.get("split").is_none(), "{fleet}");
    assert_eq!(session["split_reason"], "run-boundaries-inverted");
    let claude = &fleet["totals"][0];
    assert_eq!(claude["spans"], 0);
    assert_eq!(claude["basis"], "recorded-total", "{claude}");
}

/// Claim: a run whose terminal record is missing has no span, so a fleet
/// selecting it counts its session whole. Rejects an open-ended span.
#[test]
fn a_live_selected_run_leaves_its_session_whole() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "origin",
        backend: "claude",
        session: CLAUDE_SESSION,
        mode: "run",
        start: "2026-01-01T10:00:00Z",
        end: Some("2026-01-01T10:05:00Z"),
    });
    fixture.add(Run {
        handle: "live",
        backend: "claude",
        session: CLAUDE_SESSION,
        mode: "resume",
        start: "2026-01-01T10:10:00Z",
        end: None,
    });
    let fleet = fixture.json(&["list", "--usage", "--all", "--json"]);
    assert_eq!(
        fleet["sessions"][0]["split_reason"], "run-end-unestablished",
        "{fleet}"
    );
    let origin = fixture.usage("origin");
    assert_eq!(
        origin["split"]["unsplit"],
        json!([{"handle":"live","reason":"run-end-unestablished"}]),
        "{origin}"
    );
}

/// Claim: a price table puts a list-price estimate beside the session, each
/// run span and the fleet total, never in place of the harness's money.
/// Rejects a missing estimate and one that replaces the harness figure.
#[test]
fn a_price_table_estimates_run_and_fleet_figures() {
    let fixture = Fixture::new();
    fixture.claude_series();
    let prices = fixture.prices();
    let prices = prices.to_str().unwrap();

    let usage = fixture.json(&["status", "second", "--json", "--prices", prices])["usage"].clone();
    let session = &usage["measurement"];
    assert_eq!(
        session["money"][0]["kind"], "harness-calculated-estimate",
        "{usage}"
    );
    assert_eq!(
        session["list_price_estimate"]["kind"],
        "list-price-estimate"
    );
    // One dollar per million tokens of every category: request 3 alone.
    let own = &usage["run_span"]["measurement"]["list_price_estimate"];
    assert_eq!(own["currency"], "USD", "{usage}");
    assert!(
        (own["amount"].as_f64().unwrap() - 3333e-6).abs() < 1e-9,
        "{own}"
    );

    let fleet = fixture.json(&["list", "--usage", "--all", "--json", "--prices", prices]);
    let total = &fleet["totals"][0]["list_price_estimate"];
    assert_eq!(total["figures"], 3, "{fleet}");
    assert!(
        (total["known_subtotal"].as_f64().unwrap() - 16665e-6).abs() < 1e-9,
        "the selected spans' estimates add: {total}"
    );
    let text = fixture.text(&["list", "--usage", "--all", "--prices", prices]);
    assert!(text.contains("list-price estimate USD"), "{text}");

    let missing = fixture
        .command(&[
            "status",
            "second",
            "--json",
            "--prices",
            "/nonexistent/prices.toml",
        ])
        .output()
        .unwrap();
    assert!(
        !missing.status.success(),
        "a named table that is missing refuses"
    );
}
