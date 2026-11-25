//! What the exchange reader's peer scan costs as the run store grows.
//!
//! A followed resumed run must be told apart from every other run of its
//! backend that could have recorded into its session. A run whose recorded
//! session id cannot name it, with or without a captured boundary, and a run
//! whose abbreviated id its boundary resolved at capture, are settled from
//! their metadata without reading any recording. A follower's first read then
//! costs its own recording plus each other run's metadata, and a wake after
//! an append rereads no metadata that did not change. Both hold at two store
//! sizes.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::RunStore;
use chrono::{Duration as Span, Utc};
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const SESSION: &str = "00000000-0000-4000-8000-00000000d3e0";
const RECORDING_BYTES: usize = 3 * 1024 * 1024;
const PEER_BYTES: usize = 2 * 1024 * 1024;
const SMALL_BYTES: usize = 8 * 1024;
/// Earlier runs of the followed session that recorded an abbreviation of
/// its id; each boundary captured the canonical id.
const ABBREVIATED: usize = 5;
const SMALL_STORE: usize = 120;
const LARGE_STORE: usize = 360;
/// Bytes a follower's first read may take: a few passes over its own
/// recording, its run directory, and every other run's metadata.
const FIRST_READ_BOUND: u64 = 4 * RECORDING_BYTES as u64;
/// Bytes each additional run in the store may add to a first read: its
/// `meta.json`, never its recording.
const PER_RUN_BOUND: u64 = 4 * 1024;
/// Bytes a wake after an append may read: the appended records and the
/// followed run's own small files, whatever the store holds.
const APPEND_READ_BOUND: u64 = 64 * 1024;
/// Bytes the larger store may add to that wake: none of the other runs'
/// metadata is read again.
const APPEND_GROWTH_BOUND: u64 = 8 * 1024;

fn record(session: &str, kind: &str, uuid: &str, at: chrono::DateTime<Utc>, text: &str) -> String {
    let content = if kind == "assistant" {
        json!([{"type":"text","text":text}])
    } else {
        json!(text)
    };
    format!(
        "{}\n",
        json!({"type":kind,"sessionId":session,"uuid":uuid,"parentUuid":null,"timestamp":at,
            "cwd":"/fixtures/project","message":{"role":kind,"content":content}})
    )
}

/// A Claude recording of at least `bytes`, alternating user and assistant
/// records, the way Claude names one: `<projects>/<encoded cwd>/<uuid>.jsonl`.
fn write_recording(path: &Path, session: &str, bytes: usize, start: chrono::DateTime<Utc>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let filler = "fixture transcript text ".repeat(40);
    let mut body = String::with_capacity(bytes + 4096);
    let mut index = 0;
    while body.len() < bytes {
        let kind = if index % 2 == 0 { "user" } else { "assistant" };
        body.push_str(&record(
            session,
            kind,
            &format!("{session}-{index}"),
            start + Span::milliseconds(index as i64),
            &format!("{kind} {index}: {filler}"),
        ));
        index += 1;
    }
    fs::write(path, body).unwrap();
}

/// What one other run of the store recorded.
enum Other {
    /// A finished run with a multi-megabyte recording of its own session.
    Peer,
    /// A finished run whose recording is gone.
    Lost,
    /// A finished run with a multi-megabyte recording and no captured
    /// boundary.
    Legacy,
    /// A finished run with a short recording of its own session.
    Small,
}

impl Other {
    fn of(index: usize) -> Self {
        match index % 12 {
            0 => Self::Peer,
            1 => Self::Lost,
            2 => Self::Legacy,
            _ => Self::Small,
        }
    }
}

struct Run<'a> {
    label: &'a str,
    mode: &'a str,
    session: &'a str,
    /// The session id the exchange boundary captured; without one the run
    /// has no boundary.
    captured: Option<&'a str>,
    offset: u64,
    started: chrono::DateTime<Utc>,
    ended: Option<chrono::DateTime<Utc>>,
}

struct Fixture {
    root: PathBuf,
    state: PathBuf,
    started: chrono::DateTime<Utc>,
    others: usize,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/exchange-peer-scan-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let state = root.join("state");
        fs::create_dir_all(&state).unwrap();
        Self {
            root,
            state,
            started: Utc::now() - Span::minutes(30),
            others: 0,
        }
    }

    fn recording(&self, session: &str) -> PathBuf {
        self.state
            .join("claude/projects/-fixtures-project")
            .join(format!("{session}.jsonl"))
    }

    /// One Claude run of `session` whose exchange boundary, when it has one,
    /// starts at `offset`.
    fn add_run(&self, run: Run<'_>) -> String {
        let paths = RunStore::new(self.state.join("agent-delegate"))
            .create_run(Some(run.label), "claude")
            .unwrap();
        fs::write(
            &paths.meta,
            json!({
                "route":{"backend":"claude","effort":"low","model":"fixture-model","profile":"implement",
                    "provider":"fixture","route_version":"fixture","stability":"stable"},
                "backend":"claude","mode":run.mode,"program":"claude","argv":[],
                "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":paths.brief,
                "brief_source":"fixture","label":run.label,"session_id":run.session,
                "start_timestamp":run.started,"first_output_deadline":run.started + Span::minutes(1),
                "child_pid":null
            })
            .to_string(),
        )
        .unwrap();
        if let Some(captured) = run.captured {
            fs::write(
                paths.dir.join("exchange-boundary.json"),
                json!({
                    "schema":"agent-delegate-exchange-boundary/1","backend":"claude","session_id":captured,
                    "path":self.recording(captured),"offset":run.offset,"after_record":null,"record_mode":false,
                    "end_record":null,"started_at":run.started,"unavailable":null,"turn_id":null,
                    "end":null,"end_path":null,"ended_at":run.ended
                })
                .to_string(),
            )
            .unwrap();
        }
        agent_delegate::events::append(&paths, "dispatched", json!({})).unwrap();
        if let Some(ended) = run.ended {
            fs::write(
                &paths.exit,
                json!({"kind":"exited","status":0,"end_timestamp":ended}).to_string(),
            )
            .unwrap();
        }
        paths.handle
    }

    /// Add other runs until the store holds `total` besides the followed
    /// session's runs.
    fn grow(&mut self, total: usize) {
        let started = self.started - Span::days(1);
        while self.others < total {
            let index = self.others;
            let own = format!("00000000-0000-4000-8000-{index:012x}");
            let (session, captured) = match Other::of(index) {
                Other::Peer | Other::Legacy => {
                    write_recording(&self.recording(&own), &own, PEER_BYTES, started);
                    let legacy = matches!(Other::of(index), Other::Legacy);
                    (own.as_str(), (!legacy).then_some(own.as_str()))
                }
                Other::Small => {
                    write_recording(&self.recording(&own), &own, SMALL_BYTES, started);
                    (own.as_str(), Some(own.as_str()))
                }
                Other::Lost => (own.as_str(), Some(own.as_str())),
            };
            self.add_run(Run {
                label: &format!("other-{index}"),
                mode: "run",
                session,
                captured,
                offset: 0,
                started,
                ended: Some(started + Span::minutes(5)),
            });
            self.others += 1;
        }
    }

    fn follow(&self, handle: &str, consumer: &str, output: &Path) -> Child {
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(["follow", handle, "--consumer", consumer, "--json"])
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
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("CODEX_THREAD_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .stdout(fs::File::create(output).unwrap())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Bytes the process has read.
fn read_bytes(pid: u32) -> u64 {
    fs::read_to_string(format!("/proc/{pid}/io"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap()
}

fn wait_for(output: &Path, needle: &str, child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(600);
    while !fs::read_to_string(output).unwrap().contains(needle) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "follow exited early: {}",
            fs::read_to_string(output).unwrap()
        );
        assert!(Instant::now() < deadline, "follow never printed {needle}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// A fresh follower's first read and its wake after one appended record.
fn measure(fixture: &Fixture, handle: &str, recording: &Path, round: &str) -> (u64, u64) {
    let output = fixture.root.join(format!("follow-{round}.jsonl"));
    let mut child = fixture.follow(handle, round, &output);
    let pid = child.id();
    wait_for(&output, "\"kind\":\"message\"", &mut child);
    thread::sleep(Duration::from_millis(300));
    let first = read_bytes(pid);
    let text = format!("appended in round {round}");
    OpenOptions::new()
        .append(true)
        .open(recording)
        .unwrap()
        .write_all(record(SESSION, "assistant", round, Utc::now(), &text).as_bytes())
        .unwrap();
    wait_for(&output, &text, &mut child);
    let appended = read_bytes(pid) - first;
    let _ = child.kill();
    let _ = child.wait();
    let rows = fs::read_to_string(&output).unwrap();
    assert!(!rows.contains("exchange-unavailable"), "{rows}");
    (first, appended)
}

#[test]
fn a_followers_reads_grow_with_the_store_only_by_its_metadata() {
    let mut fixture = Fixture::new();
    let started = fixture.started;
    let recording = fixture.recording(SESSION);
    write_recording(&recording, SESSION, RECORDING_BYTES, started);
    // The resumed session's earlier run shares the recording and ends where
    // the followed run begins.
    fixture.add_run(Run {
        label: "parent",
        mode: "run",
        session: SESSION,
        captured: Some(SESSION),
        offset: 0,
        started: started - Span::hours(1),
        ended: Some(started - Span::minutes(1)),
    });
    for index in 0..ABBREVIATED {
        fixture.add_run(Run {
            label: &format!("abbreviated-{index}"),
            mode: "run",
            session: &SESSION[..34],
            captured: Some(SESSION),
            offset: 0,
            started: started - Span::hours(2),
            ended: Some(started - Span::hours(2) + Span::minutes(5)),
        });
    }
    let offset = fs::metadata(&recording).unwrap().len() - 64 * 1024;
    let handle = fixture.add_run(Run {
        label: "followed",
        mode: "resume",
        session: SESSION,
        captured: Some(SESSION),
        offset,
        started,
        ended: None,
    });

    fixture.grow(SMALL_STORE);
    let (small_first, small_append) = measure(&fixture, &handle, &recording, "small");
    fixture.grow(LARGE_STORE);
    let (large_first, large_append) = measure(&fixture, &handle, &recording, "large");
    eprintln!(
        "{SMALL_STORE} runs: first read {small_first} bytes, append wake {small_append} bytes; \
         {LARGE_STORE} runs: first read {large_first} bytes, append wake {large_append} bytes"
    );

    for (runs, first, append) in [
        (SMALL_STORE, small_first, small_append),
        (LARGE_STORE, large_first, large_append),
    ] {
        assert!(
            first < FIRST_READ_BOUND,
            "with {runs} other runs a first read took {first} bytes"
        );
        assert!(
            append < APPEND_READ_BOUND,
            "with {runs} other runs the wake after an append read {append} bytes"
        );
    }
    let added = (LARGE_STORE - SMALL_STORE) as u64;
    let growth = large_first.saturating_sub(small_first);
    assert!(
        growth < added * PER_RUN_BOUND,
        "{added} more runs added {growth} bytes to a first read"
    );
    let growth = large_append.abs_diff(small_append);
    assert!(
        growth < APPEND_GROWTH_BOUND,
        "{added} more runs changed the wake after an append by {growth} bytes"
    );
}
