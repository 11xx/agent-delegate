//! Readers of a run's exchange and writers of its event log agree with a
//! whole read of the same files.
//!
//! - An incremental exchange reader keeps no answer about a peer run that
//!   rests on resolving an abbreviated session id against the stores, so it
//!   refuses the same ambiguity a fresh read refuses.
//! - A reader's first read takes no metadata of runs that cannot share its
//!   session, at any store size, and still finds a sharing run whose session
//!   key is missing or out of date.
//! - An event writer resumes its fold only from a log that is byte for byte
//!   the one its checkpoint was taken from.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::events::{self, RunEvent, RunState};
use agent_delegate::{RunPaths, RunStore};
use chrono::{Duration as Span, Utc};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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

/// A Claude recording of `records` alternating user and assistant records,
/// the way Claude names one: `<projects>/<encoded cwd>/<uuid>.jsonl`. Each
/// record's text is `<kind> <index>: <filler>`.
fn write_recording(path: &Path, session: &str, records: usize, start: chrono::DateTime<Utc>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let filler = "fixture transcript text ".repeat(20);
    let mut body = String::new();
    for index in 0..records {
        let kind = if index % 2 == 0 { "user" } else { "assistant" };
        body.push_str(&record(
            session,
            kind,
            &format!("{session}-{index}"),
            start + Span::milliseconds(index as i64),
            &format!("{kind} {index}: {filler}"),
        ));
    }
    fs::write(path, body).unwrap();
}

/// Byte offset at which record `index` of a recording begins.
fn record_offset(path: &Path, index: usize) -> u64 {
    let body = fs::read(path).unwrap();
    body.split_inclusive(|byte| *byte == b'\n')
        .take(index)
        .map(|line| line.len() as u64)
        .sum()
}

/// How a run's `meta.json` came to be written.
#[derive(Clone, Copy)]
enum Written {
    /// By the run store, which keeps the run's session key with it.
    Store,
    /// Whole, by a writer that keeps no session key.
    Raw,
}

struct Run<'a> {
    backend: &'a str,
    label: &'a str,
    mode: &'a str,
    session: &'a str,
    /// The session id and offset the exchange boundary captured; without
    /// one the run has no boundary.
    boundary: Option<(&'a str, u64)>,
    started: chrono::DateTime<Utc>,
    ended: Option<chrono::DateTime<Utc>>,
    /// Bytes of argv padding, so a metadata read has a measurable size.
    padding: usize,
    written: Written,
}

struct Fixture {
    root: PathBuf,
    state: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/review4-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let state = root.join("state");
        fs::create_dir_all(&state).unwrap();
        Self { root, state }
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn recording(&self, session: &str) -> PathBuf {
        self.state
            .join("claude/projects/-fixtures-project")
            .join(format!("{session}.jsonl"))
    }

    fn meta(&self, paths: &RunPaths, run: &Run<'_>) -> Value {
        json!({
            "route":{"backend":run.backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":run.backend,"mode":run.mode,"program":run.backend,
            "argv":["x".repeat(run.padding)],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":paths.brief,
            "brief_source":"fixture","label":run.label,"session_id":run.session,
            "start_timestamp":run.started,"first_output_deadline":run.started + Span::minutes(1),
            "child_pid":null
        })
    }

    fn add_run(&self, run: Run<'_>) -> RunPaths {
        let paths = self
            .store()
            .create_run(Some(run.label), run.backend)
            .unwrap();
        fs::write(&paths.meta, self.meta(&paths, &run).to_string()).unwrap();
        if matches!(run.written, Written::Store) {
            paths.modify_meta(|_| {}).unwrap();
        }
        if let Some((captured, offset)) = run.boundary {
            fs::write(
                paths.dir.join("exchange-boundary.json"),
                json!({
                    "schema":"agent-delegate-exchange-boundary/1","backend":run.backend,
                    "session_id":captured,"path":self.recording(captured),"offset":offset,
                    "after_record":null,"record_mode":false,"end_record":null,
                    "started_at":run.started,"unavailable":null,"turn_id":null,
                    "end":null,"end_path":null,"ended_at":run.ended
                })
                .to_string(),
            )
            .unwrap();
        }
        events::append(&paths, "dispatched", json!({})).unwrap();
        if let Some(ended) = run.ended {
            fs::write(
                &paths.exit,
                json!({"kind":"exited","status":0,"end_timestamp":ended}).to_string(),
            )
            .unwrap();
        }
        paths
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args(args)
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
            .env_remove("ANTIGRAVITY_CONVERSATION_ID");
        command
    }

    fn follow(&self, handle: &str, consumer: &str, output: &Path) -> Child {
        self.command(&["follow", handle, "--consumer", consumer, "--json"])
            .stdout(fs::File::create(output).unwrap())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }

    fn exchange(&self, handle: &str) -> Output {
        self.command(&["exchange", handle, "--json", "--tail", "2000"])
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Bytes the process has read through read-family system calls.
fn read_bytes(pid: u32) -> u64 {
    fs::read_to_string(format!("/proc/{pid}/io"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap()
}

/// Wait until `output` contains one of `needles`, and return which.
fn wait_for_any<'a>(output: &Path, needles: &[&'a str], child: &mut Child) -> &'a str {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let rows = fs::read_to_string(output).unwrap();
        if let Some(found) = needles.iter().find(|needle| rows.contains(**needle)) {
            return found;
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "follow exited early: {rows}"
        );
        assert!(
            Instant::now() < deadline,
            "follow never printed {needles:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn append_record(recording: &Path, session: &str, uuid: &str, text: &str) {
    OpenOptions::new()
        .append(true)
        .open(recording)
        .unwrap()
        .write_all(record(session, "assistant", uuid, Utc::now(), text).as_bytes())
        .unwrap();
}

/// A follower and a fresh read of a run's timeline must agree once a peer's
/// abbreviated session id stops naming one recording. The followed run
/// captured its start; the peer recorded only an abbreviation and captured
/// no boundary, so it cannot bound the followed span whichever recording it
/// names, and both readers go on reading it. Rejects a follower and a fresh
/// read that answer differently about the same span.
#[test]
fn a_follower_and_a_fresh_read_agree_when_a_peer_id_becomes_ambiguous() {
    const SESSION: &str = "00000000-0000-4000-8000-00000000e100";
    const SIBLING: &str = "00000000-0000-4000-8000-000000ffe1ff";
    let abbreviated = &SESSION[..30];
    assert!(SIBLING.starts_with(abbreviated));
    let fixture = Fixture::new("ambiguous");
    let started = Utc::now() - Span::minutes(30);
    let recording = fixture.recording(SESSION);
    write_recording(&recording, SESSION, 40, started);
    fixture.add_run(Run {
        backend: "claude",
        label: "abbreviated",
        mode: "run",
        session: abbreviated,
        boundary: None,
        started: started - Span::hours(2),
        ended: Some(started - Span::hours(1)),
        padding: 0,
        written: Written::Store,
    });
    let followed = fixture.add_run(Run {
        backend: "claude",
        label: "followed",
        mode: "resume",
        session: SESSION,
        boundary: Some((SESSION, record_offset(&recording, 20))),
        started,
        ended: None,
        padding: 0,
        written: Written::Store,
    });

    let fresh = fixture.exchange(&followed.handle);
    assert!(
        fresh.status.success(),
        "a fresh read of the unambiguous store failed: {}",
        String::from_utf8_lossy(&fresh.stderr)
    );
    let output = fixture.root.join("follow.jsonl");
    let mut child = fixture
        .command(&["exchange", &followed.handle, "--follow", "--json"])
        .stdout(fs::File::create(&output).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_for_any(&output, &["\"kind\":\"message\""], &mut child);

    write_recording(&fixture.recording(SIBLING), SIBLING, 2, started);
    let fresh = fixture.exchange(&followed.handle);
    assert!(
        fresh.status.success(),
        "a fresh read refused a peer that cannot bound the span: {}",
        String::from_utf8_lossy(&fresh.stderr)
    );
    append_record(
        &recording,
        SESSION,
        "appended",
        "appended after the sibling",
    );
    let seen = wait_for_any(
        &output,
        &["exchange unavailable", "appended after the sibling"],
        &mut child,
    );
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        seen,
        "appended after the sibling",
        "the follower refused the span a fresh read accepts: {}",
        String::from_utf8_lossy(&fresh.stdout)
    );
}

const SCAN_SESSION: &str = "00000000-0000-4000-8000-00000000e200";
/// Metadata size of each unrelated run, near the largest the real stores hold.
const META_PADDING: usize = 4 * 1024;
const SMALL_STORE: usize = 200;
const LARGE_STORE: usize = 1200;
/// Runs among each store's unrelated ones whose metadata a writer without
/// session keys wrote.
const RAW_SHARE: usize = 8;
/// Bytes a larger store may add to a cold reader's first read once every
/// run's session key is current: none of the added runs' metadata.
const COLD_GROWTH_BOUND: u64 = 64 * 1024;

/// Add unrelated runs until the store holds `total` of them: Claude runs of
/// their own sessions and Codex runs, one in `RAW_SHARE` written without a
/// session key.
fn grow(fixture: &Fixture, others: &mut usize, total: usize, started: chrono::DateTime<Utc>) {
    while *others < total {
        let index = *others;
        let session = format!("00000000-0000-4000-8000-0000{index:08x}");
        fixture.add_run(Run {
            backend: if index.is_multiple_of(2) {
                "claude"
            } else {
                "codex"
            },
            label: &format!("other-{index}"),
            mode: "run",
            session: &session,
            boundary: None,
            started,
            ended: Some(started + Span::minutes(5)),
            padding: META_PADDING,
            written: if index.is_multiple_of(RAW_SHARE) {
                Written::Raw
            } else {
                Written::Store
            },
        });
        *others += 1;
    }
}

/// Bytes a new follower reads before its first message.
fn first_read(fixture: &Fixture, handle: &str, round: &str) -> u64 {
    let output = fixture.root.join(format!("follow-{round}.jsonl"));
    let mut child = fixture.follow(handle, round, &output);
    wait_for_any(&output, &["\"kind\":\"message\""], &mut child);
    thread::sleep(Duration::from_millis(300));
    let read = read_bytes(child.id());
    let _ = child.kill();
    let _ = child.wait();
    let rows = fs::read_to_string(&output).unwrap();
    assert!(!rows.contains("exchange-unavailable"), "{rows}");
    read
}

/// A cold reader must not read the metadata of runs that cannot share its
/// session. Reading every run's `meta.json` makes each new follower, exchange
/// view or dashboard pane cost the whole store's metadata before its first
/// message: megabytes on a store of a few thousand runs.
#[test]
fn a_cold_readers_first_read_takes_no_metadata_of_unrelated_runs() {
    let fixture = Fixture::new("cold");
    let started = Utc::now() - Span::minutes(30);
    let recording = fixture.recording(SCAN_SESSION);
    write_recording(&recording, SCAN_SESSION, 200, started);
    let followed = fixture.add_run(Run {
        backend: "claude",
        label: "followed",
        mode: "resume",
        session: SCAN_SESSION,
        boundary: Some((SCAN_SESSION, record_offset(&recording, 150))),
        started,
        ended: None,
        padding: 0,
        written: Written::Store,
    });
    let mut others = 0;
    let earlier = started - Span::days(1);
    grow(&fixture, &mut others, SMALL_STORE, earlier);
    // The first reader of a store learns the session keys a writer left out.
    let small_repair = first_read(&fixture, &followed.handle, "small-repair");
    let small = first_read(&fixture, &followed.handle, "small");
    grow(&fixture, &mut others, LARGE_STORE, earlier);
    let large_repair = first_read(&fixture, &followed.handle, "large-repair");
    let large = first_read(&fixture, &followed.handle, "large");
    eprintln!(
        "{SMALL_STORE} runs: first read {small_repair} then {small} bytes; \
         {LARGE_STORE} runs: first read {large_repair} then {large} bytes"
    );
    let added = (LARGE_STORE - SMALL_STORE) as u64;
    let growth = large.saturating_sub(small);
    assert!(
        growth < COLD_GROWTH_BOUND,
        "{added} more unrelated runs added {growth} bytes to a cold first read"
    );
    let raw = added / RAW_SHARE as u64;
    let growth = large_repair.saturating_sub(small_repair);
    assert!(
        growth < raw * (META_PADDING as u64 + 1024) + COLD_GROWTH_BOUND,
        "{added} more unrelated runs, {raw} of them without a session key, added {growth} \
         bytes to the first read that repairs their keys"
    );
}

/// The `assistant <index>` labels of a finished run's exchange, read fresh.
fn assistant_texts(fixture: &Fixture, handle: &str) -> Vec<String> {
    let output = fixture.exchange(handle);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["kind"] == "message" && row["role"] == "assistant")
        .map(|row| {
            let text = row["text"].as_str().unwrap();
            text.split(':').next().unwrap().to_owned()
        })
        .collect()
}

/// A run that resumed the followed session later bounds the followed run's
/// span, whether its session key is missing or names another session. A
/// reader that trusted a key without checking it against the metadata it was
/// taken from would attribute the later run's turns to the followed run.
#[test]
fn a_sharing_run_with_a_missing_or_stale_session_key_still_bounds_the_span() {
    for stale in [false, true] {
        let fixture = Fixture::new("stale-key");
        let started = Utc::now() - Span::hours(3);
        let recording = fixture.recording(SCAN_SESSION);
        write_recording(&recording, SCAN_SESSION, 20, started);
        let followed = fixture.add_run(Run {
            backend: "claude",
            label: "followed",
            mode: "run",
            session: SCAN_SESSION,
            boundary: Some((SCAN_SESSION, 0)),
            started,
            ended: Some(started + Span::hours(1)),
            padding: 0,
            written: Written::Store,
        });
        let later = Run {
            backend: "claude",
            label: "later",
            mode: "resume",
            // A stale key names another session of the same length, which
            // the run's metadata was later rewritten from.
            session: if stale {
                "00000000-0000-4000-8000-00000000e2ff"
            } else {
                SCAN_SESSION
            },
            boundary: Some((SCAN_SESSION, record_offset(&recording, 10))),
            started: started + Span::hours(2),
            ended: Some(started + Span::hours(2) + Span::minutes(5)),
            padding: 0,
            written: if stale { Written::Store } else { Written::Raw },
        };
        let paths = fixture.add_run(later);
        if stale {
            // Every reader now learns the stale key before the rewrite.
            assistant_texts(&fixture, &followed.handle);
            let meta = fs::read_to_string(&paths.meta).unwrap();
            let rewritten = meta.replace("00000000e2ff", "00000000e200");
            assert_eq!(meta.len(), rewritten.len());
            fs::write(&paths.meta, rewritten).unwrap();
        }
        let texts = assistant_texts(&fixture, &followed.handle);
        assert!(
            texts.iter().any(|text| text == "assistant 9"),
            "stale={stale}: {texts:?}"
        );
        assert!(
            !texts.iter().any(|text| text == "assistant 11"),
            "stale={stale}: the later run's turns were attributed to the followed run: {texts:?}"
        );
    }
}

fn stalled(since: &str) -> Value {
    json!({"signal": "unanswered-tool-call", "tool": "shell", "since": since})
}

fn activity() -> Value {
    json!({"type": "tool-call", "tool": "shell", "summary": "bounded fixture command"})
}

/// A writer's snapshot must equal a whole fold of the log even when a line
/// before the checkpoint's final one was rewritten in place at the same
/// length. A writer that checked only the final line would resume the fold
/// the checkpoint holds and rebuild the snapshot from the old line.
#[test]
fn a_writer_refolds_a_log_whose_earlier_line_was_rewritten() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "target/review4-events-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let paths = RunStore::new(&root)
        .create_run(Some("rewrite"), "codex")
        .unwrap();
    fs::write(&paths.events, "").unwrap();
    events::append(&paths, "dispatched", json!({})).unwrap();
    events::append(&paths, "stalled", stalled("2026-01-01T00:00:00Z")).unwrap();
    events::append(&paths, "activity", activity()).unwrap();
    let original = fs::read_to_string(&paths.events).unwrap();
    let rewritten = original.replace("2026-01-01T00:00:00Z", "2026-02-02T00:00:00Z");
    assert_eq!(rewritten.len(), original.len());
    fs::write(&paths.events, rewritten).unwrap();
    fs::remove_file(&paths.state).unwrap();

    events::append(&paths, "activity", activity()).unwrap();
    let logged: Vec<RunEvent> = fs::read_to_string(&paths.events)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let snapshot: RunState = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    let _ = fs::remove_dir_all(&root);
    assert_eq!(
        snapshot.stall.as_ref().map(|stall| stall["since"].clone()),
        Some(json!("2026-02-02T00:00:00Z")),
        "the snapshot kept the rewritten line's old value"
    );
    assert_eq!(snapshot, RunState::fold(&paths.handle, &logged).unwrap());
}
