//! What `follow` costs while a working run's transcript is quiet.
//!
//! A resumed run knows its session id from dispatch, so every `follow` wake
//! reads its exchange. The store also holds other Claude runs, some with
//! their own recordings and some whose recordings are gone, which the
//! exchange read must rule out as sharers of the session, and runs of other
//! backends. While the followed recording is unchanged, a wake reads neither
//! it, the peers' recordings, nor the store's other runs; after an append, a
//! wake reads the appended bytes and resolves no peer again.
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

const SESSION: &str = "00000000-0000-4000-8000-00000000d3d0";
const PEERS: usize = 12;
const LOST: usize = 20;
const BYSTANDERS: usize = 200;
const RECORDING_BYTES: usize = 3 * 1024 * 1024;
const PEER_BYTES: usize = 2 * 1024 * 1024;
const WINDOW: Duration = Duration::from_secs(3);
/// Bytes a quiet follower may read in `WINDOW`: its run directory's small
/// files on each wake, below one pass over the store's run metadata.
const QUIET_READ_BOUND: u64 = 64 * 1024;
/// CPU a quiet follower may spend in `WINDOW`, in clock ticks.
const QUIET_TICK_BOUND: u64 = 20;
/// Bytes one wake after an append may read: the appended records and the
/// store's small run files, below one pass over the followed recording.
const APPEND_READ_BOUND: u64 = 1024 * 1024;

fn peer_session(index: usize) -> String {
    format!("00000000-0000-4000-8000-0000000d3d{index:02x}")
}

fn lost_session(index: usize) -> String {
    format!("00000000-0000-4000-8000-0000000a{index:04x}")
}

fn bystander_session(index: usize) -> String {
    format!("00000000-0000-4000-8000-000000b{index:05x}")
}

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
        let at = start + Span::milliseconds(index as i64);
        body.push_str(&record(
            session,
            kind,
            &format!("{session}-{index}"),
            at,
            &format!("{kind} {index}: {filler}"),
        ));
        index += 1;
    }
    fs::write(path, body).unwrap();
}

/// One `backend` run of `session`; a Claude run's exchange boundary starts
/// at `offset`.
struct Run<'a> {
    backend: &'a str,
    label: &'a str,
    mode: &'a str,
    session: &'a str,
    offset: u64,
    started: chrono::DateTime<Utc>,
    ended: Option<chrono::DateTime<Utc>>,
}

struct Fixture {
    root: PathBuf,
    state: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/follow-quiet-transcript-{}",
            std::process::id()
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

    /// One run as `run` describes it.
    fn add_run(&self, run: Run<'_>) -> String {
        let Run {
            backend,
            label,
            mode,
            session,
            offset,
            started,
            ended,
        } = run;
        let paths = self.store().create_run(Some(label), backend).unwrap();
        fs::write(
            &paths.meta,
            json!({
                "route":{"backend":backend,"effort":"low","model":"fixture-model","profile":"implement",
                    "provider":"fixture","route_version":"fixture","stability":"stable"},
                "backend":backend,"mode":mode,"program":backend,"argv":[],
                "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":paths.brief,
                "brief_source":"fixture","label":label,"session_id":session,
                "start_timestamp":started,"first_output_deadline":started + Span::minutes(1),
                "child_pid":null
            })
            .to_string(),
        )
        .unwrap();
        if backend == "claude" {
            fs::write(
                paths.dir.join("exchange-boundary.json"),
                json!({
                    "schema":"agent-delegate-exchange-boundary/1","backend":backend,"session_id":session,
                    "path":self.recording(session),"offset":offset,"after_record":null,"record_mode":false,
                    "end_record":null,"started_at":started,"unavailable":null,"turn_id":null,
                    "end":null,"end_path":null,"ended_at":ended
                })
                .to_string(),
            )
            .unwrap();
        }
        agent_delegate::events::append(&paths, "dispatched", json!({})).unwrap();
        if let Some(ended) = ended {
            fs::write(
                &paths.exit,
                json!({"kind":"exited","status":0,"end_timestamp":ended}).to_string(),
            )
            .unwrap();
        }
        paths.handle
    }

    fn follow(&self, handle: &str, output: &Path) -> Child {
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(["follow", handle, "--consumer", "quiet-fixture", "--json"])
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

/// Bytes the process has read and CPU ticks it has spent.
fn cost(pid: u32) -> (u64, u64) {
    let io = fs::read_to_string(format!("/proc/{pid}/io")).unwrap();
    let rchar = io
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap();
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat[stat.rfind(')').unwrap() + 2..].split(' ').collect();
    let ticks = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    (rchar, ticks)
}

fn wait_for(output: &Path, needle: &str, child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(60);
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

#[test]
fn follow_of_a_working_run_with_a_quiet_transcript_reads_only_what_changed() {
    let fixture = Fixture::new();
    let started = Utc::now() - Span::minutes(30);
    let recording = fixture.recording(SESSION);
    write_recording(&recording, SESSION, RECORDING_BYTES, started);
    for index in 0..PEERS {
        let session = peer_session(index);
        write_recording(
            &fixture.recording(&session),
            &session,
            PEER_BYTES,
            started - Span::days(1),
        );
        fixture.add_run(Run {
            backend: "claude",
            label: &format!("peer-{index}"),
            mode: "run",
            session: &session,
            offset: 0,
            started: started - Span::days(1),
            ended: Some(started - Span::days(1) + Span::minutes(5)),
        });
    }
    for index in 0..LOST {
        fixture.add_run(Run {
            backend: "claude",
            label: &format!("lost-{index}"),
            mode: "run",
            session: &lost_session(index),
            offset: 0,
            started: started - Span::days(2),
            ended: Some(started - Span::days(2) + Span::minutes(5)),
        });
    }
    for index in 0..BYSTANDERS {
        fixture.add_run(Run {
            backend: "codex",
            label: &format!("bystander-{index}"),
            mode: "run",
            session: &bystander_session(index),
            offset: 0,
            started: started - Span::days(2),
            ended: Some(started - Span::days(2) + Span::minutes(5)),
        });
    }
    // The resumed session's earlier run ends where the followed run begins.
    let length = fs::metadata(&recording).unwrap().len();
    let offset = length - 64 * 1024;
    fixture.add_run(Run {
        backend: "claude",
        label: "parent",
        mode: "run",
        session: SESSION,
        offset: 0,
        started: started - Span::hours(1),
        ended: Some(started - Span::minutes(1)),
    });
    let handle = fixture.add_run(Run {
        backend: "claude",
        label: "quiet",
        mode: "resume",
        session: SESSION,
        offset,
        started,
        ended: None,
    });

    let output = fixture.root.join("follow.jsonl");
    let mut child = fixture.follow(&handle, &output);
    let pid = child.id();
    wait_for(&output, "\"kind\":\"message\"", &mut child);
    // The first read resolves every peer once; the window measures what
    // later wakes cost while nothing in the recording changes.
    thread::sleep(Duration::from_secs(2));
    let (read_before, ticks_before) = cost(pid);
    thread::sleep(WINDOW);
    let (read_after, ticks_after) = cost(pid);
    let quiet_read = read_after - read_before;
    let quiet_ticks = ticks_after - ticks_before;

    OpenOptions::new()
        .append(true)
        .open(&recording)
        .unwrap()
        .write_all(
            record(
                SESSION,
                "assistant",
                "appended",
                Utc::now(),
                "appended while following",
            )
            .as_bytes(),
        )
        .unwrap();
    wait_for(&output, "appended while following", &mut child);
    let (read_appended, _) = cost(pid);
    let append_read = read_appended - read_after;

    let _ = child.kill();
    let _ = child.wait();
    eprintln!(
        "quiet window: {quiet_read} bytes, {quiet_ticks} ticks; append wake: {append_read} bytes"
    );
    let rows = fs::read_to_string(&output).unwrap();
    assert!(!rows.contains("exchange-unavailable"), "{rows}");
    assert!(
        quiet_read < QUIET_READ_BOUND,
        "a quiet follower read {quiet_read} bytes in {WINDOW:?}; the recording is {length} bytes"
    );
    assert!(
        quiet_ticks < QUIET_TICK_BOUND,
        "a quiet follower spent {quiet_ticks} CPU ticks in {WINDOW:?}"
    );
    assert!(
        append_read < APPEND_READ_BOUND,
        "the wake after an append read {append_read} bytes; the recording is {length} bytes"
    );
}
