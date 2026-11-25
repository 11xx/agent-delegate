//! What a live run's activity tailer reads on each pass as the run store grows.
//!
//! - Once every run's keys are current, a tail pass reads none of the files of
//!   runs that cannot have started in its recording, same-backend runs
//!   included, so its reads do not grow with the store.
//! - A later run that started in the recording still bounds the tailed span
//!   when its session or boundary key is missing or names an older version of
//!   the file it was taken from.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::activity::Tailer;
use agent_delegate::{events, RunPaths, RunStore};
use chrono::{Duration as Span, Utc};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIME: &str = "2026-01-01T10:00:00.000Z";

/// The native stores every test in this file reads, shared because the
/// tailer locates recordings through the process environment.
fn stores() -> &'static Path {
    static STORES: OnceLock<PathBuf> = OnceLock::new();
    STORES.get_or_init(|| {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/activity-tail-reads-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("home")).unwrap();
        std::env::set_var("HOME", root.join("home"));
        std::env::set_var("CLAUDE_CONFIG_DIR", root.join("claude"));
        std::env::set_var("CODEX_HOME", root.join("codex"));
        std::env::set_var("PI_CODING_AGENT_DIR", root.join("pi"));
        std::env::set_var("PI_CODING_AGENT_SESSION_DIR", root.join("pi/sessions"));
        for name in [
            "PI_SESSION_ID",
            "PI_SESSION_FILE",
            "CODEX_THREAD_ID",
            "ANTIGRAVITY_CONVERSATION_ID",
        ] {
            std::env::remove_var(name);
        }
        root
    })
}

fn line(value: Value) -> String {
    format!("{value}\n")
}

/// A Pi recording of `session`, named the way Pi names one:
/// `<sessions>/--<encoded cwd>--/<timestamp>_<uuid>.jsonl`.
fn pi_recording(session: &str) -> PathBuf {
    let path = stores()
        .join("pi/sessions/--fixtures-project--")
        .join(format!("2026-01-01T10-00-00-000Z_{session}.jsonl"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        &path,
        line(
            json!({"type":"session","version":3,"id":session,"timestamp":TIME,
            "cwd":"/fixtures/project"}),
        ),
    )
    .unwrap();
    path
}

/// Append a Pi assistant message that calls `tool`, and its result.
fn append_tool_call(path: &Path, tool: &str, call: &str) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(
        line(
            json!({"type":"message","timestamp":TIME,"message":{"role":"assistant",
            "content":[{"type":"toolCall","id":call,"name":tool,"arguments":{}}],
            "stopReason":"toolUse"}}),
        )
        .as_bytes(),
    )
    .unwrap();
    file.write_all(
        line(
            json!({"type":"message","timestamp":TIME,"message":{"role":"toolResult",
            "toolCallId":call,"toolName":tool,"content":[{"type":"text","text":"ok"}]}}),
        )
        .as_bytes(),
    )
    .unwrap();
}

/// How a run's files came to be written.
#[derive(Clone, Copy, PartialEq)]
enum Written {
    /// By the run store, which keeps the run's session key with its metadata.
    Store,
    /// Whole, by a writer that keeps no key.
    Raw,
}

#[derive(Clone)]
struct Run<'a> {
    backend: &'a str,
    label: &'a str,
    session: &'a str,
    /// The recording and offset the run's captured boundary names.
    boundary: Option<(&'a Path, u64)>,
    started: chrono::DateTime<Utc>,
    /// Bytes of argv padding, so a metadata read has a measurable size.
    padding: usize,
    written: Written,
}

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = stores().join(format!(
            "runs-{name}-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.root.join("agent-delegate"))
    }

    fn write_meta(&self, paths: &RunPaths, run: &Run<'_>) {
        let meta = json!({
            "route":{"backend":run.backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":run.backend,"mode":"resume","program":run.backend,
            "argv":["x".repeat(run.padding)],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":paths.brief,
            "brief_source":"fixture","label":run.label,"session_id":run.session,
            "start_timestamp":run.started,"first_output_deadline":run.started + Span::minutes(1),
            "child_pid":null
        });
        fs::write(&paths.meta, meta.to_string()).unwrap();
        if run.written == Written::Store {
            paths.modify_meta(|_| {}).unwrap();
        }
    }

    fn write_boundary(&self, paths: &RunPaths, run: &Run<'_>) {
        let Some((recording, offset)) = run.boundary else {
            return;
        };
        fs::write(
            paths.dir.join("exchange-boundary.json"),
            json!({
                "schema":"agent-delegate-exchange-boundary/1","backend":run.backend,
                "session_id":run.session,"path":recording,"offset":offset,
                "after_record":null,"record_mode":false,"end_record":null,
                "started_at":run.started,"unavailable":null,"turn_id":null,
                "end":null,"end_path":null,"ended_at":null
            })
            .to_string(),
        )
        .unwrap();
    }

    fn add_run(&self, run: Run<'_>) -> RunPaths {
        let paths = self
            .store()
            .create_run(Some(run.label), run.backend)
            .unwrap();
        self.write_meta(&paths, &run);
        self.write_boundary(&paths, &run);
        paths
    }

    /// Add the run whose activity is tailed, with the event log its activity
    /// is recorded in.
    fn add_tailed(&self, run: Run<'_>) -> RunPaths {
        let paths = self.add_run(run);
        events::dispatch(&paths, &paths.read_meta().unwrap()).unwrap();
        paths
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Bytes the calling thread has read through read-family system calls.
fn thread_read_bytes() -> u64 {
    fs::read_to_string("/proc/thread-self/io")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap()
}

/// The tools of the activity the tailer recorded for `paths`.
fn recorded_tools(paths: &RunPaths) -> Vec<String> {
    events::read(paths)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "activity" && event.data["type"] == "tool-call")
        .filter_map(|event| event.data["tool"].as_str().map(str::to_owned))
        .collect()
}

/// Poll until the tailer has recorded a call of `tool`.
fn poll_until_recorded(tailer: &mut Tailer, paths: &RunPaths, tool: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !recorded_tools(paths)
        .iter()
        .any(|recorded| recorded == tool)
    {
        assert!(
            Instant::now() < deadline,
            "the tailer never recorded `{tool}`"
        );
        tailer.poll(paths);
        thread::sleep(Duration::from_millis(20));
    }
}

/// Bytes one tail pass reads.
fn tail_pass(tailer: &mut Tailer, paths: &RunPaths) -> u64 {
    let before = thread_read_bytes();
    tailer.poll(paths);
    thread_read_bytes() - before
}

const TAILED_SESSION: &str = "019a0000-0000-7000-8000-00000000d600";
/// Metadata size of each other run, near the largest the real stores hold.
const META_PADDING: usize = 4 * 1024;
const SMALL_STORE: usize = 200;
const LARGE_STORE: usize = 1200;
/// One in this many other runs is written by a writer that keeps no key.
const RAW_SHARE: usize = 8;
/// Bytes a larger store may add to a tail pass once every run's keys are
/// current: none of the added runs' files.
const PASS_GROWTH_BOUND: u64 = 16 * 1024;

/// Add other runs until the store holds `total` of them: Pi runs that
/// started in their own recordings, Pi runs that captured no start, and
/// Claude and Codex runs.
fn grow(fixture: &Fixture, others: &mut usize, total: usize, started: chrono::DateTime<Utc>) {
    while *others < total {
        let index = *others;
        let session = format!("019a0000-0000-7000-8000-0000{index:08x}");
        let recording = stores()
            .join("pi/sessions/--fixtures-project--")
            .join(format!("2026-01-01T10-00-00-000Z_{session}.jsonl"));
        let (backend, boundary) = match index % 4 {
            0 | 1 => ("pi", Some((recording.as_path(), 512))),
            2 => ("pi", None),
            _ if index % 8 == 3 => ("claude", None),
            _ => ("codex", None),
        };
        fixture.add_run(Run {
            backend,
            label: &format!("other-{index}"),
            session: &session,
            boundary,
            started,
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

/// A tail pass must not read the files of runs that cannot have started in
/// its recording. Reading every other run's metadata, and every same-backend
/// run's boundary, makes each pass of each live Codex, Pi or OpenCode run cost
/// the whole store's metadata: megabytes on a store of a few thousand runs.
#[test]
fn a_tail_pass_reads_no_files_of_runs_that_started_elsewhere() {
    let fixture = Fixture::new("bound");
    let started = Utc::now() - Span::minutes(30);
    let recording = pi_recording(TAILED_SESSION);
    let start = fs::metadata(&recording).unwrap().len();
    append_tool_call(&recording, "read", "call-1");
    let tailed = fixture.add_tailed(Run {
        backend: "pi",
        label: "tailed",
        session: TAILED_SESSION,
        boundary: Some((&recording, start)),
        started,
        padding: 0,
        written: Written::Store,
    });
    let mut others = 0;
    let earlier = started - Span::days(1);
    grow(&fixture, &mut others, SMALL_STORE, earlier);
    let mut tailer = Tailer::new("pi", 600);
    poll_until_recorded(&mut tailer, &tailed, "read");
    // The first pass over a store learns the keys its writers left out.
    let small_repair = tail_pass(&mut tailer, &tailed);
    let small = tail_pass(&mut tailer, &tailed);
    grow(&fixture, &mut others, LARGE_STORE, earlier);
    let large_repair = tail_pass(&mut tailer, &tailed);
    let large = tail_pass(&mut tailer, &tailed);
    eprintln!(
        "{SMALL_STORE} runs: tail pass {small_repair} then {small} bytes; \
         {LARGE_STORE} runs: tail pass {large_repair} then {large} bytes"
    );
    let added = (LARGE_STORE - SMALL_STORE) as u64;
    let growth = large.saturating_sub(small);
    assert!(
        growth < PASS_GROWTH_BOUND,
        "{added} more runs that started elsewhere added {growth} bytes to a tail pass"
    );
    let repaired = added / 2 + added / RAW_SHARE as u64;
    let growth = large_repair.saturating_sub(small_repair);
    assert!(
        growth < repaired * (META_PADDING as u64 + 1024) + PASS_GROWTH_BOUND,
        "{added} more runs, about {repaired} of them without a current key, added {growth} \
         bytes to the pass that records their keys"
    );
}

/// What the later run's keys say once it has started in the tailed recording.
#[derive(Clone, Copy, Debug)]
enum LaterKeys {
    /// It has none: its writers kept no key and no pass has seen it.
    Missing,
    /// Its boundary key was taken while its boundary named another recording.
    BoundaryOutOfDate,
    /// Its session key was taken while its metadata named another backend.
    SessionOutOfDate,
}

/// A later run that started in the tailed recording bounds the tailed span
/// whatever state its keys are in. Trusting a missing key, or one that names
/// an older version of the file it was taken from, lets the tailer record the
/// later run's activity as its own.
#[test]
fn a_later_run_bounds_the_tailed_span_whatever_its_keys_say() {
    for (index, keys) in [
        LaterKeys::Missing,
        LaterKeys::BoundaryOutOfDate,
        LaterKeys::SessionOutOfDate,
    ]
    .into_iter()
    .enumerate()
    {
        let fixture = Fixture::new("later");
        let session = format!("019a0000-0000-7000-8000-00000000d7{index:02x}");
        let started = Utc::now() - Span::minutes(30);
        let recording = pi_recording(&session);
        let elsewhere = pi_recording(&format!("019a0000-0000-7000-8000-00000000d8{index:02x}"));
        let start = fs::metadata(&recording).unwrap().len();
        append_tool_call(&recording, "read", "call-1");
        let joined = fs::metadata(&recording).unwrap().len();
        let tailed = fixture.add_tailed(Run {
            backend: "pi",
            label: "tailed",
            session: &session,
            boundary: Some((&recording, start)),
            started,
            padding: 0,
            written: Written::Store,
        });
        let later = Run {
            backend: "pi",
            label: "later",
            session: &session,
            boundary: Some((&recording, joined)),
            started: started + Span::minutes(5),
            padding: 0,
            written: Written::Raw,
        };
        let seen = match keys {
            LaterKeys::Missing => None,
            LaterKeys::BoundaryOutOfDate => Some(fixture.add_run(Run {
                boundary: Some((&elsewhere, start)),
                written: Written::Store,
                ..later.clone()
            })),
            LaterKeys::SessionOutOfDate => Some(fixture.add_run(Run {
                backend: "codex",
                written: Written::Store,
                ..later.clone()
            })),
        };
        let mut tailer = Tailer::new("pi", 600);
        poll_until_recorded(&mut tailer, &tailed, "read");
        tailer.poll(&tailed);
        match (keys, seen) {
            (LaterKeys::Missing, _) => {
                fixture.add_run(later);
            }
            (LaterKeys::BoundaryOutOfDate, Some(paths)) => fixture.write_boundary(&paths, &later),
            (LaterKeys::SessionOutOfDate, Some(paths)) => fixture.write_meta(&paths, &later),
            _ => unreachable!(),
        }
        append_tool_call(&recording, "grep", "call-2");
        for _ in 0..5 {
            tailer.poll(&tailed);
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            recorded_tools(&tailed),
            ["read"],
            "{keys:?}: the tailed run recorded the later run's activity"
        );
    }
}
