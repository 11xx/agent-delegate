//! Appending a run event costs the same at any log length, and the snapshot
//! is repaired from the log exactly as a whole-log fold would repair it.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::events::{self, RunEvent, RunState, EVENT_SCHEMA};
use agent_delegate::{RunPaths, RunStore};
use chrono::Utc;
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The private fold checkpoint a writer may resume from.
const CHECKPOINT: &str = ".events-fold.json";

struct Sandbox {
    root: PathBuf,
    paths: RunPaths,
}

impl Sandbox {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/event-append-cost-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let paths = RunStore::new(&root)
            .create_run(Some("cost"), "codex")
            .unwrap();
        fs::write(&paths.events, "").unwrap();
        events::append(&paths, "dispatched", json!({})).unwrap();
        events::append(&paths, "started", started()).unwrap();
        Self { root, paths }
    }

    fn activity(&self, index: usize) -> RunEvent {
        events::append(&self.paths, "activity", activity_data(index))
            .unwrap()
            .unwrap()
    }

    fn activities(&self, count: usize) {
        for index in 0..count {
            self.activity(index);
        }
    }

    /// Run the next writer and require that it appends the event `seq` or,
    /// when its request is already recorded, nothing; then require the
    /// snapshot a whole-log fold produces.
    fn write(&self, next: NextWrite, seq: u64) {
        let written = match next {
            NextWrite::Appends => {
                events::append(&self.paths, "activity", activity_data(seq as usize))
            }
            NextWrite::Repeats => events::append(&self.paths, "started", started()),
        }
        .unwrap();
        assert_eq!(
            written.map(|event| event.seq),
            matches!(next, NextWrite::Appends).then_some(seq),
            "{next:?}"
        );
        self.assert_snapshot_folds_the_log();
    }

    fn checkpoint(&self) -> PathBuf {
        self.paths.dir.join(CHECKPOINT)
    }

    /// Complete event lines as an independent whole-log reader parses them.
    fn logged(&self) -> Vec<RunEvent> {
        let bytes = fs::read(&self.paths.events).unwrap();
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        bytes[..complete]
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect()
    }

    fn snapshot(&self) -> RunState {
        serde_json::from_slice(&fs::read(&self.paths.state).unwrap()).unwrap()
    }

    /// The snapshot a whole-log fold of the current log produces.
    fn assert_snapshot_folds_the_log(&self) {
        let logged = self.logged();
        assert!(logged
            .iter()
            .enumerate()
            .all(|(index, event)| event.seq == index as u64 + 1));
        assert_eq!(
            self.snapshot(),
            RunState::fold(&self.paths.handle, &logged).unwrap()
        );
    }

    /// Append `kind` the way a binary without a fold checkpoint does: one
    /// complete line, then a snapshot of the whole log when `snapshot` is set.
    fn append_as_older_binary(&self, kind: &str, data: Value, snapshot: bool) {
        let mut logged = self.logged();
        let seq = logged.len() as u64 + 1;
        let event = RunEvent {
            schema: EVENT_SCHEMA.into(),
            handle: self.paths.handle.clone(),
            seq,
            id: format!("{}#{seq}", self.paths.handle),
            ts: Utc::now(),
            attempt: 1,
            kind: kind.into(),
            caller: None,
            data,
            synthesized: false,
        };
        let mut line = serde_json::to_vec(&event).unwrap();
        line.push(b'\n');
        fs::OpenOptions::new()
            .append(true)
            .open(&self.paths.events)
            .unwrap()
            .write_all(&line)
            .unwrap();
        logged.push(event);
        if snapshot {
            let state = RunState::fold(&self.paths.handle, &logged).unwrap();
            fs::write(&self.paths.state, serde_json::to_vec(&state).unwrap()).unwrap();
        }
    }
}

/// The next writer either appends an event or finds its request already
/// recorded and appends nothing. Each repair must hold for both: only the
/// second leaves the snapshot to the repair alone.
#[derive(Clone, Copy, Debug)]
enum NextWrite {
    Appends,
    Repeats,
}

const NEXT_WRITES: [NextWrite; 2] = [NextWrite::Appends, NextWrite::Repeats];

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn activity_data(index: usize) -> Value {
    json!({
        "type": "tool-call",
        "tool": "shell",
        "summary": format!("bounded fixture command {index:05} {}", "x".repeat(96)),
    })
}

fn started() -> Value {
    json!({"child_pid": 4242, "process_group": 4242})
}

fn stalled(since: &str) -> Value {
    json!({"signal": "unanswered-tool-call", "tool": "shell", "since": since})
}

/// Bytes this thread has read through read-family system calls.
fn bytes_read() -> u64 {
    fs::read_to_string("/proc/thread-self/io")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap()
}

/// An activity drain must not re-read the log it appends to: a writer that
/// folds the whole log before each append reads bytes in proportion to the
/// log's length, so late appends in a long drain read many times what early
/// ones did.
#[test]
fn activity_drain_reads_the_same_bytes_per_append_across_the_log() {
    const DRAIN: usize = 2400;
    const WINDOW: usize = 200;
    let sandbox = Sandbox::new();
    let mut costs = Vec::with_capacity(DRAIN);
    for index in 0..DRAIN {
        let before = bytes_read();
        events::emit_best_effort(&sandbox.paths, "activity", activity_data(index));
        costs.push(bytes_read() - before);
    }
    let mean = |window: &[u64]| window.iter().sum::<u64>() / window.len() as u64;
    let early = mean(&costs[WINDOW..2 * WINDOW]);
    let late = mean(&costs[DRAIN - WINDOW..]);
    let log_bytes = fs::metadata(&sandbox.paths.events).unwrap().len();
    assert!(
        late <= early + early / 4,
        "bytes read per append grew with the log: {early} early, {late} late, \
         log {log_bytes} bytes"
    );
    assert_eq!(sandbox.logged().len(), DRAIN + 2);
    sandbox.assert_snapshot_folds_the_log();
}

#[test]
fn missing_snapshot_is_rebuilt_by_the_next_writer() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        sandbox.activities(8);
        fs::remove_file(&sandbox.paths.state).unwrap();
        sandbox.write(next, 11);
    }
}

#[test]
fn torn_snapshot_is_rebuilt_by_the_next_writer() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        sandbox.activities(8);
        let bytes = fs::read(&sandbox.paths.state).unwrap();
        fs::write(&sandbox.paths.state, &bytes[..bytes.len() / 2]).unwrap();
        sandbox.write(next, 11);
    }
}

#[test]
fn snapshot_behind_the_log_is_caught_up_by_the_next_writer() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        events::append(&sandbox.paths, "stalled", stalled("2026-01-01T00:00:00Z")).unwrap();
        let behind = fs::read(&sandbox.paths.state).unwrap();
        events::append(
            &sandbox.paths,
            "stall-cleared",
            json!({"signal": "unanswered-tool-call"}),
        )
        .unwrap();
        sandbox.activities(4);
        fs::write(&sandbox.paths.state, behind).unwrap();
        assert!(sandbox.snapshot().stall.is_some());
        sandbox.write(next, 9);
        assert_eq!(sandbox.snapshot().stall, None, "{next:?}");
    }
}

#[test]
fn snapshot_ahead_of_the_log_is_folded_back_by_the_next_writer() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        sandbox.activities(8);
        let mut ahead = sandbox.snapshot();
        ahead.last_seq += 5;
        ahead.stall = Some(stalled("2026-01-01T00:00:00Z"));
        fs::write(&sandbox.paths.state, serde_json::to_vec(&ahead).unwrap()).unwrap();
        sandbox.write(next, 11);
        assert_eq!(sandbox.snapshot().stall, None, "{next:?}");
    }
}

#[test]
fn log_cut_back_behind_its_snapshot_is_refolded_by_the_next_writer() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        events::append(&sandbox.paths, "stalled", stalled("2026-01-01T00:00:00Z")).unwrap();
        let kept = fs::read(&sandbox.paths.events).unwrap();
        events::append(
            &sandbox.paths,
            "stall-cleared",
            json!({"signal": "unanswered-tool-call"}),
        )
        .unwrap();
        sandbox.activities(6);
        fs::write(&sandbox.paths.events, kept).unwrap();
        sandbox.write(next, 4);
        assert!(sandbox.snapshot().stall.is_some(), "{next:?}");
    }
}

#[test]
fn lines_an_older_binary_appended_are_folded_by_the_next_writer() {
    for snapshot in [true, false] {
        for next in NEXT_WRITES {
            let sandbox = Sandbox::new();
            sandbox.activities(4);
            sandbox.append_as_older_binary("activity", activity_data(4), snapshot);
            sandbox.append_as_older_binary("stalled", stalled("2026-01-01T00:00:00Z"), snapshot);
            sandbox.append_as_older_binary("activity", activity_data(5), snapshot);
            sandbox.write(next, 10);
            assert!(sandbox.snapshot().stall.is_some(), "{next:?}");
            events::append(
                &sandbox.paths,
                "stall-cleared",
                json!({"signal": "unanswered-tool-call"}),
            )
            .unwrap();
            assert_eq!(sandbox.snapshot().stall, None, "{next:?}");
            sandbox.assert_snapshot_folds_the_log();
        }
    }
}

#[test]
fn torn_final_log_line_is_truncated_before_the_next_append() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        sandbox.activities(4);
        fs::OpenOptions::new()
            .append(true)
            .open(&sandbox.paths.events)
            .unwrap()
            .write_all(b"{\"partial\":")
            .unwrap();
        sandbox.write(next, 7);
        if matches!(next, NextWrite::Appends) {
            assert!(!fs::read_to_string(&sandbox.paths.events)
                .unwrap()
                .contains("partial"));
        }
    }
}

#[test]
fn missing_torn_or_foreign_fold_checkpoint_falls_back_to_the_whole_log() {
    for tamper in ["missing", "torn", "foreign"] {
        for next in NEXT_WRITES {
            let sandbox = Sandbox::new();
            events::append(&sandbox.paths, "stalled", stalled("2026-01-01T00:00:00Z")).unwrap();
            sandbox.activities(4);
            match tamper {
                "missing" => {
                    let _ = fs::remove_file(sandbox.checkpoint());
                }
                "torn" => fs::write(sandbox.checkpoint(), b"{\"schema\":").unwrap(),
                _ => fs::write(sandbox.checkpoint(), b"{\"schema\":\"other\"}\n").unwrap(),
            }
            sandbox.write(next, 8);
            assert!(sandbox.snapshot().stall.is_some(), "{tamper} {next:?}");
        }
    }
}

/// A log whose final line was rewritten in place, at the same length, must not
/// be folded from a checkpoint taken before the rewrite.
#[test]
fn checkpoint_of_a_rewritten_final_line_falls_back_to_the_whole_log() {
    for next in NEXT_WRITES {
        let sandbox = Sandbox::new();
        sandbox.activities(3);
        events::append(&sandbox.paths, "stalled", stalled("2026-01-01T00:00:00Z")).unwrap();
        let original = fs::read_to_string(&sandbox.paths.events).unwrap();
        let rewritten = original.replace("2026-01-01T00:00:00Z", "2026-02-02T00:00:00Z");
        assert_eq!(rewritten.len(), original.len());
        fs::write(&sandbox.paths.events, rewritten).unwrap();
        sandbox.write(next, 7);
        assert_eq!(
            sandbox.snapshot().stall.unwrap()["since"],
            "2026-02-02T00:00:00Z",
            "{next:?}"
        );
    }
}

/// After a terminal event the snapshot fills missing facts from the current
/// meta on every write, so a fact meta gains later replaces the earlier one.
#[test]
fn terminal_snapshot_reflects_the_current_meta_on_each_append() {
    let sandbox = Sandbox::new();
    let paths = &sandbox.paths;
    fs::write(
        &paths.meta,
        json!({
            "route": {"backend": "codex", "provider": "fixture", "model": "fixture-model",
                "effort": "low", "profile": "implement", "route_version": "fixture",
                "stability": "stable"},
            "backend": "codex", "mode": "run", "program": "codex", "argv": [],
            "cwd": "/fixtures/project", "brief_path": paths.brief, "brief_source": "fixture",
            "label": "fixture", "start_timestamp": Utc::now(),
            "first_output_deadline": Utc::now()
        })
        .to_string(),
    )
    .unwrap();
    events::append(
        paths,
        "exited",
        json!({"status": 0, "signal": null, "reason": null, "end_timestamp": Utc::now()}),
    )
    .unwrap();
    for session in ["late-session-a", "late-session-b"] {
        paths
            .modify_meta(|meta| meta.session_id = Some(session.into()))
            .unwrap();
        sandbox.activity(0);
        assert_eq!(sandbox.snapshot().executor_id.as_deref(), Some(session));
    }
    assert!(!sandbox
        .logged()
        .iter()
        .any(|event| event.kind == "executor-identified"));
}
