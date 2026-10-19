//! Readers of a run's exchange and writers of its event log agree with a
//! whole read of the same files.
//!
//! - An event writer resumes its fold only from a log that is byte for byte
//!   the one its checkpoint was taken from.
use agent_delegate::events::{self, RunEvent, RunState};
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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
