//! Syntactic validation of `pickup-fact/1` lines and the `pickup-coverage/1`
//! record that ends every lane output.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::pickup_facts::{
    validate_lane_output, CountMismatch, FactKind, LaneOutcome, LaneSpec, RefRange,
};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn lane() -> LaneSpec {
    LaneSpec {
        id: "s0-1".into(),
        source: "s0".into(),
        assigned: RefRange {
            first: "s0#10".into(),
            last: "s0#19".into(),
        },
    }
}

fn fact(kind: &str, reference: &str, text: &str) -> serde_json::Value {
    json!({
        "schema": "pickup-fact/1",
        "lane": "s0-1",
        "kind": kind,
        "ref": reference,
        "text": text,
        "status": "claimed",
    })
}

fn coverage(facts: usize) -> serde_json::Value {
    json!({
        "schema": "pickup-coverage/1",
        "lane": "s0-1",
        "assigned": {"first": "s0#10", "last": "s0#19"},
        "read": {"first": "s0#10", "last": "s0#19"},
        "omissions": [],
        "failures": [],
        "truncated": false,
        "unresolved": [],
        "facts": facts,
    })
}

fn output(lines: &[serde_json::Value]) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("pickup-facts-fixtures");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!(
        "{}-{}.jsonl",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
    fs::write(&path, body).unwrap();
    path
}

fn covered(path: &Path) -> (usize, Vec<(usize, String)>) {
    match validate_lane_output(path, &lane()) {
        LaneOutcome::Covered { facts, invalid, .. } => (
            facts.len(),
            invalid.into_iter().map(|i| (i.line, i.reason)).collect(),
        ),
        other => panic!("expected a covered lane, got {other:?}"),
    }
}

fn failed(path: &Path) -> String {
    match validate_lane_output(path, &lane()) {
        LaneOutcome::Failed { reason, .. } => reason,
        other => panic!("expected a failed lane, got {other:?}"),
    }
}

#[test]
fn every_kind_with_optional_fields_validates() {
    let mut lines: Vec<_> = FactKind::ALL
        .iter()
        .map(|kind| fact(kind.name(), "s0#12", "the operator asked for a dry run"))
        .collect();
    let mut full = fact("correction", "s0#15", "the earlier count was wrong");
    full["status"] = json!("observed");
    full["subject"] = json!("lane count");
    full["supersedes"] = json!(["s0#12"]);
    full["native_id"] = json!("call-1");
    full["ts"] = json!("2026-01-01T00:00:00Z");
    lines.push(full);
    lines.push(coverage(11));
    let path = output(&lines);
    assert_eq!(covered(&path), (11, vec![]));
}

#[test]
fn empty_facts_with_coverage_is_full_coverage() {
    let path = output(&[coverage(0)]);
    assert_eq!(covered(&path), (0, vec![]));
}

#[test]
fn an_unknown_kind_is_an_invalid_line() {
    let path = output(&[
        fact("decision", "s0#11", "use a stub"),
        fact("rumour", "s0#12", "not a kind"),
        coverage(1),
    ]);
    let (count, invalid) = covered(&path);
    assert_eq!(count, 1);
    assert_eq!(invalid.len(), 1);
    assert_eq!(invalid[0].0, 2);
    assert!(invalid[0].1.contains("rumour"), "{invalid:?}");
}

#[test]
fn text_over_400_characters_is_an_invalid_line() {
    let at_limit = "é".repeat(400);
    let over = "x".repeat(401);
    let path = output(&[
        fact("claim", "s0#11", &at_limit),
        fact("claim", "s0#12", &over),
        coverage(1),
    ]);
    let (count, invalid) = covered(&path);
    assert_eq!(count, 1);
    assert_eq!(invalid[0].0, 2);
    assert!(invalid[0].1.contains("401 characters"), "{invalid:?}");
}

#[test]
fn a_bad_ref_shape_is_an_invalid_line() {
    for bad in ["s0", "s0#", "#4", "s0#x", "s0 #4", "s0#4#5"] {
        let path = output(&[fact("claim", bad, "shape"), coverage(0)]);
        let (count, invalid) = covered(&path);
        assert_eq!(count, 0, "{bad}");
        assert!(
            invalid[0].1.contains("<key>#<ordinal>"),
            "{bad}: {invalid:?}"
        );
    }
}

#[test]
fn a_ref_from_another_source_is_an_invalid_line() {
    let path = output(&[fact("claim", "s1#12", "from a child"), coverage(0)]);
    let (count, invalid) = covered(&path);
    assert_eq!(count, 0);
    assert!(
        invalid[0]
            .1
            .contains("cites source s1, not this lane's source s0"),
        "{invalid:?}"
    );
}

#[test]
fn a_missing_coverage_record_fails_the_lane() {
    let path = output(&[fact("claim", "s0#12", "no coverage follows")]);
    assert!(failed(&path).contains("not a pickup-coverage/1 record"));
    let empty = output(&[]);
    assert!(failed(&empty).contains("not a pickup-coverage/1 record"));
}

#[test]
fn a_coverage_record_before_the_last_line_fails_the_lane() {
    let path = output(&[coverage(0), fact("claim", "s0#12", "after coverage")]);
    assert!(failed(&path).contains("not a pickup-coverage/1 record"));
}

#[test]
fn a_missing_output_file_fails_the_lane() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/no-such-lane.jsonl");
    assert!(failed(&path).contains("is missing"));
}

#[test]
fn a_facts_count_mismatch_still_covers_the_lane_with_the_counted_lines() {
    let path = output(&[
        fact("claim", "s0#12", "valid"),
        fact("rumour", "s0#13", "invalid, not counted"),
        coverage(2),
    ]);
    let (count, invalid) = covered(&path);
    assert_eq!(count, 1);
    assert_eq!(invalid.len(), 1);
    let LaneOutcome::Covered { count_mismatch, .. } = validate_lane_output(&path, &lane()) else {
        unreachable!("covered above");
    };
    assert_eq!(
        count_mismatch,
        Some(CountMismatch {
            claimed: 2,
            counted: 1
        })
    );
}

#[test]
fn a_coverage_record_for_another_lane_or_range_fails_the_lane() {
    let mut other_lane = coverage(0);
    other_lane["lane"] = json!("s0-2");
    assert!(failed(&output(&[other_lane])).contains("coverage lane \"s0-2\""));
    let mut other_range = coverage(0);
    other_range["assigned"]["last"] = json!("s0#25");
    assert!(failed(&output(&[other_range])).contains("assigned s0#10..s0#25"));
}

#[test]
fn a_fact_for_another_lane_is_an_invalid_line() {
    let mut stray = fact("claim", "s0#12", "wrong lane");
    stray["lane"] = json!("s0-0");
    let (count, invalid) = covered(&output(&[stray, coverage(0)]));
    assert_eq!(count, 0);
    assert!(invalid[0].1.contains("lane \"s0-0\""), "{invalid:?}");
}

/// Validate `path` on a thread that must finish within five seconds.
fn validate_bounded(path: PathBuf) -> LaneOutcome {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(validate_lane_output(&path, &lane()));
    });
    receiver
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("validation finished within five seconds")
}

#[test]
fn a_fifo_lane_output_fails_without_blocking() {
    let path = output(&[]);
    fs::remove_file(&path).unwrap();
    assert!(std::process::Command::new("mkfifo")
        .arg(&path)
        .status()
        .unwrap()
        .success());
    match validate_bounded(path.clone()) {
        LaneOutcome::Failed { reason, .. } => {
            assert!(reason.contains("not a regular file"), "{reason}")
        }
        other => panic!("expected a failed lane, got {other:?}"),
    }
    let _ = fs::remove_file(path);
}

#[test]
fn an_oversized_lane_output_fails() {
    let line = format!("{}\n", fact("claim", "s0#12", &"x".repeat(400)));
    let count = 17 * 1024 * 1024 / line.len() + 1;
    let mut body = line.repeat(count);
    body.push_str(&format!("{}\n", coverage(count)));
    let path = output(&[]);
    fs::write(&path, body).unwrap();
    match validate_bounded(path.clone()) {
        LaneOutcome::Failed { reason, .. } => assert!(reason.contains("exceeds"), "{reason}"),
        other => panic!(
            "expected a failed lane, got {}",
            match other {
                LaneOutcome::Covered { facts, .. } => format!("covered with {} facts", facts.len()),
                failed => format!("{failed:?}"),
            }
        ),
    }
    let _ = fs::remove_file(path);
}

#[test]
fn a_read_range_outside_the_assigned_range_fails_the_lane() {
    for (first, last) in [("s0#9", "s0#19"), ("s0#10", "s0#20"), ("s0#15", "s0#12")] {
        let mut record = coverage(0);
        record["read"] = json!({"first": first, "last": last});
        let reason = failed(&output(&[record]));
        assert!(reason.contains("read"), "{first}..{last}: {reason}");
    }
    let mut partial = coverage(0);
    partial["read"] = json!({"first": "s0#10", "last": "s0#14"});
    partial["truncated"] = json!(true);
    assert_eq!(covered(&output(&[partial])), (0, vec![]));
}
