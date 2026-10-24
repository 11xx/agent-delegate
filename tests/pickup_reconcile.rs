//! Mechanical validation of the reconciliation lane's `pickup-join/1` lines
//! against synthetic verified facts and machine facts.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::pickup_reconcile::{
    validate_reconcile_output, JoinTargets, ReconcileOutcome, ReconcilePaths,
};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

const COMMIT: &str = "1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d";
const TWIN_A: &str = "abcdef0123456789abcdef0123456789abcdef01";
const TWIN_B: &str = "abcdef0fedcba9876543210fedcba9876543210f";

fn machine(kind: &str, id: &str) -> Value {
    json!({"schema": "pickup-machine-fact/1", "kind": kind, "id": id, "repository": "/repo",
           "observed_by": {"command": "fixture", "schema": "fixture"}, "data": {}})
}

fn join(relation: &str, fact_ref: Option<&str>, machine_id: Option<&str>) -> Value {
    let mut value = json!({"schema": "pickup-join/1", "relation": relation, "note": "why"});
    if let Some(fact_ref) = fact_ref {
        value["fact_ref"] = fact_ref.into();
    }
    if let Some(machine_id) = machine_id {
        value["machine_id"] = machine_id.into();
    }
    value
}

fn end(joins: usize) -> Value {
    json!({"schema": "pickup-join-end/1", "joins": joins})
}

/// Write the inputs and `lines` as the lane output, then validate.
fn validate(lines: &[Value]) -> ReconcileOutcome {
    let body: String = lines.iter().map(|value| format!("{value}\n")).collect();
    validate_output(move |path| fs::write(path, body).unwrap())
}

/// Write the inputs, let `make_output` create the lane output, then validate
/// on a thread that must finish within five seconds.
fn validate_output(make_output: impl FnOnce(&Path) + Send + 'static) -> ReconcileOutcome {
    let bundle = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "pickup-reconcile-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
    let paths = ReconcilePaths::new(&bundle);
    fs::create_dir_all(paths.output.parent().unwrap()).unwrap();
    let facts = [
        json!({"schema": "pickup-fact/1", "lane": "s0-0", "kind": "decision", "ref": "s0#3", "text": "t", "status": "claimed"}),
        json!({"schema": "pickup-fact/1", "lane": "s0-0", "kind": "write", "ref": "s0#7", "text": "t", "status": "observed"}),
    ];
    let machines = [
        machine("arc-change", "demo-abc123"),
        machine("arc-debt", "01M53C629NHBXKCBZHJR4X4E8E"),
        machine("journal-artifact", "20261016T000000Z-demo-todo.md"),
        machine("git-commit", COMMIT),
        machine("git-commit", TWIN_A),
        machine("git-commit", TWIN_B),
        machine("absence", "arc-ledger:/repo"),
    ];
    let write = |path: &PathBuf, values: &[Value]| {
        let body: String = values.iter().map(|value| format!("{value}\n")).collect();
        fs::write(path, body).unwrap();
    };
    write(&paths.verified, &facts);
    write(&paths.machine, &machines);
    make_output(&paths.output);
    let (sender, receiver) = mpsc::channel();
    let output = paths.output.clone();
    thread::spawn(move || {
        let targets = JoinTargets::read(&paths).unwrap();
        let _ = sender.send(validate_reconcile_output(&output, &targets));
    });
    let outcome = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("validation finished within five seconds");
    let _ = fs::remove_dir_all(&bundle);
    outcome
}

fn mkfifo(path: &Path) {
    assert!(std::process::Command::new("mkfifo")
        .arg(path)
        .status()
        .unwrap()
        .success());
}

fn covered(lines: &[Value]) -> (Vec<Value>, Vec<Value>) {
    match validate(lines) {
        ReconcileOutcome::Covered {
            verified,
            unresolved,
            ..
        } => (verified, unresolved),
        other => panic!("expected a covered lane, got {other:?}"),
    }
}

fn rejected(line: Value) -> String {
    let (verified, unresolved) = covered(&[line, end(1)]);
    assert!(verified.is_empty(), "kept {verified:?}");
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0]["line"], 1);
    unresolved[0]["reason"].as_str().unwrap().to_owned()
}

#[test]
fn valid_joins_of_every_relation_are_kept() {
    let lines = [
        join("confirms", Some("s0#3"), Some("demo-abc123")),
        join(
            "contradicts",
            Some("s0#7"),
            Some("01M53C629NHBXKCBZHJR4X4E8E"),
        ),
        join(
            "supersedes",
            Some("s0#3"),
            Some("20261016T000000Z-demo-todo.md"),
        ),
        join("unmatched", Some("s0#7"), None),
        join("unmatched", None, Some(COMMIT)),
    ];
    let mut with_end = lines.to_vec();
    with_end.push(end(5));
    let (verified, unresolved) = covered(&with_end);
    assert!(unresolved.is_empty(), "{unresolved:?}");
    let relations: Vec<_> = verified
        .iter()
        .map(|join| join["relation"].as_str().unwrap())
        .collect();
    assert_eq!(
        relations,
        [
            "confirms",
            "contradicts",
            "supersedes",
            "unmatched",
            "unmatched"
        ]
    );
    assert_eq!(verified[0]["machine_kind"], "arc-change");
    assert_eq!(verified[3]["machine_id"], Value::Null);
    assert_eq!(verified[4]["machine_kind"], "git-commit");
}

#[test]
fn an_invented_fact_ref_is_rejected() {
    let reason = rejected(join("confirms", Some("s0#99"), Some("demo-abc123")));
    assert!(
        reason.contains("fact_ref \"s0#99\" names no verified fact"),
        "{reason}"
    );
}

#[test]
fn an_invented_machine_id_is_rejected() {
    let reason = rejected(join("confirms", Some("s0#3"), Some("demo-zzz999")));
    assert!(
        reason.contains("machine_id \"demo-zzz999\" names no machine fact"),
        "{reason}"
    );
    let reason = rejected(join("unmatched", None, Some("deadbeefdeadbeef")));
    assert!(reason.contains("names no machine fact"), "{reason}");
}

#[test]
fn a_join_to_an_absence_is_rejected() {
    let reason = rejected(join("confirms", Some("s0#3"), Some("arc-ledger:/repo")));
    assert!(reason.contains("names an absence"), "{reason}");
}

#[test]
fn a_short_sha_resolves_to_the_full_commit_id() {
    let (verified, unresolved) =
        covered(&[join("confirms", Some("s0#7"), Some(&COMMIT[..7])), end(1)]);
    assert!(unresolved.is_empty(), "{unresolved:?}");
    assert_eq!(verified[0]["machine_id"], COMMIT);
    let reason = rejected(join("confirms", Some("s0#7"), Some(&COMMIT[..6])));
    assert!(reason.contains("names no machine fact"), "{reason}");
}

#[test]
fn an_ambiguous_commit_prefix_is_rejected() {
    let reason = rejected(join("confirms", Some("s0#7"), Some(&TWIN_A[..7])));
    assert!(reason.contains("is a prefix of 2 commits"), "{reason}");
}

#[test]
fn relation_fields_must_agree() {
    assert!(rejected(join("confirms", Some("s0#3"), None)).contains("needs both"));
    assert!(rejected(join("supersedes", None, Some("demo-abc123"))).contains("needs both"));
    assert!(rejected(join("unmatched", Some("s0#3"), Some("demo-abc123"))).contains("exactly one"));
    assert!(rejected(join("unmatched", None, None)).contains("neither"));
    assert!(rejected(join("relates", Some("s0#3"), Some("demo-abc123"))).contains("not known"));
    let mut long = join("confirms", Some("s0#3"), Some("demo-abc123"));
    long["note"] = "x".repeat(301).into();
    assert!(rejected(long).contains("301 characters"));
}

#[test]
fn a_missing_or_malformed_end_record_fails_the_lane() {
    for lines in [
        vec![join("unmatched", Some("s0#3"), None)],
        vec![
            join("unmatched", Some("s0#3"), None),
            json!({"schema": "pickup-join-end/1"}),
        ],
        vec![],
    ] {
        match validate(&lines) {
            ReconcileOutcome::Failed { reason } => {
                assert!(reason.contains("pickup-join-end/1"), "{reason}")
            }
            other => panic!("expected a failed lane, got {other:?}"),
        }
    }
}

#[test]
fn an_end_count_mismatch_is_recorded_not_failed() {
    match validate(&[join("unmatched", Some("s0#3"), None), end(4)]) {
        ReconcileOutcome::Covered {
            count_mismatch,
            verified,
            ..
        } => {
            assert_eq!(verified.len(), 1);
            let mismatch = count_mismatch.expect("the mismatch is recorded");
            assert_eq!((mismatch.claimed, mismatch.counted), (4, 1));
        }
        other => panic!("expected a covered lane, got {other:?}"),
    }
}

fn failed(outcome: ReconcileOutcome) -> String {
    match outcome {
        ReconcileOutcome::Failed { reason } => reason,
        other => panic!("expected a failed lane, got {other:?}"),
    }
}

#[test]
fn a_fifo_output_fails_the_lane_without_blocking() {
    let reason = failed(validate_output(mkfifo));
    assert!(reason.contains("not a regular file"), "{reason}");
}

#[test]
fn an_oversized_output_fails_the_lane() {
    let line = format!("{}\n", join("unmatched", Some("s0#3"), None));
    let reason = failed(validate_output(move |path| {
        fs::write(path, line.repeat(300 * 1024 / line.len() + 1)).unwrap()
    }));
    assert!(reason.contains("exceeds"), "{reason}");
}

#[test]
fn reconcile_inputs_that_are_fifos_or_oversized_are_refused_before_loading() {
    for make in ["fifo", "oversized"] {
        let bundle = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "pickup-reconcile-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let paths = ReconcilePaths::new(&bundle);
        fs::create_dir_all(paths.output.parent().unwrap()).unwrap();
        fs::write(&paths.verified, "").unwrap();
        if make == "fifo" {
            mkfifo(&paths.machine);
        } else {
            let line = format!("{}\n", machine("arc-change", &"x".repeat(1000)));
            fs::write(&paths.machine, line.repeat(300)).unwrap();
        }
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let _ = sender.send(
                JoinTargets::read(&paths)
                    .map(|_| ())
                    .map_err(|e| format!("{e:#}")),
            );
        });
        let result = receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("reading the inputs finished within five seconds");
        let error = result.expect_err("the input is refused");
        assert!(
            error.contains(if make == "fifo" {
                "not a regular file"
            } else {
                "exceeds"
            }),
            "{make}: {error}"
        );
        let _ = fs::remove_dir_all(&bundle);
    }
}

#[test]
fn a_commit_listed_twice_still_resolves_by_its_unique_prefix() {
    let bundle = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "pickup-reconcile-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
    let paths = ReconcilePaths::new(&bundle);
    fs::create_dir_all(paths.output.parent().unwrap()).unwrap();
    let fact = json!({"schema": "pickup-fact/1", "lane": "s0-0", "kind": "write", "ref": "s0#7", "text": "t", "status": "observed"});
    fs::write(&paths.verified, format!("{fact}\n")).unwrap();
    let mut other_repository = machine("git-commit", COMMIT);
    other_repository["repository"] = "/other-worktree".into();
    fs::write(
        &paths.machine,
        format!("{}\n{other_repository}\n", machine("git-commit", COMMIT)),
    )
    .unwrap();
    fs::write(
        &paths.output,
        format!(
            "{}\n{}\n",
            join("confirms", Some("s0#7"), Some(&COMMIT[..7])),
            end(1)
        ),
    )
    .unwrap();
    let targets = JoinTargets::read(&paths).unwrap();
    let outcome = validate_reconcile_output(&paths.output, &targets);
    let _ = fs::remove_dir_all(&bundle);
    match outcome {
        ReconcileOutcome::Covered {
            verified,
            unresolved,
            ..
        } => {
            assert!(unresolved.is_empty(), "{unresolved:?}");
            assert_eq!(verified[0]["machine_id"], COMMIT);
        }
        other => panic!("expected a covered lane, got {other:?}"),
    }
}
