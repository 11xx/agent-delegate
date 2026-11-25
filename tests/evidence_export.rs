//! `agent-delegate evidence`: the launches the run records hold, written as
//! tapes-attribution-evidence/1 lineage records from a synthetic run store.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use chrono::{DateTime, Duration as Span, SecondsFormat, Utc};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

const LEAD: &str = "00000000-0000-4000-8000-0000000000a1";
const OTHER_LEAD: &str = "00000000-0000-4000-8000-0000000000a2";
const SCHEMA: &str = "tapes-attribution-evidence/1";
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Run<'a> {
    handle: &'a str,
    backend: &'a str,
    /// Harness and session of the dispatching caller.
    caller: Option<(&'a str, &'a str)>,
    session: Option<&'a str>,
    label: &'a str,
    change: Option<&'a str>,
    journal: Option<&'a str>,
    parent: Option<&'a str>,
    /// Minutes before now the run was dispatched.
    started: i64,
    /// Minutes before now the run ended; live when none.
    ended: Option<i64>,
}

impl Default for Run<'_> {
    fn default() -> Self {
        Self {
            handle: "fixture",
            backend: "claude",
            caller: Some(("claude", LEAD)),
            session: None,
            label: "fixture",
            change: None,
            journal: None,
            parent: None,
            started: 30,
            ended: Some(20),
        }
    }
}

struct Fixture {
    root: PathBuf,
    state: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        // The run store refuses roots under /tmp, so the fixture lives under
        // the crate's target directory.
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/evidence-export-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let state = root.join("state");
        fs::create_dir_all(&state).unwrap();
        Self { root, state }
    }

    fn add(&self, run: Run<'_>) {
        let dir = self.state.join("agent-delegate/runs").join(run.handle);
        fs::create_dir_all(&dir).unwrap();
        let now = Utc::now();
        let started = now - Span::minutes(run.started);
        let mut meta = json!({
            "route":{"backend":run.backend,"effort":"low","model":"fixture-model","profile":"implement",
                "provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":run.backend,"mode":"run","program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":run.label,"session_id":run.session,"parent_handle":run.parent,
            "start_timestamp":started,"first_output_deadline":started + Span::minutes(1),
            "child_pid":null
        });
        if let Some((harness, session)) = run.caller {
            meta["caller"] = json!({"harness":harness,"session":session});
        }
        if run.change.is_some() || run.journal.is_some() {
            meta["arc"] = json!({"change":run.change,"journal":run.journal,"end_recorded":true});
        }
        fs::write(dir.join("meta.json"), meta.to_string()).unwrap();
        if let Some(ended) = run.ended {
            fs::write(
                dir.join("exit"),
                json!({"kind":"exited","status":0,"end_timestamp":now - Span::minutes(ended)})
                    .to_string(),
            )
            .unwrap();
        }
    }

    /// A finished run whose executor session is named after its handle.
    fn launch(&self, handle: &str, caller: Option<(&str, &str)>, started: i64) {
        let session = format!("session-{handle}");
        self.add(Run {
            handle,
            caller,
            session: Some(&session),
            started,
            ended: Some(started - 1),
            ..Run::default()
        });
    }

    fn command(&self, program: &str, args: &[&str]) -> Command {
        let mut command = Command::new(program);
        command
            .args(args)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1");
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn evidence(&self, args: &[&str]) -> Export {
        let mut argv = vec!["evidence"];
        argv.extend_from_slice(args);
        let output = self
            .command(env!("CARGO_BIN_EXE_agent-delegate"), &argv)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{argv:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Export::parse(&output)
    }

    /// The handles `list` selects with `args`, in its `--json` shape.
    fn listed(&self, args: &[&str]) -> BTreeSet<String> {
        let mut argv = vec!["list", "--json"];
        argv.extend_from_slice(args);
        let output = self
            .command(env!("CARGO_BIN_EXE_agent-delegate"), &argv)
            .output()
            .unwrap();
        assert!(output.status.success(), "{argv:?}");
        let runs: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
        runs.iter()
            .map(|run| run["handle"].as_str().unwrap().to_owned())
            .collect()
    }

    /// Every file under the store: path, bytes and modification time.
    fn snapshot(&self) -> Vec<(PathBuf, Vec<u8>, std::time::SystemTime)> {
        fn walk(dir: &Path, out: &mut Vec<(PathBuf, Vec<u8>, std::time::SystemTime)>) {
            let mut entries: Vec<_> = fs::read_dir(dir).unwrap().map(|e| e.unwrap()).collect();
            entries.sort_by_key(|entry| entry.path());
            for entry in entries {
                let path = entry.path();
                let metadata = fs::symlink_metadata(&path).unwrap();
                out.push((
                    path.clone(),
                    if metadata.is_file() {
                        fs::read(&path).unwrap()
                    } else {
                        Vec::new()
                    },
                    metadata.modified().unwrap(),
                ));
                if metadata.is_dir() {
                    walk(&path, out);
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.state, &mut files);
        files
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct Export {
    stdout: String,
    stderr: String,
    header: Value,
    records: Vec<Value>,
}

impl Export {
    fn parse(output: &Output) -> Self {
        let stdout = String::from_utf8(output.stdout.clone()).unwrap();
        let mut lines = stdout.lines().map(|line| {
            serde_json::from_str::<Value>(line).unwrap_or_else(|_| panic!("not JSON: {line}"))
        });
        let header = lines.next().expect("a header line");
        let records = lines.collect();
        Self {
            stderr: String::from_utf8(output.stderr.clone()).unwrap(),
            stdout,
            header,
            records,
        }
    }

    fn pairs(&self) -> Vec<(String, String, String, String)> {
        self.records
            .iter()
            .map(|record| {
                (
                    record["parent"]["harness"].as_str().unwrap().to_owned(),
                    record["parent"]["id"].as_str().unwrap().to_owned(),
                    record["child"]["harness"].as_str().unwrap().to_owned(),
                    record["child"]["id"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    /// The export without the line that varies between exports.
    fn without_written_at(&self) -> String {
        let (_, rest) = self.stdout.split_once('\n').unwrap();
        rest.to_owned()
    }
}

fn pair(parent: (&str, &str), child: (&str, &str)) -> (String, String, String, String) {
    (
        parent.0.to_owned(),
        parent.1.to_owned(),
        child.0.to_owned(),
        child.1.to_owned(),
    )
}

/// Claim: one lineage record per distinct (caller, executor) pair, the child
/// carrying the executor's own harness. Rejects a pair written once per run
/// (a resumed run keeps its executor session) and a child harness copied
/// from the caller.
#[test]
fn writes_one_record_per_distinct_pair_with_the_executors_harness() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "first",
        session: Some("claude-exec-1"),
        label: "first-launch",
        change: Some("change-one"),
        started: 90,
        ended: Some(80),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "second",
        session: Some("claude-exec-2"),
        started: 70,
        ended: Some(60),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "resumed",
        session: Some("claude-exec-1"),
        label: "resumed-launch",
        change: Some("change-two"),
        parent: Some("first"),
        started: 50,
        ended: Some(40),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "codex-run",
        backend: "codex",
        session: Some("codex-exec-1"),
        started: 30,
        ended: Some(20),
        ..Run::default()
    });

    let export = fixture.evidence(&["--all"]);

    assert_eq!(
        export.pairs(),
        vec![
            pair(("claude", LEAD), ("claude", "claude-exec-1")),
            pair(("claude", LEAD), ("claude", "claude-exec-2")),
            pair(("claude", LEAD), ("codex", "codex-exec-1")),
        ]
    );
    // The earliest run of a pair labels it, not the run that resumed it.
    assert_eq!(export.records[0]["label"], "first-launch");
    assert_eq!(export.records[0]["subject"], "change-one");
    assert!(
        export.stderr.contains("runs selected: 4"),
        "{}",
        export.stderr
    );
    assert!(
        export.stderr.contains("records written: 3"),
        "{}",
        export.stderr
    );
    assert!(
        export.stderr.contains("runs repeating a written pair: 1"),
        "{}",
        export.stderr
    );
}

/// Claim: the subject falls back to the journal artifact when the run has no
/// change, and a field with no value is left out. Rejects an empty subject or
/// label written as a value.
#[test]
fn subject_is_the_change_else_the_journal_artifact() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "journaled",
        session: Some("exec-j"),
        label: "",
        journal: Some("20261020T000000Z-plan.md"),
        ..Run::default()
    });

    let export = fixture.evidence(&["--all"]);

    assert_eq!(export.records[0]["subject"], "20261020T000000Z-plan.md");
    assert!(export.records[0].get("label").is_none());
}

/// Claim: a run that states no launch writes nothing and is counted under its
/// reason. Rejects a record with an empty parent, an empty child, or a child
/// equal to its parent.
#[test]
fn runs_that_state_no_launch_write_nothing_and_are_counted_by_reason() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "no-caller",
        caller: None,
        session: Some("exec-a"),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "no-session",
        session: None,
        ..Run::default()
    });
    fixture.add(Run {
        handle: "self-launch",
        caller: Some(("codex", "same-session")),
        backend: "codex",
        session: Some("same-session"),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "unnamed-harness",
        caller: Some(("mystery", "exec-m")),
        session: Some("exec-b"),
        ..Run::default()
    });
    fixture.launch("good", Some(("claude", LEAD)), 30);
    fixture.launch("good-ag", Some(("antigravity", OTHER_LEAD)), 29);

    let export = fixture.evidence(&["--all"]);

    assert_eq!(
        export.pairs(),
        vec![
            pair(("claude", LEAD), ("claude", "session-good")),
            pair(("antigravity", OTHER_LEAD), ("claude", "session-good-ag")),
        ]
    );
    for expected in [
        "runs selected: 6",
        "records written: 2",
        "runs skipped: 4",
        "  no-caller: 1",
        "  no-executor-session: 1",
        "  executor-is-caller: 1",
        "  unrecognized-caller-harness: 1",
        "  metadata-unreadable: 0",
    ] {
        assert!(
            export.stderr.lines().any(|line| line == expected),
            "{expected:?} missing from:\n{}",
            export.stderr
        );
    }
}

/// Claim: a run whose record cannot be read is selected, counted, and writes
/// nothing. Rejects a failed export, and a silently dropped run.
#[test]
fn an_unreadable_run_record_is_counted_not_fatal() {
    let fixture = Fixture::new();
    fixture.launch("good", Some(("claude", LEAD)), 30);
    let broken = fixture.state.join("agent-delegate/runs/broken");
    fs::create_dir_all(&broken).unwrap();
    fs::write(broken.join("meta.json"), "{").unwrap();

    let export = fixture.evidence(&["--all"]);

    assert_eq!(export.records.len(), 1);
    assert!(
        export
            .stderr
            .lines()
            .any(|line| line == "  metadata-unreadable: 1"),
        "{}",
        export.stderr
    );
}

/// Claim: runs of two callers sharing one executor session write both
/// records and the conflict is named. Rejects dropping either claim or
/// reporting nothing.
#[test]
fn a_child_two_parents_claim_is_written_twice_and_named() {
    let fixture = Fixture::new();
    fixture.add(Run {
        handle: "early",
        session: Some("shared-exec"),
        started: 60,
        ended: Some(50),
        ..Run::default()
    });
    fixture.add(Run {
        handle: "late",
        caller: Some(("claude", OTHER_LEAD)),
        session: Some("shared-exec"),
        started: 40,
        ended: Some(30),
        ..Run::default()
    });

    let export = fixture.evidence(&["--all"]);

    assert_eq!(
        export.pairs(),
        vec![
            pair(("claude", LEAD), ("claude", "shared-exec")),
            pair(("claude", OTHER_LEAD), ("claude", "shared-exec")),
        ]
    );
    assert!(export.stderr.contains("conflicts: 1"), "{}", export.stderr);
    let named = format!("  child claude:shared-exec claimed by claude:{LEAD}, claude:{OTHER_LEAD}");
    assert!(
        export.stderr.lines().any(|line| line == named),
        "{}",
        export.stderr
    );
}

/// Claim: the file is a valid tapes-attribution-evidence/1 file, ordered by
/// time then parent then child, and identical across exports of an unchanged
/// store apart from written_at. Rejects a missing or late header, a missing
/// required field, a tier other than bound, and an unstable order.
#[test]
fn the_file_conforms_to_the_format_and_is_deterministic() {
    let fixture = Fixture::new();
    // Two runs started at one instant, so only the parent and child order them.
    let same_start = Utc::now() - Span::minutes(30);
    for (handle, caller, session) in [
        ("z", OTHER_LEAD, "exec-1"),
        ("y", LEAD, "exec-2"),
        ("x", LEAD, "exec-1"),
    ] {
        fixture.add(Run {
            handle,
            caller: Some(("claude", caller)),
            session: Some(session),
            started: 30,
            ..Run::default()
        });
        let meta_path = fixture
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        let mut meta: Value = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
        meta["start_timestamp"] = json!(same_start);
        fs::write(meta_path, meta.to_string()).unwrap();
    }
    fixture.launch("older", Some(("codex", "codex-lead")), 120);

    let first = fixture.evidence(&["--all"]);
    let second = fixture.evidence(&["--all"]);

    assert_eq!(first.header["schema"], SCHEMA);
    assert_eq!(
        first.header["producer"],
        format!("agent-delegate/{}", env!("CARGO_PKG_VERSION"))
    );
    DateTime::parse_from_rfc3339(first.header["written_at"].as_str().unwrap()).unwrap();
    assert_eq!(first.records.len(), 4);
    for record in &first.records {
        assert_eq!(record["kind"], "lineage");
        assert_eq!(record["tier"], "bound");
        for side in ["parent", "child"] {
            assert!(!record[side]["harness"].as_str().unwrap().is_empty());
            assert!(!record[side]["id"].as_str().unwrap().is_empty());
        }
        assert_ne!(record["parent"], record["child"]);
        let at = DateTime::parse_from_rfc3339(record["at"].as_str().unwrap()).unwrap();
        assert_eq!(
            record["at"],
            at.with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Nanos, true)
        );
    }
    let keys: Vec<_> = first
        .records
        .iter()
        .map(|record| {
            (
                record["at"].as_str().unwrap().to_owned(),
                record["parent"]["id"].as_str().unwrap().to_owned(),
                record["child"]["id"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted);
    assert_eq!(keys[0].1, "codex-lead", "the older launch comes first");
    assert_eq!(first.without_written_at(), second.without_written_at());
}

/// Claim: a record's `at` is its run's recorded start to the nanosecond, and
/// launches within one second sort by it. Rejects an `at` cut to the second,
/// which puts a launch up to a second before it began and lets the parent
/// order launches the clock already ordered.
#[test]
fn at_is_the_runs_recorded_start_to_the_nanosecond() {
    let fixture = Fixture::new();
    for (handle, caller, session, start) in [
        ("whole", LEAD, "exec-1", "2026-10-19T22:31:42Z"),
        (
            "early",
            OTHER_LEAD,
            "exec-2",
            "2026-10-19T22:31:43.191824199Z",
        ),
        ("late", LEAD, "exec-3", "2026-10-19T22:31:43.991824199Z"),
    ] {
        fixture.add(Run {
            handle,
            caller: Some(("claude", caller)),
            session: Some(session),
            ..Run::default()
        });
        let meta_path = fixture
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        let mut meta: Value = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
        meta["start_timestamp"] = json!(start);
        fs::write(meta_path, meta.to_string()).unwrap();
    }

    let export = fixture.evidence(&["--all"]);
    let at: Vec<&str> = export
        .records
        .iter()
        .map(|record| record["at"].as_str().unwrap())
        .collect();
    assert_eq!(
        at,
        [
            "2026-10-19T22:31:42.000000000Z",
            "2026-10-19T22:31:43.191824199Z",
            "2026-10-19T22:31:43.991824199Z",
        ]
    );
}

/// Claim: each selector selects exactly the runs `list` selects over the same
/// store. Rejects a selector the export ignores or reads differently.
#[test]
fn selectors_select_what_list_selects() {
    let fixture = Fixture::new();
    let run = |handle: &'static str, caller: &'static str, label, change, journal, ended| {
        let session = format!("session-{handle}");
        fixture.add(Run {
            handle,
            caller: Some(("claude", caller)),
            session: Some(&session),
            label,
            change,
            journal,
            started: ended + 10,
            ended: Some(ended),
            ..Run::default()
        });
    };
    run("old-a", LEAD, "alpha", Some("change-1"), None, 60 * 48);
    run("new-a", LEAD, "alpha", Some("change-1"), None, 5);
    run("new-b", OTHER_LEAD, "beta", Some("change-2"), None, 5);
    run("new-c", LEAD, "beta", None, Some("plan.md"), 5);
    run("new-d", OTHER_LEAD, "alpha", None, None, 5);

    let selections: &[&[&str]] = &[
        &[],
        &["--all"],
        &["--all", "--caller-session", LEAD],
        &["--all", "--label", "alpha"],
        &["--all", "--change", "change-1"],
        &["--all", "--journal", "plan.md"],
        &["--since", "2h"],
        &[
            "--since",
            "2h",
            "--caller-session",
            OTHER_LEAD,
            "--label",
            "alpha",
        ],
        &["--all", "--caller-session", "nobody"],
    ];
    for args in selections {
        let from_list = fixture.listed(args);
        let from_export: BTreeSet<_> = fixture
            .evidence(args)
            .pairs()
            .into_iter()
            .map(|(_, _, _, child)| child.trim_start_matches("session-").to_owned())
            .collect();
        assert_eq!(from_export, from_list, "{args:?}");
    }
    assert_eq!(fixture.listed(&["--all"]).len(), 5);
    assert_eq!(fixture.listed(&[]).len(), 4);
}

/// Claim: an export leaves every file of the run store byte-identical, mtimes
/// included, even over a run `list` reconciles. Rejects an export that
/// records an executor loss, repairs the event log, or touches a file.
#[test]
fn an_export_never_writes_the_run_store() {
    let fixture = Fixture::new();
    fixture.launch("finished", Some(("claude", LEAD)), 30);
    // Live, with no process left to run it: `list` records its loss.
    fixture.add(Run {
        handle: "lost",
        session: Some("session-lost"),
        ended: None,
        ..Run::default()
    });
    let meta_path = fixture.state.join("agent-delegate/runs/lost/meta.json");
    let mut meta: Value = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
    for field in ["supervisor_pid", "child_pid"] {
        meta[field] = json!(4_000_000_000u32);
        meta[field.replace("pid", "start_time_ticks")] = json!(1);
    }
    fs::write(meta_path, meta.to_string()).unwrap();
    let before = fixture.snapshot();

    let export = fixture.evidence(&["--all"]);
    assert_eq!(export.records.len(), 2);
    assert!(
        before == fixture.snapshot(),
        "the export wrote to the store"
    );

    fixture.listed(&["--all"]);
    assert!(
        before != fixture.snapshot(),
        "list no longer reconciles the lost run, so this test proves nothing"
    );
}

/// Claim: the guide, the manual and `--help` name the command, the format and
/// the way tapes reads the file. Rejects an undocumented command.
#[test]
fn the_guide_readme_and_help_document_the_export() {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["guide", "--all"])
        .output()
        .unwrap();
    let guide = String::from_utf8(output.stdout).unwrap();
    let help = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["evidence", "--help"])
        .output()
        .unwrap();
    let help = String::from_utf8(help.stdout).unwrap();
    let readme =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/manual.md")).unwrap();
    for (name, text) in [("guide", &guide), ("help", &help), ("manual", &readme)] {
        for required in [
            "tapes-attribution-evidence/1",
            "tapes usage SESSION --family --evidence",
            "tapes usage --range A..B --evidence",
        ] {
            assert!(text.contains(required), "{name} is missing {required:?}");
        }
    }
    assert!(guide.contains("evidence [--all | --since DURATION]"));
    assert!(readme.contains("### `evidence`"));
}
