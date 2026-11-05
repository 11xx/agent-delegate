//! `pickup --reconcile` machine facts, collected from a temporary Git
//! repository whose Arc ledger and journal the test writes under a sealed
//! `ARC_SANDBOX`.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use executable::write_executable;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Freezes a two-source workset, whose child session is `child-id` when that
/// file exists, answers `brief --json` from `briefs/<session>.json`, logging
/// each call to `brief-calls`, and resolves every reference `locate` is given.
const STUB_TAPES: &str = r##"#!/usr/bin/env python3
import json, os, sys
root = os.path.dirname(os.path.abspath(__file__))
args = sys.argv[1:]
if args[0] == "workset":
    bundle = args[args.index("--bundle") + 1]
    os.makedirs(os.path.join(bundle, "lanes"))
    sources = []
    child_path = os.path.join(root, "child-id")
    child = open(child_path).read().strip() if os.path.exists(child_path) else "sess-child"
    for key, session in (("s0", "sess-root"), ("s1", child)):
        lane = f"{key}-0"
        open(os.path.join(bundle, "lanes", lane + ".md"), "w").write(f"# Lane {lane}\n")
        sources.append({"key": key, "session_id": session, "harness": "claude",
                        "lanes": [{"id": lane, "first_turn": 0, "last_turn": 3, "file": f"lanes/{lane}.md"}]})
    json.dump({"schema": "tapes-workset/1", "root": "sess-root", "sources": sources},
              open(os.path.join(bundle, "workset.json"), "w"))
elif args[0] == "brief":
    open(os.path.join(root, "brief-calls"), "a").write(" ".join(args) + "\n")
    path = os.path.join(root, "briefs", args[1] + ".json")
    if not os.path.exists(path):
        print(f"no session {args[1]}", file=sys.stderr)
        sys.exit(1)
    sys.stdout.write(open(path).read())
elif args[0] == "locate":
    refs = args[args.index("--refs") + 1] if "--refs" in args else None
    references = []
    for number, line in enumerate(open(refs) if refs else [], 1):
        cited = json.loads(line)
        references.append({"line": number, "ref": cited["ref"], "outcome": "resolved",
                           "kind": "assistant", "lane": cited.get("lane"), "ts": "2026-01-01T00:00:00Z"})
    print(json.dumps({"schema": "tapes-locate/1", "root": "sess-root", "stale": False,
                      "sources": [{"key": "s0", "state": "unchanged"}], "references": references}))
else:
    sys.exit(2)
"##;

/// A pi backend: a scout writes one fact citing its lane's first turn; the
/// reconciliation lane confirms that fact against the first `arc-change`
/// machine fact, noting the integrated revision it read. Every launch is
/// logged to `launched`. It reads the brief past the launch-parent marker a
/// run dispatched from a harness session opens with.
const FAKE_PI: &str = r##"#!/usr/bin/env python3
import json, os, re, sys
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
brief = re.sub(r"\Atapes-parent: \S+\n", "", (json.loads(sys.stdin.readline())['message'] if '--mode' in sys.argv and 'rpc' in sys.argv else sys.stdin.read()))
output = re.search(r"^- Write only this file: `(.+)`$", brief, re.M).group(1)
if brief.startswith("# Pickup reconciliation"):
    open(os.path.join(root, "launched"), "a").write("reconcile\n")
    verified, machine = re.search(r"^- Read only these two files: `(.+)` and `(.+)`$", brief, re.M).groups()
    ref = json.loads(open(verified).readline())["ref"]
    change = next(json.loads(line) for line in open(machine) if json.loads(line)["kind"] == "arc-change")
    join = {"schema": "pickup-join/1", "relation": "confirms", "fact_ref": ref, "machine_id": change["id"],
            "note": f"revision {change['data']['integrated_revision']}"}
    open(output, "w").write(json.dumps(join) + "\n" + json.dumps({"schema": "pickup-join-end/1", "joins": 1}) + "\n")
    sys.exit(0)
lane = re.search(r"^# Pickup scout: lane (\S+)$", brief, re.M).group(1)
first, last = re.search(r"from `(\S+)` to `(\S+)`", brief).groups()
open(os.path.join(root, "launched"), "a").write(lane + "\n")
fact = {"schema": "pickup-fact/1", "lane": lane, "kind": "decision", "ref": first, "text": "decided", "status": "claimed"}
coverage = {"schema": "pickup-coverage/1", "lane": lane, "assigned": {"first": first, "last": last},
            "read": {"first": first, "last": last}, "omissions": [], "failures": [], "truncated": False,
            "unresolved": [], "facts": 1}
open(output, "w").write(json.dumps(fact) + "\n" + json.dumps(coverage) + "\n")
"##;

const ROUTE: &str = r#"#!/bin/sh
printf '%s\n' '{"backend":"pi","effort":"low","model":"fixture-scout","profile":"explore","provider":"fixture-provider","route_version":"fixture","stability":"stable"}'
"#;

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "pickup-machine-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("briefs")).unwrap();
        fs::create_dir_all(root.join("sandbox")).unwrap();
        write_executable(&root.join("tapes"), STUB_TAPES);
        Fixture { root }
    }

    /// Record `session` as run in `directory` over the last hour, ending now
    /// plus a minute unless `ended` is false.
    fn brief(&self, session: &str, directory: &Path, ended: bool) {
        let at =
            |offset: Duration| (Utc::now() + offset).to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut view = serde_json::json!({
            "id": session,
            "directory": directory,
            "started_at": at(Duration::hours(-1)),
        });
        if ended {
            view["last_activity_at"] = at(Duration::minutes(1)).into();
        }
        fs::write(
            self.root.join("briefs").join(format!("{session}.json")),
            serde_json::json!({ "session": view }).to_string(),
        )
        .unwrap();
    }

    /// Record `session` as run in `directory` from `start` to `end`.
    fn brief_span(
        &self,
        session: &str,
        directory: &Path,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) {
        let view = serde_json::json!({
            "id": session,
            "directory": directory,
            "started_at": start.to_rfc3339_opts(SecondsFormat::Millis, true),
            "last_activity_at": end.to_rfc3339_opts(SecondsFormat::Millis, true),
        });
        fs::write(
            self.root.join("briefs").join(format!("{session}.json")),
            serde_json::json!({ "session": view }).to_string(),
        )
        .unwrap();
    }

    fn sealed(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        command
            .env("ARC_SANDBOX", self.root.join("sandbox"))
            .env("GIT_CONFIG_GLOBAL", self.root.join(".gitconfig"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            // The fixture lives inside this crate's checkout; Git discovery
            // must stop at the fixture root.
            .env("GIT_CEILING_DIRECTORIES", &self.root)
            .env("ARC_ACTOR", "fixture")
            .env("ARC_HARNESS", "claude");
        for name in [
            "ARC_SESSION",
            "ARC_SESSION_LINK",
            "ARC_MODEL",
            "ARC_ROLE",
            "ARC_ON_BEHALF_OF",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn ok(&self, mut command: Command) -> String {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{:?}: {}",
            command,
            report(&output)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    fn git(&self, repo: &Path, args: &[&str]) -> String {
        let mut command = self.sealed("git");
        command
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
            ])
            .args(args);
        self.ok(command)
    }

    fn arc(&self, repo: &Path, args: &[&str], stdin: Option<&str>) -> String {
        let mut command = self.sealed("arc");
        command.current_dir(repo).args(args);
        if let Some(body) = stdin {
            let body_file = self.root.join("body.md");
            fs::write(&body_file, body).unwrap();
            command.arg("--body-file").arg(body_file);
        }
        self.ok(command)
    }

    /// A repository with `commits` commits on main and no Arc ledger.
    fn repository(&self, name: &str, commits: usize) -> PathBuf {
        let repo = self.root.join(name);
        fs::create_dir_all(&repo).unwrap();
        self.git(&repo, &["init", "-q", "-b", "main"]);
        for index in 0..commits {
            fs::write(repo.join(format!("file-{index}")), "x").unwrap();
            self.git(&repo, &["add", "."]);
            self.git(
                &repo,
                &[
                    "commit",
                    "-q",
                    "-m",
                    &format!("feat: commit {index}\n\nImplemented-by: fixture"),
                ],
            );
        }
        repo
    }

    fn pickup(&self, extra: &[&str]) -> Output {
        let mut command = self.sealed(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args([
                "pickup",
                "sess-root",
                "--dry-run",
                "--reconcile",
                "--bundle",
            ])
            .arg(self.root.join("bundle"))
            .args(extra)
            .env("AGENT_DELEGATE_TAPES", self.root.join("tapes"))
            .env("XDG_STATE_HOME", self.root.join("state"));
        command.output().unwrap()
    }

    fn facts(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("bundle/pickup/machine-facts.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn report(output: &Output) -> String {
    format!(
        "status {}\nstdout {}\nstderr {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn of_kind<'a>(facts: &'a [Value], kind: &str) -> Vec<&'a Value> {
    facts.iter().filter(|fact| fact["kind"] == kind).collect()
}

fn absence<'a>(facts: &'a [Value], source: &str) -> Option<&'a Value> {
    facts
        .iter()
        .find(|fact| fact["kind"] == "absence" && fact["data"]["source"] == source)
}

#[test]
fn a_change_its_debt_a_journal_artifact_and_commits_are_collected() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.arc(&repo, &["begin", "demo", "--title", "Demo change"], None);
    fs::write(repo.join("change"), "y").unwrap();
    fixture.git(&repo, &["add", "."]);
    fixture.git(&repo, &["commit", "-q", "-m", "feat: demo work"]);
    fixture.arc(&repo, &["snapshot"], None);
    let list: Value = serde_json::from_str(&fixture.arc(&repo, &["list", "--json"], None)).unwrap();
    let change = list[0]["change_id"].as_str().unwrap().to_owned();
    fixture.arc(
        &repo,
        &["integrate", &change, "--debt", "no reviewer available"],
        None,
    );
    let show: Value =
        serde_json::from_str(&fixture.arc(&repo, &["show", &change, "--json"], None)).unwrap();
    let debt_event = show["debt"]["event_id"].as_str().unwrap().to_owned();
    let filed = fixture.arc(
        &repo,
        &["journal", "todo", "fixture-item", "--title", "Fixture todo"],
        Some("A synthetic todo.\n"),
    );
    let artifact = Path::new(filed.trim())
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    // The child ran in a subdirectory of the same repository.
    let child = repo.join("sub");
    fs::create_dir_all(&child).unwrap();
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &child, true);

    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    for fact in &facts {
        assert_eq!(fact["schema"], "pickup-machine-fact/1");
        assert!(fact["observed_by"]["command"].is_string(), "{fact}");
    }

    let changes = of_kind(&facts, "arc-change");
    assert_eq!(changes.len(), 1, "{facts:#?}");
    assert_eq!(changes[0]["id"], change.as_str());
    assert_eq!(changes[0]["data"]["slug"], "demo");
    assert_eq!(changes[0]["data"]["status"], "integrated");
    assert_eq!(
        changes[0]["data"]["integrated_revision"],
        show["closure"]["integrated_commit"]
    );

    let debts = of_kind(&facts, "arc-debt");
    assert_eq!(debts.len(), 1, "{facts:#?}");
    assert_eq!(debts[0]["id"], debt_event.as_str());
    assert_eq!(debts[0]["data"]["change"], change.as_str());
    assert_eq!(debts[0]["data"]["reason"], "no reviewer available");

    let artifacts = of_kind(&facts, "journal-artifact");
    assert_eq!(artifacts.len(), 1, "{facts:#?}");
    assert_eq!(artifacts[0]["id"], artifact.as_str());
    assert_eq!(artifacts[0]["data"]["kind"], "todo");
    assert_eq!(artifacts[0]["data"]["topic"], "Fixture todo");

    let mut expected: Vec<String> = fixture
        .git(&repo, &["rev-list", "HEAD"])
        .lines()
        .map(str::to_owned)
        .collect();
    let mut commits: Vec<String> = of_kind(&facts, "git-commit")
        .iter()
        .map(|fact| fact["id"].as_str().unwrap().to_owned())
        .collect();
    expected.sort();
    commits.sort();
    assert_eq!(commits, expected, "the repository is listed once");
    let first = of_kind(&facts, "git-commit")
        .into_iter()
        .find(|fact| fact["data"]["subject"] == "feat: commit 0")
        .unwrap();
    assert_eq!(
        first["data"]["trailers"],
        serde_json::json!(["Implemented-by: fixture"])
    );
    assert!(of_kind(&facts, "absence").is_empty(), "{facts:#?}");
}

#[test]
fn a_directory_outside_any_repository_is_an_absence() {
    let fixture = Fixture::new();
    let plain = fixture.root.join("plain");
    fs::create_dir_all(&plain).unwrap();
    fixture.brief("sess-root", &plain, true);
    fixture.brief("sess-child", &plain, true);
    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    let missing = absence(&facts, "git-repository").expect("a git-repository absence");
    assert_eq!(missing["data"]["subject"], plain.to_str().unwrap());
    assert!(of_kind(&facts, "git-commit").is_empty());
}

#[test]
fn a_repository_without_a_ledger_is_an_absence() {
    let fixture = Fixture::new();
    let repo = fixture.repository("bare-arc", 1);
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);
    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    assert!(absence(&facts, "arc-ledger").is_some(), "{facts:#?}");
    assert!(absence(&facts, "arc-journal").is_some(), "{facts:#?}");
    assert_eq!(of_kind(&facts, "git-commit").len(), 1);
}

#[test]
fn the_commit_cap_is_recorded_when_hit() {
    let fixture = Fixture::new();
    let repo = fixture.repository("busy", 3);
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);
    let output = fixture.pickup(&["--max-commits", "2"]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    assert_eq!(of_kind(&facts, "git-commit").len(), 2);
    let cap = absence(&facts, "git-log").expect("the cap is recorded");
    assert!(cap["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("commit cap of 2"));
}

#[test]
fn an_unreadable_child_and_a_missing_end_are_recorded() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.brief("sess-root", &repo, false);
    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    let child = absence(&facts, "tapes-brief").expect("the child's brief is absent");
    assert!(child["data"]["stderr"]
        .as_str()
        .unwrap()
        .contains("no session sess-child"));
    let span = absence(&facts, "session-span").expect("the missing end is recorded");
    assert!(span["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("no end time"));
    assert_eq!(of_kind(&facts, "git-commit").len(), 1);
}

#[test]
fn reconcile_collection_writes_nothing_into_the_repository() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 2);
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);
    let before = fixture.git(&repo, &["status", "--porcelain", "--ignored"]);
    let head = fixture.git(&repo, &["rev-parse", "HEAD"]);
    assert!(fixture.pickup(&[]).status.success());
    assert_eq!(
        fixture.git(&repo, &["status", "--porcelain", "--ignored"]),
        before
    );
    assert_eq!(fixture.git(&repo, &["rev-parse", "HEAD"]), head);
    assert!(!repo.join(".git/arc/changes").exists());
}

#[test]
fn a_sub_agent_source_is_an_absence_and_other_children_brief_in_their_harness() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.brief("sess-root", &repo, true);
    fs::write(fixture.root.join("child-id"), "sess-root::agent-1").unwrap();
    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    let child = absence(&facts, "tapes-brief").expect("the sub-agent is recorded");
    assert!(child["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("sub-agent"));
    let calls = fs::read_to_string(fixture.root.join("brief-calls")).unwrap();
    assert_eq!(calls, "brief sess-root --json\n");

    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);
    assert!(fixture.pickup(&[]).status.success());
    let calls = fs::read_to_string(fixture.root.join("brief-calls")).unwrap();
    assert_eq!(
        calls,
        "brief sess-root --json\nbrief sess-child --json --harness claude\n"
    );
}

fn commit_facts<'a>(facts: &'a [Value], sha: &str) -> Option<&'a Value> {
    facts
        .iter()
        .find(|fact| fact["kind"] == "git-commit" && fact["id"] == sha)
}

#[test]
fn commits_an_open_change_names_are_collected_off_head() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.arc(&repo, &["begin", "demo", "--title", "Demo change"], None);
    fs::write(repo.join("change"), "y").unwrap();
    fixture.git(&repo, &["add", "."]);
    fixture.git(
        &repo,
        &["commit", "-q", "-m", "feat: demo work on its branch"],
    );
    let branch_head = fixture.git(&repo, &["rev-parse", "HEAD"]).trim().to_owned();
    fixture.arc(&repo, &["snapshot"], None);
    fixture.git(&repo, &["checkout", "-q", "main"]);
    // A commit authored now but rewritten two hours after the session.
    fs::write(repo.join("late"), "z").unwrap();
    fixture.git(&repo, &["add", "."]);
    let later = (Utc::now() + Duration::hours(2)).to_rfc3339();
    let mut command = fixture.sealed("git");
    command
        .current_dir(&repo)
        .env("GIT_COMMITTER_DATE", &later)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(["commit", "-q", "-m", "feat: rewritten later"]);
    fixture.ok(command);
    let rewritten = fixture.git(&repo, &["rev-parse", "HEAD"]).trim().to_owned();
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);

    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    let named =
        commit_facts(&facts, &branch_head).expect("the change's patchset head is collected");
    assert!(
        named["data"]["selected_by"]
            .as_array()
            .unwrap()
            .contains(&"patchset-head".into()),
        "{named}"
    );
    let late = commit_facts(&facts, &rewritten).expect("the rewritten commit is collected");
    assert!(
        late["data"]["selected_by"]
            .as_array()
            .unwrap()
            .contains(&"author-date".into()),
        "{late}"
    );
}

#[test]
fn an_artifact_consumed_during_the_session_is_collected() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.arc(&repo, &["begin", "demo", "--title", "Demo change"], None);
    let filed = fixture.arc(
        &repo,
        &[
            "journal",
            "todo",
            "consumed-item",
            "--title",
            "Consumed todo",
        ],
        Some("A synthetic todo.\n"),
    );
    let artifact = Path::new(filed.trim())
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let pause = || std::thread::sleep(std::time::Duration::from_millis(1100));
    pause();
    let start = Utc::now();
    pause();
    fixture.arc(
        &repo,
        &["journal", "consume", &artifact, "--outcome", "done"],
        None,
    );
    pause();
    let end = Utc::now();
    pause();
    fixture.arc(&repo, &["journal", "archive", &artifact], None);
    fixture.brief_span("sess-root", &repo, start, end);
    fixture.brief_span("sess-child", &repo, start, end);

    let output = fixture.pickup(&[]);
    assert!(output.status.success(), "{}", report(&output));
    let facts = fixture.facts();
    let found = facts
        .iter()
        .find(|fact| fact["kind"] == "journal-artifact" && fact["id"] == artifact.as_str())
        .unwrap_or_else(|| panic!("the consumed artifact is missing: {facts:#?}"));
    assert_eq!(found["data"]["consumed_in_span"], true, "{found}");
}

#[test]
fn a_reconcile_output_read_from_changed_inputs_is_not_reused() {
    let fixture = Fixture::new();
    let repo = fixture.repository("repo", 1);
    fixture.arc(&repo, &["begin", "demo", "--title", "Demo change"], None);
    fs::write(repo.join("change"), "y").unwrap();
    fixture.git(&repo, &["add", "."]);
    fixture.git(&repo, &["commit", "-q", "-m", "feat: demo work"]);
    fixture.arc(&repo, &["snapshot"], None);
    let list: Value = serde_json::from_str(&fixture.arc(&repo, &["list", "--json"], None)).unwrap();
    let change = list[0]["change_id"].as_str().unwrap().to_owned();
    fixture.brief("sess-root", &repo, true);
    fixture.brief("sess-child", &repo, true);
    let bin = fixture.root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    write_executable(&bin.join("pi"), FAKE_PI);
    write_executable(&bin.join("agent-routing"), ROUTE);
    let launch = || {
        let mut path = bin.clone().into_os_string();
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap_or_default());
        let state = fixture.root.join("state");
        let mut command = fixture.sealed(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args([
                "pickup",
                "sess-root",
                "--backend",
                "pi",
                "--reconcile",
                "--bundle",
            ])
            .arg(fixture.root.join("bundle"))
            .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
            .env("PATH", path)
            .env("XDG_STATE_HOME", &state)
            .env("PI_CODING_AGENT_DIR", state.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", state.join("pi/sessions"));
        command.output().unwrap()
    };
    let joins = || -> Vec<Value> {
        fs::read_to_string(fixture.root.join("bundle/pickup/reconcile.verified.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };

    let output = launch();
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(joins()[0]["note"], "revision None");

    fixture.arc(
        &repo,
        &["integrate", &change, "--debt", "no reviewer available"],
        None,
    );
    let show: Value =
        serde_json::from_str(&fixture.arc(&repo, &["show", &change, "--json"], None)).unwrap();
    let revision = show["closure"]["integrated_commit"]
        .as_str()
        .unwrap()
        .to_owned();
    let output = launch();
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let joins = joins();
    assert_eq!(joins.len(), 1, "{joins:?}");
    assert_eq!(joins[0]["machine_id"], change.as_str());
    assert_eq!(
        joins[0]["note"],
        format!("revision {revision}"),
        "the stale join was kept"
    );
    let launched = fs::read_to_string(fixture.root.join("launched")).unwrap();
    assert_eq!(launched.matches("reconcile").count(), 2, "{launched}");
}
