//! `agent-delegate pickup` launching lanes on a fake backend, validating their
//! output and verifying refs through a stub `tapes locate`.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use executable::write_executable;
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Freezes a four-lane workset and answers `locate` for every line of the
/// refs file: `resolved` unless `unresolved/<ref>` names another outcome, with
/// the workset stale while `stale` exists. `locate` refuses more references
/// than `locate-limit` holds, fails while `locate-fail` exists, and reports
/// source `s0` unreadable, with every reference `source-changed`, while
/// `unreadable` exists.
const STUB_TAPES: &str = r##"#!/usr/bin/env python3
import json, os, sys
root = os.path.dirname(os.path.abspath(__file__))
args = sys.argv[1:]
def opt(name):
    return args[args.index(name) + 1] if name in args else None
if args[0] == "workset":
    bundle = opt("--bundle")
    os.makedirs(os.path.join(bundle, "lanes"))
    lanes = [("s0", "s0-0", 0, 9), ("s0", "s0-1", 10, 19), ("s0", "s0-2", 20, 29), ("s1", "s1-0", 0, 4)]
    count_path = os.path.join(root, "lane-count")
    if os.path.exists(count_path):
        lanes = [("s0", f"s0-{i}", i * 10, i * 10 + 9) for i in range(int(open(count_path).read()))]
    sources = {}
    for key, lane, first, last in lanes:
        sources.setdefault(key, []).append({"id": lane, "first_turn": first, "last_turn": last, "file": f"lanes/{lane}.md"})
        open(os.path.join(bundle, "lanes", lane + ".md"), "w").write(f"# Lane {lane}\n")
    workset = {"schema": "tapes-workset/1", "root": "sess-1",
               "sources": [{"key": k, "lanes": v} for k, v in sources.items()]}
    json.dump(workset, open(os.path.join(bundle, "workset.json"), "w"))
elif args[0] == "locate":
    open(os.path.join(root, "locate-calls"), "a").write(" ".join(args) + "\n")
    if os.path.exists(os.path.join(root, "locate-fail")):
        print("error: locate could not read the workset", file=sys.stderr)
        sys.exit(1)
    references = []
    refs = opt("--refs")
    lines = open(refs).readlines() if refs else []
    limit_path = os.path.join(root, "locate-limit")
    if os.path.exists(limit_path) and len(lines) > int(open(limit_path).read()):
        print(f"error: {refs} holds more than {open(limit_path).read()} references", file=sys.stderr)
        sys.exit(1)
    unreadable = os.path.exists(os.path.join(root, "unreadable"))
    for number, line in enumerate(lines, 1):
        cited = json.loads(line)
        marker = os.path.join(root, "unresolved", cited["ref"])
        outcome = open(marker).read().strip() if os.path.exists(marker) else "resolved"
        if unreadable:
            outcome = "source-changed"
        entry = {"line": number, "ref": cited["ref"], "cited_lane": cited.get("lane"), "outcome": outcome}
        if outcome == "resolved":
            entry.update(kind="assistant", lane=cited.get("lane"), ts="2026-01-01T00:00:00Z")
        references.append(entry)
    stale = os.path.exists(os.path.join(root, "stale"))
    state = "unreadable" if unreadable else "changed" if stale else "unchanged"
    print(json.dumps({"schema": "tapes-locate/1", "root": "sess-1", "stale": stale,
                      "sources": [{"key": "s0", "state": state}],
                      "references": references}))
else:
    sys.exit(2)
"##;

/// A pi backend that follows the scout brief: it writes one fact and a
/// coverage record to the brief's output, or what `behave/<lane>` asks for.
/// `live/` holds one entry per running lane; `peak` logs how many it saw.
/// A `hold` lane stays live until pickup's `wait-any` collects only lanes of
/// this fixture and every admitted lane is live, logs how many it named to
/// `collected`, and releases every later `hold` lane through `released`.
/// After five minutes it logs `gave-up` instead, so a pickup that never
/// collects still ends.
/// Given the reconciliation brief, it joins each verified fact as unmatched,
/// noting the SHA-256 of the facts file it read, after sleeping when
/// `behave/reconcile` is `sleep:N`, or leaves out the end record for `noend`.
/// It reads the brief past the launch-parent marker a run dispatched from a
/// harness session opens with.
const FAKE_PI: &str = r##"#!/usr/bin/env python3
import hashlib, json, os, re, sys, time
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
brief = re.sub(r"\Atapes-parent: \S+\n", "", (json.loads(sys.stdin.readline())['message'] if '--mode' in sys.argv and 'rpc' in sys.argv else sys.stdin.read()))
if brief.startswith("# Pickup reconciliation"):
    open(os.path.join(root, "launched-lanes"), "a").write("reconcile\n")
    verified = re.search(r"^- Read only these two files: `(.+)` and `(.+)`$", brief, re.M).group(1)
    output = re.search(r"^- Write only this file: `(.+)`$", brief, re.M).group(1)
    behave_path = os.path.join(root, "behave", "reconcile")
    behave = open(behave_path).read().strip() if os.path.exists(behave_path) else "join"
    content = open(verified, "rb").read()
    read = hashlib.sha256(content).hexdigest()
    refs = sorted({json.loads(line)["ref"] for line in content.decode().splitlines()})
    if behave.startswith("sleep:"):
        time.sleep(float(behave[6:]))
    joins = [{"schema": "pickup-join/1", "relation": "unmatched", "fact_ref": ref, "note": f"read {read}"} for ref in refs]
    with open(output, "w") as out:
        for join in joins:
            out.write(json.dumps(join) + "\n")
        if behave != "noend":
            out.write(json.dumps({"schema": "pickup-join-end/1", "joins": len(joins)}) + "\n")
    sys.exit(0)
def collecting():
    runs = os.path.join(root, "state", "agent-delegate", "runs")
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            argv = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace").split("\0")
        except OSError:
            continue
        handles = [argv[i + 1] for i in range(len(argv) - 1) if argv[i] == "--run"]
        if argv[1:2] == ["wait-any"] and handles and all(os.path.isdir(os.path.join(runs, h)) for h in handles):
            admitted = []
            for handle in handles:
                try:
                    entry = json.load(open(os.path.join(runs, handle, "admission.json")))
                except (OSError, ValueError):
                    entry = {}
                if entry.get("phase") != "queued":
                    admitted.append(handle)
            return len(admitted)
    return 0
lane = re.search(r"^# Pickup scout: lane (\S+)$", brief, re.M).group(1)
output = re.search(r"^- Write only this file: `(.+)`$", brief, re.M).group(1)
first, last = re.search(r"from `(\S+)` to `(\S+)`", brief).groups()
open(os.path.join(root, "launched-lanes"), "a").write(lane + "\n")
live = os.path.join(root, "live", lane)
open(live, "w").close()
open(os.path.join(root, "peak"), "a").write(f"{len(os.listdir(os.path.join(root, 'live')))}\n")
behave_path = os.path.join(root, "behave", lane)
behave = open(behave_path).read().strip() if os.path.exists(behave_path) else "cover"
fact = {"schema": "pickup-fact/1", "lane": lane, "kind": "decision", "ref": first, "text": f"decided in {lane}", "status": "claimed"}
coverage = {"schema": "pickup-coverage/1", "lane": lane, "assigned": {"first": first, "last": last},
            "read": {"first": first, "last": last}, "omissions": [], "failures": [], "truncated": False,
            "unresolved": [], "facts": 1}
if behave.startswith("cover-sleep-quota:"):
    open(output, "w").write(json.dumps(fact) + "\n" + json.dumps(coverage) + "\n")
    time.sleep(float(behave.split(":")[1]))
    os.remove(live)
    print("Error: You've hit your usage limit", file=sys.stderr)
    sys.exit(1)
if behave == "hold":
    released = os.path.join(root, "released")
    give_up = time.monotonic() + 300
    while not os.path.exists(released):
        named = collecting()
        if named and len(os.listdir(os.path.join(root, "live"))) >= named:
            open(os.path.join(root, "collected"), "a").write(f"{named}\n")
            open(released, "w").close()
        elif time.monotonic() > give_up:
            open(os.path.join(root, "collected"), "a").write("gave-up\n")
            open(released, "w").close()
        time.sleep(0.05)
else:
    time.sleep(float(behave[6:]) if behave.startswith("sleep:") else 0.2 if behave != "slow" else 1.5)
os.remove(live)
if behave == "usage-limit":
    print("Error: You've hit your usage limit", file=sys.stderr)
    sys.exit(1)
fact = {"schema": "pickup-fact/1", "lane": lane, "kind": "decision", "ref": first, "text": f"decided in {lane}", "status": "claimed"}
facts = [fact]
if behave.startswith("many:"):
    facts = [fact] * int(behave[5:])
if behave.startswith("claims:"):
    facts = [{**fact, "kind": "claim", "text": "the change is complete"}] * int(behave[7:])
if behave == "bad-supersedes":
    facts.append({**fact, "kind": "correction", "ref": last, "text": "corrects an invented turn", "supersedes": ["s9#999"]})
if behave == "bulk":
    facts = [{**fact, "text": "x" * 400} for _ in range(700)]
if behave == "correct":
    facts.append({**fact, "kind": "correction", "ref": last, "text": "the earlier decision was wrong", "supersedes": ["s0#0"]})
coverage = {"schema": "pickup-coverage/1", "lane": lane, "assigned": {"first": first, "last": last},
            "read": {"first": first, "last": last}, "omissions": [], "failures": [], "truncated": False,
            "unresolved": [], "facts": len(facts) + (behave == "miscount")}
with open(output, "w") as out:
    for line in facts:
        out.write(json.dumps(line) + "\n")
    if behave != "invalid":
        out.write(json.dumps(coverage) + "\n")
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
                "pickup-launch-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let _ = fs::remove_dir_all(&root);
        for dir in ["bin", "live", "behave", "unresolved", "state", "cgroups"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        write_executable(&root.join("tapes"), STUB_TAPES);
        write_executable(&root.join("bin/pi"), FAKE_PI);
        write_executable(&root.join("bin/agent-routing"), ROUTE);
        let fixture = Fixture { root };
        fixture.memory_total("16G");
        fixture
    }

    /// Set the slice budget the fixture's runs are admitted against.
    fn memory_total(&self, total: &str) {
        let config = self.root.join("config/agent-delegate");
        fs::create_dir_all(&config).unwrap();
        fs::write(
            config.join("config.json"),
            format!(r#"{{"memory_total":"{total}"}}"#),
        )
        .unwrap();
    }

    /// Make the stub workset hold this many lanes, all in source `s0`.
    fn lane_count(&self, count: usize) {
        fs::write(self.root.join("lane-count"), count.to_string()).unwrap();
    }

    fn behave(&self, lane: &str, behaviour: &str) {
        fs::write(self.root.join("behave").join(lane), behaviour).unwrap();
    }

    fn bundle(&self) -> PathBuf {
        self.root.join("bundle")
    }

    fn pickup(&self, extra: &[&str]) -> Output {
        let mut path = self.root.join("bin").into_os_string();
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap_or_default());
        let state = self.root.join("state");
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(["pickup", "sess-1", "--backend", "pi", "--bundle"])
            .arg(self.bundle())
            .args(extra)
            .env("AGENT_DELEGATE_TAPES", self.root.join("tapes"))
            .env("PATH", path)
            .env("XDG_STATE_HOME", &state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            // An empty cgroup tree charges every live lane its whole floor,
            // whatever the machine's other test runs use.
            .env("AGENT_DELEGATE_CGROUP_ROOT", self.root.join("cgroups"))
            .env("PI_CODING_AGENT_DIR", state.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", state.join("pi/sessions"))
            .output()
            .unwrap()
    }

    fn launched(&self) -> Vec<String> {
        let mut lanes: Vec<String> = fs::read_to_string(self.root.join("launched-lanes"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect();
        lanes.sort();
        lanes
    }

    fn peak(&self) -> usize {
        fs::read_to_string(self.root.join("peak"))
            .unwrap_or_default()
            .lines()
            .map(|line| line.parse::<usize>().unwrap())
            .max()
            .unwrap_or(0)
    }

    fn result(&self, name: &str) -> PathBuf {
        self.bundle().join("pickup").join(name)
    }

    fn coverage(&self) -> Value {
        serde_json::from_slice(&fs::read(self.result("coverage.json")).unwrap()).unwrap()
    }

    fn lines(&self, name: &str) -> Vec<Value> {
        fs::read_to_string(self.result(name))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn lane(&self, id: &str) -> Value {
        self.coverage()["lanes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lane| lane["id"] == id)
            .unwrap()
            .clone()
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

const ALL_LANES: [&str; 4] = ["s0-0", "s0-1", "s0-2", "s1-0"];

#[test]
fn lanes_run_under_the_cap_and_every_fact_is_verified() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--lanes", "2"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.launched(), ALL_LANES);
    assert!(fixture.peak() <= 2, "{} lanes ran at once", fixture.peak());

    let coverage = fixture.coverage();
    assert_eq!(coverage["schema"], "pickup-run/1");
    assert_eq!(coverage["complete"], true);
    assert_eq!(coverage["workset"]["stale"], false);
    for id in ALL_LANES {
        let lane = fixture.lane(id);
        assert_eq!(lane["state"], "covered", "{lane}");
        assert_eq!(lane["attempts"], 1);
        assert_eq!(lane["handles"].as_array().unwrap().len(), 1);
        assert_eq!(lane["counts"]["verified"], 1);
        assert_eq!(lane["coverage"]["schema"], "pickup-coverage/1");
    }
    let verified = fixture.lines("facts.verified.jsonl");
    assert_eq!(verified.len(), 4);
    assert_eq!(verified[0]["locate"]["outcome"], "resolved");
    assert_eq!(verified[0]["locate"]["kind"], "assistant");
    assert!(fixture.lines("facts.unresolved.jsonl").is_empty());
    assert!(fixture.lines("contradictions.jsonl").is_empty());
}

#[test]
fn by_default_up_to_sixteen_lanes_run_at_once() {
    let fixture = Fixture::new();
    fixture.lane_count(20);
    for lane in 0..20 {
        fixture.behave(&format!("s0-{lane}"), "hold");
    }
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.launched().len(), 20);
    let collected = fs::read_to_string(fixture.root.join("collected")).unwrap_or_default();
    assert!(
        !collected.is_empty() && collected.lines().all(|named| named == "16"),
        "pickup first collected from {collected:?} lanes"
    );
    assert_eq!(fixture.peak(), 16, "{} lanes ran at once", fixture.peak());
}

/// A lane the memory budget cannot admit while other lanes run waits for one
/// to finish through a retained queued handle. The rejected behaviour is a
/// pickup that fails queued launches or counts one as a second attempt.
#[test]
fn lanes_past_the_memory_budget_wait_for_a_running_lane() {
    let fixture = Fixture::new();
    fixture.memory_total("3G");
    fixture.lane_count(5);
    for lane in 0..5 {
        fixture.behave(&format!("s0-{lane}"), "hold");
    }
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.launched().len(), 5);
    assert_eq!(fixture.peak(), 3, "{} lanes ran at once", fixture.peak());
    for lane in 0..5 {
        assert_eq!(
            fixture.lane(&format!("s0-{lane}"))["attempts"],
            1,
            "s0-{lane}"
        );
    }
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("queued: memory admission refused"),
        "{}",
        report(&output)
    );
}

#[test]
fn a_failed_lane_is_retried_once_and_a_rerun_launches_only_uncovered_lanes() {
    let fixture = Fixture::new();
    fixture.behave("s0-1", "invalid");
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let failed = fixture.lane("s0-1");
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["attempts"], 2);
    assert_eq!(failed["handles"].as_array().unwrap().len(), 2);
    let failures = failed["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 2);
    assert!(failures[1]
        .as_str()
        .unwrap()
        .contains("not a pickup-coverage/1 record"));
    assert_eq!(fixture.launched(), ["s0-0", "s0-1", "s0-1", "s0-2", "s1-0"]);
    let first_record = fixture.lane("s0-0");
    assert_eq!(first_record["attempts"], 1);

    fs::remove_file(fixture.root.join("launched-lanes")).unwrap();
    fs::remove_file(fixture.root.join("behave/s0-1")).unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.launched(), ["s0-1"]);
    // Skipped lanes keep the record of the runs that produced their facts.
    assert_eq!(fixture.lane("s0-0"), first_record);
    let retried = fixture.lane("s0-1");
    assert_eq!(fixture.lines("facts.verified.jsonl").len(), 4);

    fs::remove_file(fixture.root.join("launched-lanes")).unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert!(fixture.launched().is_empty());
    assert_eq!(fixture.lane("s0-0"), first_record);
    assert_eq!(fixture.lane("s0-1"), retried);
}

#[test]
fn a_usage_limit_stops_launching_and_lets_running_lanes_finish() {
    let fixture = Fixture::new();
    fixture.behave("s0-0", "usage-limit");
    fixture.behave("s0-1", "slow");
    let output = fixture.pickup(&["--lanes", "2"]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    assert_eq!(fixture.launched(), ["s0-0", "s0-1"]);
    let coverage = fixture.coverage();
    assert!(coverage["stop_reason"]
        .as_str()
        .unwrap()
        .contains("usage-limit"));
    assert_eq!(fixture.lane("s0-0")["state"], "failed");
    assert_eq!(fixture.lane("s0-0")["attempts"], 1);
    assert_eq!(
        fixture.lane("s0-0")["failures"],
        serde_json::json!(["usage-limit refusal"])
    );
    assert_eq!(fixture.lane("s0-1")["state"], "covered");
    assert_eq!(fixture.lane("s0-2")["state"], "not-run");
    assert_eq!(fixture.lane("s1-0")["state"], "not-run");
    assert!(String::from_utf8_lossy(&output.stdout).contains("partial"));
}

#[test]
fn unresolved_refs_and_invalid_lines_land_in_the_unresolved_file() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("unresolved/s0#10"), "outside-lane").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let unresolved = fixture.lines("facts.unresolved.jsonl");
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0]["reason"], "outside-lane");
    assert_eq!(unresolved[0]["fact"]["ref"], "s0#10");
    assert_eq!(fixture.lines("facts.verified.jsonl").len(), 3);
    assert_eq!(fixture.lane("s0-1")["counts"]["unresolved"], 1);
}

#[test]
fn a_stale_workset_is_a_partial_result() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("stale"), "").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let coverage = fixture.coverage();
    assert_eq!(coverage["workset"]["stale"], true);
    assert_eq!(coverage["complete"], false);
    assert!(coverage["stop_reason"].as_str().unwrap().contains("stale"));
}

#[test]
fn supersessions_and_corrections_are_contradictions() {
    let fixture = Fixture::new();
    fixture.behave("s0-1", "correct");
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let contradictions = fixture.lines("contradictions.jsonl");
    let kinds: Vec<_> = contradictions
        .iter()
        .map(|found| found["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["supersedes", "correction"]);
    assert_eq!(
        contradictions[0]["refs"],
        serde_json::json!(["s0#19", "s0#0"])
    );
    assert_eq!(
        contradictions[0]["lanes"],
        serde_json::json!(["s0-1", "s0-0"])
    );
    assert_eq!(
        contradictions[1]["refs"],
        serde_json::json!(["s0#19", "s0#0"])
    );
}

#[test]
fn a_dry_run_after_launch_leaves_results_alone() {
    let fixture = Fixture::new();
    assert_eq!(fixture.pickup(&[]).status.code(), Some(0));
    fs::remove_file(fixture.root.join("launched-lanes")).unwrap();
    let output = fixture.pickup(&["--dry-run"]);
    assert!(output.status.success(), "{}", report(&output));
    assert!(fixture.launched().is_empty());
    assert_eq!(fixture.lines("facts.verified.jsonl").len(), 4);
}

#[test]
fn a_miscounted_coverage_record_covers_the_lane_and_records_the_mismatch() {
    let fixture = Fixture::new();
    fixture.behave("s0-2", "miscount");
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let lane = fixture.lane("s0-2");
    assert_eq!(lane["state"], "covered");
    assert_eq!(lane["attempts"], 1);
    assert_eq!(
        lane["count_mismatch"],
        serde_json::json!({"claimed": 2, "counted": 1})
    );
    assert_eq!(fixture.lane("s0-0")["count_mismatch"], Value::Null);
    assert_eq!(fixture.lines("facts.verified.jsonl").len(), 4);
}

#[test]
fn the_reconciliation_lane_runs_after_the_scouts_and_a_rerun_keeps_its_record() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(
        fixture.launched(),
        ["reconcile", "s0-0", "s0-1", "s0-2", "s1-0"]
    );
    assert!(fixture.result("briefs/reconcile.md").exists());
    assert!(fixture.result("machine-facts.jsonl").exists());
    let record = fixture.coverage()["reconcile"].clone();
    assert_eq!(record["state"], "covered", "{record}");
    assert_eq!(record["attempts"], 1);
    assert_eq!(record["handles"].as_array().unwrap().len(), 1);
    assert_eq!(record["counts"]["unmatched"], 4);
    assert_eq!(record["verified"], 4);
    assert_eq!(record["unresolved"], 0);
    assert_eq!(fixture.lines("reconcile.verified.jsonl").len(), 4);
    assert!(String::from_utf8_lossy(&output.stdout).contains("reconcile covered"));

    fs::remove_file(fixture.root.join("launched-lanes")).unwrap();
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert!(fixture.launched().is_empty(), "{:?}", fixture.launched());
    assert_eq!(fixture.coverage()["reconcile"], record);
}

#[test]
fn a_reconciliation_lane_without_an_end_record_is_retried_once_then_failed() {
    let fixture = Fixture::new();
    fixture.behave("reconcile", "noend");
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let record = fixture.coverage()["reconcile"].clone();
    assert_eq!(record["state"], "failed", "{record}");
    assert_eq!(record["attempts"], 2);
    assert_eq!(record["handles"].as_array().unwrap().len(), 2);
    let failures = record["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 2);
    assert!(failures[1].as_str().unwrap().contains("pickup-join-end/1"));
    assert_eq!(
        fixture
            .launched()
            .iter()
            .filter(|lane| *lane == "reconcile")
            .count(),
        2
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("reconciliation lane failed"));
}

#[test]
fn an_oversized_reconciliation_input_skips_the_lane() {
    let fixture = Fixture::new();
    fixture.behave("s0-0", "bulk");
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let record = fixture.coverage()["reconcile"].clone();
    assert_eq!(record["state"], "skipped", "{record}");
    assert!(
        record["skip_reason"]
            .as_str()
            .unwrap()
            .contains("256 KiB cap"),
        "{record}"
    );
    assert!(!fixture.launched().contains(&"reconcile".to_owned()));
}

#[test]
fn a_quota_stop_skips_the_reconciliation_lane() {
    let fixture = Fixture::new();
    fixture.behave("s0-0", "usage-limit");
    let output = fixture.pickup(&["--reconcile", "--lanes", "1"]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let record = fixture.coverage()["reconcile"].clone();
    assert_eq!(record["state"], "skipped", "{record}");
    assert!(record["skip_reason"]
        .as_str()
        .unwrap()
        .contains("usage limit"));
    assert_eq!(fixture.launched(), ["s0-0"]);
}

#[test]
fn a_reconcile_dry_run_writes_the_brief_and_launches_nothing() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--reconcile", "--dry-run"]);
    assert!(output.status.success(), "{}", report(&output));
    let brief = fs::read_to_string(fixture.result("briefs/reconcile.md")).unwrap();
    for required in [
        "Read only these two files:",
        "reconcile-input/facts.jsonl",
        "reconcile-input/machine.jsonl",
        "Write only this file:",
        "reconcile.jsonl",
        "\"schema\":\"pickup-join/1\"",
        "\"schema\":\"pickup-join-end/1\"",
        "reply with one line",
    ] {
        assert!(brief.contains(required), "brief is missing {required:?}");
    }
    assert!(fixture.launched().is_empty());
}

#[test]
fn an_interrupted_pickup_collects_its_live_scout_and_keeps_provenance() {
    let fixture = Fixture::new();
    fixture.lane_count(3);
    fixture.behave("s0-1", "sleep:4");
    let mut path = fixture.root.join("bin").into_os_string();
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let state = fixture.root.join("state");
    let mut first = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args([
            "pickup",
            "sess-1",
            "--backend",
            "pi",
            "--lanes",
            "1",
            "--bundle",
        ])
        .arg(fixture.bundle())
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
        .env("PATH", &path)
        .env("XDG_STATE_HOME", &state)
        .env("PI_CODING_AGENT_DIR", state.join("pi"))
        .env("PI_CODING_AGENT_SESSION_DIR", state.join("pi/sessions"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !fixture.launched().contains(&"s0-1".to_owned()) {
        assert!(std::time::Instant::now() < deadline, "s0-1 never launched");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    first.kill().unwrap();
    first.wait().unwrap();

    let output = fixture.pickup(&["--lanes", "1"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(
        fixture.launched(),
        ["s0-0", "s0-1", "s0-2"],
        "the live scout was relaunched"
    );
    assert!(fixture.peak() <= 1, "{} scouts ran at once", fixture.peak());
    for id in ["s0-0", "s0-1", "s0-2"] {
        let lane = fixture.lane(id);
        assert_eq!(lane["state"], "covered", "{lane}");
        assert_eq!(lane["attempts"], 1, "{lane}");
        assert_eq!(lane["handles"].as_array().unwrap().len(), 1, "{lane}");
    }
}

#[test]
fn an_unresolved_supersedes_ref_keeps_the_fact_out_of_verified_output() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("unresolved/s9#999"), "unknown").unwrap();
    fixture.behave("s0-1", "bad-supersedes");
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let verified = fixture.lines("facts.verified.jsonl");
    assert!(
        verified.iter().all(|fact| fact["kind"] != "correction"),
        "{verified:?}"
    );
    let unresolved = fixture.lines("facts.unresolved.jsonl");
    assert_eq!(unresolved.len(), 1, "{unresolved:?}");
    let reason = unresolved[0]["reason"].as_str().unwrap();
    assert!(
        reason.contains("s9#999") && reason.contains("unknown"),
        "{reason}"
    );
    assert!(fixture.lines("contradictions.jsonl").is_empty());
}

#[test]
fn unreadable_sources_make_the_result_partial() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("unreadable"), "").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let coverage = fixture.coverage();
    assert_eq!(coverage["complete"], false);
    let reason = coverage["stop_reason"].as_str().unwrap();
    assert!(
        reason.contains("s0") && reason.contains("unreadable"),
        "{reason}"
    );
}

#[test]
fn locate_requests_are_batched_under_its_reference_limit() {
    let fixture = Fixture::new();
    fixture.lane_count(1);
    fixture.behave("s0-0", "many:10001");
    fs::write(fixture.root.join("locate-limit"), "10000").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.lines("facts.verified.jsonl").len(), 10001);
    assert_eq!(fixture.lane("s0-0")["counts"]["verified"], 10001);
}

#[test]
fn a_locate_failure_after_launch_still_writes_coverage() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("locate-fail"), "").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    let coverage = fixture.coverage();
    assert_eq!(coverage["complete"], false);
    let reason = coverage["stop_reason"].as_str().unwrap();
    assert!(
        reason.contains("locate could not read the workset"),
        "{reason}"
    );
    assert_eq!(fixture.lane("s0-0")["state"], "covered");
}

#[test]
fn opencode_is_refused_before_any_work() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["pickup", "sess-1", "--backend", "opencode", "--bundle"])
        .arg(fixture.bundle())
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
        .env("XDG_STATE_HOME", fixture.root.join("state"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("opencode"), "{stderr}");
    assert!(stderr.contains("sandbox"), "{stderr}");
    assert!(!fixture.bundle().exists(), "work began before the refusal");
    assert!(!fixture.root.join("locate-calls").exists());
}

#[test]
fn a_lane_whose_refs_mostly_do_not_resolve_is_relaunched_once() {
    let fixture = Fixture::new();
    fixture.lane_count(2);
    fs::write(fixture.root.join("unresolved/s0#10"), "unknown").unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert_eq!(fixture.launched(), ["s0-0", "s0-1", "s0-1"]);
    let lane = fixture.lane("s0-1");
    assert_eq!(lane["attempts"], 2, "{lane}");
    let failures = lane["failures"].as_array().unwrap();
    assert!(
        failures[0]
            .as_str()
            .unwrap()
            .contains("1 of 1 facts did not resolve"),
        "{lane}"
    );

    fs::remove_file(fixture.root.join("launched-lanes")).unwrap();
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert!(
        fixture.launched().is_empty(),
        "the retry is spent: {:?}",
        fixture.launched()
    );
}

fn spawn_pickup(fixture: &Fixture, extra: &[&str]) -> std::process::Child {
    let mut path = fixture.root.join("bin").into_os_string();
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let state = fixture.root.join("state");
    Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["pickup", "sess-1", "--backend", "pi", "--bundle"])
        .arg(fixture.bundle())
        .args(extra)
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
        .env("PATH", &path)
        .env("XDG_STATE_HOME", &state)
        .env("PI_CODING_AGENT_DIR", state.join("pi"))
        .env("PI_CODING_AGENT_SESSION_DIR", state.join("pi/sessions"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ready() {
        assert!(
            std::time::Instant::now() < deadline,
            "{what} never happened"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// The facts file the reconciliation brief names, and its SHA-256.
fn reconcile_input_digest(fixture: &Fixture) -> String {
    use sha2::{Digest, Sha256};
    let brief = fs::read_to_string(fixture.result("briefs/reconcile.md")).unwrap();
    let start = brief.find("- Read only these two files: `").unwrap() + 30;
    let path = &brief[start..start + brief[start..].find('`').unwrap()];
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

/// Rewrite lane `id`'s output so its one fact says something else, keeping it
/// valid, which changes the verified facts the next pickup reads.
fn reword_lane(fixture: &Fixture, id: &str, text: &str) {
    let path = fixture.result(&format!("facts/{id}.jsonl"));
    let body = fs::read_to_string(&path).unwrap();
    let mut lines: Vec<Value> = body
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines[0]["text"] = text.into();
    let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
    fs::write(&path, body).unwrap();
}

#[test]
fn a_live_reconcile_writer_over_stale_inputs_is_cancelled_before_a_new_one() {
    let fixture = Fixture::new();
    fixture.lane_count(1);
    fixture.behave("reconcile", "sleep:5");
    let mut first = spawn_pickup(&fixture, &["--reconcile"]);
    wait_for("the reconcile launch", || {
        fixture.launched().contains(&"reconcile".to_owned())
    });
    first.kill().unwrap();
    first.wait().unwrap();

    reword_lane(&fixture, "s0-0", "decided differently");
    fs::remove_file(fixture.root.join("behave/reconcile")).unwrap();
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    // Give an uncancelled stale writer time to finish and overwrite.
    std::thread::sleep(std::time::Duration::from_secs(6));
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let joins = fixture.lines("reconcile.verified.jsonl");
    let current = format!("read {}", reconcile_input_digest(&fixture));
    assert!(
        joins.iter().all(|join| join["note"] == current.as_str()),
        "a join read from stale inputs was kept: {joins:?}"
    );
}

#[test]
fn a_covered_lane_still_running_is_collected_and_its_refusal_stops_launching() {
    let fixture = Fixture::new();
    fixture.lane_count(3);
    fixture.behave("s0-0", "cover-sleep-quota:4");
    let mut first = spawn_pickup(&fixture, &["--lanes", "1"]);
    wait_for("s0-0's valid output", || {
        fs::read_to_string(fixture.result("facts/s0-0.jsonl"))
            .is_ok_and(|body| body.contains("pickup-coverage/1"))
    });
    first.kill().unwrap();
    first.wait().unwrap();

    let output = fixture.pickup(&["--lanes", "1"]);
    assert_eq!(output.status.code(), Some(2), "{}", report(&output));
    assert_eq!(
        fixture.launched(),
        ["s0-0"],
        "a lane launched beside the live scout"
    );
    let reason = fixture.coverage()["stop_reason"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(reason.contains("usage-limit"), "{reason}");
}

#[test]
fn joins_from_older_inputs_are_withdrawn_when_a_refresh_is_skipped_or_fails() {
    for refresh in ["oversized", "failed"] {
        let fixture = Fixture::new();
        fixture.lane_count(2);
        let output = fixture.pickup(&["--reconcile"]);
        assert_eq!(output.status.code(), Some(0), "{}", report(&output));
        assert!(fixture.result("reconcile.verified.jsonl").exists());

        if refresh == "oversized" {
            fixture.behave("s0-1", "bulk");
            fs::remove_file(fixture.result("facts/s0-1.jsonl")).unwrap();
        } else {
            reword_lane(&fixture, "s0-0", "decided differently");
            fixture.behave("reconcile", "noend");
        }
        let output = fixture.pickup(&["--reconcile"]);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            !fixture.result("reconcile.verified.jsonl").exists(),
            "{refresh}: stale joins are still advertised"
        );
        assert!(
            !stdout.contains("reconcile.verified.jsonl"),
            "{refresh}: {stdout}"
        );
        assert!(
            stdout.contains("reconcile joins: none current"),
            "{refresh}: {stdout}"
        );
        assert_eq!(fixture.coverage()["reconcile"]["verified"], 0, "{refresh}");
    }
}

#[test]
fn lane_progress_is_printed_as_lanes_launch_and_finish() {
    let fixture = Fixture::new();
    fixture.lane_count(1);
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    for required in [
        "pickup: lane s0-0 attempt 1 launched",
        "pickup: lane s0-0 attempt 1 covered, 1 facts",
        "pickup: verifying",
        "pickup: verified 1 facts, 0 unresolved",
        "pickup: reconcile attempt 1 launched",
        "pickup: reconcile covered, 1 joins",
    ] {
        assert!(
            stderr.contains(required),
            "stderr is missing {required:?}:\n{stderr}"
        );
    }
}

#[test]
fn reread_refs_are_split_by_kind_under_the_locate_limit_and_the_printed_commands_run() {
    let fixture = Fixture::new();
    fixture.lane_count(2);
    fixture.behave("s0-1", "claims:10001");
    let bundle = fixture.root.join("it's a bundle");
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["pickup", "sess-1", "--backend", "pi", "--bundle"])
        .arg(&bundle)
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
        .env("PATH", {
            let mut path = fixture.root.join("bin").into_os_string();
            path.push(":");
            path.push(std::env::var_os("PATH").unwrap_or_default());
            path
        })
        .env("XDG_STATE_HOME", fixture.root.join("state"))
        .env("PI_CODING_AGENT_DIR", fixture.root.join("state/pi"))
        .env(
            "PI_CODING_AGENT_SESSION_DIR",
            fixture.root.join("state/pi/sessions"),
        )
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    let reread = bundle.join("pickup/reread");
    let mut files: Vec<String> = fs::read_dir(&reread)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(
        files,
        ["claim-1.jsonl", "claim-2.jsonl"],
        "decisions are not reread"
    );
    for file in &files {
        let lines = fs::read_to_string(reread.join(file))
            .unwrap()
            .lines()
            .count();
        assert!(lines <= 10_000, "{file} holds {lines} refs");
        let first: Value = serde_json::from_str(
            fs::read_to_string(reread.join(file))
                .unwrap()
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(first["lane"], "s0-1");
        assert_eq!(first["ref"], "s0#10");
    }

    // The printed commands run as printed against a tapes on PATH.
    write_executable(&fixture.root.join("bin/tapes"), STUB_TAPES);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let commands: Vec<&str> = stdout
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("tapes locate"))
        .collect();
    assert_eq!(commands.len(), 2, "{stdout}");
    assert!(stdout.contains("claim (10001 refs"), "{stdout}");
    for command in commands {
        let status = Command::new("bash")
            .args(["-c", command])
            .env("PATH", {
                let mut path = fixture.root.join("bin").into_os_string();
                path.push(":");
                path.push(std::env::var_os("PATH").unwrap_or_default());
                path
            })
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "{command}");
    }
    // The stub on PATH logs beside itself.
    let calls = fs::read_to_string(fixture.root.join("bin/locate-calls")).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.contains("it's a bundle/pickup/reread/claim-1.jsonl"),
        "{calls}"
    );
}

#[test]
fn a_second_pickup_on_a_bundle_in_use_is_refused() {
    let fixture = Fixture::new();
    fixture.lane_count(1);
    fixture.behave("s0-0", "sleep:4");
    let mut first = spawn_pickup(&fixture, &[]);
    wait_for("the first launch", || {
        fixture.launched().contains(&"s0-0".to_owned())
    });
    let output = fixture.pickup(&[]);
    first.wait().unwrap();
    assert_eq!(output.status.code(), Some(1), "{}", report(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("another pickup is using"),
        "{}",
        report(&output)
    );
    assert_eq!(fixture.launched(), ["s0-0"]);
}

#[test]
fn joins_read_from_older_inputs_are_not_advertised_by_a_pickup_that_does_not_reconcile() {
    let fixture = Fixture::new();
    fixture.lane_count(1);
    let output = fixture.pickup(&["--reconcile"]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert!(fixture.result("reconcile.verified.jsonl").exists());

    reword_lane(&fixture, "s0-0", "decided differently");
    let output = fixture.pickup(&[]);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));
    assert!(
        !fixture.result("reconcile.verified.jsonl").exists(),
        "joins read from the older facts are still kept"
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("reconcile.verified.jsonl"));
}
