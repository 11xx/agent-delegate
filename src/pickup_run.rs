//! Launch a pickup plan's lanes, validate what each scout wrote, and verify
//! every cited reference with `tapes locate`.
//!
//! Lanes run as ordinary `agent-delegate run` dispatches of the current
//! executable and are collected with `wait-any`, so routing, memory scopes,
//! events and Arc ceremonies are the ones every run gets. Results land in
//! `DIR/pickup/`: `facts.verified.jsonl`, `facts.unresolved.jsonl`,
//! `contradictions.jsonl` and `coverage.json` (`pickup-run/1`).

use crate::arc::terminal_backend_reason;
use crate::pickup::{tapes_program, Plan, PlanLane, SCOUT_PROFILE};
use crate::pickup_facts::{validate_lane_output, Fact, FactKind, LaneOutcome, LaneSpec, RefRange};
use anyhow::{bail, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::Command;

pub const RUN_SCHEMA: &str = "pickup-run/1";
pub const CONTRADICTION_SCHEMA: &str = "pickup-contradiction/1";
/// The events consumer pickup collects its lanes under, apart from a caller's
/// own `wait-any`.
pub const COLLECT_CONSUMER: &str = "pickup";
/// A failed lane is launched once more as a fresh run, never resumed.
pub const MAX_ATTEMPTS: u32 = 2;
pub const DEFAULT_LANES: usize = 6;
/// Exit status of a partial pickup: a lane not covered, a quota stop or a
/// stale workset.
pub const PARTIAL_EXIT: i32 = 2;

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    pub backend: String,
    pub lanes: usize,
    pub arc: bool,
    pub change: Option<String>,
    pub journal: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LaneState {
    Covered,
    Failed,
    NotRun,
}

#[derive(Debug)]
struct LaneRun {
    state: LaneState,
    attempts: u32,
    handles: Vec<String>,
    /// Why each failed attempt failed, in attempt order.
    failures: Vec<String>,
    outcome: Option<LaneOutcome>,
}

#[derive(Debug)]
pub struct PickupSummary {
    pub exit_code: i32,
    pub line: String,
}

fn lane_spec(lane: &PlanLane) -> LaneSpec {
    LaneSpec {
        id: lane.id.clone(),
        source: lane.source.clone(),
        assigned: RefRange {
            first: lane.assigned.first.clone(),
            last: lane.assigned.last.clone(),
        },
    }
}

fn is_covered(outcome: &LaneOutcome) -> bool {
    matches!(outcome, LaneOutcome::Covered { .. })
}

/// Run every lane whose output is not covered, then verify and write results.
pub fn launch(plan: &Plan, options: &LaunchOptions) -> Result<PickupSummary> {
    if options.lanes == 0 {
        bail!("--lanes must be at least 1");
    }
    if options.arc && !inside_git_work_tree(&plan.bundle) {
        bail!(
            "--arc records each lane's run in the bundle's repository, and {} is not inside one",
            plan.bundle.display()
        );
    }
    let exe = std::env::current_exe().context("locate the agent-delegate executable")?;
    let previous = previous_records(&plan.bundle);
    let mut runs: Vec<LaneRun> = plan
        .lanes
        .iter()
        .map(|lane| {
            let outcome = validate_lane_output(&lane.output, &lane_spec(lane));
            if !is_covered(&outcome) {
                return LaneRun {
                    state: LaneState::NotRun,
                    attempts: 0,
                    handles: Vec::new(),
                    failures: Vec::new(),
                    outcome: None,
                };
            }
            // A lane skipped as covered keeps the record of the runs that
            // produced its output.
            let record = previous.get(&lane.id);
            let field = |name: &str| record.map(|record| record[name].clone());
            LaneRun {
                state: LaneState::Covered,
                attempts: field("attempts")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0) as u32,
                handles: field("handles")
                    .and_then(|value| serde_json::from_value(value).ok())
                    .unwrap_or_default(),
                failures: field("failures")
                    .and_then(|value| serde_json::from_value(value).ok())
                    .unwrap_or_default(),
                outcome: Some(outcome),
            }
        })
        .collect();
    let mut queue: VecDeque<usize> = (0..runs.len())
        .filter(|&index| runs[index].state != LaneState::Covered)
        .collect();
    let mut live: Vec<(String, usize)> = Vec::new();
    let mut stop: Option<String> = None;

    loop {
        while stop.is_none() && live.len() < options.lanes {
            let Some(index) = queue.pop_front() else {
                break;
            };
            let lane = &plan.lanes[index];
            let run = &mut runs[index];
            run.attempts += 1;
            match start_lane(&exe, plan, lane, options) {
                Ok(handle) => {
                    run.handles.push(handle.clone());
                    live.push((handle, index));
                }
                Err(error) => {
                    run.state = LaneState::Failed;
                    run.failures.push(format!("launch failed: {error:#}"));
                    stop = Some(format!("launching lane {} failed", lane.id));
                }
            }
        }
        if live.is_empty() {
            break;
        }
        let handles: Vec<&str> = live.iter().map(|(handle, _)| handle.as_str()).collect();
        let (handle, reason) = wait_any(&exe, &handles)?;
        let position = live
            .iter()
            .position(|(live_handle, _)| *live_handle == handle)
            .with_context(|| format!("wait-any returned {handle}, which pickup did not launch"))?;
        let (_, index) = live.remove(position);
        let lane = &plan.lanes[index];
        let run = &mut runs[index];
        if reason.as_deref().and_then(terminal_backend_reason) == Some("usage-limit") {
            run.state = LaneState::Failed;
            run.failures.push("usage-limit refusal".to_owned());
            stop.get_or_insert_with(|| format!("usage-limit refusal on lane {}", lane.id));
            continue;
        }
        let outcome = validate_lane_output(&lane.output, &lane_spec(lane));
        if is_covered(&outcome) {
            run.state = LaneState::Covered;
            run.outcome = Some(outcome);
        } else {
            if let LaneOutcome::Failed { reason, .. } = &outcome {
                run.failures.push(reason.clone());
            }
            if run.attempts < MAX_ATTEMPTS && stop.is_none() {
                queue.push_back(index);
            } else {
                run.state = LaneState::Failed;
                run.outcome = Some(outcome);
            }
        }
    }

    finish(plan, options, &runs, stop)
}

/// The lane records of the bundle's last `coverage.json`, by lane id.
fn previous_records(bundle: &Path) -> HashMap<String, Value> {
    let Ok(bytes) = fs::read(bundle.join("pickup/coverage.json")) else {
        return HashMap::new();
    };
    let Ok(report) = serde_json::from_slice::<Value>(&bytes) else {
        return HashMap::new();
    };
    report["lanes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|lane| Some((lane["id"].as_str()?.to_owned(), lane.clone())))
        .collect()
}

fn inside_git_work_tree(dir: &Path) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--is-inside-work-tree"])
        .output()
        .is_ok_and(|output| output.status.success())
}

/// The scout's access. Codex's read-only OS sandbox would block the lane's
/// one write, so a Codex scout gets workspace-write over its working
/// directory, the bundle; on Claude and Pi read-only is an instruction and
/// the brief already names the one file to write.
fn lane_sandbox(backend: &str) -> &'static str {
    if backend == "codex" {
        "workspace-write"
    } else {
        "read-only"
    }
}

/// The `agent-delegate` arguments that launch one lane.
fn lane_run_args(plan: &Plan, lane: &PlanLane, options: &LaunchOptions) -> Vec<OsString> {
    let mut args: Vec<OsString> = [
        "run",
        "--profile",
        SCOUT_PROFILE,
        "--backend",
        &options.backend,
        "--sandbox",
        lane_sandbox(&options.backend),
        "--label",
        &format!("pickup-{}", lane.id),
    ]
    .into_iter()
    .map(OsString::from)
    .collect();
    args.extend([
        "--brief".into(),
        lane.brief.clone().into(),
        "--repo".into(),
        plan.bundle.clone().into(),
    ]);
    if options.arc {
        args.push("--arc".into());
        if let Some(change) = &options.change {
            args.extend(["--change".into(), change.into()]);
        }
        if let Some(journal) = &options.journal {
            args.extend(["--journal".into(), journal.into()]);
        }
    }
    args
}

fn start_lane(exe: &Path, plan: &Plan, lane: &PlanLane, options: &LaunchOptions) -> Result<String> {
    remove_if_present(&lane.output)?;
    let mut command = Command::new(exe);
    command.args(lane_run_args(plan, lane, options));
    let output = command.output().context("start agent-delegate run")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() {
        bail!(
            "agent-delegate run exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .map(|handle| handle.trim().to_owned())
        .context("agent-delegate run printed no handle")
}

fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(error).with_context(|| format!("remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// Collect whichever of `handles` finishes next: its handle and exit reason.
fn wait_any(exe: &Path, handles: &[&str]) -> Result<(String, Option<String>)> {
    let mut command = Command::new(exe);
    command.args(["wait-any", "--json", "--consumer", COLLECT_CONSUMER]);
    for handle in handles {
        command.args(["--run", handle]);
    }
    let output = command.output().context("run agent-delegate wait-any")?;
    let collected: Value = serde_json::from_slice(&output.stdout).with_context(|| {
        format!(
            "wait-any printed no result: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
    })?;
    let handle = collected["handle"]
        .as_str()
        .context("wait-any result has no handle")?
        .to_owned();
    Ok((handle, collected["reason"].as_str().map(str::to_owned)))
}

struct Located {
    stale: bool,
    sources: Value,
    /// Locate's entry for each refs-file line, by one-based line number.
    references: HashMap<u64, Value>,
}

fn locate(bundle: &Path, refs: Option<&Path>) -> Result<Located> {
    let program = tapes_program();
    let mut command = Command::new(&program);
    command
        .arg("locate")
        .arg("--workset")
        .arg(bundle)
        .arg("--json");
    if let Some(refs) = refs {
        command.arg("--refs").arg(refs);
    }
    let output = command
        .output()
        .with_context(|| format!("run {program:?} locate"))?;
    if !output.status.success() {
        bail!(
            "tapes locate failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let report: Value =
        serde_json::from_slice(&output.stdout).context("parse tapes locate output")?;
    if report["schema"] != "tapes-locate/1" {
        bail!(
            "tapes locate reported schema {}; pickup reads tapes-locate/1",
            report["schema"]
        );
    }
    let references = report["references"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| Some((entry["line"].as_u64()?, entry.clone())))
        .collect();
    Ok(Located {
        stale: report["stale"].as_bool().unwrap_or(false),
        sources: report["sources"].clone(),
        references,
    })
}

#[derive(Default, Serialize)]
struct Counts {
    valid: usize,
    invalid: usize,
    verified: usize,
    unresolved: usize,
}

fn finish(
    plan: &Plan,
    options: &LaunchOptions,
    runs: &[LaneRun],
    mut stop: Option<String>,
) -> Result<PickupSummary> {
    let dir = plan.bundle.join("pickup");
    let mut counts: Vec<Counts> = runs.iter().map(|_| Counts::default()).collect();
    let mut unresolved: Vec<Value> = Vec::new();
    let mut cited: Vec<(usize, &Fact)> = Vec::new();
    for (index, run) in runs.iter().enumerate() {
        let Some(LaneOutcome::Covered { facts, invalid, .. }) = &run.outcome else {
            continue;
        };
        counts[index].valid = facts.len();
        counts[index].invalid = invalid.len();
        for line in invalid {
            unresolved.push(json!({
                "lane": plan.lanes[index].id,
                "line": line.line,
                "reason": line.reason,
            }));
        }
        cited.extend(facts.iter().map(|fact| (index, fact)));
    }

    let refs_path = dir.join("refs.jsonl");
    let refs: String = cited
        .iter()
        .map(|(_, fact)| format!("{}\n", json!({"ref": fact.reference, "lane": fact.lane})))
        .collect();
    fs::write(&refs_path, &refs).with_context(|| format!("write {}", refs_path.display()))?;
    let located = locate(
        &plan.bundle,
        (!cited.is_empty()).then_some(refs_path.as_path()),
    )?;
    if located.stale {
        stop.get_or_insert_with(|| "the workset is stale: a new workset is needed".to_owned());
    }

    let mut verified: Vec<(&Fact, Value)> = Vec::new();
    for (position, (index, fact)) in cited.iter().enumerate() {
        let entry = located.references.get(&(position as u64 + 1));
        let outcome = entry
            .and_then(|entry| entry["outcome"].as_str())
            .unwrap_or("missing from locate");
        if outcome == "resolved" {
            let entry = entry.expect("a resolved outcome has an entry");
            counts[*index].verified += 1;
            verified.push((
                fact,
                json!({"outcome": outcome, "kind": entry["kind"], "lane": entry["lane"], "ts": entry["ts"]}),
            ));
        } else {
            counts[*index].unresolved += 1;
            unresolved.push(json!({
                "lane": fact.lane,
                "reason": outcome,
                "fact": fact,
            }));
        }
    }

    let verified_lines: Vec<Value> = verified
        .iter()
        .map(|(fact, located)| {
            let mut value = serde_json::to_value(fact).expect("a fact serializes");
            value["locate"] = located.clone();
            value
        })
        .collect();
    let facts: Vec<&Fact> = verified.iter().map(|(fact, _)| *fact).collect();
    let contradictions = contradictions(&facts);
    write_lines(&dir.join("facts.verified.jsonl"), &verified_lines)?;
    write_lines(&dir.join("facts.unresolved.jsonl"), &unresolved)?;
    write_lines(&dir.join("contradictions.jsonl"), &contradictions)?;

    let covered = runs
        .iter()
        .filter(|run| run.state == LaneState::Covered)
        .count();
    let complete = covered == runs.len() && stop.is_none();
    let lanes: Vec<Value> = plan
        .lanes
        .iter()
        .zip(runs)
        .zip(&counts)
        .map(|((lane, run), counts)| {
            let (coverage, count_mismatch) = match &run.outcome {
                Some(LaneOutcome::Covered {
                    coverage,
                    count_mismatch,
                    ..
                }) => (Some(coverage), *count_mismatch),
                _ => (None, None),
            };
            json!({
                "id": lane.id,
                "source": lane.source,
                "state": run.state,
                "attempts": run.attempts,
                "handles": run.handles,
                "failures": run.failures,
                "coverage": coverage,
                "count_mismatch": count_mismatch,
                "counts": counts,
            })
        })
        .collect();
    let report = json!({
        "schema": RUN_SCHEMA,
        "session": plan.session,
        "bundle": plan.bundle,
        "backend": options.backend,
        "complete": complete,
        "stop_reason": stop,
        "workset": {
            "root": plan.workset.root,
            "stale": located.stale,
            "sources": located.sources,
        },
        "lanes": lanes,
    });
    let coverage_path = dir.join("coverage.json");
    fs::write(
        &coverage_path,
        serde_json::to_string_pretty(&report)? + "\n",
    )
    .with_context(|| format!("write {}", coverage_path.display()))?;

    let mut line = format!(
        "pickup: {covered}/{} lanes covered, {} verified and {} unresolved facts, {} contradictions; {}",
        runs.len(),
        verified_lines.len(),
        unresolved.len(),
        contradictions.len(),
        coverage_path.display()
    );
    if !complete {
        let reason = stop.unwrap_or_else(|| "not every lane is covered".to_owned());
        line.push_str(&format!(" (partial: {reason})"));
    }
    Ok(PickupSummary {
        exit_code: if complete { 0 } else { PARTIAL_EXIT },
        line,
    })
}

fn write_lines(path: &Path, lines: &[Value]) -> Result<()> {
    let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
    fs::write(path, body).with_context(|| format!("write {}", path.display()))
}

/// Mechanical contradictions among verified facts: each pair where one fact
/// supersedes a ref another cites, and each correction.
pub fn contradictions(facts: &[&Fact]) -> Vec<Value> {
    let mut found = Vec::new();
    for fact in facts {
        for superseded in fact.supersedes.iter().flatten() {
            for other in facts.iter().filter(|other| other.reference == *superseded) {
                found.push(json!({
                    "schema": CONTRADICTION_SCHEMA,
                    "kind": "supersedes",
                    "refs": [fact.reference, other.reference],
                    "lanes": [fact.lane, other.lane],
                }));
            }
        }
        if fact.kind == FactKind::Correction {
            let mut refs = vec![fact.reference.clone()];
            refs.extend(fact.supersedes.iter().flatten().cloned());
            found.push(json!({
                "schema": CONTRADICTION_SCHEMA,
                "kind": "correction",
                "refs": refs,
                "lanes": [fact.lane],
            }));
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pickup::{PlanRange, PlanWorkset, PLAN_SCHEMA};

    fn plan() -> Plan {
        Plan {
            schema: PLAN_SCHEMA,
            session: "sess-1".into(),
            bundle: "/bundle".into(),
            workset: PlanWorkset {
                schema: "tapes-workset/1".into(),
                root: "sess-1".into(),
                file: "/bundle/workset.json".into(),
            },
            lanes: vec![PlanLane {
                id: "s0-0".into(),
                source: "s0".into(),
                assigned: PlanRange {
                    first: "s0#0".into(),
                    last: "s0#9".into(),
                },
                lane_file: "/bundle/lanes/s0-0.md".into(),
                brief: "/bundle/pickup/briefs/s0-0.md".into(),
                output: "/bundle/pickup/facts/s0-0.jsonl".into(),
                route_profile: SCOUT_PROFILE,
            }],
        }
    }

    fn args_for(backend: &str) -> Vec<String> {
        let plan = plan();
        let options = LaunchOptions {
            backend: backend.into(),
            lanes: 1,
            arc: false,
            change: None,
            journal: None,
        };
        lane_run_args(&plan, &plan.lanes[0], &options)
            .into_iter()
            .map(|arg| arg.into_string().unwrap())
            .collect()
    }

    #[test]
    fn codex_scouts_write_inside_the_bundle_and_others_are_read_only() {
        for (backend, sandbox) in [
            ("codex", "workspace-write"),
            ("claude", "read-only"),
            ("pi", "read-only"),
            ("opencode", "read-only"),
        ] {
            assert_eq!(
                args_for(backend),
                [
                    "run",
                    "--profile",
                    "explore",
                    "--backend",
                    backend,
                    "--sandbox",
                    sandbox,
                    "--label",
                    "pickup-s0-0",
                    "--brief",
                    "/bundle/pickup/briefs/s0-0.md",
                    "--repo",
                    "/bundle",
                ],
                "{backend}"
            );
        }
    }
}
