//! Launch a pickup plan's lanes, validate what each scout wrote, and verify
//! every cited reference with `tapes locate`.
//!
//! Lanes run as ordinary `agent-delegate run` dispatches of the current
//! executable and are collected with `wait-any`, so routing, memory scopes,
//! events and Arc ceremonies are the ones every run gets. Results land in
//! `DIR/pickup/`: `facts.verified.jsonl`, `facts.unresolved.jsonl`,
//! `contradictions.jsonl` and `coverage.json` (`pickup-run/1`). With
//! `--reconcile`, one more lane joins the verified facts to the machine facts
//! (`pickup_reconcile`).

use crate::arc::terminal_backend_reason;
use crate::pickup::{tapes_program, Plan, PlanLane, SCOUT_PROFILE};
use crate::pickup_facts::{validate_lane_output, Fact, FactKind, LaneOutcome, LaneSpec, RefRange};
use crate::pickup_io::{read_bounded, sha256_bounded, ReadRefusal};
use crate::pickup_reconcile::{
    input_len, relation_counts, validate_reconcile_output, write_compact_inputs, JoinTargets,
    ReconcileOutcome, ReconcilePaths, INPUT_CAP_BYTES, LANE_ID as RECONCILE_LANE,
};
use crate::store::{ExitRecord, RunMode, RunStore};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const RUN_SCHEMA: &str = "pickup-run/1";
pub const RUN_STATE_SCHEMA: &str = "pickup-run-state/1";
pub const CONTRADICTION_SCHEMA: &str = "pickup-contradiction/1";
/// The prefix of the events consumer each pickup collects its lanes under,
/// apart from a caller's own `wait-any`.
pub const COLLECT_CONSUMER: &str = "pickup";

/// This pickup's own consumer. An interrupted pickup's orphaned `wait-any`
/// may still acknowledge runs under its consumer; a rerun must not wait for
/// events already acknowledged there.
fn collect_consumer() -> &'static str {
    static CONSUMER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    CONSUMER.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        format!("{COLLECT_CONSUMER}-{}-{nanos}", std::process::id())
    })
}
/// A failed lane is launched once more as a fresh run, never resumed.
pub const MAX_ATTEMPTS: u32 = 2;
/// Most lanes running at once unless `--lanes` says otherwise. Scouts are
/// cheap and read-only, so a pickup with fewer lanes runs them all at once.
pub const DEFAULT_LANES: usize = 16;
/// Each lane's `--memory-max`. Scout lanes usually peak below half a GiB,
/// and sixteen at this limit ask for 16 GiB of the slice budget.
pub const LANE_MEMORY_MAX: &str = "1G";
/// Exit status of a partial pickup: a lane not covered, a quota stop, a
/// failed verification or a stale, changed or unreadable source.
pub const PARTIAL_EXIT: i32 = 2;
/// References sent to one `tapes locate`, well under its limit of 100,000.
pub const LOCATE_BATCH_REFS: usize = 10_000;
/// A covered lane with more than this share of its facts unresolved is
/// launched once more, fresh, within the attempt limit.
pub const UNRESOLVED_RETRY_SHARE: f64 = 0.5;
/// Largest run-state or coverage file read back.
const STATE_CAP_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    pub backend: String,
    pub lanes: usize,
    pub arc: bool,
    pub change: Option<String>,
    pub journal: Option<String>,
    /// Launch the reconciliation lane once the scout lanes are verified.
    pub reconcile: bool,
}

/// Print one progress line on stderr, with the time since the pickup began.
fn progress(message: impl std::fmt::Display) {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let elapsed = START.get_or_init(std::time::Instant::now).elapsed();
    eprintln!("pickup: {message} ({:.1}s)", elapsed.as_secs_f64());
}

/// Refuse a backend no pickup lane can run on.
pub fn check_backend(backend: &str) -> Result<()> {
    if backend == "opencode" {
        bail!(
            "pickup cannot run lanes on opencode: no routing profile serves it, and run refuses --sandbox for it, so a scout could not be held to its read-only brief"
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LaneState {
    Covered,
    Failed,
    NotRun,
}

/// The runs behind a lane, across every pickup of its bundle.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RunHistory {
    #[serde(default)]
    attempts: u32,
    #[serde(default)]
    handles: Vec<String>,
    /// Why each failed attempt failed, in attempt order.
    #[serde(default)]
    failures: Vec<String>,
    /// The latest handle whose terminal outcome this pickup collected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collected: Option<String>,
    /// The dispatch identity retained before its launcher starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    launching: Option<LaunchIntent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LaunchIntent {
    label: String,
    backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inputs: Option<InputDigests>,
}

impl LaunchIntent {
    fn new(lane: &str, backend: &str, inputs: Option<InputDigests>) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        let serial = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            label: format!("pickup-{lane}-{}-{nanos:x}-{serial:x}", std::process::id()),
            backend: backend.to_owned(),
            inputs,
        }
    }
}

/// The SHA-256 of the reconciliation lane's compact inputs, as it read them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct InputDigests {
    verified_sha256: String,
    machine_sha256: String,
}

impl InputDigests {
    fn of(paths: &ReconcilePaths) -> Result<Self> {
        let digest = |path: &Path| match sha256_bounded(path, INPUT_CAP_BYTES) {
            Ok(digest) => Ok(digest),
            Err(ReadRefusal::Missing) => Ok(String::new()),
            Err(refusal) => Err(anyhow::anyhow!("{} {refusal}", path.display())),
        };
        Ok(InputDigests {
            verified_sha256: digest(&paths.input_facts)?,
            machine_sha256: digest(&paths.input_machine)?,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ReconcileHistory {
    #[serde(flatten)]
    runs: RunHistory,
    /// The inputs each launched run read, by handle.
    #[serde(default)]
    launch_inputs: BTreeMap<String, InputDigests>,
    /// The run whose output `reconcile.jsonl` holds.
    #[serde(default)]
    output_run: Option<String>,
}

impl ReconcileHistory {
    /// The inputs the current output was read from.
    fn output_inputs(&self) -> Option<&InputDigests> {
        self.launch_inputs.get(self.output_run.as_ref()?)
    }
}

/// `DIR/pickup/run-state.json`: written whenever a lane launches or
/// finishes, so an interrupted pickup's rerun knows its live runs and the
/// runs behind every output.
#[derive(Debug, Default, Serialize, Deserialize)]
struct RunState {
    #[serde(default)]
    lanes: BTreeMap<String, RunHistory>,
    #[serde(default)]
    reconcile: Option<ReconcileHistory>,
}

struct StateFile {
    path: PathBuf,
    state: RunState,
}

impl StateFile {
    /// The bundle's run state, or what its last `coverage.json` recorded.
    fn load(bundle: &Path) -> Result<Self> {
        let path = bundle.join("pickup/run-state.json");
        let read = |path: &Path| -> Result<Option<Value>> {
            let bytes = match read_bounded(path, STATE_CAP_BYTES) {
                Ok(bytes) => bytes,
                Err(ReadRefusal::Missing) => return Ok(None),
                Err(refusal) => bail!("{} {refusal}", path.display()),
            };
            serde_json::from_slice(&bytes)
                .map(Some)
                .with_context(|| format!("parse {}", path.display()))
        };
        let state = match read(&path)? {
            Some(value) => serde_json::from_value(value)
                .with_context(|| format!("read pickup history {}", path.display()))?,
            None => {
                let report = read(&bundle.join("pickup/coverage.json"))?.unwrap_or(Value::Null);
                RunState {
                    lanes: report["lanes"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|lane| {
                            Some((
                                lane["id"].as_str()?.to_owned(),
                                serde_json::from_value(lane.clone()).ok()?,
                            ))
                        })
                        .collect(),
                    reconcile: serde_json::from_value(report["reconcile"].clone()).ok(),
                }
            }
        };
        Ok(StateFile { path, state })
    }

    fn save(&self) -> Result<()> {
        let mut value = serde_json::to_value(&self.state)?;
        value["schema"] = RUN_STATE_SCHEMA.into();
        let temporary = self.path.with_extension("json.tmp");
        fs::write(&temporary, serde_json::to_string_pretty(&value)? + "\n")
            .with_context(|| format!("write {}", temporary.display()))?;
        fs::rename(&temporary, &self.path)
            .with_context(|| format!("replace {}", self.path.display()))
    }

    fn set_lane(&mut self, id: &str, history: &RunHistory) -> Result<()> {
        self.state.lanes.insert(id.to_owned(), history.clone());
        self.save()
    }

    fn set_reconcile(&mut self, history: &ReconcileHistory) -> Result<()> {
        self.state.reconcile = Some(history.clone());
        self.save()
    }
}

/// A retained run still live or whose terminal outcome has not been collected.
fn pending_run(history: &RunHistory) -> Result<Option<(String, Option<ExitRecord>)>> {
    let Some(handle) = history.handles.last() else {
        return Ok(None);
    };
    let paths = RunStore::from_env()?.paths(handle)?;
    if !paths.dir.try_exists()? {
        bail!("retained pickup run {handle} is missing; refusing uncertain recovery");
    }
    let exit = paths
        .read_exit_stored()
        .with_context(|| format!("read retained pickup run {handle}"))?;
    if exit.is_none() || history.collected.as_ref() != Some(handle) {
        Ok(Some((handle.clone(), exit)))
    } else {
        Ok(None)
    }
}

/// Bind an interrupted dispatch only to its exact retained run identity.
fn recover_launch(
    history: &mut RunHistory,
    plan: &Plan,
) -> Result<Option<(String, Option<InputDigests>)>> {
    let Some(intent) = history.launching.as_ref() else {
        return Ok(None);
    };
    let prefix = format!("{}-", intent.label);
    let candidates = RunStore::from_env()?.list_paths()?;
    let mut matching = Vec::new();
    for paths in candidates
        .iter()
        .filter(|paths| paths.handle.starts_with(&prefix))
    {
        let meta = paths
            .read_meta()
            .with_context(|| format!("read pickup launch intent {}", intent.label))?;
        if meta.label != intent.label
            || meta.repo != plan.bundle
            || meta.backend != intent.backend
            || meta.mode != RunMode::Run
        {
            bail!(
                "pickup launch intent {} has conflicting retained identity; refusing a duplicate",
                intent.label
            );
        }
        matching.push(paths.handle.clone());
    }
    let handle = match matching.as_slice() {
        [handle] => handle.clone(),
        [] => bail!("pickup launch intent {} has no matching retained run; dispatch is uncertain, refusing a duplicate", intent.label),
        _ => bail!("pickup launch intent {} matches {} retained runs; refusing a duplicate", intent.label, matching.len()),
    };
    let inputs = intent.inputs.clone();
    if !history.handles.contains(&handle) {
        history.handles.push(handle.clone());
    }
    history.launching = None;
    Ok(Some((handle, inputs)))
}

#[derive(Debug)]
struct LaneRun {
    state: LaneState,
    history: RunHistory,
    /// Attempts launched by this pickup, against the retry budget.
    fresh: u32,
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

/// The scout lanes' launch loop: what is queued, what is running, and why
/// launching stopped.
struct Lanes<'a> {
    exe: PathBuf,
    plan: &'a Plan,
    options: &'a LaunchOptions,
    runs: Vec<LaneRun>,
    queue: VecDeque<usize>,
    live: Vec<(String, usize)>,
    stop: Option<String>,
    quota_stop: bool,
    state: StateFile,
}

impl Lanes<'_> {
    fn save(&mut self, index: usize) -> Result<()> {
        let id = self.plan.lanes[index].id.clone();
        let history = self.runs[index].history.clone();
        self.state.set_lane(&id, &history)
    }

    /// Dispatch lanes up to the handle window and collect them until all end.
    /// Queued handles count toward the window. An immediate memory refusal
    /// waits unattempted for a current lane to end; failed lanes retry once.
    fn run(&mut self) -> Result<()> {
        loop {
            while self.stop.is_none() && self.live.len() < self.options.lanes {
                let Some(index) = self.queue.pop_front() else {
                    break;
                };
                let lane = &self.plan.lanes[index];
                let run = &mut self.runs[index];
                run.fresh += 1;
                run.history.attempts += 1;
                let intent = LaunchIntent::new(&lane.id, &self.options.backend, None);
                run.history.launching = Some(intent.clone());
                self.state.set_lane(&lane.id, &run.history)?;
                match start_lane(
                    &self.exe,
                    self.plan,
                    &intent.label,
                    &lane.brief,
                    &lane.output,
                    self.options,
                ) {
                    Ok(handle) => {
                        run.history.launching = None;
                        progress(format_args!(
                            "lane {} attempt {} launched",
                            lane.id, run.history.attempts
                        ));
                        run.history.handles.push(handle.clone());
                        self.live.push((handle, index));
                    }
                    Err(error) if error.is::<NoMemory>() && !self.live.is_empty() => {
                        run.history.launching = None;
                        run.fresh -= 1;
                        run.history.attempts -= 1;
                        progress(format_args!(
                            "lane {} waits for a running lane: {error:#}",
                            lane.id
                        ));
                        self.state.set_lane(&lane.id, &run.history)?;
                        self.queue.push_front(index);
                        break;
                    }
                    Err(error) => {
                        if error.is::<NoMemory>() {
                            run.history.launching = None;
                        }
                        progress(format_args!(
                            "lane {} attempt {} failed to launch: {error:#}",
                            lane.id, run.history.attempts
                        ));
                        run.state = LaneState::Failed;
                        run.history
                            .failures
                            .push(format!("launch failed: {error:#}"));
                        self.stop = Some(format!("launching lane {} failed", lane.id));
                    }
                }
                self.save(index)?;
            }
            if self.live.is_empty() {
                return Ok(());
            }
            let handles: Vec<&str> = self
                .live
                .iter()
                .map(|(handle, _)| handle.as_str())
                .collect();
            let (handle, reason) = wait_any(&self.exe, &handles)?;
            let position = self
                .live
                .iter()
                .position(|(live_handle, _)| *live_handle == handle)
                .with_context(|| {
                    format!("wait-any returned {handle}, which pickup did not launch")
                })?;
            let (handle, index) = self.live.remove(position);
            self.collect(index, &handle, reason.as_deref());
            self.save(index)?;
        }
    }

    fn collect(&mut self, index: usize, handle: &str, reason: Option<&str>) {
        let lane = &self.plan.lanes[index];
        let run = &mut self.runs[index];
        run.history.collected = Some(handle.to_owned());
        let attempt = run.history.attempts;
        if reason.and_then(terminal_backend_reason) == Some("usage-limit") {
            progress(format_args!(
                "lane {} attempt {attempt} refused: usage limit",
                lane.id
            ));
            run.state = LaneState::Failed;
            run.history.failures.push("usage-limit refusal".to_owned());
            self.stop
                .get_or_insert_with(|| format!("usage-limit refusal on lane {}", lane.id));
            self.quota_stop = true;
            return;
        }
        let outcome = validate_lane_output(&lane.output, &lane_spec(lane));
        if let LaneOutcome::Covered { facts, .. } = &outcome {
            progress(format_args!(
                "lane {} attempt {attempt} covered, {} facts",
                lane.id,
                facts.len()
            ));
            run.state = LaneState::Covered;
            run.outcome = Some(outcome);
            return;
        }
        if let LaneOutcome::Failed { reason, .. } = &outcome {
            progress(format_args!(
                "lane {} attempt {attempt} failed: {reason}",
                lane.id
            ));
            run.history.failures.push(reason.clone());
        }
        if run.fresh < MAX_ATTEMPTS && self.stop.is_none() {
            self.queue.push_back(index);
        } else {
            run.state = LaneState::Failed;
            run.outcome = Some(outcome);
        }
    }
}

/// Run every lane whose output is not covered, then verify and write results.
pub fn launch(plan: &Plan, options: &LaunchOptions) -> Result<PickupSummary> {
    check_backend(&options.backend)?;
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
    let state = StateFile::load(&plan.bundle)?;
    let mut lanes = Lanes {
        exe,
        plan,
        options,
        runs: Vec::new(),
        queue: VecDeque::new(),
        live: Vec::new(),
        stop: None,
        quota_stop: false,
        state,
    };
    let mut terminal = Vec::new();
    for (index, lane) in plan.lanes.iter().enumerate() {
        let mut history = lanes
            .state
            .state
            .lanes
            .get(&lane.id)
            .cloned()
            .unwrap_or_default();
        if recover_launch(&mut history, plan)?.is_some() {
            lanes.state.set_lane(&lane.id, &history)?;
        }
        let outcome = validate_lane_output(&lane.output, &lane_spec(lane));
        let covered = is_covered(&outcome);
        // Covered output does not establish how its run ended.
        let pending = pending_run(&history)?;
        lanes.runs.push(LaneRun {
            state: if covered {
                LaneState::Covered
            } else {
                LaneState::NotRun
            },
            history,
            fresh: 0,
            outcome: covered.then_some(outcome),
        });
        match pending {
            Some((handle, None)) => {
                progress(format_args!(
                    "lane {} collecting run {handle} an earlier pickup left running",
                    lane.id
                ));
                lanes.live.push((handle, index))
            }
            Some((handle, Some(exit))) => terminal.push((index, handle, exit)),
            None if !covered => lanes.queue.push_back(index),
            None => {}
        }
    }
    for (index, handle, exit) in terminal {
        lanes.collect(index, &handle, exit.reason.as_deref());
        lanes.save(index)?;
    }
    lanes.run()?;

    let mut verification = verify(plan, &lanes.runs);
    if lanes.stop.is_none() {
        if let Ok(verified) = &verification {
            let retry = verified.retry_candidates(&lanes.runs);
            if !retry.is_empty() {
                for (index, reason) in retry {
                    let run = &mut lanes.runs[index];
                    run.history.failures.push(reason);
                    run.state = LaneState::NotRun;
                    run.outcome = None;
                    // One fresh launch, with no further retry in this pickup.
                    run.fresh = MAX_ATTEMPTS - 1;
                    lanes.queue.push_back(index);
                    lanes.save(index)?;
                }
                lanes.run()?;
                verification = verify(plan, &lanes.runs);
            }
        }
    }
    finish(lanes, verification)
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
fn lane_run_args(plan: &Plan, label: &str, brief: &Path, options: &LaunchOptions) -> Vec<OsString> {
    let mut args: Vec<OsString> = [
        "run",
        "--profile",
        SCOUT_PROFILE,
        "--backend",
        &options.backend,
        "--sandbox",
        lane_sandbox(&options.backend),
        "--label",
        label,
        "--memory-max",
        LANE_MEMORY_MAX,
    ]
    .into_iter()
    .map(OsString::from)
    .collect();
    args.extend([
        "--brief".into(),
        brief.into(),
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

fn start_lane(
    exe: &Path,
    plan: &Plan,
    label: &str,
    brief: &Path,
    output: &Path,
    options: &LaunchOptions,
) -> Result<String> {
    remove_if_present(output)?;
    let mut command = Command::new(exe);
    command.args(lane_run_args(plan, label, brief, options));
    let output = command.output().context("start agent-delegate run")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() && stderr.contains(crate::memory::ADMISSION_REFUSED) {
        return Err(NoMemory(stderr.trim().to_owned()).into());
    }
    if !output.status.success() {
        bail!(
            "agent-delegate run exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    if let Some(queued) = stdout.lines().find(|line| line.starts_with("queued: ")) {
        progress(format_args!("lane {label} {queued}"));
    }
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .map(|handle| handle.trim().to_owned())
        .context("agent-delegate run printed no handle")
}

/// A lane launch memory admission refused, by slice budget or host headroom.
#[derive(Debug)]
struct NoMemory(String);

impl std::fmt::Display for NoMemory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for NoMemory {}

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
    command.args(["wait-any", "--json", "--consumer", collect_consumer()]);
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
    /// Each source's state; a source in several batches keeps its worst.
    sources: BTreeMap<String, Value>,
    /// Locate's entry for each request line, by one-based line number.
    references: HashMap<u64, Value>,
}

impl Located {
    /// Sources locate reports changed or unreadable, or that a cited
    /// reference found changed, as `key (state)`.
    fn problems(&self) -> Vec<String> {
        let mut problems: BTreeMap<String, String> = self
            .sources
            .iter()
            .filter_map(|(key, source)| {
                let state = source["state"].as_str()?;
                matches!(state, "changed" | "unreadable").then(|| (key.clone(), state.to_owned()))
            })
            .collect();
        for entry in self.references.values() {
            if entry["outcome"] == "source-changed" {
                let key = entry["source"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| {
                        entry["ref"]
                            .as_str()
                            .and_then(|reference| reference.split_once('#'))
                            .map(|(key, _)| key.to_owned())
                    })
                    .unwrap_or_else(|| "?".to_owned());
                problems
                    .entry(key)
                    .or_insert_with(|| "source-changed".to_owned());
            }
        }
        problems
            .into_iter()
            .map(|(key, state)| format!("{key} ({state})"))
            .collect()
    }
}

fn source_rank(state: &str) -> u8 {
    match state {
        "unreadable" => 3,
        "changed" => 2,
        "grown" => 1,
        _ => 0,
    }
}

/// Run `tapes locate` once over a refs file, or with none.
fn locate_once(bundle: &Path, refs: Option<&Path>) -> Result<Value> {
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
    Ok(report)
}

/// Locate every request line, in batches of `LOCATE_BATCH_REFS`, merging the
/// results back by line.
fn locate(bundle: &Path, requests: &[Value]) -> Result<Located> {
    let dir = bundle.join("pickup");
    let all: String = requests
        .iter()
        .map(|request| format!("{request}\n"))
        .collect();
    let refs_path = dir.join("refs.jsonl");
    fs::write(&refs_path, all).with_context(|| format!("write {}", refs_path.display()))?;
    let mut located = Located {
        stale: false,
        sources: BTreeMap::new(),
        references: HashMap::new(),
    };
    let batches: Vec<&[Value]> = if requests.is_empty() {
        vec![&[]]
    } else {
        requests.chunks(LOCATE_BATCH_REFS).collect()
    };
    let batch_path = dir.join("refs.batch.jsonl");
    for (number, batch) in batches.iter().enumerate() {
        let offset = (number * LOCATE_BATCH_REFS) as u64;
        let report = if batch.is_empty() {
            locate_once(bundle, None)?
        } else {
            let body: String = batch.iter().map(|request| format!("{request}\n")).collect();
            fs::write(&batch_path, body)
                .with_context(|| format!("write {}", batch_path.display()))?;
            locate_once(bundle, Some(&batch_path))?
        };
        located.stale |= report["stale"].as_bool().unwrap_or(false);
        for source in report["sources"].as_array().into_iter().flatten() {
            let Some(key) = source["key"].as_str() else {
                continue;
            };
            let rank = source_rank(source["state"].as_str().unwrap_or_default());
            let keep = located.sources.get(key).is_none_or(|known| {
                source_rank(known["state"].as_str().unwrap_or_default()) < rank
            });
            if keep {
                located.sources.insert(key.to_owned(), source.clone());
            }
        }
        for entry in report["references"].as_array().into_iter().flatten() {
            if let Some(line) = entry["line"].as_u64() {
                located.references.insert(offset + line, entry.clone());
            }
        }
    }
    let _ = fs::remove_file(&batch_path);
    Ok(located)
}

#[derive(Default, Clone, Serialize)]
struct Counts {
    valid: usize,
    invalid: usize,
    verified: usize,
    unresolved: usize,
}

/// What verifying the covered lanes' facts established.
struct Verification {
    located: Located,
    counts: Vec<Counts>,
    verified: Vec<(Fact, Value)>,
    unresolved: Vec<Value>,
}

impl Verification {
    /// Covered lanes with more than `UNRESOLVED_RETRY_SHARE` of their facts
    /// unresolved and an attempt left, with the reason.
    fn retry_candidates(&self, runs: &[LaneRun]) -> Vec<(usize, String)> {
        runs.iter()
            .enumerate()
            .filter_map(|(index, run)| {
                let counts = &self.counts[index];
                let total = counts.verified + counts.unresolved;
                let share = counts.unresolved as f64 / total.max(1) as f64;
                (run.state == LaneState::Covered
                    && total > 0
                    && share > UNRESOLVED_RETRY_SHARE
                    && run.history.attempts < MAX_ATTEMPTS)
                    .then(|| {
                        (
                            index,
                            format!(
                                "{} of {total} facts did not resolve, over the {}% retry threshold",
                                counts.unresolved,
                                (UNRESOLVED_RETRY_SHARE * 100.0) as u32
                            ),
                        )
                    })
            })
            .collect()
    }
}

/// Every fact of a covered lane goes to `tapes locate` with its primary ref
/// and each `supersedes` ref. A fact is verified only when all of them
/// resolve.
fn verify(plan: &Plan, runs: &[LaneRun]) -> Result<Verification> {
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
    // One request line per cited ref: the fact's own, checked against its
    // lane, then each superseded ref, which may lie in any lane.
    let mut requests = Vec::new();
    let mut lines: Vec<Vec<(u64, Option<&str>)>> = Vec::new();
    for (_, fact) in &cited {
        let mut fact_lines = Vec::new();
        requests.push(json!({"ref": fact.reference, "lane": fact.lane}));
        fact_lines.push((requests.len() as u64, None));
        for superseded in fact.supersedes.iter().flatten() {
            requests.push(json!({"ref": superseded}));
            fact_lines.push((requests.len() as u64, Some(superseded.as_str())));
        }
        lines.push(fact_lines);
    }
    progress(format_args!(
        "verifying {} refs from {} facts",
        requests.len(),
        cited.len()
    ));
    let located = locate(&plan.bundle, &requests)?;

    let mut verified = Vec::new();
    for ((index, fact), fact_lines) in cited.iter().zip(&lines) {
        let outcome = |line: u64| {
            located
                .references
                .get(&line)
                .and_then(|entry| entry["outcome"].as_str())
                .unwrap_or("missing from locate")
                .to_owned()
        };
        let (primary, _) = fact_lines[0];
        let mut reason = None;
        if outcome(primary) != "resolved" {
            reason = Some(outcome(primary));
        }
        for &(line, superseded) in &fact_lines[1..] {
            if reason.is_none() && outcome(line) != "resolved" {
                reason = Some(format!(
                    "supersedes {}: {}",
                    superseded.unwrap_or_default(),
                    outcome(line)
                ));
            }
        }
        match reason {
            None => {
                let entry = &located.references[&primary];
                counts[*index].verified += 1;
                verified.push((
                    (*fact).clone(),
                    json!({"outcome": "resolved", "kind": entry["kind"], "lane": entry["lane"], "ts": entry["ts"]}),
                ));
            }
            Some(reason) => {
                counts[*index].unresolved += 1;
                unresolved.push(json!({"lane": fact.lane, "reason": reason, "fact": fact}));
            }
        }
    }
    progress(format_args!(
        "verified {} facts, {} unresolved",
        verified.len(),
        counts.iter().map(|count| count.unresolved).sum::<usize>()
    ));
    Ok(Verification {
        located,
        counts,
        verified,
        unresolved,
    })
}

fn finish(lanes: Lanes<'_>, verification: Result<Verification>) -> Result<PickupSummary> {
    let Lanes {
        exe,
        plan,
        options,
        runs,
        mut stop,
        quota_stop,
        mut state,
        ..
    } = lanes;
    let dir = plan.bundle.join("pickup");
    let (verification, verification_failure) = match verification {
        Ok(verification) => (Some(verification), None),
        Err(error) => (None, Some(format!("verification failed: {error:#}"))),
    };
    let problems = verification
        .as_ref()
        .map(|verification| verification.located.problems())
        .unwrap_or_default();
    let stale = verification
        .as_ref()
        .is_some_and(|verification| verification.located.stale);
    if let Some(failure) = &verification_failure {
        stop.get_or_insert_with(|| failure.clone());
    }
    if stale {
        stop.get_or_insert_with(|| "the workset is stale: a new workset is needed".to_owned());
    }
    if !problems.is_empty() {
        stop.get_or_insert_with(|| {
            format!(
                "sources changed or unreadable: {}; a new workset is needed",
                problems.join(", ")
            )
        });
    }

    let counts = verification
        .as_ref()
        .map(|verification| verification.counts.clone())
        .unwrap_or_else(|| runs.iter().map(|_| Counts::default()).collect());
    let verified: &[(Fact, Value)] = verification
        .as_ref()
        .map(|verification| verification.verified.as_slice())
        .unwrap_or_default();
    let unresolved: &[Value] = verification
        .as_ref()
        .map(|verification| verification.unresolved.as_slice())
        .unwrap_or_default();
    let verified_lines: Vec<Value> = verified
        .iter()
        .map(|(fact, located)| {
            let mut value = serde_json::to_value(fact).expect("a fact serializes");
            value["locate"] = located.clone();
            value
        })
        .collect();
    let facts: Vec<&Fact> = verified.iter().map(|(fact, _)| fact).collect();
    let contradictions = contradictions(&facts);
    write_lines(&dir.join("facts.verified.jsonl"), &verified_lines)?;
    write_lines(&dir.join("facts.unresolved.jsonl"), unresolved)?;
    write_lines(&dir.join("contradictions.jsonl"), &contradictions)?;

    let reconcile = if options.reconcile {
        let skip = if quota_stop {
            Some("the run stopped on a usage limit".to_owned())
        } else if verification_failure.is_some() {
            Some("verification failed".to_owned())
        } else if stale {
            Some("the workset is stale".to_owned())
        } else if !problems.is_empty() {
            Some("the workset's sources changed or are unreadable".to_owned())
        } else {
            None
        };
        Some(reconcile(&exe, plan, options, skip, &mut state)?)
    } else {
        None
    };

    let covered = runs
        .iter()
        .filter(|run| run.state == LaneState::Covered)
        .count();
    let reconcile_failed = reconcile
        .as_ref()
        .is_some_and(|record| record.state == ReconcileState::Failed);
    let complete = covered == runs.len() && stop.is_none() && !reconcile_failed;
    let lanes: Vec<Value> = plan
        .lanes
        .iter()
        .zip(&runs)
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
                "attempts": run.history.attempts,
                "handles": run.history.handles,
                "failures": run.history.failures,
                "coverage": coverage,
                "count_mismatch": count_mismatch,
                "counts": counts,
            })
        })
        .collect();
    let sources: Vec<&Value> = verification
        .as_ref()
        .map(|verification| verification.located.sources.values().collect())
        .unwrap_or_default();
    let report = json!({
        "schema": RUN_SCHEMA,
        "session": plan.session,
        "bundle": plan.bundle,
        "backend": options.backend,
        "complete": complete,
        "stop_reason": stop,
        "workset": {
            "root": plan.workset.root,
            "stale": stale,
            "problems": problems,
            "sources": sources,
        },
        "lanes": lanes,
        "reconcile": reconcile,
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
    if let Some(record) = &reconcile {
        line.push_str(&format!("; reconcile {}", record.summary()));
    }
    if !complete {
        let reason = stop.unwrap_or_else(|| {
            if covered < runs.len() {
                "not every lane is covered".to_owned()
            } else {
                "the reconciliation lane failed".to_owned()
            }
        });
        line.push_str(&format!(" (partial: {reason})"));
    }
    Ok(PickupSummary {
        exit_code: if complete { 0 } else { PARTIAL_EXIT },
        line,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ReconcileState {
    Covered,
    Failed,
    Skipped,
}

/// The reconciliation lane's record in `coverage.json`.
#[derive(Debug, Serialize)]
struct ReconcileRecord {
    state: ReconcileState,
    #[serde(skip_serializing_if = "Option::is_none")]
    skip_reason: Option<String>,
    attempts: u32,
    handles: Vec<String>,
    failures: Vec<String>,
    /// The inputs the current joins were read from.
    inputs: Option<InputDigests>,
    /// Whether `reconcile.verified.jsonl` holds joins read from the
    /// current inputs; when false no join file is kept.
    joins_current: bool,
    counts: BTreeMap<String, usize>,
    verified: usize,
    unresolved: usize,
    count_mismatch: Option<crate::pickup_reconcile::JoinCountMismatch>,
}

impl ReconcileRecord {
    fn new(state: ReconcileState, history: &ReconcileHistory) -> Self {
        ReconcileRecord {
            state,
            skip_reason: None,
            attempts: history.runs.attempts,
            handles: history.runs.handles.clone(),
            failures: history.runs.failures.clone(),
            inputs: history.output_inputs().cloned(),
            joins_current: false,
            counts: relation_counts(&[]),
            verified: 0,
            unresolved: 0,
            count_mismatch: None,
        }
    }

    fn summary(&self) -> String {
        match self.state {
            ReconcileState::Covered => format!(
                "covered, {} verified and {} unresolved joins",
                self.verified, self.unresolved
            ),
            ReconcileState::Failed => "failed".to_owned(),
            ReconcileState::Skipped => format!(
                "skipped: {}",
                self.skip_reason.as_deref().unwrap_or_default()
            ),
        }
    }

    /// Record a covered outcome and write its verified and unresolved joins.
    fn cover(&mut self, outcome: &ReconcileOutcome, paths: &ReconcilePaths) -> Result<()> {
        let ReconcileOutcome::Covered {
            verified,
            unresolved,
            count_mismatch,
        } = outcome
        else {
            return Ok(());
        };
        self.state = ReconcileState::Covered;
        self.joins_current = true;
        self.counts = relation_counts(verified);
        self.verified = verified.len();
        self.unresolved = unresolved.len();
        self.count_mismatch = *count_mismatch;
        write_lines(&paths.joins_verified, verified)?;
        write_lines(&paths.joins_unresolved, unresolved)
    }

    fn sync(&mut self, history: &ReconcileHistory) {
        self.attempts = history.runs.attempts;
        self.handles = history.runs.handles.clone();
        self.failures = history.runs.failures.clone();
        self.inputs = history.output_inputs().cloned();
    }
}

/// Remove the lane's output and joins: nothing read from older inputs stays
/// advertised.
fn withdraw_joins(paths: &ReconcilePaths) -> Result<()> {
    for path in [
        &paths.output,
        &paths.joins_verified,
        &paths.joins_unresolved,
    ] {
        remove_if_present(path)?;
    }
    Ok(())
}

/// Withdraw a kept `reconcile.verified.jsonl` unless the run that wrote it
/// read the current inputs. A pickup that does not reconcile, or a dry run
/// that collects new machine facts, then advertises no stale joins.
pub fn withdraw_unpinned_joins(bundle: &Path) -> Result<()> {
    let paths = ReconcilePaths::new(bundle);
    if !paths.joins_verified.exists() {
        return Ok(());
    }
    let state = StateFile::load(bundle)?;
    let pinned = state
        .state
        .reconcile
        .as_ref()
        .and_then(|history| history.output_inputs().cloned());
    let current = match input_len(&paths) {
        Ok(input) if input <= INPUT_CAP_BYTES => {
            write_compact_inputs(&paths)?;
            Some(InputDigests::of(&paths)?)
        }
        _ => None,
    };
    if pinned.is_none() || pinned != current {
        withdraw_joins(&paths)?;
    }
    Ok(())
}

/// Cancel a run and wait for its exit.
fn cancel_and_wait(exe: &Path, handle: &str) -> Result<()> {
    let output = Command::new(exe)
        .args(["cancel", handle])
        .output()
        .context("run agent-delegate cancel")?;
    if !output.status.success() {
        let paths = RunStore::from_env()?.paths(handle)?;
        if paths.dir.try_exists()? && paths.read_exit_stored()?.is_none() {
            bail!(
                "cancelling {handle} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
    }
    wait_any(exe, &[handle])?;
    Ok(())
}

/// Run the reconciliation lane unless joins read from these same inputs are
/// kept, or `skip` names a reason not to. Joins from older inputs are
/// withdrawn whenever they are not refreshed.
fn reconcile(
    exe: &Path,
    plan: &Plan,
    options: &LaunchOptions,
    skip: Option<String>,
    state: &mut StateFile,
) -> Result<ReconcileRecord> {
    let paths = ReconcilePaths::new(&plan.bundle);
    let mut history = state.state.reconcile.clone().unwrap_or_default();
    if let Some((handle, inputs)) = recover_launch(&mut history.runs, plan)? {
        if let Some(inputs) = inputs {
            history.launch_inputs.insert(handle, inputs);
        }
        state.set_reconcile(&history)?;
    }
    // The size is checked before either input is loaded.
    let input = input_len(&paths)?;
    let oversized = (input > INPUT_CAP_BYTES).then(|| {
        format!(
            "its input of {input} bytes exceeds the {} KiB cap",
            INPUT_CAP_BYTES / 1024
        )
    });
    let current = match oversized {
        Some(_) => None,
        None => {
            write_compact_inputs(&paths)?;
            Some(InputDigests::of(&paths)?)
        }
    };

    // A run an earlier pickup left running is collected when it read these
    // inputs; otherwise it is cancelled before anything else writes its
    // output.
    if let Some((handle, exit)) = pending_run(&history.runs)? {
        if exit
            .as_ref()
            .and_then(|exit| exit.reason.as_deref())
            .and_then(terminal_backend_reason)
            == Some("usage-limit")
        {
            history.runs.collected = Some(handle);
            history.runs.failures.push("usage-limit refusal".to_owned());
            history.output_run = None;
            state.set_reconcile(&history)?;
            withdraw_joins(&paths)?;
            return Ok(ReconcileRecord::new(ReconcileState::Failed, &history));
        }
        if current.is_some() && history.launch_inputs.get(&handle) == current.as_ref() {
            progress(format_args!(
                "reconcile collecting run {handle} an earlier pickup left running"
            ));
            let reason = match exit {
                Some(exit) => exit.reason,
                None => wait_any(exe, &[handle.as_str()])?.1,
            };
            history.runs.collected = Some(handle.clone());
            if reason.as_deref().and_then(terminal_backend_reason) == Some("usage-limit") {
                history.runs.failures.push("usage-limit refusal".to_owned());
                history.output_run = None;
                state.set_reconcile(&history)?;
                withdraw_joins(&paths)?;
                return Ok(ReconcileRecord::new(ReconcileState::Failed, &history));
            } else if let Some(targets) = current.as_ref().map(|_| JoinTargets::read(&paths)) {
                match validate_reconcile_output(&paths.output, &targets?) {
                    ReconcileOutcome::Covered { .. } => history.output_run = Some(handle),
                    ReconcileOutcome::Failed { reason } => history.runs.failures.push(reason),
                }
            }
        } else {
            progress(format_args!(
                "reconcile cancelling run {handle}: it read other inputs"
            ));
            if exit.is_none() {
                cancel_and_wait(exe, &handle)?;
            }
            history.runs.collected = Some(handle.clone());
            history
                .runs
                .failures
                .push(format!("{handle} cancelled: it read other inputs"));
            history.output_run = None;
            withdraw_joins(&paths)?;
        }
        state.set_reconcile(&history)?;
    }

    let targets = match &current {
        Some(_) => Some(JoinTargets::read(&paths)?),
        None => None,
    };
    let mut record = ReconcileRecord::new(ReconcileState::Skipped, &history);
    if let (Some(current), Some(targets)) = (&current, &targets) {
        if history.output_inputs() == Some(current) {
            let outcome = validate_reconcile_output(&paths.output, targets);
            if outcome.is_covered() {
                record.cover(&outcome, &paths)?;
                progress(format_args!(
                    "reconcile kept, {} joins read from these inputs",
                    record.verified
                ));
                return Ok(record);
            }
        }
    }
    // Nothing kept from here on was read from these inputs.
    withdraw_joins(&paths)?;
    if history.output_run.take().is_some() {
        state.set_reconcile(&history)?;
    }
    record.sync(&history);
    let skip = oversized.or(skip).or_else(|| {
        targets
            .as_ref()
            .is_some_and(JoinTargets::is_empty)
            .then(|| "there are no verified facts and no machine facts to join".to_owned())
    });
    if let Some(reason) = skip {
        progress(format_args!("reconcile skipped: {reason}"));
        record.skip_reason = Some(reason);
        return Ok(record);
    }
    let (Some(current), Some(targets)) = (current, targets) else {
        unreachable!("only an oversized input has no digests, and it is skipped");
    };

    record.state = ReconcileState::Failed;
    let mut fresh = 0;
    while fresh < MAX_ATTEMPTS {
        fresh += 1;
        history.runs.attempts += 1;
        let intent = LaunchIntent::new(RECONCILE_LANE, &options.backend, Some(current.clone()));
        history.runs.launching = Some(intent.clone());
        state.set_reconcile(&history)?;
        let started = start_lane(
            exe,
            plan,
            &intent.label,
            &paths.brief,
            &paths.output,
            options,
        );
        let handle = match started {
            Ok(handle) => handle,
            Err(error) => {
                if error.is::<NoMemory>() {
                    history.runs.launching = None;
                }
                progress(format_args!("reconcile failed to launch: {error:#}"));
                history
                    .runs
                    .failures
                    .push(format!("launch failed: {error:#}"));
                state.set_reconcile(&history)?;
                break;
            }
        };
        progress(format_args!(
            "reconcile attempt {} launched",
            history.runs.attempts
        ));
        history.runs.launching = None;
        history.runs.handles.push(handle.clone());
        history
            .launch_inputs
            .insert(handle.clone(), current.clone());
        state.set_reconcile(&history)?;
        let (_, reason) = wait_any(exe, &[handle.as_str()])?;
        history.runs.collected = Some(handle.clone());
        if reason.as_deref().and_then(terminal_backend_reason) == Some("usage-limit") {
            progress("reconcile refused: usage limit");
            history.runs.failures.push("usage-limit refusal".to_owned());
            state.set_reconcile(&history)?;
            break;
        }
        match validate_reconcile_output(&paths.output, &targets) {
            outcome @ ReconcileOutcome::Covered { .. } => {
                history.output_run = Some(handle);
                state.set_reconcile(&history)?;
                record.sync(&history);
                record.cover(&outcome, &paths)?;
                progress(format_args!("reconcile covered, {} joins", record.verified));
                return Ok(record);
            }
            ReconcileOutcome::Failed { reason } => {
                progress(format_args!("reconcile failed: {reason}"));
                history.runs.failures.push(reason);
                state.set_reconcile(&history)?;
            }
        }
    }
    withdraw_joins(&paths)?;
    record.sync(&history);
    Ok(record)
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
            reconcile: false,
        };
        let lane = &plan.lanes[0];
        lane_run_args(&plan, "pickup-s0-0-attempt", &lane.brief, &options)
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
                    "pickup-s0-0-attempt",
                    "--memory-max",
                    "1G",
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
