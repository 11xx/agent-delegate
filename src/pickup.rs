//! `agent-delegate pickup`: pick up a session's work from its recordings when
//! that session cannot itself be resumed.
//!
//! tapes freezes the session into a workset of lanes; pickup writes one
//! read-only scout brief per lane and a plan naming each lane's brief, output
//! and route profile.

use crate::pickup_facts::{FactKind, COVERAGE_SCHEMA, FACT_SCHEMA, FACT_TEXT_MAX_CHARS};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

pub const WORKSET_SCHEMA: &str = "tapes-workset/1";
pub const PLAN_SCHEMA: &str = "pickup-plan/1";
pub const SCOUT_PROFILE: &str = "explore";
/// Names the tapes executable; `tapes` on `PATH` otherwise.
pub const TAPES_ENV: &str = "AGENT_DELEGATE_TAPES";

#[derive(Debug, Clone)]
pub struct PickupRequest {
    pub session: String,
    pub bundle: PathBuf,
    pub lane_bytes: Option<String>,
    pub repo: Option<PathBuf>,
    pub dry_run: bool,
}

#[derive(Debug, Deserialize)]
struct Workset {
    schema: String,
    root: String,
    #[serde(default)]
    sources: Vec<WorksetSource>,
}

#[derive(Debug, Deserialize)]
struct WorksetSource {
    key: String,
    #[serde(default)]
    lanes: Vec<WorksetLane>,
}

#[derive(Debug, Deserialize)]
struct WorksetLane {
    id: String,
    first_turn: u64,
    last_turn: u64,
    file: String,
}

#[derive(Debug, Serialize)]
pub struct Plan {
    pub schema: &'static str,
    pub session: String,
    pub bundle: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<PathBuf>,
    pub workset: PlanWorkset,
    pub lanes: Vec<PlanLane>,
}

#[derive(Debug, Serialize)]
pub struct PlanWorkset {
    pub schema: String,
    pub root: String,
    pub file: PathBuf,
}

#[derive(Debug, Serialize)]
pub struct PlanLane {
    pub id: String,
    pub source: String,
    pub assigned: PlanRange,
    pub lane_file: PathBuf,
    pub brief: PathBuf,
    pub output: PathBuf,
    pub route_profile: &'static str,
}

#[derive(Debug, Serialize)]
pub struct PlanRange {
    pub first: String,
    pub last: String,
}

pub fn tapes_program() -> OsString {
    std::env::var_os(TAPES_ENV).unwrap_or_else(|| "tapes".into())
}

/// Write the briefs and plan for `request`, freezing a workset first when the
/// bundle holds none.
pub fn pickup(request: &PickupRequest) -> Result<Plan> {
    if !request.dry_run {
        bail!(
            "launching lanes is not implemented yet; pass --dry-run to write the briefs and plan"
        );
    }
    let workset_path = request.bundle.join("workset.json");
    if !workset_path.exists() {
        freeze_workset(request)?;
    }
    let bundle = request
        .bundle
        .canonicalize()
        .with_context(|| format!("resolve bundle {}", request.bundle.display()))?;
    let workset_path = bundle.join("workset.json");
    let workset: Workset = serde_json::from_slice(
        &fs::read(&workset_path).with_context(|| format!("read {}", workset_path.display()))?,
    )
    .with_context(|| format!("parse {}", workset_path.display()))?;
    if workset.schema != WORKSET_SCHEMA {
        bail!(
            "{} has schema {:?}; pickup reads {WORKSET_SCHEMA}",
            workset_path.display(),
            workset.schema
        );
    }

    let pickup_dir = bundle.join("pickup");
    let briefs_dir = pickup_dir.join("briefs");
    let facts_dir = pickup_dir.join("facts");
    fs::create_dir_all(&briefs_dir).with_context(|| format!("create {}", briefs_dir.display()))?;
    fs::create_dir_all(&facts_dir).with_context(|| format!("create {}", facts_dir.display()))?;

    let mut lanes = Vec::new();
    for source in &workset.sources {
        for lane in &source.lanes {
            check_lane_id(&lane.id)?;
            let lane_file = bundle.join(relative_lane_file(&lane.file)?);
            let plan_lane = PlanLane {
                id: lane.id.clone(),
                source: source.key.clone(),
                assigned: PlanRange {
                    first: format!("{}#{}", source.key, lane.first_turn),
                    last: format!("{}#{}", source.key, lane.last_turn),
                },
                lane_file,
                brief: briefs_dir.join(format!("{}.md", lane.id)),
                output: facts_dir.join(format!("{}.jsonl", lane.id)),
                route_profile: SCOUT_PROFILE,
            };
            fs::write(&plan_lane.brief, scout_brief(&plan_lane))
                .with_context(|| format!("write {}", plan_lane.brief.display()))?;
            lanes.push(plan_lane);
        }
    }

    let plan = Plan {
        schema: PLAN_SCHEMA,
        session: request.session.clone(),
        bundle: bundle.clone(),
        repo: request.repo.clone(),
        workset: PlanWorkset {
            schema: workset.schema,
            root: workset.root,
            file: workset_path,
        },
        lanes,
    };
    let plan_path = pickup_dir.join("plan.json");
    fs::write(&plan_path, serde_json::to_string_pretty(&plan)? + "\n")
        .with_context(|| format!("write {}", plan_path.display()))?;
    Ok(plan)
}

fn freeze_workset(request: &PickupRequest) -> Result<()> {
    let program = tapes_program();
    let mut command = Command::new(&program);
    command
        .arg("workset")
        .arg(&request.session)
        .arg("--bundle")
        .arg(&request.bundle);
    if let Some(lane_bytes) = &request.lane_bytes {
        command.arg("--lane-bytes").arg(lane_bytes);
    }
    let output = match command.output() {
        Ok(output) => output,
        Err(error) if error.kind() == ErrorKind::NotFound => bail!(
            "tapes executable {:?} not found; install tapes or set {TAPES_ENV}",
            program
        ),
        Err(error) => return Err(error).with_context(|| format!("run {program:?} workset")),
    };
    if !output.status.success() {
        bail!(
            "tapes workset failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

fn check_lane_id(id: &str) -> Result<()> {
    let safe = !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !safe {
        bail!("workset lane id {id:?} is not a plain file name");
    }
    Ok(())
}

fn relative_lane_file(file: &str) -> Result<&Path> {
    let path = Path::new(file);
    if !path.components().all(|c| matches!(c, Component::Normal(_))) {
        bail!("workset lane file {file:?} is not a path inside the bundle");
    }
    Ok(path)
}

/// The self-contained brief one scout follows for one lane.
pub fn scout_brief(lane: &PlanLane) -> String {
    let lane_file = lane.lane_file.display();
    let output = lane.output.display();
    let id = &lane.id;
    let source = &lane.source;
    let first = &lane.assigned.first;
    let last = &lane.assigned.last;
    let kinds: String = FactKind::ALL
        .iter()
        .map(|kind| format!("- `{}`: {}.\n", kind.name(), kind.guidance()))
        .collect();
    format!(
        r#"# Pickup scout: lane {id}

You read one part of a recorded session and write down the facts in it.

## Files

- Read only this file: `{lane_file}`
- Write only this file: `{output}`

Read nothing else and write nothing else. Do not run git, network, journal or
Arc commands. Do not start other agents or delegate this work.

## What to write

Write one JSON object per line. Each fact line looks like this:

{{"schema":"{FACT_SCHEMA}","lane":"{id}","kind":"decision","ref":"{first}","text":"...","status":"claimed"}}

- `ref`: the turn the fact comes from, like `{first}`.
- `text`: the fact in plain words, at most {FACT_TEXT_MAX_CHARS} characters.
- `status`: `observed` when a tool result shows it, `claimed` when the operator
  or the assistant only says it.
- Optional: `subject` (what the fact is about), `supersedes` (a list of refs
  this fact replaces), `native_id` (an id the turn shows, like a commit or a
  change id), `ts` (the turn's time, if shown).

Kinds, one per fact:

{kinds}
## Citing turns

Every turn in the lane section starts with a heading like `## {first} operator`.
Copy the `<key>#<ordinal>` reference from that heading exactly. Cite only turns
in the lane section, from `{first}` to `{last}`. Never cite the margin. Never
invent or compute a reference. All refs in this lane start with `{source}#`.

## Last line: coverage

The last line of the file must be this record, filled in:

{{"schema":"{COVERAGE_SCHEMA}","lane":"{id}","assigned":{{"first":"{first}","last":"{last}"}},"read":{{"first":"...","last":"..."}},"omissions":[],"failures":[],"truncated":false,"unresolved":[],"facts":0}}

- `read`: the first and last turn you actually read.
- `omissions`: what you skipped, in short words.
- `failures`: what went wrong, in short words.
- `truncated`: true if you stopped before `{last}`.
- `unresolved`: refs you could not make sense of.
- `facts`: how many fact lines you wrote.

If the lane has no facts, write only the coverage record with `"facts":0`.

## Reply

When the file is written, reply with one line: `lane {id}: N facts`.
"#
    )
}
