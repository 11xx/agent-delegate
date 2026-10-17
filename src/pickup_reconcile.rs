//! The reconciliation lane of `pickup --reconcile`: one read-only run that
//! joins the verified scout facts to the machine facts, and the mechanical
//! validation of every join it writes.
//!
//! The lane reads `facts.verified.jsonl` and `machine-facts.jsonl` and writes
//! `reconcile.jsonl`: `pickup-join/1` lines, then a `pickup-join-end/1`
//! record. A join is kept only when its `fact_ref` names a verified fact and
//! its `machine_id` names a machine fact that is not an absence; no model
//! judges another model's output.

use crate::pickup::Plan;
use crate::pickup_io::{read_text_bounded, regular_len, ReadRefusal};
use crate::pickup_machine::MACHINE_FACT_SCHEMA;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

pub const LANE_ID: &str = "reconcile";
pub const JOIN_SCHEMA: &str = "pickup-join/1";
pub const JOIN_END_SCHEMA: &str = "pickup-join-end/1";
pub const NOTE_MAX_CHARS: usize = 300;
/// Largest combined size of the lane's two inputs; larger inputs skip it.
pub const INPUT_CAP_BYTES: u64 = 256 * 1024;
/// Largest reconcile output read: the joins restate at most what the capped
/// input holds.
pub const OUTPUT_CAP_BYTES: u64 = INPUT_CAP_BYTES;
/// Shortest commit-id prefix a join may cite.
pub const MIN_COMMIT_PREFIX: usize = 7;
pub const RELATIONS: [(&str, &str); 4] = [
    ("confirms", "the machine fact shows the claim is true"),
    ("contradicts", "the machine fact shows the claim is false or stale"),
    (
        "supersedes",
        "the machine fact is a later state of what the fact describes",
    ),
    (
        "unmatched",
        "one side has no counterpart: a fact naming a change, debt, artifact or commit no machine fact has, or a machine fact no fact mentions",
    ),
];

/// The lane's files, all inside `DIR/pickup/`.
#[derive(Debug, Clone)]
pub struct ReconcilePaths {
    pub verified: PathBuf,
    pub machine: PathBuf,
    /// The compact copies of the two inputs the lane reads.
    pub input_facts: PathBuf,
    pub input_machine: PathBuf,
    pub brief: PathBuf,
    pub output: PathBuf,
    pub joins_verified: PathBuf,
    pub joins_unresolved: PathBuf,
}

impl ReconcilePaths {
    pub fn new(bundle: &Path) -> Self {
        let dir = bundle.join("pickup");
        ReconcilePaths {
            verified: dir.join("facts.verified.jsonl"),
            machine: dir.join("machine-facts.jsonl"),
            input_facts: dir.join("reconcile-input").join("facts.jsonl"),
            input_machine: dir.join("reconcile-input").join("machine.jsonl"),
            brief: dir.join("briefs").join(format!("{LANE_ID}.md")),
            output: dir.join("reconcile.jsonl"),
            joins_verified: dir.join("reconcile.verified.jsonl"),
            joins_unresolved: dir.join("reconcile.unresolved.jsonl"),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    schema: String,
    relation: String,
    #[serde(default)]
    fact_ref: Option<String>,
    #[serde(default)]
    machine_id: Option<String>,
    #[serde(default)]
    note: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinEnd {
    schema: String,
    joins: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct JoinCountMismatch {
    /// The end record's `joins`.
    pub claimed: usize,
    /// The join lines written.
    pub counted: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReconcileOutcome {
    Covered {
        /// Valid joins as written to `reconcile.verified.jsonl`.
        verified: Vec<Value>,
        /// Invalid joins with their line and reason.
        unresolved: Vec<Value>,
        count_mismatch: Option<JoinCountMismatch>,
    },
    /// No usable end record: the lane must be run again.
    Failed { reason: String },
}

impl ReconcileOutcome {
    pub fn is_covered(&self) -> bool {
        matches!(self, ReconcileOutcome::Covered { .. })
    }
}

/// What the lane's joins may name.
pub struct JoinTargets {
    fact_refs: HashSet<String>,
    /// Machine-fact kind by id, absences excluded.
    machine: HashMap<String, String>,
    absences: HashSet<String>,
    commits: Vec<String>,
}

/// The JSON lines of an input already measured against the input cap. A
/// missing input is empty.
fn json_lines(path: &Path) -> Result<Vec<Value>> {
    let text = match read_text_bounded(path, INPUT_CAP_BYTES) {
        Ok(text) => text,
        Err(ReadRefusal::Missing) => String::new(),
        Err(refusal) => bail!("{} {refusal}", path.display()),
    };
    Ok(text
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect())
}

/// The combined size of the lane's two inputs, measured without reading them.
/// A missing input counts as empty; anything but a regular file is refused.
pub fn input_len(paths: &ReconcilePaths) -> Result<u64> {
    let mut total = 0;
    for path in [&paths.verified, &paths.machine] {
        total += match regular_len(path) {
            Ok(len) => len,
            Err(ReadRefusal::Missing) => 0,
            Err(refusal) => bail!("{} {refusal}", path.display()),
        };
    }
    Ok(total)
}

impl JoinTargets {
    pub fn read(paths: &ReconcilePaths) -> Result<Self> {
        let input = input_len(paths)?;
        if input > INPUT_CAP_BYTES {
            bail!(
                "the reconcile input of {input} bytes exceeds the {} KiB cap",
                INPUT_CAP_BYTES / 1024
            );
        }
        let fact_refs = json_lines(&paths.verified)?
            .iter()
            .filter_map(|fact| fact["ref"].as_str().map(str::to_owned))
            .collect();
        let mut machine = HashMap::new();
        let mut absences = HashSet::new();
        let mut commits = Vec::new();
        for fact in json_lines(&paths.machine)? {
            if fact["schema"] != MACHINE_FACT_SCHEMA {
                continue;
            }
            let (Some(id), Some(kind)) = (fact["id"].as_str(), fact["kind"].as_str()) else {
                continue;
            };
            if kind == "absence" {
                absences.insert(id.to_owned());
                continue;
            }
            // One commit read from two repositories is still one commit.
            if kind == "git-commit" && !commits.iter().any(|known| known == id) {
                commits.push(id.to_owned());
            }
            machine.insert(id.to_owned(), kind.to_owned());
        }
        Ok(JoinTargets {
            fact_refs,
            machine,
            absences,
            commits,
        })
    }

    /// Whether the lane has anything to join.
    pub fn is_empty(&self) -> bool {
        self.fact_refs.is_empty() && self.machine.is_empty()
    }

    /// The machine fact `id` names, as its full id and kind.
    fn machine_fact(&self, id: &str) -> Result<(String, String), String> {
        if let Some(kind) = self.machine.get(id) {
            return Ok((id.to_owned(), kind.clone()));
        }
        if self.absences.contains(id) {
            return Err(format!(
                "machine_id {id:?} names an absence, which joins nothing"
            ));
        }
        let hex = id.len() >= MIN_COMMIT_PREFIX && id.bytes().all(|b| b.is_ascii_hexdigit());
        if hex {
            let lower = id.to_ascii_lowercase();
            let matches: Vec<&String> = self
                .commits
                .iter()
                .filter(|commit| commit.starts_with(&lower))
                .collect();
            match matches.as_slice() {
                [commit] => return Ok(((*commit).clone(), "git-commit".to_owned())),
                [] => {}
                _ => {
                    return Err(format!(
                        "machine_id {id:?} is a prefix of {} commits",
                        matches.len()
                    ))
                }
            }
        }
        Err(format!("machine_id {id:?} names no machine fact"))
    }

    fn check(&self, join: &Join) -> Result<Value, String> {
        if join.schema != JOIN_SCHEMA {
            return Err(format!("schema {:?} is not {JOIN_SCHEMA}", join.schema));
        }
        if !RELATIONS.iter().any(|(name, _)| *name == join.relation) {
            return Err(format!("relation {:?} is not known", join.relation));
        }
        match (&join.fact_ref, &join.machine_id) {
            (None, None) => return Err("a join names neither fact_ref nor machine_id".into()),
            (Some(_), Some(_)) if join.relation == "unmatched" => {
                return Err("an unmatched join names exactly one of fact_ref and machine_id".into())
            }
            (None, _) | (_, None) if join.relation != "unmatched" => {
                return Err(format!(
                    "a {} join needs both fact_ref and machine_id",
                    join.relation
                ))
            }
            _ => {}
        }
        if let Some(note) = &join.note {
            let chars = note.chars().count();
            if chars > NOTE_MAX_CHARS {
                return Err(format!(
                    "note has {chars} characters, over {NOTE_MAX_CHARS}"
                ));
            }
        }
        if let Some(fact_ref) = &join.fact_ref {
            if !self.fact_refs.contains(fact_ref) {
                return Err(format!("fact_ref {fact_ref:?} names no verified fact"));
            }
        }
        let machine = join
            .machine_id
            .as_deref()
            .map(|id| self.machine_fact(id))
            .transpose()?;
        Ok(json!({
            "schema": JOIN_SCHEMA,
            "relation": join.relation,
            "fact_ref": join.fact_ref,
            "machine_id": machine.as_ref().map(|(id, _)| id),
            "machine_kind": machine.as_ref().map(|(_, kind)| kind),
            "note": join.note,
        }))
    }
}

/// Validate the lane's output against the facts it could name.
pub fn validate_reconcile_output(path: &Path, targets: &JoinTargets) -> ReconcileOutcome {
    let content = match read_text_bounded(path, OUTPUT_CAP_BYTES) {
        Ok(content) => content,
        Err(refusal) => {
            return ReconcileOutcome::Failed {
                reason: format!("reconcile output {} {refusal}", path.display()),
            }
        }
    };
    let lines: Vec<(usize, &str)> = content
        .lines()
        .enumerate()
        .map(|(index, line)| (index + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty())
        .collect();
    let end = lines
        .last()
        .and_then(|(_, line)| serde_json::from_str::<JoinEnd>(line).ok())
        .filter(|end| end.schema == JOIN_END_SCHEMA);
    let Some(end) = end else {
        return ReconcileOutcome::Failed {
            reason: format!("the last line is not a {JOIN_END_SCHEMA} record"),
        };
    };
    let body = &lines[..lines.len() - 1];
    let mut verified = Vec::new();
    let mut unresolved = Vec::new();
    for &(number, line) in body {
        let checked = serde_json::from_str::<Join>(line)
            .map_err(|error| error.to_string())
            .and_then(|join| targets.check(&join));
        match checked {
            Ok(join) => verified.push(join),
            Err(reason) => unresolved.push(json!({
                "line": number,
                "reason": reason,
                "join": serde_json::from_str::<Value>(line).unwrap_or_else(|_| line.into()),
            })),
        }
    }
    ReconcileOutcome::Covered {
        count_mismatch: (end.joins != body.len()).then_some(JoinCountMismatch {
            claimed: end.joins,
            counted: body.len(),
        }),
        verified,
        unresolved,
    }
}

/// Joins counted by relation.
pub fn relation_counts(verified: &[Value]) -> BTreeMap<String, usize> {
    let mut counts: BTreeMap<String, usize> = RELATIONS
        .iter()
        .map(|(name, _)| ((*name).to_owned(), 0))
        .collect();
    for join in verified {
        if let Some(relation) = join["relation"].as_str() {
            *counts.entry(relation.to_owned()).or_default() += 1;
        }
    }
    counts
}

/// Write the compact inputs the lane reads: for each verified fact its
/// `ref`, `kind`, `text` and any `subject` and `native_id`, and for each
/// machine fact that is not an absence its `id`, `kind` and `data`. A join
/// needs nothing else, and every other field is tokens the lane reasons
/// over.
pub fn write_compact_inputs(paths: &ReconcilePaths) -> Result<()> {
    let compact_fact = |fact: &Value| {
        let mut line = json!({"ref": fact["ref"], "kind": fact["kind"], "text": fact["text"]});
        for field in ["subject", "native_id"] {
            if fact[field].is_string() {
                line[field] = fact[field].clone();
            }
        }
        line
    };
    let compact_machine = |fact: &Value| {
        (fact["kind"] != "absence")
            .then(|| json!({"id": fact["id"], "kind": fact["kind"], "data": fact["data"]}))
    };
    let facts: String = json_lines(&paths.verified)?
        .iter()
        .map(|fact| format!("{}\n", compact_fact(fact)))
        .collect();
    let machine: String = json_lines(&paths.machine)?
        .iter()
        .filter(|fact| fact["schema"] == MACHINE_FACT_SCHEMA)
        .filter_map(compact_machine)
        .map(|fact| format!("{fact}\n"))
        .collect();
    let dir = paths
        .input_facts
        .parent()
        .expect("the compact inputs live in a directory");
    fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    fs::write(&paths.input_facts, facts)
        .with_context(|| format!("write {}", paths.input_facts.display()))?;
    fs::write(&paths.input_machine, machine)
        .with_context(|| format!("write {}", paths.input_machine.display()))
}

/// Write the lane's brief to `DIR/pickup/briefs/reconcile.md`.
pub fn write_brief(plan: &Plan) -> Result<PathBuf> {
    let paths = ReconcilePaths::new(&plan.bundle);
    fs::write(&paths.brief, reconcile_brief(&paths))
        .with_context(|| format!("write {}", paths.brief.display()))?;
    Ok(paths.brief)
}

/// The self-contained brief the reconciliation lane follows.
pub fn reconcile_brief(paths: &ReconcilePaths) -> String {
    let verified = paths.input_facts.display();
    let machine = paths.input_machine.display();
    let output = paths.output.display();
    let relations: String = RELATIONS
        .iter()
        .map(|(name, when)| format!("- `{name}`: {when}.\n"))
        .collect();
    format!(
        r#"# Pickup reconciliation

You compare facts taken from a recorded session with facts read from Arc,
the journal and Git, and write down how they relate.

## Files

- Read only these two files: `{verified}` and `{machine}`
- Write only this file: `{output}`

Read nothing else and write nothing else. Do not run git, network, journal or
Arc commands. Do not start other agents or delegate this work.

## The inputs

Each line of the first file is a verified fact from the session: its `ref`,
like `s0#12`, names it, with its `kind` and `text`. Each line of the second
file is a machine fact: its `id` names it (a change id, a debt event id, a
journal filename or a commit id), with its `kind` and `data`.

## What to write

Write one JSON object per line. Each join looks like this:

{{"schema":"{JOIN_SCHEMA}","relation":"confirms","fact_ref":"s0#12","machine_id":"...","note":"..."}}

Relations:

{relations}
- `confirms`, `contradicts` and `supersedes` need both `fact_ref` and
  `machine_id`.
- `unmatched` has exactly one of them: leave the other out.
- `fact_ref`: copy a `ref` from the first file exactly.
- `machine_id`: copy an `id` from the second file exactly. Never invent,
  shorten or build an id.
- `note`: why, in plain words, at most {NOTE_MAX_CHARS} characters.

Only join what the two files show. Facts that mention no change, debt,
journal artifact or commit need no join.

## Last line

The last line of the file must be this record, with how many join lines you
wrote:

{{"schema":"{JOIN_END_SCHEMA}","joins":0}}

## Reply

When the file is written, reply with one line: `reconcile: N joins`.
"#
    )
}
