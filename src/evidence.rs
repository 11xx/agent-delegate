//! Lineage evidence: the launches the run records hold, written in the open
//! `tapes-attribution-evidence/1` format (UTF-8 JSON Lines, a header first,
//! then one record per line).
//!
//! A run whose record names both its caller session and its executor session
//! states that the caller launched the executor. One `lineage` record is
//! written per distinct (caller, executor) pair, at tier `bound`, because the
//! producer launched the child itself and recorded both sessions.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;

use crate::store::RunMeta;

pub const SCHEMA: &str = "tapes-attribution-evidence/1";

const HARNESSES: [&str; 5] = ["antigravity", "claude", "codex", "pi", "opencode"];

#[derive(Debug, Clone, Serialize)]
struct Header<'a> {
    schema: &'a str,
    producer: String,
    written_at: String,
}

/// A session of one harness.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionRef {
    pub harness: String,
    pub id: String,
}

impl std::fmt::Display for SessionRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}:{}", self.harness, self.id)
    }
}

/// One `lineage` record: `parent` launched `child`.
#[derive(Debug, Clone, Serialize)]
pub struct Lineage {
    kind: &'static str,
    pub parent: SessionRef,
    pub child: SessionRef,
    tier: &'static str,
    at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subject: Option<String>,
}

/// Why a selected run wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Skip {
    MetadataUnreadable,
    NoCaller,
    UnrecognizedCallerHarness,
    NoExecutorSession,
    ExecutorIsCaller,
}

impl Skip {
    pub const ALL: [Skip; 5] = [
        Skip::MetadataUnreadable,
        Skip::NoCaller,
        Skip::UnrecognizedCallerHarness,
        Skip::NoExecutorSession,
        Skip::ExecutorIsCaller,
    ];

    pub fn reason(self) -> &'static str {
        match self {
            Skip::MetadataUnreadable => "metadata-unreadable",
            Skip::NoCaller => "no-caller",
            Skip::UnrecognizedCallerHarness => "unrecognized-caller-harness",
            Skip::NoExecutorSession => "no-executor-session",
            Skip::ExecutorIsCaller => "executor-is-caller",
        }
    }
}

/// A child session two or more different parents claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub child: SessionRef,
    pub parents: Vec<SessionRef>,
}

/// What an export selected, wrote and set aside.
#[derive(Debug, Clone, Default)]
pub struct Summary {
    pub selected: usize,
    pub written: usize,
    /// Runs whose pair an earlier selected run already states.
    pub repeated: usize,
    pub skipped: BTreeMap<Skip, usize>,
    pub conflicts: Vec<Conflict>,
}

impl Summary {
    pub fn render(&self) -> String {
        let skipped: usize = self.skipped.values().sum();
        let mut text = format!(
            "runs selected: {}\nrecords written: {}\nruns repeating a written pair: {}\nruns skipped: {skipped}\n",
            self.selected, self.written, self.repeated
        );
        for reason in Skip::ALL {
            let count = self.skipped.get(&reason).copied().unwrap_or(0);
            text.push_str(&format!("  {}: {count}\n", reason.reason()));
        }
        text.push_str(&format!("conflicts: {}\n", self.conflicts.len()));
        for conflict in &self.conflicts {
            let parents: Vec<_> = conflict.parents.iter().map(ToString::to_string).collect();
            text.push_str(&format!(
                "  child {} claimed by {}\n",
                conflict.child,
                parents.join(", ")
            ));
        }
        text
    }
}

/// The records an export holds, in output order, and its summary.
#[derive(Debug, Clone, Default)]
pub struct Export {
    pub records: Vec<Lineage>,
    pub summary: Summary,
}

impl Export {
    /// The file: the header, then one line per record.
    pub fn render(&self, written_at: DateTime<Utc>) -> String {
        let header = Header {
            schema: SCHEMA,
            producer: format!("agent-delegate/{}", env!("CARGO_PKG_VERSION")),
            written_at: instant(written_at),
        };
        let mut text = line(&header);
        for record in &self.records {
            text.push_str(&line(record));
        }
        text
    }
}

fn line(value: &impl Serialize) -> String {
    let mut text = serde_json::to_string(value).expect("evidence records serialize");
    text.push('\n');
    text
}

fn instant(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

/// One selected run: its handle, and its record when that was readable.
pub struct SelectedRun {
    pub handle: String,
    pub meta: Option<RunMeta>,
}

/// Export the lineage the selected runs record.
pub fn export(runs: Vec<SelectedRun>) -> Export {
    let mut summary = Summary {
        selected: runs.len(),
        ..Summary::default()
    };
    // The earliest run states each pair; its handle breaks a tie in start time.
    let mut pairs: BTreeMap<(SessionRef, SessionRef), (DateTime<Utc>, String, RunMeta)> =
        BTreeMap::new();
    for run in runs {
        let Some(meta) = run.meta else {
            *summary.skipped.entry(Skip::MetadataUnreadable).or_default() += 1;
            continue;
        };
        let pair = match launch(&meta) {
            Ok(pair) => pair,
            Err(reason) => {
                *summary.skipped.entry(reason).or_default() += 1;
                continue;
            }
        };
        let key = (meta.start_timestamp, run.handle);
        match pairs.get_mut(&pair) {
            Some(held) => {
                summary.repeated += 1;
                if key < (held.0, held.1.clone()) {
                    *held = (key.0, key.1, meta);
                }
            }
            None => {
                pairs.insert(pair, (key.0, key.1, meta));
            }
        }
    }

    let mut records: Vec<_> = pairs
        .into_iter()
        .map(|((parent, child), (at, _, meta))| {
            let subject = meta
                .arc
                .as_ref()
                .and_then(|arc| arc.change.clone().or_else(|| arc.journal.clone()))
                .filter(|subject| !subject.is_empty());
            Lineage {
                kind: "lineage",
                parent,
                child,
                tier: "bound",
                at: instant(at),
                label: Some(meta.label).filter(|label| !label.is_empty()),
                subject,
            }
        })
        .collect();
    // The instants print to the nanosecond in one fixed-width form, so
    // sorting the printed text orders them as a reader sees them.
    records.sort_by(|left, right| {
        (&left.at, &left.parent, &left.child).cmp(&(&right.at, &right.parent, &right.child))
    });

    let mut parents: BTreeMap<&SessionRef, BTreeSet<&SessionRef>> = BTreeMap::new();
    for record in &records {
        parents
            .entry(&record.child)
            .or_default()
            .insert(&record.parent);
    }
    summary.conflicts = parents
        .into_iter()
        .filter(|(_, claimants)| claimants.len() > 1)
        .map(|(child, claimants)| Conflict {
            child: child.clone(),
            parents: claimants.into_iter().cloned().collect(),
        })
        .collect();
    summary.written = records.len();
    Export { records, summary }
}

/// The (caller, executor) pair a run states, or why it states none.
fn launch(meta: &RunMeta) -> Result<(SessionRef, SessionRef), Skip> {
    let caller = meta
        .caller
        .as_ref()
        .filter(|caller| !caller.session.is_empty())
        .ok_or(Skip::NoCaller)?;
    if !HARNESSES.contains(&caller.harness.as_str()) {
        return Err(Skip::UnrecognizedCallerHarness);
    }
    let executor = meta
        .session_id
        .as_deref()
        .filter(|session| !session.is_empty())
        .ok_or(Skip::NoExecutorSession)?;
    let parent = SessionRef {
        harness: caller.harness.clone(),
        id: caller.session.clone(),
    };
    let child = SessionRef {
        harness: meta.backend.clone(),
        id: executor.to_owned(),
    };
    if parent == child {
        return Err(Skip::ExecutorIsCaller);
    }
    Ok((parent, child))
}
