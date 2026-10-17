//! `pickup-fact/1` and `pickup-coverage/1`: the lane output a pickup scout
//! writes, and its syntactic validation.
//!
//! A lane output is JSON lines: zero or more facts, then one coverage record
//! as the last line. Validation checks shape only; whether a reference
//! resolves to a turn is the job of `tapes locate`.

use crate::pickup_io::read_text_bounded;
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const FACT_SCHEMA: &str = "pickup-fact/1";
pub const COVERAGE_SCHEMA: &str = "pickup-coverage/1";
pub const FACT_TEXT_MAX_CHARS: usize = 400;
/// Largest lane output read. A lane is at most 4 MiB of projected turns, and
/// its facts restate a share of it in at most 400 characters each.
pub const LANE_OUTPUT_CAP_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FactKind {
    OperatorDirection,
    Decision,
    Claim,
    Verification,
    Debt,
    Write,
    SideEffect,
    Correction,
    NextAction,
    Question,
}

impl FactKind {
    pub const ALL: [FactKind; 10] = [
        FactKind::OperatorDirection,
        FactKind::Decision,
        FactKind::Claim,
        FactKind::Verification,
        FactKind::Debt,
        FactKind::Write,
        FactKind::SideEffect,
        FactKind::Correction,
        FactKind::NextAction,
        FactKind::Question,
    ];

    pub fn name(self) -> &'static str {
        match self {
            FactKind::OperatorDirection => "operator-direction",
            FactKind::Decision => "decision",
            FactKind::Claim => "claim",
            FactKind::Verification => "verification",
            FactKind::Debt => "debt",
            FactKind::Write => "write",
            FactKind::SideEffect => "side-effect",
            FactKind::Correction => "correction",
            FactKind::NextAction => "next-action",
            FactKind::Question => "question",
        }
    }

    /// When a scout uses this kind, in one line.
    pub fn guidance(self) -> &'static str {
        match self {
            FactKind::OperatorDirection => "the operator asks for, forbids, or limits something",
            FactKind::Decision => "a choice is settled between options",
            FactKind::Claim => "someone states something is true, without a tool showing it",
            FactKind::Verification => "a check runs and shows a result (a test, a build, a gate)",
            FactKind::Debt => "work is deferred, skipped, or left owed",
            FactKind::Write => "a file or repository is changed (an edit, a commit)",
            FactKind::SideEffect => {
                "something outside the repository is changed (a push, an install, a message, a service)"
            }
            FactKind::Correction => "an earlier statement or action is found wrong or undone",
            FactKind::NextAction => "a step is named as the next thing to do",
            FactKind::Question => {
                "a question is put to the operator and the lane never shows the answer"
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FactStatus {
    Observed,
    Claimed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fact {
    pub schema: String,
    pub lane: String,
    pub kind: FactKind,
    #[serde(rename = "ref")]
    pub reference: String,
    pub text: String,
    pub status: FactStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefRange {
    pub first: String,
    pub last: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub schema: String,
    pub lane: String,
    pub assigned: RefRange,
    pub read: RefRange,
    pub omissions: Vec<String>,
    pub failures: Vec<String>,
    pub truncated: bool,
    pub unresolved: Vec<String>,
    pub facts: usize,
}

/// The lane a validated output belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneSpec {
    pub id: String,
    pub source: String,
    pub assigned: RefRange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidLine {
    /// One-based line number in the lane output.
    pub line: usize,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CountMismatch {
    /// The coverage record's `facts`.
    pub claimed: usize,
    /// The valid fact lines.
    pub counted: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneOutcome {
    Covered {
        facts: Vec<Fact>,
        invalid: Vec<InvalidLine>,
        coverage: Box<Coverage>,
        /// Set when the coverage record's `facts` differs from the valid fact
        /// lines; the lines are trusted.
        count_mismatch: Option<CountMismatch>,
    },
    /// No usable coverage record: the lane must be run again.
    Failed {
        reason: String,
        facts: Vec<Fact>,
        invalid: Vec<InvalidLine>,
    },
}

/// Split `<key>#<ordinal>` into its key and ordinal.
pub fn parse_ref(reference: &str) -> Option<(&str, u64)> {
    let (key, ordinal) = reference.split_once('#')?;
    let key_ok = !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    let ordinal_ok = !ordinal.is_empty() && ordinal.bytes().all(|b| b.is_ascii_digit());
    if !key_ok || !ordinal_ok {
        return None;
    }
    Some((key, ordinal.parse().ok()?))
}

fn check_ref(field: &str, reference: &str, source: &str) -> Result<(), String> {
    match parse_ref(reference) {
        None => Err(format!(
            "{field} {reference:?} is not a <key>#<ordinal> reference"
        )),
        Some((key, _)) if key != source => Err(format!(
            "{field} {reference:?} cites source {key}, not this lane's source {source}"
        )),
        Some(_) => Ok(()),
    }
}

fn check_fact(fact: &Fact, lane: &LaneSpec) -> Result<(), String> {
    if fact.schema != FACT_SCHEMA {
        return Err(format!("schema {:?} is not {FACT_SCHEMA}", fact.schema));
    }
    if fact.lane != lane.id {
        return Err(format!("lane {:?} is not {:?}", fact.lane, lane.id));
    }
    check_ref("ref", &fact.reference, &lane.source)?;
    let chars = fact.text.chars().count();
    if chars > FACT_TEXT_MAX_CHARS {
        return Err(format!(
            "text has {chars} characters, over {FACT_TEXT_MAX_CHARS}"
        ));
    }
    for superseded in fact.supersedes.iter().flatten() {
        if parse_ref(superseded).is_none() {
            return Err(format!(
                "supersedes {superseded:?} is not a <key>#<ordinal> reference"
            ));
        }
    }
    Ok(())
}

fn check_coverage(coverage: &Coverage, lane: &LaneSpec) -> Result<(), String> {
    if coverage.lane != lane.id {
        return Err(format!(
            "coverage lane {:?} is not {:?}",
            coverage.lane, lane.id
        ));
    }
    if coverage.assigned != lane.assigned {
        return Err(format!(
            "coverage assigned {}..{} is not the lane's {}..{}",
            coverage.assigned.first,
            coverage.assigned.last,
            lane.assigned.first,
            lane.assigned.last
        ));
    }
    check_ref("read.first", &coverage.read.first, &lane.source)?;
    check_ref("read.last", &coverage.read.last, &lane.source)?;
    let ordinal = |reference: &str| parse_ref(reference).map(|(_, ordinal)| ordinal);
    let (Some(first), Some(last)) = (ordinal(&coverage.read.first), ordinal(&coverage.read.last))
    else {
        unreachable!("read refs were checked above");
    };
    let assigned = (
        ordinal(&lane.assigned.first).unwrap_or(0),
        ordinal(&lane.assigned.last).unwrap_or(u64::MAX),
    );
    if first > last || first < assigned.0 || last > assigned.1 {
        return Err(format!(
            "read {}..{} is not a range inside the assigned {}..{}",
            coverage.read.first, coverage.read.last, lane.assigned.first, lane.assigned.last
        ));
    }
    for unresolved in &coverage.unresolved {
        if parse_ref(unresolved).is_none() {
            return Err(format!(
                "unresolved {unresolved:?} is not a <key>#<ordinal> reference"
            ));
        }
    }
    Ok(())
}

fn line_schema(line: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    value.get("schema")?.as_str().map(str::to_owned)
}

/// Validate one lane output file against its lane.
pub fn validate_lane_output(path: &Path, lane: &LaneSpec) -> LaneOutcome {
    let content = match read_text_bounded(path, LANE_OUTPUT_CAP_BYTES) {
        Ok(content) => content,
        Err(refusal) => {
            return LaneOutcome::Failed {
                reason: format!("lane output {} {refusal}", path.display()),
                facts: Vec::new(),
                invalid: Vec::new(),
            }
        }
    };
    let lines: Vec<(usize, &str)> = content
        .lines()
        .enumerate()
        .map(|(index, line)| (index + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty())
        .collect();
    let last = lines
        .last()
        .filter(|(_, line)| line_schema(line).as_deref() == Some(COVERAGE_SCHEMA));
    let body = if last.is_some() {
        &lines[..lines.len() - 1]
    } else {
        &lines[..]
    };

    let mut facts = Vec::new();
    let mut invalid = Vec::new();
    for &(number, line) in body {
        let checked = serde_json::from_str::<Fact>(line)
            .map_err(|error| error.to_string())
            .and_then(|fact| check_fact(&fact, lane).map(|()| fact));
        match checked {
            Ok(fact) => facts.push(fact),
            Err(reason) => invalid.push(InvalidLine {
                line: number,
                reason,
            }),
        }
    }

    let Some(&(number, line)) = last else {
        return LaneOutcome::Failed {
            reason: format!("the last line is not a {COVERAGE_SCHEMA} record"),
            facts,
            invalid,
        };
    };
    let coverage = serde_json::from_str::<Coverage>(line)
        .map_err(|error| error.to_string())
        .and_then(|coverage| check_coverage(&coverage, lane).map(|()| coverage));
    match coverage {
        Ok(coverage) => LaneOutcome::Covered {
            count_mismatch: (coverage.facts != facts.len()).then_some(CountMismatch {
                claimed: coverage.facts,
                counted: facts.len(),
            }),
            coverage: Box::new(coverage),
            facts,
            invalid,
        },
        Err(reason) => LaneOutcome::Failed {
            reason: format!("coverage record on line {number}: {reason}"),
            facts,
            invalid,
        },
    }
}
