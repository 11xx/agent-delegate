//! Hosted runs: a provider-supervised backend. A hosted run's truth is a
//! provider session reached through an external adapter command
//! (`hosted-provider session create|find|observe`), not a local child
//! process, so it has no systemd scope, child PID, native recording or stall
//! clock.
//!
//! The run record is reserved durably before the adapter is invoked, and the
//! attempt is recorded durably before the request is sent. A handle sends at
//! most one create request; an uncertain answer is settled by a provider read
//! (`reconcile`), never by a second create. A dispatched run is watched to a
//! final state by [`crate::hosted_watch`].

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::events::Caller;
use crate::store::{RunMeta, RunMode, RunPaths, RunStore};
use crate::Route;

pub const HOSTED_RUN_VERSION: u32 = 1;
pub const DISPATCH_SCHEMA: &str = "agent-remote-hosted-dispatch/1";
pub const HOSTED_STATUS_SCHEMA: &str = "agent-delegate-hosted-status/1";
/// The bound on one adapter invocation unless the caller names another.
pub const DEFAULT_ADAPTER_TIMEOUT_SECS: u64 = 600;
/// The longest adapter bound a caller may set: one day.
pub const MAX_ADAPTER_TIMEOUT_SECS: u64 = 86_400;
/// The default label, so a hosted handle names its kind.
pub const DEFAULT_LABEL: &str = "hosted";

const DISPATCH_LIMIT: u64 = 1 << 20;
const STDOUT_LIMIT: usize = 1 << 20;
const STDERR_LIMIT: usize = 64 << 10;
const DETAIL_LIMIT: usize = 200;
const SESSION_ID_LIMIT: usize = 200;
/// How long a launcher may outlive its adapter's bound before a reader stops
/// treating its create as in flight.
const LAUNCHER_GRACE_SECS: i64 = 60;

/// The state of a hosted run's provider session as this handle knows it.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum HostedState {
    Reserved,
    Uncertain,
    Dispatched,
    Refused,
    NotCreated,
    TurnEnded,
    TurnFailed,
    Archived,
}

impl HostedState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Uncertain => "uncertain",
            Self::Dispatched => "dispatched",
            Self::Refused => "refused",
            Self::NotCreated => "not-created",
            Self::TurnEnded => "turn-ended",
            Self::TurnFailed => "turn-failed",
            Self::Archived => "archived",
        }
    }

    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Reserved => {
                "the run record is reserved; no create request has been sent"
            }
            Self::Uncertain => {
                "a create request may have reached the provider and no answer settled it; a session may exist"
            }
            Self::Dispatched => {
                "the provider accepted the session and work proceeds remotely, awaiting collection; this is not completion, task success or delivery"
            }
            Self::Refused => {
                "the provider or its CLI definitively created no session for this request"
            }
            Self::NotCreated => "no session exists for this request",
            Self::TurnEnded => {
                "the session went idle after a result newer than every input, and that result was not an error; never task success or delivery: collection decides the work's outcome"
            }
            Self::TurnFailed => {
                "the session went idle after a result newer than every input, and that result was an error; collection decides the work's outcome"
            }
            Self::Archived => "the provider session was archived before a turn ended",
        }
    }

    /// Whether the run still holds its dispatch record: another hosted launch
    /// of the same record refuses while one does, since a session may exist.
    pub const fn holds_dispatch(self) -> bool {
        !matches!(self, Self::Refused | Self::NotCreated)
    }

    /// Whether the state never changes again.
    pub const fn is_final(self) -> bool {
        matches!(
            self,
            Self::Refused | Self::NotCreated | Self::TurnEnded | Self::TurnFailed | Self::Archived
        )
    }

    /// The run-event terminal kind and retained status of a final state.
    /// `turn-ended` and `turn-failed` end as `exited` with status 0 and 1;
    /// the others end as a kind whose caller status is 126.
    pub const fn terminal(self) -> Option<(&'static str, i32)> {
        match self {
            Self::TurnEnded => Some(("exited", 0)),
            Self::TurnFailed => Some(("exited", 1)),
            Self::Archived => Some(("executor-lost", 1)),
            Self::Refused | Self::NotCreated => Some(("launch-failed", 1)),
            Self::Reserved | Self::Uncertain | Self::Dispatched => None,
        }
    }

    /// The exit status `wait` and `follow` return at this final state, by the
    /// retained-terminal rule: an `exited` kind returns its status and every
    /// other kind 126.
    pub const fn caller_status(self) -> Option<i32> {
        match self {
            Self::TurnEnded => Some(0),
            Self::TurnFailed => Some(1),
            Self::Archived | Self::Refused | Self::NotCreated => Some(126),
            Self::Reserved | Self::Uncertain | Self::Dispatched => None,
        }
    }
}

/// The adapter subcommand an observation came from.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum AdapterCommand {
    Create,
    Find,
    Observe,
}

impl AdapterCommand {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Find => "find",
            Self::Observe => "observe",
        }
    }
}

/// One adapter answer, or failure to answer, and the state it produced.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct HostedObservation {
    pub command: AdapterCommand,
    /// The outcome the adapter's document named, when it named a known one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    pub state: HostedState,
    /// When agent-delegate read the answer.
    pub observed_at: DateTime<Utc>,
    /// A fixed category, present when the outcome alone does not explain the
    /// state: the document was missing, unparseable, contradictory or late.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The adapter's own classified reason for a refused, uncertain or
    /// unavailable outcome, bounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The adapter's `observed_at`, as it reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter_observed_at: Option<String>,
    /// The private retained answer, a file in the run directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
}

/// The hosted part of a run record.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct HostedRun {
    pub version: u32,
    /// The state as last written. [`HostedRun::effective`] is what a reader
    /// reports.
    pub state: HostedState,
    pub request_id: String,
    pub dispatch_digest: String,
    /// The retained copy of the dispatch record the adapter is handed.
    pub dispatch_path: PathBuf,
    /// The caller's `--dispatch` value, retained for provenance.
    pub dispatch_source: String,
    pub adapter: PathBuf,
    /// The create invocation's arguments; `adapter` is the program.
    pub adapter_argv: Vec<String>,
    pub adapter_timeout_secs: u64,
    pub checkout: PathBuf,
    pub reserved_at: DateTime<Utc>,
    pub launcher_pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launcher_start_time_ticks: Option<u64>,
    /// Set durably before the create request is sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_started_at: Option<DateTime<Utc>>,
    /// The provider session, once an answer established it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Every create and find answer in order, and the observe answer that
    /// settled a final state; the last one produced `state`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observations: Vec<HostedObservation>,
    /// What watching the provider session has seen, once a watcher asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watch: Option<HostedWatch>,
}

/// What `session observe` answers have shown about a dispatched run's
/// provider session. Every field is written under the run's watch lock.
#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct HostedWatch {
    /// The `--after` of the next observe call: the highest event sequence
    /// number an observed answer reported.
    pub cursor: u64,
    /// The highest sequence number of an `input` event seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_seq: Option<u64>,
    /// The highest sequence number of a `result` event seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_seq: Option<u64>,
    /// The newest result's facts: `subtype`, `is_error`, `num_turns`,
    /// `duration_ms` and `total_cost_usd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// The provider's `session_status` in the newest observed answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_status: Option<String>,
    /// The session's `last_event_at`, as the provider reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<String>,
    /// The session's usage; `cost_usd` is a list-price estimate, not a charge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    /// When the newest observed answer was read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<DateTime<Utc>>,
    /// When the newest answer of any outcome was read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_at: Option<DateTime<Utc>>,
    /// The session required action in the newest observed answer.
    #[serde(default)]
    pub needs_input: bool,
    /// Events seen, by kind.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub event_counts: BTreeMap<String, u64>,
    /// Every observe answer read, whether or not it was kept.
    #[serde(default)]
    pub answers: u64,
    /// Answers kept in the run directory because they added events or
    /// changed the state or whether input is needed.
    #[serde(default)]
    pub kept: u64,
    /// The newest kept answer's file in the run directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_kept: Option<String>,
    /// Answers that were not a usable observation.
    #[serde(default)]
    pub unavailable: u64,
    /// Unavailable answers since the newest observed one.
    #[serde(default)]
    pub unavailable_streak: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_unavailable: Option<UnavailableAnswer>,
}

/// An observe answer that observed nothing usable, and why.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct UnavailableAnswer {
    /// The adapter's reason for an `unavailable` outcome, or a fixed
    /// category for an answer that was not a usable document.
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub at: DateTime<Utc>,
}

/// The state a reader reports, and why when the record alone does not say.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Effective {
    pub state: HostedState,
    pub reason: Option<&'static str>,
    /// A create request is outstanding from a live launcher.
    pub in_flight: bool,
}

impl HostedRun {
    /// A reserved record whose attempt started without a recorded answer is
    /// uncertain. One whose launcher ended before the attempt sent nothing.
    pub fn effective(&self) -> Effective {
        let settled = |state, reason| Effective {
            state,
            reason,
            in_flight: false,
        };
        if self.state != HostedState::Reserved {
            return settled(self.state, None);
        }
        match self.attempt_started_at {
            Some(started) if self.launcher_running(Some(started)) => Effective {
                state: HostedState::Uncertain,
                reason: Some("create-in-flight"),
                in_flight: true,
            },
            Some(_) => settled(HostedState::Uncertain, Some("attempt-without-answer")),
            None if self.launcher_running(None) => settled(HostedState::Reserved, None),
            None => settled(HostedState::NotCreated, Some("launch-ended-before-attempt")),
        }
    }

    /// Whether the launching process may still record an answer. A launcher
    /// whose identity cannot be read counts as running until its adapter's
    /// bound and a grace period have passed since the attempt.
    fn launcher_running(&self, attempt: Option<DateTime<Utc>>) -> bool {
        let identity = self
            .launcher_start_time_ticks
            .map(|start| crate::process::recorded_process_alive(self.launcher_pid, start));
        let within_bound = attempt.is_none_or(|started| {
            let bound = self.adapter_timeout_secs.min(MAX_ADAPTER_TIMEOUT_SECS) as i64;
            Utc::now() < started + chrono::Duration::seconds(bound + LAUNCHER_GRACE_SECS)
        });
        identity.unwrap_or(within_bound) && within_bound
    }

    /// The time of the newest adapter answer, when one was recorded.
    pub fn last_observed_at(&self) -> Option<DateTime<Utc>> {
        let recorded = self
            .observations
            .last()
            .map(|observation| observation.observed_at);
        let watched = self.watch.as_ref().and_then(|watch| watch.answered_at);
        recorded.max(watched)
    }
}

/// Whether `meta` records a hosted run.
pub fn is_hosted(meta: &RunMeta) -> bool {
    meta.hosted.is_some()
}

/// The refusal of a command that would steer, stop or restart a hosted run.
pub fn unwatched(handle: &str, command: &str) -> anyhow::Error {
    anyhow!(
        "{command} is refused for hosted run {handle}: its truth is a provider session that \
agent-delegate observes but cannot act on, since steering and cancelling a hosted session are \
not built, and it has no local process. Watch it with `agent-delegate wait {handle}`, \
`agent-delegate follow {handle}` or `agent-delegate events --run {handle}`, and read it with \
`agent-delegate status {handle}`; an uncertain run is settled with `agent-delegate reconcile {handle}`."
    )
}

/// Refuse `command` when `paths` holds a hosted run.
pub fn refuse_unwatched(paths: &RunPaths, command: &str) -> Result<()> {
    match paths.read_meta() {
        Ok(meta) if is_hosted(&meta) => Err(unwatched(&paths.handle, command)),
        _ => Ok(()),
    }
}

/// The request ID a handle's create carries. It names the handle and holds
/// no secret.
pub fn request_id(handle: &str) -> String {
    format!("agent-delegate-{handle}")
}

/// The fields of an `agent-remote-hosted-dispatch/1` record this backend
/// reads, with the record's identity.
#[derive(Debug, Clone)]
pub struct DispatchRecord {
    /// SHA-256 of the record's canonical form, lowercase hex.
    pub digest: String,
    pub bytes: Vec<u8>,
    pub model: String,
    pub effort: String,
    pub opening_message_sha256: String,
}

impl DispatchRecord {
    /// Read and validate a dispatch record. It refuses a record that is not
    /// one JSON object of the named schema, or whose fields this backend
    /// reads are missing or malformed.
    pub fn read(path: &Path) -> Result<Self> {
        let file =
            File::open(path).with_context(|| format!("read dispatch record {}", path.display()))?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            bail!("dispatch record {} is not a regular file", path.display());
        }
        let mut bytes = Vec::new();
        file.take(DISPATCH_LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > DISPATCH_LIMIT {
            bail!(
                "dispatch record {} exceeds {DISPATCH_LIMIT} bytes",
                path.display()
            );
        }
        Self::parse(bytes).with_context(|| format!("dispatch record {}", path.display()))
    }

    pub fn parse(bytes: Vec<u8>) -> Result<Self> {
        let value: Value = serde_json::from_slice(&bytes)
            .context("not one JSON document (NaN and Infinity are not JSON)")?;
        let object = value.as_object().context("not a JSON object")?;
        let schema = object.get("schema").and_then(Value::as_str);
        if schema != Some(DISPATCH_SCHEMA) {
            bail!("schema is {schema:?}; expected {DISPATCH_SCHEMA:?}");
        }
        for section in [
            "repository",
            "source",
            "packet",
            "task",
            "authority",
            "route",
            "budget",
            "environment",
            "prepared",
        ] {
            if !object.get(section).is_some_and(Value::is_object) {
                bail!("{section} is missing or not an object");
            }
        }
        let text = |pointer: &str| -> Result<String> {
            value
                .pointer(pointer)
                .and_then(Value::as_str)
                .filter(|text| !text.trim().is_empty())
                .map(str::to_owned)
                .with_context(|| format!("{} is missing or not a nonempty string", &pointer[1..]))
        };
        for pointer in ["/source/revision", "/source/tree"] {
            if !is_hex(&text(pointer)?, 40) {
                bail!("{} is not a full 40-hex object id", &pointer[1..]);
            }
        }
        let input_ref = text("/source/input_ref")?;
        let result_ref = text("/source/result_ref")?;
        for (name, reference) in [("input_ref", &input_ref), ("result_ref", &result_ref)] {
            if !reference.starts_with("refs/heads/") {
                bail!("source.{name} {reference:?} is not a full refs/heads/ ref");
            }
        }
        if input_ref == result_ref {
            bail!("source.result_ref equals source.input_ref");
        }
        text("/task/receipt_path")?;
        if text("/authority/publication")? != "none" {
            bail!("authority.publication must be \"none\"");
        }
        let opening_message_sha256 = text("/task/opening_message/sha256")?;
        if !is_hex(&opening_message_sha256, 64) {
            bail!("task.opening_message.sha256 is not a lowercase SHA-256");
        }
        Ok(Self {
            digest: canonical_digest(&value),
            model: text("/route/model")?,
            effort: text("/route/effort")?,
            opening_message_sha256,
            bytes,
        })
    }
}

fn is_hex(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// SHA-256 of a JSON value's canonical form: keys sorted, `,` and `:` with no
/// whitespace, strings as UTF-8 with only `"`, `\` and control characters
/// escaped, and numbers as Python's `json.dumps` writes them.
pub fn canonical_digest(value: &Value) -> String {
    let mut text = String::new();
    write_canonical(value, &mut text);
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => match (number.as_i64(), number.as_u64(), number.as_f64()) {
            (Some(integer), _, _) => out.push_str(&integer.to_string()),
            (None, Some(integer), _) => out.push_str(&integer.to_string()),
            (None, None, Some(float)) => out.push_str(&python_float(float)),
            (None, None, None) => out.push_str(&number.to_string()),
        },
        Value::String(text) => write_canonical_string(text, out),
        Value::Array(values) => {
            out.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical(value, out);
            }
            out.push(']');
        }
        Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_string(key, out);
                out.push(':');
                write_canonical(&object[key], out);
            }
            out.push('}');
        }
    }
}

fn write_canonical_string(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            control if (control as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", control as u32));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

/// A finite float as Python's `repr` writes it: the shortest round-trip
/// digits, fixed notation for decimal exponents from -4 to 15 and `e+XX` or
/// `e-XX` beyond them.
fn python_float(value: f64) -> String {
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("Rust's LowerExp always writes an exponent");
    let exponent: i32 = exponent.parse().expect("an integer exponent");
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let point = exponent + 1;
    let body = if !(-3..=16).contains(&point) {
        let (first, rest) = digits.split_at(1);
        let fraction = if rest.is_empty() {
            String::new()
        } else {
            format!(".{rest}")
        };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        format!("{first}{fraction}e{exponent_sign}{:02}", exponent.abs())
    } else if point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}.0", "0".repeat(point as usize - digits.len()))
    } else {
        let (whole, fraction) = digits.split_at(point as usize);
        format!("{whole}.{fraction}")
    };
    format!("{sign}{body}")
}

/// Resolve the adapter: `--hosted-adapter` when given, else `hosted_adapter`
/// from the configuration. A relative path refuses, as does a path that is
/// not an executable regular file.
pub fn resolve_adapter(flag: Option<&Path>) -> Result<PathBuf> {
    let (adapter, source) = match flag {
        Some(path) => (path.to_path_buf(), "--hosted-adapter".to_owned()),
        None => {
            let config = crate::config::load()?;
            let source = format!("hosted_adapter in {}", crate::config::path()?.display());
            match config.hosted_adapter {
                Some(path) => (path, source),
                None => bail!(
                    "no hosted adapter is configured: set hosted_adapter to an absolute path in {} or pass --hosted-adapter PATH",
                    crate::config::path()?.display()
                ),
            }
        }
    };
    if !adapter.is_absolute() {
        bail!(
            "{source} must be an absolute path; {} is relative",
            adapter.display()
        );
    }
    let metadata = fs::metadata(&adapter)
        .with_context(|| format!("{source} {} is not readable", adapter.display()))?;
    use std::os::unix::fs::PermissionsExt;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        bail!(
            "{source} {} is not an executable regular file",
            adapter.display()
        );
    }
    Ok(adapter)
}

/// Everything a hosted launch needs once its flags are parsed.
pub struct LaunchRequest {
    pub route: Route,
    pub brief: PathBuf,
    pub dispatch: PathBuf,
    pub adapter: PathBuf,
    pub checkout: PathBuf,
    pub label: String,
    pub caller: Option<Caller>,
    pub caller_candidates: Vec<Caller>,
    pub adapter_timeout_secs: u64,
}

/// A hosted launch whose run was reserved.
pub struct Launched {
    pub paths: RunPaths,
    pub meta: RunMeta,
}

/// Validate a hosted launch, reserve its run durably, record the attempt
/// durably, invoke the adapter's create once and record its answer. Every
/// refusal before the reservation leaves the store unchanged.
pub fn launch(store: &RunStore, request: LaunchRequest) -> Result<Launched> {
    let brief_bytes = fs::read(&request.brief)
        .with_context(|| format!("read brief {}", request.brief.display()))?;
    let brief = String::from_utf8(brief_bytes)
        .with_context(|| format!("brief {} is not UTF-8", request.brief.display()))?;
    let dispatch = DispatchRecord::read(&request.dispatch)?;
    if dispatch.model != request.route.model || dispatch.effort != request.route.effort {
        bail!(
            "refused before reservation: the dispatch record requests model {:?} at effort {:?}, \
but profile {:?} resolves to model {:?} at effort {:?} on the claude backend",
            dispatch.model,
            dispatch.effort,
            request.route.profile,
            request.route.model,
            request.route.effort
        );
    }
    let brief_digest = format!("{:x}", Sha256::digest(brief.as_bytes()));
    if brief_digest != dispatch.opening_message_sha256 {
        bail!(
            "refused before reservation: the brief's SHA-256 {brief_digest} differs from the \
dispatch record's task.opening_message.sha256 {}",
            dispatch.opening_message_sha256
        );
    }
    if !(1..=MAX_ADAPTER_TIMEOUT_SECS).contains(&request.adapter_timeout_secs) {
        bail!("--hosted-timeout must be from 1 to {MAX_ADAPTER_TIMEOUT_SECS} seconds");
    }

    let (paths, _) = {
        let _lock = lock_store(store)?;
        refuse_held_dispatch(store, &dispatch.digest)?;
        reserve(store, &request, &dispatch, &brief)?
    };

    let attempt = Utc::now();
    let meta = paths.try_modify_meta(|meta| {
        let hosted = meta.hosted.as_mut().context("hosted record vanished")?;
        if hosted.state != HostedState::Reserved || hosted.attempt_started_at.is_some() {
            bail!("hosted run {} already attempted its create", paths.handle);
        }
        hosted.attempt_started_at = Some(attempt);
        Ok(())
    })?;
    sync_directory(&paths.dir)?;

    let hosted = meta.hosted.as_ref().expect("a reserved hosted run");
    let answer = run_adapter(
        &hosted.adapter,
        &hosted.adapter_argv,
        &hosted.checkout,
        Duration::from_secs(hosted.adapter_timeout_secs),
    );
    let retained = retain_answer(&paths, AdapterCommand::Create, &answer, 1);
    let (observation, session_id) = interpret_create(&answer, &hosted.request_id, retained);
    let meta = record_observation(&paths, observation, session_id)?;
    Ok(Launched { paths, meta })
}

/// Append one observation. A create answer that establishes a session wins
/// over any state that is not final by watching; any other answer applies
/// only to a run that is still reserved or uncertain.
fn record_observation(
    paths: &RunPaths,
    observation: HostedObservation,
    session_id: Option<String>,
) -> Result<RunMeta> {
    let meta = paths.try_modify_meta(|meta| {
        let hosted = meta.hosted.as_mut().context("hosted record vanished")?;
        let watched_final = matches!(
            hosted.state,
            HostedState::TurnEnded | HostedState::TurnFailed | HostedState::Archived
        );
        let applies = (observation.state == HostedState::Dispatched && !watched_final)
            || matches!(hosted.state, HostedState::Reserved | HostedState::Uncertain);
        if applies {
            hosted.state = observation.state;
            if session_id.is_some() {
                hosted.session_id = session_id.clone();
            }
        }
        hosted.observations.push(observation.clone());
        Ok(())
    })?;
    sync_directory(&paths.dir)?;
    Ok(meta)
}

fn lock_store(store: &RunStore) -> Result<File> {
    fs::create_dir_all(store.root())
        .with_context(|| format!("create run store {}", store.root().display()))?;
    let path = store.root().join("hosted.lock");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("open hosted lock {}", path.display()))?;
    use std::os::fd::AsRawFd;
    loop {
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(lock);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error).context("lock hosted dispatches");
        }
    }
}

/// Refuse a launch of a dispatch record another run still holds: a second
/// create for the same record could start a second session.
fn refuse_held_dispatch(store: &RunStore, digest: &str) -> Result<()> {
    for paths in store.list_paths()? {
        let meta = match paths.read_meta() {
            Ok(meta) => meta,
            Err(error) => {
                match fs::symlink_metadata(paths.dir.join("dispatch.json")) {
                    Ok(_) => bail!(
                        "refused before reservation: cannot establish dispatch ownership for hosted run {}: {error:#}; restore its run record before launching another hosted session",
                        paths.handle
                    ),
                    Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(marker_error) => {
                        return Err(marker_error).with_context(|| {
                            format!("inspect hosted dispatch reservation {}", paths.handle)
                        });
                    }
                }
            }
        };
        let Some(hosted) = meta.hosted.as_ref() else {
            continue;
        };
        if hosted.dispatch_digest != digest {
            continue;
        }
        let effective = hosted.effective();
        if effective.state.holds_dispatch() {
            let next = match effective.state {
                HostedState::Uncertain => format!(
                    "settle it with `agent-delegate reconcile {}`; a new run is allowed once it reads not-created",
                    paths.handle
                ),
                HostedState::Dispatched
                | HostedState::TurnEnded
                | HostedState::TurnFailed
                | HostedState::Archived => {
                    "its session exists; a new attempt needs a new dispatch record".to_owned()
                }
                _ => "its launch is in progress".to_owned(),
            };
            bail!(
                "refused before reservation: hosted run {} holds dispatch record {digest} in state {}; {next}",
                paths.handle,
                effective.state.as_str()
            );
        }
    }
    Ok(())
}

fn reserve(
    store: &RunStore,
    request: &LaunchRequest,
    dispatch: &DispatchRecord,
    brief: &str,
) -> Result<(RunPaths, RunMeta)> {
    let paths = store.create_run(Some(&request.label), "claude")?;
    sync_directory(&store.runs_dir())?;
    if let Some(root) = store.runs_dir().parent() {
        sync_directory(root)?;
    }
    let dispatch_path = paths.dir.join("dispatch.json");
    write_private(&dispatch_path, &dispatch.bytes)?;
    write_private(&paths.brief, brief.as_bytes())?;
    let request_id = request_id(&paths.handle);
    let adapter_argv = vec![
        "session".to_owned(),
        "create".to_owned(),
        "--dispatch".to_owned(),
        dispatch_path.to_string_lossy().into_owned(),
        "--request-id".to_owned(),
        request_id.clone(),
        "--checkout".to_owned(),
        request.checkout.to_string_lossy().into_owned(),
    ];
    let reserved_at = Utc::now();
    let launcher_pid = std::process::id();
    let meta = RunMeta {
        claude_bash_timeouts: None,
        codex_daemon: None,
        memory: None,
        route: request.route.clone(),
        backend: "claude".to_owned(),
        mode: RunMode::Run,
        program: request.adapter.to_string_lossy().into_owned(),
        argv: adapter_argv.clone(),
        cwd: request.checkout.clone(),
        repo: request.checkout.clone(),
        brief_path: paths.brief.clone(),
        brief_source: request.brief.to_string_lossy().into_owned(),
        label: request.label.clone(),
        caller: request.caller.clone(),
        caller_candidates: request.caller_candidates.clone(),
        consumer: None,
        t3_thread: crate::events::capture_t3_thread(),
        session_id: None,
        child_pid: None,
        child_start_time_ticks: None,
        supervisor_pid: None,
        supervisor_start_time_ticks: None,
        supervisor_unit: None,
        shared_helpers: Vec::new(),
        cancel_commands: Vec::new(),
        cancel_signal_command_id: None,
        cancel_signal_sent: None,
        start_timestamp: reserved_at,
        first_output_deadline: reserved_at,
        first_output_timeout_secs: 0,
        stall_after_secs: 0,
        first_artifact: None,
        parent_handle: None,
        rerouted_from: None,
        rerouted_to: None,
        stall_reason: None,
        prompt_on_stdin: false,
        report_path: None,
        arc: None,
        lifecycle: None,
        hosted: Some(HostedRun {
            version: HOSTED_RUN_VERSION,
            state: HostedState::Reserved,
            request_id,
            dispatch_digest: dispatch.digest.clone(),
            dispatch_path,
            dispatch_source: request.dispatch.to_string_lossy().into_owned(),
            adapter: request.adapter.clone(),
            adapter_argv,
            adapter_timeout_secs: request.adapter_timeout_secs,
            checkout: request.checkout.clone(),
            reserved_at,
            launcher_pid,
            launcher_start_time_ticks: crate::process::process_start_time_ticks(launcher_pid),
            attempt_started_at: None,
            session_id: None,
            observations: Vec::new(),
            watch: None,
        }),
    };
    paths.write_meta(&meta)?;
    sync_directory(&paths.dir)?;
    Ok((paths, meta))
}

/// Write a new private file and make it durable with its directory entry.
fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("write {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("sync {}", path.display()))?;
    if let Some(directory) = path.parent() {
        sync_directory(directory)?;
    }
    Ok(())
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .with_context(|| format!("sync directory {}", path.display()))
}

/// What one bounded adapter invocation produced.
#[derive(Debug, Default)]
pub(crate) struct AdapterRun {
    pub(crate) not_started: Option<String>,
    pub(crate) status: Option<ExitStatus>,
    pub(crate) timed_out: bool,
    pub(crate) stdout: Vec<u8>,
    pub(crate) stdout_truncated: bool,
    pub(crate) stderr: Vec<u8>,
    pub(crate) stderr_truncated: bool,
}

/// Run the adapter with an argv, stdin closed, in its own process group, for
/// at most `timeout`. Its stdout and stderr are kept up to fixed bounds; the
/// process group is killed when the bound passes.
pub(crate) fn run_adapter(
    program: &Path,
    args: &[String],
    cwd: &Path,
    timeout: Duration,
) -> AdapterRun {
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return AdapterRun {
                not_started: Some(error.to_string()),
                ..AdapterRun::default()
            }
        }
    };
    let stdout = collect(child.stdout.take(), STDOUT_LIMIT);
    let stderr = collect(child.stderr.take(), STDERR_LIMIT);
    let deadline = Instant::now() + timeout;
    let mut run = AdapterRun::default();
    loop {
        if run.status.is_none() {
            run.status = child.try_wait().ok().flatten();
        }
        if run.status.is_some() && stdout.1.is_finished() && stderr.1.is_finished() {
            break;
        }
        if Instant::now() >= deadline {
            run.timed_out = true;
            unsafe { libc::killpg(child.id() as libc::pid_t, libc::SIGKILL) };
            if run.status.is_none() {
                run.status = child.wait().ok();
            }
            let drained = Instant::now() + Duration::from_secs(1);
            while !(stdout.1.is_finished() && stderr.1.is_finished()) && Instant::now() < drained {
                thread::sleep(Duration::from_millis(10));
            }
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    (run.stdout, run.stdout_truncated) =
        stdout.0.lock().map(|kept| kept.clone()).unwrap_or_default();
    (run.stderr, run.stderr_truncated) =
        stderr.0.lock().map(|kept| kept.clone()).unwrap_or_default();
    run
}

type Collected = (Arc<Mutex<(Vec<u8>, bool)>>, thread::JoinHandle<()>);

/// Read a pipe to its end on a thread, keeping at most `limit` bytes.
fn collect(pipe: Option<impl Read + Send + 'static>, limit: usize) -> Collected {
    let kept = Arc::new(Mutex::new((Vec::new(), false)));
    let shared = Arc::clone(&kept);
    let reader = thread::spawn(move || {
        let Some(mut pipe) = pipe else { return };
        let mut buffer = [0u8; 8192];
        loop {
            match pipe.read(&mut buffer) {
                Ok(0) => return,
                Ok(count) => {
                    let Ok(mut kept) = shared.lock() else { return };
                    let room = limit.saturating_sub(kept.0.len());
                    kept.0.extend_from_slice(&buffer[..count.min(room)]);
                    if count > room {
                        kept.1 = true;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return,
            }
        }
    });
    (kept, reader)
}

/// Keep the adapter's answer privately: its document or bytes, how it
/// ended and its bounded stderr, in 0600 files in the run directory. Returns
/// the answer file's name, or why it could not be kept; the answer is
/// interpreted either way.
pub(crate) fn retain_answer(
    paths: &RunPaths,
    command: AdapterCommand,
    run: &AdapterRun,
    ordinal: usize,
) -> std::result::Result<String, String> {
    keep_answer(paths, command, run, ordinal).map_err(|error| bounded(&format!("{error:#}")))
}

fn keep_answer(
    paths: &RunPaths,
    command: AdapterCommand,
    run: &AdapterRun,
    ordinal: usize,
) -> Result<String> {
    let stem = format!("hosted-{}-{ordinal}", command.as_str());
    let stderr_name = format!("{stem}.stderr");
    write_private(&paths.dir.join(&stderr_name), &run.stderr)?;
    let document = serde_json::from_slice::<Value>(&run.stdout).ok();
    let answer = json!({
        "command": command.as_str(),
        "not_started": run.not_started,
        "code": run.status.and_then(|status| status.code()),
        "signal": run.status.and_then(|status| status.signal()),
        "timed_out": run.timed_out,
        "stdout_bytes": run.stdout.len(),
        "stdout_truncated": run.stdout_truncated,
        "document": document,
        "stdout": if document.is_none() { Some(String::from_utf8_lossy(&run.stdout).into_owned()) } else { None },
        "stderr": stderr_name,
        "stderr_bytes": run.stderr.len(),
        "stderr_truncated": run.stderr_truncated,
    });
    let name = format!("{stem}.json");
    let mut bytes = serde_json::to_vec_pretty(&answer)?;
    bytes.push(b'\n');
    write_private(&paths.dir.join(&name), &bytes)?;
    Ok(name)
}

/// The document an adapter printed, once it is one JSON object about this
/// request; otherwise the fixed reason it cannot settle anything.
fn document<'a>(
    run: &'a AdapterRun,
    request_id: &str,
) -> std::result::Result<(Value, Option<&'a ExitStatus>), &'static str> {
    if run.not_started.is_some() {
        return Err("adapter-not-started");
    }
    if run.timed_out {
        return Err("adapter-timeout");
    }
    if run.stdout_truncated {
        return Err("oversized-document");
    }
    if run.stdout.iter().all(u8::is_ascii_whitespace) {
        return Err("no-document");
    }
    let Ok(value) = serde_json::from_slice::<Value>(&run.stdout) else {
        return Err("unparseable-document");
    };
    if !value.is_object() {
        return Err("unparseable-document");
    }
    if value["request_id"].as_str() != Some(request_id) {
        return Err("request-id-mismatch");
    }
    Ok((value, run.status.as_ref()))
}

fn valid_session_id(value: &Value) -> Option<String> {
    let id = value.as_str()?;
    (!id.is_empty()
        && id.len() <= SESSION_ID_LIMIT
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':')))
    .then(|| id.to_owned())
}

pub(crate) fn bounded(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(DETAIL_LIMIT)
        .collect()
}

fn document_detail(document: &Value) -> Option<String> {
    ["reason", "error", "detail"]
        .iter()
        .find_map(|key| document[*key].as_str())
        .map(bounded)
        .filter(|detail| !detail.is_empty())
}

/// An answer that could not be retained keeps the reason in `detail` when
/// the adapter supplied none.
pub(crate) type Retained = std::result::Result<String, String>;

fn observation(
    command: AdapterCommand,
    state: HostedState,
    reason: Option<&str>,
    answer: &Retained,
) -> HostedObservation {
    HostedObservation {
        command,
        outcome: None,
        state,
        observed_at: Utc::now(),
        reason: reason.map(str::to_owned),
        detail: answer
            .as_ref()
            .err()
            .map(|error| format!("answer not retained: {error}")),
        adapter_observed_at: None,
        answer: answer.as_ref().ok().cloned(),
    }
}

/// `created` and `deduplicated` with a session ID and exit status 0 are
/// dispatched, `refused` with a nonzero status is refused, and everything
/// else is uncertain. An adapter that never started sent nothing.
fn interpret_create(
    run: &AdapterRun,
    request_id: &str,
    answer: Retained,
) -> (HostedObservation, Option<String>) {
    let command = AdapterCommand::Create;
    let (document, status) = match document(run, request_id) {
        Ok(found) => found,
        Err("adapter-not-started") => {
            let mut not_started = observation(
                command,
                HostedState::NotCreated,
                Some("adapter-not-started"),
                &answer,
            );
            not_started.detail = run.not_started.as_deref().map(bounded);
            return (not_started, None);
        }
        Err(reason) => {
            return (
                observation(command, HostedState::Uncertain, Some(reason), &answer),
                None,
            )
        }
    };
    let success = status.is_some_and(ExitStatus::success);
    let outcome = document["outcome"].as_str().unwrap_or_default();
    let (state, reason, session_id) = match outcome {
        "created" | "deduplicated" => match valid_session_id(&document["session_id"]) {
            Some(id) if success => (HostedState::Dispatched, None, Some(id)),
            Some(_) => (HostedState::Uncertain, Some("contract-violation"), None),
            None => (HostedState::Uncertain, Some("missing-session-id"), None),
        },
        "refused" if !success => (HostedState::Refused, None, None),
        "refused" => (HostedState::Uncertain, Some("contract-violation"), None),
        "uncertain" => (HostedState::Uncertain, None, None),
        _ => (HostedState::Uncertain, Some("unknown-outcome"), None),
    };
    let mut recorded = observation(command, state, reason, &answer);
    recorded.outcome = matches!(
        outcome,
        "created" | "deduplicated" | "refused" | "uncertain"
    )
    .then(|| outcome.to_owned());
    recorded.detail = document_detail(&document).or(recorded.detail);
    recorded.adapter_observed_at = document["observed_at"].as_str().map(bounded);
    (recorded, session_id)
}

/// `found` with a session ID is dispatched and `absent` is not-created, each
/// only with exit status 0; anything else leaves the run uncertain.
fn interpret_find(
    run: &AdapterRun,
    request_id: &str,
    answer: Retained,
) -> (HostedObservation, Option<String>) {
    let command = AdapterCommand::Find;
    let (document, status) = match document(run, request_id) {
        Ok(found) => found,
        Err(reason) => {
            let mut unavailable =
                observation(command, HostedState::Uncertain, Some(reason), &answer);
            if let Some(error) = run.not_started.as_deref() {
                unavailable.detail = Some(bounded(error));
            }
            return (unavailable, None);
        }
    };
    let success = status.is_some_and(ExitStatus::success);
    let outcome = document["outcome"].as_str().unwrap_or_default();
    let (state, reason, session_id) = match outcome {
        "found" => match valid_session_id(&document["session_id"]) {
            Some(id) if success => (HostedState::Dispatched, None, Some(id)),
            Some(_) => (HostedState::Uncertain, Some("contract-violation"), None),
            None => (HostedState::Uncertain, Some("missing-session-id"), None),
        },
        "absent" if success => (HostedState::NotCreated, None, None),
        "absent" => (HostedState::Uncertain, Some("contract-violation"), None),
        "unavailable" => (HostedState::Uncertain, None, None),
        _ => (HostedState::Uncertain, Some("unknown-outcome"), None),
    };
    let mut recorded = observation(command, state, reason, &answer);
    recorded.outcome =
        matches!(outcome, "found" | "absent" | "unavailable").then(|| outcome.to_owned());
    recorded.detail = document_detail(&document).or(recorded.detail);
    recorded.adapter_observed_at = document["observed_at"].as_str().map(bounded);
    (recorded, session_id)
}

/// Settle an uncertain hosted run with one read-only provider query. `found`
/// becomes dispatched, `absent` not-created, and `unavailable` leaves it
/// uncertain. It never sends a create request.
pub fn reconcile(store: &RunStore, handle: &str) -> Result<RunMeta> {
    let paths = store.paths(handle)?;
    if !paths.meta.is_file() {
        bail!("unknown run handle {handle}");
    }
    let lock_path = paths.dir.join(".hosted-reconcile.lock");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("open reconcile lock {}", lock_path.display()))?;
    use std::os::fd::AsRawFd;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        bail!("another reconcile of {handle} is running");
    }
    let meta = paths.read_meta()?;
    let hosted = meta
        .hosted
        .as_ref()
        .with_context(|| format!("reconcile applies to hosted runs; {handle} is not one"))?;
    let effective = hosted.effective();
    if effective.in_flight {
        bail!(
            "{handle}'s create request is still in flight; reconcile once its launcher records an answer or ends"
        );
    }
    if effective.state != HostedState::Uncertain {
        bail!(
            "{handle} is {}, not uncertain; reconcile settles only an uncertain run",
            effective.state.as_str()
        );
    }
    let ordinal = hosted
        .observations
        .iter()
        .filter(|observation| observation.command == AdapterCommand::Find)
        .count()
        + 1;
    let args = vec![
        "session".to_owned(),
        "find".to_owned(),
        "--request-id".to_owned(),
        hosted.request_id.clone(),
    ];
    let cwd = if hosted.checkout.is_dir() {
        hosted.checkout.clone()
    } else {
        paths.dir.clone()
    };
    let run = run_adapter(
        &hosted.adapter,
        &args,
        &cwd,
        Duration::from_secs(hosted.adapter_timeout_secs),
    );
    let answer = retain_answer(&paths, AdapterCommand::Find, &run, ordinal);
    let (observation, session_id) = interpret_find(&run, &hosted.request_id, answer);
    let meta = paths.try_modify_meta(|meta| {
        let hosted = meta.hosted.as_mut().context("hosted record vanished")?;
        if hosted.effective().state == HostedState::Uncertain {
            hosted.state = observation.state;
            if session_id.is_some() {
                hosted.session_id = session_id.clone();
            }
        }
        hosted.observations.push(observation.clone());
        Ok(())
    })?;
    sync_directory(&paths.dir)?;
    drop(lock);
    Ok(meta)
}

/// What a caller does next with a run in `effective`.
pub fn next_action(handle: &str, effective: Effective) -> String {
    match effective.state {
        HostedState::Reserved => "the launch is reserving the run; nothing has been sent".into(),
        HostedState::Uncertain if effective.in_flight => {
            "the create request is in flight; read status again once it answers".into()
        }
        HostedState::Uncertain => format!("agent-delegate reconcile {handle}"),
        HostedState::Dispatched => format!(
            "watch it with `agent-delegate wait {handle}` or `agent-delegate follow {handle}`; \
collect the dispatch record's declared result ref once the session has pushed it"
        ),
        HostedState::Refused | HostedState::NotCreated => {
            "no session exists; a new attempt is a new explicit run".into()
        }
        HostedState::TurnEnded => {
            "collect the dispatch record's declared result ref; collection decides the work's outcome"
                .into()
        }
        HostedState::TurnFailed | HostedState::Archived => {
            "collect the dispatch record's declared result ref if the session pushed it; collection decides the work's outcome"
                .into()
        }
    }
}

fn describe(observation: &HostedObservation) -> String {
    let mut text = format!(
        "{} {}",
        match observation.command {
            AdapterCommand::Create => "create",
            AdapterCommand::Find => "reconcile (find)",
            AdapterCommand::Observe => "observe",
        },
        observation
            .outcome
            .as_deref()
            .map(|outcome| format!("answered {outcome}"))
            .unwrap_or_else(|| "gave no outcome".to_owned())
    );
    if let Some(reason) = &observation.reason {
        text.push_str(&format!(" ({reason})"));
    }
    text.push_str(&format!(
        " -> {} at {}",
        observation.state.as_str(),
        observation.observed_at.to_rfc3339()
    ));
    if let Some(detail) = &observation.detail {
        text.push_str(&format!("; detail: {detail}"));
    }
    text
}

/// The status text of a hosted run.
pub fn render_status(handle: &str, meta: &RunMeta) -> String {
    let Some(hosted) = meta.hosted.as_ref() else {
        return format!("handle: {handle}\nexecution: not hosted\n");
    };
    let effective = hosted.effective();
    let mut text = format!(
        "handle: {handle}\nexecution: hosted (provider-supervised; no local process, recording or stall clock)\n\
hosted state: {}{}\nmeaning: {}\nrequest id: {}\ndispatch digest: {}\nprovider session: {}\nadapter: {}\ncheckout: {}\n\
route: profile={} model={} effort={} backend={}\nreserved: {}\n",
        effective.state.as_str(),
        effective
            .reason
            .map(|reason| format!(" ({reason})"))
            .unwrap_or_default(),
        effective.state.meaning(),
        hosted.request_id,
        hosted.dispatch_digest,
        hosted.session_id.as_deref().unwrap_or("not established"),
        hosted.adapter.display(),
        hosted.checkout.display(),
        meta.route.profile,
        meta.route.model,
        meta.route.effort,
        meta.backend,
        hosted.reserved_at.to_rfc3339(),
    );
    if let Some(attempt) = hosted.attempt_started_at {
        text.push_str(&format!(
            "create attempt: started {}\n",
            attempt.to_rfc3339()
        ));
    }
    match hosted.last_observed_at() {
        Some(last) => text.push_str(&format!(
            "last observation: {} ({} ago)\n",
            last.to_rfc3339(),
            age(last)
        )),
        None => text.push_str("last observation: none\n"),
    }
    if effective.reason.is_none() {
        if let Some(settled) = hosted.observations.last() {
            text.push_str(&format!("settled by: {}\n", describe(settled)));
        }
    }
    if let Some(watch) = &hosted.watch {
        text.push_str(&render_watch(watch));
    }
    for (index, observation) in hosted.observations.iter().enumerate() {
        text.push_str(&format!(
            "observation {}: {}\n",
            index + 1,
            describe(observation)
        ));
    }
    text.push_str(&format!("next: {}\n", next_action(handle, effective)));
    text
}

/// How long ago `time` was, as `45s`, `3m12s` or `2h5m`.
pub fn age(time: DateTime<Utc>) -> String {
    let seconds = (Utc::now() - time).num_seconds().max(0);
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m{}s", seconds / 60, seconds % 60)
    } else {
        format!("{}h{}m", seconds / 3600, (seconds % 3600) / 60)
    }
}

fn facts(value: &Value) -> String {
    value
        .as_object()
        .map(|object| {
            object
                .iter()
                .map(|(key, value)| format!("{key} {value}"))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default()
}

/// The status lines of what watching has seen.
fn render_watch(watch: &HostedWatch) -> String {
    let mut text = String::new();
    if let Some(status) = &watch.session_status {
        text.push_str(&format!("session status: {status}"));
        if let Some(observed) = watch.observed_at {
            text.push_str(&format!(
                ", observed {} ({} ago)",
                observed.to_rfc3339(),
                age(observed)
            ));
        }
        text.push('\n');
    }
    text.push_str(&format!(
        "needs input: {}\n",
        if watch.needs_input { "yes" } else { "no" }
    ));
    let seen: u64 = watch.event_counts.values().sum();
    let kinds = watch
        .event_counts
        .iter()
        .map(|(kind, count)| format!("{kind} {count}"))
        .collect::<Vec<_>>()
        .join(", ");
    let seq = |seq: Option<u64>| seq.map_or_else(|| "none".to_owned(), |seq| seq.to_string());
    text.push_str(&format!(
        "events seen: {seen} through seq {}{}; newest input seq {}, newest result seq {}\n",
        watch.cursor,
        if kinds.is_empty() {
            String::new()
        } else {
            format!(" ({kinds})")
        },
        seq(watch.input_seq),
        seq(watch.result_seq)
    ));
    if let Some(result) = &watch.result {
        text.push_str(&format!("newest result: {}\n", facts(result)));
    }
    if let Some(usage) = &watch.usage {
        text.push_str(&format!(
            "session usage: {} (cost_usd is a list-price estimate, not a charge)\n",
            facts(usage)
        ));
    }
    text.push_str(&format!(
        "observe answers: {} read, {} kept{}, {} unavailable, {} unavailable in a row\n",
        watch.answers,
        watch.kept,
        watch
            .last_kept
            .as_deref()
            .map(|kept| format!(" (newest {kept})"))
            .unwrap_or_default(),
        watch.unavailable,
        watch.unavailable_streak
    ));
    if let Some(unavailable) = &watch.last_unavailable {
        text.push_str(&format!(
            "last unavailable answer: {} at {}{}\n",
            unavailable.reason,
            unavailable.at.to_rfc3339(),
            unavailable
                .detail
                .as_deref()
                .map(|detail| format!("; detail: {detail}"))
                .unwrap_or_default()
        ));
    }
    text
}

/// The `agent-delegate-hosted-status/1` object of a hosted run. Absent facts
/// are omitted, never written as placeholders.
pub fn status_json(handle: &str, meta: &RunMeta) -> Value {
    let Some(hosted) = meta.hosted.as_ref() else {
        return json!({"schema": HOSTED_STATUS_SCHEMA, "handle": handle});
    };
    let effective = hosted.effective();
    let mut object = serde_json::Map::new();
    let mut put = |key: &str, value: Value| {
        object.insert(key.to_owned(), value);
    };
    put("schema", HOSTED_STATUS_SCHEMA.into());
    put("handle", handle.into());
    put("execution", "hosted".into());
    put("state", effective.state.as_str().into());
    if let Some(reason) = effective.reason {
        put("state_reason", reason.into());
    }
    put("meaning", effective.state.meaning().into());
    put("request_id", hosted.request_id.clone().into());
    put("dispatch_digest", hosted.dispatch_digest.clone().into());
    if let Some(session_id) = &hosted.session_id {
        put("provider_session_id", session_id.clone().into());
    }
    put("adapter", hosted.adapter.to_string_lossy().into());
    put("checkout", hosted.checkout.to_string_lossy().into());
    put(
        "route",
        json!({"profile": meta.route.profile, "model": meta.route.model,
            "effort": meta.route.effort, "backend": meta.backend,
            "route_version": meta.route.route_version}),
    );
    put("reserved_at", hosted.reserved_at.to_rfc3339().into());
    if let Some(attempt) = hosted.attempt_started_at {
        put("attempt_started_at", attempt.to_rfc3339().into());
    }
    if let Some(last) = hosted.last_observed_at() {
        put("last_observed_at", last.to_rfc3339().into());
        put(
            "last_observed_age_secs",
            (Utc::now() - last).num_seconds().max(0).into(),
        );
    }
    if effective.reason.is_none() {
        if let Some(last) = hosted.observations.last() {
            put(
                "settled_by",
                serde_json::to_value(last).unwrap_or(Value::Null),
            );
        }
    }
    put(
        "observations",
        serde_json::to_value(&hosted.observations).unwrap_or(Value::Null),
    );
    if let Some(watch) = &hosted.watch {
        let mut value = serde_json::to_value(watch).unwrap_or(Value::Null);
        if let (Some(object), Some(observed)) = (value.as_object_mut(), watch.observed_at) {
            object.insert(
                "observed_age_secs".to_owned(),
                (Utc::now() - observed).num_seconds().max(0).into(),
            );
        }
        put("watch", value);
    }
    put("next", next_action(handle, effective).into());
    Value::Object(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_form_sorts_keys_and_writes_python_numbers() {
        let value: Value = serde_json::from_str(
            r#"{"b":[1,2.5,1e16,1.5e-7,0.0001,100.0,-0.0],"a":"é\n\u0001\"","c":{"z":null,"y":true}}"#,
        )
        .unwrap();
        let mut text = String::new();
        write_canonical(&value, &mut text);
        assert_eq!(
            text,
            "{\"a\":\"é\\n\\u0001\\\"\",\"b\":[1,2.5,1e+16,1.5e-07,0.0001,100.0,-0.0],\"c\":{\"y\":true,\"z\":null}}"
        );
    }

    fn record(state: HostedState, attempt: bool, launcher_alive: bool) -> HostedRun {
        let launcher_pid = std::process::id();
        let ticks = crate::process::process_start_time_ticks(launcher_pid)
            .expect("this process's start time");
        HostedRun {
            version: HOSTED_RUN_VERSION,
            state,
            request_id: "agent-delegate-fixture".into(),
            dispatch_digest: "0".repeat(64),
            dispatch_path: PathBuf::from("/run/dispatch.json"),
            dispatch_source: "dispatch.json".into(),
            adapter: PathBuf::from("/bin/hosted-provider"),
            adapter_argv: Vec::new(),
            adapter_timeout_secs: 600,
            checkout: PathBuf::from("/checkout"),
            reserved_at: Utc::now(),
            launcher_pid,
            launcher_start_time_ticks: Some(if launcher_alive { ticks } else { ticks + 1 }),
            attempt_started_at: attempt.then(Utc::now),
            session_id: None,
            observations: Vec::new(),
            watch: None,
        }
    }

    /// Claim: a reader derives the state a crash left behind: an attempt
    /// without an answer is uncertain (in flight while its launcher lives),
    /// and a reservation whose launcher ended before the attempt sent
    /// nothing. Rejects reading either as reserved forever.
    #[test]
    fn a_reserved_record_reads_as_its_crash_left_it() {
        let effective = |state, attempt, alive| record(state, attempt, alive).effective();
        let uncertain = effective(HostedState::Reserved, true, false);
        assert_eq!(uncertain.state, HostedState::Uncertain);
        assert_eq!(uncertain.reason, Some("attempt-without-answer"));
        assert!(!uncertain.in_flight);
        let in_flight = effective(HostedState::Reserved, true, true);
        assert_eq!(in_flight.state, HostedState::Uncertain);
        assert!(in_flight.in_flight);
        let abandoned = effective(HostedState::Reserved, false, false);
        assert_eq!(abandoned.state, HostedState::NotCreated);
        assert_eq!(abandoned.reason, Some("launch-ended-before-attempt"));
        assert_eq!(
            effective(HostedState::Reserved, false, true).state,
            HostedState::Reserved
        );
        assert_eq!(
            effective(HostedState::Dispatched, true, false).state,
            HostedState::Dispatched
        );

        let mut stale = record(HostedState::Reserved, true, true);
        stale.attempt_started_at = Some(Utc::now() - chrono::Duration::seconds(3600));
        assert!(
            !stale.effective().in_flight,
            "a launcher past its adapter bound no longer holds the attempt"
        );
    }

    fn answered(stdout: &str, code: i32) -> AdapterRun {
        AdapterRun {
            status: Some(ExitStatus::from_raw(code << 8)),
            stdout: stdout.as_bytes().to_vec(),
            ..AdapterRun::default()
        }
    }

    /// Claim: only a success outcome with exit status 0 and a session ID
    /// dispatches, only a refusal with a nonzero status refuses, an answer
    /// about another request settles nothing, and an adapter that never
    /// started sent nothing. Rejects trusting a document its exit status
    /// contradicts.
    #[test]
    fn create_answers_settle_only_when_document_and_status_agree() {
        let request = "agent-delegate-fixture";
        let state = |stdout: &str, code| {
            let (observation, session) =
                interpret_create(&answered(stdout, code), request, Ok("answer".into()));
            (observation.state, observation.reason, session)
        };
        let created =
            r#"{"outcome":"created","request_id":"agent-delegate-fixture","session_id":"cse_1"}"#;
        assert_eq!(
            state(created, 0),
            (HostedState::Dispatched, None, Some("cse_1".to_owned()))
        );
        assert_eq!(
            state(created, 1),
            (
                HostedState::Uncertain,
                Some("contract-violation".to_owned()),
                None
            )
        );
        let refused = r#"{"outcome":"refused","request_id":"agent-delegate-fixture"}"#;
        assert_eq!(state(refused, 1).0, HostedState::Refused);
        assert_eq!(state(refused, 0).0, HostedState::Uncertain);
        let other =
            r#"{"outcome":"created","request_id":"agent-delegate-other","session_id":"cse_1"}"#;
        assert_eq!(state(other, 0).1.as_deref(), Some("request-id-mismatch"));
        let unsafe_id = r#"{"outcome":"created","request_id":"agent-delegate-fixture","session_id":"cse 1; rm"}"#;
        assert_eq!(state(unsafe_id, 0).1.as_deref(), Some("missing-session-id"));
        let two = format!("{created}\n{created}");
        assert_eq!(state(&two, 0).1.as_deref(), Some("unparseable-document"));

        let not_started = AdapterRun {
            not_started: Some("No such file or directory".into()),
            ..AdapterRun::default()
        };
        let (observation, _) = interpret_create(&not_started, request, Ok("answer".into()));
        assert_eq!(observation.state, HostedState::NotCreated);

        let absent = r#"{"outcome":"absent","request_id":"agent-delegate-fixture"}"#;
        let find = |stdout: &str, code| {
            interpret_find(&answered(stdout, code), request, Ok("answer".into()))
                .0
                .state
        };
        assert_eq!(find(absent, 0), HostedState::NotCreated);
        assert_eq!(find(absent, 1), HostedState::Uncertain);
        let (observation, _) = interpret_find(&not_started, request, Ok("answer".into()));
        assert_eq!(observation.state, HostedState::Uncertain);
    }

    #[test]
    fn python_float_matches_repr_at_the_notation_boundaries() {
        for (value, repr) in [
            (0.0, "0.0"),
            (1.0, "1.0"),
            (123.456, "123.456"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.2345e16, "1.2345e+16"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1e-100, "1e-100"),
            (-2.5, "-2.5"),
            (0.1, "0.1"),
        ] {
            assert_eq!(python_float(value), repr, "{value}");
        }
    }
}
