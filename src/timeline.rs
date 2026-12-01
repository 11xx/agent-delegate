//! A run's conversation, or a whole conversation, read as typed items from
//! the backend's own session file through Tapes' recording pages.
//!
//! A run is a span of its session file: from the boundary the run recorded
//! when it started to the end it recorded when it stopped, or open-ended
//! while it runs. A conversation resumed several times is the one file, and
//! each run is its own span of it. A span whose start and end are in
//! different files reads as the part of the first file the second continues,
//! then the second from the copy of that part's last record, so the join has
//! neither a gap nor a repeat; records the first file gained that the second
//! never copied are not the run's.
//!
//! Two views select from the same items. Prose is the operator's prompts and
//! the assistant's messages, complete. Tools is every item: reasoning, tool
//! calls and tool results besides. The view is applied in the reader, so a
//! prose page never decodes a payload it does not show where the session
//! format keeps payloads apart.
//!
//! Pages are by position in both directions. [`Timeline::newest`] opens at
//! the end, [`Timeline::before`] pages backwards from a mark and
//! [`Timeline::after`] reads forwards from one, which is how a follower keeps
//! up with a growing run. A mark is an opaque string that survives process
//! restarts; one the recording no longer holds reads as [`Unreadable`].
//!
//! A run whose span cannot be established reads as the conversation it
//! recorded into, and says once that the view is not limited to the run:
//! OpenCode, whose database has no span reads, and a run that recorded no
//! boundary, whose session no other run shares. One whose session another run
//! may share reads the items its recorded times enclose, and says that the
//! attribution is estimated.

use std::path::{Path, PathBuf};

use agent_tapes_core::recording::{
    Direction, Kind, Limits, NativeCoordinate, Position, Recording, Refusal, Status, Stop,
};
use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::exchange::{RunBoundary, Stores};
use crate::{RunMeta, RunPaths};

/// The structured surface of `exchange --page`.
pub const PAGE_SCHEMA: &str = "agent-delegate-timeline/1";
/// Items in a page unless the caller asks for another number.
pub const PAGE_ITEMS: usize = 40;
/// The budget one page's items start with; a larger item raises it.
const ITEM_BYTES: usize = 4 * 1024 * 1024;
/// The largest single item a page carries.
const MAX_ITEM_BYTES: usize = 64 * 1024 * 1024;
/// Source bytes one page scans before it returns what it found.
const SCAN_BYTES: usize = 8 * 1024 * 1024;
/// The longest native record a locator scan reads.
const RECORD_BYTES: u64 = 64 * 1024 * 1024;

/// Which items of a timeline are read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum View {
    /// The operator's prompts and the assistant's messages.
    #[default]
    Prose,
    /// Every item: reasoning, tool calls and tool results besides.
    Tools,
}

impl View {
    pub fn tools(tools: bool) -> Self {
        if tools {
            Self::Tools
        } else {
            Self::Prose
        }
    }

    fn kinds(self) -> Vec<Kind> {
        match self {
            Self::Prose => vec![Kind::User, Kind::Assistant],
            Self::Tools => Vec::new(),
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Prose => "prose",
            Self::Tools => "tools",
        }
    }
}

/// What a timeline covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Scope {
    /// Exactly the run's span.
    Run,
    /// The whole conversation the run recorded into.
    Conversation,
    /// The conversation's items within the run's recorded times.
    Estimated,
}

impl Scope {
    pub fn label(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Conversation => "conversation",
            Self::Estimated => "estimated",
        }
    }
}

/// Why a timeline cannot give what was asked, as the one state every reader
/// shows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Unreadable {
    /// The run awaits admission or has not written its recording yet.
    Pending { reason: String },
    /// The recording is not where the run wrote it.
    Missing { reason: String },
    /// The recording was replaced or truncated under a recorded position.
    Replaced { reason: String },
    /// The content under a recorded position changed.
    Changed { reason: String },
    /// The recording's store cannot be read by position.
    Unsupported { reason: String },
    /// The recording could not be read.
    Failed { reason: String },
}

impl Unreadable {
    pub fn state(&self) -> &'static str {
        match self {
            Self::Pending { .. } => "pending",
            Self::Missing { .. } => "missing",
            Self::Replaced { .. } => "replaced",
            Self::Changed { .. } => "changed",
            Self::Unsupported { .. } => "unsupported",
            Self::Failed { .. } => "failed",
        }
    }

    pub fn reason(&self) -> &str {
        match self {
            Self::Pending { reason }
            | Self::Missing { reason }
            | Self::Replaced { reason }
            | Self::Changed { reason }
            | Self::Unsupported { reason }
            | Self::Failed { reason } => reason,
        }
    }

    /// Whether the run may still write what is not there yet.
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Pending { .. })
    }

    fn pending(reason: impl Into<String>) -> Self {
        Self::Pending {
            reason: reason.into(),
        }
    }

    fn missing(reason: impl Into<String>) -> Self {
        Self::Missing {
            reason: reason.into(),
        }
    }

    fn failed(error: &anyhow::Error) -> Self {
        Self::Failed {
            reason: format!("{error:#}"),
        }
    }

    /// The state a read failure is: Tapes' refusals keep their meaning, and
    /// a recording file that is gone is missing.
    pub fn of(error: &anyhow::Error) -> Self {
        if let Some(unreadable) = error.downcast_ref::<Unreadable>() {
            return unreadable.clone();
        }
        for cause in error.chain() {
            if let Some(refusal) = cause.downcast_ref::<Refusal>() {
                let reason = refusal.to_string();
                return match refusal {
                    Refusal::Changed { .. } | Refusal::InvalidPosition { .. } => {
                        Self::Changed { reason }
                    }
                    Refusal::Replaced { .. } => Self::Replaced { reason },
                    Refusal::Unsupported { .. } => Self::Unsupported { reason },
                    Refusal::InvalidCoordinate { reason: why } if why.contains("beyond") => {
                        Self::Replaced { reason }
                    }
                    Refusal::InvalidCoordinate { .. } => Self::Changed { reason },
                    Refusal::Unavailable { reason } if not_found_reason(reason) => Self::Missing {
                        reason: reason.clone(),
                    },
                    _ => Self::Failed { reason },
                };
            }
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                if io.kind() == std::io::ErrorKind::NotFound {
                    return Self::missing(format!("{error:#}"));
                }
            }
        }
        Self::failed(error)
    }
}

/// Whether a store's reason says the recording file is not there.
fn not_found_reason(reason: &str) -> bool {
    reason.contains("No such file or directory") || reason.contains("disappeared")
}

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let what = match self {
            Self::Pending { .. } => "the run has not written its recording yet",
            Self::Missing { .. } => "the run's recording is missing",
            Self::Replaced { .. } => "the run's recording was replaced",
            Self::Changed { .. } => "the run's recording changed under a recorded position",
            Self::Unsupported { .. } => "the run's recording cannot be read by position",
            Self::Failed { .. } => "the run's recording cannot be read",
        };
        write!(f, "{what}: {}", self.reason())
    }
}

impl std::error::Error for Unreadable {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SegmentPosition {
    Tapes(Position),
    Antigravity { offset: u64, sub: usize },
}

impl SegmentPosition {
    fn encode(&self) -> String {
        match self {
            Self::Tapes(position) => position.as_str().to_owned(),
            Self::Antigravity { offset, sub } => format!("ag:{offset}:{sub}"),
        }
    }

    fn parse(text: &str) -> Result<Self> {
        if let Some(rest) = text.strip_prefix("ag:") {
            let (offset, sub) = rest
                .split_once(':')
                .ok_or_else(|| anyhow!("not a timeline position"))?;
            return Ok(Self::Antigravity {
                offset: offset
                    .parse()
                    .map_err(|_| anyhow!("not a timeline position"))?,
                sub: sub
                    .parse()
                    .map_err(|_| anyhow!("not a timeline position"))?,
            });
        }
        Ok(Self::Tapes(Position::parse(text)?))
    }

    fn antigravity_key(&self) -> Result<(u64, usize)> {
        match self {
            Self::Antigravity { offset, sub } => Ok((*offset, *sub)),
            Self::Tapes(_) => Err(anyhow!(
                "position does not belong to an Antigravity timeline"
            )),
        }
    }
}

/// An opaque position between two items of a timeline. Store it verbatim.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Mark(String);

impl Mark {
    fn new(segment: usize, position: &SegmentPosition) -> Self {
        Self(format!("{segment}.{}", position.encode()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn parse(text: &str) -> Result<Self> {
        let mark = Self(text.to_owned());
        mark.split()?;
        Ok(mark)
    }

    fn split(&self) -> Result<(usize, SegmentPosition)> {
        let (segment, position) = self
            .0
            .split_once('.')
            .ok_or_else(|| anyhow!("not a timeline position"))?;
        Ok((
            segment
                .parse()
                .map_err(|_| anyhow!("not a timeline position"))?,
            SegmentPosition::parse(position)?,
        ))
    }
}

/// One item of a timeline, complete.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Item {
    /// The item's identity: the position before it.
    pub id: Mark,
    /// The position after it.
    pub end: Mark,
    /// `user`, `assistant`, `reasoning`, `tool-call`, `tool-result`, or
    /// another kind Tapes names.
    pub kind: String,
    /// The complete message or reasoning text; empty for tool items.
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<DateTime<Utc>>,
    /// Items of one native message share it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// A tool call and its result share it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<Tool>,
}

/// A tool call's or result's complete fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Tool {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// `running`, `completed`, `failed`, `never-finished` or `unknown`,
    /// where the item's own record holds an execution state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

impl Tool {
    pub fn failed(&self) -> bool {
        self.status.as_deref() == Some("failed")
    }

    /// The output as text: a string as it is, text parts joined, anything
    /// else as JSON.
    pub fn output_text(&self) -> Option<String> {
        self.output.as_ref().map(value_text)
    }

    /// The arguments as text, as [`Tool::output_text`] renders output.
    pub fn arguments_text(&self) -> Option<String> {
        self.arguments.as_ref().map(value_text)
    }
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(parts)
            if parts
                .iter()
                .all(|part| part.get("text").is_some_and(Value::is_string)) =>
        {
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        }
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

impl Item {
    pub fn is_prose(&self) -> bool {
        matches!(self.kind.as_str(), "user" | "assistant")
    }

    pub fn is_assistant(&self) -> bool {
        self.kind == "assistant"
    }

    fn of(segment: usize, item: agent_tapes_core::recording::Item) -> Self {
        let kind = serde_json::to_value(item.kind)
            .ok()
            .and_then(|kind| kind.as_str().map(str::to_owned))
            .unwrap_or_else(|| "unknown".to_owned());
        let tool = item.tool.map(|tool| Tool {
            name: tool.name,
            arguments: tool.arguments.map(|payload| Value::clone(&payload)),
            output: tool.output.map(|payload| Value::clone(&payload)),
            status: tool.status.and_then(|status| {
                serde_json::to_value(status)
                    .ok()
                    .and_then(|status| status.as_str().map(str::to_owned))
            }),
        });
        let tool = match (tool, item.status) {
            (Some(mut tool), Some(Status::Failed)) => {
                tool.status = Some("failed".to_owned());
                Some(tool)
            }
            (tool, _) => tool,
        };
        Self {
            id: Mark::new(segment, &SegmentPosition::Tapes(item.start)),
            end: Mark::new(segment, &SegmentPosition::Tapes(item.end)),
            kind,
            text: item.text,
            ts: item.ts,
            message_id: item.message_id,
            call_id: item.call_id,
            tool,
        }
    }
}

/// A page of items in recording order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Page {
    pub items: Vec<Item>,
    /// The position before the first item, or where the read started.
    pub start: Mark,
    /// The position after the last item read; follow from here.
    pub end: Mark,
    /// Items precede the page.
    pub more_before: bool,
    /// Items the recording already holds follow the page.
    pub more_after: bool,
    /// The recording ends in an unfinished record the run is still writing.
    pub pending: bool,
}

/// The last assistant message of a timeline: its trailing items of one
/// native message, joined.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<DateTime<Utc>>,
}

/// A run's complete last assistant message or the reader's typed absence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunResult {
    pub message: Option<String>,
    pub message_unreadable: Option<Unreadable>,
}

impl RunResult {
    pub fn read(stores: &Stores, paths: &RunPaths) -> Self {
        match Timeline::run_message(stores, paths) {
            Ok(Some(message)) => Self {
                message: Some(message.text),
                message_unreadable: None,
            },
            Ok(None) => Self {
                message: None,
                message_unreadable: Some(Unreadable::missing("the run has no assistant message")),
            },
            Err(state) => Self {
                message: None,
                message_unreadable: Some(state),
            },
        }
    }

    pub fn render(&self) -> String {
        match (&self.message, &self.message_unreadable) {
            (Some(message), _) => crate::exchange::sanitize(message),
            (_, Some(state)) => format!(
                "message unavailable ({}): {}",
                state.state(),
                crate::exchange::sanitize(state.reason())
            ),
            _ => String::new(),
        }
    }
}

/// Backing reader for one timeline segment.
#[derive(Clone, Debug)]
enum SegmentSource {
    Tapes(Recording),
    Antigravity(PathBuf),
}

enum SegmentDirection<'a> {
    Head,
    Tail,
    Forwards(&'a SegmentPosition),
    Before(&'a SegmentPosition),
}

struct SegmentPage {
    items: Vec<Item>,
    start: SegmentPosition,
    end: SegmentPosition,
    stop: Stop,
    pending: bool,
}

/// One file's part of a timeline.
#[derive(Clone, Debug)]
struct Segment {
    recording: SegmentSource,
    path: Option<PathBuf>,
    /// None reads from the recording's beginning.
    start: Option<SegmentPosition>,
    /// None reads to the recording's end, however far it grows.
    end: Option<SegmentPosition>,
}

/// A run's span, or a conversation, ready to page.
#[derive(Clone, Debug)]
pub struct Timeline {
    harness: String,
    session: String,
    scope: Scope,
    view: View,
    segments: Vec<Segment>,
    /// Items stamped before this are not the run's.
    from: Option<DateTime<Utc>>,
    /// Items stamped after this are not the run's.
    until: Option<DateTime<Utc>>,
    notes: Vec<String>,
}

/// A conversation is read whole, so a note says it is not the run's alone.
const CONVERSATION_NOTE: &str =
    "this is the whole conversation the run recorded into, not limited to the run";
const ESTIMATED_NOTE: &str =
    "the run shares its session; its items are those stamped within its recorded times";

impl Timeline {
    pub fn harness(&self) -> &str {
        &self.harness
    }
    pub fn session(&self) -> &str {
        &self.session
    }
    pub fn scope(&self) -> Scope {
        self.scope
    }
    pub fn view(&self) -> View {
        self.view
    }
    /// What a reader says once about this timeline.
    pub fn notes(&self) -> &[String] {
        &self.notes
    }
    /// The file the timeline grows in, when it is a file.
    pub fn growing_path(&self) -> Option<&Path> {
        self.segments
            .last()
            .and_then(|segment| segment.path.as_deref())
    }
    /// Whether the timeline's end is fixed.
    pub fn closed(&self) -> bool {
        self.segments
            .last()
            .is_some_and(|segment| segment.end.is_some())
    }

    /// The same timeline in `view`.
    pub fn with_view(&self, view: View) -> Self {
        Self {
            view,
            ..self.clone()
        }
    }

    /// Open the run at `paths` in `view`. Completed runs read their retained
    /// span without reconciling admission.
    pub fn run(stores: &Stores, paths: &RunPaths, view: View) -> Result<Self, Unreadable> {
        let mut ended = paths
            .read_exit_unchecked()
            .map_err(|error| Unreadable::failed(&error))?;
        if ended.is_none() {
            crate::admission::reconcile_run(paths).map_err(|error| Unreadable::failed(&error))?;
            ended = paths
                .read_exit_unchecked()
                .map_err(|error| Unreadable::failed(&error))?;
            if let Some(entry) = crate::admission::local(paths)
                .map_err(|error| Unreadable::failed(&error))?
                .filter(|entry| ended.is_none() && entry.phase == crate::admission::Phase::Queued)
            {
                return Err(Unreadable::pending(format!("queued: {}", entry.reason)));
            }
        }
        let meta = paths
            .read_meta()
            .map_err(|error| Unreadable::failed(&error))?;
        let live = ended.is_none();
        let absent = |reason: &str| {
            if live {
                Unreadable::pending(reason)
            } else {
                Unreadable::missing(reason)
            }
        };
        if crate::hosted::is_hosted(&meta) {
            return Err(Unreadable::Unsupported {
                reason: "a hosted run's conversation is kept by its provider".into(),
            });
        }
        let session = meta
            .session_id
            .clone()
            .ok_or_else(|| absent("the run has recorded no session"))?;
        let boundary = match crate::exchange::run_boundary(paths, &meta) {
            Ok(boundary) => Some(boundary),
            Err(error) if crate::exchange::is_executor_mismatch(&error) => {
                return Err(Unreadable::failed(&error))
            }
            Err(error) if crate::exchange::is_boundary_absent(&error) => None,
            Err(error) => return Err(Unreadable::failed(&error)),
        };
        if meta.backend == "opencode" || boundary.as_ref().is_some_and(|b| b.record_mode) {
            return Self::conversation(stores, &meta.backend, &session, view).map_err(|error| {
                match error {
                    Unreadable::Missing { reason } if live => Unreadable::Pending { reason },
                    other => other,
                }
            });
        }
        let ended_at = boundary
            .as_ref()
            .and_then(|boundary| boundary.ended_at)
            .or(ended.as_ref().map(|exit| exit.end_timestamp));
        match boundary {
            Some(boundary) if start_known(&boundary) => {
                if crate::codex::is_app_server(&meta) && boundary.turn_id.is_none() {
                    return Err(Unreadable::pending("the Codex turn is not confirmed"));
                }
                span(stores, paths, &meta, &session, &boundary, ended_at, view)
            }
            _ => unbounded(stores, paths, &meta, &session, live, view),
        }
    }

    /// Open the conversation `session` of `harness` whole, in `view`.
    pub fn conversation(
        stores: &Stores,
        harness: &str,
        session: &str,
        view: View,
    ) -> Result<Self, Unreadable> {
        let (recording, path) = resolve(stores, harness, session, None)?;
        Ok(Self {
            harness: harness.to_owned(),
            session: session.to_owned(),
            scope: Scope::Conversation,
            view,
            segments: vec![Segment {
                recording,
                path,
                start: None,
                end: None,
            }],
            from: None,
            until: None,
            notes: vec![CONVERSATION_NOTE.to_owned()],
        })
    }

    /// The newest page, ending at the timeline's end.
    pub fn newest(&self, items: usize) -> Result<Page> {
        self.backwards(None, items)
    }

    /// The page that ends at `mark`.
    pub fn before(&self, mark: &Mark, items: usize) -> Result<Page> {
        self.backwards(Some(mark), items)
    }

    /// The page that starts at `mark`, or at the timeline's start.
    pub fn after(&self, mark: Option<&Mark>, items: usize) -> Result<Page> {
        self.forwards(mark, items)
    }

    /// The run's last assistant message, read from its span in prose.
    pub fn run_message(stores: &Stores, paths: &RunPaths) -> Result<Option<Message>, Unreadable> {
        Self::run(stores, paths, View::Prose)?
            .last_message()
            .map_err(|error| Unreadable::of(&error))
    }

    /// The timeline's last assistant message, read backwards in prose: its
    /// trailing assistant items of one native message, joined. A record
    /// before them that cannot be read ends the message there.
    pub fn last_message(&self) -> Result<Option<Message>> {
        let prose = self.with_view(View::Prose);
        let mut at: Option<Mark> = None;
        let mut parts: Vec<Item> = Vec::new();
        loop {
            let page = match &at {
                None => prose.newest(PAGE_ITEMS),
                Some(mark) => prose.before(mark, PAGE_ITEMS),
            };
            // A record before the message that cannot be read ends it.
            let page = match page {
                Ok(page) => page,
                Err(_) if !parts.is_empty() => return Ok(Some(joined(parts))),
                Err(error) => return Err(error),
            };
            for item in page.items.iter().rev() {
                match parts.last() {
                    None if item.is_assistant() => parts.push(item.clone()),
                    None => {}
                    Some(last)
                        if item.is_assistant()
                            && item.message_id.is_some()
                            && item.message_id == last.message_id =>
                    {
                        parts.push(item.clone())
                    }
                    Some(_) => return Ok(Some(joined(parts))),
                }
            }
            if !page.more_before {
                return Ok((!parts.is_empty()).then(|| joined(parts)));
            }
            at = Some(page.start);
        }
    }

    fn page(
        &self,
        index: usize,
        segment: &Segment,
        direction: SegmentDirection<'_>,
        items: usize,
    ) -> Result<SegmentPage> {
        match &segment.recording {
            SegmentSource::Tapes(recording) => {
                let backwards = matches!(
                    direction,
                    SegmentDirection::Tail | SegmentDirection::Before(_)
                );
                let tapes_direction = match direction {
                    SegmentDirection::Head => Direction::Head,
                    SegmentDirection::Tail => Direction::Tail,
                    SegmentDirection::Forwards(SegmentPosition::Tapes(pos)) => {
                        Direction::Forwards(pos)
                    }
                    SegmentDirection::Before(SegmentPosition::Tapes(pos)) => Direction::Before(pos),
                    SegmentDirection::Forwards(SegmentPosition::Antigravity { .. })
                    | SegmentDirection::Before(SegmentPosition::Antigravity { .. }) => {
                        return Err(anyhow!(
                            "Antigravity position used against a Tapes recording"
                        ));
                    }
                };
                let mut bytes = ITEM_BYTES;
                let mut scan = SCAN_BYTES;
                loop {
                    let mut limits = Limits::default()
                        .with_items(items)
                        .with_bytes(bytes)
                        .with_scan_bytes(scan)
                        .with_kinds(self.view.kinds());
                    let bound = if backwards {
                        &segment.start
                    } else {
                        &segment.end
                    };
                    if let Some(SegmentPosition::Tapes(bound)) = bound {
                        limits = limits.with_bound(bound.clone());
                    }
                    match recording.page(tapes_direction, &limits) {
                        Ok(page) => {
                            let pending = page.pending_bytes > 0 || page.pending.is_some();
                            return Ok(SegmentPage {
                                items: page
                                    .items
                                    .into_iter()
                                    .map(|item| Item::of(index, item))
                                    .collect(),
                                start: SegmentPosition::Tapes(page.start),
                                end: SegmentPosition::Tapes(page.end),
                                stop: page.stop,
                                pending,
                            });
                        }
                        Err(error) => match error.downcast_ref::<Refusal>() {
                            Some(Refusal::Oversized { needed, .. })
                                if *needed > bytes && *needed <= MAX_ITEM_BYTES =>
                            {
                                bytes = *needed;
                            }
                            Some(Refusal::ScanBudget { needed, .. })
                                if scan < agent_tapes_core::recording::MAX_SCAN_BYTES =>
                            {
                                scan = needed
                                    .unwrap_or(scan * 4)
                                    .max(scan * 2)
                                    .min(agent_tapes_core::recording::MAX_SCAN_BYTES);
                            }
                            _ => return Err(error),
                        },
                    }
                }
            }
            SegmentSource::Antigravity(path) => antigravity_page(
                path,
                index,
                self.view,
                segment.start.as_ref(),
                segment.end.as_ref(),
                direction,
                items,
            ),
        }
    }

    fn admits(&self, item: &Item) -> bool {
        match (self.from, self.until, item.ts) {
            (None, None, _) => true,
            (_, _, None) => self.from.is_none(),
            (from, until, Some(ts)) => {
                from.is_none_or(|from| ts >= from) && until.is_none_or(|until| ts <= until)
            }
        }
    }

    fn backwards(&self, from: Option<&Mark>, wanted: usize) -> Result<Page> {
        let wanted = wanted.max(1);
        let (mut index, mut at) = match from {
            Some(mark) => {
                let (index, position) = mark.split()?;
                anyhow::ensure!(
                    index < self.segments.len(),
                    "not a position of this timeline"
                );
                (index, Some(position))
            }
            None => (self.segments.len() - 1, None),
        };
        let mut items: Vec<Item> = Vec::new();
        let mut end: Option<Mark> = None;
        let mut pending = false;
        let mut start: Option<Mark> = None;
        let more_before;
        loop {
            let segment = &self.segments[index];
            let direction = match (&at, &segment.end) {
                (Some(position), _) => SegmentDirection::Before(position),
                (None, Some(end)) => SegmentDirection::Before(end),
                (None, None) => SegmentDirection::Tail,
            };
            let page = match self.page(index, segment, direction, wanted - items.len()) {
                Ok(page) => page,
                // A record that cannot be read ends the page before it; the
                // next page before this one meets it again.
                Err(_) if !items.is_empty() => {
                    more_before = true;
                    break;
                }
                Err(error) => return Err(error),
            };
            if end.is_none() {
                end = Some(Mark::new(index, &page.end));
                pending = page.pending;
            }
            start = Some(Mark::new(index, &page.start));
            let mut older = false;
            let mut taken: Vec<Item> = Vec::new();
            for item in page.items.into_iter().rev() {
                if let (Some(from), Some(ts)) = (self.from, item.ts) {
                    if ts < from {
                        older = true;
                        break;
                    }
                }
                if self.admits(&item) {
                    taken.push(item);
                }
            }
            taken.reverse();
            taken.append(&mut items);
            items = taken;
            let reached = older
                || matches!(page.stop, Stop::Bound)
                || (segment.start.is_none() && matches!(page.stop, Stop::End | Stop::Pending));
            if reached {
                if index == 0 || older {
                    more_before = false;
                    break;
                }
                if items.len() >= wanted {
                    more_before = true;
                    break;
                }
                index -= 1;
                at = None;
                continue;
            }
            if items.len() >= wanted {
                more_before = true;
                break;
            }
            anyhow::ensure!(
                at.as_ref() != Some(&page.start),
                "the recording page made no progress"
            );
            at = Some(page.start);
        }
        if let Some(first) = items.first() {
            start = Some(first.id.clone());
        }
        Ok(Page {
            items,
            start: start.expect("a page was read"),
            end: end.expect("a page was read"),
            more_before,
            more_after: false,
            pending,
        })
    }

    fn forwards(&self, from: Option<&Mark>, wanted: usize) -> Result<Page> {
        let wanted = wanted.max(1);
        let (mut index, mut at) = match from {
            Some(mark) => {
                let (index, position) = mark.split()?;
                anyhow::ensure!(
                    index < self.segments.len(),
                    "not a position of this timeline"
                );
                (index, Some(position))
            }
            None => (0, self.segments[0].start.clone()),
        };
        let mut items: Vec<Item> = Vec::new();
        let mut start: Option<Mark> = None;
        let mut end;
        let mut pending;
        let more_after;
        loop {
            let segment = &self.segments[index];
            let direction = match &at {
                Some(position) => SegmentDirection::Forwards(position),
                None => SegmentDirection::Head,
            };
            let page = self.page(index, segment, direction, wanted - items.len())?;
            if start.is_none() {
                start = Some(Mark::new(index, &page.start));
            }
            end = Mark::new(index, &page.end);
            pending = page.pending;
            let mut beyond = false;
            for item in page.items {
                if let (Some(until), Some(ts)) = (self.until, item.ts) {
                    if ts > until {
                        end = item.id.clone();
                        beyond = true;
                        break;
                    }
                }
                if self.admits(&item) {
                    items.push(item);
                }
            }
            if beyond {
                more_after = false;
                pending = false;
                break;
            }
            let reached = matches!(page.stop, Stop::Bound);
            let caught_up = matches!(page.stop, Stop::End | Stop::Pending);
            if reached && index + 1 < self.segments.len() {
                index += 1;
                at = self.segments[index].start.clone();
                if let Some(position) = &at {
                    end = Mark::new(index, position);
                }
                if items.len() >= wanted {
                    more_after = true;
                    break;
                }
                continue;
            }
            if reached || caught_up {
                more_after = false;
                break;
            }
            if items.len() >= wanted {
                more_after = true;
                break;
            }
            anyhow::ensure!(
                at.as_ref() != Some(&page.end),
                "the recording page made no progress"
            );
            at = Some(page.end);
        }
        let start = start.expect("a page was read");
        let more_before = match from {
            None => false,
            Some(mark) => {
                let (index, position) = mark.split()?;
                index > 0 || self.segments[0].start.as_ref() != Some(&position)
            }
        };
        Ok(Page {
            items,
            start,
            end,
            more_before,
            more_after,
            pending,
        })
    }
}

fn joined(mut parts: Vec<Item>) -> Message {
    parts.reverse();
    let ts = parts.last().and_then(|item| item.ts);
    Message {
        text: parts
            .into_iter()
            .map(|item| item.text)
            .collect::<Vec<_>>()
            .join("\n\n"),
        ts,
    }
}

/// Whether a boundary holds the run's start. One that could not capture the
/// run's end still does.
fn start_known(boundary: &RunBoundary) -> bool {
    boundary
        .unavailable
        .as_deref()
        .is_none_or(|reason| reason.starts_with("the run's end"))
}

/// The recording of `session` and its file, resolved through `stores`.
fn resolve(
    stores: &Stores,
    harness: &str,
    session: &str,
    meta: Option<&RunMeta>,
) -> Result<(SegmentSource, Option<PathBuf>), Unreadable> {
    let native = stores.native_stores(harness);
    if harness == "opencode" {
        return Recording::resolve(&native, session)
            .map(|recording| (SegmentSource::Tapes(recording), None))
            .map_err(|error| match error.downcast_ref::<Refusal>() {
                Some(Refusal::Unavailable { .. }) | None if not_found(&error) => {
                    Unreadable::missing(format!("no {harness} session {session} was found"))
                }
                _ => Unreadable::of(&error),
            });
    }
    let path = match stores.boundary_session(harness, session) {
        Ok((_, Some(path))) if path.is_file() => Some(path),
        Ok(_) | Err(agent_tapes_core::ResolveError::NotFound { .. }) => None,
        Err(error) => {
            return Err(Unreadable::Failed {
                reason: error.to_string(),
            })
        }
    };
    let path = match path {
        Some(path) => path,
        None => meta
            .and_then(claude_fallback)
            .or_else(|| {
                (harness == "antigravity")
                    .then(|| crate::exchange::locate_antigravity_standalone_transcript(session))
                    .flatten()
            })
            .ok_or_else(|| {
                Unreadable::missing(format!(
                    "no {harness} recording of session {session} was found"
                ))
            })?,
    };
    let recording = recording_at(harness, session, &path)?;
    Ok((recording, Some(path)))
}

fn not_found(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<agent_tapes_discovery::ResolveError>(),
            Some(agent_tapes_discovery::ResolveError::NotFound { .. })
        )
    })
}

/// A Claude recording in the store the run's own lookup finds, when the
/// configured stores do not hold it.
fn claude_fallback(meta: &RunMeta) -> Option<PathBuf> {
    if meta.backend != "claude" {
        return None;
    }
    match crate::status::locate_session_file(meta) {
        crate::status::SessionFileObservation::Found { path, .. } => Some(path),
        _ => None,
    }
}

/// The recording of `session` that is the file at `path`.
fn recording_at(harness: &str, session: &str, path: &Path) -> Result<SegmentSource, Unreadable> {
    if harness == "antigravity" {
        if !path.exists() {
            return Err(Unreadable::missing(format!(
                "{} no longer exists",
                path.display()
            )));
        }
        return Ok(SegmentSource::Antigravity(path.to_path_buf()));
    }
    use agent_tapes_discovery::{Discovery, NativeStore};
    let store = match harness {
        "claude" => NativeStore::claude_file(path),
        "codex" => NativeStore::codex_file(path),
        "pi" => NativeStore::pi_file(path),
        other => {
            return Err(Unreadable::Unsupported {
                reason: format!("{other} keeps no recording file"),
            })
        }
    };
    if !path.exists() {
        return Err(Unreadable::missing(format!(
            "{} no longer exists",
            path.display()
        )));
    }
    let stores = [store];
    let native = Discovery::new(stores.iter().cloned())
        .resolve(session)
        .or_else(|_| {
            // A run may record an abbreviation of the session's id; the file
            // names the whole one.
            let named = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.rsplit('_').next())
                .unwrap_or(session)
                .to_owned();
            Discovery::new(stores.iter().cloned()).resolve(&named)
        })
        .map_err(|error| Unreadable::Failed {
            reason: format!("{} is not session {session}: {error}", path.display()),
        })?;
    Recording::from_native(&native, &stores)
        .map(SegmentSource::Tapes)
        .map_err(|error| Unreadable::of(&error))
}

fn io(error: std::io::Error) -> Unreadable {
    Unreadable::of(&anyhow::Error::from(error))
}

/// The canonical position at `offset` in `recording`, which must hold it.
fn position(recording: &SegmentSource, offset: u64) -> Result<SegmentPosition, Unreadable> {
    match recording {
        SegmentSource::Tapes(recording) => recording
            .position_from_native(NativeCoordinate::ByteOffset(offset))
            .map(SegmentPosition::Tapes)
            .map_err(|error| Unreadable::of(&error)),
        SegmentSource::Antigravity(path) => {
            let length = std::fs::metadata(path).map_err(io)?.len();
            if offset > length {
                return Err(Unreadable::Replaced {
                    reason: format!(
                        "the recording is {length} bytes, shorter than the run's recorded position {offset} ({})",
                        path.display()
                    ),
                });
            }
            Ok(SegmentPosition::Antigravity { offset, sub: 0 })
        }
    }
}

struct PositionedItem {
    start: (u64, usize),
    end: (u64, usize),
    item: Item,
}

fn antigravity_page(
    path: &Path,
    segment_index: usize,
    view: View,
    start_bound: Option<&SegmentPosition>,
    end_bound: Option<&SegmentPosition>,
    direction: SegmentDirection<'_>,
    wanted: usize,
) -> Result<SegmentPage> {
    let length = std::fs::metadata(path)
        .map_err(io)
        .map_err(anyhow::Error::from)?
        .len();
    let start_key = match start_bound {
        Some(pos) => pos.antigravity_key()?,
        None => (0, 0),
    };
    let end_key = match end_bound {
        Some(pos) => Some(pos.antigravity_key()?),
        None => None,
    };
    let check_offset = |offset: u64| -> Result<()> {
        if offset > length {
            return Err(Unreadable::Replaced {
                reason: format!(
                    "the recording is {length} bytes, shorter than the requested position {offset} ({})",
                    path.display()
                ),
            }
            .into());
        }
        Ok(())
    };
    check_offset(start_key.0)?;
    if let Some((offset, _)) = end_key {
        check_offset(offset)?;
    }
    let cursor = match direction {
        SegmentDirection::Head | SegmentDirection::Tail => None,
        SegmentDirection::Forwards(pos) | SegmentDirection::Before(pos) => {
            let key = pos.antigravity_key()?;
            check_offset(key.0)?;
            Some(key)
        }
    };

    let to_pos = |(offset, sub)| SegmentPosition::Antigravity { offset, sub };
    let is_backwards = matches!(
        direction,
        SegmentDirection::Tail | SegmentDirection::Before(_)
    );

    if !is_backwards {
        let from = cursor.unwrap_or(start_key).max(start_key);
        let scan_start = line_floor(path, from.0).map_err(anyhow::Error::from)?;
        let scan_limit = match end_key {
            Some((offset, 0)) => offset,
            _ => length,
        };
        let mut lines = Lines::open(path, scan_start).map_err(anyhow::Error::from)?;
        let mut at = scan_start;
        let mut complete_end = scan_start;
        let mut matching: Vec<PositionedItem> =
            Vec::with_capacity(wanted.saturating_add(1).min(256));
        let mut reached_item_limit = false;
        while at < scan_limit {
            let Some((line_end, raw_line)) = lines.next_line().map_err(anyhow::Error::from)? else {
                break;
            };
            let line_start = at;
            at = line_end;
            if line_end > scan_limit {
                break;
            }
            complete_end = line_end;
            let Ok(record) = serde_json::from_slice::<Value>(raw_line) else {
                continue;
            };
            let expanded = expand_antigravity_record(&record);
            let count = expanded.len();
            for (sub, raw) in expanded.into_iter().enumerate() {
                let item_start = (line_start, sub);
                let item_end = if sub + 1 < count {
                    (line_start, sub + 1)
                } else {
                    (line_end, 0)
                };
                if item_start < from {
                    continue;
                }
                if end_key.is_some_and(|bound| item_end > bound) {
                    continue;
                }
                let allowed = match view {
                    View::Prose => matches!(raw.kind.as_str(), "user" | "assistant"),
                    View::Tools => true,
                };
                if !allowed {
                    continue;
                }
                let id = Mark::new(
                    segment_index,
                    &SegmentPosition::Antigravity {
                        offset: item_start.0,
                        sub: item_start.1,
                    },
                );
                let end = Mark::new(
                    segment_index,
                    &SegmentPosition::Antigravity {
                        offset: item_end.0,
                        sub: item_end.1,
                    },
                );
                matching.push(PositionedItem {
                    start: item_start,
                    end: item_end,
                    item: Item {
                        id,
                        end,
                        kind: raw.kind,
                        text: raw.text,
                        ts: raw.ts,
                        message_id: raw.message_id,
                        call_id: raw.call_id,
                        tool: raw.tool,
                    },
                });
                if matching.len() > wanted {
                    reached_item_limit = true;
                    break;
                }
            }
            if reached_item_limit {
                break;
            }
        }
        let pending = end_key.is_none() && !reached_item_limit && complete_end < length;
        if matching.len() > wanted {
            matching.truncate(wanted);
            let start = matching.first().map_or(from, |entry| entry.start);
            let end = matching.last().map_or(from, |entry| entry.end);
            return Ok(SegmentPage {
                items: matching.into_iter().map(|entry| entry.item).collect(),
                start: to_pos(start),
                end: to_pos(end),
                stop: Stop::Items,
                pending: false,
            });
        }
        let start = matching.first().map_or(from, |entry| entry.start);
        let (end, stop) = match end_key {
            Some(bound) => (bound, Stop::Bound),
            None => (
                (complete_end, 0),
                if pending { Stop::Pending } else { Stop::End },
            ),
        };
        return Ok(SegmentPage {
            items: matching.into_iter().map(|entry| entry.item).collect(),
            start: to_pos(start),
            end: to_pos(end),
            stop,
            pending,
        });
    }

    let scan_limit = match (cursor, end_key) {
        (Some((c, 0)), Some((b, 0))) => c.min(b),
        (Some((c, 0)), None) => c,
        (None, Some((b, 0))) => b,
        _ => length,
    };
    let mut lines = Lines::open(path, start_key.0).map_err(anyhow::Error::from)?;
    let mut at = start_key.0;
    let mut complete_end = start_key.0;
    let mut ring: std::collections::VecDeque<PositionedItem> =
        std::collections::VecDeque::with_capacity(wanted.saturating_add(1).min(256));
    let mut overflowed = false;
    while at < scan_limit {
        let Some((line_end, raw_line)) = lines.next_line().map_err(anyhow::Error::from)? else {
            break;
        };
        let line_start = at;
        at = line_end;
        if line_end > scan_limit {
            break;
        }
        complete_end = line_end;
        let Ok(record) = serde_json::from_slice::<Value>(raw_line) else {
            continue;
        };
        let expanded = expand_antigravity_record(&record);
        let count = expanded.len();
        let until_bound = match (cursor, end_key) {
            (Some(c), Some(b)) => Some(c.min(b)),
            (Some(c), None) => Some(c),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        for (sub, raw) in expanded.into_iter().enumerate() {
            let item_start = (line_start, sub);
            let item_end = if sub + 1 < count {
                (line_start, sub + 1)
            } else {
                (line_end, 0)
            };
            if item_start < start_key {
                continue;
            }
            if until_bound.is_some_and(|bound| item_end > bound) {
                continue;
            }
            let allowed = match view {
                View::Prose => matches!(raw.kind.as_str(), "user" | "assistant"),
                View::Tools => true,
            };
            if !allowed {
                continue;
            }
            let id = Mark::new(
                segment_index,
                &SegmentPosition::Antigravity {
                    offset: item_start.0,
                    sub: item_start.1,
                },
            );
            let end = Mark::new(
                segment_index,
                &SegmentPosition::Antigravity {
                    offset: item_end.0,
                    sub: item_end.1,
                },
            );
            if ring.len() == wanted {
                overflowed = true;
                if wanted > 0 {
                    ring.pop_front();
                } else {
                    continue;
                }
            }
            ring.push_back(PositionedItem {
                start: item_start,
                end: item_end,
                item: Item {
                    id,
                    end,
                    kind: raw.kind,
                    text: raw.text,
                    ts: raw.ts,
                    message_id: raw.message_id,
                    call_id: raw.call_id,
                    tool: raw.tool,
                },
            });
        }
    }
    let pending = end_key.is_none() && complete_end < length;
    let until = match (cursor, end_key) {
        (Some(c), Some(bound)) => c.min(bound),
        (Some(c), None) => c,
        (None, Some(bound)) => bound,
        (None, None) => (complete_end, 0),
    };
    if overflowed {
        let start = ring.front().map_or(start_key, |entry| entry.start);
        let end = ring.back().map_or(until, |entry| entry.end);
        Ok(SegmentPage {
            items: ring.into_iter().map(|entry| entry.item).collect(),
            start: to_pos(start),
            end: to_pos(end),
            stop: Stop::Items,
            pending,
        })
    } else {
        let end = ring.back().map_or(until, |entry| entry.end);
        let (start, stop) = if start_bound.is_some() {
            (start_key, Stop::Bound)
        } else {
            ((0, 0), Stop::End)
        };
        Ok(SegmentPage {
            items: ring.into_iter().map(|entry| entry.item).collect(),
            start: to_pos(start),
            end: to_pos(end),
            stop,
            pending,
        })
    }
}

struct RawAntigravityItem {
    kind: String,
    text: String,
    ts: Option<DateTime<Utc>>,
    message_id: Option<String>,
    call_id: Option<String>,
    tool: Option<Tool>,
}

fn expand_antigravity_record(record: &Value) -> Vec<RawAntigravityItem> {
    let ts = record["created_at"]
        .as_str()
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|dt| dt.with_timezone(&Utc));
    let message_id = record["step_index"].as_u64().map(|idx| idx.to_string());
    let mut items = Vec::new();
    match (record["type"].as_str(), record["source"].as_str()) {
        (Some("USER_INPUT"), Some("USER_EXPLICIT")) => {
            if let Some(text) = record["content"].as_str().filter(|text| !text.is_empty()) {
                items.push(RawAntigravityItem {
                    kind: "user".to_owned(),
                    text: text.to_owned(),
                    ts,
                    message_id,
                    call_id: None,
                    tool: None,
                });
            }
        }
        (Some("PLANNER_RESPONSE"), Some("MODEL")) => {
            if let Some(thinking) = record["thinking"].as_str().filter(|text| !text.is_empty()) {
                items.push(RawAntigravityItem {
                    kind: "reasoning".to_owned(),
                    text: thinking.to_owned(),
                    ts,
                    message_id: message_id.clone(),
                    call_id: None,
                    tool: None,
                });
            }
            if let Some(content) = record["content"].as_str().filter(|text| !text.is_empty()) {
                items.push(RawAntigravityItem {
                    kind: "assistant".to_owned(),
                    text: content.to_owned(),
                    ts,
                    message_id: message_id.clone(),
                    call_id: None,
                    tool: None,
                });
            }
            if let Some(calls) = record["tool_calls"].as_array() {
                for call in calls {
                    if let Some(name) = call["name"].as_str().filter(|name| !name.is_empty()) {
                        items.push(RawAntigravityItem {
                            kind: "tool-call".to_owned(),
                            text: String::new(),
                            ts,
                            message_id: message_id.clone(),
                            call_id: call["id"].as_str().map(str::to_owned),
                            tool: Some(Tool {
                                name: Some(name.to_owned()),
                                arguments: call.get("args").cloned(),
                                output: None,
                                status: None,
                            }),
                        });
                    }
                }
            }
        }
        (Some("GENERIC"), Some("MODEL")) => {
            if let Some(content) = record["content"].as_str().filter(|text| !text.is_empty()) {
                let status = match record["status"].as_str() {
                    Some("DONE") => Some("completed".to_owned()),
                    Some("ERROR") => Some("failed".to_owned()),
                    Some("RUNNING" | "ACTIVE") => Some("running".to_owned()),
                    _ => None,
                };
                items.push(RawAntigravityItem {
                    kind: "tool-result".to_owned(),
                    text: String::new(),
                    ts,
                    message_id,
                    call_id: None,
                    tool: Some(Tool {
                        name: None,
                        arguments: None,
                        output: Some(Value::String(content.to_owned())),
                        status,
                    }),
                });
            }
        }
        _ => {}
    }
    if record["status"] == "ERROR" && record["source"] == "MODEL" {
        let error_text = record["error"]
            .as_str()
            .filter(|text| !text.is_empty())
            .unwrap_or("Antigravity recorded an error");
        items.push(RawAntigravityItem {
            kind: "notice".to_owned(),
            text: error_text.to_owned(),
            ts,
            message_id: record["step_index"].as_u64().map(|idx| idx.to_string()),
            call_id: None,
            tool: None,
        });
    }
    items
}

/// The byte after the newline at or before `offset`, so a position captured
/// while a record was being written falls before that record.
fn line_floor(path: &Path, offset: u64) -> Result<u64, Unreadable> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).map_err(io)?;
    let length = file.metadata().map_err(io)?.len();
    if offset > length {
        return Err(Unreadable::Replaced {
            reason: format!(
                "the recording is {length} bytes, shorter than the run's recorded position {offset} ({})",
                path.display()
            ),
        });
    }
    let mut at = offset;
    let mut buffer = vec![0; 8192];
    while at > 0 {
        let lo = at.saturating_sub(buffer.len() as u64);
        let chunk = &mut buffer[..(at - lo) as usize];
        file.seek(SeekFrom::Start(lo))
            .and_then(|_| file.read_exact(chunk))
            .map_err(io)?;
        if let Some(newline) = chunk.iter().rposition(|byte| *byte == b'\n') {
            return Ok(lo + newline as u64 + 1);
        }
        at = lo;
    }
    Ok(0)
}

/// The byte after the record that contains `offset`, when `offset` is inside
/// one: a start captured while a record was being written belongs after it.
fn line_ceiling(path: &Path, offset: u64) -> Result<u64, Unreadable> {
    let floor = line_floor(path, offset)?;
    if floor == offset {
        return Ok(offset);
    }
    let mut lines = Lines::open(path, floor)?;
    match lines.next_line()? {
        Some((end, _)) => Ok(end),
        None => Ok(offset),
    }
}

/// Complete native records read forwards from a byte offset, for locating a
/// span's byte coordinates; their content is not read as items.
struct Lines {
    reader: std::io::BufReader<std::fs::File>,
    offset: u64,
    line: Vec<u8>,
}

impl Lines {
    fn open(path: &Path, offset: u64) -> Result<Self, Unreadable> {
        use std::io::{Seek, SeekFrom};
        let mut file = std::fs::File::open(path).map_err(io)?;
        file.seek(SeekFrom::Start(offset)).map_err(io)?;
        Ok(Self {
            reader: std::io::BufReader::new(file),
            offset,
            line: Vec::new(),
        })
    }

    /// The next complete record and the offset after it.
    fn next_line(&mut self) -> Result<Option<(u64, &[u8])>, Unreadable> {
        use std::io::{BufRead, Read};
        self.line.clear();
        let count = (&mut self.reader)
            .take(RECORD_BYTES + 1)
            .read_until(b'\n', &mut self.line)
            .map_err(io)?;
        if count == 0 || self.line.last() != Some(&b'\n') {
            return Ok(None);
        }
        if count as u64 > RECORD_BYTES {
            return Err(Unreadable::Failed {
                reason: format!("a native record exceeds {RECORD_BYTES} bytes"),
            });
        }
        self.offset += count as u64;
        Ok(Some((self.offset, &self.line)))
    }
}

/// A native record's identity: its own id where it has one, else its bytes.
fn identity(line: &[u8]) -> String {
    use sha2::Digest;
    serde_json::from_slice::<Value>(line)
        .ok()
        .and_then(|value| crate::exchange::record_id(&value).map(|id| format!("id:{id}")))
        .unwrap_or_else(|| format!("bytes:{:x}", sha2::Sha256::digest(line)))
}

/// The run's span from its recorded boundary.
fn span(
    stores: &Stores,
    paths: &RunPaths,
    meta: &RunMeta,
    session: &str,
    boundary: &RunBoundary,
    ended_at: Option<DateTime<Utc>>,
    view: View,
) -> Result<Timeline, Unreadable> {
    let live = ended_at.is_none();
    let harness = meta.backend.clone();
    // The file the run's end is in: where it recorded its end, else where the
    // session is now.
    let (recording, current) = match boundary.end_path.as_ref().filter(|path| path.is_file()) {
        Some(path) => (recording_at(&harness, session, path)?, path.clone()),
        None => match resolve(stores, &harness, session, Some(meta)) {
            Ok((recording, Some(path))) => (recording, path),
            Ok((_, None)) => {
                return Err(Unreadable::Unsupported {
                    reason: format!("{harness} keeps no recording file"),
                })
            }
            Err(Unreadable::Missing { reason }) if live => {
                return Err(Unreadable::Pending { reason })
            }
            Err(error) => return Err(error),
        },
    };
    let started_in = boundary.path.clone().unwrap_or_else(|| current.clone());
    let captured_end = boundary
        .end
        .filter(|_| boundary.end_path.as_ref().is_none_or(|end| end == &current));
    let mut segments = Vec::new();
    let mut until = None;
    if started_in == current {
        let mut start = line_ceiling(&current, boundary.offset)?;
        // The recorded end is the recording's length when the run ended, which
        // lies past a run that began there meanwhile; that run's start bounds
        // the span as well.
        let mut end = crate::exchange::activity_end(paths, &current)
            .map_err(|error| Unreadable::failed(&error))?
            .map(|end| line_floor(&current, end))
            .transpose()?;
        if let (Some(turn), None) = (&boundary.turn_id, captured_end) {
            let (turn_start, turn_end) = codex_turn(&current, start, end, turn)?;
            match turn_start {
                Some(turn_start) => start = turn_start,
                None if live => {
                    return Err(Unreadable::pending(
                        "the confirmed Codex turn has not been recorded yet",
                    ))
                }
                None => {
                    return Err(Unreadable::missing(
                        "the confirmed Codex turn was never recorded",
                    ))
                }
            }
            end = turn_end.or(end);
        }
        if end.is_none() {
            until = ended_at;
        }
        let end = end.filter(|end| *end >= start);
        segments.push(Segment {
            start: Some(position(&recording, start)?),
            end: end.map(|end| position(&recording, end)).transpose()?,
            recording,
            path: Some(current),
        });
    } else {
        segments = joined_span(
            paths,
            meta,
            session,
            boundary,
            &started_in,
            recording,
            &current,
            captured_end,
        )?;
        if captured_end.is_none() {
            until = ended_at;
        }
    }
    Ok(Timeline {
        harness,
        session: session.to_owned(),
        scope: Scope::Run,
        view,
        segments,
        from: None,
        until,
        notes: Vec::new(),
    })
}

/// A span that started in `started_in` and continues in `current`: the part
/// of the first file the second copied, then the second after that copy.
#[allow(clippy::too_many_arguments)]
fn joined_span(
    paths: &RunPaths,
    meta: &RunMeta,
    session: &str,
    boundary: &RunBoundary,
    started_in: &Path,
    recording: SegmentSource,
    current: &Path,
    captured_end: Option<u64>,
) -> Result<Vec<Segment>, Unreadable> {
    // The identities of the first file's records from the run's start to the
    // first later run's start there, and of the record before the start.
    let mut earlier = Vec::new();
    let mut before = boundary.after_record.clone().map(|id| format!("id:{id}"));
    if started_in.exists() {
        let start = line_ceiling(started_in, boundary.offset)?;
        if start > 0 {
            let floor = line_floor(started_in, start - 1)?;
            let mut lines = Lines::open(started_in, floor)?;
            if let Some((_, line)) = lines.next_line()? {
                before = before.or(Some(identity(line)));
            }
        }
        let bound = crate::exchange::activity_end(paths, started_in)
            .map_err(|error| Unreadable::failed(&error))?;
        let mut lines = Lines::open(started_in, start)?;
        let mut at = start;
        while let Some((end, line)) = lines.next_line()? {
            if bound.is_some_and(|bound| end > bound) {
                break;
            }
            earlier.push((at, end, identity(line)));
            at = end;
        }
    }
    // Where the second file copies them: the last of the first file's span
    // records it holds, else the record before the run's start.
    let mut copied: Option<(usize, u64)> = None;
    let mut before_copy: Option<u64> = None;
    let mut lines = Lines::open(current, 0)?;
    while let Some((end, line)) = lines.next_line()? {
        let id = identity(line);
        if before.as_deref() == Some(id.as_str()) {
            before_copy = Some(end);
        }
        if let Some(index) = earlier.iter().position(|(_, _, known)| *known == id) {
            if copied.is_none_or(|(last, _)| index >= last) {
                copied = Some((index, end));
            }
        }
    }
    let mut segments = Vec::new();
    let join = match copied {
        Some((index, join)) => {
            let first = recording_at(&meta.backend, session, started_in)?;
            let (lo, hi) = (earlier[0].0, earlier[index].1);
            segments.push(Segment {
                start: Some(position(&first, lo)?),
                end: Some(position(&first, hi)?),
                recording: first,
                path: Some(started_in.to_path_buf()),
            });
            join
        }
        None => before_copy.ok_or_else(|| Unreadable::Changed {
            reason: format!(
                "{} does not continue the run's earlier recording {}",
                current.display(),
                started_in.display()
            ),
        })?,
    };
    let end = captured_end
        .map(|end| line_floor(current, end))
        .transpose()?
        .filter(|end| *end >= join);
    segments.push(Segment {
        start: Some(position(&recording, join)?),
        end: end.map(|end| position(&recording, end)).transpose()?,
        recording,
        path: Some(current.to_path_buf()),
    });
    Ok(segments)
}

/// Where a Codex app-server turn starts and, once recorded, ends: its start
/// record, and the byte after its completion record or before the next
/// turn's start.
fn codex_turn(
    path: &Path,
    from: u64,
    to: Option<u64>,
    turn: &str,
) -> Result<(Option<u64>, Option<u64>), Unreadable> {
    let mut lines = Lines::open(path, from)?;
    let mut at = from;
    let mut start = None;
    while let Some((end, line)) = lines.next_line()? {
        if to.is_some_and(|to| end > to) {
            break;
        }
        let line_start = at;
        at = end;
        if !line.windows(7).any(|window| window == b"turn_id") {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let payload = &value["payload"];
        let id = payload["turn_id"].as_str();
        let starts = value["type"] == "event_msg"
            && matches!(
                payload["type"].as_str(),
                Some("task_started" | "turn_started")
            )
            || value["type"] == "turn_context";
        let completes = value["type"] == "event_msg"
            && matches!(
                payload["type"].as_str(),
                Some("task_complete" | "turn_complete" | "turn_aborted")
            );
        match (start, id) {
            (None, Some(id)) if starts && id == turn => start = Some(line_start),
            (Some(_), Some(id)) if starts && id != turn => return Ok((start, Some(line_start))),
            (Some(_), Some(id)) if completes && id == turn => return Ok((start, Some(end))),
            _ => {}
        }
    }
    Ok((start, None))
}

/// A run with no usable boundary: its whole session when no other run may
/// share it, else the session's items within the run's recorded times.
fn unbounded(
    stores: &Stores,
    paths: &RunPaths,
    meta: &RunMeta,
    session: &str,
    live: bool,
    view: View,
) -> Result<Timeline, Unreadable> {
    let (path, shared) = match stores.unbounded_session(paths, meta) {
        Ok(found) => found,
        Err(error) if crate::exchange::is_unrecorded(&error) => {
            return Err(if live {
                Unreadable::pending(crate::exchange::NO_EXCHANGE_RECORDED)
            } else {
                Unreadable::missing(crate::exchange::NO_EXCHANGE_RECORDED)
            })
        }
        Err(error) => return Err(Unreadable::failed(&error)),
    };
    let recording = recording_at(&meta.backend, session, &path)?;
    let mut timeline = Timeline {
        harness: meta.backend.clone(),
        session: session.to_owned(),
        scope: Scope::Run,
        view,
        segments: vec![Segment {
            start: Some(position(&recording, 0)?),
            end: None,
            recording,
            path: Some(path),
        }],
        from: None,
        until: None,
        notes: Vec::new(),
    };
    if shared {
        let events = paths
            .events
            .exists()
            .then(|| crate::events::read_recorded(paths).ok())
            .flatten();
        timeline.from = Some(
            events
                .as_ref()
                .and_then(|events| events.iter().find(|event| event.kind == "dispatched"))
                .map_or(meta.start_timestamp, |event| event.ts),
        );
        timeline.until = events
            .as_ref()
            .and_then(|events| {
                events
                    .iter()
                    .find(|event| crate::events::is_terminal(&event.kind))
            })
            .map(|event| event.ts)
            .or(paths
                .read_exit_unchecked()
                .ok()
                .flatten()
                .map(|exit| exit.end_timestamp));
        timeline.scope = Scope::Estimated;
        timeline.notes.push(ESTIMATED_NOTE.to_owned());
    }
    Ok(timeline)
}
