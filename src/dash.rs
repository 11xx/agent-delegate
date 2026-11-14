//! Terminal dashboard over delegated runs: the operator's view.
//!
//! Rows, layout, rendering and key handling are pure; only [`run_interactive`]
//! touches the terminal. The list shows one row per run, live runs first; a
//! row opens into compact progress from its event log, with the exchange
//! and report available on request. The dashboard reads the store, and
//! between redraws keeps only what it read, re-reading a run when its files
//! change.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{btree_map::Entry as MapEntry, BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};
use unicode_segmentation::UnicodeSegmentation;

use crate::control::ControlOutcome;
use crate::events::{self, RunEvent, COLLECT_CONSUMER};
use crate::exchange::{self, cells, fit, Exchange, Limits, LineKind, Position, Speaker, Stores};
use crate::hosted::{HostedRun, HostedState};
use crate::{RunMeta, RunPaths, RunStore};

/// Finished runs stay listed this long after their terminal event, matching
/// the default `list` window.
const WINDOW: chrono::Duration = chrono::Duration::hours(24);
/// How long an outcome stays in the footer before the key hints return.
pub const NOTICE_TTL: Duration = Duration::from_secs(6);
/// The most of a report the detail view reads.
const REPORT_BYTES: u64 = 256 * 1024;
/// Admission expires even when a worker is stalled in filesystem IO.
const ACTION_CHECK_WAIT: Duration = Duration::from_millis(500);
const STATE_BUSY: &str = "run state is busy; try again";
/// The exchange window the detail view reads.
const EXCHANGE_LIMITS: Limits = Limits {
    tail: 200,
    message_chars: 2000,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    Caller(String),
    All,
}

/// Running-mark colour cycle on truecolor terminals.
const RUNNING_CYCLE_MS: i64 = 2400;
const RUNNING_DIM: [u8; 3] = [48, 120, 140];
const RUNNING_BRIGHT: [u8; 3] = [120, 220, 240];
/// Running-mark frames without truecolor: full cells missing dot 5, then dot 6,
/// so the gap steps between the two middle-right positions.
const RUNNING_FRAMES: [&str; 2] = ["⣯", "⣟"];
const RUNNING_FRAME_MS: i64 = 750;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Indicator {
    Running,
    Stalled,
    Ready,
    Collected,
    Failed,
    Cancelled,
    Unknown,
    /// A hosted run, whose truth is a provider session; never running,
    /// stalled or ready here.
    Hosted(HostedState),
}

impl Indicator {
    /// The row mark at a wall-clock time. On a truecolor terminal a running
    /// mark keeps its shape and cycles colour; elsewhere it alternates two
    /// braille frames whose gap alternates between the middle-right dots.
    pub fn glyph_at(self, now: DateTime<Utc>, theme: Theme) -> &'static str {
        match self {
            Self::Running if theme.truecolor => "⣿",
            Self::Running => {
                RUNNING_FRAMES[(now.timestamp_millis().div_euclid(RUNNING_FRAME_MS) as usize)
                    % RUNNING_FRAMES.len()]
            }
            Self::Stalled => "!",
            Self::Ready => "✓",
            Self::Collected => "·",
            Self::Failed => "✗",
            Self::Cancelled => "⊘",
            Self::Unknown => "?",
            Self::Hosted(HostedState::Reserved) => "~",
            Self::Hosted(HostedState::Uncertain) => "?",
            Self::Hosted(HostedState::Dispatched) => "^",
            Self::Hosted(HostedState::Refused) => "✗",
            Self::Hosted(HostedState::NotCreated) => "·",
            Self::Hosted(HostedState::TurnEnded) => "■",
            Self::Hosted(HostedState::TurnFailed) => "✗",
            Self::Hosted(HostedState::Archived) => "□",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stalled => "stalled",
            Self::Ready => "ready",
            Self::Collected => "collected",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "?",
            Self::Hosted(state) => state.as_str(),
        }
    }

    /// Whether the run is still going, or cannot be told to have ended. A
    /// hosted run is live until its state is final.
    pub fn live(self) -> bool {
        match self {
            Self::Hosted(state) => !state.is_final(),
            _ => matches!(self, Self::Running | Self::Stalled | Self::Unknown),
        }
    }

    fn colour(self) -> &'static str {
        match self {
            Self::Running => CYAN,
            Self::Stalled => YELLOW,
            Self::Ready => GREEN,
            Self::Failed => RED,
            Self::Hosted(HostedState::Uncertain) => YELLOW,
            Self::Hosted(HostedState::Dispatched) => BLUE,
            Self::Hosted(HostedState::Refused | HostedState::TurnFailed) => RED,
            Self::Hosted(HostedState::TurnEnded) => GREEN,
            Self::Collected
            | Self::Cancelled
            | Self::Unknown
            | Self::Hosted(
                HostedState::Reserved | HostedState::NotCreated | HostedState::Archived,
            ) => "",
        }
    }

    fn colour_at(self, now: DateTime<Utc>, theme: Theme) -> String {
        if self != Self::Running || !theme.truecolor {
            return self.colour().into();
        }
        let phase =
            now.timestamp_millis().rem_euclid(RUNNING_CYCLE_MS) as f64 / RUNNING_CYCLE_MS as f64;
        let shade = (phase * std::f64::consts::TAU).cos() * 0.5 + 0.5;
        let [red, green, blue] = std::array::from_fn::<u8, 3, _>(|channel| {
            let (dim, bright) = (RUNNING_DIM[channel], RUNNING_BRIGHT[channel]);
            (dim as f64 + shade * (bright as f64 - dim as f64)).round() as u8
        });
        format!("\x1b[38;2;{red};{green};{blue}m")
    }
}

/// A compact summary folded from the run's own event log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Progress {
    pub turns: u64,
    pub tools: u64,
    pub last_activity: Option<DateTime<Utc>>,
    pub first_output: bool,
    pub assistant: Option<String>,
}

impl Progress {
    fn fold(events: &[RunEvent]) -> Self {
        let mut progress = Self::default();
        for event in events {
            match event.kind.as_str() {
                "first-output" => progress.first_output = true,
                "activity" => {
                    progress.last_activity = Some(event.ts);
                    match event.data["type"].as_str() {
                        Some("turn-end") => progress.turns = progress.turns.saturating_add(1),
                        Some("tool-call") => {
                            progress.tools = progress
                                .tools
                                .saturating_add(event.data["count"].as_u64().unwrap_or(1));
                        }
                        Some("message") => {
                            if let Some(summary) = event.data["summary"].as_str() {
                                let text = exchange::collapse(summary);
                                if !text.is_empty() {
                                    progress.assistant = Some(text.chars().take(200).collect());
                                }
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        progress
    }
}

/// Whether `steer` can reach the run, and why not when it cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerSupport {
    Ready,
    Blocked(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub handle: String,
    pub label: String,
    pub indicator: Indicator,
    pub backend: String,
    pub model: String,
    pub effort: String,
    pub arc: Option<String>,
    pub dispatched: Option<DateTime<Utc>>,
    /// The terminal event's time, once there is one.
    pub ended: Option<DateTime<Utc>>,
    /// The latest activity while live; how the run ended once it has.
    pub activity: String,
    pub progress: Progress,
    /// The backend session id, once the run has reported it.
    pub session: Option<String>,
    pub steer: SteerSupport,
}

impl Row {
    pub fn route(&self) -> String {
        format!("{} {}#{}", self.backend, self.model, self.effort)
    }

    /// Time from dispatch to the end of the run, or to `now` while it runs.
    pub fn elapsed(&self, now: DateTime<Utc>) -> String {
        let Some(dispatched) = self.dispatched else {
            return "—".into();
        };
        duration(self.ended.unwrap_or(now) - dispatched)
    }

    /// The activity column: the latest activity while live, and how long ago
    /// the run ended once it has.
    pub fn activity_text(&self, now: DateTime<Utc>) -> String {
        match self.ended {
            Some(ended) => format!("{} · {} ago", self.activity, duration(now - ended)),
            None => self.activity.clone(),
        }
    }
}

fn duration(span: chrono::Duration) -> String {
    let seconds = span.num_seconds().max(0);
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86400 => format!("{}h{:02}m", seconds / 3600, seconds % 3600 / 60),
        _ => format!("{}d{}h", seconds / 86400, seconds % 86400 / 3600),
    }
}

fn indicator(events: &[RunEvent]) -> Indicator {
    if let Some(terminal) = events.iter().find(|event| events::is_terminal(&event.kind)) {
        if terminal.kind == "cancelled" {
            return Indicator::Cancelled;
        }
        let status = terminal.data.get("status").and_then(Value::as_i64);
        if terminal.kind != "exited" || status != Some(0) {
            return Indicator::Failed;
        }
        return match events::pending_in(events, COLLECT_CONSUMER) {
            Some(_) => Indicator::Ready,
            None => Indicator::Collected,
        };
    }
    let stalled = events.iter().rposition(|event| event.kind == "stalled");
    let cleared = events
        .iter()
        .rposition(|event| event.kind == "stall-cleared");
    match (stalled, cleared) {
        (Some(stalled), Some(cleared)) if cleared > stalled => Indicator::Running,
        (Some(_), _) => Indicator::Stalled,
        _ => Indicator::Running,
    }
}

/// How a finished run ended, for its activity column.
fn ending(terminal: &RunEvent, indicator: Indicator) -> String {
    match indicator {
        Indicator::Ready => "done".into(),
        Indicator::Collected => "collected".into(),
        Indicator::Cancelled => "cancelled".into(),
        _ => match terminal.data.get("status").and_then(Value::as_i64) {
            Some(status) if terminal.kind == "exited" => format!("failed, status {status}"),
            _ => terminal.kind.clone(),
        },
    }
}

/// The latest thing a live run did, from its newest activity or stall event.
fn live_activity(events: &[RunEvent]) -> String {
    let latest = events.iter().rev().find(|event| match event.kind.as_str() {
        "activity" => event.data["type"] != "usage",
        "stalled" | "stall-cleared" | "started" | "dispatched" => true,
        _ => false,
    });
    let Some(event) = latest else {
        return "—".into();
    };
    let tool = || event.data["tool"].as_str().unwrap_or("tool");
    match event.kind.as_str() {
        "stalled" => format!("waiting on {}", tool()),
        "stall-cleared" => "resumed".into(),
        "started" => "started".into(),
        "dispatched" => "dispatched".into(),
        _ => match event.data["type"].as_str().unwrap_or("activity") {
            "tool-call" => format!("⚙ {}", tool()),
            "tool-result" => "tool result".into(),
            "message" => "message".into(),
            "turn-start" => "thinking".into(),
            "turn-end" => "turn ended".into(),
            other => other.to_owned(),
        },
    }
}

/// The owner decides whether the invocation has a reachable live input channel.
fn steer_support(paths: &RunPaths, meta: Option<&RunMeta>, ended: bool) -> SteerSupport {
    let blocked = |reason: &str| SteerSupport::Blocked(reason.into());
    if ended || paths.read_exit().ok().flatten().is_some() {
        return blocked("run has ended; f queues a follow-up");
    }
    let Some(meta) = meta else {
        return blocked("run metadata is unreadable");
    };
    if crate::control::steer_support(meta).is_none() {
        return blocked("live input is disabled for this run");
    }
    match crate::control::steer_unavailable(paths) {
        Ok(None) => SteerSupport::Ready,
        Ok(Some(reason)) => SteerSupport::Blocked(reason),
        Err(_) => blocked("run controls are unreadable"),
    }
}

fn row(paths: &RunPaths) -> Row {
    row_with_events(paths, events::read(paths).ok())
}

/// A hosted run's row, from its record alone: what watching recorded, never
/// a provider call.
fn hosted_row(paths: &RunPaths, meta: &RunMeta, hosted: &HostedRun) -> Row {
    let effective = hosted.effective();
    let mut activity = format!("hosted {}", effective.state.as_str());
    match (&hosted.session_id, effective.state) {
        (Some(session), _) => activity.push_str(&format!(" · {session}")),
        (None, HostedState::Uncertain) if !effective.in_flight => activity.push_str(" · reconcile"),
        _ => {}
    }
    if let Some(watch) = &hosted.watch {
        if let Some(status) = &watch.session_status {
            activity.push_str(&format!(" · session {status}"));
        }
        if watch.needs_input && !effective.state.is_final() {
            activity.push_str(" · needs input");
        }
    }
    Row {
        handle: paths.handle.clone(),
        label: Some(meta.label.clone())
            .filter(|label| !label.is_empty())
            .unwrap_or_else(|| paths.handle.clone()),
        indicator: Indicator::Hosted(effective.state),
        backend: meta.backend.clone(),
        model: meta.route.model.clone(),
        effort: meta.route.effort.clone(),
        arc: None,
        dispatched: Some(hosted.reserved_at),
        ended: effective
            .state
            .is_final()
            .then(|| hosted.last_observed_at().unwrap_or(hosted.reserved_at)),
        activity,
        progress: Progress::default(),
        session: None,
        steer: SteerSupport::Blocked("hosted run: steering a hosted session is not built".into()),
    }
}

fn row_with_events(paths: &RunPaths, events: Option<Vec<RunEvent>>) -> Row {
    let meta = paths.read_meta().ok();
    if let Some((meta, hosted)) = meta
        .as_ref()
        .and_then(|meta| Some((meta, meta.hosted.as_ref()?)))
    {
        return hosted_row(paths, meta, hosted);
    }
    let terminal = events
        .as_deref()
        .and_then(|events| events.iter().find(|event| events::is_terminal(&event.kind)));
    let indicator = events.as_deref().map_or(Indicator::Unknown, indicator);
    let text = |value: Option<&str>| value.unwrap_or("?").to_owned();
    let dispatched_event = events
        .as_deref()
        .and_then(|events| events.iter().find(|event| event.kind == "dispatched"));
    let route_field = |field: &str| {
        dispatched_event
            .and_then(|event| event.data["route"][field].as_str())
            .map(str::to_owned)
    };
    Row {
        handle: paths.handle.clone(),
        label: meta
            .as_ref()
            .map(|meta| meta.label.clone())
            .filter(|label| !label.is_empty())
            .unwrap_or_else(|| paths.handle.clone()),
        indicator,
        backend: meta
            .as_ref()
            .map(|meta| meta.backend.clone())
            .or_else(|| {
                dispatched_event
                    .and_then(|event| event.data["backend"].as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "?".into()),
        model: meta
            .as_ref()
            .map(|meta| {
                crate::route::named(&meta.route.model)
                    .unwrap_or("default")
                    .to_owned()
            })
            .or_else(|| route_field("model"))
            .unwrap_or_else(|| "?".into()),
        effort: text(
            meta.as_ref()
                .map(|meta| meta.route.effort.as_str())
                .or(dispatched_event.and_then(|event| event.data["route"]["effort"].as_str())),
        ),
        arc: meta
            .as_ref()
            .and_then(|meta| meta.arc.as_ref())
            .and_then(|arc| arc.change.clone()),
        dispatched: events
            .as_deref()
            .and_then(|events| events.first())
            .map(|event| event.ts)
            .or_else(|| meta.as_ref().map(|meta| meta.start_timestamp)),
        ended: terminal.map(|event| event.ts),
        activity: match (events.as_deref(), terminal) {
            (None, _) => "event log unreadable".into(),
            (Some(_), Some(terminal)) => ending(terminal, indicator),
            (Some(events), None) => live_activity(events),
        },
        progress: events
            .as_deref()
            .map_or_else(Progress::default, Progress::fold),
        session: meta.as_ref().and_then(|meta| meta.session_id.clone()),
        steer: steer_support(paths, meta.as_ref(), terminal.is_some()),
    }
}

fn in_scope(paths: &RunPaths, scope: &Scope) -> bool {
    match scope {
        Scope::All => true,
        Scope::Caller(session) => paths
            .read_meta()
            .ok()
            .and_then(|meta| meta.caller)
            .is_some_and(|caller| &caller.session == session),
    }
}

/// One row per run in `scope`: live runs first, each group newest dispatch
/// first. Finished runs older than the default listing window are left out.
pub fn rows(store: &RunStore, scope: &Scope) -> Vec<Row> {
    visible(
        store
            .list_paths()
            .unwrap_or_default()
            .iter()
            .filter(|paths| in_scope(paths, scope))
            .map(row),
        Utc::now(),
    )
}

fn visible(rows: impl Iterator<Item = Row>, now: DateTime<Utc>) -> Vec<Row> {
    let mut rows: Vec<Row> = rows
        .filter(|row| row.indicator.live() || row.ended.is_none_or(|ended| now - ended <= WINDOW))
        .collect();
    rows.sort_by(|a, b| {
        b.indicator
            .live()
            .cmp(&a.indicator.live())
            .then(b.dispatched.cmp(&a.dispatched))
            .then(b.handle.cmp(&a.handle))
    });
    rows
}

/// The rows of every in-scope run, keyed by handle, so a redraw re-reads
/// only the runs whose files changed.
#[derive(Default, Clone)]
struct RowCache {
    rows: BTreeMap<String, Row>,
}

impl RowCache {
    #[cfg(test)]
    fn load(store: &RunStore, scope: &Scope) -> Self {
        let mut cache = Self::default();
        cache.rescan(store, scope);
        cache
    }

    fn rescan(&mut self, store: &RunStore, scope: &Scope) -> RowChanges {
        let Ok(paths) = store.list_paths() else {
            return RowChanges {
                rescan: true,
                ..RowChanges::default()
            };
        };
        let handles: BTreeSet<_> = paths.into_iter().map(|paths| paths.handle).collect();
        self.rows.retain(|handle, _| handles.contains(handle));
        let mut retry = RowChanges::default();
        for handle in handles {
            if !self.update(store, scope, &handle) {
                retry.handles.insert(handle);
            }
        }
        retry
    }

    fn update(&mut self, store: &RunStore, scope: &Scope, handle: &str) -> bool {
        match store.paths(handle) {
            Ok(paths) if paths.dir.is_dir() && in_scope(&paths, scope) => {
                let deadline = Instant::now() + ACTION_CHECK_WAIT;
                match events::read_until(&paths, deadline) {
                    Ok(events) => {
                        self.rows
                            .insert(handle.to_owned(), row_with_events(&paths, Some(events)));
                    }
                    Err(_) if Instant::now() >= deadline => {
                        self.rows
                            .entry(handle.to_owned())
                            .or_insert_with(|| row_with_events(&paths, None));
                        return false;
                    }
                    Err(_) => {
                        self.rows
                            .insert(handle.to_owned(), row_with_events(&paths, None));
                    }
                }
            }
            _ => {
                self.rows.remove(handle);
            }
        }
        true
    }

    fn rows(&self) -> Vec<Row> {
        visible(self.rows.values().cloned(), Utc::now())
    }
}

#[derive(Default)]
struct RowChanges {
    rescan: bool,
    handles: BTreeSet<String>,
}

enum RowUpdate {
    Watch(PathBuf),
    Loaded(RowCache, RowChanges),
}

/// Store discovery and row reads run on one worker with coalesced requests.
/// The UI keeps its previous rows while an owner lock or file read is busy.
struct RowWorker {
    request: mpsc::SyncSender<RowChanges>,
    result: mpsc::Receiver<RowUpdate>,
    queued: RowChanges,
    pending: bool,
    loaded: bool,
}

impl RowWorker {
    fn new(store: RunStore, scope: Scope) -> Self {
        let (request, requests) = mpsc::sync_channel::<RowChanges>(1);
        let (results, result) = mpsc::channel();
        thread::spawn(move || {
            let mut cache = RowCache::default();
            while let Ok(changes) = requests.recv() {
                let retry = if changes.rescan {
                    for paths in store.list_paths().unwrap_or_default() {
                        if results.send(RowUpdate::Watch(paths.dir)).is_err() {
                            return;
                        }
                    }
                    cache.rescan(&store, &scope)
                } else {
                    let mut retry = RowChanges::default();
                    for handle in changes.handles {
                        if !cache.update(&store, &scope, &handle) {
                            retry.handles.insert(handle);
                        }
                    }
                    retry
                };
                if results
                    .send(RowUpdate::Loaded(cache.clone(), retry))
                    .is_err()
                {
                    break;
                }
            }
        });
        Self {
            request,
            result,
            queued: RowChanges {
                rescan: true,
                ..RowChanges::default()
            },
            pending: false,
            loaded: false,
        }
    }

    fn update(&mut self, handle: &str) {
        self.queued.handles.insert(handle.to_owned());
    }

    fn receive(&mut self, monitor: &events::EventMonitor, cache: &mut RowCache) {
        while let Ok(update) = self.result.try_recv() {
            match update {
                RowUpdate::Watch(directory) => {
                    let _ = monitor.watch(&directory);
                    // Cover changes between discovery and watch registration.
                    if let Some(handle) = directory.file_name().and_then(|name| name.to_str()) {
                        self.update(handle);
                    }
                }
                RowUpdate::Loaded(loaded, retry) => {
                    self.pending = false;
                    self.loaded = true;
                    *cache = loaded;
                    self.queued.rescan |= retry.rescan;
                    self.queued.handles.extend(retry.handles);
                }
            }
        }
        if !self.pending && (self.queued.rescan || !self.queued.handles.is_empty()) {
            let changes = std::mem::take(&mut self.queued);
            match self.request.try_send(changes) {
                Ok(()) => self.pending = true,
                Err(mpsc::TrySendError::Full(changes)) => self.queued = changes,
                Err(mpsc::TrySendError::Disconnected(_)) => {}
            }
        }
    }
}

/// One plain-text row: `label handle route arc elapsed activity`, no escapes.
pub fn plain_line(row: &Row, now: DateTime<Utc>) -> String {
    exchange::collapse(&format!(
        "{:<9} {} {} {} {} {}",
        row.indicator.label(),
        row.handle,
        row.route(),
        row.arc.as_deref().unwrap_or("-"),
        row.elapsed(now),
        row.activity_text(now)
    ))
}

/// The `--once` snapshot.
pub fn snapshot(rows: &[Row]) -> String {
    let now = Utc::now();
    let mut text = String::new();
    for row in rows {
        text.push_str(&plain_line(row, now));
        text.push('\n');
    }
    if rows.is_empty() {
        text.push_str("no runs\n");
    }
    text
}

const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const REVERSE: &str = "\x1b[7m";
const RESET: &str = "\x1b[0m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const BLUE: &str = "\x1b[34m";
const MAGENTA: &str = "\x1b[35m";
const CYAN: &str = "\x1b[36m";

/// Status colours use the terminal palette, with an RGB cycle for running
/// marks where `COLORTERM` advertises truecolor. `NO_COLOR` or a dumb
/// terminal keeps bold, dim and reverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Theme {
    pub colour: bool,
    pub truecolor: bool,
}

impl Theme {
    pub const PLAIN: Theme = Theme {
        colour: false,
        truecolor: false,
    };
    pub const PALETTE: Theme = Theme {
        colour: true,
        truecolor: false,
    };
    pub const COLOUR: Theme = Theme {
        colour: true,
        truecolor: true,
    };

    pub fn from_env() -> Self {
        let no_colour = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
        let dumb = std::env::var("TERM").is_ok_and(|term| term == "dumb");
        let truecolor =
            std::env::var("COLORTERM").is_ok_and(|value| value == "truecolor" || value == "24bit");
        let colour = !no_colour && !dumb;
        Self {
            colour,
            truecolor: colour && truecolor,
        }
    }

    /// `text` under `attrs` (bold, dim, reverse) and, when colour is on,
    /// `colour`.
    fn paint(self, attrs: &str, colour: &str, text: &str) -> String {
        let text = exchange::sanitize(text);
        let colour = if self.colour { colour } else { "" };
        if attrs.is_empty() && colour.is_empty() || text.is_empty() {
            return text;
        }
        format!("{attrs}{colour}{text}{RESET}")
    }
}

/// `text` cut or padded to exactly `width` columns.
fn pad(text: &str, width: usize) -> String {
    let fitted = fit(text, width);
    let count = cells(&fitted);
    format!("{fitted}{}", " ".repeat(width - count))
}

/// The columns a list row shows at a width. As the width shrinks, a long
/// label gives way first, then columns drop from the right: the arc change,
/// the route, then the activity, so a narrow terminal still names every run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Columns {
    pub label: usize,
    pub route: Option<usize>,
    pub arc: Option<usize>,
    pub elapsed: Option<usize>,
    pub activity: Option<usize>,
}

/// Marker, glyph and the space after them.
const ROW_PREFIX: usize = 3;
const MIN_ACTIVITY: usize = 10;
const MAX_LABEL: usize = 24;
/// The label width a crowded screen falls back to before dropping columns.
const SHORT_LABEL: usize = 12;

impl Columns {
    pub fn fit(rows: &[Row], width: usize, now: DateTime<Utc>) -> Self {
        let widest = |texts: &mut dyn Iterator<Item = String>| {
            texts
                .map(|text| cells(&exchange::collapse(&text)))
                .max()
                .unwrap_or(1)
        };
        let label = widest(&mut rows.iter().map(|row| row.label.clone())).clamp(1, MAX_LABEL);
        let route = widest(&mut rows.iter().map(Row::route)).clamp(1, 30);
        let arc = widest(
            &mut rows
                .iter()
                .map(|row| row.arc.clone().unwrap_or_else(|| "—".into())),
        )
        .clamp(1, 20);
        let elapsed = widest(&mut rows.iter().map(|row| row.elapsed(now))).max(2);
        let shapes = [
            (Some(route), Some(arc), Some(MIN_ACTIVITY)),
            (Some(route), None, Some(MIN_ACTIVITY)),
            (None, None, Some(MIN_ACTIVITY)),
            (None, None, None),
        ];
        for (route, arc, activity) in shapes {
            for label in [label, label.min(SHORT_LABEL)] {
                let candidate = Self {
                    label,
                    route,
                    arc,
                    elapsed: Some(elapsed),
                    activity,
                };
                if candidate.width() <= width {
                    return Self {
                        activity: activity.map(|_| width - candidate.width() + MIN_ACTIVITY),
                        ..candidate
                    };
                }
            }
        }
        Self {
            label: width.saturating_sub(ROW_PREFIX).max(1),
            route: None,
            arc: None,
            elapsed: None,
            activity: None,
        }
    }

    fn width(&self) -> usize {
        ROW_PREFIX
            + self.label
            + [self.route, self.arc, self.elapsed, self.activity]
                .into_iter()
                .flatten()
                .map(|column| column + 1)
                .sum::<usize>()
    }
}

/// The text of one list row after its marker and glyph.
fn row_text(row: &Row, columns: &Columns, now: DateTime<Utc>) -> String {
    let mut text = pad(&row.label, columns.label);
    if let Some(width) = columns.route {
        text.push(' ');
        text.push_str(&pad(&row.route(), width));
    }
    if let Some(width) = columns.arc {
        text.push(' ');
        text.push_str(&pad(row.arc.as_deref().unwrap_or("—"), width));
    }
    if let Some(width) = columns.elapsed {
        text.push_str(&format!(" {:>width$}", row.elapsed(now)));
    }
    if let Some(width) = columns.activity {
        text.push(' ');
        text.push_str(&pad(&row.activity_text(now), width));
    }
    text
}

fn row_line(
    row: &Row,
    columns: &Columns,
    selected: bool,
    now: DateTime<Utc>,
    theme: Theme,
    width: usize,
) -> String {
    let marker = if selected { "›" } else { " " };
    let glyph = row.indicator.glyph_at(now, theme);
    let text = fit(
        &row_text(row, columns, now),
        width.saturating_sub(ROW_PREFIX),
    );
    if selected {
        return format!(
            "{}{}{}",
            theme.paint(REVERSE, "", marker),
            theme.paint(REVERSE, &row.indicator.colour_at(now, theme), glyph),
            theme.paint(REVERSE, "", &format!(" {text}"))
        );
    }
    let attrs = match row.indicator {
        Indicator::Ready => BOLD,
        Indicator::Collected | Indicator::Cancelled | Indicator::Unknown => DIM,
        _ => "",
    };
    format!(
        "{marker}{} {}",
        theme.paint(attrs, &row.indicator.colour_at(now, theme), glyph),
        theme.paint(attrs, "", &text)
    )
}

fn title_text(rows: &[Row]) -> String {
    let count = |indicator: Indicator| rows.iter().filter(|row| row.indicator == indicator).count();
    let hosted = rows
        .iter()
        .filter(|row| matches!(row.indicator, Indicator::Hosted(state) if !state.is_final()))
        .count();
    format!(
        "delegated runs   {} running · {} stalled · {} ready{} · {} shown",
        count(Indicator::Running),
        count(Indicator::Stalled),
        count(Indicator::Ready),
        if hosted > 0 {
            format!(" · {hosted} hosted")
        } else {
            String::new()
        },
        rows.len()
    )
}

/// Which detail pane is showing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pane {
    Progress,
    Exchange,
    Report,
}

impl Pane {
    fn index(self) -> usize {
        match self {
            Self::Exchange => 0,
            Self::Report => 1,
            Self::Progress => 2,
        }
    }
}

/// Where a pane is scrolled: following its end as it grows, or held at a
/// line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scroll {
    Follow,
    At(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    List,
    Detail { pane: Pane, scroll: Scroll },
}

/// What the detail view knows of the selected run's exchange.
#[derive(Debug, Clone, PartialEq)]
pub enum ExchangeView {
    Loaded(Exchange),
    /// Nothing to show yet, and why.
    Waiting(String),
    Failed(String),
}

/// The selected run as the detail view shows it.
#[derive(Debug, Clone, PartialEq)]
pub struct Detail {
    pub row: Row,
    pub exchange: ExchangeView,
    pub report: Option<String>,
}

/// An outcome shown in the footer until it expires or a key is pressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub text: String,
    pub until: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DashState {
    pub selected: usize,
    /// Stable selection and open detail identities; indices are layout only.
    pub selected_handle: Option<String>,
    pub detail_handle: Option<String>,
    /// Each pane retains its own held position or follow state.
    pub pane_scroll: [Scroll; 3],
    pub pane_anchors: [Option<Position>; 3],
    pub pane_positions: [Arc<Vec<Position>>; 3],
    /// The first list row on screen.
    pub first: usize,
    pub mode: Mode,
    /// The handle awaiting a cancel confirmation.
    pub confirm: Option<String>,
    pub notice: Option<Notice>,
    /// Actions still running, keyed by run handle.
    pub progress: BTreeMap<String, String>,
    /// Rows the list showed on the last frame.
    pub list_height: usize,
    /// Lines the detail pane holds and shows, from the last frame.
    pub pane_extent: (usize, usize),
    /// Per-pane viewports, restored before processing the next key.
    pub pane_extents: [(usize, usize); 3],
}

impl Default for DashState {
    fn default() -> Self {
        Self {
            selected: 0,
            selected_handle: None,
            detail_handle: None,
            pane_scroll: [Scroll::Follow; 3],
            pane_anchors: [None, None, None],
            pane_positions: std::array::from_fn(|_| Arc::new(Vec::new())),
            first: 0,
            mode: Mode::List,
            confirm: None,
            notice: None,
            progress: BTreeMap::new(),
            list_height: 1,
            pane_extent: (0, 1),
            pane_extents: [(0, 1); 3],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Up,
    Down,
    Left,
    Right,
    PageUp,
    PageDown,
    Enter,
    Esc,
    Backspace,
    Tab,
    CtrlC,
    Char(char),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Cancel(String),
    Ack(String),
    Steer(String),
    Queue(String),
    Refresh,
    Quit,
}

impl Action {
    fn target(&self) -> Option<(&str, &'static str)> {
        match self {
            Self::Cancel(handle) => Some((handle, "cancel")),
            Self::Ack(handle) => Some((handle, "collect")),
            Self::Steer(handle) => Some((handle, "steer")),
            Self::Queue(handle) => Some((handle, "queue")),
            Self::Quit | Self::Refresh => None,
        }
    }
}

impl DashState {
    /// Show `text` in the footer until it expires or the next key.
    pub fn notify(&mut self, text: impl Into<String>) {
        self.notice = Some(Notice {
            text: text.into(),
            until: Instant::now() + NOTICE_TTL,
        });
    }

    /// Drop a notice whose time is up.
    pub fn expire(&mut self, now: Instant) {
        if self
            .notice
            .as_ref()
            .is_some_and(|notice| notice.until <= now)
        {
            self.notice = None;
        }
    }

    /// Record what the last frame showed, so movement scrolls by what fits.
    pub fn fit(&mut self, frame: &Frame) {
        self.list_height = frame.list_height.max(1);
        self.pane_extent = (frame.pane.0, frame.pane.1.max(1));
        if let Mode::Detail { pane, scroll } = self.mode {
            if let Some(positions) = &frame.detail_panes {
                self.pane_positions = positions.clone();
                self.pane_extents =
                    std::array::from_fn(|index| (positions[index].len(), self.pane_extent.1));
            } else {
                self.pane_extents[pane.index()] = self.pane_extent;
                self.pane_positions[pane.index()] = frame.pane_positions.clone();
            }
            if matches!(scroll, Scroll::At(_)) && !frame.pane_positions.is_empty() {
                self.mode = Mode::Detail {
                    pane,
                    scroll: Scroll::At(frame.pane_start),
                };
                let anchor = &mut self.pane_anchors[pane.index()];
                let present = anchor.as_ref().is_some_and(|anchor| {
                    frame
                        .pane_positions
                        .iter()
                        .any(|position| position.entry == anchor.entry)
                });
                let content = frame
                    .pane_positions
                    .iter()
                    .any(|position| position.entry != "status");
                if anchor.is_none() || (!present && content) {
                    *anchor = frame.pane_positions.get(frame.pane_start).cloned();
                }
            }
        }
    }

    /// Reconcile identities with refreshed rows without choosing another run.
    pub fn reconcile(&mut self, rows: &[Row]) {
        if let Some(handle) = &self.selected_handle {
            if let Some(index) = rows.iter().position(|row| &row.handle == handle) {
                self.selected = index;
            }
        } else if let Some(row) = rows.get(self.selected) {
            self.selected_handle = Some(row.handle.clone());
        }
    }

    fn selected_index(&self, rows: &[Row]) -> Option<usize> {
        match &self.selected_handle {
            Some(handle) => rows.iter().position(|row| &row.handle == handle),
            None => (self.selected < rows.len()).then_some(self.selected),
        }
    }

    fn current<'a>(&self, rows: &'a [Row]) -> Option<&'a Row> {
        match self.mode {
            Mode::List => self.selected_index(rows).and_then(|index| rows.get(index)),
            Mode::Detail { .. } => match &self.detail_handle {
                Some(handle) => rows.iter().find(|row| &row.handle == handle),
                None => self.selected_index(rows).and_then(|index| rows.get(index)),
            },
        }
    }

    /// Apply one key against the current rows. Global quit works in every mode.
    pub fn handle(&mut self, key: Key, rows: &[Row]) -> Option<Action> {
        self.notice = None;
        self.reconcile(rows);
        if matches!(key, Key::Char('q') | Key::CtrlC) {
            return Some(Action::Quit);
        }
        if let Some(handle) = self.confirm.take() {
            if key == Key::Char('y') {
                if !rows.iter().any(|row| row.handle == handle) {
                    self.notify(format!("run {handle} unavailable"));
                } else if self.progress.contains_key(&handle) {
                    self.notify(format!("action pending for {handle}"));
                } else {
                    return Some(Action::Cancel(handle));
                }
            }
            return None;
        }
        let current = self.current(rows);
        match self.mode {
            Mode::List => match key {
                Key::Char('j') | Key::Down => self.select(self.selected + 1, rows),
                Key::Char('k') | Key::Up => self.select(self.selected.saturating_sub(1), rows),
                Key::PageDown => self.select(self.selected + self.list_height, rows),
                Key::PageUp => self.select(self.selected.saturating_sub(self.list_height), rows),
                Key::Char('g') => self.select(0, rows),
                Key::Char('G') => self.select(usize::MAX, rows),
                Key::Enter | Key::Char('l') | Key::Right => {
                    if let Some(row) = current {
                        self.detail_handle = Some(row.handle.clone());
                        self.pane_scroll = [Scroll::Follow; 3];
                        self.pane_anchors = [None, None, None];
                        self.pane_extents = [(0, 1); 3];
                        self.pane_extent = (0, 1);
                        self.pane_positions = std::array::from_fn(|_| Arc::new(Vec::new()));
                        self.mode = Mode::Detail {
                            pane: Pane::Progress,
                            scroll: Scroll::Follow,
                        };
                    }
                }
                other => return self.run_key(other, current),
            },
            Mode::Detail { pane, scroll } => match key {
                Key::Esc | Key::Backspace | Key::Enter | Key::Char('h') | Key::Left => {
                    self.mode = Mode::List
                }
                Key::Tab | Key::Char('e' | 'p') => {
                    self.pane_scroll[pane.index()] = scroll;
                    self.pane_extents[pane.index()] = self.pane_extent;
                    let pane = match key {
                        Key::Char('e') => Pane::Exchange,
                        Key::Char('p') => Pane::Progress,
                        _ => match pane {
                            Pane::Progress | Pane::Report => Pane::Exchange,
                            Pane::Exchange => Pane::Report,
                        },
                    };
                    self.pane_extent = self.pane_extents[pane.index()];
                    let scroll = match (
                        self.pane_scroll[pane.index()],
                        &self.pane_anchors[pane.index()],
                    ) {
                        (Scroll::At(_), Some(anchor)) => Scroll::At(
                            anchored_start(&self.pane_positions[pane.index()], anchor)
                                .min(self.pane_extent.0.saturating_sub(self.pane_extent.1)),
                        ),
                        (scroll, _) => scroll,
                    };
                    self.mode = Mode::Detail { pane, scroll };
                }
                Key::Char('j') | Key::Down => self.scroll_by(1, pane, scroll),
                Key::Char('k') | Key::Up => self.scroll_by(-1, pane, scroll),
                Key::PageDown => self.scroll_by(self.pane_extent.1 as isize, pane, scroll),
                Key::PageUp => self.scroll_by(-(self.pane_extent.1 as isize), pane, scroll),
                Key::Char('g') => self.hold(pane, Scroll::At(0)),
                Key::Char('G') => self.hold(pane, Scroll::Follow),
                other => return self.run_key(other, current),
            },
        }
        None
    }

    /// Keys that act on the selected run, the same in every mode.
    fn run_key(&mut self, key: Key, current: Option<&Row>) -> Option<Action> {
        if key == Key::Char('r') {
            return Some(Action::Refresh);
        }
        let Some(row) = current else {
            if matches!(key, Key::Char('c' | 'a' | 's' | 'f')) {
                self.notify("selected run unavailable");
            }
            return None;
        };
        if matches!(key, Key::Char('c' | 'a' | 's' | 'f'))
            && self.progress.contains_key(&row.handle)
        {
            self.notify(format!("action pending for {}", row.handle));
            return None;
        }
        match key {
            Key::Char('c') => {
                self.confirm = Some(row.handle.clone());
                None
            }
            Key::Char('a') => Some(Action::Ack(row.handle.clone())),
            Key::Char('f') => Some(Action::Queue(row.handle.clone())),
            Key::Char('s') => Some(Action::Steer(row.handle.clone())),
            _ => None,
        }
    }

    fn select(&mut self, index: usize, rows: &[Row]) {
        self.selected = index.min(rows.len().saturating_sub(1));
        self.selected_handle = rows.get(self.selected).map(|row| row.handle.clone());
        if self.selected < self.first {
            self.first = self.selected;
        } else if self.selected >= self.first + self.list_height {
            self.first = self.selected + 1 - self.list_height;
        }
    }

    fn scroll_by(&mut self, delta: isize, pane: Pane, scroll: Scroll) {
        let (total, visible) = self.pane_extent;
        let bottom = total.saturating_sub(visible);
        let current = match scroll {
            Scroll::Follow => bottom,
            Scroll::At(line) => line.min(bottom),
        };
        let line = current.saturating_add_signed(delta).min(bottom);
        self.hold(
            pane,
            if line == bottom {
                Scroll::Follow
            } else {
                Scroll::At(line)
            },
        );
    }

    fn hold(&mut self, pane: Pane, scroll: Scroll) {
        self.pane_anchors[pane.index()] = match scroll {
            Scroll::Follow => None,
            Scroll::At(line) => self.pane_positions[pane.index()].get(line).cloned(),
        };
        self.mode = Mode::Detail { pane, scroll };
    }

    /// How the footer is styled: a question stands out, outcomes read
    /// plainly, and the key hints stay quiet.
    fn footer_style(&self) -> (&'static str, &'static str) {
        if self.confirm.is_some() {
            (BOLD, YELLOW)
        } else if self.notice.is_some() || !self.progress.is_empty() {
            ("", "")
        } else {
            (DIM, "")
        }
    }

    /// The footer at `width`: a pending confirmation, else notices and
    /// actions in progress, else the key hints for the mode.
    pub fn footer(&self, rows: &[Row], width: usize) -> String {
        if let Some(handle) = &self.confirm {
            return format!("cancel {handle}? y/N");
        }
        let mut parts: Vec<String> = self
            .notice
            .iter()
            .map(|notice| notice.text.clone())
            .collect();
        parts.extend(self.progress.values().map(|job| format!("{job}…")));
        if !parts.is_empty() {
            return parts.join("  ·  ");
        }
        if self.current(rows).is_none() {
            if let Some(handle) = self
                .detail_handle
                .as_ref()
                .filter(|_| matches!(self.mode, Mode::Detail { .. }))
                .or(self.selected_handle.as_ref())
            {
                return format!("run {handle} unavailable · j/k move q quit");
            }
        }
        let steer = self
            .current(rows)
            .is_some_and(|row| row.steer == SteerSupport::Ready);
        let mut hints: Vec<(&str, &str)> = match self.mode {
            Mode::List => vec![("j/k", "move"), ("enter", "open")],
            Mode::Detail {
                pane: Pane::Progress,
                ..
            } => vec![("esc", "back"), ("e", "exchange")],
            Mode::Detail { pane, .. } => vec![
                ("esc", "back"),
                (
                    "tab",
                    match pane {
                        Pane::Exchange => "report",
                        Pane::Progress | Pane::Report => "exchange",
                    },
                ),
                ("j/k", "scroll"),
            ],
        };
        hints.extend([("c", "cancel"), ("a", "collect")]);
        if steer {
            hints.push(("s", "steer"));
        }
        hints.push(("f", "queue"));
        if self.mode == Mode::List {
            hints.push(("r", "refresh"));
        }
        hints.push(("q", "quit"));
        hint_line(&hints, width)
    }
}

/// Key hints joined to fit `width`: spaced out, then tightly, then as the
/// keys alone.
fn hint_line(hints: &[(&str, &str)], width: usize) -> String {
    let named = |separator: &str| {
        hints
            .iter()
            .map(|(key, verb)| format!("{key} {verb}"))
            .collect::<Vec<_>>()
            .join(separator)
    };
    [named("  "), named(" ")]
        .into_iter()
        .find(|line| cells(line) <= width)
        .unwrap_or_else(|| {
            hints
                .iter()
                .map(|(key, _)| *key)
                .collect::<Vec<_>>()
                .join(" ")
        })
}

/// One drawn screen and what it showed, for the state to scroll by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub lines: Vec<String>,
    pub list_height: usize,
    /// Lines the detail pane holds and the lines it had room for.
    pub pane: (usize, usize),
    pub pane_positions: Arc<Vec<Position>>,
    pub pane_start: usize,
    /// Prepared panes are available before a batch can switch views.
    pub detail_panes: Option<[Arc<Vec<Position>>; 3]>,
}

/// Draw the screen as exactly `height` lines, each at most `width` columns
/// of text.
pub fn render(
    rows: &[Row],
    state: &DashState,
    detail: Option<&Detail>,
    width: usize,
    height: usize,
    theme: Theme,
) -> Frame {
    render_at(rows, state, detail, width, height, theme, Utc::now())
}

/// Draw the screen as [`render`] does, with elapsed times and the running
/// mark's frame taken at `now`.
#[allow(clippy::too_many_arguments)]
pub fn render_at(
    rows: &[Row],
    state: &DashState,
    detail: Option<&Detail>,
    width: usize,
    height: usize,
    theme: Theme,
    now: DateTime<Utc>,
) -> Frame {
    render_cached_at(rows, state, detail, None, width, height, theme, now)
}

#[allow(clippy::too_many_arguments)]
fn render_cached_at(
    rows: &[Row],
    state: &DashState,
    detail: Option<&Detail>,
    layout: Option<&DetailLayout>,
    width: usize,
    height: usize,
    theme: Theme,
    now: DateTime<Utc>,
) -> Frame {
    let mut frame = match state.mode {
        Mode::List => render_list(rows, state, width, height, theme, now),
        Mode::Detail { pane, scroll } => render_detail(
            rows, state, detail, layout, pane, scroll, width, height, theme, now,
        ),
    };
    frame.lines.truncate(height.saturating_sub(1));
    while frame.lines.len() < height.saturating_sub(1) {
        frame.lines.push(String::new());
    }
    if height > 0 {
        let (attrs, colour) = state.footer_style();
        frame
            .lines
            .push(theme.paint(attrs, colour, &fit(&state.footer(rows, width), width)));
    }
    for line in &mut frame.lines {
        *line = fit_styled(line, width);
    }
    frame
}

/// The first row shown: `first` kept within the rows, moved only as far as
/// the selection needs.
fn list_window(first: usize, selected: usize, count: usize, height: usize) -> usize {
    let first = first.min(count.saturating_sub(height));
    if selected < first {
        selected
    } else if selected >= first + height {
        selected + 1 - height
    } else {
        first
    }
}

fn render_list(
    rows: &[Row],
    state: &DashState,
    width: usize,
    height: usize,
    theme: Theme,
    now: DateTime<Utc>,
) -> Frame {
    let mut lines = Vec::new();
    let title = height >= 4;
    if title {
        lines.push(theme.paint(BOLD, "", &fit(&title_text(rows), width)));
    }
    let body = height.saturating_sub(1 + usize::from(title));
    if rows.is_empty() {
        lines.push(theme.paint(DIM, "", &fit("no runs", width)));
        return Frame {
            lines,
            list_height: body,
            pane: (0, 0),
            pane_positions: Arc::new(Vec::new()),
            pane_start: 0,
            detail_panes: None,
        };
    }
    let list_height = if rows.len() > body {
        body.saturating_sub(1)
    } else {
        body
    };
    let selected = state.selected_index(rows);
    let first = list_window(
        state.first,
        selected.unwrap_or(state.first),
        rows.len(),
        list_height,
    );
    let columns = Columns::fit(rows, width, now);
    for (index, row) in rows.iter().enumerate().skip(first).take(list_height) {
        lines.push(row_line(
            row,
            &columns,
            Some(index) == selected,
            now,
            theme,
            width,
        ));
    }
    let hidden = rows.len() - list_height.min(rows.len());
    if hidden > 0 && body > 0 {
        lines.push(theme.paint(DIM, "", &fit(&format!("… {hidden} more runs"), width)));
    }
    Frame {
        lines,
        list_height,
        pane: (0, 0),
        pane_positions: Arc::new(Vec::new()),
        pane_start: 0,
        detail_panes: None,
    }
}

/// The detail body, with source positions kept beside dashboard-owned styles.
fn pane_lines(
    detail: Option<&Detail>,
    pane: Pane,
    width: usize,
    theme: Theme,
) -> Vec<(String, Position)> {
    let status = |text: String| {
        vec![(
            text,
            Position {
                entry: "status".into(),
                part: 0,
                offset: 0,
            },
        )]
    };
    let Some(detail) = detail else {
        return status(theme.paint(DIM, "", "loading…"));
    };
    match pane {
        Pane::Exchange => match &detail.exchange {
            ExchangeView::Loaded(exchange) if exchange.entries.is_empty() => {
                status(theme.paint(DIM, "", &fit(exchange::NO_EXCHANGE_RECORDED, width)))
            }
            ExchangeView::Loaded(exchange) => exchange::lines(exchange, width)
                .into_iter()
                .map(|line| {
                    let (attrs, colour) = match line.kind {
                        LineKind::Speaker(Speaker::Operator) => (BOLD, MAGENTA),
                        LineKind::Speaker(Speaker::Assistant) => (BOLD, GREEN),
                        LineKind::Text | LineKind::Blank => ("", ""),
                        LineKind::Tool => (DIM, ""),
                        LineKind::ToolPending => ("", CYAN),
                        LineKind::ToolError => ("", RED),
                        LineKind::Note => (DIM, BLUE),
                    };
                    (theme.paint(attrs, colour, &line.text), line.position)
                })
                .collect(),
            ExchangeView::Waiting(reason) => {
                let text = if reason == exchange::NO_EXCHANGE_RECORDED {
                    reason.clone()
                } else {
                    format!("waiting: {reason}")
                };
                status(theme.paint(DIM, "", &fit(&text, width)))
            }
            ExchangeView::Failed(error) => status(theme.paint(
                "",
                RED,
                &fit(&format!("exchange unavailable: {error}"), width),
            )),
        },
        Pane::Progress => progress_lines(&detail.row, width, theme, Utc::now()),
        Pane::Report => match &detail.report {
            Some(report) => exchange::wrap_positions(report, width)
                .into_iter()
                .map(|(text, offset)| {
                    (
                        text,
                        Position {
                            entry: "report".into(),
                            part: 0,
                            offset,
                        },
                    )
                })
                .collect(),
            None if detail.row.ended.is_none() => {
                status(theme.paint(DIM, "", "no report yet; the run is still going"))
            }
            None => status(theme.paint(DIM, "", "no report")),
        },
    }
}

fn progress_lines(
    row: &Row,
    width: usize,
    theme: Theme,
    now: DateTime<Utc>,
) -> Vec<(String, Position)> {
    if let Indicator::Hosted(state) = row.indicator {
        return [
            theme.paint(BOLD, "", &fit(&row.activity, width)),
            fit(state.meaning(), width),
            theme.paint(
                DIM,
                "",
                &fit(
                    &format!(
                        "no local process or event stream; agent-delegate status {}",
                        row.handle
                    ),
                    width,
                ),
            ),
        ]
        .into_iter()
        .enumerate()
        .map(|(part, text)| {
            (
                text,
                Position {
                    entry: "progress".into(),
                    part,
                    offset: 0,
                },
            )
        })
        .collect();
    }
    let progress = &row.progress;
    let phase = if !row.indicator.live() || row.indicator == Indicator::Stalled {
        row.activity.as_str()
    } else {
        match row.activity.as_str() {
            "started" | "dispatched" if !progress.first_output => "waiting for first output",
            "started" | "dispatched" => "output received",
            "message" => "writing",
            "tool result" => "working",
            "turn ended" => "between turns",
            activity if activity.starts_with("⚙ ") => "working",
            activity => activity,
        }
    };
    let activity = progress.last_activity.map_or_else(
        || {
            if progress.first_output {
                "output received"
            } else {
                "no activity yet"
            }
            .into()
        },
        |time| format!("last activity {} ago", duration(now - time)),
    );
    [
        theme.paint(BOLD, "", &fit(phase, width)),
        theme.paint(
            DIM,
            "",
            &fit(
                &format!(
                    "{} turns complete · {} tools · {activity}",
                    progress.turns, progress.tools
                ),
                width,
            ),
        ),
        match &progress.assistant {
            Some(text) => fit(&format!("assistant: {}", exchange::collapse(text)), width),
            None => theme.paint(DIM, "", &fit("no assistant line yet", width)),
        },
    ]
    .into_iter()
    .enumerate()
    .map(|(part, text)| {
        (
            text,
            Position {
                entry: "progress".into(),
                part,
                offset: 0,
            },
        )
    })
    .collect()
}

struct PaneLayout {
    lines: Vec<String>,
    positions: Arc<Vec<Position>>,
}

impl PaneLayout {
    fn new(lines: Vec<(String, Position)>) -> Self {
        let (lines, positions) = lines.into_iter().unzip();
        Self {
            lines,
            positions: Arc::new(positions),
        }
    }
}

struct DetailLayout {
    width: usize,
    theme: Theme,
    panes: [PaneLayout; 3],
}

impl DetailLayout {
    fn new(detail: &Detail, width: usize, theme: Theme) -> Self {
        Self::prepare(Some(detail), width, theme)
    }

    fn prepare(detail: Option<&Detail>, width: usize, theme: Theme) -> Self {
        Self {
            width,
            theme,
            panes: [
                PaneLayout::new(pane_lines(detail, Pane::Exchange, width, theme)),
                PaneLayout::new(pane_lines(detail, Pane::Report, width, theme)),
                PaneLayout::new(pane_lines(detail, Pane::Progress, width, theme)),
            ],
        }
    }
}

fn anchored_start(positions: &[Position], anchor: &Position) -> usize {
    let same_part =
        |position: &Position| position.entry == anchor.entry && position.part == anchor.part;
    positions
        .iter()
        .enumerate()
        .filter(|(_, position)| same_part(position) && position.offset <= anchor.offset)
        .map(|(index, _)| index)
        .next_back()
        .or_else(|| positions.iter().position(same_part))
        .or_else(|| {
            positions
                .iter()
                .position(|position| position.entry == anchor.entry)
        })
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn render_detail(
    rows: &[Row],
    state: &DashState,
    detail: Option<&Detail>,
    layout: Option<&DetailLayout>,
    pane: Pane,
    scroll: Scroll,
    width: usize,
    height: usize,
    theme: Theme,
    now: DateTime<Utc>,
) -> Frame {
    let mut lines = Vec::new();
    let Some(row) = state.current(rows) else {
        let handle = state.detail_handle.as_deref().unwrap_or("selected");
        lines.push(theme.paint(DIM, "", &fit(&format!("run {handle} unavailable"), width)));
        return Frame {
            lines,
            list_height: 0,
            pane: (0, 0),
            pane_positions: Arc::new(Vec::new()),
            pane_start: 0,
            detail_panes: None,
        };
    };
    let detail = detail.filter(|detail| same_source(&detail.row, row));
    let row = if pane == Pane::Progress {
        row
    } else {
        detail.map_or(row, |detail| &detail.row)
    };

    let status = match row.ended {
        Some(ended) => format!(
            "{} · {} · {} ago",
            row.indicator.label(),
            row.elapsed(now),
            duration(now - ended)
        ),
        None => format!("{} · {}", row.indicator.label(), row.elapsed(now)),
    };
    let estimated = pane == Pane::Exchange && detail.is_some_and(
        |detail| matches!(&detail.exchange, ExchangeView::Loaded(exchange) if exchange.estimated),
    );
    let label = if estimated { "[estimated] " } else { "" };
    let mut header = format!("{label}{}  {status}  {}", row.handle, row.route());
    if let Some(arc) = &row.arc {
        header.push_str(&format!("  {arc}"));
    }
    lines.push(format!(
        "{} {}",
        theme.paint(
            BOLD,
            &row.indicator.colour_at(now, theme),
            row.indicator.glyph_at(now, theme)
        ),
        theme.paint(BOLD, "", &fit(&header, width.saturating_sub(2)))
    ));
    let tabs = height >= 4;
    if tabs {
        let tab = |name: &str, active: bool| {
            if active {
                theme.paint(BOLD, CYAN, &format!("▸ {name}"))
            } else {
                theme.paint(DIM, "", &format!("  {name}"))
            }
        };
        lines.push(fit_styled(
            &format!(
                "{}   {}   {}",
                tab("progress [p]", pane == Pane::Progress),
                tab("exchange [e]", pane == Pane::Exchange),
                tab("report", pane == Pane::Report)
            ),
            width,
        ));
    }
    let body = height.saturating_sub(lines.len() + 1);
    let uncached;
    let prepared = match layout {
        Some(layout) => layout,
        None => {
            uncached = DetailLayout::prepare(detail, width, theme);
            &uncached
        }
    };
    let progress;
    let content = if pane == Pane::Progress {
        progress = PaneLayout::new(progress_lines(row, width, theme, now));
        &progress
    } else {
        &prepared.panes[pane.index()]
    };
    let total = content.lines.len();
    let bottom = total.saturating_sub(body);
    let positions = content.positions.clone();
    let start = match scroll {
        Scroll::Follow => bottom,
        Scroll::At(line) => state.pane_anchors[pane.index()]
            .as_ref()
            .map_or(line, |anchor| anchored_start(&positions, anchor))
            .min(bottom),
    };
    lines.extend(content.lines.iter().skip(start).take(body).cloned());
    Frame {
        lines,
        list_height: 0,
        pane: (total, body),
        pane_positions: positions.clone(),
        pane_start: start,
        detail_panes: Some([
            prepared.panes[0].positions.clone(),
            prepared.panes[1].positions.clone(),
            if pane == Pane::Progress {
                positions.clone()
            } else {
                prepared.panes[2].positions.clone()
            },
        ]),
    }
}

/// Cut a line that may carry escapes to `width` visible columns, closing
/// any style the cut leaves open.
fn fit_styled(line: &str, width: usize) -> String {
    let mut out = String::new();
    let mut rest = line;
    let mut columns = 0;
    let mut styled = false;
    while !rest.is_empty() {
        if rest.starts_with("\x1b[") {
            let Some(end) = rest.find('m') else {
                break;
            };
            out.push_str(&rest[..=end]);
            styled = true;
            rest = &rest[end + 1..];
            continue;
        }
        let end = rest.find('\x1b').unwrap_or(rest.len());
        for grapheme in rest[..end].graphemes(true) {
            let size = cells(grapheme);
            if columns + size > width {
                if styled {
                    out.push_str(RESET);
                }
                return out;
            }
            out.push_str(grapheme);
            columns += size;
        }
        if end == 0 {
            break;
        }
        rest = &rest[end..];
    }
    out
}

/// Maximum delay used to distinguish a lone Escape from a split sequence.
pub const ESC_TIMEOUT: Duration = Duration::from_millis(40);

/// Terminal input is a stream: incomplete CSI/SS3 sequences survive reads.
#[derive(Default)]
pub struct InputDecoder {
    pending: Vec<u8>,
    since: Option<Instant>,
}

impl InputDecoder {
    pub fn feed(&mut self, bytes: &[u8], now: Instant) -> Vec<Key> {
        let mut keys = self.expire(now);
        self.pending.extend_from_slice(bytes);
        keys.extend(self.decode(now));
        keys
    }

    pub fn expire(&mut self, now: Instant) -> Vec<Key> {
        if self
            .since
            .is_some_and(|since| now.duration_since(since) >= ESC_TIMEOUT)
        {
            let lone = self.pending == [0x1b];
            self.pending.clear();
            self.since = None;
            return if lone { vec![Key::Esc] } else { Vec::new() };
        }
        Vec::new()
    }

    fn timeout(&self, now: Instant, cadence: libc::c_int) -> libc::c_int {
        self.since.map_or(cadence, |since| {
            let left = ESC_TIMEOUT.saturating_sub(now.duration_since(since));
            cadence.min(left.as_millis().max(1) as libc::c_int)
        })
    }

    fn decode(&mut self, now: Instant) -> Vec<Key> {
        let mut keys = Vec::new();
        let mut index = 0;
        while index < self.pending.len() {
            let byte = self.pending[index];
            if byte != 0x1b {
                index += 1;
                keys.extend(match byte {
                    b'\r' | b'\n' => Some(Key::Enter),
                    0x03 => Some(Key::CtrlC),
                    0x09 => Some(Key::Tab),
                    0x7f | 0x08 => Some(Key::Backspace),
                    0x20..=0x7e => Some(Key::Char(byte as char)),
                    _ => None,
                });
                continue;
            }
            let Some(&introducer) = self.pending.get(index + 1) else {
                break;
            };
            if introducer != b'[' && introducer != b'O' {
                keys.push(Key::Esc);
                index += 1;
                continue;
            }
            let start = index + 2;
            let mut end = start;
            while end < self.pending.len() && (0x20..=0x3f).contains(&self.pending[end]) {
                end += 1;
            }
            if end == self.pending.len() {
                if end - index > 64 {
                    index = end;
                } // Bound malformed input retention.
                break;
            }
            let final_byte = self.pending[end];
            if !(0x40..=0x7e).contains(&final_byte) {
                index = end;
                continue;
            }
            keys.extend(match (final_byte, &self.pending[start..end]) {
                (b'A', _) => Some(Key::Up),
                (b'B', _) => Some(Key::Down),
                (b'C', _) => Some(Key::Right),
                (b'D', _) => Some(Key::Left),
                (b'~', b"5") => Some(Key::PageUp),
                (b'~', b"6") => Some(Key::PageDown),
                _ => None,
            });
            index = end + 1;
        }
        self.pending.drain(..index);
        if self.pending.is_empty() {
            self.since = None;
        } else if index > 0 || self.since.is_none() {
            self.since = Some(now);
        }
        keys
    }
}

/// Decode a complete input packet, including a standalone Escape. Interactive
/// callers retain an [`InputDecoder`] across reads instead.
pub fn parse_keys(bytes: &[u8]) -> Vec<Key> {
    let now = Instant::now();
    let mut decoder = InputDecoder::default();
    let mut keys = decoder.feed(bytes, now);
    keys.extend(decoder.expire(now + ESC_TIMEOUT));
    keys
}

static SAVED: OnceLock<libc::termios> = OnceLock::new();

fn restore_terminal() {
    if let Some(saved) = SAVED.get() {
        unsafe {
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, saved);
        }
    }
    let mut out = std::io::stdout();
    let _ = out.write_all(b"\x1b[?25h\x1b[?1049l");
    let _ = out.flush();
}

fn enter_terminal() -> Result<()> {
    let saved = *SAVED.get_or_init(|| {
        let mut termios = unsafe { std::mem::zeroed::<libc::termios>() };
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut termios) };
        termios
    });
    let mut raw = saved;
    unsafe { libc::cfmakeraw(&mut raw) };
    if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, &raw) } != 0 {
        return Err(std::io::Error::last_os_error()).context("enter raw mode");
    }
    let mut out = std::io::stdout();
    out.write_all(b"\x1b[?1049h\x1b[?25l\x1b[2J")?;
    out.flush()?;
    Ok(())
}

/// Holds the terminal in raw mode on the alternate screen and restores it
/// when dropped, including during unwinding.
struct TerminalGuard;

impl TerminalGuard {
    fn new() -> Result<Self> {
        let mut termios = unsafe { std::mem::zeroed::<libc::termios>() };
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut termios) } != 0 {
            return Err(std::io::Error::last_os_error()).context("read terminal mode");
        }
        let _ = SAVED.set(termios);
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            restore_terminal();
            previous(info);
        }));
        enter_terminal()?;
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        restore_terminal();
    }
}

/// Signals that end the dashboard. Each one restores the terminal before the
/// process takes the signal's default action.
const EXIT_SIGNALS: [libc::c_int; 3] = [libc::SIGTERM, libc::SIGHUP, libc::SIGINT];
static SIGNAL_WRITE: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_exit_signal(signal: libc::c_int) {
    let byte = signal as u8;
    unsafe {
        libc::write(
            SIGNAL_WRITE.load(Ordering::Relaxed),
            (&byte as *const u8).cast(),
            1,
        );
    }
}

/// A self-pipe that turns exit signals into a descriptor the poll loop reads.
/// Signals already ignored, as under `nohup`, stay ignored. Dropping it
/// restores the previous dispositions.
struct SignalPipe {
    read: libc::c_int,
    write: libc::c_int,
    previous: Vec<(libc::c_int, libc::sigaction)>,
}

impl SignalPipe {
    fn install() -> Result<Self> {
        let mut fds = [0; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            return Err(std::io::Error::last_os_error()).context("create signal pipe");
        }
        SIGNAL_WRITE.store(fds[1], Ordering::Relaxed);
        let mut pipe = Self {
            read: fds[0],
            write: fds[1],
            previous: Vec::new(),
        };
        for signal in EXIT_SIGNALS {
            let mut previous = unsafe { std::mem::zeroed::<libc::sigaction>() };
            if unsafe { libc::sigaction(signal, std::ptr::null(), &mut previous) } != 0
                || previous.sa_sigaction == libc::SIG_IGN
            {
                continue;
            }
            let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
            action.sa_sigaction = on_exit_signal as extern "C" fn(libc::c_int) as usize;
            action.sa_flags = libc::SA_RESTART;
            unsafe { libc::sigemptyset(&mut action.sa_mask) };
            if unsafe { libc::sigaction(signal, &action, std::ptr::null_mut()) } != 0 {
                return Err(std::io::Error::last_os_error()).context("install signal handler");
            }
            pipe.previous.push((signal, previous));
        }
        Ok(pipe)
    }

    fn fd(&self) -> libc::c_int {
        self.read
    }

    /// The first exit signal received since the last call, if any.
    fn received(&self) -> Option<libc::c_int> {
        let mut byte = 0u8;
        let size = unsafe { libc::read(self.read, (&mut byte as *mut u8).cast(), 1) };
        (size == 1).then_some(byte as libc::c_int)
    }
}

impl Drop for SignalPipe {
    fn drop(&mut self) {
        for (signal, previous) in &self.previous {
            unsafe { libc::sigaction(*signal, previous, std::ptr::null_mut()) };
        }
        SIGNAL_WRITE.store(-1, Ordering::Relaxed);
        unsafe {
            libc::close(self.read);
            libc::close(self.write);
        }
    }
}

fn terminal_size() -> (usize, usize) {
    let mut size = unsafe { std::mem::zeroed::<libc::winsize>() };
    if unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size) } == 0
        && size.ws_col > 0
        && size.ws_row > 0
    {
        (size.ws_col as usize, size.ws_row as usize)
    } else {
        (80, 24)
    }
}

fn command_id(prefix: &str) -> String {
    let nonce = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("dash-{prefix}-{}-{nonce}", std::process::id())
}

fn cancel(store: &RunStore, handle: &str) -> String {
    match store.paths(handle).and_then(|paths| {
        crate::cancel_run(&paths, &command_id("cancel"), Some("cancelled from dash"))
    }) {
        Ok(outcome) => match outcome.reason {
            Some(reason) => format!("cancel {handle}: {} ({reason})", outcome.outcome),
            None => format!("cancel {handle}: {}", outcome.outcome),
        },
        Err(error) => format!("cancel {handle} failed: {error:#}"),
    }
}

fn describe(kind: &str, handle: &str, outcome: &ControlOutcome) -> String {
    let mut text = format!("{kind} {handle}: {}", outcome.outcome);
    if let Some(detail) = &outcome.detail {
        text.push_str(&format!(" ({detail})"));
    }
    if let Some(new_handle) = &outcome.new_handle {
        text.push_str(&format!(" → {new_handle}"));
    }
    text
}

fn steer(store: &RunStore, handle: &str, text: &str) -> String {
    match store
        .paths(handle)
        .and_then(|paths| crate::control::request_steer(&paths, &command_id("steer"), text))
    {
        Ok(outcome) => describe("steer", handle, &outcome),
        Err(error) => format!("steer {handle} failed: {error:#}"),
    }
}

fn queue(store: &RunStore, handle: &str, brief: &str) -> String {
    match store
        .paths(handle)
        .and_then(|paths| crate::control::request_follow_up(&paths, &command_id("queue"), brief))
    {
        Ok(outcome) => describe("queue", handle, &outcome),
        Err(error) => format!("queue {handle} failed: {error:#}"),
    }
}

struct ValidationRequest {
    id: u64,
    action: Action,
    deadline: Instant,
}

/// Admission has a bounded queue and a UI deadline. Late results cannot open
/// an editor or deliver an action, and this worker is never joined on quit.
struct Validations {
    request: mpsc::SyncSender<ValidationRequest>,
    result: mpsc::Receiver<(u64, Result<Option<String>>)>,
    pending: BTreeMap<u64, ValidationRequest>,
    next: u64,
}

impl Validations {
    fn new(store: RunStore) -> Self {
        Self::with_validator(move |action, deadline| action_unavailable(&store, action, deadline))
    }

    fn with_validator(
        validate: impl Fn(&Action, Instant) -> Result<Option<String>> + Send + 'static,
    ) -> Self {
        let (request, requests) = mpsc::sync_channel::<ValidationRequest>(1);
        let (results, result) = mpsc::channel();
        thread::spawn(move || {
            while let Ok(request) = requests.recv() {
                let reason = if Instant::now() >= request.deadline {
                    Ok(Some(STATE_BUSY.into()))
                } else {
                    validate(&request.action, request.deadline)
                };
                if results.send((request.id, reason)).is_err() {
                    break;
                }
            }
        });
        Self {
            request,
            result,
            pending: BTreeMap::new(),
            next: 0,
        }
    }

    fn start(&mut self, action: Action, state: &mut DashState, now: Instant) {
        let (handle, kind) = action.target().expect("run action needs validation");
        if state.progress.contains_key(handle) {
            state.notify(format!("action pending for {handle}"));
            return;
        }
        let request = ValidationRequest {
            id: self.next,
            action: action.clone(),
            deadline: now + ACTION_CHECK_WAIT,
        };
        self.next = self.next.wrapping_add(1);
        let id = request.id;
        let deadline = request.deadline;
        match self.request.try_send(request) {
            Ok(()) => {
                state
                    .progress
                    .insert(handle.to_owned(), format!("checking {kind} {handle}"));
                self.pending.insert(
                    id,
                    ValidationRequest {
                        id,
                        action,
                        deadline,
                    },
                );
            }
            Err(_) => state.notify(format!("{kind} unavailable: {STATE_BUSY}")),
        }
    }

    fn ready(&mut self, state: &mut DashState, now: Instant) -> Vec<ValidationRequest> {
        let mut ready = Vec::new();
        while let Ok((id, result)) = self.result.try_recv() {
            if let Some(request) = self.pending.remove(&id) {
                let (handle, kind) = request.action.target().unwrap();
                state.progress.remove(handle);
                let reason = if now >= request.deadline {
                    Some(STATE_BUSY.into())
                } else {
                    result.unwrap_or_else(|_| Some("run state could not be read; try again".into()))
                };
                if let Some(reason) = reason {
                    state.notify(format!("{kind} unavailable: {reason}"));
                } else {
                    ready.push(request);
                }
            }
        }
        let expired: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, request)| now >= request.deadline)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            let request = self.pending.remove(&id).unwrap();
            let (handle, kind) = request.action.target().unwrap();
            state.progress.remove(handle);
            state.notify(format!("{kind} unavailable: {STATE_BUSY}"));
        }
        ready
    }
}

/// Actions in flight, each on its own thread so a cancel's grace wait or a
/// steer's delivery wait never blocks redraws.
#[derive(Default)]
struct Jobs {
    running: BTreeMap<String, (String, JoinHandle<String>)>,
}

impl Jobs {
    /// Start `job` under `description` unless one with that description is
    /// already running.
    fn start(
        &mut self,
        description: String,
        handle: &str,
        job: impl FnOnce() -> String + Send + 'static,
    ) {
        if let MapEntry::Vacant(entry) = self.running.entry(handle.to_owned()) {
            entry.insert((description, thread::spawn(job)));
        }
    }

    /// Take `(description, handle, outcome)` of every job that has finished.
    fn finished(&mut self) -> Vec<(String, String, String)> {
        let done: Vec<String> = self
            .running
            .iter()
            .filter(|(_, (_, thread))| thread.is_finished())
            .map(|(handle, _)| handle.clone())
            .collect();
        done.into_iter()
            .filter_map(|handle| {
                let (description, thread) = self.running.remove(&handle)?;
                let outcome = join(&description, thread);
                Some((description, handle, outcome))
            })
            .collect()
    }

    fn is_empty(&self) -> bool {
        self.running.is_empty()
    }

    /// Wait for the jobs still running once the screen is restored. Writes
    /// to a hung-up terminal are dropped rather than fatal.
    fn wait(self) {
        let mut err = std::io::stderr();
        for (_, (description, thread)) in self.running {
            let _ = writeln!(err, "waiting for {}…", exchange::collapse(&description));
            let _ = writeln!(err, "{}", exchange::collapse(&join(&description, thread)));
        }
    }
}

fn join(description: &str, thread: JoinHandle<String>) -> String {
    thread
        .join()
        .unwrap_or_else(|_| format!("{description} failed: its thread panicked"))
}

fn acknowledge(store: &RunStore, handle: &str) -> String {
    match store
        .paths(handle)
        .and_then(|paths| events::acknowledge(&paths, COLLECT_CONSUMER))
    {
        Ok(Some(_)) => format!("collected {handle}"),
        Ok(None) => format!("{handle} is not ready"),
        Err(error) => format!("ack {handle} failed: {error:#}"),
    }
}

/// Open `$EDITOR` on an empty file and return what was written, or `None`
/// when nothing was.
fn compose(store: &RunStore, handle: &str, kind: &str) -> Result<Option<String>> {
    let directory = store.root().join("dash");
    let path = directory.join(format!("{}-{handle}.md", command_id(kind)));
    std::fs::create_dir_all(&directory)?;
    message_file(
        &path,
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true),
    )?;
    let editor = std::env::var("EDITOR")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "vi".into());
    restore_terminal();
    let edited = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("{editor} \"$1\""))
        .arg("sh")
        .arg(&path)
        .status();
    let text = message_file(&path, std::fs::OpenOptions::new().read(true)).and_then(|mut file| {
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        Ok(text)
    });
    let _ = std::fs::remove_file(&path);
    enter_terminal()?;
    let status = edited.context("start editor")?;
    if !status.success() {
        bail!("editor exited with {status}");
    }
    Ok(Some(text?).filter(|text| !text.trim().is_empty()))
}

/// Open an editor message file without blocking. Only a regular file is
/// accepted, so a FIFO or device in its place is refused instead of waited on.
fn message_file(
    path: &std::path::Path,
    options: &mut std::fs::OpenOptions,
) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = options
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .context("open message file")?;
    if !file.metadata()?.is_file() {
        bail!("message file is not a regular file");
    }
    Ok(file)
}

/// The modification time and size of a file, to tell a change without
/// reading it.
type Stamp = Option<(SystemTime, u64)>;

fn stamp(path: &std::path::Path) -> Stamp {
    let metadata = std::fs::metadata(path).ok()?;
    Some((metadata.modified().ok()?, metadata.len()))
}

fn report_path(paths: &RunPaths, meta: Option<&RunMeta>) -> PathBuf {
    meta.and_then(|meta| meta.report_path.clone())
        .unwrap_or_else(|| paths.report.clone())
}

fn read_report(path: &std::path::Path) -> Option<String> {
    let file = std::fs::File::open(path).ok()?;
    let mut text = String::new();
    file.take(REPORT_BYTES).read_to_string(&mut text).ok()?;
    Some(text)
}

fn exchange_view(
    stores: &Stores,
    row: &Row,
    paths: Option<&RunPaths>,
    cursor: &mut exchange::RunCursor,
) -> ExchangeView {
    let Some(_session) = &row.session else {
        return ExchangeView::Waiting(exchange::NO_EXCHANGE_RECORDED.into());
    };
    let result = paths
        .ok_or_else(|| anyhow::anyhow!("run is unavailable"))
        .and_then(
            |paths| match stores.read_updates(paths, EXCHANGE_LIMITS, cursor) {
                Err(error) if exchange::is_incremental_unsupported(&error) => {
                    stores.read_run(paths, EXCHANGE_LIMITS)
                }
                result => result,
            },
        );
    match result {
        Ok(exchange) => ExchangeView::Loaded(exchange),
        Err(error) if exchange::is_unrecorded(&error) => {
            ExchangeView::Waiting(exchange::NO_EXCHANGE_RECORDED.into())
        }
        Err(error) if exchange::is_not_found(&error) => {
            ExchangeView::Waiting("the agent has not written to its session yet".into())
        }
        Err(error) => ExchangeView::Failed(format!("{error:#}")),
    }
}

const DETAIL_CHECK: Duration = Duration::from_millis(500);
const DETAIL_REREAD: Duration = Duration::from_secs(2);

fn same_source(a: &Row, b: &Row) -> bool {
    a.handle == b.handle && a.backend == b.backend && a.session == b.session
}

/// Worker-owned file observations and parsed content for one run.
struct DetailReader {
    loaded: Option<Detail>,
    cursor: exchange::RunCursor,
    session_file: Option<PathBuf>,
    report_file: Option<PathBuf>,
    session: Stamp,
    boundary: (Stamp, Stamp, Stamp),
    report: Stamp,
    read_at: Instant,
    revision: u64,
    layout_revision: u64,
    layout: Option<Arc<DetailLayout>>,
}

impl DetailReader {
    fn new() -> Self {
        Self {
            loaded: None,
            cursor: exchange::RunCursor::retaining(),
            session_file: None,
            report_file: None,
            session: None,
            boundary: (None, None, None),
            report: None,
            read_at: Instant::now() - DETAIL_REREAD,
            revision: 0,
            layout_revision: 0,
            layout: None,
        }
    }

    fn get(
        &mut self,
        store: &RunStore,
        stores: &Stores,
        row: &Row,
        pane: Pane,
        now: Instant,
    ) -> &Detail {
        let settled = self
            .loaded
            .as_ref()
            .is_some_and(|detail| same_source(&detail.row, row));
        if !settled {
            self.session_file = None;
            self.session = None;
            self.boundary = (None, None, None);
            self.cursor = exchange::RunCursor::retaining();
            self.loaded = Some(Detail {
                row: row.clone(),
                exchange: ExchangeView::Waiting("loading…".into()),
                report: None,
            });
            self.revision = self.revision.wrapping_add(1);
        }
        let paths = store.paths(&row.handle).ok();
        if pane == Pane::Exchange {
            if self.session_file.as_deref().and_then(stamp).is_none() {
                self.session_file = row
                    .session
                    .as_deref()
                    .and_then(|session| stores.session_file(&row.backend, session));
            }
            let session = self.session_file.as_deref().and_then(stamp);
            let boundary = paths.as_ref().map_or((None, None, None), |paths| {
                (
                    stamp(&paths.dir.join("exchange-boundary.json")),
                    stamp(&paths.dir.join("codex-activity-boundary.json")),
                    stamp(&paths.exit),
                )
            });
            let changed = !settled
                || session != self.session
                || boundary != self.boundary
                || (self.session_file.is_none()
                    && row.ended.is_none()
                    && now.duration_since(self.read_at) >= DETAIL_REREAD)
                || matches!(&self.loaded.as_ref().unwrap().exchange, ExchangeView::Waiting(reason) if reason == "loading…");
            if changed {
                if boundary != self.boundary
                    || session
                        .zip(self.session)
                        .is_some_and(|(new, old)| new.1 < old.1)
                {
                    self.cursor = exchange::RunCursor::retaining();
                }
                let exchange = exchange_view(stores, row, paths.as_ref(), &mut self.cursor);
                let detail = self.loaded.as_mut().unwrap();
                // An empty incremental batch does not erase retained content.
                if !matches!(
                    (&exchange, &detail.exchange),
                    (ExchangeView::Waiting(_), ExchangeView::Loaded(_))
                ) {
                    detail.exchange = exchange;
                }
                self.session = session;
                self.boundary = boundary;
                self.read_at = now;
                self.revision = self.revision.wrapping_add(1);
            }
        }
        let meta = paths.as_ref().and_then(|paths| paths.read_meta().ok());
        let report_file = paths
            .as_ref()
            .map(|paths| report_path(paths, meta.as_ref()));
        let report = report_file.as_deref().and_then(stamp);
        let detail = self.loaded.as_mut().unwrap();
        if !settled || report_file != self.report_file || report != self.report {
            detail.report = report_file.as_deref().and_then(read_report);
            self.report = report;
            self.report_file = report_file;
            self.revision = self.revision.wrapping_add(1);
        }
        if detail.row != *row {
            self.revision = self.revision.wrapping_add(1);
        }
        detail.row = row.clone();
        detail
    }

    fn layout(&mut self, width: usize, theme: Theme) -> Arc<DetailLayout> {
        if self.layout_revision != self.revision
            || self
                .layout
                .as_ref()
                .is_none_or(|layout| layout.width != width || layout.theme != theme)
        {
            self.layout = Some(Arc::new(DetailLayout::new(
                self.loaded.as_ref().expect("detail was read"),
                width,
                theme,
            )));
            self.layout_revision = self.revision;
        }
        self.layout.as_ref().unwrap().clone()
    }
}

struct DetailRequest {
    row: Row,
    pane: Pane,
    width: usize,
    theme: Theme,
}
struct LoadedDetail {
    detail: Detail,
    layout: Arc<DetailLayout>,
}

/// A bounded worker queue keeps all discovery, file IO and parsing off the
/// input thread. The last parsed detail stays visible while a read is pending.
struct DetailCache {
    request: mpsc::SyncSender<DetailRequest>,
    result: mpsc::Receiver<LoadedDetail>,
    loaded: Option<LoadedDetail>,
    pending: bool,
    checked: Instant,
    requested_pane: Option<Pane>,
}

impl DetailCache {
    fn new(store: RunStore) -> Self {
        Self::with_reader(move || {
            let mut stores = Stores::from_env();
            let mut readers = BTreeMap::<String, DetailReader>::new();
            move |request: DetailRequest| {
                for (handle, reader) in &mut readers {
                    if handle != &request.row.handle {
                        reader.layout = None;
                    }
                }
                stores.reopen();
                let reader = readers
                    .entry(request.row.handle.clone())
                    .or_insert_with(DetailReader::new);
                let detail = reader
                    .get(&store, &stores, &request.row, request.pane, Instant::now())
                    .clone();
                LoadedDetail {
                    detail,
                    layout: reader.layout(request.width, request.theme),
                }
            }
        })
    }

    fn with_reader<F, R>(init: F) -> Self
    where
        F: FnOnce() -> R + Send + 'static,
        R: FnMut(DetailRequest) -> LoadedDetail + 'static,
    {
        let (request, requests) = mpsc::sync_channel::<DetailRequest>(1);
        let (results, result) = mpsc::channel();
        thread::spawn(move || {
            let mut read = init();
            while let Ok(request) = requests.recv() {
                if results.send(read(request)).is_err() {
                    break;
                }
            }
        });
        Self {
            request,
            result,
            loaded: None,
            pending: false,
            checked: Instant::now() - DETAIL_CHECK,
            requested_pane: None,
        }
    }

    fn get(
        &mut self,
        row: &Row,
        pane: Pane,
        width: usize,
        theme: Theme,
        now: Instant,
    ) -> Option<&LoadedDetail> {
        if pane == Pane::Progress {
            return None;
        }
        loop {
            match self.result.try_recv() {
                Ok(detail) => {
                    self.pending = false;
                    if same_source(&detail.detail.row, row) {
                        self.loaded = Some(detail);
                    }
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.pending = false;
                    break;
                }
            }
        }
        let loaded = self
            .loaded
            .as_ref()
            .filter(|loaded| same_source(&loaded.detail.row, row));
        let changed = loaded.is_none_or(|loaded| {
            loaded.detail.row != *row
                || loaded.layout.width != width
                || loaded.layout.theme != theme
        });
        if !self.pending
            && (changed
                || self.requested_pane != Some(pane)
                || now.duration_since(self.checked) >= DETAIL_CHECK)
        {
            self.pending = self
                .request
                .try_send(DetailRequest {
                    row: row.clone(),
                    pane,
                    width,
                    theme,
                })
                .is_ok();
            self.checked = now;
            self.requested_pane = Some(pane);
            if !self.pending {
                let detail = Detail {
                    row: row.clone(),
                    exchange: ExchangeView::Failed("detail reader stopped".into()),
                    report: None,
                };
                self.loaded = Some(LoadedDetail {
                    layout: Arc::new(DetailLayout::new(&detail, width, theme)),
                    detail,
                });
            }
        }
        self.loaded
            .as_mut()
            .filter(|loaded| same_source(&loaded.detail.row, row))
            .map(|loaded| {
                loaded.detail.row = row.clone();
                &*loaded
            })
    }
}

fn draw(lines: &[String]) -> Result<()> {
    let mut frame = String::from("\x1b[H");
    for (index, line) in lines.iter().enumerate() {
        if index > 0 {
            frame.push_str("\r\n");
        }
        frame.push_str(line);
        frame.push_str("\x1b[K");
    }
    let mut out = std::io::stdout();
    out.write_all(frame.as_bytes())?;
    out.flush()?;
    Ok(())
}

/// Run the interactive dashboard until the operator quits.
pub fn run_interactive(store: &RunStore, scope: &Scope) -> Result<()> {
    let tty = |fd| unsafe { libc::isatty(fd) } == 1;
    if !tty(libc::STDIN_FILENO) || !tty(libc::STDOUT_FILENO) {
        bail!("dash needs an interactive terminal on stdin and stdout; use --once for a snapshot");
    }
    std::fs::create_dir_all(store.runs_dir())?;
    let monitor = events::EventMonitor::new(&store.runs_dir())?;
    let signals = SignalPipe::install()?;
    let mut jobs = Jobs::default();
    let result = TerminalGuard::new()
        .and_then(|_guard| dash_loop(store, scope, &monitor, &signals, &mut jobs));
    let signal = match &result {
        Ok(signal) => *signal,
        Err(_) => signals.received(),
    };
    drop(signals);
    jobs.wait();
    if let Some(signal) = signal {
        unsafe { libc::raise(signal) };
    }
    result.map(|_| ())
}

/// Animate running marks and refresh pending actions promptly; otherwise
/// update elapsed times once a second.
fn poll_timeout(rows: &[Row], jobs: &Jobs) -> libc::c_int {
    if !jobs.is_empty() {
        100
    } else if rows.iter().any(|row| row.indicator == Indicator::Running) {
        150
    } else {
        1000
    }
}

/// Run the dashboard until the operator quits, returning the exit signal
/// that ended it, if any.
fn dash_loop(
    store: &RunStore,
    scope: &Scope,
    monitor: &events::EventMonitor,
    signals: &SignalPipe,
    jobs: &mut Jobs,
) -> Result<Option<libc::c_int>> {
    let theme = Theme::from_env();
    let mut state = DashState::default();
    let mut cache = RowCache::default();
    let mut row_worker = RowWorker::new(store.clone(), scope.clone());
    let mut validations = Validations::new(store.clone());
    let mut detail = DetailCache::new(store.clone());
    let mut input = InputDecoder::default();
    loop {
        for (_description, handle, outcome) in jobs.finished() {
            state.progress.remove(&handle);
            state.notify(outcome);
            row_worker.update(&handle);
        }
        let initializing = !row_worker.loaded;
        row_worker.receive(monitor, &mut cache);
        if !row_worker.loaded && state.notice.is_none() {
            state.notify("loading runs… q quit");
        } else if initializing && row_worker.loaded {
            state.notice = None;
        }
        let rows = cache.rows();
        state.expire(Instant::now());
        state.reconcile(&rows);
        let (width, height) = terminal_size();
        let current = match (state.mode, state.current(&rows)) {
            (Mode::Detail { pane, .. }, Some(row)) => {
                detail.get(row, pane, width, theme, Instant::now())
            }
            _ => None,
        };
        let frame = render_cached_at(
            &rows,
            &state,
            current.map(|loaded| &loaded.detail),
            current.map(|loaded| &*loaded.layout),
            width,
            height,
            theme,
            Utc::now(),
        );
        state.fit(&frame);
        draw(&frame.lines)?;
        let mut descriptors = [
            libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: monitor.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: signals.fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let cadence = if detail.pending || row_worker.pending || !validations.pending.is_empty() {
            poll_timeout(&rows, jobs).min(50)
        } else {
            poll_timeout(&rows, jobs)
        };
        let timeout = input.timeout(Instant::now(), cadence);
        let ready = unsafe { libc::poll(descriptors.as_mut_ptr(), 3, timeout) };
        if ready == -1 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error).context("poll terminal and run events");
        }
        if let Some(signal) = signals.received() {
            return Ok(Some(signal));
        }
        if descriptors[1].revents != 0 {
            if let Some(changes) = monitor.wait_until(Some(Instant::now()))? {
                if changes.rescan {
                    monitor.watch(&store.runs_dir())?;
                    row_worker.queued.rescan = true;
                } else {
                    for handle in &changes.new_runs {
                        if let Ok(paths) = store.paths(handle) {
                            let _ = monitor.watch(&paths.dir);
                        }
                        row_worker.update(handle);
                    }
                    for directory in &changes.directories {
                        if let Some(handle) = directory.file_name().and_then(|name| name.to_str()) {
                            row_worker.update(handle);
                        }
                    }
                }
            }
        }
        let mut keys = input.expire(Instant::now());
        if descriptors[0].revents != 0 {
            let mut buffer = [0u8; 64];
            let size = std::io::stdin().read(&mut buffer)?;
            if size == 0 {
                return Ok(None);
            }
            keys.extend(input.feed(&buffer[..size], Instant::now()));
        }
        for key in keys {
            if let Mode::Detail { pane, .. } = state.mode {
                if let Some(row) = state.current(&rows) {
                    if let Some(loaded) = detail.get(row, pane, width, theme, Instant::now()) {
                        let prepared = render_cached_at(
                            &rows,
                            &state,
                            Some(&loaded.detail),
                            Some(&loaded.layout),
                            width,
                            height,
                            theme,
                            Utc::now(),
                        );
                        state.fit(&prepared);
                    }
                }
            }
            match state.handle(key, &rows) {
                Some(Action::Quit) => return Ok(None),
                Some(Action::Refresh) => row_worker.queued.rescan = true,
                Some(action) => validations.start(action, &mut state, Instant::now()),
                None => {}
            }
        }
        if let Some(signal) = signals.received() {
            return Ok(Some(signal));
        }
        // Input and signals take precedence over worker replies in this poll.
        for request in validations.ready(&mut state, Instant::now()) {
            let action = request.action;
            let (handle, kind) = action.target().unwrap();
            row_worker.update(handle);
            if Instant::now() >= request.deadline {
                state.notify(format!("{kind} unavailable: {STATE_BUSY}"));
                continue;
            }
            if !rows.iter().any(|row| row.handle == handle) {
                state.notify(format!("run {handle} unavailable"));
                continue;
            }
            match action {
                Action::Cancel(handle) => {
                    let description = format!("cancelling {handle}");
                    state.progress.insert(handle.clone(), description.clone());
                    let store = store.clone();
                    let run = handle.clone();
                    jobs.start(description, &handle, move || cancel(&store, &run));
                }
                Action::Ack(handle) => {
                    let description = format!("collect {handle}");
                    state.progress.insert(handle.clone(), description.clone());
                    let store = store.clone();
                    let run = handle.clone();
                    jobs.start(description, &handle, move || acknowledge(&store, &run));
                }
                Action::Steer(handle) => {
                    start_input(store, jobs, &mut state, &handle, "steer", steer)
                }
                Action::Queue(handle) => {
                    start_input(store, jobs, &mut state, &handle, "queue", queue)
                }
                Action::Quit | Action::Refresh => unreachable!(),
            }
        }
    }
}

fn action_unavailable(
    store: &RunStore,
    action: &Action,
    deadline: Instant,
) -> Result<Option<String>> {
    let Some((handle, kind)) = action.target() else {
        return Ok(None);
    };
    let paths = store.paths(handle)?;
    if !paths.dir.is_dir() {
        return Ok(Some("run is unavailable".into()));
    }
    if kind == "collect" && !paths.events.exists() {
        return Ok(Some("run is not ready for collect".into()));
    }
    let events = events::read_until(&paths, deadline)?;
    let ended = events.iter().any(|event| events::is_terminal(&event.kind));
    let meta = paths.read_meta()?;
    match kind {
        "steer" if ended => Ok(Some("run is terminal".into())),
        "steer" => crate::control::steer_unavailable(&paths),
        "cancel" if ended => Ok(Some("run is already terminal".into())),
        "collect" if events::pending_in(&events, COLLECT_CONSUMER).is_none() => {
            Ok(Some("run is not ready for collect".into()))
        }
        "queue" if ended && meta.session_id.is_none() => Ok(Some(
            "the executor has no confirmed session to resume".into(),
        )),
        _ => Ok(None),
    }
}

/// Compose a message in the editor and deliver it off the UI thread. Leaving
/// the editor with nothing written sends nothing and says so.
fn start_input(
    store: &RunStore,
    jobs: &mut Jobs,
    state: &mut DashState,
    handle: &str,
    kind: &'static str,
    deliver: fn(&RunStore, &str, &str) -> String,
) {
    start_input_with(store, jobs, state, handle, kind, deliver, compose)
}

#[allow(clippy::too_many_arguments)]
fn start_input_with(
    store: &RunStore,
    jobs: &mut Jobs,
    state: &mut DashState,
    handle: &str,
    kind: &'static str,
    deliver: fn(&RunStore, &str, &str) -> String,
    compose: impl FnOnce(&RunStore, &str, &str) -> Result<Option<String>>,
) {
    if jobs.running.contains_key(handle) || state.progress.contains_key(handle) {
        state.notify(format!("action pending for {handle}"));
        return;
    }
    match compose(store, handle, kind) {
        Ok(Some(text)) => {
            let description = format!("{kind} {handle}");
            state
                .progress
                .insert(handle.to_owned(), description.clone());
            let store = store.clone();
            let run = handle.to_owned();
            jobs.start(description, handle, move || deliver(&store, &run, &text));
        }
        Ok(None) => state.notify(format!("{kind}: nothing written, nothing sent")),
        Err(error) => state.notify(format!("{kind} failed: {error:#}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_validation_ignores_late_admission_and_accepts_a_fresh_request() {
        let (request, requests) = mpsc::sync_channel(1);
        let (results, result) = mpsc::channel();
        let mut validations = Validations {
            request,
            result,
            pending: BTreeMap::new(),
            next: 0,
        };
        let mut state = DashState::default();
        let now = Instant::now();
        let action = Action::Steer("fixture-run".into());
        validations.start(action.clone(), &mut state, now);
        let first = requests.try_recv().unwrap();
        assert!(state.progress["fixture-run"].starts_with("checking steer"));
        validations.start(Action::Queue("fixture-run".into()), &mut state, now);
        assert!(state
            .notice
            .as_ref()
            .unwrap()
            .text
            .contains("action pending"));
        assert!(requests.try_recv().is_err());
        assert!(validations.ready(&mut state, first.deadline).is_empty());
        assert!(state.progress.is_empty());
        assert!(state.notice.as_ref().unwrap().text.contains(STATE_BUSY));

        validations.start(action.clone(), &mut state, first.deadline);
        let fresh = requests.try_recv().unwrap();
        results.send((first.id, Ok(None))).unwrap();
        assert!(validations.ready(&mut state, first.deadline).is_empty());
        assert!(state.progress.contains_key("fixture-run"));
        results.send((fresh.id, Ok(None))).unwrap();
        let ready = validations.ready(&mut state, first.deadline);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].action, action);
        assert!(state.progress.is_empty());
    }

    fn sample(handle: &str, indicator: Indicator) -> Row {
        let now = Utc::now();
        let ended = (!indicator.live()).then(|| now - chrono::Duration::seconds(30));
        Row {
            handle: handle.into(),
            label: handle.split('-').next().unwrap_or(handle).into(),
            indicator,
            backend: "claude".into(),
            model: "fixture-model".into(),
            effort: "low".into(),
            arc: Some("fixture-change".into()),
            dispatched: Some(now - chrono::Duration::seconds(90)),
            ended,
            activity: if ended.is_some() {
                "done".into()
            } else {
                "⚙ grep".into()
            },
            session: None,
            progress: Progress::default(),
            steer: SteerSupport::Ready,
        }
    }

    fn strip(line: &str) -> String {
        let mut text = String::new();
        let mut chars = line.chars();
        while let Some(ch) = chars.next() {
            if ch == '\x1b' {
                for next in chars.by_ref() {
                    if next.is_ascii_alphabetic() {
                        break;
                    }
                }
            } else {
                text.push(ch);
            }
        }
        text
    }

    #[test]
    fn durations_read_compactly() {
        let seconds = |n| chrono::Duration::seconds(n);
        assert_eq!(duration(seconds(42)), "42s");
        assert_eq!(duration(seconds(125)), "2m");
        assert_eq!(duration(seconds(3 * 3600 + 7 * 60)), "3h07m");
        assert_eq!(duration(seconds(2 * 86400 + 5 * 3600)), "2d5h");
        assert_eq!(duration(seconds(-5)), "0s");
    }

    fn rgb(colour: &str) -> [i32; 3] {
        let fields: Vec<i32> = colour
            .trim_start_matches("\x1b[38;2;")
            .trim_end_matches('m')
            .split(';')
            .map(|field| field.parse().unwrap())
            .collect();
        [fields[0], fields[1], fields[2]]
    }

    #[test]
    fn truecolor_running_mark_keeps_its_shape_and_cycles_colour_by_time() {
        let now = DateTime::from_timestamp(0, 0).unwrap();
        let at = |ms| now + chrono::Duration::milliseconds(ms);
        let rows = vec![sample("running", Indicator::Running)];
        let mut state = DashState::default();
        for elapsed in [0, 17, 123, 750, 1400, 2399, 4000, 8017] {
            let frame = render_at(&rows, &state, None, 80, 8, Theme::COLOUR, at(elapsed));
            assert!(strip(&frame.lines[1]).contains('⣿'), "{:?}", frame.lines[1]);
            assert!(
                frame.lines[1].contains(&Indicator::Running.colour_at(at(elapsed), Theme::COLOUR))
            );
        }
        let colour = |ms| Indicator::Running.colour_at(at(ms), Theme::COLOUR);
        for ms in [0, 300, 1200, 2000] {
            assert_eq!(colour(ms), colour(ms + RUNNING_CYCLE_MS));
        }
        let (bright, dim) = (rgb(&colour(0)), rgb(&colour(RUNNING_CYCLE_MS / 2)));
        let spread = (0..3)
            .map(|channel| (bright[channel] - dim[channel]).abs())
            .max();
        assert!(spread >= Some(60), "{bright:?} vs {dim:?}");
        assert!((2000..=3000).contains(&RUNNING_CYCLE_MS));

        state.handle(Key::Enter, &rows);
        let frame = render_at(&rows, &state, None, 80, 8, Theme::COLOUR, now);
        assert!(frame.lines[0].contains(&colour(0)));
        assert!(strip(&frame.lines[0]).starts_with('⣿'));
    }

    #[test]
    fn fallback_running_mark_alternates_two_frames_by_time() {
        let now = DateTime::from_timestamp(0, 0).unwrap();
        let rows = vec![sample("running", Indicator::Running)];
        let state = DashState::default();
        let mark = |theme, ms| {
            let time = now + chrono::Duration::milliseconds(ms);
            let frame = render_at(&rows, &state, None, 80, 8, theme, time);
            strip(&frame.lines[1]).chars().nth(1).unwrap()
        };
        let expected = |ms: i64| if (ms / 750) % 2 == 0 { '⣯' } else { '⣟' };
        for theme in [Theme::PALETTE, Theme::PLAIN] {
            for redraws in [
                vec![0, 125, 250, 375, 500, 625, 749, 750, 875, 1499, 1500, 2250],
                vec![0, 17, 749, 760, 1600, 3000, 3749, 3750],
                vec![2250, 30, 1499, 751],
            ] {
                for ms in redraws {
                    assert_eq!(mark(theme, ms), expected(ms), "{theme:?} at {ms}ms");
                }
            }
        }
        let frame = render_at(&rows, &state, None, 80, 8, Theme::PALETTE, now);
        assert!(frame.lines[1].contains(CYAN));
        assert!(!frame.lines.join("").contains("38;2"));
        let frame = render_at(&rows, &state, None, 80, 8, Theme::PLAIN, now);
        assert!(!frame.lines.join("").contains(CYAN));
    }

    #[test]
    fn running_rows_redraw_on_a_steady_timer() {
        let jobs = Jobs::default();
        let running = vec![sample("live", Indicator::Running)];
        assert!((125..=250).contains(&poll_timeout(&running, &jobs)));
        let settled = vec![
            sample("stalled", Indicator::Stalled),
            sample("ready", Indicator::Ready),
        ];
        assert_eq!(poll_timeout(&settled, &jobs), 1000);
    }

    #[test]
    fn progress_frames_do_not_request_native_reads_even_with_exchange_pending() {
        let (started, receive_started) = mpsc::channel();
        let (release, receive_release) = mpsc::channel();
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reads.clone();
        let mut cache = DetailCache::with_reader(move || {
            move |request: DetailRequest| {
                observed.fetch_add(1, Ordering::Relaxed);
                started.send(()).unwrap();
                receive_release.recv().unwrap();
                let detail = Detail {
                    row: request.row,
                    exchange: ExchangeView::Waiting("fixture".into()),
                    report: None,
                };
                LoadedDetail {
                    layout: Arc::new(DetailLayout::new(&detail, request.width, request.theme)),
                    detail,
                }
            }
        });
        let mut rows: Vec<_> = (0..30)
            .map(|index| sample(&format!("live-{index}"), Indicator::Running))
            .collect();
        for row in &mut rows {
            row.session = Some("native-session".into());
            row.progress = Progress {
                turns: 2,
                tools: 17,
                first_output: true,
                last_activity: Some(Utc::now()),
                assistant: Some("Checking the narrow gate.".into()),
            };
        }
        let began = Instant::now();
        for row in &rows {
            let mut state = DashState {
                selected_handle: Some(row.handle.clone()),
                ..DashState::default()
            };
            state.handle(Key::Enter, &rows);
            assert!(matches!(
                state.mode,
                Mode::Detail {
                    pane: Pane::Progress,
                    ..
                }
            ));
            assert!(cache
                .get(row, Pane::Progress, 100, Theme::PLAIN, Instant::now())
                .is_none());
            let frame = render(&rows, &state, None, 100, 8, Theme::PLAIN);
            let text = frame.lines.join("\n");
            assert!(text.contains("2 turns complete · 17 tools"));
            assert!(text.contains("assistant: Checking the narrow gate."));
            assert!(!text.contains("loading…"));
            assert!(!cache.pending);
        }
        assert!(began.elapsed() < Duration::from_secs(1));
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        state.handle(Key::Char('e'), &rows);
        assert!(cache
            .get(&rows[0], Pane::Exchange, 100, Theme::PLAIN, Instant::now())
            .is_none());
        receive_started
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        state.handle(Key::Char('p'), &rows);
        rows[0].progress.tools = 18;
        assert!(cache
            .get(&rows[0], Pane::Progress, 100, Theme::PLAIN, Instant::now())
            .is_none());
        assert!(render(&rows, &state, None, 100, 8, Theme::PLAIN)
            .lines
            .join("\n")
            .contains("18 tools"));
        assert_eq!(state.handle(Key::CtrlC, &rows), Some(Action::Quit));
        release.send(()).unwrap();
    }

    #[test]
    fn progress_folds_events_without_exposing_tool_details() {
        let now = Utc::now();
        let events: Vec<_> = [
            ("first-output", serde_json::json!({})),
            ("activity", serde_json::json!({"type":"turn-start"})),
            (
                "activity",
                serde_json::json!({"type":"tool-call","count":5,"input":"private arguments"}),
            ),
            (
                "activity",
                serde_json::json!({"type":"tool-result","output":"verbose output"}),
            ),
            (
                "activity",
                serde_json::json!({"type":"message","summary":"Checking\n\u{1b}[31mthe gate"}),
            ),
            ("activity", serde_json::json!({"type":"turn-end"})),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (kind, data))| RunEvent {
            schema: events::EVENT_SCHEMA.into(),
            handle: "fixture".into(),
            seq: index as u64 + 1,
            id: format!("fixture#{}", index + 1),
            ts: now,
            attempt: 1,
            kind: kind.into(),
            caller: None,
            data,
            synthesized: false,
        })
        .collect();
        let mut row = sample("fixture", Indicator::Running);
        row.progress = Progress::fold(&events);
        row.activity = live_activity(&events);
        assert_eq!(row.progress.turns, 1);
        assert_eq!(row.progress.tools, 5);
        assert!(row.progress.first_output);
        let lines = progress_lines(&row, 60, Theme::PLAIN, now);
        assert_eq!(lines.len(), 3);
        let text = lines
            .iter()
            .map(|(text, _)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("between turns"));
        assert!(!text.contains("private arguments") && !text.contains("verbose output"));
        assert!(!strip(&text).contains('\x1b'));
        assert!(row
            .progress
            .assistant
            .as_ref()
            .is_some_and(|text| !text.contains('\x1b')));
        row.indicator = Indicator::Stalled;
        row.activity = "waiting on shell".into();
        assert!(progress_lines(&row, 60, Theme::PLAIN, now)[0]
            .0
            .contains("waiting on shell"));
    }

    #[test]
    fn columns_drop_from_the_right_as_width_shrinks() {
        let rows = vec![sample("implement-1", Indicator::Running)];
        let now = Utc::now();
        let wide = Columns::fit(&rows, 100, now);
        assert!(wide.route.is_some() && wide.arc.is_some() && wide.activity.is_some());
        assert_eq!(wide.width(), 100, "activity takes the remaining width");
        let medium = Columns::fit(&rows, 52, now);
        assert!(medium.route.is_some());
        assert_eq!(medium.arc, None);
        let narrow = Columns::fit(&rows, 30, now);
        assert_eq!(narrow.route, None);
        assert!(narrow.activity.is_some());
        let tiny = Columns::fit(&rows, 12, now);
        assert_eq!(tiny.activity, None);
        assert_eq!(tiny.label, 9);
    }

    #[test]
    fn live_rows_sort_first_then_newest() {
        let now = Utc::now();
        let mut old_live = sample("old-live", Indicator::Running);
        old_live.dispatched = Some(now - chrono::Duration::hours(3));
        let mut new_done = sample("new-done", Indicator::Ready);
        new_done.dispatched = Some(now - chrono::Duration::minutes(1));
        let mut stale = sample("stale", Indicator::Collected);
        stale.ended = Some(now - chrono::Duration::hours(30));
        let rows = visible(vec![new_done, stale, old_live].into_iter(), now);
        let handles: Vec<_> = rows.iter().map(|row| row.handle.as_str()).collect();
        assert_eq!(handles, vec!["old-live", "new-done"]);
    }

    #[test]
    fn steer_support_names_the_blocker() {
        assert_eq!(
            steer_support(
                &RunStore::new("target/missing-steer-test")
                    .paths("missing")
                    .unwrap(),
                None,
                false
            ),
            SteerSupport::Blocked("run metadata is unreadable".into())
        );
    }

    #[test]
    fn list_window_moves_only_as_far_as_the_selection_needs() {
        assert_eq!(list_window(0, 0, 10, 4), 0);
        assert_eq!(list_window(0, 4, 10, 4), 1);
        assert_eq!(list_window(3, 2, 10, 4), 2);
        assert_eq!(list_window(3, 5, 10, 4), 3);
        assert_eq!(
            list_window(9, 9, 10, 4),
            6,
            "the window stays within the rows"
        );
    }

    #[test]
    fn detail_scrolls_within_the_pane_and_follows_the_end() {
        let rows = vec![sample("a", Indicator::Running)];
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        state.handle(Key::Char('e'), &rows);
        state.pane_extent = (30, 10);
        state.handle(Key::Char('k'), &rows);
        assert_eq!(
            state.mode,
            Mode::Detail {
                pane: Pane::Exchange,
                scroll: Scroll::At(19)
            }
        );
        state.handle(Key::PageUp, &rows);
        assert_eq!(
            state.mode,
            Mode::Detail {
                pane: Pane::Exchange,
                scroll: Scroll::At(9)
            }
        );
        state.handle(Key::Char('g'), &rows);
        assert_eq!(
            state.mode,
            Mode::Detail {
                pane: Pane::Exchange,
                scroll: Scroll::At(0)
            }
        );
        state.handle(Key::PageDown, &rows);
        state.handle(Key::PageDown, &rows);
        assert_eq!(
            state.mode,
            Mode::Detail {
                pane: Pane::Exchange,
                scroll: Scroll::Follow
            },
            "scrolling to the end resumes following it"
        );
    }

    #[test]
    fn render_fills_exactly_the_height_at_any_width() {
        let rows: Vec<Row> = (0..6)
            .map(|index| sample(&format!("run-{index}"), Indicator::Running))
            .collect();
        let state = DashState::default();
        for (width, height) in [(120, 24), (60, 8), (20, 4), (8, 3), (3, 2), (1, 1)] {
            let frame = render(&rows, &state, None, width, height, Theme::COLOUR);
            assert_eq!(frame.lines.len(), height, "{width}x{height}");
            for line in &frame.lines {
                assert!(
                    strip(line).chars().count() <= width,
                    "{width}x{height}: {line:?}"
                );
            }
        }
    }

    #[test]
    fn row_cache_rereads_only_updated_runs() {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dash-cache-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let store = RunStore::new(&root);
        let first = store.create_run(Some("first"), "claude").unwrap();
        let mut cache = RowCache::load(&store, &Scope::All);
        assert_eq!(cache.rows().len(), 1);

        let second = store.create_run(Some("second"), "claude").unwrap();
        assert_eq!(cache.rows().len(), 1, "an unannounced run is not re-read");
        cache.update(&store, &Scope::All, &second.handle);
        assert_eq!(cache.rows().len(), 2);

        std::fs::remove_dir_all(&first.dir).unwrap();
        cache.update(&store, &Scope::All, &first.handle);
        let handles: Vec<_> = cache.rows().into_iter().map(|row| row.handle).collect();
        assert_eq!(handles, vec![second.handle.clone()]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn jobs_run_off_the_ui_loop_and_report_their_outcome() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/dash-cancel-tests-{}", std::process::id()));
        let store = RunStore::new(&root);
        let mut jobs = Jobs::default();
        for description in ["cancelling missing-run", "queue missing-run"] {
            let store = store.clone();
            jobs.start(description.into(), "missing-run", move || {
                cancel(&store, "missing-run")
            });
        }
        assert_eq!(
            jobs.running.len(),
            1,
            "one action per run across operation kinds"
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        let finished = loop {
            let finished = jobs.finished();
            if !finished.is_empty() {
                break finished;
            }
            assert!(Instant::now() < deadline, "cancel thread did not finish");
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].0, "cancelling missing-run");
        assert_eq!(finished[0].1, "missing-run");
        assert!(
            finished[0].2.starts_with("cancel missing-run failed"),
            "{}",
            finished[0].2
        );
        assert!(jobs.is_empty());
    }

    #[test]
    fn exit_signal_arrives_through_the_pipe() {
        let signals = SignalPipe::install().unwrap();
        assert_eq!(signals.received(), None);
        unsafe { libc::raise(libc::SIGHUP) };
        assert_eq!(signals.received(), Some(libc::SIGHUP));
        assert_eq!(signals.received(), None);
        drop(signals);
        let mut restored = unsafe { std::mem::zeroed::<libc::sigaction>() };
        unsafe { libc::sigaction(libc::SIGHUP, std::ptr::null(), &mut restored) };
        assert_ne!(
            restored.sa_sigaction,
            on_exit_signal as extern "C" fn(libc::c_int) as usize
        );
    }

    #[test]
    fn keys_parse_whole_escape_sequences() {
        assert_eq!(
            parse_keys(b"j\x1b[A\x1b[B\r\x03\t\x7f\x1b[5~\x1b[6~\x1b"),
            vec![
                Key::Char('j'),
                Key::Up,
                Key::Down,
                Key::Enter,
                Key::CtrlC,
                Key::Tab,
                Key::Backspace,
                Key::PageUp,
                Key::PageDown,
                Key::Esc
            ]
        );
        assert_eq!(
            parse_keys(b"\x1b[Zx\x1bOA\x1bq"),
            vec![Key::Char('x'), Key::Up, Key::Esc, Key::Char('q')],
            "unknown sequences drop whole; a lone escape before a key is Esc"
        );
    }

    #[test]
    fn slow_exchange_worker_keeps_last_frame_and_input_responsive() {
        let (started, receive_started) = mpsc::channel();
        let (release, receive_release) = mpsc::channel();
        let mut cache = DetailCache::with_reader(move || {
            let mut count = 0;
            move |request: DetailRequest| {
                if count == 1 {
                    started.send(()).unwrap();
                    receive_release.recv().unwrap();
                }
                let detail = Detail {
                    row: request.row,
                    exchange: ExchangeView::Waiting(format!("frame {count}")),
                    report: None,
                };
                count += 1;
                LoadedDetail {
                    layout: Arc::new(DetailLayout::new(&detail, request.width, request.theme)),
                    detail,
                }
            }
        });
        let mut row = sample("worker-run", Indicator::Running);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if cache
                .get(&row, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
                .is_some()
            {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        row.activity = "new activity".into();
        cache.get(&row, Pane::Exchange, 80, Theme::PLAIN, Instant::now());
        receive_started
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let detail = cache
            .get(&row, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
            .unwrap();
        assert_eq!(
            detail.detail.exchange,
            ExchangeView::Waiting("frame 0".into())
        );
        let rows = vec![row];
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        state.handle(Key::Char('e'), &rows);
        let frame = render(&rows, &state, Some(&detail.detail), 80, 10, Theme::PLAIN);
        assert!(frame.lines.iter().any(|line| line.contains("frame 0")));
        assert_eq!(state.handle(Key::CtrlC, &rows), Some(Action::Quit));
        release.send(()).unwrap();
    }

    #[test]
    fn detail_reader_reuses_unchanged_exchange_for_activity_and_report_changes() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/dash-reader-tests-{}", std::process::id()));
        let project = root.join("recordings/project");
        std::fs::create_dir_all(&project).unwrap();
        let recording = project.join("cached-session.jsonl");
        let record = r#"{"type":"assistant","sessionId":"cached-session","uuid":"one","timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project","message":{"role":"assistant","content":[{"type":"text","text":"cached content"}]}}"#;
        std::fs::write(&recording, format!("{record}\n")).unwrap();
        let stores = Stores::rooted("claude", root.join("recordings")).unwrap();
        let store = RunStore::new(root.join("state"));
        let paths = store.create_run(Some("cached"), "claude").unwrap();
        let mut row = sample(&paths.handle, Indicator::Running);
        row.session = Some("cached-session".into());
        let meta = serde_json::json!({
            "route":{"backend":"claude","provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"run","program":"claude","argv":[],"cwd":"/fixtures/project", "brief_path":paths.brief,"brief_source":"fixture",
            "label":"cached","session_id":"cached-session", "start_timestamp":Utc::now(), "first_output_deadline":Utc::now()
        });
        std::fs::write(&paths.meta, meta.to_string()).unwrap();
        std::fs::write(paths.dir.join("exchange-boundary.json"), serde_json::json!({
            "schema":"agent-delegate-exchange-boundary/1","backend":"claude","session_id":"cached-session","path":recording,"offset":0
        }).to_string()).unwrap();
        let mut reader = DetailReader::new();
        let now = Instant::now();
        reader.get(&store, &stores, &row, Pane::Exchange, now);
        let ExchangeView::Loaded(exchange) = &mut reader.loaded.as_mut().unwrap().exchange else {
            panic!("fixture not loaded");
        };
        exchange.notes.push("cached witness".into());
        row.activity = "new event".into();
        std::fs::write(&paths.report, "report update").unwrap();
        let detail = reader.get(&store, &stores, &row, Pane::Exchange, now + DETAIL_REREAD);
        let ExchangeView::Loaded(exchange) = &detail.exchange else {
            panic!("cached exchange lost");
        };
        assert!(
            exchange.notes.contains(&"cached witness".into()),
            "unchanged recording was parsed again"
        );
        assert_eq!(detail.report.as_deref(), Some("report update"));
        assert_eq!(detail.row.activity, "new event");
        std::fs::write(
            &recording,
            format!(
                "{}\n{}\n",
                record.replace("cached content", "edited content"),
                record
                    .replace("cached content", "appended content")
                    .replace("\"one\"", "\"two\"")
            ),
        )
        .unwrap();
        let detail = reader.get(
            &store,
            &stores,
            &row,
            Pane::Exchange,
            now + DETAIL_REREAD * 2,
        );
        let ExchangeView::Loaded(exchange) = &detail.exchange else {
            panic!("refresh failed");
        };
        assert!(exchange.entries.iter().any(|entry| matches!(&entry.body, exchange::Body::Message(message) if message.text == "cached content")));
        assert!(!exchange.entries.iter().any(|entry| matches!(&entry.body, exchange::Body::Message(message) if message.text == "edited content")));
        assert!(exchange.entries.iter().any(|entry| matches!(&entry.body, exchange::Body::Message(message) if message.text == "appended content")));
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&recording)
            .unwrap();
        writeln!(file, "{}", serde_json::json!({"type":"assistant","sessionId":"cached-session","uuid":"call","timestamp":"2026-01-01T10:00:01Z","message":{"role":"assistant","content":[{"type":"tool_use","id":"call-1","name":"Read","input":{"path":"fixture"}}]}})).unwrap();
        let detail = reader.get(
            &store,
            &stores,
            &row,
            Pane::Exchange,
            now + DETAIL_REREAD * 3,
        );
        let ExchangeView::Loaded(exchange) = &detail.exchange else {
            panic!("call not loaded");
        };
        assert!(exchange.entries.iter().any(|entry| matches!(&entry.body, exchange::Body::Tool(tool) if tool.name == "Read" && tool.result.is_none())));
        writeln!(file, "{}", serde_json::json!({"type":"user","sessionId":"cached-session","uuid":"result","timestamp":"2026-01-01T10:00:02Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"Complete"}]}})).unwrap();
        let detail = reader.get(
            &store,
            &stores,
            &row,
            Pane::Exchange,
            now + DETAIL_REREAD * 4,
        );
        let ExchangeView::Loaded(exchange) = &detail.exchange else {
            panic!("result not loaded");
        };
        let tools: Vec<_> = exchange
            .entries
            .iter()
            .filter_map(|entry| match &entry.body {
                exchange::Body::Tool(tool) => Some(tool),
                _ => None,
            })
            .collect();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].result.as_ref().unwrap().text, "Complete");
        drop(file);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn prepared_layout_reuses_coordinates_for_narrow_redraws() {
        let row = sample("prepared-run", Indicator::Running);
        let entries = (0..200)
            .map(|index| exchange::Entry {
                id: format!("entry-{index}"),
                ts: None,
                details: None,
                body: exchange::Body::Message(exchange::Message {
                    speaker: Speaker::Assistant,
                    text: "x".repeat(2000),
                    omitted_chars: 0,
                }),
            })
            .collect();
        let detail = Detail {
            row: row.clone(),
            exchange: ExchangeView::Loaded(Exchange {
                estimated: false,
                harness: "claude".into(),
                session: "prepared".into(),
                model: None,
                entries,
                earlier: 0,
                omitted: BTreeMap::new(),
                notes: Vec::new(),
            }),
            report: None,
        };
        let layout = DetailLayout::new(&detail, 5, Theme::PLAIN);
        let rows = vec![row];
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        state.handle(Key::Char('e'), &rows);
        let now = Utc::now();
        let frame = render_cached_at(
            &rows,
            &state,
            Some(&detail),
            Some(&layout),
            5,
            10,
            Theme::PLAIN,
            now,
        );
        assert!(frame.pane.0 > 100_000);
        assert!(Arc::ptr_eq(
            &frame.pane_positions,
            &layout.panes[0].positions
        ));
        state.fit(&frame);
        assert!(Arc::ptr_eq(
            &state.pane_positions[0],
            &layout.panes[0].positions
        ));
        assert_eq!(
            frame,
            render_at(&rows, &state, Some(&detail), 5, 10, Theme::PLAIN, now)
        );
        assert_eq!(state.handle(Key::Char('q'), &rows), Some(Action::Quit));
    }

    #[test]
    fn detail_cache_keeps_active_frame_when_a_retired_request_finishes() {
        let (started, receive_started) = mpsc::channel();
        let (release, receive_release) = mpsc::channel();
        let mut cache = DetailCache::with_reader(move || {
            move |request: DetailRequest| {
                if request.row.handle == "retired" {
                    started.send(()).unwrap();
                    receive_release.recv().unwrap();
                }
                let detail = Detail {
                    row: request.row,
                    exchange: ExchangeView::Waiting("cached".into()),
                    report: None,
                };
                LoadedDetail {
                    layout: Arc::new(DetailLayout::new(&detail, request.width, request.theme)),
                    detail,
                }
            }
        });
        let active = sample("active", Indicator::Running);
        let retired = sample("retired", Indicator::Running);
        let deadline = Instant::now() + Duration::from_secs(5);
        while cache
            .get(&active, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
            .is_none()
        {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(cache
            .get(&retired, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
            .is_none());
        receive_started
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert!(cache
            .get(&active, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
            .is_some());
        release.send(()).unwrap();
        loop {
            assert_eq!(
                cache
                    .get(&active, Pane::Exchange, 80, Theme::PLAIN, Instant::now())
                    .unwrap()
                    .detail
                    .row
                    .handle,
                "active"
            );
            if !cache.pending {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
    }

    #[test]
    fn nonregular_state_does_not_strand_action_validation() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dash-nonregular-state-{}",
            std::process::id()
        ));
        let store = RunStore::new(&root);
        let bad = store.create_run(Some("damaged"), "claude").unwrap();
        let healthy = store.create_run(Some("healthy"), "claude").unwrap();
        for paths in [&bad, &healthy] {
            std::fs::write(&paths.meta, serde_json::json!({
                "route":{"backend":"claude","provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
                "backend":"claude","mode":"run","program":"claude","argv":["--input-format","stream-json"],
                "cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"fixture",
                "session_id":"fixture-session","supervisor_pid":std::process::id(),"start_timestamp":Utc::now(),"first_output_deadline":Utc::now()
            }).to_string()).unwrap();
            events::dispatch(paths, &paths.read_meta().unwrap()).unwrap();
        }
        let validations = Validations::new(store);
        for path in [
            bad.dir.join("controls.json"),
            bad.events.clone(),
            bad.meta.clone(),
            bad.exit.clone(),
            bad.dir.join(".lifecycle.lock"),
        ] {
            let saved = std::fs::read(&path).ok();
            let _ = std::fs::remove_file(&path);
            let name = CString::new(path.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
            for (id, handle) in [(0, &bad.handle), (1, &healthy.handle)] {
                validations
                    .request
                    .send(ValidationRequest {
                        id,
                        action: Action::Steer(handle.clone()),
                        deadline: Instant::now() + Duration::from_secs(10),
                    })
                    .unwrap();
                let (_, outcome) = validations
                    .result
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                if id == 0 {
                    assert!(outcome.is_err(), "{}: {outcome:?}", path.display());
                } else {
                    assert_eq!(outcome.unwrap(), None);
                }
            }
            std::fs::remove_file(&path).unwrap();
            if let Some(bytes) = saved {
                std::fs::write(&path, bytes).unwrap();
            }
            validations
                .request
                .send(ValidationRequest {
                    id: 2,
                    action: Action::Steer(bad.handle.clone()),
                    deadline: Instant::now() + Duration::from_secs(10),
                })
                .unwrap();
            assert_eq!(
                validations
                    .result
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .1
                    .unwrap(),
                None
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn editor_rechecks_closed_channels_after_a_cached_ready_decision() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dash-action-preflight-{}",
            std::process::id()
        ));
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("preflight"), "claude").unwrap();
        for backend in ["claude", "codex"] {
            std::fs::write(&paths.meta, serde_json::json!({
                "route":{"backend":backend,"provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
                "backend":backend,"mode":"run","program":backend,"argv":if backend == "codex" { vec!["app-server"] } else { vec!["--input-format", "stream-json"] },
                "cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"preflight",
                "session_id":"fixture-session","supervisor_pid":std::process::id(),"start_timestamp":Utc::now(),"first_output_deadline":Utc::now()
            }).to_string()).unwrap();
            let controls = paths.dir.join("controls.json");
            std::fs::write(
                &controls,
                r#"{"codex_live_turn":{"thread_id":"fixture","turn_id":"live"}}"#,
            )
            .unwrap();
            let cached = row(&paths);
            assert_eq!(cached.steer, SteerSupport::Ready);
            let mut state = DashState::default();
            assert_eq!(
                state.handle(Key::Char('s'), std::slice::from_ref(&cached)),
                Some(Action::Steer(paths.handle.clone()))
            );
            std::fs::write(
                &controls,
                if backend == "claude" {
                    r#"{"input_closed":true}"#
                } else {
                    r#"{"codex_live_turn":null}"#
                },
            )
            .unwrap();
            let mut jobs = Jobs::default();
            let mut opened = false;
            let mut validations = Validations::new(store.clone());
            validations.start(
                Action::Steer(paths.handle.clone()),
                &mut state,
                Instant::now(),
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            while !validations.pending.is_empty() {
                for request in validations.ready(&mut state, Instant::now()) {
                    assert_eq!(request.action, Action::Steer(paths.handle.clone()));
                    start_input_with(
                        &store,
                        &mut jobs,
                        &mut state,
                        &paths.handle,
                        "steer",
                        steer,
                        |_, _, _| {
                            opened = true;
                            Ok(None)
                        },
                    );
                }
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            assert!(!opened, "{backend}: editor opened from stale readiness");
            let reason = &state.notice.as_ref().unwrap().text;
            assert!(
                reason.contains(if backend == "claude" {
                    "input closed"
                } else {
                    "no live Codex turn"
                }),
                "{reason}"
            );
            assert!(jobs.is_empty());
            assert!(state.progress.is_empty());
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn action_checks_read_current_terminal_and_collection_state() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/dash-action-state-{}", std::process::id()));
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("action-state"), "claude").unwrap();
        std::fs::write(&paths.meta, serde_json::json!({
            "route":{"backend":"claude","provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"run","program":"claude","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"action-state",
            "start_timestamp":Utc::now(),"first_output_deadline":Utc::now()
        }).to_string()).unwrap();
        events::dispatch(&paths, &paths.read_meta().unwrap()).unwrap();
        let unavailable = |action| {
            action_unavailable(&store, &action, Instant::now() + ACTION_CHECK_WAIT).unwrap()
        };
        assert_eq!(unavailable(Action::Cancel(paths.handle.clone())), None);
        assert!(unavailable(Action::Ack(paths.handle.clone())).is_some());
        assert_eq!(unavailable(Action::Queue(paths.handle.clone())), None);
        paths
            .write_terminal_once(
                &crate::ExitRecord {
                    kind: None,
                    signal: None,
                    status: 0,
                    end_timestamp: Utc::now(),
                    reason: None,
                },
                "exited",
            )
            .unwrap();
        assert!(unavailable(Action::Cancel(paths.handle.clone())).is_some());
        assert_eq!(unavailable(Action::Ack(paths.handle.clone())), None);
        assert!(unavailable(Action::Queue(paths.handle.clone())).is_some());
        events::acknowledge(&paths, COLLECT_CONSUMER).unwrap();
        assert!(unavailable(Action::Ack(paths.handle.clone())).is_some());
        let _ = std::fs::remove_dir_all(root);
    }
}
