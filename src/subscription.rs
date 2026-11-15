//! An ordered, resumable subscription to one run.
//!
//! Each observation yields retained lifecycle events in log order, then the
//! run's timeline items in recording order, each once. The two files have no
//! shared clock or transaction: this order is an observation order, not a
//! causal merge. Lifecycle events carry retained status and completion results;
//! conversation items are read through [`crate::timeline`] in the view the options name,
//! forwards from where the last observation stopped, so a wake costs a check
//! of the recording's length and, when it grew, the new records alone.
//!
//! What the subscription says about the timeline arrives as [`Item::Note`]
//! (once per note: a view of the whole conversation, an estimated
//! attribution) and [`Item::Unreadable`] (once per change of state: not yet
//! written, missing, replaced, changed). A terminal item follows the final
//! drain and is yielded once; a timeline that cannot be read once the run
//! has ended, or that was replaced or changed under the subscription's
//! position, ends it with `Failed`. A timeout and an exhausted subscription
//! both return `None`; `is_finished` distinguishes them. Independent
//! subscriptions own their cursors, stores and monitors.
//!
//! Save `cursor()` after consuming an item. Its versioned serde representation
//! holds unread items and the timeline position, so a fresh process resumes
//! without a duplicate or a gap. Keep the cursor private: queued items hold
//! conversation text. The wire payload is an opaque JSON string; forward it
//! unchanged. Resume against the same stores and options.

use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::events::{self, EventMonitor, RecordedCursor, RunEvent};
use crate::exchange::Stores;
use crate::timeline::{self, Mark, Timeline, Unreadable, View};
use crate::RunPaths;

const CURSOR_SCHEMA: &str = "agent-delegate-subscription-cursor/2";
const INTERVAL: Duration = Duration::from_millis(250);

/// Watch run creation and the boundaries new peers publish. Conversation
/// content remains owned by Timeline; these notifications invalidate its span.
pub(crate) fn timeline_monitor(paths: &RunPaths) -> Result<EventMonitor> {
    let root = paths.dir.parent().unwrap_or(&paths.dir);
    let monitor = EventMonitor::new(root)?;
    monitor.watch(&paths.dir)?;
    Ok(monitor)
}

pub(crate) fn scope_changed(
    monitor: &EventMonitor,
    paths: &RunPaths,
    changes: events::EventChanges,
) -> bool {
    let root = paths.dir.parent().unwrap_or(&paths.dir);
    for handle in &changes.new_runs {
        let _ = monitor.watch(&root.join(handle));
    }
    changes.rescan
        || !changes.new_runs.is_empty()
        || changes
            .directories
            .iter()
            .any(|directory| directory != &paths.dir && directory.parent() == Some(root))
}

/// What a subscription reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Options {
    timeline: Option<View>,
    from: Option<Mark>,
    after: u64,
    reconcile: bool,
    #[serde(default)]
    exit_authoritative: bool,
}

impl Options {
    /// Lifecycle events and the run's timeline in `view`, from the start of
    /// the run's span.
    pub fn timeline(view: View) -> Self {
        Self {
            timeline: Some(view),
            from: None,
            after: 0,
            reconcile: false,
            exit_authoritative: false,
        }
    }

    /// The same, ending on a retained exit without reading the lifecycle
    /// log, so a damaged log does not fail a run whose exit is known.
    pub fn exit_authoritative(mut self) -> Self {
        self.exit_authoritative = true;
        self
    }

    /// The same, with the timeline read forwards from `mark`.
    pub fn from_mark(mut self, mark: Mark) -> Self {
        self.from = Some(mark);
        self
    }

    /// Lifecycle log records only, starting after a retained sequence.
    pub fn events(after: u64) -> Self {
        Self {
            timeline: None,
            from: None,
            after,
            reconcile: false,
            exit_authoritative: false,
        }
    }

    pub fn event_log(after: u64) -> Self {
        Self {
            reconcile: true,
            ..Self::events(after)
        }
    }
}

/// One observation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "kebab-case")]
pub enum Item {
    Event(RunEvent),
    /// One item of the run's timeline, in recording order.
    Timeline(timeline::Item),
    /// Something the reader says once about the timeline.
    Note(String),
    /// The timeline cannot be read now, and why.
    Unreadable(Unreadable),
    /// The run was rerouted: its turn was interrupted and its work continues
    /// in run `to`, which the subscription follows from here on.
    Forwarded {
        from: String,
        to: String,
    },
    Terminal(Outcome),
}

/// The single terminal observation, independent of a viewer's exit status.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Outcome {
    Ended { event: String, data: Value },
    Failed { reason: String },
}

/// `outcome`, with the notice of the abandoned reroute whose interrupt ended
/// the run at `paths` added to its data as `abandoned_reroute`; the outcome
/// the run recorded is otherwise unchanged.
fn with_abandoned_reroute(paths: &RunPaths, outcome: Outcome) -> Outcome {
    match (outcome, crate::reroute::abandoned_reroute(paths)) {
        (Outcome::Ended { event, mut data }, Some(notice)) => {
            if !data.is_object() {
                data = serde_json::json!({});
            }
            data["abandoned_reroute"] = notice.json();
            Outcome::Ended { event, data }
        }
        (outcome, _) => outcome,
    }
}

/// Opaque, versioned serde checkpoint returned after the last consumed item.
#[derive(Clone, Debug)]
pub struct Cursor {
    schema: String,
    handle: String,
    run_dir: std::path::PathBuf,
    options: Options,
    events: RecordedCursor,
    timeline: TimelineState,
    pending: VecDeque<Item>,
    outcome: Option<Outcome>,
    finished: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Cursor")]
struct CursorState {
    schema: String,
    handle: String,
    run_dir: std::path::PathBuf,
    options: Options,
    events: RecordedCursor,
    timeline: TimelineState,
    pending: VecDeque<Item>,
    outcome: Option<Outcome>,
    finished: bool,
}

#[derive(Serialize, Deserialize)]
struct CursorWire {
    schema: String,
    payload: String,
}

struct CursorPayload<'a>(&'a Cursor);
impl Serialize for CursorPayload<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        CursorState::serialize(self.0, serializer)
    }
}

#[derive(Deserialize)]
struct DecodedCursor(#[serde(with = "CursorState")] Cursor);

impl Cursor {
    /// The timeline position the cursor has read to.
    pub fn mark(&self) -> Option<&Mark> {
        self.timeline.mark.as_ref()
    }
}

impl Serialize for Cursor {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        CursorWire {
            schema: self.schema.clone(),
            payload: serde_json::to_string(&CursorPayload(self))
                .map_err(serde::ser::Error::custom)?,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let wire = CursorWire::deserialize(deserializer)?;
        if wire.schema != CURSOR_SCHEMA {
            return Err(serde::de::Error::custom("unsupported subscription cursor"));
        }
        let DecodedCursor(cursor) =
            serde_json::from_str(&wire.payload).map_err(serde::de::Error::custom)?;
        if cursor.schema != wire.schema {
            return Err(serde::de::Error::custom(
                "subscription cursor schema mismatch",
            ));
        }
        Ok(cursor)
    }
}

/// A reader held for one run; it neither claims nor acknowledges the run.
pub struct Subscription {
    paths: RunPaths,
    stores: Stores,
    cursor: Cursor,
    /// The open timeline, rebuilt in each process from the run's files.
    reader: Option<Timeline>,
    monitor: Option<EventMonitor>,
    /// The runs this subscription followed through forwards, so a chain
    /// that comes back to one of them, or outgrows
    /// [`crate::reroute::MAX_HOPS`], ends instead of looping.
    visited: Vec<String>,
}

impl Subscription {
    pub fn open(
        paths: RunPaths,
        stores: Stores,
        options: Options,
        cursor: Option<Cursor>,
    ) -> Result<Self> {
        let cursor = match cursor {
            Some(cursor) => {
                ensure!(
                    cursor.schema == CURSOR_SCHEMA,
                    "unsupported subscription cursor"
                );
                ensure!(
                    cursor.handle == paths.handle
                        && cursor.run_dir == paths.dir
                        && cursor.options == options,
                    "subscription cursor belongs to another run or options"
                );
                cursor
            }
            None => Cursor {
                schema: CURSOR_SCHEMA.into(),
                handle: paths.handle.clone(),
                run_dir: paths.dir.clone(),
                events: RecordedCursor::default(),
                timeline: TimelineState::new(options.from.clone()),
                pending: VecDeque::new(),
                outcome: None,
                finished: false,
                options,
            },
        };
        let monitor = if cursor.options.timeline.is_some() {
            timeline_monitor(&paths).ok()
        } else {
            EventMonitor::new(&paths.dir).ok()
        };
        Ok(Self {
            visited: vec![paths.handle.clone()],
            paths,
            stores,
            cursor,
            reader: None,
            monitor,
        })
    }

    /// Read an event-only subscription without waiting. Log viewers can retain
    /// it across terminal events to observe subsequent delivery annotations.
    /// Use this method instead of `next` for that lifetime.
    pub fn read_events(&mut self) -> Result<Vec<RunEvent>> {
        ensure!(
            self.cursor.options.timeline.is_none(),
            "read_events requires event-only options"
        );
        crate::admission::reconcile_run(&self.paths)?;
        let records = self
            .cursor
            .events
            .read(&self.paths, self.cursor.options.reconcile)?;
        Ok(records
            .into_iter()
            .filter(|event| event.seq > self.cursor.options.after)
            .collect())
    }

    pub fn has_terminal_event(&self) -> bool {
        self.cursor.events.terminal()
    }

    pub fn cursor(&self) -> Cursor {
        self.cursor.clone()
    }
    pub fn is_finished(&self) -> bool {
        self.cursor.finished
    }

    /// Wait up to `timeout` for input, using file notifications when available
    /// and a 250 ms polling fallback. Decoding available input takes additional
    /// time. Source errors arrive as Terminal.
    pub fn next(&mut self, timeout: Duration) -> Option<Item> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(item) = self.cursor.pending.pop_front() {
                if matches!(item, Item::Terminal(_)) {
                    self.cursor.finished = true;
                }
                return Some(item);
            }
            if self.cursor.finished {
                return None;
            }
            if let Err(error) = self.observe() {
                self.fail(format!("{error:#}"));
                continue;
            }
            if !self.cursor.pending.is_empty() || self.cursor.timeline.more {
                continue;
            }
            if Instant::now() >= deadline {
                return None;
            }
            let until = deadline.min(Instant::now() + INTERVAL);
            if let Some(monitor) = &self.monitor {
                match monitor.wait_until(Some(until)) {
                    Ok(Some(changes)) => {
                        if scope_changed(monitor, &self.paths, changes)
                            && self.cursor.options.timeline.is_some()
                            && self.reader.as_ref().is_none_or(|reader| !reader.closed())
                        {
                            self.reader = None;
                        }
                    }
                    Err(error) => self.fail(format!("{error:#}")),
                    Ok(None) => {}
                }
            } else {
                std::thread::sleep(until.saturating_duration_since(Instant::now()));
            }
        }
    }

    fn fail(&mut self, reason: String) {
        if !self.cursor.finished {
            let outcome = Outcome::Failed { reason };
            self.cursor.outcome = Some(outcome.clone());
            self.cursor.pending.push_back(Item::Terminal(outcome));
        }
    }

    fn observe(&mut self) -> Result<()> {
        if self.cursor.options.timeline.is_some() {
            if let Some(monitor) = &self.monitor {
                while let Some(changes) = monitor.wait_until(Some(Instant::now()))? {
                    if scope_changed(monitor, &self.paths, changes)
                        && self.reader.as_ref().is_none_or(|reader| !reader.closed())
                    {
                        self.reader = None;
                    }
                }
            }
        }
        crate::admission::reconcile_run(&self.paths)?;
        let options = &self.cursor.options;
        let exit = self.paths.read_exit_unchecked()?;
        let records = if options.exit_authoritative && exit.is_some() {
            Vec::new()
        } else {
            self.cursor.events.read(&self.paths, options.reconcile)?
        };
        for event in records {
            if events::is_terminal(&event.kind) && self.cursor.outcome.is_none() {
                self.cursor.outcome = Some(Outcome::Ended {
                    event: event.kind.clone(),
                    data: event.data.clone(),
                });
            }
            if event.kind == "exit-annotated" {
                if let Some(Outcome::Ended { data, .. }) = &mut self.cursor.outcome {
                    *data = event.data.clone();
                }
            }
            if event.seq > options.after {
                self.cursor.pending.push_back(Item::Event(event));
            }
        }
        if self.cursor.outcome.is_none() {
            if let Some(exit) = exit {
                self.cursor.outcome = Some(Outcome::Ended {
                    event: exit.kind.clone().unwrap_or_else(|| "exited".into()),
                    data: serde_json::to_value(exit)?,
                });
            }
        }
        let ended = self.cursor.outcome.is_some();
        if let Some(view) = options.timeline {
            if let Some(reason) = self.read_timeline(view, ended) {
                self.cursor.outcome = Some(Outcome::Failed { reason });
            }
            if let (Some(path), Some(monitor)) = (
                self.reader.as_ref().and_then(Timeline::growing_path),
                &self.monitor,
            ) {
                let _ = monitor.watch(path);
            }
            if self.cursor.timeline.more {
                // A terminal observation must drain every page first.
                return Ok(());
            }
        }
        if let Some(outcome) = &self.cursor.outcome {
            match crate::reroute::forward(&self.paths)? {
                // The run is being rerouted: its end is not the work's, unless
                // a continuation's scope holds the reroute, which ends the
                // subscription saying so.
                crate::reroute::Forward::Pending => {
                    if let (Outcome::Ended { event, data }, Some(notice)) =
                        (outcome, crate::reroute::held_reroute(&self.paths))
                    {
                        let mut data = data.clone();
                        if !data.is_object() {
                            data = serde_json::json!({});
                        }
                        data["held_reroute"] = notice.json();
                        self.cursor
                            .pending
                            .push_back(Item::Terminal(Outcome::Ended {
                                event: event.clone(),
                                data,
                            }));
                    }
                }
                crate::reroute::Forward::To(handle) => self.forward_to(&handle)?,
                crate::reroute::Forward::None => {
                    let outcome = with_abandoned_reroute(&self.paths, outcome.clone());
                    self.cursor.pending.push_back(Item::Terminal(outcome));
                }
            }
        }
        Ok(())
    }

    /// Follow the run `handle` that continues this one's work, from its
    /// first record.
    fn forward_to(&mut self, handle: &str) -> Result<()> {
        let from = self.paths.handle.clone();
        if self.visited.iter().any(|seen| seen == handle)
            || self.visited.len() > crate::reroute::MAX_HOPS
        {
            self.cursor
                .pending
                .push_back(Item::Terminal(Outcome::Failed {
                    reason: format!(
                        "run {from} forwards to {handle}, in a cycle or past {} hops",
                        crate::reroute::MAX_HOPS
                    ),
                }));
            return Ok(());
        }
        self.visited.push(handle.to_owned());
        let paths = RunPaths::from_dir(handle.to_owned(), self.paths.dir.with_file_name(handle));
        let mut options = self.cursor.options.clone();
        options.after = 0;
        options.from = None;
        self.reader = None;
        let pending = std::mem::take(&mut self.cursor.pending);
        self.cursor = Cursor {
            schema: CURSOR_SCHEMA.into(),
            handle: paths.handle.clone(),
            run_dir: paths.dir.clone(),
            events: RecordedCursor::default(),
            timeline: TimelineState::new(options.from.clone()),
            pending,
            outcome: None,
            finished: false,
            options,
        };
        self.cursor.pending.push_back(Item::Forwarded {
            from,
            to: paths.handle.clone(),
        });
        self.monitor = if self.cursor.options.timeline.is_some() {
            timeline_monitor(&paths).ok()
        } else {
            EventMonitor::new(&paths.dir).ok()
        };
        self.paths = paths;
        Ok(())
    }

    /// The run the subscription follows now.
    pub fn handle(&self) -> &str {
        &self.paths.handle
    }
}

/// Where the subscription is in the run's timeline.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct TimelineState {
    /// The position after the last item yielded, or none before the first.
    mark: Option<Mark>,
    /// The recording's length and modification time when it was last read
    /// through; an unchanged recording holds nothing new.
    observed: Option<(u64, std::time::SystemTime)>,
    /// Whether the open timeline was opened after the run ended, so its end
    /// is the run's end.
    closed: bool,
    /// Items the recording holds that the last page did not reach.
    more: bool,
    notes: Vec<String>,
    unreadable: Option<Unreadable>,
}

impl TimelineState {
    fn new(from: Option<Mark>) -> Self {
        Self {
            mark: from,
            observed: None,
            closed: false,
            more: false,
            notes: Vec::new(),
            unreadable: None,
        }
    }
}

impl Subscription {
    /// Read what the run's timeline gained, queueing its items, notes and
    /// changes of state. Answers the reason the subscription must end in
    /// failure, when it must.
    fn read_timeline(&mut self, view: View, ended: bool) -> Option<String> {
        let state = &mut self.cursor.timeline;
        if self.reader.is_none() || ended && !state.closed {
            self.stores.reopen();
            match Timeline::run(&self.stores, &self.paths, view) {
                Ok(reader) => {
                    for note in reader.notes() {
                        if !state.notes.contains(note) {
                            state.notes.push(note.clone());
                            self.cursor.pending.push_back(Item::Note(note.clone()));
                        }
                    }
                    state.closed = ended;
                    state.observed = None;
                    state.unreadable = None;
                    self.reader = Some(reader);
                }
                Err(unreadable) => {
                    self.reader = None;
                    state.more = false;
                    return self.unreadable(unreadable);
                }
            }
        }
        let reader = self.reader.as_ref()?;
        let observed = reader
            .growing_path()
            .and_then(|path| std::fs::metadata(path).ok())
            .and_then(|metadata| Some((metadata.len(), metadata.modified().ok()?)));
        if !state.more && observed.is_some() && observed == state.observed {
            return None;
        }
        let page = match reader.after(state.mark.as_ref(), timeline::PAGE_ITEMS) {
            Ok(page) => page,
            Err(error) => {
                let unreadable = Unreadable::of(&error);
                self.reader = None;
                state.more = false;
                return self.unreadable(unreadable);
            }
        };
        state.unreadable = None;
        state.more = page.more_after;
        state.mark = Some(page.end);
        if !state.more {
            state.observed = observed;
        }
        self.cursor
            .pending
            .extend(page.items.into_iter().map(Item::Timeline));
        None
    }

    /// Say `unreadable` once, and whether it ends the subscription: a
    /// timeline that was replaced, changed or failed cannot be followed.
    fn unreadable(&mut self, unreadable: Unreadable) -> Option<String> {
        let state = &mut self.cursor.timeline;
        if state.unreadable.as_ref() != Some(&unreadable) {
            state.unreadable = Some(unreadable.clone());
            self.cursor
                .pending
                .push_back(Item::Unreadable(unreadable.clone()));
        }
        match unreadable {
            Unreadable::Replaced { .. }
            | Unreadable::Changed { .. }
            | Unreadable::Failed { .. } => Some(unreadable.to_string()),
            _ => None,
        }
    }
}
