//! An ordered, resumable subscription to one run.
//!
//! Each observation yields retained events in log order, then exchange metadata,
//! absence, notes and source rows in reader order. The two files have no shared
//! clock or transaction: this order is an observation order, not a causal merge.
//! A terminal item follows the final source drain and is yielded once. A timeout
//! and an exhausted subscription both return `None`; `is_finished` distinguishes
//! them. Independent subscriptions own their cursors, stores and monitors.
//!
//! Exchange message and tool ids are the CLI's opaque source ids. A subsequent
//! row with a known id replaces that row. File readers can complete tool calls
//! with later results; snapshot readers can also revise messages and tool rows.
//! Metadata, absence and notes describe the current observation and have no id.
//! OpenCode and record-based boundaries use snapshot reads on every observation;
//! their cost grows with the selected session, rather than just its appends.
//! OpenCode's pinned Tapes database reader retains at most 1,000 messages,
//! 4,000 characters per message/reasoning text and 2,000 per tool payload field
//! (`tapes-core/src/backend/opencode.rs`: MAX_DB_MESSAGES, MAX_DB_TEXT_CHARS,
//! MAX_DB_TOOL_CHARS and database_part_row). Its normalized text may be cut
//! without a per-row marker. Full mode retains what that backend returns and
//! marks elision where normalized source evidence remains. It emits reasoning
//! as thought rows and recorded structured tool input as `arguments`; argument
//! clipping preserves valid JSON and sets `arguments_elided`.
//!
//! Save `cursor()` after consuming an item. Its versioned serde representation
//! includes unread items, source positions and pending calls, so a fresh process
//! can resume without a duplicate or a gap. Keep the cursor private: it contains
//! retained message and tool text. The wire payload is an opaque JSON string;
//! forwarding it unchanged preserves numeric positions and argument values
//! through JSON consumers that represent numbers as doubles. Resume against
//! the same stores and options.

use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use crate::events::{self, EventMonitor, RecordedCursor, RunEvent};
use crate::exchange::{self, Entry, Limits, RunCursor, Stores};
use crate::exchange_cli::{self, Options as CliOptions};
use crate::{RunMeta, RunPaths};

const CURSOR_SCHEMA: &str = "agent-delegate-subscription-cursor/1";
const INTERVAL: Duration = Duration::from_millis(250);

/// Text and row selection for a subscription.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Options {
    exchange: bool,
    row_bytes: Option<usize>,
    cli: Option<CliOptions>,
    after: u64,
    reconcile: bool,
}

impl Options {
    /// Complete Claude, Codex and Pi messages and tool results, bounded by the
    /// serialized exchange row's
    /// UTF-8 byte size. Clipping is disclosed by `byte_limit` and `elided`,
    /// and a shortened `text` or `result.text` by the `omitted_bytes` beside
    /// it.
    /// Individual native and event records over 4 MiB are source failures.
    pub fn full(max_row_bytes: usize) -> Self {
        Self {
            exchange: true,
            row_bytes: Some(max_row_bytes),
            cli: None,
            after: 0,
            reconcile: false,
        }
    }

    /// Lifecycle log records only, starting after a retained sequence.
    pub fn events(after: u64) -> Self {
        Self {
            exchange: false,
            row_bytes: None,
            after,
            reconcile: false,
            cli: None,
        }
    }

    pub(crate) fn cli_exchange(cli: CliOptions) -> Self {
        Self {
            exchange: true,
            row_bytes: None,
            cli: Some(cli),
            after: 0,
            reconcile: false,
        }
    }

    pub fn event_log(after: u64) -> Self {
        Self {
            reconcile: true,
            ..Self::events(after)
        }
    }
}

/// One observation. `Exchange` has the `agent-delegate-exchange/1` row shape.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "kebab-case")]
pub enum Item {
    Event(RunEvent),
    Exchange(Value),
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
    exchange: ExchangeState,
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
    exchange: ExchangeState,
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
        ensure!(
            options.row_bytes.is_none_or(|cap| cap >= 1024),
            "row byte cap must be at least 1024"
        );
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
                exchange: ExchangeState::new(options.row_bytes),
                pending: VecDeque::new(),
                outcome: None,
                finished: false,
                options,
            },
        };
        let monitor = EventMonitor::new(&paths.dir).ok();
        Ok(Self {
            visited: vec![paths.handle.clone()],
            paths,
            stores,
            cursor,
            monitor,
        })
    }

    /// Read an event-only subscription without waiting. Log viewers can retain
    /// it across terminal events to observe subsequent delivery annotations.
    /// Use this method instead of `next` for that lifetime.
    pub fn read_events(&mut self) -> Result<Vec<RunEvent>> {
        ensure!(
            !self.cursor.options.exchange,
            "read_events requires event-only options"
        );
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
            if !self.cursor.pending.is_empty() || self.cursor.exchange.cursor.has_more() {
                continue;
            }
            if Instant::now() >= deadline {
                return None;
            }
            let until = deadline.min(Instant::now() + INTERVAL);
            if let Some(monitor) = &self.monitor {
                if let Err(error) = monitor.wait_until(Some(until)) {
                    self.fail(format!("{error:#}"));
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
        let options = &self.cursor.options;
        let exit = self.paths.read_exit_unchecked()?;
        let records = if options.cli.is_some() && options.exchange && exit.is_some() {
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
        if options.exchange {
            let meta = self.paths.read_meta()?;
            self.stores.reopen();
            let (rows, failure) =
                self.cursor
                    .exchange
                    .read(&self.paths, &meta, &self.stores, options, ended)?;
            for row in rows {
                self.cursor.pending.push_back(Item::Exchange(row));
            }
            if let Some(reason) = failure {
                let outcome = Outcome::Failed { reason };
                self.cursor.outcome = Some(outcome);
            }
            if let Some(path) = self.cursor.exchange.cursor.source_path() {
                if let Some(monitor) = &self.monitor {
                    let _ = monitor.watch(path);
                }
            }
            if self.cursor.exchange.cursor.has_more() && !self.cursor.exchange.fallback {
                // A terminal observation must drain every bounded source batch.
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
        let pending = std::mem::take(&mut self.cursor.pending);
        self.cursor = Cursor {
            schema: CURSOR_SCHEMA.into(),
            handle: paths.handle.clone(),
            run_dir: paths.dir.clone(),
            events: RecordedCursor::default(),
            exchange: ExchangeState::new(options.row_bytes),
            pending,
            outcome: None,
            finished: false,
            options,
        };
        self.cursor.pending.push_back(Item::Forwarded {
            from,
            to: paths.handle.clone(),
        });
        self.monitor = EventMonitor::new(&paths.dir).ok();
        self.paths = paths;
        Ok(())
    }

    /// The run the subscription follows now.
    pub fn handle(&self) -> &str {
        &self.paths.handle
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ExchangeState {
    cursor: RunCursor,
    fallback: bool,
    previous_entries: BTreeMap<String, Entry>,
    previous_metadata: Option<Value>,
    previous_notes: Vec<String>,
    previous_absence: Option<Value>,
    available: bool,
    estimated: Option<bool>,
}

impl ExchangeState {
    fn new(row_bytes: Option<usize>) -> Self {
        Self {
            cursor: row_bytes.map_or_else(RunCursor::default, |_| RunCursor::streaming()),
            fallback: false,
            previous_entries: BTreeMap::new(),
            previous_metadata: None,
            previous_notes: Vec::new(),
            previous_absence: None,
            available: false,
            estimated: None,
        }
    }

    fn read(
        &mut self,
        paths: &RunPaths,
        meta: &RunMeta,
        stores: &Stores,
        options: &Options,
        ended: bool,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let cli = options.cli.unwrap_or(CliOptions {
            json_output: true,
            follow: true,
            tail: usize::MAX,
            message_chars: usize::MAX,
            message_tail: false,
        });
        let limits = Limits {
            tail: cli.tail,
            message_chars: if cli.message_tail {
                usize::MAX
            } else {
                cli.message_chars
            },
        };
        let mut read = if !cli.follow {
            stores.read_run_text(paths, limits, options.row_bytes.is_some())
        } else if !self.fallback {
            stores.read_updates(paths, limits, &mut self.cursor)
        } else {
            stores.read_run_text(paths, limits, options.row_bytes.is_some())
        };
        if read
            .as_ref()
            .is_err_and(exchange::is_incremental_unsupported)
        {
            self.fallback = true;
            read = stores.read_run_text(paths, limits, options.row_bytes.is_some());
        }
        let availability;
        let mut earlier = None;
        let mut entries = Vec::new();
        let mut notes = Vec::new();
        let mut absence = None;
        let mut failure = None;
        match read {
            Ok(exchange) => {
                earlier = Some(exchange.earlier);
                self.available = true;
                self.estimated = Some(exchange.estimated);
                availability = "available";
                if exchange.earlier > 0 {
                    notes.push(format!(
                        "… {} earlier normalized turns not shown",
                        exchange.earlier
                    ));
                }
                if !exchange.omitted.is_empty() {
                    notes.push(format!(
                        "({} turns folded)",
                        exchange
                            .omitted
                            .iter()
                            .map(|(kind, count)| format!("{count} {}", exchange_cli::label(kind)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                notes.extend(exchange.notes.iter().map(|note| exchange_cli::label(note)));
                entries = exchange.entries;
            }
            Err(error) if exchange::is_pending(&error) || exchange::is_not_found(&error) => {
                availability = if self.available {
                    "available"
                } else if ended {
                    "absent"
                } else {
                    "pending"
                };
                if !self.available {
                    let reason = exchange_cli::label(&error.to_string());
                    absence = Some(json!({"kind":"absence","reason":reason,"rendered":reason}));
                }
            }
            Err(error) => {
                availability = "failed";
                failure = Some(format!("{error:#}"));
                let reason = exchange_cli::label(failure.as_ref().unwrap());
                absence = Some(
                    json!({"kind":"absence","reason":reason,"rendered":format!("exchange unavailable: {reason}")}),
                );
            }
        }
        let metadata = json!({
            "kind":"metadata", "backend":exchange_cli::label(&meta.backend),"availability":availability,
            "estimated":self.estimated, "terminal":ended, "tail":options.cli.map(|cli| cli.tail), "message_chars":options.cli.map(|cli| cli.message_chars), "message_tail":cli.message_tail, "earlier":earlier,
            "reader":if !cli.follow { "snapshot" } else if self.fallback { "snapshot-fallback" } else { "incremental" },
            "rendered":format!("exchange · {} · {availability}{}", exchange_cli::label(&meta.backend), if self.estimated == Some(true) { " · estimated attribution" } else { "" })
        });
        let mut rows = Vec::new();
        if self.previous_metadata.as_ref() != Some(&metadata) {
            rows.push(metadata.clone());
            self.previous_metadata = Some(metadata);
        }
        if let Some(absence) = &absence {
            if self.previous_absence.as_ref() != Some(absence) {
                rows.push(absence.clone());
            }
        }
        self.previous_absence = absence;
        for note in &notes {
            if !self.previous_notes.contains(note) {
                let text = exchange_cli::label(note);
                rows.push(json!({"kind":"note","text":text,"rendered":text}));
            }
        }
        self.previous_notes = notes;
        let mut current_entries = BTreeMap::new();
        for entry in entries {
            if !self.fallback || self.previous_entries.get(&entry.id) != Some(&entry) {
                rows.push(exchange_cli::entry_record_with(
                    &entry,
                    cli,
                    options.row_bytes.is_some(),
                ));
            }
            if self.fallback {
                current_entries.insert(entry.id.clone(), entry);
            }
        }
        self.previous_entries = current_entries;
        for row in &mut rows {
            row["schema"] = json!(exchange_cli::SCHEMA);
            row["handle"] = json!(exchange_cli::label(&paths.handle));
            if let Some(cap) = options.row_bytes {
                cap_row(row, cap)?;
            }
        }
        Ok((rows, failure))
    }
}

fn cap_row(row: &mut Value, cap: usize) -> Result<()> {
    let original = |row: &Value, key: &str| row.pointer(key).and_then(Value::as_str).map(str::len);
    let message_bytes = original(row, "/text");
    let result_bytes = original(row, "/result/text");
    while serde_json::to_vec(row)?.len() > cap {
        let fields = [
            "/text",
            "/result/text",
            "/input",
            "/rendered",
            "/reason",
            "/name",
        ];
        let field = fields
            .into_iter()
            .filter_map(|key| {
                row.pointer(key)
                    .and_then(Value::as_str)
                    .map(|text| (key, text.len()))
            })
            .max_by_key(|(_, size)| *size)
            .filter(|(_, size)| *size > 0);
        let argument_size = row
            .get("arguments")
            .filter(|value| !value.is_null())
            .map(serde_json::to_vec)
            .transpose()?
            .map_or(0, |bytes| bytes.len());
        if argument_size > field.map_or(0, |(_, size)| size) && shrink_json(&mut row["arguments"]) {
            row["arguments_elided"] = json!(true);
            row["byte_limit"] = json!(true);
            row["elided"] = json!(true);
            continue;
        }
        let Some((key, size)) = field else {
            anyhow::bail!("exchange row metadata exceeds caller byte cap");
        };
        let text = row.pointer_mut(key).unwrap();
        let source = text.as_str().unwrap();
        let mut end = size / 2;
        while !source.is_char_boundary(end) {
            end -= 1;
        }
        *text = json!(&source[..end]);
        row["byte_limit"] = json!(true);
        if row["kind"] == "message" || row["kind"] == "thought" {
            row["elided"] = json!(true);
        }
        if row["result"].is_object() {
            row["result"]["elided"] = json!(true);
        }
        match key {
            "/text" => row["omitted_bytes"] = json!(message_bytes.unwrap_or(size) - end),
            "/result/text" => {
                row["result"]["omitted_bytes"] = json!(result_bytes.unwrap_or(size) - end);
            }
            _ => {}
        }
    }
    Ok(())
}

fn shrink_json(value: &mut Value) -> bool {
    match value {
        Value::String(text) if !text.is_empty() => {
            let mut end = text.len() / 2;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
        }
        Value::Array(values) if !values.is_empty() => {
            if values.len() > 1 {
                values.truncate(values.len().div_ceil(2));
            } else if !shrink_json(&mut values[0]) {
                values.clear();
            }
        }
        Value::Object(values) if !values.is_empty() => {
            if values.len() > 1 {
                let removed: Vec<_> = values
                    .keys()
                    .skip(values.len().div_ceil(2))
                    .cloned()
                    .collect();
                for key in removed {
                    values.remove(&key);
                }
            } else if !shrink_json(values.values_mut().next().unwrap()) {
                values.clear();
            }
        }
        Value::Bool(_) | Value::Number(_) => {
            *value = Value::Null;
        }
        _ => return false,
    }
    true
}

pub(crate) fn snapshot(
    paths: &RunPaths,
    options: CliOptions,
    ended: bool,
) -> Result<(Vec<Value>, i32)> {
    let options = Options::cli_exchange(options);
    let meta = paths.read_meta()?;
    let (rows, failure) =
        ExchangeState::new(None).read(paths, &meta, &Stores::from_env(), &options, ended)?;
    Ok((rows, i32::from(failure.is_some())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_tapes_core::backend::{self, Backend};
    use agent_tapes_core::event::EventKind;
    use agent_tapes_core::model::{Session, Transcript};
    use std::fs;

    // OpenCode normalizes a mutable tool part into one call carrying its state.
    struct MutableParts(backend::claude::ClaudeBackend, bool);
    impl Backend for MutableParts {
        fn harness(&self) -> &'static str {
            "opencode"
        }
        fn available(&self) -> bool {
            self.0.available()
        }
        fn list(&self, query: &backend::Query) -> Result<backend::Listing> {
            self.0.list(query)
        }
        fn locate(&self, id: &str) -> Result<Option<Session>> {
            Ok(self.0.locate(id)?.map(|mut session| {
                session.source.recorded_harness = Some("opencode".into());
                session
            }))
        }
        fn kinds(&self) -> agent_tapes_core::model::KindDeclaration {
            self.0.kinds()
        }
        fn transcript(&self, session: &Session, tail: usize) -> Result<Transcript> {
            let mut transcript = self.0.transcript(session, tail)?;
            let result = transcript
                .turns
                .iter()
                .find(|turn| {
                    turn.tool
                        .as_ref()
                        .is_some_and(|event| event.kind == EventKind::ToolResult)
                })
                .cloned();
            transcript.turns.retain(|turn| {
                !turn
                    .tool
                    .as_ref()
                    .is_some_and(|event| event.kind == EventKind::ToolResult)
            });
            if let Some(result) = result {
                let text: Value = serde_json::from_str(&result.text)?;
                for turn in &mut transcript.turns {
                    if let Some(event) = turn.tool.as_mut() {
                        event.output = result.tool.as_ref().unwrap().output.clone();
                        event.status = Some("completed".into());
                        let output = text["content"].as_str().unwrap();
                        let output: String = output
                            .chars()
                            .take(if self.1 { 2000 } else { usize::MAX })
                            .collect();
                        turn.text = json!({"type":"tool", "truncated":self.1,
                            "state":{"status":"completed","input":{"command":"fixture"},"output":output}}).to_string();
                    }
                }
            }
            Ok(transcript)
        }
    }

    /// Claim: OpenCode-style mutable snapshot parts replace messages and tools
    /// under the same ids, retaining complete state.output. Rejects preview
    /// clipping, duplicate unchanged rows and append-only treatment of snapshots.
    #[test]
    fn opencode_snapshot_replaces_messages_and_complete_tool_results() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/subscription-opencode-{}",
            std::process::id()
        ));
        let recordings = root.join("recordings/project");
        fs::create_dir_all(&recordings).unwrap();
        let recording = recordings.join("fixture-session.jsonl");
        let message = |id: &str, content: Value, role: &str| {
            json!({"type":role,"sessionId":"fixture-session","uuid":id,"timestamp":"2026-01-01T10:00:02Z","cwd":"/fixtures/project",
                "message":{"role":role,"content":content}}).to_string() + "\n"
        };
        let body = message(
            "message",
            json!([{"type":"text","text":"initial"}]),
            "assistant",
        ) + &message(
            "call",
            json!([{"type":"tool_use","id":"call-1","name":"fixture","input":{"command":"fixture"}}]),
            "assistant",
        );
        fs::write(&recording, &body).unwrap();
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("snapshot"), "opencode")
            .unwrap();
        fs::write(&paths.meta, json!({
            "route":{"backend":"opencode","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":"opencode","mode":"resume","program":"fixture","argv":[],"cwd":"/fixtures/project","repo":"/fixtures/project",
            "brief_path":paths.brief,"brief_source":"fixture","label":"fixture","session_id":"fixture-session",
            "start_timestamp":"2026-01-01T10:00:01Z","first_output_deadline":"2026-01-01T10:01:01Z"
        }).to_string()).unwrap();
        let stores = Stores::with_backend(Box::new(MutableParts(
            backend::claude::ClaudeBackend::new(root.join("recordings")),
            false,
        )));
        let mut reader =
            Subscription::open(paths.clone(), stores, Options::full(64 * 1024), None).unwrap();
        let collect = |reader: &mut Subscription| {
            let mut rows = Vec::new();
            while let Some(item) = reader.next(Duration::ZERO) {
                if let Item::Exchange(row) = item {
                    rows.push(row);
                }
            }
            rows
        };
        let first = collect(&mut reader);
        let initial = first.iter().find(|row| row["kind"] == "message").unwrap();
        let call = first.iter().find(|row| row["kind"] == "tool").unwrap();
        assert!(call["result"].is_null());
        let output = "complete mutable tool result ".repeat(400);
        fs::write(
            &recording,
            body.replace("initial", "revised")
                + &message(
                    "result",
                    json!([{"type":"tool_result","tool_use_id":"call-1","content":output}]),
                    "user",
                ),
        )
        .unwrap();
        let second = collect(&mut reader);
        let revised = second.iter().find(|row| row["kind"] == "message").unwrap();
        let result = second.iter().find(|row| row["kind"] == "tool").unwrap();
        assert_eq!(initial["id"], revised["id"]);
        assert_eq!(revised["text"], "revised");
        assert_eq!(call["id"], result["id"]);
        assert_eq!(result["result"]["text"], output);
        assert!(collect(&mut reader).is_empty());
        drop(reader);
        let stores = Stores::with_backend(Box::new(MutableParts(
            backend::claude::ClaudeBackend::new(root.join("recordings")),
            true,
        )));
        let mut clipped =
            Subscription::open(paths, stores, Options::full(64 * 1024), None).unwrap();
        let rows = collect(&mut clipped);
        let tool = rows.iter().find(|row| row["kind"] == "tool").unwrap();
        assert_eq!(
            tool["result"]["text"],
            output.chars().take(2000).collect::<String>()
        );
        assert_eq!(
            tool["result"]["elided"], true,
            "reader-cut tool result needs elision evidence"
        );
        assert_eq!(tool["elided"], true);
        drop(clipped);
        fs::remove_dir_all(root).unwrap();
    }
}
