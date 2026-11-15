//! Native harness task streams and discovery of runs needing a task.
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};

use crate::events::{self, EventMonitor, RunEvent};
use crate::exchange::{self, Body, Entry, Limits, RunCursor, Speaker, Stores};
use crate::hosted::HostedState;
use crate::hosted_watch;
use crate::{RunMeta, RunPaths, RunStore};

pub const FOLLOW_SCHEMA: &str = "agent-delegate-follow/1";
pub const ATTACH_SCHEMA: &str = "agent-delegate-attach/1";
const TOOL_INTERVAL: Duration = Duration::from_secs(10);

fn claim_path(paths: &RunPaths, consumer: &str) -> std::path::PathBuf {
    let encoded: String = consumer
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    paths.dir.join(format!(".follow-{encoded}.lock"))
}

fn claim(paths: &RunPaths, consumer: &str) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(claim_path(paths, consumer))?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error())
            .context("a follower already holds this run and consumer");
    }
    Ok(file)
}

/// Only a held kernel lock establishes a live follower; a retained file does not.
pub fn is_followed(paths: &RunPaths, consumer: &str) -> Result<bool> {
    let file = match File::open(claim_path(paths, consumer)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(false);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Ok(true)
    } else {
        Err(error.into())
    }
}

/// Each reader advances only through complete JSON lines of its own run log.
#[derive(Default)]
struct Cursor {
    offset: u64,
    seq: u64,
}

impl Cursor {
    fn next(&mut self, paths: &RunPaths) -> Result<Option<RunEvent>> {
        let mut file = match File::open(&paths.events) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if file.metadata()?.len() < self.offset {
            bail!("event log truncated for {}", paths.handle);
        }
        file.seek(SeekFrom::Start(self.offset))?;
        let mut line = Vec::new();
        BufReader::new(file).read_until(b'\n', &mut line)?;
        if line.last() != Some(&b'\n') {
            return Ok(None);
        }
        let event: RunEvent = serde_json::from_slice(&line)
            .with_context(|| format!("parse {}", paths.events.display()))?;
        if event.handle != paths.handle
            || event.seq != self.seq + 1
            || event.id != format!("{}#{}", paths.handle, event.seq)
            || !matches!(
                event.schema.as_str(),
                events::EVENT_SCHEMA | "agent-delegate-run-event/1"
            )
            || !event.data.is_object()
        {
            bail!("invalid event sequence for {}", paths.handle);
        }
        self.offset += line.len() as u64;
        self.seq = event.seq;
        Ok(Some(event))
    }
}

fn emit(
    out: &mut impl Write,
    json_output: bool,
    kind: &str,
    handle: &str,
    data: Value,
    text: &str,
) -> Result<()> {
    if json_output {
        let mut row = data;
        row["schema"] = json!(FOLLOW_SCHEMA);
        row["kind"] = json!(kind);
        row["handle"] = json!(handle);
        writeln!(out, "{row}")?;
    } else {
        writeln!(out, "{text}")?;
    }
    out.flush()?;
    Ok(())
}

#[derive(Default)]
struct Progress {
    turn: u64,
    calls: BTreeMap<u64, BTreeMap<String, u64>>,
    last_tools: Option<Instant>,
    closed_turns: BTreeSet<u64>,
    first_output: bool,
}

impl Progress {
    fn tools(&mut self, out: &mut impl Write, json_output: bool, handle: &str) -> Result<()> {
        if self.calls.is_empty()
            || self
                .last_tools
                .is_some_and(|last| last.elapsed() < TOOL_INTERVAL)
        {
            return Ok(());
        }
        let calls: BTreeMap<_, _> = self
            .calls
            .iter()
            .filter(|(turn, _)| !self.closed_turns.contains(turn))
            .map(|(turn, tools)| (*turn, tools.clone()))
            .collect();
        if calls.is_empty() {
            return Ok(());
        }
        let text = calls
            .iter()
            .map(|(turn, tools)| {
                let counts = tools
                    .iter()
                    .map(|(tool, count)| format!("{tool} {count}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "turn {turn} · {} calls ({counts})",
                    tools.values().sum::<u64>()
                )
            })
            .collect::<Vec<_>>()
            .join(" · ");
        emit(
            out,
            json_output,
            "tools",
            handle,
            json!({"turns": calls}),
            &text,
        )?;
        self.calls
            .retain(|turn, _| self.closed_turns.contains(turn));
        self.last_tools = Some(Instant::now());
        Ok(())
    }

    fn has_active_tools(&self) -> bool {
        self.calls
            .keys()
            .any(|turn| !self.closed_turns.contains(turn))
    }

    fn first_output(
        &mut self,
        out: &mut impl Write,
        json_output: bool,
        handle: &str,
        time: Option<chrono::DateTime<chrono::Utc>>,
        seq: Option<u64>,
    ) -> Result<()> {
        if self.first_output {
            return Ok(());
        }
        emit(
            out,
            json_output,
            "lifecycle",
            handle,
            json!({"event":"first-output", "seq":seq, "timestamp":time, "turn":self.turn}),
            "first output",
        )?;
        self.first_output = true;
        Ok(())
    }

    fn event(&mut self, out: &mut impl Write, json_output: bool, event: &RunEvent) -> Result<()> {
        let kind = if event.kind == "activity" {
            event.data["type"].as_str().unwrap_or("")
        } else {
            &event.kind
        };
        if matches!(kind, "first-output" | "message") {
            return self.first_output(
                out,
                json_output,
                &event.handle,
                Some(event_time(event)),
                Some(event.seq),
            );
        }
        let text = match kind {
            "tool-call" => {
                let tool = event.data["tool"].as_str().unwrap_or("unknown");
                *self
                    .calls
                    .entry(self.turn)
                    .or_default()
                    .entry(tool.into())
                    .or_default() += 1;
                return Ok(());
            }
            "turn-start" => {
                self.turn += 1;
                format!("turn {} started", self.turn)
            }
            "turn-end" => {
                self.tools(out, json_output, &event.handle)?;
                self.closed_turns.insert(self.turn);
                format!("turn {} ended", self.turn)
            }
            "started" => "started".into(),
            "stalled" => "stalled".into(),
            "stall-cleared" => "stall cleared".into(),
            "rerouted" => format!(
                "rerouted → {}",
                event.data["to"].as_str().unwrap_or("unknown")
            ),
            "cancel-requested" => "cancel requested".into(),
            _ => return Ok(()),
        };
        emit(
            out,
            json_output,
            "lifecycle",
            &event.handle,
            json!({"event": kind, "seq": event.seq, "timestamp": event_time(event), "turn": self.turn}),
            &text,
        )
    }
}

fn event_time(event: &RunEvent) -> chrono::DateTime<chrono::Utc> {
    let source_time = event.data["source_ts"].as_str();
    let terminal_time = if events::is_terminal(&event.kind) {
        event.data["end_timestamp"].as_str()
    } else {
        None
    };
    source_time
        .or(terminal_time)
        .and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok())
        .map_or(event.ts, |time| time.with_timezone(&chrono::Utc))
}

const MESSAGE_LINES: usize = 12;
const MESSAGE_CHARS: usize = 2000;

#[derive(Default)]
struct Messages {
    cursor: RunCursor,
    seen: BTreeSet<String>,
    unavailable: bool,
}

impl Messages {
    fn read(
        &mut self,
        stores: &Stores,
        paths: &RunPaths,
        out: &mut impl Write,
        json_output: bool,
    ) -> Result<Vec<Entry>> {
        let limits = Limits {
            tail: usize::MAX,
            message_chars: MESSAGE_CHARS,
        };
        match stores.read_updates(paths, limits, &mut self.cursor) {
            Ok(exchange) => Ok(exchange
                .entries
                .into_iter()
                .filter(|entry| {
                    matches!(&entry.body, Body::Message(message) if message.speaker == Speaker::Assistant)
                        && self.seen.insert(entry.id.clone())
                })
                .collect()),
            Err(error) => {
                let terminal_without_messages = paths.read_exit()?.is_some() && self.seen.is_empty();
                if !self.unavailable && (!exchange::is_pending(&error) || terminal_without_messages) {
                    let reason: String = exchange::collapse(&format!("{error:#}")).chars().take(240).collect();
                    let text = format!("exchange unavailable: {reason}");
                    emit(
                        out,
                        json_output,
                        "exchange-unavailable",
                        &paths.handle,
                        json!({"text":text,"reason":reason}),
                        &text,
                    )?;
                    self.unavailable = true;
                }
                Ok(Vec::new())
            }
        }
    }
}

fn message(out: &mut impl Write, json_output: bool, handle: &str, entry: &Entry) -> Result<()> {
    let Body::Message(message) = &entry.body else {
        return Ok(());
    };
    let safe = exchange::sanitize(&message.text);
    let clipped: String = safe.chars().take(MESSAGE_CHARS).collect();
    let mut lines = clipped.lines();
    let mut text = lines
        .by_ref()
        .take(MESSAGE_LINES)
        .collect::<Vec<_>>()
        .join("\n");
    if lines.next().is_some() || safe.chars().count() > MESSAGE_CHARS || message.omitted_chars > 0 {
        text.push_str("\n… [message elided]");
    }
    let time = entry.ts.map(|ts| ts.to_rfc3339());
    emit(
        out,
        json_output,
        "message",
        handle,
        json!({"time":time,"role":message.speaker.label(),"text":text}),
        &format!(
            "{} · {}\n{text}",
            entry
                .ts
                .map(|ts| ts.format("%H:%M:%S").to_string())
                .unwrap_or_else(|| "unknown time".into()),
            message.speaker.label()
        ),
    )
}

fn summary(
    out: &mut impl Write,
    stores: &Stores,
    paths: &RunPaths,
    meta: &RunMeta,
    terminal: &RunEvent,
    progress: &Progress,
    json_output: bool,
) -> Result<i32> {
    let exit = paths
        .read_exit()?
        .context("terminal event has no exit record")?;
    let follow_up =
        crate::control::wait_for_follow_up_outcomes(paths, || Ok(true))?.unwrap_or_default();
    let all = events::read(paths)?;
    let data = all
        .iter()
        .rev()
        .find(|event| event.kind == "exit-annotated")
        .map_or(&terminal.data, |event| &event.data);
    let duration = (exit.end_timestamp - meta.start_timestamp)
        .num_milliseconds()
        .max(0) as f64
        / 1000.0;
    let arc = meta.arc.as_ref().and_then(|arc| arc.change.as_deref());
    let report = data
        .get("report_path")
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| json!(meta.report_path));
    let warnings = data.get("warnings").cloned().unwrap_or_else(|| json!([]));
    let pending = data
        .get("pending_background_work")
        .cloned()
        .unwrap_or_else(|| json!([]));
    let mut text = format!("{} · status: {} · duration: {:.1}s\nreport: {}\nArc change: {}\nwarnings: {}\npending background work: {}{}",
        terminal.kind, exit.status, duration, report.as_str().unwrap_or("none"), arc.unwrap_or("none"), warnings, pending,
        if progress.calls.is_empty() { String::new() } else { format!("\ntool calls: {}", json!(progress.calls)) });
    if !follow_up.is_empty() {
        text.push('\n');
        text.push_str(&crate::control::render_follow_up_outcomes(&follow_up));
    }
    let usage = crate::usage::run_usage_with(stores, paths);
    if let Some(usage) = &usage {
        text.push('\n');
        text.push_str(&crate::usage::render_run_usage(usage));
    }
    let abandoned = crate::reroute::abandoned_reroute(paths);
    if let Some(notice) = &abandoned {
        text.push('\n');
        text.push_str(&notice.text);
    }
    emit(
        out,
        json_output,
        "summary",
        &paths.handle,
        json!({"terminal": terminal.kind, "status": exit.status, "signal": exit.signal, "reason": exit.reason, "duration_secs": duration,
            "report_path": report, "arc_change": arc, "warnings": warnings, "pending_background_work": pending, "remaining_tool_calls": progress.calls, "follow_up": follow_up,
            "usage": usage, "abandoned_reroute": abandoned.as_ref().map(|notice| notice.json())}),
        &text,
    )?;
    Ok(exit.caller_status())
}

/// Run the process a harness owns as a native background task for one handle.
/// A hosted run is followed by reading its provider session every
/// `hosted.poll`.
pub fn follow(
    store: &RunStore,
    handle: &str,
    consumer: &str,
    json_output: bool,
    out: &mut impl Write,
    hosted: hosted_watch::WatchOptions,
) -> Result<i32> {
    let paths = store.paths(handle)?;
    if paths
        .read_meta()
        .is_ok_and(|meta| crate::hosted::is_hosted(&meta))
    {
        return follow_hosted(&paths, consumer, json_output, out, hosted);
    }
    follow_with_stores(
        store,
        handle,
        consumer,
        json_output,
        out,
        &mut Stores::from_env(),
    )
}

/// Where following one run ended.
enum Step {
    /// The run's end, with the follow's exit status.
    Ended(i32),
    /// The run was rerouted; the work continues in this run.
    Forwarded(String),
}

fn follow_with_stores(
    store: &RunStore,
    handle: &str,
    consumer: &str,
    json_output: bool,
    out: &mut impl Write,
    stores: &mut Stores,
) -> Result<i32> {
    let mut handle = handle.to_owned();
    loop {
        match follow_one(store, &handle, consumer, json_output, out, stores)? {
            Step::Ended(status) => return Ok(status),
            Step::Forwarded(next) => {
                emit(
                    out,
                    json_output,
                    "forwarded",
                    &handle,
                    json!({"to": next}),
                    &format!("{handle} was rerouted; following {next}"),
                )?;
                handle = next;
            }
        }
    }
}

/// The run an ended run's work continues in, once a forward of it settles.
fn continued(store: &RunStore, paths: &RunPaths) -> Result<Option<String>> {
    Ok(crate::reroute::continuation(store, paths, None)?.map(|next| next.handle))
}

fn follow_one(
    store: &RunStore,
    handle: &str,
    consumer: &str,
    json_output: bool,
    out: &mut impl Write,
    stores: &mut Stores,
) -> Result<Step> {
    let paths = store.paths(handle)?;
    let _claim = claim(&paths, consumer)?;
    let monitor = EventMonitor::new(&store.runs_dir())?;
    monitor.watch(&paths.dir)?;
    let meta = paths.read_meta()?;
    let initial = events::read(&paths)?;
    let mut progress = Progress::default();
    if let Some(terminal) = initial
        .iter()
        .find(|event| events::is_terminal(&event.kind))
    {
        if let Some(next) = continued(store, &paths)? {
            return Ok(Step::Forwarded(next));
        }
        let status = summary(out, stores, &paths, &meta, terminal, &progress, json_output)?;
        crate::delivery::take(&paths, consumer, "follow")?;
        return Ok(Step::Ended(status));
    }
    let arc = meta.arc.as_ref().and_then(|arc| arc.change.as_deref());
    emit(
        out,
        json_output,
        "header",
        handle,
        json!({"label": meta.label, "model": crate::route::named(&meta.route.model),
            "effort": crate::route::named(&meta.route.effort), "unrouted": meta.route.unrouted,
            "backend": meta.backend, "arc_change": arc, "repo": meta.repo}),
        &format!(
            "{} · {} · {}\nArc change: {} · repo: {}",
            meta.label,
            route_shown(&meta.route),
            meta.backend,
            arc.unwrap_or("none"),
            meta.repo.display()
        ),
    )?;
    let mut cursor = Cursor::default();
    let mut messages = Messages::default();
    let mut first_tools = None;
    loop {
        let _ = crate::reconcile_lost_executor(&paths);
        // Recover a terminal event published separately from its exit record.
        if paths.exit.exists() {
            events::read(&paths)?;
        }
        stores.reopen();
        let mut entries = messages.read(stores, &paths, out, json_output)?;
        entries.sort_by_key(|entry| entry.ts);
        let mut batch = Vec::new();
        if paths.events.exists() {
            while let Some(event) = cursor.next(&paths)? {
                batch.push(event);
            }
        } else {
            batch = events::read(&paths)?
                .into_iter()
                .filter(|event| event.seq > cursor.seq)
                .collect();
            if let Some(last) = batch.last() {
                cursor.seq = last.seq;
            }
        }
        batch.sort_by_key(|event| (event_time(event), event.seq));
        let mut entries = entries.into_iter().peekable();
        for event in batch {
            let time = event_time(&event);
            let closes_turn = events::is_terminal(&event.kind)
                || event.kind == "turn-end"
                || event.data["type"] == "turn-end";
            while entries.peek().is_some_and(|entry| {
                entry
                    .ts
                    .is_none_or(|ts| ts < time || (ts == time && closes_turn))
            }) {
                let entry = entries.next().unwrap();
                progress.first_output(out, json_output, handle, entry.ts, None)?;
                message(out, json_output, handle, &entry)?;
            }
            if events::is_terminal(&event.kind) {
                for entry in entries {
                    progress.first_output(out, json_output, handle, entry.ts, None)?;
                    message(out, json_output, handle, &entry)?;
                }
                let mut final_entries = messages.read(stores, &paths, out, json_output)?;
                final_entries.sort_by_key(|entry| entry.ts);
                for entry in final_entries {
                    progress.first_output(out, json_output, handle, entry.ts, None)?;
                    message(out, json_output, handle, &entry)?;
                }
                progress.tools(out, json_output, handle)?;
                if let Some(next) = continued(store, &paths)? {
                    return Ok(Step::Forwarded(next));
                }
                let status = summary(out, stores, &paths, &meta, &event, &progress, json_output)?;
                crate::delivery::take(&paths, consumer, "follow")?;
                return Ok(Step::Ended(status));
            }
            progress.event(out, json_output, &event)?;
            if progress.has_active_tools() {
                first_tools.get_or_insert_with(Instant::now);
            } else {
                first_tools = None;
            }
        }
        for entry in entries {
            progress.first_output(out, json_output, handle, entry.ts, None)?;
            message(out, json_output, handle, &entry)?;
        }
        if first_tools.is_some_and(|first: Instant| first.elapsed() >= TOOL_INTERVAL) {
            progress.tools(out, json_output, handle)?;
            if !progress.has_active_tools() {
                first_tools = None;
            }
        }
        monitor.wait_until(Some(Instant::now() + Duration::from_secs(1)))?;
    }
}

/// Follow a hosted run: a line per kept observe answer until a final state,
/// then the terminal summary and the consumer's acknowledgement. A run that
/// cannot be observed ends with an `unobservable` line and
/// [`hosted_watch::UNOBSERVABLE_EXIT`], leaving it unacknowledged.
fn follow_hosted(
    paths: &RunPaths,
    consumer: &str,
    json_output: bool,
    out: &mut impl Write,
    options: hosted_watch::WatchOptions,
) -> Result<i32> {
    use hosted_watch::{Entry, Refusal, WatchEnd};
    let handle = paths.handle.as_str();
    let _claim = claim(paths, consumer)?;
    let unobservable = |out: &mut dyn Write, reason: &str| -> Result<i32> {
        let text = format!("hosted run {handle} cannot be observed: {reason}");
        if json_output {
            let row = json!({"schema": FOLLOW_SCHEMA, "kind": "unobservable", "handle": handle,
                "reason": reason, "text": text});
            writeln!(out, "{row}")?;
        } else {
            writeln!(out, "{text}")?;
        }
        out.flush()?;
        Ok(hosted_watch::UNOBSERVABLE_EXIT)
    };
    match hosted_watch::enter(paths, "follow") {
        Ok(Entry::Final(state)) => return hosted_summary(out, json_output, paths, consumer, state),
        Ok(Entry::Watch) => {}
        Err(Refusal::Unwatchable(message)) => return unobservable(out, &message),
        Err(Refusal::Error(error)) => return Err(error),
    }
    let meta = paths.read_meta()?;
    let session = meta
        .hosted
        .as_ref()
        .and_then(|hosted| hosted.session_id.clone());
    emit(
        out,
        json_output,
        "header",
        handle,
        json!({"label": meta.label, "model": meta.route.model, "effort": meta.route.effort, "backend": meta.backend,
            "arc_change": null, "repo": meta.repo, "execution": "hosted", "provider_session_id": session}),
        &format!(
            "{} · {}#{} · {} (hosted)\nprovider session: {} · repo: {}",
            meta.label,
            meta.route.model,
            meta.route.effort,
            meta.backend,
            session.as_deref().unwrap_or("none"),
            meta.repo.display()
        ),
    )?;
    let end = hosted_watch::watch(paths, options, None, &mut |report| {
        emit(
            out,
            json_output,
            "observation",
            handle,
            json!({"cursor": report.cursor, "added": report.added, "counts": report.counts,
                "session_status": report.session_status, "hosted_state": report.state.as_str(),
                "needs_input": report.needs_input, "answer": report.answer}),
            &hosted_watch::describe_report(report),
        )?;
        if report.needs_input_started {
            emit(
                out,
                json_output,
                "lifecycle",
                handle,
                json!({"event": "needs-input", "cursor": report.cursor}),
                "needs input",
            )?;
        }
        Ok(())
    })?;
    match end {
        WatchEnd::Final(state) => hosted_summary(out, json_output, paths, consumer, state),
        WatchEnd::Unobservable(reason) => unobservable(out, &reason),
        WatchEnd::TimedOut => unobservable(out, "the watch ended without a final state"),
    }
}

/// The terminal summary of a final hosted run, then the consumer's
/// acknowledgement; returns the retained-terminal exit status.
fn hosted_summary(
    out: &mut impl Write,
    json_output: bool,
    paths: &RunPaths,
    consumer: &str,
    state: crate::hosted::HostedState,
) -> Result<i32> {
    let meta = paths.read_meta()?;
    let terminal =
        hosted_watch::terminal_event(paths)?.context("a final hosted run has no terminal event")?;
    let hosted = meta.hosted.as_ref().context("the run is not hosted")?;
    let watch = hosted.watch.as_ref();
    let status = &terminal.data["status"];
    let mut text = format!(
        "{} · status: {} · hosted {}\n{}",
        terminal.kind,
        status,
        state.as_str(),
        state.meaning()
    );
    if let Some(session) = &hosted.session_id {
        text.push_str(&format!("\nprovider session: {session}"));
    }
    if let Some(watch) = watch {
        text.push_str(&format!(
            "\nevents seen: {} through seq {} · session {}",
            watch.event_counts.values().sum::<u64>(),
            watch.cursor,
            watch.session_status.as_deref().unwrap_or("not observed")
        ));
    }
    if let Some(reason) = terminal.data["reason"].as_str() {
        text.push_str(&format!("\nreason: {reason}"));
    }
    text.push_str(&format!(
        "\nnext: {}",
        crate::hosted::next_action(&paths.handle, hosted.effective())
    ));
    emit(
        out,
        json_output,
        "summary",
        &paths.handle,
        json!({"terminal": terminal.kind, "status": status, "signal": null, "reason": terminal.data["reason"],
            "execution": "hosted", "hosted_state": state.as_str(), "provider_session_id": hosted.session_id,
            "session_status": watch.and_then(|watch| watch.session_status.clone()),
            "result": watch.and_then(|watch| watch.result.clone()),
            "session_usage": watch.and_then(|watch| watch.usage.clone()),
            "cursor": watch.map(|watch| watch.cursor),
            "event_counts": watch.map(|watch| watch.event_counts.clone()),
            "arc_change": null, "warnings": [], "pending_background_work": [], "follow_up": []}),
        &text,
    )?;
    crate::delivery::take(paths, consumer, "follow")?;
    Ok(state.caller_status().unwrap_or(126))
}

/// Discover live runs and pending terminal results assigned to this consumer
/// or completed since its first attach,
/// of the runs the caller `session` dispatched: of its `harness` when named,
/// and with a consumer of record only when that consumer is the session in
/// `harness`, or, unnamed, in the harness this process's environment names.
pub fn attach(
    store: &RunStore,
    harness: Option<&str>,
    session: &str,
    consumer: &str,
    keep_following: bool,
    out: &mut impl Write,
) -> Result<()> {
    fs::create_dir_all(store.runs_dir())?;
    let watermark = events::attach_watermark(store, consumer)?;
    let monitor = EventMonitor::new(&store.runs_dir())?;
    let mut candidates: BTreeMap<String, (RunPaths, Cursor, Option<RunEvent>)> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut pending = store.list_paths()?;
    loop {
        for paths in pending.drain(..) {
            if seen.contains(&paths.handle) || candidates.contains_key(&paths.handle) {
                continue;
            }
            monitor.watch(&paths.dir)?;
            candidates.insert(paths.handle.clone(), (paths, Cursor::default(), None));
        }
        for (handle, (paths, cursor, dispatch)) in &mut candidates {
            if seen.contains(handle) {
                continue;
            }
            let hosted = paths.read_meta().ok().and_then(|meta| meta.hosted);
            // A hosted run with no session to observe waits until it has one
            // or is final: its follow would refuse.
            if hosted.as_ref().is_some_and(|hosted| {
                matches!(
                    hosted.effective().state,
                    HostedState::Reserved | HostedState::Uncertain
                )
            }) {
                continue;
            }
            if dispatch.is_none() {
                *dispatch = if !paths.events.exists() && paths.meta.exists() {
                    events::read(paths)?.into_iter().next()
                } else {
                    cursor.next(paths)?
                };
            }
            let Some(event) = dispatch.as_ref().filter(|event| event.kind == "dispatched") else {
                continue;
            };
            let consumer_of_record = events::consumer_in(&event.data);
            let selected = event.caller.as_ref().is_some_and(|caller| {
                caller.session == session
                    && harness.is_none_or(|harness| caller.harness == harness)
                    && events::delivers_as(
                        consumer_of_record.as_ref(),
                        harness.or(events::invoking_harness()),
                        session,
                    )
            });
            if !selected || is_followed(paths, consumer)? {
                continue;
            }
            if let Some(hosted) = hosted
                .as_ref()
                .filter(|hosted| hosted.effective().state.is_final())
            {
                let acknowledged = paths.events.exists()
                    && events::read(paths)?
                        .iter()
                        .any(|event| events::is_terminal(&event.kind))
                    && events::pending(paths, consumer)?.is_none();
                let settled = hosted.last_observed_at().unwrap_or(hosted.reserved_at);
                if acknowledged || (consumer_of_record.is_none() && settled < watermark) {
                    continue;
                }
            } else if paths.exit.exists() {
                let Some(_) = events::pending(paths, consumer)? else {
                    continue;
                };
                let Some(exit) = paths.read_exit()? else {
                    continue;
                };
                if consumer_of_record.is_none() && exit.end_timestamp < watermark {
                    continue;
                }
            }
            let data = &event.data;
            let label = data["label"].as_str().unwrap_or(handle);
            let model = &data["route"]["model"];
            let effort = &data["route"]["effort"];
            let arc = &data["arc_change"];
            let title = format!(
                "{label} · {}#{}{}",
                model.as_str().unwrap_or("unknown"),
                effort.as_str().unwrap_or("unknown"),
                arc.as_str()
                    .map_or(String::new(), |arc| format!(" · {arc}"))
            );
            writeln!(
                out,
                "{}",
                json!({"schema": ATTACH_SCHEMA, "handle": handle, "label": label, "model": model, "effort": effort,
                "backend": data["backend"], "arc_change": arc, "title": title,
                "argv": ["agent-delegate", "follow", handle, "--consumer", consumer]})
            )?;
            out.flush()?;
            seen.insert(handle.clone());
        }
        candidates.retain(|handle, (_, _, dispatch)| {
            !seen.contains(handle)
                && dispatch.as_ref().is_none_or(|event| {
                    event
                        .caller
                        .as_ref()
                        .is_some_and(|caller| caller.session == session)
                })
        });
        if !keep_following {
            return Ok(());
        }
        let changes = monitor.wait()?;
        if changes.rescan {
            pending = store.list_paths()?;
        } else {
            for handle in changes.new_runs {
                pending.push(store.paths(&handle)?);
            }
        }
    }
}

/// A route as a header names it: `<model>#<effort>`, and an unrouted run's
/// as `unrouted` with `default` for each value the backend chose.
fn route_shown(route: &crate::Route) -> String {
    if !route.is_unrouted() {
        return format!("{}#{}", route.model, route.effort);
    }
    let shown = |value: &str| crate::route::named(value).unwrap_or("default").to_owned();
    format!("unrouted {}#{}", shown(&route.model), shown(&route.effort))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_counts_obey_one_global_ten_second_interval() {
        let mut progress = Progress::default();
        progress
            .calls
            .insert(2, BTreeMap::from([("exec".into(), 37), ("read".into(), 4)]));
        let mut output = Vec::new();
        progress.tools(&mut output, false, "fixture").unwrap();
        assert_eq!(
            String::from_utf8(output.clone()).unwrap(),
            "turn 2 · 41 calls (exec 37, read 4)\n"
        );
        progress
            .calls
            .insert(3, BTreeMap::from([("read".into(), 1)]));
        progress.tools(&mut output, false, "fixture").unwrap();
        assert_eq!(output.iter().filter(|byte| **byte == b'\n').count(), 1);
        assert!(!progress.calls.is_empty());
        progress.last_tools = Some(Instant::now() - TOOL_INTERVAL);
        progress.tools(&mut output, true, "fixture").unwrap();
        let row: Value =
            serde_json::from_slice(output.split(|byte| *byte == b'\n').nth(1).unwrap()).unwrap();
        assert_eq!(row["schema"], FOLLOW_SCHEMA);
        assert_eq!(row["turns"]["3"]["read"], 1);
        assert!(progress.calls.is_empty());
    }

    #[test]
    fn throttled_counts_for_closed_turns_stay_in_the_summary() {
        let mut progress = Progress {
            turn: 1,
            last_tools: Some(Instant::now()),
            ..Default::default()
        };
        progress
            .calls
            .insert(1, BTreeMap::from([("read".into(), 1)]));
        let event: RunEvent = serde_json::from_value(json!({
            "schema":events::EVENT_SCHEMA, "handle":"fixture", "seq":1,"id":"fixture#1",
            "ts":chrono::Utc::now(),"attempt":1,"kind":"activity","caller":null,
            "data":{"type":"turn-end"}
        }))
        .unwrap();
        let mut output = Vec::new();
        progress.event(&mut output, false, &event).unwrap();
        assert!(!progress.has_active_tools());
        progress.last_tools = Some(Instant::now() - TOOL_INTERVAL);
        progress.tools(&mut output, false, "fixture").unwrap();
        assert_eq!(String::from_utf8(output.clone()).unwrap(), "turn 1 ended\n");
        assert_eq!(progress.calls[&1]["read"], 1);
        progress
            .calls
            .insert(2, BTreeMap::from([("exec".into(), 2)]));
        progress.tools(&mut output, true, "fixture").unwrap();
        let row: Value =
            serde_json::from_slice(output.split(|byte| *byte == b'\n').nth(1).unwrap()).unwrap();
        assert_eq!(row["turns"], json!({"2":{"exec":2}}));
        assert_eq!(
            progress.calls,
            BTreeMap::from([(1, BTreeMap::from([("read".into(), 1)]))])
        );
    }
}

#[cfg(test)]
mod final_drain_tests {
    use super::*;
    use agent_tapes_core::{backend, model};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FinishingRecording {
        backend: backend::claude::ClaudeBackend,
        paths: RunPaths,
        recording: PathBuf,
        finished: AtomicBool,
    }

    impl backend::Backend for FinishingRecording {
        fn harness(&self) -> &'static str {
            "claude"
        }
        fn available(&self) -> bool {
            self.backend.available()
        }
        fn list(&self, query: &backend::Query) -> Result<backend::Listing> {
            self.backend.list(query)
        }
        fn locate(&self, id: &str) -> Result<Option<model::Session>> {
            self.backend.locate(id)
        }
        fn kinds(&self) -> model::KindDeclaration {
            self.backend.kinds()
        }
        fn transcript(&self, session: &model::Session, tail: usize) -> Result<model::Transcript> {
            let snapshot = self.backend.transcript(session, tail)?;
            if !self.finished.swap(true, Ordering::SeqCst) {
                OpenOptions::new()
                    .append(true)
                    .open(&self.recording)?
                    .write_all(record("final assistant message").as_bytes())?;
                self.paths.write_exit(&crate::ExitRecord {
                    kind: Some("exited".into()),
                    signal: None,
                    status: 0,
                    end_timestamp: chrono::Utc::now(),
                    reason: None,
                })?;
                events::read(&self.paths)?;
            }
            Ok(snapshot)
        }
    }

    fn record(text: &str) -> String {
        format!(
            "{}\n",
            json!({"type":"assistant","sessionId":"fixture-session","uuid":text,
            "timestamp":chrono::Utc::now(),"cwd":"/fixtures/project",
            "message":{"role":"assistant","content":[{"type":"text","text":text}]}})
        )
    }

    fn assert_final_drain(json_output: bool) {
        {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
                "target/follow-final-drain-{}-{json_output}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&root);
            let store = RunStore::new(root.join("state"));
            let paths = store.create_run(Some("final-drain"), "claude").unwrap();
            let project = root.join("recordings/project");
            fs::create_dir_all(&project).unwrap();
            let recording = project.join("fixture-session.jsonl");
            fs::write(&recording, record("initial assistant message")).unwrap();
            let time = chrono::Utc::now();
            fs::write(&paths.meta, json!({
                "route":{"backend":"claude","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
                "backend":"claude","mode":"resume","program":"claude","argv":[],"cwd":"/fixtures/project",
                "brief_path":paths.brief,"brief_source":"fixture","label":"final-drain","session_id":"fixture-session",
                "pid":std::process::id(),"start_timestamp":time,"first_output_deadline":time
            }).to_string()).unwrap();
            events::append(&paths, "dispatched", json!({})).unwrap();
            let mut stores = Stores::with_backend(Box::new(FinishingRecording {
                backend: backend::claude::ClaudeBackend::new(root.join("recordings")),
                paths: paths.clone(),
                recording,
                finished: AtomicBool::new(false),
            }));
            let mut output = Vec::new();
            assert_eq!(
                follow_with_stores(
                    &store,
                    &paths.handle,
                    "fixture-consumer",
                    json_output,
                    &mut output,
                    &mut stores
                )
                .unwrap(),
                0
            );
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains("final assistant message"), "{output}");
            if json_output {
                let rows: Vec<Value> = output
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                let messages: Vec<_> = rows
                    .iter()
                    .filter(|row| row["kind"] == "message")
                    .map(|row| row["text"].as_str().unwrap())
                    .collect();
                assert_eq!(
                    messages,
                    ["initial assistant message", "final assistant message"]
                );
                assert_eq!(rows.last().unwrap()["kind"], "summary");
            } else {
                assert!(
                    output.find("initial assistant message").unwrap()
                        < output.find("final assistant message").unwrap()
                );
                assert!(
                    output.find("final assistant message").unwrap()
                        < output.find("status:").unwrap()
                );
            }
            assert!(events::pending(&paths, "fixture-consumer")
                .unwrap()
                .is_none());
            fs::remove_dir_all(root).unwrap();
        }
    }
    #[test]
    fn terminal_after_exchange_snapshot_drains_text_before_summary_and_ack() {
        assert_final_drain(false);
    }

    #[test]
    fn terminal_after_exchange_snapshot_drains_json_before_summary_and_ack() {
        assert_final_drain(true);
    }
}
