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
        let text = self
            .calls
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
            json!({"turns": self.calls}),
            &text,
        )?;
        self.calls.clear();
        self.last_tools = Some(Instant::now());
        Ok(())
    }

    fn event(&mut self, out: &mut impl Write, json_output: bool, event: &RunEvent) -> Result<()> {
        let kind = if event.kind == "activity" {
            event.data["type"].as_str().unwrap_or("")
        } else {
            &event.kind
        };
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
            "turn-end" => format!("turn {} ended", self.turn),
            "started" => "started".into(),
            "first-output" => "first output".into(),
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
            json!({"event": kind, "seq": event.seq, "timestamp": event.ts, "turn": self.turn}),
            &text,
        )
    }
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
                if !self.unavailable && (self.seen.is_empty() || !exchange::is_unrecorded(&error)) {
                    emit(
                        out,
                        json_output,
                        "exchange-unavailable",
                        &paths.handle,
                        json!({"text":"exchange unavailable"}),
                        "exchange unavailable",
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
    paths: &RunPaths,
    meta: &RunMeta,
    terminal: &RunEvent,
    progress: &Progress,
    json_output: bool,
) -> Result<i32> {
    let exit = paths
        .read_exit()?
        .context("terminal event has no exit record")?;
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
    let text = format!("{} · status: {} · duration: {:.1}s\nreport: {}\nArc change: {}\nwarnings: {}\npending background work: {}{}",
        terminal.kind, exit.status, duration, report.as_str().unwrap_or("none"), arc.unwrap_or("none"), warnings, pending,
        if progress.calls.is_empty() { String::new() } else { format!("\ntool calls: {}", json!(progress.calls)) });
    emit(
        out,
        json_output,
        "summary",
        &paths.handle,
        json!({"terminal": terminal.kind, "status": exit.status, "signal": exit.signal, "reason": exit.reason, "duration_secs": duration,
            "report_path": report, "arc_change": arc, "warnings": warnings, "pending_background_work": pending, "remaining_tool_calls": progress.calls}),
        &text,
    )?;
    Ok(exit.status)
}

/// Run the process a harness owns as a native background task for one handle.
pub fn follow(
    store: &RunStore,
    handle: &str,
    consumer: &str,
    json_output: bool,
    out: &mut impl Write,
) -> Result<i32> {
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
        let status = summary(out, &paths, &meta, terminal, &progress, json_output)?;
        events::acknowledge(&paths, consumer)?;
        return Ok(status);
    }
    let arc = meta.arc.as_ref().and_then(|arc| arc.change.as_deref());
    emit(
        out,
        json_output,
        "header",
        handle,
        json!({"label": meta.label, "model": meta.route.model, "effort": meta.route.effort, "backend": meta.backend, "arc_change": arc, "repo": meta.repo}),
        &format!(
            "{} · {}#{} · {}\nArc change: {} · repo: {}",
            meta.label,
            meta.route.model,
            meta.route.effort,
            meta.backend,
            arc.unwrap_or("none"),
            meta.repo.display()
        ),
    )?;
    let mut cursor = Cursor::default();
    let stores = Stores::from_env();
    let mut messages = Messages::default();
    let mut first_tools = None;
    loop {
        let _ = crate::reconcile_lost_executor(&paths);
        // Recover a terminal event published separately from its exit record.
        if paths.exit.exists() {
            events::read(&paths)?;
        }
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
        let entries = messages.read(&stores, &paths, out, json_output)?;
        let mut entries = entries.into_iter().peekable();
        for event in batch {
            while entries
                .peek()
                .is_some_and(|entry| entry.ts.is_none_or(|ts| ts <= event.ts))
            {
                message(out, json_output, handle, &entries.next().unwrap())?;
            }
            if events::is_terminal(&event.kind) {
                for entry in entries {
                    message(out, json_output, handle, &entry)?;
                }
                progress.tools(out, json_output, handle)?;
                let status = summary(out, &paths, &meta, &event, &progress, json_output)?;
                events::acknowledge(&paths, consumer)?;
                return Ok(status);
            }
            progress.event(out, json_output, &event)?;
            if !progress.calls.is_empty() {
                first_tools.get_or_insert_with(Instant::now);
            }
        }
        for entry in entries {
            message(out, json_output, handle, &entry)?;
        }
        if first_tools.is_some_and(|first: Instant| first.elapsed() >= TOOL_INTERVAL) {
            progress.tools(out, json_output, handle)?;
            if progress.calls.is_empty() {
                first_tools = None;
            }
        }
        monitor.wait_until(Some(Instant::now() + Duration::from_secs(1)))?;
    }
}

/// Discover live runs and pending terminal results since the first attach.
pub fn attach(
    store: &RunStore,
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
            if event
                .caller
                .as_ref()
                .is_none_or(|caller| caller.session != session)
                || is_followed(paths, consumer)?
            {
                continue;
            }
            if paths.exit.exists() {
                let Some(_) = events::pending(paths, consumer)? else {
                    continue;
                };
                let Some(exit) = paths.read_exit()? else {
                    continue;
                };
                if exit.end_timestamp < watermark {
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
}
