//! Read-only adapter projection of the shared run exchange.
use anyhow::Result;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::Write;
use std::time::{Duration, Instant};

use crate::events::{self, EventMonitor};
use crate::exchange::{self, Body, Entry, Limits, RunCursor, Stores, ToolAction, ToolResult};
use crate::{RunPaths, RunStore};

pub const SCHEMA: &str = "agent-delegate-exchange/1";
const CONTENT_CHARS: usize = 2000;
const LABEL_CHARS: usize = 240;
const INTERVAL: Duration = Duration::from_millis(250);

fn bounded(text: &str, limit: usize) -> (String, bool) {
    let safe = exchange::sanitize(text);
    let mut chars = safe.chars();
    let mut text: String = chars.by_ref().take(limit).collect();
    let elided = chars.next().is_some();
    if elided {
        text.push_str("… [elided]");
    }
    (text, elided)
}

fn label(text: &str) -> String {
    bounded(&exchange::collapse(text), LABEL_CHARS).0
}

// FNV-1a gives a tail-independent opaque source identity without a file path.
fn source_id(entry: &Entry) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in entry.id.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
    }
    format!("source:{hash:016x}")
}

fn emit(out: &mut impl Write, json_output: bool, handle: &str, mut row: Value) -> Result<()> {
    row["schema"] = json!(SCHEMA);
    row["handle"] = json!(label(handle));
    if json_output {
        writeln!(out, "{row}")?;
    } else {
        writeln!(out, "{}", row["rendered"].as_str().unwrap_or_default())?;
    }
    out.flush()?;
    Ok(())
}

fn entry_record(entry: &Entry) -> Value {
    let timestamp = entry.ts.map(|ts| ts.to_rfc3339());
    let mut row = match &entry.body {
        Body::Message(message) => {
            let (mut text, clipped) = bounded(&message.text, CONTENT_CHARS);
            let elided = clipped || message.omitted_chars > 0;
            if message.omitted_chars > 0 && !clipped {
                text.push_str("… [elided]");
            }
            json!({
                "kind":"message", "role":message.speaker.label(), "text":text,
                "elided":elided, "omitted_chars":message.omitted_chars,
                "rendered":format!("{} · {}\n{text}", timestamp.as_deref().unwrap_or("unknown time"), message.speaker.label())
            })
        }
        Body::Tool(tool) => {
            let name = label(&tool.name);
            let input = label(&tool.input);
            let result = tool.result.as_ref().map(|result| {
                let (text, elided) = bounded(&result.text, CONTENT_CHARS);
                json!({"text":text,"error":result.error,"elided":elided})
            });
            let action = ToolAction {
                name: name.clone(),
                input: input.clone(),
                result: result.as_ref().map(|result| ToolResult {
                    text: result["text"].as_str().unwrap().into(),
                    error: result["error"].as_bool().unwrap(),
                }),
            };
            json!({
                "kind":"tool", "name":name,"input":input,"result":result,
                "rendered":exchange::fit(&exchange::tool_line(&action), LABEL_CHARS)
            })
        }
    };
    row["id"] = json!(source_id(entry));
    row["timestamp"] = json!(timestamp);
    row
}

fn terminal(paths: &RunPaths) -> Result<bool> {
    if paths.read_exit_unchecked()?.is_some() {
        return Ok(true);
    }
    Ok(events::read_recorded(paths)?
        .iter()
        .any(|event| events::is_terminal(&event.kind)))
}

/// Print a snapshot or incrementally follow a run without claiming or collecting it.
pub fn run(
    store: &RunStore,
    handle: &str,
    json_output: bool,
    follow: bool,
    tail: usize,
    out: &mut impl Write,
) -> Result<i32> {
    run_inner(store, handle, json_output, follow, tail, out)
        .map_err(|error| anyhow::anyhow!("{}", label(&format!("{error:#}"))))
}

fn run_inner(
    store: &RunStore,
    handle: &str,
    json_output: bool,
    follow: bool,
    tail: usize,
    out: &mut impl Write,
) -> Result<i32> {
    anyhow::ensure!(
        (1..=2000).contains(&tail),
        "tail must be between 1 and 2000"
    );
    let paths = store.paths(handle)?;
    let meta = paths.read_meta()?;
    let stores = Stores::from_env();
    let limits = Limits {
        tail,
        message_chars: CONTENT_CHARS,
    };
    let monitor = follow
        .then(|| {
            EventMonitor::new(&store.runs_dir()).and_then(|monitor| {
                monitor.watch(&paths.dir)?;
                Ok(monitor)
            })
        })
        .and_then(Result::ok);
    let mut cursor = RunCursor::default();
    let mut fallback = false;
    let mut previous_entries = BTreeMap::new();
    let mut previous_metadata = None;
    let mut previous_notes = Vec::new();
    let mut previous_absence = None;
    let mut available = false;
    let mut estimated = None;
    loop {
        // Subscribe first, then observe terminal before reading. A newly published
        // exit requires another read so its final source span is drained.
        let ended = terminal(&paths)?;
        let mut read = if follow && !fallback {
            stores.read_updates(&paths, limits, &mut cursor)
        } else {
            stores.read_run(&paths, limits)
        };
        if read
            .as_ref()
            .is_err_and(exchange::is_incremental_unsupported)
        {
            fallback = true;
            read = stores.read_run(&paths, limits);
        }
        let availability;
        let mut entries = Vec::new();
        let mut notes = Vec::new();
        let mut absence = None;
        match read {
            Ok(exchange) => {
                available = true;
                estimated = Some(exchange.estimated);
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
                            .map(|(kind, count)| format!("{count} {}", label(kind)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                notes.extend(exchange.notes.iter().map(|note| label(note)));
                entries = exchange.entries;
            }
            Err(error) if exchange::is_pending(&error) || exchange::is_not_found(&error) => {
                availability = if available {
                    "available"
                } else if ended {
                    "absent"
                } else {
                    "pending"
                };
                if !available {
                    let reason = label(&error.to_string());
                    absence = Some(json!({"kind":"absence","reason":reason,"rendered":reason}));
                }
            }
            Err(error) => {
                availability = "failed";
                let reason = label(&format!("{error:#}"));
                absence = Some(
                    json!({"kind":"absence","reason":reason,"rendered":format!("exchange unavailable: {reason}")}),
                );
            }
        }
        let metadata = json!({
            "kind":"metadata", "backend":label(&meta.backend),"availability":availability,
            "estimated":estimated, "terminal":ended, "tail":tail,
            "reader":if !follow { "snapshot" } else if fallback { "snapshot-fallback" } else { "incremental" },
            "rendered":format!("exchange · {} · {availability}{}", label(&meta.backend), if estimated == Some(true) { " · estimated attribution" } else { "" })
        });
        if previous_metadata.as_ref() != Some(&metadata) {
            emit(out, json_output, handle, metadata.clone())?;
            previous_metadata = Some(metadata);
        }
        if let Some(absence) = &absence {
            if previous_absence.as_ref() != Some(absence) {
                emit(out, json_output, handle, absence.clone())?;
            }
        }
        previous_absence = absence;
        for note in &notes {
            if !previous_notes.contains(note) {
                let text = label(note);
                emit(
                    out,
                    json_output,
                    handle,
                    json!({"kind":"note","text":text,"rendered":text}),
                )?;
            }
        }
        previous_notes = notes;
        let mut current_entries = BTreeMap::new();
        for entry in entries {
            if !fallback || previous_entries.get(&entry.id) != Some(&entry) {
                emit(out, json_output, handle, entry_record(&entry))?;
            }
            if fallback {
                current_entries.insert(entry.id.clone(), entry);
            }
        }
        previous_entries = current_entries;
        if !follow || ended || availability == "failed" {
            return Ok(i32::from(availability == "failed"));
        }
        if let Some(monitor) = &monitor {
            monitor.wait_until(Some(Instant::now() + INTERVAL))?;
        } else {
            std::thread::sleep(INTERVAL);
        }
    }
}
