//! Read-only adapter projection of the shared run exchange.
use anyhow::Result;
use serde_json::{json, Value};
use std::io::Write;
use std::time::Duration;

use crate::events;
use crate::exchange::{self, Body, Entry, ToolAction, ToolResult};
use crate::{RunPaths, RunStore};

pub const SCHEMA: &str = "agent-delegate-exchange/1";
const TOOL_CONTENT_CHARS: usize = 2000;
const LABEL_CHARS: usize = 240;
const INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Options {
    pub json_output: bool,
    pub follow: bool,
    pub tail: usize,
    pub message_chars: usize,
    pub message_tail: bool,
}

fn message_text(text: &str, limit: usize, keep_tail: bool) -> (String, bool) {
    if !keep_tail {
        return bounded(text, limit);
    }
    let safe = exchange::sanitize(text);
    let total = safe.chars().count();
    if total <= limit {
        return (safe, false);
    }
    let tail: String = safe.chars().skip(total - limit).collect();
    (format!("… [earlier text elided]\n{tail}"), true)
}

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

pub(crate) fn label(text: &str) -> String {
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

/// The row of kind `kind` carrying a reroute notice: an abandoned reroute
/// whose interrupt ended the run, or one a continuation's scope holds.
fn notice_row(kind: &str, notice: Value) -> Value {
    let mut row = notice;
    row["rendered"] = row["message"].clone();
    row["kind"] = json!(kind);
    row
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

pub(crate) fn entry_record_with(entry: &Entry, options: Options, full: bool) -> Value {
    let timestamp = entry.ts.map(|ts| ts.to_rfc3339());
    let mut row = match &entry.body {
        Body::Message(message) => {
            let (mut text, clipped) =
                message_text(&message.text, options.message_chars, options.message_tail);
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
                let (text, elided) = bounded(
                    &result.text,
                    if full { usize::MAX } else { TOOL_CONTENT_CHARS },
                );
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
    if full {
        if let Some(details) = &entry.details {
            if details.thought {
                row["kind"] = json!("thought");
            }
            if let Some(arguments) = &details.arguments {
                row["arguments"] = arguments.clone();
            }
            if details.elided {
                row["elided"] = json!(true);
                if row["result"].is_object() {
                    row["result"]["elided"] = json!(true);
                }
            }
        }
    }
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
pub fn run(store: &RunStore, handle: &str, options: Options, out: &mut impl Write) -> Result<i32> {
    if let Ok(paths) = store.paths(handle) {
        crate::hosted::refuse_unwatched(&paths, "exchange")?;
    }
    run_inner(store, handle, options, out)
        .map_err(|error| anyhow::anyhow!("{}", label(&format!("{error:#}"))))
}

fn run_inner(
    store: &RunStore,
    handle: &str,
    options: Options,
    out: &mut impl Write,
) -> Result<i32> {
    anyhow::ensure!(
        (1..=2000).contains(&options.tail),
        "tail must be between 1 and 2000"
    );
    anyhow::ensure!(
        (1..=51200).contains(&options.message_chars),
        "message chars must be between 1 and 51200"
    );
    let paths = store.paths(handle)?;
    paths.read_meta()?;
    if !options.follow {
        let ended = terminal(&paths)?;
        let (rows, status) = crate::subscription::snapshot(&paths, options, ended)?;
        for row in rows {
            emit(out, options.json_output, handle, row)?;
        }
        if ended {
            if let Some(notice) = crate::reroute::abandoned_reroute(&paths) {
                emit(
                    out,
                    options.json_output,
                    handle,
                    notice_row("abandoned-reroute", notice.json()),
                )?;
            }
        }
        return Ok(status);
    }
    use crate::subscription::{Item, Outcome, Subscription};
    let mut subscription = Subscription::open(
        paths,
        exchange::Stores::from_env(),
        crate::subscription::Options::cli_exchange(options),
        None,
    )?;
    let mut exchange_failed = false;
    loop {
        match subscription.next(INTERVAL) {
            Some(Item::Exchange(row)) => {
                if row["kind"] == "metadata" {
                    exchange_failed = row["availability"] == "failed";
                }
                emit(out, options.json_output, handle, row)?;
            }
            Some(Item::Terminal(Outcome::Ended { data, .. })) => {
                for (field, kind) in [
                    ("abandoned_reroute", "abandoned-reroute"),
                    ("held_reroute", "held-reroute"),
                ] {
                    if data[field].is_object() {
                        let row = notice_row(kind, data[field].clone());
                        emit(out, options.json_output, handle, row)?;
                    }
                }
                return Ok(0);
            }
            Some(Item::Terminal(Outcome::Failed { reason })) => {
                if exchange_failed {
                    return Ok(1);
                }
                anyhow::bail!("{reason}");
            }
            _ => {}
        }
    }
}
