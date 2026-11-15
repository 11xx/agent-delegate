//! `agent-delegate exchange`: a run's timeline, paged, as terminal text, as
//! `agent-delegate-exchange/1` rows, or as `agent-delegate-timeline/1` pages.
//!
//! Prose by default; `--tools` adds reasoning, tool calls and tool results.
//! Text is complete: content is made safe for a terminal, never clipped.
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::Write;
use std::time::Duration;

use crate::exchange::{self, Stores};
use crate::timeline::{self, Item, Mark, Page, Timeline, Unreadable, View};
use crate::{RunPaths, RunStore};

pub const SCHEMA: &str = "agent-delegate-exchange/1";
const LABEL_CHARS: usize = 240;
const INTERVAL: Duration = Duration::from_millis(250);

/// How `exchange` renders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Terminal text.
    Text,
    /// `agent-delegate-exchange/1` JSON lines.
    Rows,
    /// One `agent-delegate-timeline/1` object per page.
    Page,
}

/// Where the page starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum From {
    /// The newest page.
    Newest,
    /// The page that ends at this position.
    Before(Mark),
    /// The page that starts at this position.
    After(Mark),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub format: Format,
    pub view: View,
    pub items: usize,
    pub from: From,
    pub follow: bool,
}

/// A short, terminal-safe, one-line label.
pub(crate) fn label(text: &str) -> String {
    let safe = exchange::collapse(text);
    let mut chars = safe.chars();
    let mut text: String = chars.by_ref().take(LABEL_CHARS).collect();
    if chars.next().is_some() {
        text.push('…');
    }
    text
}

// FNV-1a gives a page-independent opaque source identity without a path.
fn source_id(key: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in key.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
    }
    format!("source:{hash:016x}")
}

/// The role a prose item is shown under.
fn role(item: &Item) -> &str {
    match item.kind.as_str() {
        "user" => "operator",
        "assistant" => "assistant",
        "reasoning" => "reasoning",
        "tool-call" => "tool call",
        "tool-result" => "tool result",
        other => other,
    }
}

fn timestamp(item: &Item) -> Option<String> {
    item.ts.map(|ts| ts.to_rfc3339())
}

fn tool_name(item: &Item) -> String {
    item.tool
        .as_ref()
        .and_then(|tool| tool.name.clone())
        .unwrap_or_else(|| "tool".to_owned())
}

/// Terminal text of items, naming each tool result after its call.
#[derive(Default)]
pub(crate) struct Text {
    names: BTreeMap<String, String>,
}

impl Text {
    pub(crate) fn render(&mut self, item: &Item) -> String {
        let named = item.tool.as_ref().and_then(|tool| tool.name.clone());
        match (&item.call_id, named) {
            (Some(call), Some(name)) if item.kind == "tool-call" => {
                self.names.insert(call.clone(), name);
                render(item, None)
            }
            (Some(call), None) => render(item, self.names.get(call).map(String::as_str)),
            _ => render(item, None),
        }
    }
}

/// An item as terminal text: a header line, then its complete content. A
/// tool result whose record does not name its tool takes `call_name`.
fn render(item: &Item, call_name: Option<&str>) -> String {
    let when = timestamp(item).unwrap_or_else(|| "unknown time".to_owned());
    let (header, body) = match item.kind.as_str() {
        "tool-call" => (
            format!("{when} · tool call · {}", label(&tool_name(item))),
            item.tool
                .as_ref()
                .and_then(|tool| tool.arguments_text())
                .unwrap_or_default(),
        ),
        "tool-result" => {
            let failed = item.tool.as_ref().is_some_and(|tool| tool.failed());
            (
                format!(
                    "{when} · tool result · {}{}",
                    label(
                        call_name
                            .map_or_else(|| tool_name(item), str::to_owned)
                            .as_str()
                    ),
                    if failed { " · failed" } else { "" }
                ),
                item.tool
                    .as_ref()
                    .and_then(|tool| tool.output_text())
                    .unwrap_or_default(),
            )
        }
        _ => (format!("{when} · {}", role(item)), item.text.clone()),
    };
    format!("{header}\n{}", exchange::sanitize(&body))
}

/// Rows of the `agent-delegate-exchange/1` rendering, with tool results
/// completing the row of their call.
#[derive(Default)]
struct Rows {
    calls: BTreeMap<String, Value>,
}

impl Rows {
    fn row(&mut self, item: &Item) -> Option<Value> {
        let ts = timestamp(item);
        let mut row = match item.kind.as_str() {
            "user" | "assistant" | "reasoning" => {
                let text = exchange::sanitize(&item.text);
                let speaker = if item.kind == "user" {
                    "operator"
                } else {
                    "assistant"
                };
                json!({
                    "kind": if item.kind == "reasoning" { "thought" } else { "message" },
                    "id": source_id(item.id.as_str()),
                    "role": speaker, "text": text, "elided": false, "omitted_chars": 0,
                    "rendered": format!("{} · {}\n{text}", ts.as_deref().unwrap_or("unknown time"), role(item)),
                })
            }
            "tool-call" | "tool-result" => {
                let key = item
                    .call_id
                    .clone()
                    .unwrap_or_else(|| item.id.as_str().to_owned());
                let tool = item.tool.as_ref();
                let mut row = self.calls.get(&key).cloned().unwrap_or_else(|| {
                    json!({
                        "kind": "tool", "id": source_id(&key), "name": label(&tool_name(item)),
                        "input": "", "arguments": null, "result": null,
                    })
                });
                if item.kind == "tool-call" {
                    let arguments = tool.and_then(|tool| tool.arguments.clone()).map(safe_value);
                    row["name"] = json!(label(&tool_name(item)));
                    row["input"] = json!(label(
                        &tool
                            .and_then(|tool| tool.arguments_text())
                            .unwrap_or_default()
                    ));
                    row["arguments"] = arguments.unwrap_or(Value::Null);
                } else {
                    row["result"] = json!({
                        "text": exchange::sanitize(&tool.and_then(|tool| tool.output_text()).unwrap_or_default()),
                        "error": tool.is_some_and(|tool| tool.failed()),
                        "elided": false,
                    });
                }
                let rendered = match row["result"]["text"].as_str() {
                    Some(text) => format!(
                        "tool · {} {}\n{text}",
                        row["name"].as_str().unwrap_or_default(),
                        row["input"].as_str().unwrap_or_default()
                    ),
                    None => format!(
                        "tool · {} {}",
                        row["name"].as_str().unwrap_or_default(),
                        row["input"].as_str().unwrap_or_default()
                    ),
                };
                row["rendered"] = json!(rendered);
                self.calls.insert(key, row.clone());
                row
            }
            _ => return None,
        };
        row["timestamp"] = json!(ts);
        Some(row)
    }
}

/// `value` with every string made safe for a terminal, its structure kept.
fn safe_value(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(exchange::sanitize(&text)),
        Value::Array(values) => Value::Array(values.into_iter().map(safe_value).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (exchange::sanitize(&key), safe_value(value)))
                .collect(),
        ),
        other => other,
    }
}

/// What the rendering says about the timeline before its items.
struct Header<'a> {
    backend: &'a str,
    admission: Option<&'a crate::admission::Entry>,
    view: View,
    scope: Option<timeline::Scope>,
    unreadable: Option<&'a Unreadable>,
    notes: &'a [String],
    page: Option<&'a Page>,
    terminal: bool,
    items: usize,
    reader: &'a str,
}

impl Header<'_> {
    fn availability(&self) -> &'static str {
        match self.unreadable {
            None => "available",
            Some(Unreadable::Pending { .. }) => "pending",
            Some(Unreadable::Missing { .. }) => "absent",
            Some(_) => "failed",
        }
    }

    fn rows(&self) -> Vec<Value> {
        let availability = self.availability();
        let mut rows = vec![json!({
            "kind": "metadata", "backend": label(self.backend), "availability": availability,
            "estimated": self.scope.map(|scope| scope == timeline::Scope::Estimated),
            "scope": self.scope.map(timeline::Scope::label),
            "view": self.view.label(), "terminal": self.terminal, "tail": self.items,
            "message_chars": null, "message_tail": false, "earlier": null,
            "more_before": self.page.map(|page| page.more_before),
            "start": self.page.map(|page| page.start.as_str()),
            "end": self.page.map(|page| page.end.as_str()),
            "reader": self.reader,
            "rendered": format!("exchange · {} · {availability}{}", label(self.backend),
                if self.scope == Some(timeline::Scope::Estimated) { " · estimated attribution" } else { "" }),
        })];
        if let Some(entry) = self.admission {
            rows[0]["admission"] = safe_value(json!(entry));
            rows[0]["rendered"] = json!(format!(
                "{} · queued: {}",
                rows[0]["rendered"].as_str().unwrap_or_default(),
                label(&entry.reason)
            ));
        }
        if let Some(unreadable) = self.unreadable {
            let reason = label(&unreadable.to_string());
            rows.push(json!({"kind":"absence","state":unreadable.state(),"reason":reason,"rendered":reason}));
        }
        for note in self.notes {
            let text = label(note);
            rows.push(json!({"kind":"note","text":text,"rendered":text}));
        }
        rows
    }
}

fn emit_row(out: &mut impl Write, handle: &str, mut row: Value) -> Result<()> {
    row["schema"] = json!(SCHEMA);
    row["handle"] = json!(label(handle));
    writeln!(out, "{row}")?;
    out.flush()?;
    Ok(())
}

fn page_object(
    handle: &str,
    timeline: Option<&Timeline>,
    view: View,
    page: Option<&Page>,
    unreadable: Option<&Unreadable>,
    terminal: bool,
    admission: Option<&crate::admission::Entry>,
) -> Value {
    let mut object = json!({
        "schema": timeline::PAGE_SCHEMA, "handle": handle, "view": view.label(),
        "scope": timeline.map(|timeline| timeline.scope().label()),
        "notes": timeline.map_or(&[][..], Timeline::notes),
        "unreadable": unreadable,
        "terminal": terminal,
        "items": page.map_or(&[][..], |page| &page.items[..]),
        "start": page.map(|page| page.start.as_str()),
        "end": page.map(|page| page.end.as_str()),
        "more_before": page.map(|page| page.more_before),
        "more_after": page.map(|page| page.more_after),
    });
    if let Some(entry) = admission {
        object["admission"] = safe_value(json!(entry));
    }
    object
}

fn ended(paths: &RunPaths) -> Result<bool> {
    if paths.read_exit_unchecked()?.is_some() {
        return Ok(true);
    }
    Ok(crate::events::read_recorded(paths)?
        .iter()
        .any(|event| crate::events::is_terminal(&event.kind)))
}

/// Print a page, or follow, without claiming or collecting the run.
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
        (1..=10_000).contains(&options.items),
        "items must be between 1 and 10000"
    );
    let paths = store.paths(handle)?;
    crate::admission::reconcile_run(&paths)?;
    let meta = paths.read_meta()?;
    let terminal = ended(&paths)?;
    let stores = Stores::from_env();
    let opened = Timeline::run(&stores, &paths, options.view);
    let admission = crate::admission::local(&paths)?
        .filter(|entry| entry.phase == crate::admission::Phase::Queued);
    let (timeline, unreadable) = match opened {
        Ok(timeline) => (Some(timeline), None),
        Err(unreadable) => (None, Some(unreadable)),
    };
    let read = timeline.as_ref().map(|timeline| match &options.from {
        From::Newest => timeline.newest(options.items),
        From::Before(mark) => timeline.before(mark, options.items),
        From::After(mark) => timeline.after(Some(mark), options.items),
    });
    let (page, unreadable) = match read {
        Some(Ok(page)) => (Some(page), unreadable),
        Some(Err(error)) => (None, Some(Unreadable::of(&error))),
        None => (None, unreadable),
    };
    let failed = unreadable.as_ref().is_some_and(|unreadable| {
        !matches!(
            unreadable,
            Unreadable::Pending { .. } | Unreadable::Missing { .. }
        )
    });
    let notes = timeline.as_ref().map_or(&[][..], Timeline::notes).to_vec();
    let mut rows = Rows::default();
    let mut text = Text::default();
    let followed =
        options.follow && !(terminal && page.as_ref().is_some_and(|page| !page.more_after));
    match options.format {
        Format::Page => {
            let object = page_object(
                handle,
                timeline.as_ref(),
                options.view,
                page.as_ref(),
                unreadable.as_ref(),
                terminal && !followed,
                admission.as_ref(),
            );
            writeln!(out, "{object}")?;
        }
        Format::Rows => {
            let header = Header {
                backend: &meta.backend,
                admission: admission.as_ref(),
                view: options.view,
                scope: timeline.as_ref().map(Timeline::scope),
                unreadable: unreadable.as_ref(),
                notes: &notes,
                page: page.as_ref(),
                terminal: terminal && !followed,
                items: options.items,
                reader: if options.follow {
                    "incremental"
                } else {
                    "page"
                },
            };
            for row in header.rows() {
                emit_row(out, handle, row)?;
            }
            for item in page.iter().flat_map(|page| &page.items) {
                if let Some(row) = rows.row(item) {
                    emit_row(out, handle, row)?;
                }
            }
        }
        Format::Text => {
            if let Some(unreadable) = &unreadable {
                writeln!(out, "{}", exchange::sanitize(&unreadable.to_string()))?;
            }
            for note in &notes {
                writeln!(out, "({})", exchange::sanitize(note))?;
            }
            if let Some(page) = &page {
                if page.more_before && !options.follow {
                    writeln!(
                        out,
                        "… earlier items: agent-delegate exchange {handle}{} --before {}\n",
                        if options.view == View::Tools {
                            " --tools"
                        } else {
                            ""
                        },
                        page.start.as_str()
                    )?;
                }
                for item in &page.items {
                    writeln!(out, "{}\n", text.render(item))?;
                }
            }
        }
    }
    out.flush()?;
    if !followed {
        if terminal {
            if let Some(notice) = crate::reroute::abandoned_reroute(&paths) {
                emit_notice(
                    out,
                    options.format,
                    handle,
                    "abandoned-reroute",
                    notice.json(),
                )?;
            }
        }
        return Ok(i32::from(failed));
    }
    if failed {
        return Ok(1);
    }
    follow(
        paths,
        handle,
        &options,
        page.map(|page| page.end),
        &notes,
        unreadable,
        (rows, text),
        out,
    )
}

fn emit_notice(
    out: &mut impl Write,
    format: Format,
    handle: &str,
    kind: &str,
    notice: Value,
) -> Result<()> {
    let mut row = notice;
    row["rendered"] = row["message"].clone();
    row["kind"] = json!(kind);
    match format {
        Format::Text => writeln!(out, "{}", row["rendered"].as_str().unwrap_or_default())?,
        Format::Rows => emit_row(out, handle, row)?,
        Format::Page => writeln!(
            out,
            "{}",
            json!({"schema": timeline::PAGE_SCHEMA, "handle": handle, "notice": row})
        )?,
    }
    out.flush()?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn follow(
    paths: RunPaths,
    handle: &str,
    options: &Options,
    from: Option<Mark>,
    notes: &[String],
    mut unreadable: Option<Unreadable>,
    (mut rows, mut text): (Rows, Text),
    out: &mut impl Write,
) -> Result<i32> {
    use crate::subscription::{Item as Observed, Outcome, Subscription};
    let mut subscription_options =
        crate::subscription::Options::timeline(options.view).exit_authoritative();
    if let Some(mark) = from {
        subscription_options = subscription_options.from_mark(mark);
    }
    let meta = paths.read_meta()?;
    let mut subscription =
        Subscription::open(paths, Stores::from_env(), subscription_options, None)?;
    let mut seen_notes: Vec<String> = notes.to_vec();
    let mut batch: Vec<Item> = Vec::new();
    let mut flush = |batch: &mut Vec<Item>,
                     unreadable: Option<&Unreadable>,
                     terminal: bool,
                     out: &mut dyn Write|
     -> Result<()> {
        match options.format {
            Format::Text => {
                for item in batch.iter() {
                    writeln!(out, "{}\n", text.render(item))?;
                }
            }
            Format::Rows => {
                let mut rendered = Vec::new();
                for item in batch.iter() {
                    rendered.extend(rows.row(item));
                }
                if terminal {
                    let header = Header {
                        backend: &meta.backend,
                        admission: None,
                        view: options.view,
                        scope: None,
                        unreadable,
                        notes: &[],
                        page: None,
                        terminal,
                        items: options.items,
                        reader: "incremental",
                    };
                    rendered.extend(header.rows().into_iter().take(1));
                }
                for mut row in rendered {
                    row["schema"] = json!(SCHEMA);
                    row["handle"] = json!(label(handle));
                    writeln!(out, "{row}")?;
                }
            }
            Format::Page => {
                if !batch.is_empty() || terminal {
                    writeln!(
                        out,
                        "{}",
                        json!({
                            "schema": timeline::PAGE_SCHEMA, "handle": handle, "view": options.view.label(),
                            "unreadable": unreadable, "terminal": terminal, "items": batch,
                        })
                    )?;
                }
            }
        }
        out.flush()?;
        batch.clear();
        Ok(())
    };
    loop {
        match subscription.next(INTERVAL) {
            Some(Observed::Timeline(item)) => {
                unreadable = None;
                batch.push(item);
            }
            Some(Observed::Note(note)) => {
                if !seen_notes.contains(&note) {
                    seen_notes.push(note.clone());
                    if options.format == Format::Text {
                        writeln!(out, "({})", exchange::sanitize(&note))?;
                    } else if options.format == Format::Rows {
                        let text = label(&note);
                        emit_row(
                            out,
                            handle,
                            json!({"kind":"note","text":text,"rendered":text}),
                        )?;
                    }
                }
            }
            Some(Observed::Unreadable(state)) => {
                flush(&mut batch, unreadable.as_ref(), false, out)?;
                if unreadable.as_ref() != Some(&state) {
                    match options.format {
                        Format::Text => {
                            writeln!(out, "{}", exchange::sanitize(&state.to_string()))?
                        }
                        Format::Rows => {
                            let reason = label(&state.to_string());
                            emit_row(
                                out,
                                handle,
                                json!({"kind":"absence","state":state.state(),"reason":reason,"rendered":reason}),
                            )?;
                        }
                        Format::Page => {}
                    }
                }
                unreadable = Some(state);
            }
            Some(Observed::Event(_)) | Some(Observed::Forwarded { .. }) => {}
            Some(Observed::Terminal(Outcome::Ended { data, .. })) => {
                let unreadable = unreadable.filter(|_| batch.is_empty());
                flush(&mut batch, unreadable.as_ref(), true, out)?;
                for (field, kind) in [
                    ("abandoned_reroute", "abandoned-reroute"),
                    ("held_reroute", "held-reroute"),
                ] {
                    if data[field].is_object() {
                        emit_notice(out, options.format, handle, kind, data[field].clone())?;
                    }
                }
                return Ok(0);
            }
            Some(Observed::Terminal(Outcome::Failed { reason })) => {
                flush(&mut batch, unreadable.as_ref(), false, out)?;
                return Err(anyhow::anyhow!("{reason}")).context("exchange unavailable");
            }
            None => flush(&mut batch, unreadable.as_ref(), false, out)?,
        }
    }
}
