//! A delegated agent's exchange: what it was asked, what it said while it
//! worked, and the tools it ran, read from its backend session through tapes.
//!
//! A run's `meta.json` names its backend and session id; tapes owns the
//! recordings of every harness and normalizes them into turns. This module
//! reduces those turns to what a person watching the run wants to see:
//! operator and assistant messages, and tool calls paired with their
//! results. Rendering is plain text so any surface can show the same
//! exchange.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use agent_tapes_core::backend::{self, Backend};
use agent_tapes_core::event::{EventKind, ToolEvent};
use agent_tapes_core::model::{Role, Transcript, Turn, TurnKind};
use agent_tapes_core::{ResolveError, Selection};
use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Local, Utc};
use serde_json::Value;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// How much of a session one read takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Turns read from the end of the session.
    pub tail: usize,
    /// Characters kept of each message; the rest is counted.
    pub message_chars: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            tail: 200,
            message_chars: 2000,
        }
    }
}

/// The session stores an exchange is read from.
pub struct Stores {
    backends: Vec<Box<dyn Backend>>,
}

impl Stores {
    /// Every harness store tapes discovers from the environment.
    pub fn from_env() -> Self {
        Self {
            backends: backend::backends(),
        }
    }

    /// One file-backed store: Claude's `projects` directory, or the
    /// `sessions` directory of Codex or Pi.
    pub fn rooted(harness: &str, root: impl Into<PathBuf>) -> Result<Self> {
        let backend: Box<dyn Backend> = match harness {
            "claude" => Box::new(backend::claude::ClaudeBackend::new(root)),
            "codex" => Box::new(backend::codex::CodexBackend::new(root)),
            "pi" => Box::new(backend::pi::PiBackend::new(root)),
            other => bail!("{other} has no file-backed session store"),
        };
        Ok(Self {
            backends: vec![backend],
        })
    }

    /// Read the exchange of `session` as recorded by `harness`.
    pub fn read(&self, harness: &str, session: &str, limits: Limits) -> Result<Exchange> {
        let index = self
            .backends
            .iter()
            .position(|backend| backend.harness() == harness)
            .ok_or_else(|| anyhow!("no {harness} session store is available"))?;
        let transcript = agent_tapes_core::show_with_backends(
            &self.backends[index..=index],
            Selection::Id(session),
            limits.tail,
        )?;
        Ok(Exchange::from_transcript(transcript, limits))
    }
}

/// Whether a read failed because the store holds no such session, which for
/// a run that has just started means its agent has not written yet.
pub fn is_not_found(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ResolveError>(),
        Some(ResolveError::NotFound { .. })
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct Exchange {
    pub harness: String,
    pub session: String,
    pub model: Option<String>,
    pub entries: Vec<Entry>,
    /// Turns recorded before the window this read covered.
    pub earlier: usize,
    /// Turns inside the window the exchange leaves out, counted by kind.
    pub omitted: BTreeMap<String, usize>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub ts: Option<DateTime<Utc>>,
    pub body: Body,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Message(Message),
    Tool(ToolAction),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub speaker: Speaker,
    pub text: String,
    /// Characters cut from the end of `text` by the read's limit.
    pub omitted_chars: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Speaker {
    Operator,
    Assistant,
}

impl Speaker {
    pub fn label(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Assistant => "assistant",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolAction {
    pub name: String,
    /// The call's arguments reduced to one line.
    pub input: String,
    /// Absent while the call is unanswered.
    pub result: Option<ToolResult>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolResult {
    pub text: String,
    pub error: bool,
}

impl Exchange {
    fn from_transcript(transcript: Transcript, limits: Limits) -> Self {
        let Transcript {
            session,
            turns,
            truncation,
            notes,
            ..
        } = transcript;
        let mut exchange = Self {
            harness: session.harness().to_owned(),
            session: session.id.clone(),
            model: session.model.as_ref().map(|model| model.identity()),
            entries: Vec::new(),
            earlier: truncation.window.map_or(0, |window| window.omitted),
            omitted: BTreeMap::new(),
            notes,
        };
        let mut pending: HashMap<String, usize> = HashMap::new();
        for turn in &turns {
            exchange.admit(turn, limits, &mut pending);
        }
        exchange
    }

    fn admit(&mut self, turn: &Turn, limits: Limits, pending: &mut HashMap<String, usize>) {
        let speaker = match (&turn.role, turn.kind) {
            (Role::Tool, _) | (_, TurnKind::Tool) => {
                self.admit_tool(turn, pending);
                return;
            }
            (Role::User, TurnKind::Operator | TurnKind::Unknown) => Speaker::Operator,
            (Role::Assistant, _) => Speaker::Assistant,
            _ => {
                *self
                    .omitted
                    .entry(turn.kind.label().to_owned())
                    .or_default() += 1;
                return;
            }
        };
        let text = turn.text.trim();
        if text.is_empty() {
            return;
        }
        let total = text.chars().count();
        let kept: String = text.chars().take(limits.message_chars).collect();
        self.entries.push(Entry {
            ts: turn.ts,
            body: Body::Message(Message {
                speaker,
                text: kept,
                omitted_chars: total.saturating_sub(limits.message_chars),
            }),
        });
    }

    fn admit_tool(&mut self, turn: &Turn, pending: &mut HashMap<String, usize>) {
        let event = match &turn.tool {
            Some(event) => tool_from_event(event),
            None => tool_from_text(&turn.text),
        };
        match event {
            ToolRecord::Call { id, name, input } => {
                if let Some(id) = id {
                    pending.insert(id, self.entries.len());
                }
                self.entries.push(Entry {
                    ts: turn.ts,
                    body: Body::Tool(ToolAction {
                        name,
                        input,
                        result: None,
                    }),
                });
            }
            ToolRecord::Result { id, result } => {
                let call = id.and_then(|id| pending.remove(&id));
                match call.and_then(|index| self.entries.get_mut(index)) {
                    Some(Entry {
                        body: Body::Tool(action),
                        ..
                    }) => action.result = Some(result),
                    _ => self.entries.push(Entry {
                        ts: turn.ts,
                        body: Body::Tool(ToolAction {
                            name: "result".into(),
                            input: String::new(),
                            result: Some(result),
                        }),
                    }),
                }
            }
        }
    }

    /// The newest entry, as one line.
    pub fn latest(&self, width: usize) -> Option<String> {
        let entry = self.entries.last()?;
        Some(match &entry.body {
            Body::Message(message) => fit(
                &format!("{}: {}", message.speaker.label(), collapse(&message.text)),
                width,
            ),
            Body::Tool(action) => fit(&tool_line(action), width),
        })
    }
}

enum ToolRecord {
    Call {
        id: Option<String>,
        name: String,
        input: String,
    },
    Result {
        id: Option<String>,
        result: ToolResult,
    },
}

fn tool_from_event(event: &ToolEvent) -> ToolRecord {
    match event.kind {
        EventKind::ToolCall => ToolRecord::Call {
            id: event.call_id.clone(),
            name: event.name.clone().unwrap_or_else(|| event.subtype.clone()),
            input: event
                .arguments
                .as_ref()
                .map_or_else(String::new, |arguments| summarize_input(&arguments.preview)),
        },
        EventKind::ToolResult => ToolRecord::Result {
            id: event.call_id.clone(),
            result: ToolResult {
                text: event
                    .output
                    .as_ref()
                    .map_or_else(String::new, |output| plain_output(&output.preview)),
                error: event.status.as_deref() == Some("error"),
            },
        },
    }
}

/// A tool turn whose reader attached no event keeps the harness envelope as
/// its text: Claude's `tool_use`/`tool_result`, Codex's `function_call`
/// family, and Pi's `toolCall`/`toolResult` are read from there.
fn tool_from_text(text: &str) -> ToolRecord {
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return ToolRecord::Call {
            id: None,
            name: "tool".into(),
            input: collapse(text),
        };
    };
    let string = |keys: &[&str]| {
        keys.iter()
            .find_map(|key| value.get(*key))
            .filter(|found| !found.is_null())
    };
    let kind = value["type"].as_str().unwrap_or_default();
    let is_result = matches!(kind, "tool_result" | "function_call_output" | "toolResult")
        || value.get("output").is_some()
        || value.get("tool_use_id").is_some();
    if is_result {
        let output = string(&["content", "output", "result"])
            .map(|found| {
                found
                    .as_str()
                    .map_or_else(|| found.to_string(), str::to_owned)
            })
            .unwrap_or_default();
        ToolRecord::Result {
            id: string(&["tool_use_id", "call_id", "toolCallId", "id"])
                .and_then(Value::as_str)
                .map(str::to_owned),
            result: ToolResult {
                text: plain_output(&output),
                error: value["is_error"].as_bool() == Some(true)
                    || value["isError"].as_bool() == Some(true),
            },
        }
    } else {
        let input = string(&["input", "arguments", "args"])
            .map(|found| {
                found
                    .as_str()
                    .map_or_else(|| found.to_string(), str::to_owned)
            })
            .unwrap_or_default();
        ToolRecord::Call {
            id: string(&["call_id", "id"])
                .and_then(Value::as_str)
                .map(str::to_owned),
            name: value["name"]
                .as_str()
                .unwrap_or(if kind.is_empty() { "tool" } else { kind })
                .to_owned(),
            input: summarize_input(&input),
        }
    }
}

/// The argument a person would name the call by, when the arguments carry a
/// recognizable one; otherwise the arguments on one line.
fn summarize_input(arguments: &str) -> String {
    const NAMED: [&str; 10] = [
        "command",
        "cmd",
        "file_path",
        "path",
        "pattern",
        "query",
        "url",
        "description",
        "prompt",
        "message",
    ];
    match serde_json::from_str::<Value>(arguments) {
        Ok(Value::Object(map)) => NAMED
            .iter()
            .find_map(|key| map.get(*key).and_then(Value::as_str))
            .map(collapse)
            .unwrap_or_else(|| collapse(&Value::Object(map).to_string())),
        Ok(Value::String(text)) => collapse(&text),
        Ok(other) => collapse(&other.to_string()),
        Err(_) => collapse(arguments),
    }
}

/// Tool output as text: a Claude result carries its text in a list of
/// content blocks, which reads as the blocks' text joined.
fn plain_output(output: &str) -> String {
    if let Ok(Value::Array(blocks)) = serde_json::from_str::<Value>(output) {
        let texts: Vec<&str> = blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect();
        if !texts.is_empty() {
            return texts.join("\n");
        }
    }
    output.to_owned()
}

/// Terminal-safe run text. Newlines are retained, tabs expand to four-cell
/// stops, and control characters (including ESC and C1) become visible text.
/// Surfaces apply their own terminal styling only after this boundary.
pub fn sanitize(text: &str) -> String {
    let mut out = String::new();
    let mut column = 0;
    for ch in text.chars() {
        match ch {
            '\n' => {
                out.push(ch);
                column = 0;
            }
            '\t' => {
                let spaces = 4 - column % 4;
                out.push_str(&" ".repeat(spaces));
                column += spaces;
            }
            '\x00'..='\x1f' => {
                out.push(char::from_u32(0x2400 + ch as u32).unwrap());
                column += 1;
            }
            '\x7f' => {
                out.push('␡');
                column += 1;
            }
            _ if ch.is_control()
                || matches!(ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                let visible = format!("\\u{{{:04x}}}", ch as u32);
                column += visible.len();
                out.push_str(&visible);
            }
            _ => {
                out.push(ch);
                column += unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            }
        }
    }
    out
}

/// Terminal-safe whitespace runs as single spaces, on one line.
pub fn collapse(text: &str) -> String {
    sanitize(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Display cells occupied by plain text.
pub fn cells(text: &str) -> usize {
    UnicodeWidthStr::width(text)
}

/// `text` cut to `width` cells at a grapheme boundary, with an ellipsis when
/// it was longer. Run-controlled text is sanitized before measuring it.
pub fn fit(text: &str, width: usize) -> String {
    let text = sanitize(text).replace('\n', " ");
    if cells(&text) <= width {
        return text;
    }
    let mut kept = String::new();
    let mut used = 0;
    for grapheme in text.graphemes(true) {
        let size = cells(grapheme);
        if used + size > width.saturating_sub(1) {
            break;
        }
        kept.push_str(grapheme);
        used += size;
    }
    if width > 0 {
        kept.push('…');
    }
    kept
}

fn tool_line(action: &ToolAction) -> String {
    let mut line = format!("⚙ {}", action.name);
    if !action.input.is_empty() {
        line.push(' ');
        line.push_str(&action.input);
    }
    match &action.result {
        None => line.push_str(" …"),
        Some(result) => {
            let first = result
                .text
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or_default();
            let mark = if result.error { "✗" } else { "→" };
            line.push_str(&format!(" {mark} {}", collapse(first)));
            let lines = result
                .text
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
            if lines > 1 {
                line.push_str(&format!(" (+{} lines)", lines - 1));
            }
        }
    }
    line.trim_end().to_owned()
}

/// What a rendered line is, so a surface can style it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineKind {
    /// A message header: the speaker and the time.
    Speaker(Speaker),
    /// Message text, wrapped.
    Text,
    Tool,
    /// A pending tool call.
    ToolPending,
    ToolError,
    Note,
    Blank,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub kind: LineKind,
    pub text: String,
}

const INDENT: &str = "  ";

/// The exchange as lines at most `width` columns wide. Messages open with a
/// speaker header and wrap under a two-column indent; tool actions take one
/// line each; the read's bounds and omissions read as notes.
pub fn lines(exchange: &Exchange, width: usize) -> Vec<Line> {
    let indent = " ".repeat(width.min(INDENT.len()));
    let mut lines = Vec::new();
    let note = |lines: &mut Vec<Line>, text: String| {
        lines.push(Line {
            kind: LineKind::Note,
            text: fit(&text, width),
        })
    };
    if exchange.earlier > 0 {
        note(
            &mut lines,
            format!("… {} earlier turns not shown", exchange.earlier),
        );
    }
    if !exchange.omitted.is_empty() {
        let kinds: Vec<String> = exchange
            .omitted
            .iter()
            .map(|(kind, count)| format!("{count} {kind}"))
            .collect();
        note(&mut lines, format!("({} turns folded)", kinds.join(", ")));
    }
    for (index, entry) in exchange.entries.iter().enumerate() {
        match &entry.body {
            Body::Message(message) => {
                if index > 0 {
                    lines.push(Line {
                        kind: LineKind::Blank,
                        text: String::new(),
                    });
                }
                let mut header = message.speaker.label().to_owned();
                if let Some(ts) = entry.ts {
                    header.push_str(&format!(
                        "  {}",
                        ts.with_timezone(&Local).format("%H:%M:%S")
                    ));
                }
                lines.push(Line {
                    kind: LineKind::Speaker(message.speaker),
                    text: fit(&header, width),
                });
                for wrapped in wrap(&message.text, width.saturating_sub(indent.len())) {
                    lines.push(Line {
                        kind: LineKind::Text,
                        text: format!("{indent}{wrapped}"),
                    });
                }
                if message.omitted_chars > 0 {
                    note(
                        &mut lines,
                        format!("{INDENT}(+{} characters)", message.omitted_chars),
                    );
                }
            }
            Body::Tool(action) => lines.push(Line {
                kind: match &action.result {
                    None => LineKind::ToolPending,
                    Some(result) if result.error => LineKind::ToolError,
                    Some(_) => LineKind::Tool,
                },
                text: fit(&format!("{INDENT}{}", tool_line(action)), width),
            }),
        }
    }
    for text in &exchange.notes {
        note(&mut lines, format!("note: {}", collapse(text)));
    }
    lines
}

/// Word-wrap `text` to `width` columns, keeping its own line breaks and
/// splitting a word longer than a line.
pub fn wrap(text: &str, width: usize) -> Vec<String> {
    let text = sanitize(text);
    if width == 0 {
        return vec![String::new()];
    }
    let mut lines = Vec::new();
    for paragraph in text.split('\n') {
        let mut line = String::new();
        for word in paragraph.split(' ') {
            if !line.is_empty() && cells(&line) + 1 + cells(word) > width {
                lines.push(std::mem::take(&mut line));
            }
            if !line.is_empty() {
                line.push(' ');
            }
            for grapheme in word.graphemes(true) {
                let size = cells(grapheme);
                if cells(&line) + size > width && !line.is_empty() {
                    lines.push(std::mem::take(&mut line));
                }
                if size > width {
                    line.push('�');
                } else {
                    line.push_str(grapheme);
                }
            }
        }
        lines.push(line);
    }
    if lines.is_empty() {
        lines.push(String::new());
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_breaks_on_words_and_splits_long_ones() {
        assert_eq!(
            wrap("the quick brown fox jumps", 10),
            vec!["the quick", "brown fox", "jumps"]
        );
        assert_eq!(wrap("abcdefghijkl", 5), vec!["abcde", "fghij", "kl"]);
        assert_eq!(wrap("a\n\nb", 10), vec!["a", "", "b"]);
        assert_eq!(wrap("", 10), vec![""]);
    }

    #[test]
    fn input_summary_prefers_the_named_argument() {
        assert_eq!(
            summarize_input(r#"{"command":"cargo  test\n--all","timeout":5}"#),
            "cargo test --all"
        );
        assert_eq!(summarize_input(r#"{"path":"fixture"}"#), "fixture");
        assert_eq!(summarize_input(r#"{"x":1}"#), r#"{"x":1}"#);
        assert_eq!(summarize_input("plain  text"), "plain text");
    }

    #[test]
    fn tool_envelopes_read_from_text() {
        let call = tool_from_text(
            r#"{"id":"tool-1","input":{"path":"fixture"},"name":"fixture_tool","type":"tool_use"}"#,
        );
        match call {
            ToolRecord::Call { id, name, input } => {
                assert_eq!(id.as_deref(), Some("tool-1"));
                assert_eq!(name, "fixture_tool");
                assert_eq!(input, "fixture");
            }
            ToolRecord::Result { .. } => panic!("a tool_use is a call"),
        }
        let result = tool_from_text(
            r#"{"content":[{"type":"text","text":"Tool complete."}],"tool_use_id":"tool-1","type":"tool_result"}"#,
        );
        match result {
            ToolRecord::Result { id, result } => {
                assert_eq!(id.as_deref(), Some("tool-1"));
                assert_eq!(result.text, "Tool complete.");
                assert!(!result.error);
            }
            ToolRecord::Call { .. } => panic!("a tool_result is a result"),
        }
    }

    #[test]
    fn tool_lines_pair_calls_with_results() {
        let done = ToolAction {
            name: "Bash".into(),
            input: "cargo test".into(),
            result: Some(ToolResult {
                text: "running 3 tests\nok\n".into(),
                error: false,
            }),
        };
        assert_eq!(
            tool_line(&done),
            "⚙ Bash cargo test → running 3 tests (+1 lines)"
        );
        let pending = ToolAction {
            name: "Read".into(),
            input: "src/main.rs".into(),
            result: None,
        };
        assert_eq!(tool_line(&pending), "⚙ Read src/main.rs …");
    }
}
