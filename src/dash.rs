//! Terminal dashboard over delegated runs.
//!
//! Rows, rendering and key handling are pure; only [`run_interactive`]
//! touches the terminal. The dashboard reads the run event log and the store;
//! between redraws it keeps only the rows it read, re-reading a run when its
//! files change.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::btree_map::{BTreeMap, Entry};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::OnceLock;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crate::events::{self, RunEvent, COLLECT_CONSUMER};
use crate::{RunPaths, RunStore};

/// Finished runs stay listed this long after their terminal event, matching
/// the default `list` window.
const WINDOW: chrono::Duration = chrono::Duration::hours(24);
const DETAIL_EVENTS: usize = 15;
const DETAIL_REPORT_LINES: usize = 40;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    Caller(String),
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Indicator {
    Running,
    Stalled,
    Ready,
    Collected,
    Failed,
    Cancelled,
    Unknown,
}

impl Indicator {
    pub fn glyph(self) -> &'static str {
        match self {
            Self::Running => "▶",
            Self::Stalled => "!",
            Self::Ready => "✓",
            Self::Collected => "·",
            Self::Failed => "✗",
            Self::Cancelled => "⊘",
            Self::Unknown => "?",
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
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub handle: String,
    pub indicator: Indicator,
    pub route: String,
    pub dispatched: Option<DateTime<Utc>>,
    /// Dispatch time while running, terminal time once finished.
    pub since: Option<DateTime<Utc>>,
    pub activity: String,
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

fn route_of(events: &[RunEvent]) -> String {
    let Some(dispatched) = events.iter().find(|event| event.kind == "dispatched") else {
        return "—".into();
    };
    let text = |value: &Value| value.as_str().unwrap_or("?").to_owned();
    let route = &dispatched.data["route"];
    let backend = dispatched.data.get("backend").map_or("?".into(), text);
    format!(
        "{backend} {}#{}",
        text(&route["model"]),
        text(&route["effort"])
    )
}

fn activity_of(events: &[RunEvent]) -> String {
    let Some(activity) = events.iter().rev().find(|event| event.kind == "activity") else {
        return "—".into();
    };
    let kind = activity.data["type"].as_str().unwrap_or("activity");
    match activity.data["tool"].as_str() {
        Some(tool) => format!("{kind} {tool}"),
        None => kind.to_owned(),
    }
}

fn row(paths: &RunPaths) -> Row {
    let unknown = || Row {
        handle: paths.handle.clone(),
        indicator: Indicator::Unknown,
        route: "—".into(),
        dispatched: paths.read_meta().ok().map(|meta| meta.start_timestamp),
        since: None,
        activity: "—".into(),
    };
    let Ok(events) = events::read(paths) else {
        return unknown();
    };
    let dispatched = events.first().map(|event| event.ts);
    let terminal = events.iter().find(|event| events::is_terminal(&event.kind));
    Row {
        handle: paths.handle.clone(),
        indicator: indicator(&events),
        route: route_of(&events),
        dispatched,
        since: terminal.map(|event| event.ts).or(dispatched),
        activity: activity_of(&events),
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

/// One row per run in `scope`, newest dispatch first. Finished runs older
/// than the default listing window are left out.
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
        .filter(|row| {
            matches!(
                row.indicator,
                Indicator::Running | Indicator::Stalled | Indicator::Unknown
            ) || row.since.is_none_or(|since| now - since <= WINDOW)
        })
        .collect();
    rows.sort_by(|a, b| {
        b.dispatched
            .cmp(&a.dispatched)
            .then(b.handle.cmp(&a.handle))
    });
    rows
}

/// The rows of every in-scope run, keyed by handle, so a redraw re-reads
/// only the runs whose files changed.
#[derive(Default)]
struct RowCache {
    rows: BTreeMap<String, Row>,
}

impl RowCache {
    fn load(store: &RunStore, scope: &Scope) -> Self {
        let rows = store
            .list_paths()
            .unwrap_or_default()
            .iter()
            .filter(|paths| in_scope(paths, scope))
            .map(|paths| (paths.handle.clone(), row(paths)))
            .collect();
        Self { rows }
    }

    fn update(&mut self, store: &RunStore, scope: &Scope, handle: &str) {
        match store.paths(handle) {
            Ok(paths) if paths.dir.is_dir() && in_scope(&paths, scope) => {
                self.rows.insert(handle.to_owned(), row(&paths));
            }
            _ => {
                self.rows.remove(handle);
            }
        }
    }

    fn rows(&self) -> Vec<Row> {
        visible(self.rows.values().cloned(), Utc::now())
    }
}

fn age(row: &Row, now: DateTime<Utc>) -> String {
    let Some(since) = row.since else {
        return "—".into();
    };
    let seconds = (now - since).num_seconds().max(0);
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86400 => format!("{}h", seconds / 3600),
        _ => format!("{}d", seconds / 86400),
    }
}

fn truncate_left(text: &str, width: usize) -> String {
    let count = text.chars().count();
    if count <= width {
        return format!("{text:<width$}");
    }
    if width == 0 {
        return String::new();
    }
    let tail: String = text.chars().skip(count - width + 1).collect();
    format!("…{tail}")
}

fn truncate_right(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_owned();
    }
    let mut kept: String = text.chars().take(width.saturating_sub(1)).collect();
    if width > 0 {
        kept.push('…');
    }
    kept
}

/// One plain-text row: `label handle route age activity`, no escapes.
pub fn plain_line(row: &Row, now: DateTime<Utc>) -> String {
    format!(
        "{:<9} {} {} {} {}",
        row.indicator.label(),
        row.handle,
        row.route,
        age(row, now),
        row.activity
    )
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

/// One detail-pane event line. Activity reads as `seq type tool`; other
/// kinds keep their data as compact JSON.
fn event_line(event: &RunEvent) -> String {
    let text = if event.kind == "activity" {
        let kind = event.data["type"].as_str().unwrap_or("activity");
        match event.data["tool"].as_str() {
            Some(tool) => format!("{} {kind} {tool}", event.seq),
            None => format!("{} {kind}", event.seq),
        }
    } else {
        let data = match &event.data {
            Value::Object(map) if map.is_empty() => String::new(),
            Value::Null => String::new(),
            data => data.to_string(),
        };
        format!("{} {} {data}", event.seq, event.kind)
    };
    text.trim_end().to_owned()
}

/// The detail pane for one run: its last events, then its report excerpt.
pub fn detail_lines(paths: &RunPaths) -> Vec<String> {
    let mut lines = vec!["events:".to_owned()];
    match events::read(paths) {
        Ok(events) => {
            let skip = events.len().saturating_sub(DETAIL_EVENTS);
            lines.extend(events[skip..].iter().map(event_line));
        }
        Err(error) => lines.push(format!("unreadable event log: {error:#}")),
    }
    lines.push("report:".to_owned());
    let report = paths
        .read_meta()
        .ok()
        .and_then(|meta| meta.report_path)
        .unwrap_or_else(|| paths.report.clone());
    match std::fs::read_to_string(&report) {
        Ok(text) => lines.extend(text.lines().take(DETAIL_REPORT_LINES).map(str::to_owned)),
        Err(_) => lines.push("(no report)".to_owned()),
    }
    lines
}

const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const REVERSE: &str = "\x1b[7m";
const RESET: &str = "\x1b[0m";

/// Draw the screen as `height` lines at most, each at most `width` columns
/// of text. The selected row carries a `>` marker; ready rows are bold and
/// collected rows dim.
pub fn render(
    rows: &[Row],
    selected: usize,
    detail: Option<&[String]>,
    footer: &str,
    width: usize,
    height: usize,
) -> Vec<String> {
    render_at(rows, selected, detail, footer, width, height, Utc::now())
}

fn render_at(
    rows: &[Row],
    selected: usize,
    detail: Option<&[String]>,
    footer: &str,
    width: usize,
    height: usize,
    now: DateTime<Utc>,
) -> Vec<String> {
    let mut lines = Vec::new();
    let body = height.saturating_sub(1);
    let list_height = match detail {
        Some(_) => (body / 3).max(1).min(rows.len().max(1)),
        None => body,
    };
    let first = selected.saturating_sub(list_height.saturating_sub(1));
    if rows.is_empty() {
        lines.push(truncate_right("no runs", width));
    }
    for (index, row) in rows.iter().enumerate().skip(first).take(list_height) {
        let marker = if index == selected { ">" } else { " " };
        let tail = format!(" {} {:>4} {}", row.route, age(row, now), row.activity);
        let fixed = 4 + tail.chars().count();
        let handle_width = width.saturating_sub(fixed).clamp(8.min(width), 40);
        let text = truncate_right(
            &format!(
                "{marker} {} {}{tail}",
                row.indicator.glyph(),
                truncate_left(&row.handle, handle_width)
            ),
            width,
        );
        let style = match (index == selected, row.indicator) {
            (true, _) => REVERSE,
            (_, Indicator::Ready) => BOLD,
            (_, Indicator::Collected) => DIM,
            _ => "",
        };
        lines.push(if style.is_empty() {
            text
        } else {
            format!("{style}{text}{RESET}")
        });
    }
    if let Some(detail) = detail {
        lines.push("─".repeat(width));
        let room = body.saturating_sub(lines.len());
        lines.extend(
            detail
                .iter()
                .take(room)
                .map(|line| truncate_right(line, width)),
        );
    }
    lines.truncate(body);
    while lines.len() < body {
        lines.push(String::new());
    }
    if height > 0 {
        lines.push(truncate_right(footer, width));
    }
    lines
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Up,
    Down,
    Enter,
    CtrlC,
    Char(char),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Cancel(String),
    Ack(String),
    FollowUp(String),
    Refresh,
    Quit,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DashState {
    pub selected: usize,
    pub detail: bool,
    /// The handle awaiting a cancel confirmation.
    pub confirm: Option<String>,
    pub footer: String,
}

impl DashState {
    /// Apply one key against the current rows and return the effect, if any,
    /// for the caller to perform.
    pub fn handle(&mut self, key: Key, rows: &[Row]) -> Option<Action> {
        if let Some(handle) = self.confirm.take() {
            if key == Key::Char('y') {
                return Some(Action::Cancel(handle));
            }
            self.footer = "cancel aborted".into();
            return None;
        }
        self.selected = self.selected.min(rows.len().saturating_sub(1));
        let current = rows.get(self.selected).map(|row| row.handle.clone());
        match key {
            Key::Char('q') | Key::CtrlC => Some(Action::Quit),
            Key::Char('j') | Key::Down => {
                self.selected = (self.selected + 1).min(rows.len().saturating_sub(1));
                None
            }
            Key::Char('k') | Key::Up => {
                self.selected = self.selected.saturating_sub(1);
                None
            }
            Key::Enter => {
                self.detail = !self.detail;
                None
            }
            Key::Char('r') => Some(Action::Refresh),
            Key::Char('c') => {
                let handle = current?;
                self.footer = format!("cancel {handle}? y/N");
                self.confirm = Some(handle);
                None
            }
            Key::Char('a') => current.map(Action::Ack),
            Key::Char('f') => current.map(Action::FollowUp),
            _ => None,
        }
    }
}

/// Split raw terminal input into keys.
pub fn parse_keys(bytes: &[u8]) -> Vec<Key> {
    let mut keys = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index..] {
            [0x1b, b'[', b'A', ..] => {
                keys.push(Key::Up);
                index += 3;
            }
            [0x1b, b'[', b'B', ..] => {
                keys.push(Key::Down);
                index += 3;
            }
            [b'\r' | b'\n', ..] => {
                keys.push(Key::Enter);
                index += 1;
            }
            [0x03, ..] => {
                keys.push(Key::CtrlC);
                index += 1;
            }
            [byte, ..] if byte.is_ascii() && byte != 0x1b => {
                keys.push(Key::Char(byte as char));
                index += 1;
            }
            _ => index += 1,
        }
    }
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
    out.write_all(b"\x1b[?1049h\x1b[?25l")?;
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

fn cancel(store: &RunStore, handle: &str) -> String {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let command_id = format!("dash-{}-{nonce}", std::process::id());
    match store
        .paths(handle)
        .and_then(|paths| crate::cancel_run(&paths, &command_id, Some("cancelled from dash")))
    {
        Ok(outcome) => match outcome.reason {
            Some(reason) => format!("cancel {handle}: {} ({reason})", outcome.outcome),
            None => format!("cancel {handle}: {}", outcome.outcome),
        },
        Err(error) => format!("cancel {handle} failed: {error:#}"),
    }
}

/// Cancellations in flight, each on its own thread so the grace wait and
/// escalation never block redraws.
#[derive(Default)]
struct Cancels {
    running: BTreeMap<String, JoinHandle<String>>,
}

impl Cancels {
    fn start(&mut self, store: &RunStore, handle: String) -> String {
        let footer = format!("cancelling {handle}…");
        if let Entry::Vacant(entry) = self.running.entry(handle) {
            let store = store.clone();
            let run = entry.key().clone();
            entry.insert(thread::spawn(move || cancel(&store, &run)));
        }
        footer
    }

    /// Take the outcome of every cancellation that has finished.
    fn finished(&mut self) -> Vec<(String, String)> {
        let done: Vec<String> = self
            .running
            .iter()
            .filter(|(_, thread)| thread.is_finished())
            .map(|(handle, _)| handle.clone())
            .collect();
        done.into_iter()
            .filter_map(|handle| {
                let thread = self.running.remove(&handle)?;
                Some((handle.clone(), join_cancel(&handle, thread)))
            })
            .collect()
    }

    fn is_empty(&self) -> bool {
        self.running.is_empty()
    }

    /// Wait for the cancellations still running once the screen is restored.
    /// Writes to a hung-up terminal are dropped rather than fatal.
    fn wait(self) {
        let mut err = std::io::stderr();
        for (handle, thread) in self.running {
            let _ = writeln!(err, "waiting for cancel of {handle}…");
            let _ = writeln!(err, "{}", join_cancel(&handle, thread));
        }
    }
}

fn join_cancel(handle: &str, thread: JoinHandle<String>) -> String {
    thread
        .join()
        .unwrap_or_else(|_| format!("cancel {handle} failed: the cancel thread panicked"))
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

fn follow_up(store: &RunStore, handle: &str) -> Result<String> {
    let directory = store.root().join("dash");
    std::fs::create_dir_all(&directory)?;
    let brief = directory.join(format!("follow-up-{}-{handle}.md", std::process::id()));
    std::fs::write(&brief, "")?;
    let editor = std::env::var("EDITOR")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "vi".into());
    restore_terminal();
    let edited = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("{editor} \"$1\""))
        .arg("sh")
        .arg(&brief)
        .status();
    enter_terminal()?;
    let result = (|| {
        let status = edited.context("start editor")?;
        if !status.success() {
            return Ok(format!("editor exited with {status}; no follow-up"));
        }
        if std::fs::read_to_string(&brief)?.trim().is_empty() {
            return Ok("empty brief; no follow-up".into());
        }
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["resume", handle, "--brief"])
            .arg(&brief)
            .stdin(std::process::Stdio::null())
            .output()
            .context("start resume")?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        Ok(
            match stdout
                .lines()
                .find_map(|line| line.strip_prefix("handle: "))
            {
                Some(child) if output.status.success() => format!("follow-up {child}"),
                _ => format!(
                    "resume failed: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            },
        )
    })();
    let _ = std::fs::remove_file(&brief);
    result
}

fn detail_for(store: &RunStore, rows: &[Row], state: &DashState) -> Option<Vec<String>> {
    let row = rows.get(state.selected).filter(|_| state.detail)?;
    store
        .paths(&row.handle)
        .ok()
        .map(|paths| detail_lines(&paths))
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

fn watch_all(monitor: &events::EventMonitor, store: &RunStore) {
    for paths in store.list_paths().unwrap_or_default() {
        let _ = monitor.watch(&paths.dir);
    }
}

/// Run the interactive dashboard until the operator quits.
pub fn run_interactive(store: &RunStore, scope: &Scope) -> Result<()> {
    let tty = |fd| unsafe { libc::isatty(fd) } == 1;
    if !tty(libc::STDIN_FILENO) || !tty(libc::STDOUT_FILENO) {
        bail!("dash needs an interactive terminal on stdin and stdout; use --once for a snapshot");
    }
    std::fs::create_dir_all(store.runs_dir())?;
    let monitor = events::EventMonitor::new(&store.runs_dir())?;
    watch_all(&monitor, store);
    let signals = SignalPipe::install()?;
    let mut cancels = Cancels::default();
    let result = TerminalGuard::new()
        .and_then(|_guard| dash_loop(store, scope, &monitor, &signals, &mut cancels));
    let signal = match &result {
        Ok(signal) => *signal,
        Err(_) => signals.received(),
    };
    drop(signals);
    cancels.wait();
    if let Some(signal) = signal {
        unsafe { libc::raise(signal) };
    }
    result.map(|_| ())
}

/// Run the dashboard until the operator quits, returning the exit signal
/// that ended it, if any.
fn dash_loop(
    store: &RunStore,
    scope: &Scope,
    monitor: &events::EventMonitor,
    signals: &SignalPipe,
    cancels: &mut Cancels,
) -> Result<Option<libc::c_int>> {
    let mut state = DashState {
        footer: "j/k move  enter detail  c cancel  a collect  f follow-up  r refresh  q quit"
            .into(),
        ..DashState::default()
    };
    let mut cache = RowCache::load(store, scope);
    let mut rows = cache.rows();
    loop {
        for (handle, outcome) in cancels.finished() {
            state.footer = outcome;
            cache.update(store, scope, &handle);
            rows = cache.rows();
        }
        state.selected = state.selected.min(rows.len().saturating_sub(1));
        let detail = detail_for(store, &rows, &state);
        let (width, height) = terminal_size();
        draw(&render(
            &rows,
            state.selected,
            detail.as_deref(),
            &state.footer,
            width,
            height,
        ))?;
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
        let timeout = if cancels.is_empty() { 1000 } else { 100 };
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
                    watch_all(monitor, store);
                    cache = RowCache::load(store, scope);
                } else {
                    for handle in &changes.new_runs {
                        if let Ok(paths) = store.paths(handle) {
                            let _ = monitor.watch(&paths.dir);
                        }
                        cache.update(store, scope, handle);
                    }
                    for directory in &changes.directories {
                        if let Some(handle) = directory.file_name().and_then(|name| name.to_str()) {
                            cache.update(store, scope, handle);
                        }
                    }
                }
            }
        }
        if descriptors[0].revents != 0 {
            let mut buffer = [0u8; 64];
            let size = std::io::stdin().read(&mut buffer)?;
            if size == 0 {
                return Ok(None);
            }
            for key in parse_keys(&buffer[..size]) {
                match state.handle(key, &rows) {
                    Some(Action::Quit) => return Ok(None),
                    Some(Action::Cancel(handle)) => state.footer = cancels.start(store, handle),
                    Some(Action::Ack(handle)) => {
                        state.footer = acknowledge(store, &handle);
                        cache.update(store, scope, &handle);
                    }
                    Some(Action::FollowUp(handle)) => {
                        state.footer = follow_up(store, &handle)
                            .unwrap_or_else(|error| format!("follow-up failed: {error:#}"));
                        print!("\x1b[2J");
                    }
                    Some(Action::Refresh) => cache = RowCache::load(store, scope),
                    None => {}
                }
            }
        }
        rows = cache.rows();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(handle: &str, indicator: Indicator) -> Row {
        let now = Utc::now();
        Row {
            handle: handle.into(),
            indicator,
            route: "claude fixture-model#low".into(),
            dispatched: Some(now),
            since: Some(now - chrono::Duration::seconds(90)),
            activity: "tool-call grep".into(),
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
    fn render_truncates_to_width_60() {
        let long = format!("{}-tail", "x".repeat(80));
        let rows = vec![sample(&long, Indicator::Running)];
        let lines = render(&rows, 0, None, "footer", 60, 5);
        assert_eq!(lines.len(), 5);
        for line in &lines {
            assert!(strip(line).chars().count() <= 60, "{line}");
        }
        let first = strip(&lines[0]);
        assert!(first.contains("…"), "{first}");
        assert!(first.contains("-tail"), "handle keeps its end: {first}");
        assert!(first.contains("1m"), "{first}");
        assert!(first.contains("tool-call grep"), "{first}");
    }

    #[test]
    fn render_marks_the_selected_row() {
        let rows = vec![
            sample("a", Indicator::Ready),
            sample("b", Indicator::Collected),
        ];
        let lines = render(&rows, 1, None, "", 60, 5);
        assert!(strip(&lines[0]).starts_with("  ✓ a"), "{}", lines[0]);
        assert!(strip(&lines[1]).starts_with("> · b"), "{}", lines[1]);
        assert!(lines[0].starts_with(BOLD));
        assert!(lines[1].starts_with(REVERSE));
    }

    #[test]
    fn render_detail_shows_events_then_report() {
        let rows = vec![sample("a", Indicator::Ready)];
        let detail = vec![
            "events:".to_owned(),
            "1 dispatched".to_owned(),
            "2 exited {\"status\":0}".to_owned(),
            "report:".to_owned(),
            "report line one".to_owned(),
        ];
        let lines: Vec<_> = render(&rows, 0, Some(&detail), "", 60, 12)
            .iter()
            .map(|line| strip(line))
            .collect();
        let position = |needle: &str| lines.iter().position(|line| line == needle).unwrap();
        assert!(position("1 dispatched") < position("2 exited {\"status\":0}"));
        assert!(position("2 exited {\"status\":0}") < position("report:"));
        assert!(position("report:") < position("report line one"));
    }

    #[test]
    fn detail_reads_activity_as_type_and_tool() {
        let event = |seq, kind: &str, data| RunEvent {
            schema: events::EVENT_SCHEMA.into(),
            handle: "a".into(),
            seq,
            id: format!("a#{seq}"),
            ts: Utc::now(),
            attempt: 1,
            kind: kind.into(),
            caller: None,
            data,
            synthesized: false,
        };
        assert_eq!(
            event_line(&event(
                4,
                "activity",
                serde_json::json!({"call_id": "c1", "summary": "grep call", "tool": "grep", "type": "tool-call"})
            )),
            "4 tool-call grep"
        );
        assert_eq!(
            event_line(&event(
                5,
                "activity",
                serde_json::json!({"type": "turn-end"})
            )),
            "5 turn-end"
        );
        assert_eq!(
            event_line(&event(6, "exited", serde_json::json!({"status": 0}))),
            "6 exited {\"status\":0}"
        );
        assert_eq!(
            event_line(&event(7, "acknowledged", serde_json::json!({}))),
            "7 acknowledged"
        );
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
    fn cancel_runs_off_the_ui_loop_and_reports_its_outcome() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/dash-cancel-tests-{}", std::process::id()));
        let store = RunStore::new(&root);
        let mut cancels = Cancels::default();
        assert_eq!(
            cancels.start(&store, "missing-run".into()),
            "cancelling missing-run…"
        );
        assert_eq!(
            cancels.start(&store, "missing-run".into()),
            "cancelling missing-run…"
        );
        assert_eq!(cancels.running.len(), 1, "one cancellation per run");

        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let finished = loop {
            let finished = cancels.finished();
            if !finished.is_empty() {
                break finished;
            }
            assert!(Instant::now() < deadline, "cancel thread did not finish");
            thread::sleep(std::time::Duration::from_millis(10));
        };
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].0, "missing-run");
        assert!(
            finished[0].1.starts_with("cancel missing-run failed"),
            "{}",
            finished[0].1
        );
        assert!(cancels.is_empty());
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
    fn cancel_requires_confirmation() {
        let rows = vec![sample("a", Indicator::Running)];
        let mut state = DashState::default();
        assert_eq!(state.handle(Key::Char('c'), &rows), None);
        assert_eq!(state.footer, "cancel a? y/N");
        assert_eq!(
            state.handle(Key::Char('y'), &rows),
            Some(Action::Cancel("a".into()))
        );
        assert_eq!(state.handle(Key::Char('c'), &rows), None);
        assert_eq!(state.handle(Key::Char('n'), &rows), None);
        assert_eq!(state.confirm, None);
    }

    #[test]
    fn enter_toggles_detail() {
        let rows = vec![sample("a", Indicator::Running)];
        let mut state = DashState::default();
        state.handle(Key::Enter, &rows);
        assert!(state.detail);
        state.handle(Key::Enter, &rows);
        assert!(!state.detail);
    }

    #[test]
    fn movement_clamps_at_the_ends() {
        let rows = vec![
            sample("a", Indicator::Running),
            sample("b", Indicator::Running),
        ];
        let mut state = DashState::default();
        state.handle(Key::Char('k'), &rows);
        assert_eq!(state.selected, 0);
        state.handle(Key::Char('j'), &rows);
        state.handle(Key::Down, &rows);
        assert_eq!(state.selected, 1);
        state.handle(Key::Up, &rows);
        assert_eq!(state.selected, 0);
    }

    #[test]
    fn keys_parse_arrows_enter_and_interrupt() {
        assert_eq!(
            parse_keys(b"j\x1b[A\x1b[B\r\x03"),
            vec![Key::Char('j'), Key::Up, Key::Down, Key::Enter, Key::CtrlC]
        );
    }
}
