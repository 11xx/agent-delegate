use super::*;
use serde_json::json;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::AtomicUsize;

static NEXT: AtomicUsize = AtomicUsize::new(0);
struct Fixture {
    root: PathBuf,
    store: RunStore,
}
impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dash-timeline-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        Self {
            store: RunStore::new(root.join("state/agent-delegate")),
            root,
        }
    }
    fn run(&self, handle: &str) -> RunPaths {
        let paths = self.store.paths(handle).unwrap();
        fs::create_dir_all(&paths.dir).unwrap();
        fs::write(&paths.meta,json!({"route":{"backend":"claude","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"run","program":"fixture","argv":[],"cwd":"/fixtures/project","repo":"/fixtures/project",
            "brief_path":paths.brief,"label":format!("metadata for {handle}"),"session_id":"fixture-session","start_timestamp":Utc::now(),"first_output_deadline":Utc::now()}).to_string()).unwrap();
        events::append(&paths, "dispatched", json!({})).unwrap();
        paths
    }
    fn recording(&self, paths: &RunPaths, count: usize) -> Stores {
        let root = self.root.join("recordings");
        let project = root.join("project");
        fs::create_dir_all(&project).unwrap();
        let recording = project.join("fixture-session.jsonl");
        let mut body = String::new();
        for index in 0..count {
            body.push_str(&record(index));
        }
        fs::write(&recording, body).unwrap();
        fs::write(paths.dir.join("exchange-boundary.json"),json!({"schema":"agent-delegate-exchange-boundary/1","backend":"claude","session_id":"fixture-session","path":recording,"offset":0}).to_string()).unwrap();
        Stores::rooted("claude", root).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn record(index: usize) -> String {
    let role = if index.is_multiple_of(2) {
        "user"
    } else {
        "assistant"
    };
    format!(
        "{}\n",
        json!({"type":role,"promptSource":"sdk","sessionId":"fixture-session","uuid":format!("item-{index}"),"timestamp":"2026-01-01T10:00:02Z","cwd":"/fixtures/project","message":{"role":role,"content":[{"type":"text","text":format!("message {index:04}")}]}})
    )
}

/// Kernel open notifications observe actual file opens, including failed parses.
struct Opens(i32);
impl Opens {
    fn new(directories: impl Iterator<Item = PathBuf>) -> Self {
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        assert!(fd >= 0);
        for directory in directories {
            let name = std::ffi::CString::new(directory.as_os_str().as_bytes()).unwrap();
            assert!(unsafe { libc::inotify_add_watch(fd, name.as_ptr(), libc::IN_OPEN) } >= 0);
        }
        Self(fd)
    }
    fn files(&self) -> Vec<String> {
        let mut files = Vec::new();
        let mut buffer = [0u8; 65536];
        loop {
            let size = unsafe { libc::read(self.0, buffer.as_mut_ptr().cast(), buffer.len()) };
            if size < 0 {
                break;
            }
            let mut offset = 0;
            while offset < size as usize {
                let event = unsafe {
                    std::ptr::read_unaligned(
                        buffer[offset..].as_ptr().cast::<libc::inotify_event>(),
                    )
                };
                assert_eq!(
                    event.mask & libc::IN_Q_OVERFLOW,
                    0,
                    "open observation overflowed"
                );
                let start = offset + std::mem::size_of::<libc::inotify_event>();
                if event.mask & libc::IN_ISDIR == 0 && event.len > 0 {
                    let name = &buffer[start..start + event.len as usize];
                    files.push(
                        String::from_utf8_lossy(name.split(|byte| *byte == 0).next().unwrap())
                            .into_owned(),
                    );
                }
                offset = start + event.len as usize;
            }
        }
        files
    }
}
impl Drop for Opens {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.0);
        }
    }
}

/// Claim: the first list frame of 5,000 runs opens no run file, and orders by
/// dispatch time rather than labels. Rejects eager metadata/event reads.
#[test]
fn first_paint_of_five_thousand_runs_opens_no_run_file() {
    let fixture = Fixture::new();
    for index in 0usize..5000 {
        let handle = format!(
            "{}-202601{:02}T{:02}{:02}00Z-{index:04x}",
            if index.is_multiple_of(2) { "z" } else { "a" },
            index / 1440 + 1,
            index / 60 % 24,
            index % 60
        );
        fixture.run(&handle);
    }
    let opens = Opens::new(
        fixture
            .store
            .list_paths()
            .unwrap()
            .into_iter()
            .map(|paths| paths.dir),
    );
    let list = RunList::open(&fixture.store, Default::default()).unwrap();
    let rows = list.rows();
    let frame = render(&rows, &DashState::default(), None, 100, 20, Theme::PLAIN);
    assert_eq!(rows.len(), 100, "only the newest page is materialized");
    assert!(
        frame.lines[1].contains("20260104"),
        "dispatch time orders the frame"
    );
    assert!(opens.files().is_empty(), "first paint opened a run file");
}

/// Claim: a row's metadata first opens when it enters the viewport. Rejects
/// prefetching unseen rows and leaving a newly visible row as a placeholder.
#[test]
fn row_metadata_is_loaded_only_when_the_row_enters_the_viewport() {
    let fixture = Fixture::new();
    for index in 0..120 {
        fixture.run(&format!("run-20260101T10{index:04}Z-{index:04x}"));
    }
    let mut list = RunList::open(&fixture.store, Default::default()).unwrap();
    let rows = list.rows();
    let first = rows[0].handle.clone();
    let next = rows[1].handle.clone();
    let opens = Opens::new(std::iter::once(fixture.store.paths(&next).unwrap().dir));
    list.load_visible(&fixture.store, &Scope::All, std::slice::from_ref(&first));
    assert!(list.rows()[0].label.starts_with("metadata for"));
    assert_eq!(list.rows()[1].label, next, "an unseen row is not hydrated");
    assert!(opens.files().is_empty(), "the unseen row was opened");
    list.load_visible(&fixture.store, &Scope::All, std::slice::from_ref(&next));
    assert!(list.rows()[1].label.starts_with("metadata for"));
    assert!(
        opens.files().iter().any(|name| name == "meta.json"),
        "the newly visible metadata was not read"
    );
    list.older();
    assert_eq!(list.rows().len(), 120);
}

/// Claim: opening shows the newest page; preceding pages meet exactly and
/// appends keep the retained history. Rejects head-first, repeated or skipped items.
#[test]
fn conversation_opens_newest_and_older_pages_meet_without_gaps_or_repeats() {
    let fixture = Fixture::new();
    let paths = fixture.run("paged");
    let stores = fixture.recording(&paths, 120);
    let row = row(&paths);
    let now = Instant::now();
    let mut reader = DetailReader::new();
    let detail = reader.get(&fixture.store, &stores, &row, View::Prose, 0, now);
    assert_eq!(detail.conversation.items[0].text, "message 0080");
    assert_eq!(detail.conversation.items.len(), 40);
    for older in 1..=2 {
        reader.get(&fixture.store, &stores, &row, View::Prose, older, now);
    }
    let expected = Timeline::run(&stores, &paths, View::Prose)
        .unwrap()
        .after(None, 1000)
        .unwrap();
    assert_eq!(
        reader.loaded.as_ref().unwrap().conversation.items,
        expected.items
    );
    let recording = reader
        .reader
        .as_ref()
        .unwrap()
        .growing_path()
        .unwrap()
        .to_owned();
    use std::io::Write;
    let appended = (120..225).map(record).collect::<String>();
    fs::OpenOptions::new()
        .append(true)
        .open(recording)
        .unwrap()
        .write_all(appended.as_bytes())
        .unwrap();
    for _ in 0..4 {
        reader.get(&fixture.store, &stores, &row, View::Prose, 2, now);
    }
    let detail = reader.loaded.as_ref().unwrap();
    assert_eq!(detail.conversation.items.len(), 225);
    assert_eq!(
        detail.conversation.items.last().unwrap().text,
        "message 0224"
    );
    assert_eq!(
        detail
            .conversation
            .items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<BTreeSet<_>>()
            .len(),
        225
    );
    assert!(!detail.conversation.more_before);
}

/// Claim: t selects exactly Timeline's tools projection, preserving all text.
/// Rejects ignored switches and preview clipping in the conversation pane.
#[test]
fn conversation_tools_switch_selects_the_shared_projection_and_keeps_complete_text() {
    let fixture = Fixture::new();
    let paths = fixture.run("tools");
    let stores = fixture.recording(&paths, 2);
    let recording = fixture
        .root
        .join("recordings/project/fixture-session.jsonl");
    let long = "complete line\n".repeat(500);
    use std::io::Write;
    writeln!(fs::OpenOptions::new().append(true).open(recording).unwrap(),"{}",json!({"type":"assistant","sessionId":"fixture-session","uuid":"detail","timestamp":"2026-01-01T10:00:03Z","message":{"role":"assistant","content":[{"type":"thinking","thinking":"reasoning detail"},{"type":"tool_use","id":"call","name":"fixture-tool","input":{"command":long}},{"type":"text","text":long}]}})).unwrap();
    let row = row(&paths);
    let mut reader = DetailReader::new();
    let now = Instant::now();
    let prose = reader
        .get(&fixture.store, &stores, &row, View::Prose, 0, now)
        .clone();
    assert!(prose
        .conversation
        .items
        .iter()
        .all(|item| matches!(item.kind.as_str(), "user" | "assistant")));
    assert_eq!(prose.conversation.items.last().unwrap().text, long);
    let rows = vec![row.clone()];
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.handle(Key::Char('t'), &rows);
    assert!(state.tools);
    let tools = reader.get(
        &fixture.store,
        &stores,
        &row,
        View::tools(state.tools),
        0,
        now,
    );
    let expected = Timeline::run(&stores, &paths, View::Tools)
        .unwrap()
        .newest(40)
        .unwrap();
    assert_eq!(tools.conversation.items, expected.items);
    assert!(tools
        .conversation
        .items
        .iter()
        .any(|item| item.kind == "tool-call"));
    state.handle(Key::Char('t'), &rows);
    assert!(!state.tools);
}

/// Claim: a retained queue place shows its reason/position and changes to
/// running on the next retained admission decision; caps are reachable with Q.
#[test]
fn queued_rows_show_the_hold_then_running_and_expose_host_caps() {
    let fixture = Fixture::new();
    let paths = fixture.run("queued");
    let mut entry:crate::admission::Entry=serde_json::from_value(json!({"dir":paths.dir,"handle":paths.handle,"backend":"claude","repository":"/fixtures/project","priority":0,"sequence":1,"enqueued_at":Utc::now(),"phase":"queued","reason":"backend claude cap 0","position":2,"waiter_pid":std::process::id(),"waiter_start_time_ticks":0})).unwrap();
    let mut ledger = crate::admission::Ledger::default();
    ledger.caps.backend.insert("claude".into(), 0);
    ledger.entries.push(entry.clone());
    let mut list = RunList::open(&fixture.store, ledger.clone()).unwrap();
    assert_eq!(list.rows()[0].indicator, Indicator::Queued);
    assert!(list.rows()[0]
        .activity
        .contains("queued #2 · backend claude cap 0"));
    let rows = list.rows();
    let mut state = DashState {
        admission_text: admission_text(&ledger),
        ..Default::default()
    };
    state.handle(Key::Char('Q'), &rows);
    let frame = render(&rows, &state, None, 100, 20, Theme::PLAIN);
    assert!(frame.lines.join("\n").contains("claude: 0"));
    assert!(frame.lines.join("\n").contains("backend claude cap 0"));
    entry.phase = crate::admission::Phase::Admitted;
    ledger.entries = vec![entry];
    list.admission(ledger, &fixture.store);
    assert_eq!(list.rows()[0].indicator, Indicator::Running);
}

/// Claim: a ticket still admitted for a run that has ended is named for
/// reconciliation once the run's row is loaded. Rejects a finished run that
/// stays among the active rows and the seats in use until some other command
/// happens to reconcile the ledger.
#[test]
fn an_admitted_ticket_of_an_ended_run_is_named_for_reconciliation() {
    let fixture = Fixture::new();
    let ended = fixture.run("ended");
    let running = fixture.run("running");
    ended
        .write_terminal_once(
            &crate::ExitRecord {
                kind: Some("exited".into()),
                signal: None,
                status: 0,
                end_timestamp: Utc::now(),
                reason: None,
            },
            "exited",
        )
        .unwrap();
    let mut ledger = crate::admission::Ledger::default();
    for paths in [&ended, &running] {
        ledger.entries.push(serde_json::from_value(json!({"dir":paths.dir,"handle":paths.handle,"backend":"claude","repository":"/fixtures/project","priority":0,"sequence":1,"enqueued_at":Utc::now(),"phase":"admitted","reason":"admitted","position":null,"waiter_pid":std::process::id(),"waiter_start_time_ticks":0})).unwrap());
    }
    let mut list = RunList::open(&fixture.store, ledger).unwrap();
    assert!(list.ended_tickets().is_empty(), "no row is loaded yet");
    let handles = vec![ended.handle.clone(), running.handle.clone()];
    list.load_visible(&fixture.store, &Scope::All, &handles);
    assert_eq!(list.ended_tickets(), std::slice::from_ref(&ended.handle));
}

/// Claim: the pane reads as a conversation: each item is a heading, who or
/// what it is and when in the reader's zone, over its whole text, one blank
/// line apart, with the date on the first item and each change of day.
/// Rejects a raw timestamp as the heading, text run together with it, and
/// the gap a message's trailing newlines would add.
#[test]
fn conversation_items_read_as_headed_messages_one_blank_line_apart() {
    let item = |id: &str, kind: &str, ts: &str, text: &str| -> Item {
        serde_json::from_value(json!({"id":id,"end":id,"kind":kind,"text":text,"ts":ts})).unwrap()
    };
    let fixture = Fixture::new();
    let detail = Detail {
        row: row(&fixture.run("headed")),
        conversation: Conversation {
            message_absent: false,
            items: vec![
                item("a", "user", "2026-03-04T23:58:00Z", "check the notes"),
                item(
                    "b",
                    "assistant",
                    "2026-03-04T23:59:30Z",
                    "two lines\nof answer\n\n",
                ),
                item("c", "reasoning", "2026-03-05T00:01:00Z", "weighing it"),
            ],
            start: None,
            end: None,
            more_before: false,
            notes: Vec::new(),
            unreadable: None,
        },
    };
    let lines: Vec<String> = pane_lines_in(Some(&detail), 80, Theme::PLAIN, &Utc)
        .into_iter()
        .map(|(line, _)| line)
        .collect();
    assert_eq!(
        lines,
        [
            "\u{1b}[1moperator\u{1b}[0m\u{1b}[2m  Mar 4 23:58\u{1b}[0m",
            "check the notes",
            "",
            "\u{1b}[1massistant\u{1b}[0m\u{1b}[2m  23:59\u{1b}[0m",
            "two lines",
            "of answer",
            "",
            "\u{1b}[1mreasoning\u{1b}[0m\u{1b}[2m  Mar 5 00:01\u{1b}[0m",
            "\u{1b}[2mweighing it\u{1b}[0m",
            "",
        ]
    );
}

/// Claim: conversation absence is the reader's typed state. Rejects displaying
/// a report artifact or inventing an answer when the native recording is missing.
#[test]
fn conversation_without_a_recording_shows_its_typed_state() {
    let fixture = Fixture::new();
    let paths = fixture.run("missing");
    let stores = fixture.recording(&paths, 0);
    fs::remove_file(
        fixture
            .root
            .join("recordings/project/fixture-session.jsonl"),
    )
    .unwrap();
    fs::write(paths.dir.join("report"), "unrelated captured report").unwrap();
    paths
        .write_exit(&crate::ExitRecord {
            kind: Some("exited".into()),
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let row = row(&paths);
    let mut reader = DetailReader::new();
    let detail = reader.get(
        &fixture.store,
        &stores,
        &row,
        View::Prose,
        0,
        Instant::now(),
    );
    assert!(matches!(
        detail.conversation.unreadable,
        Some(Unreadable::Missing { .. })
    ));
    let mut state = DashState::default();
    state.handle(Key::Enter, std::slice::from_ref(&row));
    let frame = render(
        std::slice::from_ref(&row),
        &state,
        Some(detail),
        120,
        10,
        Theme::PLAIN,
    );
    assert!(frame.lines.join("\n").contains("recording is missing"));
    assert!(!frame.lines.join("\n").contains("unrelated captured report"));
}

/// Claim: caller-scoped placeholders cannot open or act on unverified runs,
/// and filtering eventually selects the matching row. Rejects cross-caller
/// content/actions and pinning selection to a discarded placeholder.
#[test]
fn lazy_caller_filtering_hides_unverified_rows_and_never_acts_on_them() {
    let fixture = Fixture::new();
    let other = fixture.run("z-other");
    let mine = fixture.run("a-mine");
    mine.modify_meta(|meta| {
        meta.caller = Some(crate::events::Caller {
            harness: "claude".into(),
            session: "mine".into(),
            inbox: None,
        })
    })
    .unwrap();
    let mut list = RunList::open(&fixture.store, Default::default()).unwrap();
    let rows = list.rows();
    let mut state = DashState::default();
    state.reconcile(&rows);
    assert!(state.selected_handle.is_none());
    for key in [
        Key::Enter,
        Key::Char('c'),
        Key::Char('s'),
        Key::Char('f'),
        Key::Char('a'),
    ] {
        assert!(state.handle(key, &rows).is_none());
        assert_eq!(state.mode, Mode::List);
        assert!(state.confirm.is_none());
    }
    list.load_visible(
        &fixture.store,
        &Scope::Caller("mine".into()),
        &[other.handle, mine.handle.clone()],
    );
    let rows = list.rows();
    assert_eq!(rows.len(), 1);
    state.reconcile(&rows);
    assert_eq!(state.selected_handle.as_deref(), Some(mine.handle.as_str()));
    assert_eq!(
        state.handle(Key::Char('f'), &rows),
        Some(Action::Queue(mine.handle))
    );
}

/// Claim: a terminal recording with a prompt and no answer explicitly says
/// no assistant message. Rejects treating user prose as a result or reading a report.
#[test]
fn a_prompt_without_an_answer_says_no_assistant_message() {
    let fixture = Fixture::new();
    let paths = fixture.run("no-answer");
    let stores = fixture.recording(&paths, 1);
    paths
        .write_exit(&crate::ExitRecord {
            kind: Some("exited".into()),
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let row = row(&paths);
    let mut reader = DetailReader::new();
    let detail = reader.get(
        &fixture.store,
        &stores,
        &row,
        View::Prose,
        0,
        Instant::now(),
    );
    assert!(detail.conversation.message_absent);
    let mut state = DashState::default();
    state.handle(Key::Enter, std::slice::from_ref(&row));
    assert!(render(
        std::slice::from_ref(&row),
        &state,
        Some(detail),
        120,
        12,
        Theme::PLAIN
    )
    .lines
    .join("\n")
    .contains("no assistant message: the recording has none"));
}

/// Claim: an unchanged finished pane retains its open Timeline and performs
/// no recording or peer-metadata reads on idle refresh. Rejects reopening the
/// store scan or rereading conversation content on each timer tick.
#[test]
fn idle_finished_pane_reuses_its_open_timeline_without_file_reads() {
    let fixture = Fixture::new();
    let paths = fixture.run("idle");
    let stores = fixture.recording(&paths, 120);
    paths
        .write_exit(&crate::ExitRecord {
            kind: Some("exited".into()),
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    let mut row = row(&paths);
    let mut reader = DetailReader::new();
    let now = Instant::now();
    reader.get(&fixture.store, &stores, &row, View::Prose, 0, now);
    let opens =
        Opens::new([paths.dir.clone(), fixture.root.join("recordings/project")].into_iter());
    for tick in 1..=10 {
        row.activity = format!("status {tick}");
        reader.get(
            &fixture.store,
            &stores,
            &row,
            View::Prose,
            0,
            now + Duration::from_secs(tick),
        );
    }
    assert!(
        opens.files().is_empty(),
        "idle refresh reread a run or recording"
    );
    assert_eq!(reader.loaded.as_ref().unwrap().conversation.items.len(), 40);
}

/// Claim: reaching the top requests an older page and keeps the held item
/// in view after prepend. Rejects inert page-up and a jump to the new first item.
#[test]
fn scrolling_up_requests_an_older_page_and_preserves_the_held_item() {
    let fixture = Fixture::new();
    let paths = fixture.run("scroll");
    let stores = fixture.recording(&paths, 120);
    let row = row(&paths);
    let rows = vec![row.clone()];
    let mut reader = DetailReader::new();
    let now = Instant::now();
    let detail = reader
        .get(&fixture.store, &stores, &row, View::Prose, 0, now)
        .clone();
    let mut state = DashState::default();
    state.handle(Key::Enter, &rows);
    state.more_before = detail.conversation.more_before;
    state.fit(&render(&rows, &state, Some(&detail), 80, 12, Theme::PLAIN));
    for _ in 0..100 {
        state.handle(Key::PageUp, &rows);
        if state.older > 0 {
            break;
        }
    }
    assert_eq!(
        state.older, 1,
        "scrolling to the top must request an older page"
    );
    let anchor = state.pane_anchors[0].clone().unwrap();
    let older = reader.get(&fixture.store, &stores, &row, View::Prose, state.older, now);
    assert_eq!(older.conversation.items.len(), 80);
    let frame = render(&rows, &state, Some(older), 80, 12, Theme::PLAIN);
    assert_eq!(frame.pane_positions[frame.pane_start].entry, anchor.entry);
}
