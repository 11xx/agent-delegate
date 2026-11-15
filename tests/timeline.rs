//! The timeline reader over synthetic, isolated native recordings.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::exchange::Stores;
use agent_delegate::timeline::{Item, Mark, Timeline, Unreadable, View};
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

const SESSION: &str = "00000000-0000-4000-8000-000000000002";
const TIME: &str = "2026-01-01T10:00:02Z";
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    harness: String,
    recording: PathBuf,
}

fn line(value: Value) -> String {
    format!("{value}\n")
}

impl Fixture {
    fn new(harness: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/timeline-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let recording = root.join(Self::relative(harness, SESSION));
        fs::create_dir_all(recording.parent().unwrap()).unwrap();
        let fixture = Self {
            root,
            harness: harness.into(),
            recording,
        };
        fs::write(&fixture.recording, fixture.header(SESSION)).unwrap();
        fixture
    }

    fn relative(harness: &str, session: &str) -> String {
        match harness {
            "claude" => format!("claude/projects/project/{session}.jsonl"),
            "codex" => {
                format!("codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-{session}.jsonl")
            }
            "pi" => format!("pi/sessions/project/2026-01-01T10-00-00_{session}.jsonl"),
            _ => unreachable!(),
        }
    }

    fn header(&self, session: &str) -> String {
        match self.harness.as_str() {
            "pi" => line(
                json!({"type":"session","version":3,"id":session,"timestamp":TIME,"cwd":"/fixtures/project"}),
            ),
            "codex" => line(
                json!({"type":"session_meta","timestamp":TIME,"payload":{"id":session,"cwd":"/fixtures/project"}}),
            ),
            _ => String::new(),
        }
    }

    fn stores(&self) -> Stores {
        let root = self.root.join(match self.harness.as_str() {
            "claude" => "claude/projects",
            "codex" => "codex/sessions",
            _ => "pi/sessions",
        });
        Stores::rooted(&self.harness, root).unwrap()
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.root.join("state/agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn len(&self) -> u64 {
        fs::metadata(&self.recording).unwrap().len()
    }

    /// A run of the fixture's session with a boundary in the form runs
    /// record today.
    fn add_run(&self, handle: &str, boundary: Value) {
        let paths = self.paths(handle);
        fs::create_dir_all(&paths.dir).unwrap();
        fs::write(&paths.meta, json!({
            "route":{"backend":self.harness,"effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":self.harness,"mode":"resume","program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":"fixture","session_id":SESSION,"start_timestamp":"2026-01-01T10:00:01Z",
            "first_output_deadline":"2026-01-01T10:01:01Z"
        }).to_string()).unwrap();
        let mut boundary = boundary;
        boundary["schema"] = json!("agent-delegate-exchange-boundary/1");
        boundary["backend"] = json!(self.harness);
        boundary["session_id"] = json!(SESSION);
        fs::write(
            paths.dir.join("exchange-boundary.json"),
            boundary.to_string(),
        )
        .unwrap();
    }

    fn end(&self, handle: &str) {
        fs::write(
            self.paths(handle).exit,
            json!({ "status":0,"end_timestamp":"2026-01-01T10:10:00Z" }).to_string(),
        )
        .unwrap();
    }

    fn append(&self, text: &str) {
        append(&self.recording, text);
    }

    fn message(&self, id: &str, role: &str, text: &str) -> String {
        line(match self.harness.as_str() {
            "claude" => {
                let mut record = json!({"type":role,"sessionId":SESSION,"uuid":id,"timestamp":TIME,"cwd":"/fixtures/project","message":{"id":format!("m-{id}"),"role":role,"content":[{"type":"text","text":text}]}});
                if role == "user" {
                    record["promptSource"] = json!("sdk");
                }
                record
            }
            "codex" => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"message","id":id,"role":role,"content":[{"type":if role == "user" {"input_text"} else {"output_text"},"text":text}]}})
            }
            "pi" => {
                json!({"type":"message","id":id,"parentId":null,"timestamp":TIME,"message":{"role":role,"content":[{"type":"text","text":text}],"stopReason":"stop"}})
            }
            _ => unreachable!(),
        })
    }

    fn reasoning(&self, id: &str, text: &str) -> String {
        line(match self.harness.as_str() {
            "claude" => {
                json!({"type":"assistant","sessionId":SESSION,"uuid":id,"timestamp":TIME,"cwd":"/fixtures/project","message":{"id":format!("m-{id}"),"role":"assistant","content":[{"type":"thinking","thinking":text,"signature":"fixture"}]}})
            }
            "codex" => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"reasoning","id":id,"summary":[{"type":"summary_text","text":text}]}})
            }
            "pi" => {
                json!({"type":"message","id":id,"parentId":null,"timestamp":TIME,"message":{"role":"assistant","content":[{"type":"thinking","thinking":text}],"stopReason":"stop"}})
            }
            _ => unreachable!(),
        })
    }

    fn tool(&self, id: &str, result: bool) -> String {
        let call = format!("call-{id}");
        let id = &if result {
            format!("{id}-result")
        } else {
            id.to_owned()
        };
        line(match (self.harness.as_str(), result) {
            ("claude", false) => {
                json!({"type":"assistant","sessionId":SESSION,"uuid":id,"timestamp":TIME,"cwd":"/fixtures/project","message":{"id":format!("m-{id}"),"role":"assistant","content":[{"type":"tool_use","id":call,"name":"Bash","input":{"command":"printf done"}}]}})
            }
            ("claude", true) => {
                json!({"type":"user","sessionId":SESSION,"uuid":id,"timestamp":TIME,"cwd":"/fixtures/project","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":call,"content":"done"}]}})
            }
            ("codex", false) => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"function_call","call_id":call,"name":"exec","arguments":json!({"command":"printf done"}).to_string()}})
            }
            ("codex", true) => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"function_call_output","call_id":call,"output":"done"}})
            }
            ("pi", false) => {
                json!({"type":"message","id":id,"parentId":null,"timestamp":TIME,"message":{"role":"assistant","content":[{"type":"toolCall","id":call,"name":"bash","arguments":{"command":"printf done"}}]}})
            }
            ("pi", true) => {
                json!({"type":"message","id":id,"parentId":null,"timestamp":TIME,"message":{"role":"toolResult","toolCallId":call,"toolName":"bash","content":[{"type":"text","text":"done"}]}})
            }
            _ => unreachable!(),
        })
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn append(path: &Path, text: &str) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

/// Every item of the timeline, read forwards from its start.
fn all(timeline: &Timeline) -> Vec<Item> {
    let mut items = Vec::new();
    let mut mark: Option<Mark> = None;
    for _ in 0..1000 {
        let page = timeline.after(mark.as_ref(), 2).unwrap();
        items.extend(page.items);
        mark = Some(page.end);
        if !page.more_after {
            return items;
        }
    }
    panic!("forward paging did not reach the end: {:?}", texts(&items));
}

fn texts(items: &[Item]) -> Vec<String> {
    items
        .iter()
        .map(|item| match item.kind.as_str() {
            "tool-call" | "tool-result" => item.kind.clone(),
            _ => item.text.clone(),
        })
        .collect()
}

/// Claim: prose holds only prompts and assistant messages and tools holds
/// every item, over the same span. Rejects a prose view that shows tool or
/// reasoning items, and a tools view that drops them.
#[test]
fn prose_and_tools_select_from_the_same_span() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        let start = fixture.len();
        fixture.append(&fixture.message("u1", "user", "the brief"));
        fixture.append(&fixture.reasoning("r1", "thinking it over"));
        fixture.append(&fixture.tool("t1", false));
        fixture.append(&fixture.tool("t1", true));
        fixture.append(&fixture.message("a1", "assistant", "the answer"));
        fixture.add_run("run", json!({"path":fixture.recording,"offset":start,"end":fixture.len(),"end_path":fixture.recording}));
        fixture.end("run");
        let stores = fixture.stores();
        let prose = Timeline::run(&stores, &fixture.paths("run"), View::Prose).unwrap();
        let prose = all(&prose);
        assert_eq!(texts(&prose), ["the brief", "the answer"], "{harness}");
        assert!(prose.iter().all(Item::is_prose), "{harness}: {prose:?}");
        let tools = Timeline::run(&stores, &fixture.paths("run"), View::Tools).unwrap();
        let tools = all(&tools);
        let kinds: Vec<&str> = tools.iter().map(|item| item.kind.as_str()).collect();
        for kind in ["user", "reasoning", "tool-call", "tool-result", "assistant"] {
            assert!(kinds.contains(&kind), "{harness}: {kinds:?}");
        }
        let call = tools.iter().find(|item| item.kind == "tool-call").unwrap();
        let result = tools
            .iter()
            .find(|item| item.kind == "tool-result")
            .unwrap();
        assert_eq!(call.call_id, result.call_id, "{harness}");
        assert_eq!(
            result.tool.as_ref().unwrap().output_text().as_deref(),
            Some("done"),
            "{harness}"
        );
        // The prose items are the same items, at the same positions.
        let shared: Vec<&Item> = tools.iter().filter(|item| item.is_prose()).collect();
        assert_eq!(shared.len(), prose.len(), "{harness}");
        for (left, right) in shared.iter().zip(&prose) {
            assert_eq!(&left.id, &right.id, "{harness}");
        }
    }
}

/// Claim: a run late in a resumed conversation reads only its own span.
/// Rejects a reader that shows the neighbour's last item before the run's
/// boundary or the next run's first item after its end.
#[test]
fn a_late_run_in_a_resumed_conversation_reads_only_its_span() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        for index in 0..30 {
            fixture.append(&fixture.message(
                &format!("e{index}"),
                "user",
                &format!("earlier prompt {index}"),
            ));
            fixture.append(&fixture.message(
                &format!("f{index}"),
                "assistant",
                &format!("earlier reply {index}"),
            ));
        }
        fixture.append(&fixture.message("before", "assistant", "the neighbour's last word"));
        let start = fixture.len();
        fixture.append(&fixture.message("mine-u", "user", "my prompt"));
        fixture.append(&fixture.message("mine-a", "assistant", "my reply"));
        let end = fixture.len();
        fixture.append(&fixture.message("after", "user", "the next run's prompt"));
        fixture.add_run(
            "first",
            json!({"path":fixture.recording,"offset":0,"end":start,"end_path":fixture.recording}),
        );
        fixture.add_run(
            "late",
            json!({"path":fixture.recording,"offset":start,"end":end,"end_path":fixture.recording}),
        );
        fixture.add_run("next", json!({"path":fixture.recording,"offset":end}));
        fixture.end("late");
        let timeline =
            Timeline::run(&fixture.stores(), &fixture.paths("late"), View::Prose).unwrap();
        assert_eq!(
            texts(&all(&timeline)),
            ["my prompt", "my reply"],
            "{harness}"
        );
        let newest = timeline.newest(40).unwrap();
        assert_eq!(texts(&newest.items), ["my prompt", "my reply"], "{harness}");
        assert!(!newest.more_before, "{harness}");
        assert_eq!(
            timeline.last_message().unwrap().unwrap().text,
            "my reply",
            "{harness}"
        );
    }
}

/// Claim: a run whose end was recorded after a later run began in the same
/// recording reads up to that run's start. Rejects a reader that takes the
/// recorded end alone and gives the later run's reply as this run's last
/// message.
#[test]
fn a_recorded_end_past_a_later_run_stops_at_that_run() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message("mine-u", "user", "my prompt"));
        fixture.append(&fixture.message("mine-a", "assistant", "my reply"));
        let later = fixture.len();
        fixture.append(&fixture.message("later-u", "user", "the later run's prompt"));
        fixture.append(&fixture.message("later-a", "assistant", "the later run's reply"));
        let end = fixture.len();
        fixture.add_run(
            "mine",
            json!({"path":fixture.recording,"offset":0,"end":end,"end_path":fixture.recording}),
        );
        fixture.add_run("later", json!({"path":fixture.recording,"offset":later}));
        fixture.end("mine");
        let timeline =
            Timeline::run(&fixture.stores(), &fixture.paths("mine"), View::Prose).unwrap();
        assert_eq!(
            texts(&all(&timeline)),
            ["my prompt", "my reply"],
            "{harness}"
        );
        assert_eq!(
            timeline.last_message().unwrap().unwrap().text,
            "my reply",
            "{harness}"
        );
    }
}

/// Claim: a span that starts in one file and continues in another reads the
/// first file's part the second copied, then the second after that copy.
/// Rejects a join that repeats the copied records, leaves a gap, or takes
/// records the first file gained afterwards that the second never copied.
#[test]
fn a_relocated_span_joins_without_gap_or_repeat() {
    let fixture = Fixture::new("claude");
    fixture.append(&fixture.message("old-1", "user", "inherited prompt"));
    fixture.append(&fixture.message("old-2", "assistant", "inherited reply"));
    let start = fixture.len();
    fixture.append(&fixture.message("run-1", "user", "my prompt"));
    fixture.append(&fixture.message("run-2", "assistant", "written before the move"));
    // The moved recording copies the whole history, then continues.
    let moved = fixture
        .root
        .join(Fixture::relative("claude", SESSION).replace("project/", "moved/"));
    fs::create_dir_all(moved.parent().unwrap()).unwrap();
    fs::copy(&fixture.recording, &moved).unwrap();
    append(
        &moved,
        &fixture.message("run-3", "assistant", "written after the move"),
    );
    // The first file gains a record the moved one never copied.
    fixture.append(&fixture.message("stray", "assistant", "not the run's"));
    fixture.add_run("run", json!({"path":fixture.recording,"offset":start,"end":fs::metadata(&moved).unwrap().len(),"end_path":moved}));
    fixture.end("run");
    let timeline = Timeline::run(&fixture.stores(), &fixture.paths("run"), View::Prose).unwrap();
    let expected = [
        "my prompt",
        "written before the move",
        "written after the move",
    ];
    assert_eq!(texts(&all(&timeline)), expected);
    let mut backwards = Vec::new();
    let mut page = timeline.newest(1).unwrap();
    loop {
        let mut items = page.items.clone();
        items.append(&mut backwards);
        backwards = items;
        if !page.more_before {
            break;
        }
        page = timeline.before(&page.start, 1).unwrap();
    }
    assert_eq!(texts(&backwards), expected);
    // A fork copies history the run never wrote in the first file.
    let fork = Fixture::new("claude");
    fork.append(&fork.message("p-1", "user", "parent prompt"));
    fork.append(&fork.message("p-2", "assistant", "parent reply"));
    let start = fork.len();
    let child = fork
        .root
        .join(Fixture::relative("claude", SESSION).replace("project/", "fork/"));
    fs::create_dir_all(child.parent().unwrap()).unwrap();
    fs::copy(&fork.recording, &child).unwrap();
    append(&child, &fork.message("c-1", "user", "fork prompt"));
    append(&child, &fork.message("c-2", "assistant", "fork reply"));
    fork.append(&fork.message("p-3", "user", "the parent went on"));
    fork.add_run("run", json!({"path":fork.recording,"offset":start,"after_record":"p-2","end":fs::metadata(&child).unwrap().len(),"end_path":child}));
    fork.end("run");
    let timeline = Timeline::run(&fork.stores(), &fork.paths("run"), View::Prose).unwrap();
    assert_eq!(texts(&all(&timeline)), ["fork prompt", "fork reply"]);
}

/// Claim: paging backwards from the end and forwards from the start of a
/// run meet exactly. Rejects pages that drop or repeat the item at a page
/// boundary in either direction.
#[test]
fn paging_backwards_and_forwards_meet_exactly() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message("x", "assistant", "before the run"));
        let start = fixture.len();
        let mut expected = Vec::new();
        for index in 0..11 {
            fixture.append(&fixture.message(
                &format!("m{index}"),
                "assistant",
                &format!("message {index}"),
            ));
            fixture.append(&fixture.tool(&format!("t{index}"), false));
            expected.push(format!("message {index}"));
        }
        fixture.add_run("run", json!({"path":fixture.recording,"offset":start,"end":fixture.len(),"end_path":fixture.recording}));
        fixture.end("run");
        let timeline =
            Timeline::run(&fixture.stores(), &fixture.paths("run"), View::Prose).unwrap();
        for size in [1, 3, 4, 40] {
            let forwards = texts(&{
                let mut items = Vec::new();
                let mut mark = None;
                loop {
                    let page = timeline.after(mark.as_ref(), size).unwrap();
                    items.extend(page.items);
                    mark = Some(page.end);
                    assert!(
                        items.len() <= expected.len(),
                        "{harness} page {size}: forward pages repeat: {:?}",
                        texts(&items)
                    );
                    if !page.more_after {
                        break items;
                    }
                }
            });
            let mut backwards: Vec<Item> = Vec::new();
            let mut page = timeline.newest(size).unwrap();
            loop {
                assert!(page.items.len() <= size);
                let mut items = page.items.clone();
                items.append(&mut backwards);
                backwards = items;
                assert!(
                    backwards.len() <= expected.len(),
                    "{harness} page {size}: backward pages repeat: {:?}",
                    texts(&backwards)
                );
                if !page.more_before {
                    break;
                }
                page = timeline.before(&page.start, size).unwrap();
            }
            assert_eq!(forwards, expected, "{harness} page {size}");
            assert_eq!(texts(&backwards), expected, "{harness} page {size}");
        }
    }
}

/// Claim: following a growing run yields each item once and whole, however
/// its records arrive. Rejects a follower that yields a torn record, skips a
/// record written while a page was read, or repeats one after a pause.
#[test]
fn following_a_growing_run_never_tears_or_repeats() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        let start = fixture.len();
        fixture.add_run("run", json!({"path":fixture.recording,"offset":start}));
        let stores = fixture.stores();
        let timeline = Timeline::run(&stores, &fixture.paths("run"), View::Prose).unwrap();
        let mut seen = Vec::new();
        let mut mark: Option<Mark> = None;
        let mut expected = Vec::new();
        for index in 0..6 {
            let record =
                fixture.message(&format!("g{index}"), "assistant", &format!("grown {index}"));
            expected.push(format!("grown {index}"));
            let (head, tail) = record.split_at(record.len() / 2);
            fixture.append(head);
            let page = timeline.after(mark.as_ref(), 40).unwrap();
            assert!(page.pending, "{harness}: a torn record is pending");
            seen.extend(page.items);
            mark = Some(page.end);
            fixture.append(tail);
            let page = timeline.after(mark.as_ref(), 40).unwrap();
            seen.extend(page.items);
            mark = Some(page.end);
            let page = timeline.after(mark.as_ref(), 40).unwrap();
            assert!(
                page.items.is_empty(),
                "{harness}: nothing new is read twice"
            );
        }
        assert_eq!(texts(&seen), expected, "{harness}");
    }
}

/// Claim: run records with boundaries in the forms runs recorded before
/// this reader read as their spans: a new session's boundary has no start
/// path and names its end file, and one whose end could not be captured is
/// bounded by its recorded end time. Rejects a reader that refuses them or
/// reads the whole conversation.
#[test]
fn existing_boundary_records_read_as_their_spans() {
    let fixture = Fixture::new("codex");
    fixture.append(&fixture.message("a", "user", "new session prompt"));
    fixture.append(&fixture.message("b", "assistant", "new session reply"));
    let end = fixture.len();
    fixture.add_run(
        "new",
        json!({
            "path":null,"offset":0,"after_record":null,"record_mode":false,"end_record":null,
            "started_at":"2026-01-01T10:00:01Z","unavailable":null,"turn_id":null,
            "end":end,"end_path":fixture.recording,"ended_at":"2026-01-01T10:05:00Z"
        }),
    );
    fixture.end("new");
    let timeline = Timeline::run(&fixture.stores(), &fixture.paths("new"), View::Prose).unwrap();
    assert_eq!(
        texts(&all(&timeline)),
        ["new session prompt", "new session reply"]
    );
    fixture.append(&fixture.message("c", "user", "resumed prompt"));
    fixture.append(&fixture.message("d", "assistant", "resumed reply"));
    fixture.append(
        &fixture
            .message("e", "user", "after the run ended")
            .replace(TIME, "2026-01-01T11:00:00Z"),
    );
    fixture.add_run("resumed", json!({
        "path":fixture.recording,"offset":end,"after_record":null,"record_mode":false,"end_record":null,
        "started_at":"2026-01-01T10:00:01Z",
        "unavailable":"the run's end position could not be captured: native lookup pending",
        "turn_id":null,"end":null,"end_path":null,"ended_at":"2026-01-01T10:30:00Z"
    }));
    fixture.end("resumed");
    let timeline =
        Timeline::run(&fixture.stores(), &fixture.paths("resumed"), View::Prose).unwrap();
    assert_eq!(texts(&all(&timeline)), ["resumed prompt", "resumed reply"]);
    assert_eq!(
        texts(&timeline.newest(40).unwrap().items),
        ["resumed prompt", "resumed reply"]
    );
}

/// Claim: a recording that is gone reads as missing, one replaced under a
/// recorded position as replaced, and one rewritten under a stored position
/// as changed, never as an empty run. Rejects a reader that shows nothing,
/// or another file's items, for any of them.
#[test]
fn missing_and_replaced_recordings_read_as_those_states() {
    let fixture = Fixture::new("claude");
    fixture.append(&fixture.message("a", "user", "a prompt long enough to matter"));
    fixture.append(&fixture.message("b", "assistant", "a reply long enough to matter"));
    let end = fixture.len();
    fixture.add_run(
        "run",
        json!({"path":fixture.recording,"offset":0,"end":end,"end_path":fixture.recording}),
    );
    fixture.end("run");
    let stores = fixture.stores();
    let timeline = Timeline::run(&stores, &fixture.paths("run"), View::Prose).unwrap();
    let first = timeline.newest(1).unwrap();
    let original = fs::read_to_string(&fixture.recording).unwrap();
    // Replaced by a shorter file: the recorded end is past its end.
    fs::write(&fixture.recording, fixture.message("z", "user", "other")).unwrap();
    match Timeline::run(&stores, &fixture.paths("run"), View::Prose) {
        Err(Unreadable::Replaced { .. }) => {}
        other => panic!("expected replaced, got {other:?}"),
    }
    // A stored position in the replaced file reads as replaced too.
    let error = timeline.before(&first.start, 1).unwrap_err();
    assert_eq!(Unreadable::of(&error).state(), "replaced", "{error:#}");
    // Rewritten in place, the same length: a stored position's record changed.
    fs::write(&fixture.recording, &original).unwrap();
    let timeline = Timeline::run(&stores, &fixture.paths("run"), View::Prose).unwrap();
    let last = timeline.newest(1).unwrap();
    fs::write(&fixture.recording, original.replace("a prompt", "A prompt")).unwrap();
    let error = timeline.after(Some(&last.start), 1).unwrap_err();
    assert_eq!(Unreadable::of(&error).state(), "changed", "{error:#}");
    fs::remove_file(&fixture.recording).unwrap();
    match Timeline::run(&stores, &fixture.paths("run"), View::Prose) {
        Err(Unreadable::Missing { .. }) => {}
        other => panic!("expected missing, got {other:?}"),
    }
    // A live run whose recording does not exist yet is pending.
    fs::remove_file(fixture.paths("run").exit).unwrap();
    match Timeline::run(&stores, &fixture.paths("run"), View::Prose) {
        Err(Unreadable::Pending { .. }) => {}
        other => panic!("expected pending, got {other:?}"),
    }
}

/// Claim: the last assistant message is the trailing items of the last
/// assistant message, joined, and a run without one has none. Rejects a
/// reader that returns a prompt, a tool result, or only one part of a
/// message written as several records.
#[test]
fn the_last_assistant_message_is_read_whole_or_said_absent() {
    let fixture = Fixture::new("claude");
    let line = |uuid: &str, text: &str| {
        line(
            json!({"type":"assistant","sessionId":SESSION,"uuid":uuid,"timestamp":TIME,"cwd":"/fixtures/project","message":{"id":"final","role":"assistant","content":[{"type":"text","text":text}]}}),
        )
    };
    fixture.append(&fixture.message("u", "user", "the brief"));
    fixture.append(&fixture.message("early", "assistant", "an earlier message"));
    fixture.append(&line("p1", "first part"));
    fixture.append(&line("p2", "second part"));
    fixture.append(&fixture.tool("t", true));
    fixture.add_run("run", json!({"path":fixture.recording,"offset":0,"end":fixture.len(),"end_path":fixture.recording}));
    fixture.end("run");
    let timeline = Timeline::run(&fixture.stores(), &fixture.paths("run"), View::Tools).unwrap();
    assert_eq!(
        timeline.last_message().unwrap().unwrap().text,
        "first part\n\nsecond part"
    );
    let quiet = Fixture::new("claude");
    quiet.append(&quiet.message("u", "user", "the brief"));
    quiet.append(&quiet.tool("t", false));
    quiet.add_run(
        "run",
        json!({"path":quiet.recording,"offset":0,"end":quiet.len(),"end_path":quiet.recording}),
    );
    quiet.end("run");
    let timeline = Timeline::run(&quiet.stores(), &quiet.paths("run"), View::Prose).unwrap();
    assert_eq!(timeline.last_message().unwrap(), None);
}
