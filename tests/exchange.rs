//! Caller-visible exchange contract with synthetic, isolated native recordings.
#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const SESSION: &str = "00000000-0000-4000-8000-000000000001";
const TIME: &str = "2026-01-01T10:00:02Z";
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    harness: String,
    recording: PathBuf,
    header: String,
    parent: RefCell<Option<String>>,
}

impl Fixture {
    fn new(harness: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let recording = root.join(match harness {
            "claude" => format!("claude/projects/project/{SESSION}.jsonl"),
            "codex" => {
                format!("codex/sessions/2026/01/01/rollout-2026-01-01T10-00-00-{SESSION}.jsonl")
            }
            "pi" => format!("pi/sessions/project/2026-01-01T10-00-00_{SESSION}.jsonl"),
            _ => unreachable!(),
        });
        fs::create_dir_all(recording.parent().unwrap()).unwrap();
        let header = match harness {
            "pi" => line(
                json!({"type":"session","version":3,"id":SESSION,"timestamp":TIME,"cwd":"/fixtures/project"}),
            ),
            "codex" => line(
                json!({"type":"session_meta","timestamp":TIME,"payload":{"id":SESSION,"cwd":"/fixtures/project"}}),
            ),
            _ => String::new(),
        };
        fs::write(&recording, &header).unwrap();
        Self {
            root,
            harness: harness.into(),
            recording,
            header,
            parent: RefCell::new(None),
        }
    }

    /// Moves a Claude recording to `$HOME/.claude`, which only the fallback
    /// lookup reaches while `CLAUDE_CONFIG_DIR` names another store.
    fn move_to_home_store(&mut self) {
        let moved = self.root.join(format!(
            "home/.claude/projects/-fixtures-project/{SESSION}.jsonl"
        ));
        fs::create_dir_all(moved.parent().unwrap()).unwrap();
        fs::rename(&self.recording, &moved).unwrap();
        self.recording = moved;
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.root.join("state/agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn add_run(&self, handle: &str, start: u64, end: Option<u64>, captured: bool) {
        self.add_run_as(handle, SESSION, start, end, captured);
    }

    /// A run recorded under `session`, which may abbreviate the recording's id.
    fn add_run_as(
        &self,
        handle: &str,
        session: &str,
        start: u64,
        end: Option<u64>,
        captured: bool,
    ) {
        let paths = self.paths(handle);
        fs::create_dir_all(&paths.dir).unwrap();
        fs::write(&paths.meta, json!({
            "route":{"backend":self.harness,"effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"},
            "backend":self.harness,"mode":"resume","program":"fixture","argv":[],
            "cwd":"/fixtures/project","repo":"/fixtures/project","brief_path":"/fixtures/brief.md",
            "label":"fixture","session_id":session,"start_timestamp":"2026-01-01T10:00:01Z",
            "first_output_deadline":"2026-01-01T10:01:01Z"
        }).to_string()).unwrap();
        // Exit is deliberately not folded into these lifecycle artifacts.
        fs::write(&paths.events, line(json!({
            "schema":"agent-delegate-run-event/2","handle":handle,"seq":1,"id":format!("{handle}#1"),
            "ts":"2026-01-01T10:00:01Z","attempt":1,"kind":"dispatched","caller":null,"data":{}
        }))).unwrap();
        fs::write(&paths.state, "retained snapshot sentinel\n").unwrap();
        if captured {
            fs::write(paths.dir.join("exchange-boundary.json"), json!({
                "schema":"agent-delegate-exchange-boundary/1","backend":self.harness,"session_id":SESSION,
                "path":self.recording,"offset":start,"end":end
            }).to_string()).unwrap();
        }
    }

    fn end(&self, handle: &str) {
        let exit = self.paths(handle).exit;
        let pending = exit.with_extension("pending");
        fs::write(
            &pending,
            json!({ "status":42,"end_timestamp":"2026-01-01T10:10:00Z" }).to_string(),
        )
        .unwrap();
        fs::rename(pending, exit).unwrap();
    }

    fn command(&self, handle: &str) -> Command {
        self.command_for("exchange", handle)
    }

    fn command_for(&self, subcommand: &str, handle: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args([subcommand, handle])
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("HOME", self.root.join("home"))
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.root.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"));
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "PI_SESSION_FILE",
            "OPENCODE_SESSION",
            "OPENCODE_SERVER_PASSWORD",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn output(&self, handle: &str, args: &[&str]) -> Output {
        self.command(handle).args(args).output().unwrap()
    }

    fn append(&self, text: &str) {
        fs::OpenOptions::new()
            .append(true)
            .open(&self.recording)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
    }

    fn message(&self, id: &str, role: &str, text: &str) -> String {
        let parent = self.parent.replace(Some(id.into()));
        line(match self.harness.as_str() {
            "claude" => {
                json!({"type":role,"sessionId":SESSION,"uuid":id,"timestamp":TIME,"cwd":"/fixtures/project","message":{"role":role,"content":[{"type":"text","text":text}]}})
            }
            "codex" => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"message","id":id,"role":role,"content":[{"type":if role == "user" {"input_text"} else {"output_text"},"text":text}]}})
            }
            "pi" => {
                json!({"type":"message","id":id,"parentId":parent,"timestamp":TIME,"message":{"role":role,"content":[{"type":"text","text":text}],"stopReason":"stop"}})
            }
            _ => unreachable!(),
        })
    }

    fn tool(&self, result: bool) -> String {
        let parent = self
            .parent
            .replace(Some(if result { "result" } else { "call" }.into()));
        let name = "fixture\x1btool";
        let input = "printf input\x07";
        let output = "done\x1b[31m\nsecond line\u{202e}";
        line(match (self.harness.as_str(), result) {
            ("claude", false) => {
                json!({"type":"assistant","sessionId":SESSION,"uuid":"call","timestamp":TIME,"cwd":"/fixtures/project","message":{"role":"assistant","content":[{"type":"tool_use","id":"call-1","name":name,"input":{"command":input}}]}})
            }
            ("claude", true) => {
                json!({"type":"user","sessionId":SESSION,"uuid":"result","timestamp":TIME,"cwd":"/fixtures/project","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":output,"is_error":true}]}})
            }
            ("codex", false) => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"function_call","call_id":"call-1","name":name,"arguments":json!({"command":input}).to_string()}})
            }
            ("codex", true) => {
                json!({"type":"response_item","timestamp":TIME,"payload":{"type":"function_call_output","call_id":"call-1","output":output}})
            }
            ("pi", false) => {
                json!({"type":"message","id":"call","parentId":parent,"timestamp":TIME,"message":{"role":"assistant","content":[{"type":"toolCall","id":"call-1","name":name,"arguments":{"command":input}}]}})
            }
            ("pi", true) => {
                json!({"type":"message","id":"result","parentId":parent,"timestamp":TIME,"message":{"role":"toolResult","toolCallId":"call-1","toolName":name,"content":[{"type":"text","text":output}],"isError":true}})
            }
            _ => unreachable!(),
        })
    }

    fn follow(&self, handle: &str) -> (Follower, PathBuf) {
        let output = self.root.join("follow.jsonl");
        let child = self
            .command(handle)
            .args(["--follow", "--json"])
            .stdout(fs::File::create(&output).unwrap())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        (Follower(child), output)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct Follower(Child);
impl Follower {
    fn finish(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                let mut error = String::new();
                if let Some(mut stderr) = self.0.stderr.take() {
                    stderr.read_to_string(&mut error).unwrap();
                }
                assert!(status.success(), "{status}: {error}");
                return;
            }
            assert!(
                Instant::now() < deadline,
                "exchange follow did not drain and exit"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}
impl Drop for Follower {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn line(value: Value) -> String {
    value.to_string() + "\n"
}
fn rows(text: &str) -> Vec<Value> {
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn output_rows(output: &Output) -> Vec<Value> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    rows(std::str::from_utf8(&output.stdout).unwrap())
}
fn content(rows: &[Value]) -> Vec<&Value> {
    rows.iter()
        .filter(|row| matches!(row["kind"].as_str(), Some("message" | "tool")))
        .collect()
}
fn await_text(path: &Path, text: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if fs::read_to_string(path).unwrap().contains(text) {
            return;
        }
        assert!(Instant::now() < deadline, "exchange did not emit {text:?}");
        thread::sleep(Duration::from_millis(20));
    }
}
fn tree(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(tree(&path));
        } else {
            files.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    files
}
fn safe_strings(value: &Value) {
    match value {
        Value::String(text) => assert!(
            !text.chars().any(|ch| (ch.is_control() && ch != '\n')
                || matches!(ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')),
            "unsafe string"
        ),
        Value::Array(values) => values.iter().for_each(safe_strings),
        Value::Object(values) => values.values().for_each(safe_strings),
        _ => {}
    }
}

#[test]
fn snapshots_and_terminal_follows_isolate_resumed_runs_in_all_file_stores() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        let start = fixture.header.len() as u64;
        fixture.append(&fixture.message("a", "user", "first prompt"));
        fixture.append(&fixture.message("b", "assistant", "first reply"));
        let next = fs::metadata(&fixture.recording).unwrap().len();
        fixture.append(&fixture.message("c", "user", "second prompt"));
        fixture.append(&fixture.message("d", "assistant", "second reply"));
        let end = fs::metadata(&fixture.recording).unwrap().len();
        fixture.append(&fixture.message("e", "assistant", "later excluded"));
        fixture.add_run("first", start, Some(next), true);
        fixture.add_run("second", next, Some(end), true);
        for (handle, expected) in [
            ("first", ["first prompt", "first reply"]),
            ("second", ["second prompt", "second reply"]),
        ] {
            fixture.end(handle);
            let before = tree(&fixture.paths(handle).dir);
            let snapshot = output_rows(&fixture.output(handle, &["--json"]));
            assert_eq!(snapshot[0]["availability"], "available", "{harness}");
            assert_eq!(snapshot[0]["estimated"], false);
            assert_eq!(
                content(&snapshot)
                    .iter()
                    .map(|row| row["text"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(content(&snapshot)[0]["role"], "operator");
            assert!(content(&snapshot)
                .iter()
                .all(|row| row["timestamp"] == "2026-01-01T10:00:02+00:00"));
            let followed = output_rows(&fixture.output(handle, &["--json", "--follow"]));
            assert_eq!(content(&followed), content(&snapshot));
            let tail = output_rows(&fixture.output(handle, &["--json", "--tail", "1"]));
            assert_eq!(content(&tail), vec![content(&snapshot)[1]]);
            assert!(tail.iter().any(|row| row["kind"] == "note"));
            assert_eq!(
                tree(&fixture.paths(handle).dir),
                before,
                "read mutated run state for {harness}"
            );
        }
    }
}

fn messages(rows: &[Value]) -> Vec<&str> {
    content(rows)
        .iter()
        .map(|row| row["text"].as_str().unwrap())
        .collect()
}

#[test]
fn prefix_and_full_id_handles_on_one_session_do_not_read_each_other() {
    for harness in ["claude", "codex", "pi"] {
        for home_store in [false, true] {
            if home_store && harness != "claude" {
                continue;
            }
            for prefix_first in [true, false] {
                let mut fixture = Fixture::new(harness);
                let start = fixture.header.len() as u64;
                fixture.append(&fixture.message("a", "user", "first prompt"));
                fixture.append(&fixture.message("b", "assistant", "first reply"));
                let next = fs::metadata(&fixture.recording).unwrap().len();
                fixture.append(&fixture.message("c", "user", "second prompt"));
                fixture.append(&fixture.message("d", "assistant", "second reply"));
                if home_store {
                    fixture.move_to_home_store();
                }
                let prefix = &SESSION[..28];
                let (first, second) = if prefix_first {
                    (prefix, SESSION)
                } else {
                    (SESSION, prefix)
                };
                fixture.add_run_as("first", first, start, None, true);
                fixture.add_run_as("second", second, next, None, true);
                for (handle, expected) in [
                    ("first", ["first prompt", "first reply"]),
                    ("second", ["second prompt", "second reply"]),
                ] {
                    let rows = output_rows(&fixture.output(handle, &["--json"]));
                    assert_eq!(
                        messages(&rows),
                        expected,
                        "{harness} home_store={home_store} prefix_first={prefix_first} {handle}"
                    );
                }
            }
        }
    }
}

#[test]
fn claude_fallback_resolved_peers_make_attribution_shared() {
    for prefix_first in [true, false] {
        let mut fixture = Fixture::new("claude");
        fixture.append(&fixture.message("a", "assistant", "shared message"));
        fixture.move_to_home_store();
        let prefix = &SESSION[..28];
        let (first, second) = if prefix_first {
            (prefix, SESSION)
        } else {
            (SESSION, prefix)
        };
        fixture.add_run_as("first", first, 0, None, false);
        fixture.add_run_as("second", second, 0, None, false);
        for handle in ["first", "second"] {
            let rows = output_rows(&fixture.output(handle, &["--json"]));
            assert_eq!(
                rows[0]["estimated"], true,
                "prefix_first={prefix_first} {handle}"
            );
        }
    }
}

#[test]
fn a_peer_with_an_unreadable_boundary_fails_the_read_instead_of_being_ignored() {
    let fixture = Fixture::new("claude");
    let start = fixture.header.len() as u64;
    fixture.append(&fixture.message("a", "assistant", "first reply"));
    fixture.add_run("first", start, None, true);
    fixture.add_run("second", start, None, true);
    fs::write(
        fixture.paths("second").dir.join("exchange-boundary.json"),
        "{ not json",
    )
    .unwrap();
    let output = fixture.output("first", &["--json"]);
    assert_eq!(output.status.code(), Some(1));
    let rows = rows(std::str::from_utf8(&output.stdout).unwrap());
    assert_eq!(rows[0]["availability"], "failed");
    assert!(rows[1]["reason"].as_str().unwrap().contains("second"));
}

#[test]
fn json_and_human_content_are_sanitized_bounded_and_tool_pairs_are_rendered() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message(
            "text",
            "assistant",
            &("unsafe\x1b\x07\t\u{0085}\u{202e}".to_owned() + &"x".repeat(4000)),
        ));
        fixture.append(&fixture.tool(false));
        fixture.append(&fixture.tool(true));
        fixture.add_run("run", fixture.header.len() as u64, None, true);
        fixture.end("run");
        let output = fixture.output("run", &["--json"]);
        let records = output_rows(&output);
        for row in &records {
            assert_eq!(row["schema"], "agent-delegate-exchange/1");
            safe_strings(row);
        }
        let entries = content(&records);
        assert_eq!(entries.len(), 2, "{harness}: {records:?}");
        assert_eq!(entries[0]["elided"], true);
        assert!(entries[0]["text"].as_str().unwrap().chars().count() <= 2010);
        assert_eq!(entries[1]["kind"], "tool");
        assert!(entries[1]["result"]["text"]
            .as_str()
            .unwrap()
            .contains("done␛[31m"));
        assert!(entries[1]["rendered"]
            .as_str()
            .unwrap()
            .contains("(+1 lines)"));
        let human = fixture.output("run", &[]);
        assert!(human.status.success());
        assert_eq!(
            String::from_utf8(human.stdout).unwrap(),
            records
                .iter()
                .map(|row| row["rendered"].as_str().unwrap().to_owned() + "\n")
                .collect::<String>()
        );
    }
}

#[test]
fn missing_pending_failed_and_terminal_absence_are_distinguishable_without_writes() {
    let fixture = Fixture::new("codex");
    fixture.add_run("run", fixture.header.len() as u64, None, true);
    fs::remove_file(&fixture.recording).unwrap();
    let before = tree(&fixture.paths("run").dir);
    let pending = output_rows(&fixture.output("run", &["--json"]));
    assert_eq!(pending[0]["availability"], "pending");
    assert!(pending[0]["estimated"].is_null());
    assert_eq!(
        pending[1]["reason"],
        "no exchange recorded for this run yet"
    );
    assert_eq!(tree(&fixture.paths("run").dir), before);
    fixture.end("run");
    let before = tree(&fixture.paths("run").dir);
    let absent = output_rows(&fixture.output("run", &["--json", "--follow"]));
    assert_eq!(absent[0]["availability"], "absent");
    assert_eq!(tree(&fixture.paths("run").dir), before);
    fs::write(
        &fixture.recording,
        fixture.header.clone() + &fixture.message("text", "assistant", "content"),
    )
    .unwrap();
    let boundary_path = fixture.paths("run").dir.join("exchange-boundary.json");
    let mut boundary: Value = serde_json::from_slice(&fs::read(&boundary_path).unwrap()).unwrap();
    boundary["offset"] = json!(u64::MAX);
    fs::write(&boundary_path, boundary.to_string()).unwrap();
    let failed = fixture.output("run", &["--json"]);
    assert_eq!(failed.status.code(), Some(1));
    let records = rows(std::str::from_utf8(&failed.stdout).unwrap());
    assert_eq!(records[0]["availability"], "failed");
    assert!(records[1]["reason"]
        .as_str()
        .unwrap()
        .contains("boundary is invalid"));
    assert!(!fixture.output("unknown", &["--json"]).status.success());
    for tail in ["0", "2001", "-1"] {
        assert!(!fixture.output("run", &["--tail", tail]).status.success());
    }
}

#[test]
fn legacy_shared_attribution_is_estimated_and_windowed_before_tail() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(
            &fixture
                .message("before", "assistant", "earlier excluded")
                .replace(TIME, "2026-01-01T09:00:00Z"),
        );
        fixture.append(&fixture.message("owned", "assistant", "owned message"));
        fixture.append(
            &fixture
                .message("after", "assistant", "later excluded")
                .replace(TIME, "2026-01-01T11:00:00Z"),
        );
        fixture.add_run("run", 0, None, false);
        fixture.add_run("peer", 0, None, false);
        fixture.end("run");
        let before = tree(&fixture.paths("run").dir);
        let snapshot = output_rows(&fixture.output("run", &["--json", "--tail", "1"]));
        assert_eq!(snapshot[0]["estimated"], true, "{harness}");
        assert_eq!(content(&snapshot)[0]["text"], "owned message");
        assert_eq!(content(&snapshot).len(), 1);
        let followed = output_rows(&fixture.output("run", &["--json", "--follow"]));
        assert_eq!(content(&followed), content(&snapshot));
        assert_eq!(tree(&fixture.paths("run").dir), before);
        fs::remove_dir_all(fixture.paths("peer").dir).unwrap();
        let exclusive = output_rows(&fixture.output("run", &["--json"]));
        assert_eq!(exclusive[0]["estimated"], false);
        assert_eq!(content(&exclusive).len(), 3);
    }
}

#[test]
fn follow_advances_complete_records_and_reports_late_tool_results_honestly() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message("first", "assistant", "first message"));
        fixture.append(&fixture.tool(false));
        fixture.add_run("run", fixture.header.len() as u64, None, true);
        let before = tree(&fixture.paths("run").dir);
        let (mut follower, output_path) = fixture.follow("run");
        await_text(&output_path, "fixture␛tool");
        assert_eq!(
            tree(&fixture.paths("run").dir),
            before,
            "live follow mutated {harness}"
        );
        let second = fixture.message("second", "assistant", "second message");
        let split = second.len() / 2;
        fixture.append(&second[..split]);
        thread::sleep(Duration::from_millis(350));
        assert!(!fs::read_to_string(&output_path)
            .unwrap()
            .contains("second message"));
        // Previously consumed records would stop a fresh scan at this timestamp.
        let poisoned = fs::read_to_string(&fixture.recording)
            .unwrap()
            .replace(TIME, "9999-01-01T10:00:02Z");
        fs::write(&fixture.recording, poisoned).unwrap();
        fixture.append(&second[split..]);
        fixture.append(&fixture.tool(true));
        await_text(&output_path, "second message");
        await_text(&output_path, "done␛");
        fixture.end("run");
        let before = tree(&fixture.paths("run").dir);
        follower.finish();
        let records = rows(&fs::read_to_string(&output_path).unwrap());
        assert_eq!(records.last().unwrap()["terminal"], true);
        let entries = content(&records);
        assert_eq!(entries.len(), 4, "{harness}");
        assert!(entries[1]["result"].is_null());
        assert_eq!(entries[3]["name"], "result");
        assert_ne!(entries[1]["id"], entries[3]["id"]);
        assert_eq!(
            tree(&fixture.paths("run").dir),
            before,
            "terminal follow consumed {harness}"
        );
    }
}

#[test]
fn record_span_follow_falls_back_to_bounded_snapshots() {
    let fixture = Fixture::new("claude");
    fixture.append(&fixture.message("first", "assistant", "first message"));
    fixture.append(&fixture.tool(false));
    fixture.add_run("run", 0, None, true);
    let path = fixture.paths("run").dir.join("exchange-boundary.json");
    let mut boundary: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    boundary["record_mode"] = json!(true);
    fs::write(path, boundary.to_string()).unwrap();
    let (mut follower, output_path) = fixture.follow("run");
    await_text(&output_path, "first message");
    await_text(&output_path, "fixture␛tool");
    fixture.append(&fixture.message("second", "assistant", "second message"));
    fixture.append(&fixture.tool(true));
    await_text(&output_path, "second message");
    await_text(&output_path, "done␛");
    fixture.end("run");
    let before = tree(&fixture.paths("run").dir);
    follower.finish();
    let records = rows(&fs::read_to_string(output_path).unwrap());
    assert_eq!(records[0]["reader"], "snapshot-fallback");
    let entries = content(&records);
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[1]["id"], entries[2]["id"]);
    assert!(entries[1]["result"].is_null());
    assert!(entries[2]["result"].is_object());
    assert_eq!(tree(&fixture.paths("run").dir), before);
}

#[test]
fn confirmed_codex_turn_waits_for_recording_and_drains_final_append() {
    let fixture = Fixture::new("codex");
    fixture.append(&fixture.message("prior", "assistant", "other run excluded"));
    let start = fs::metadata(&fixture.recording).unwrap().len();
    fixture.add_run("run", start, None, true);
    let paths = fixture.paths("run");
    let mut meta: Value = serde_json::from_slice(&fs::read(&paths.meta).unwrap()).unwrap();
    meta["argv"] = json!(["app-server"]);
    fs::write(&paths.meta, meta.to_string()).unwrap();
    let pending = output_rows(&fixture.output("run", &["--json"]));
    assert_eq!(pending[0]["availability"], "pending");
    assert!(pending[1]["reason"]
        .as_str()
        .unwrap()
        .contains("not confirmed"));
    let boundary_path = paths.dir.join("exchange-boundary.json");
    let mut boundary: Value = serde_json::from_slice(&fs::read(&boundary_path).unwrap()).unwrap();
    boundary["turn_id"] = json!("owned-turn");
    fs::write(&boundary_path, boundary.to_string()).unwrap();
    let (mut follower, output_path) = fixture.follow("run");
    await_text(&output_path, "has not been recorded yet");
    fixture.append(&line(json!({"type":"event_msg","timestamp":TIME,"payload":{"type":"task_started","turn_id":"owned-turn"}})));
    fixture.append(&fixture.message("owned", "assistant", "final owned message"));
    fixture.append(&line(json!({"type":"event_msg","timestamp":TIME,"payload":{"type":"task_complete","turn_id":"owned-turn"}})));
    fixture.append(&fixture.message("later", "assistant", "later excluded"));
    fixture.end("run");
    let before = tree(&paths.dir);
    follower.finish();
    let records = rows(&fs::read_to_string(output_path).unwrap());
    assert_eq!(content(&records).len(), 1);
    assert_eq!(content(&records)[0]["text"], "final owned message");
    assert_eq!(
        records
            .iter()
            .rfind(|row| row["kind"] == "metadata")
            .unwrap()["terminal"],
        true
    );
    assert_eq!(tree(&paths.dir), before);
}

#[test]
fn missing_live_recording_can_appear_without_consuming_or_claiming() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.add_run("run", fixture.header.len() as u64, None, true);
        fs::remove_file(&fixture.recording).unwrap();
        let before = tree(&fixture.paths("run").dir);
        let (mut follower, output_path) = fixture.follow("run");
        await_text(&output_path, "no exchange recorded for this run yet");
        assert_eq!(tree(&fixture.paths("run").dir), before);
        fs::write(
            &fixture.recording,
            fixture.header.clone() + &fixture.message("text", "assistant", "recording appeared"),
        )
        .unwrap();
        await_text(&output_path, "recording appeared");
        fixture.end("run");
        let before = tree(&fixture.paths("run").dir);
        follower.finish();
        let records = rows(&fs::read_to_string(output_path).unwrap());
        assert_eq!(content(&records).len(), 1, "{harness}");
        assert_eq!(records.last().unwrap()["availability"], "available");
        assert_eq!(tree(&fixture.paths("run").dir), before);
    }
}

#[test]
fn oversized_source_records_fail_with_bounded_diagnostics() {
    let fixture = Fixture::new("claude");
    fixture.append(&fixture.message("large", "assistant", &"x".repeat(4 * 1024 * 1024)));
    fixture.add_run("run", 0, None, true);
    fixture.end("run");
    let before = tree(&fixture.paths("run").dir);
    for args in [&["--json"][..], &["--json", "--follow"][..], &[][..]] {
        let output = fixture.output("run", args);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.len() < 2000);
        assert!(std::str::from_utf8(&output.stdout)
            .unwrap()
            .contains("exchange record exceeds its read bound"));
    }
    assert_eq!(tree(&fixture.paths("run").dir), before);
}

#[test]
fn result_consumers_can_read_long_final_messages_without_expanding_viewer_defaults() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        let final_answer = "é".repeat(5900) + "\nClosing recommendation.";
        fixture.append(&fixture.message("prior", "assistant", "Intermediate narration"));
        fixture.append(&fixture.message("final", "assistant", &final_answer));
        fixture.add_run("run", fixture.header.len() as u64, None, true);
        fixture.end("run");
        let before = tree(&fixture.paths("run").dir);
        let default = output_rows(&fixture.output("run", &["--json"]));
        assert!(content(&default).last().unwrap()["elided"]
            .as_bool()
            .unwrap());
        let result = output_rows(&fixture.output(
            "run",
            &["--json", "--message-chars", "51200", "--tail", "20"],
        ));
        let last = *content(&result).last().unwrap();
        assert_eq!(last["text"], final_answer);
        assert_eq!(last["elided"], false);
        assert_eq!(result[0]["message_chars"], 51200);
        assert_eq!(before, tree(&fixture.paths("run").dir));
        for invalid in ["0", "51201"] {
            assert!(!fixture
                .output("run", &["--message-chars", invalid])
                .status
                .success());
        }
    }
}

#[test]
fn tail_biased_message_bounds_preserve_closing_text_and_disclose_elision() {
    let fixture = Fixture::new("pi");
    fixture.append(&fixture.message(
        "long",
        "assistant",
        &("old text ".repeat(7000) + "Closing recommendation."),
    ));
    fixture.add_run("run", fixture.header.len() as u64, None, true);
    fixture.end("run");
    let before = tree(&fixture.paths("run").dir);
    let result = output_rows(&fixture.output(
        "run",
        &["--json", "--message-tail", "--message-chars", "51200"],
    ));
    let last = *content(&result).last().unwrap();
    assert!(last["text"]
        .as_str()
        .unwrap()
        .ends_with("Closing recommendation."));
    assert!(last["text"]
        .as_str()
        .unwrap()
        .starts_with("… [earlier text elided]"));
    assert_eq!(last["elided"], true);
    assert_eq!(result[0]["message_tail"], true);
    assert_eq!(before, tree(&fixture.paths("run").dir));
}

#[test]
fn legacy_prefix_streams_initial_and_appended_messages_for_every_file_backend() {
    use agent_delegate::exchange::{Body, Limits, RunCursor, Stores};
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message("first", "assistant", "initial prefix message"));
        fixture.add_run("prefix-run", 0, None, false);
        let paths = fixture.paths("prefix-run");
        paths
            .modify_meta(|meta| meta.session_id = Some(SESSION[..28].into()))
            .unwrap();
        let root = fixture.root.join(match harness {
            "claude" => "claude/projects",
            "codex" => "codex/sessions",
            "pi" => "pi/sessions",
            _ => unreachable!(),
        });
        let stores = Stores::rooted(harness, &root).unwrap();
        let texts = |exchange: agent_delegate::exchange::Exchange| {
            exchange
                .entries
                .into_iter()
                .filter_map(|entry| {
                    if let Body::Message(message) = entry.body {
                        Some(message.text)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            texts(stores.read_run(&paths, Limits::default()).unwrap()),
            ["initial prefix message"]
        );
        let mut cursor = RunCursor::default();
        assert_eq!(
            texts(
                stores
                    .read_updates(&paths, Limits::default(), &mut cursor)
                    .unwrap()
            ),
            ["initial prefix message"]
        );
        fixture.append(&fixture.message("second", "assistant", "appended prefix message"));
        assert_eq!(
            texts(
                stores
                    .read_updates(&paths, Limits::default(), &mut cursor)
                    .unwrap()
            ),
            ["appended prefix message"]
        );
    }
}

#[test]
fn legacy_prefix_captures_resume_and_fork_boundaries_for_every_file_backend() {
    use agent_delegate::exchange::Stores;
    for harness in ["claude", "codex", "pi"] {
        for mode in [
            agent_delegate::RunMode::Resume,
            agent_delegate::RunMode::Fork,
        ] {
            let fixture = Fixture::new(harness);
            fixture.append(&fixture.message("inherited", "assistant", "inherited message"));
            fixture.add_run("boundary", 0, None, false);
            let paths = fixture.paths("boundary");
            paths
                .modify_meta(|meta| {
                    meta.mode = mode;
                    meta.session_id = Some(SESSION[..28].into());
                })
                .unwrap();
            let root = fixture
                .recording
                .ancestors()
                .find(|path| {
                    path.file_name().is_some_and(|name| {
                        name == if harness == "claude" {
                            "projects"
                        } else {
                            "sessions"
                        }
                    })
                })
                .unwrap();
            Stores::rooted(harness, root)
                .unwrap()
                .record_start(&paths)
                .unwrap();
            let boundary: Value = serde_json::from_slice(
                &fs::read(paths.dir.join("exchange-boundary.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                boundary["path"],
                fixture.recording.to_str().unwrap(),
                "{harness} {mode:?}"
            );
            assert_eq!(
                boundary["offset"],
                fs::metadata(&fixture.recording).unwrap().len()
            );
            assert!(boundary["unavailable"].is_null());
            assert_eq!(boundary["session_id"], SESSION);
            paths
                .modify_meta(|meta| meta.session_id = Some(SESSION.into()))
                .unwrap();
            fixture.append(&fixture.message("endpoint", "assistant", "run message"));
            Stores::rooted(harness, root)
                .unwrap()
                .record_end(&paths, chrono::Utc::now())
                .unwrap();
            let endpoint: Value = serde_json::from_slice(
                &fs::read(paths.dir.join("exchange-boundary.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                endpoint["end"],
                fs::metadata(&fixture.recording).unwrap().len()
            );
            assert_eq!(endpoint["end_path"], fixture.recording.to_str().unwrap());
            let exchange = Stores::rooted(harness, root)
                .unwrap()
                .read_run(&paths, Default::default())
                .unwrap();
            let messages: Vec<_> = exchange
                .entries
                .iter()
                .filter_map(|entry| {
                    if let agent_delegate::exchange::Body::Message(message) = &entry.body {
                        Some(message.text.as_str())
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(messages, ["run message"]);

            if mode == agent_delegate::RunMode::Fork {
                assert_eq!(boundary["after_record"], "inherited");
            }
        }
    }
}

#[test]
fn legacy_prefix_status_resolves_and_refuses_ambiguity_for_every_file_backend() {
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        fixture.append(&fixture.message("first", "assistant", "fixture message"));
        fixture.add_run("status", 0, None, false);
        let paths = fixture.paths("status");
        paths
            .modify_meta(|meta| meta.session_id = Some(SESSION[..28].into()))
            .unwrap();
        let status = || {
            let output = fixture
                .command_for("status", "status")
                .arg("--json")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            serde_json::from_slice::<Value>(&output.stdout).unwrap()
        };
        assert_eq!(
            status()["backend_session_file"]["state"],
            "found",
            "{harness}"
        );
        let other = SESSION.replace("000000000001", "000000000002");
        let second = fixture.recording.with_file_name(
            fixture
                .recording
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .replace(SESSION, &other),
        );
        fs::write(
            second,
            fs::read_to_string(&fixture.recording)
                .unwrap()
                .replace(SESSION, &other),
        )
        .unwrap();
        assert_eq!(
            status()["backend_session_file"]["state"],
            "unavailable",
            "{harness}"
        );
        paths
            .modify_meta(|meta| meta.session_id = Some(SESSION.into()))
            .unwrap();
        assert_eq!(
            status()["backend_session_file"]["state"],
            "found",
            "{harness}"
        );
    }
}

const ISOLATED_BOUNDARY_READS: &str = "isolated_boundary_capture_reads_only_candidate_openings";

#[test]
fn boundary_capture_on_large_prefix_candidates_reads_only_candidate_openings() {
    // The byte count is process-wide, so it runs in a child where no sibling test reads files.
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            ISOLATED_BOUNDARY_READS,
            "--nocapture",
            "--test-threads=1",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "isolated boundary read count failed:\nstdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The isolated half of the large-candidate boundary test.
///
/// Boundary capture resolves identity and locators from bounded candidate
/// openings, so the bytes it reads do not grow with the length of the
/// candidates sharing a prefix. Reporting an ambiguous prefix reads only the
/// candidates' openings; exact endpoints read the selected recording once for a
/// resume and once more for a fork's inherited turns. Decoding a transcript to
/// resolve it reads that transcript whole.
#[test]
#[ignore]
fn isolated_boundary_capture_reads_only_candidate_openings() {
    use agent_delegate::exchange::Stores;
    for harness in ["claude", "codex", "pi"] {
        let fixture = Fixture::new(harness);
        let content = fixture.header.clone()
            + &fixture.message("opening", "assistant", "opening message")
            + &fixture.message("history", "assistant", &"x".repeat(4 * 1024 * 1024 - 2048));
        let recording = content.len() as u64;
        fs::write(&fixture.recording, &content).unwrap();
        for index in 2..=65 {
            let id = format!("00000000-0000-4000-8000-{index:012}");
            let name = fixture
                .recording
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .replace(SESSION, &id);
            fs::write(
                fixture.recording.with_file_name(name),
                content.replace(SESSION, &id),
            )
            .unwrap();
        }
        fixture.add_run("large-boundary", 0, None, false);
        let paths = fixture.paths("large-boundary");
        paths
            .modify_meta(|meta| {
                meta.mode = agent_delegate::RunMode::Resume;
                meta.session_id = Some(SESSION[..SESSION.len() - 1].into());
            })
            .unwrap();
        let root = fixture
            .recording
            .ancestors()
            .find(|path| {
                path.file_name().is_some_and(|name| {
                    name == if harness == "claude" {
                        "projects"
                    } else {
                        "sessions"
                    }
                })
            })
            .unwrap();
        let stores = Stores::rooted(harness, root).unwrap();
        let before = bytes_read();
        // The prefix is ambiguous; discovery must report that without decoding every transcript.
        assert!(stores.record_start(&paths).is_err());
        let read = bytes_read() - before;
        assert!(
            read < 2 * recording,
            "{harness}: ambiguous prefix read {read} bytes of 65 recordings of {recording}"
        );
        for (mode, passes) in [
            (agent_delegate::RunMode::Resume, 1),
            (agent_delegate::RunMode::Fork, 2),
        ] {
            paths
                .modify_meta(|meta| meta.session_id = Some(SESSION.into()))
                .unwrap();
            paths.modify_meta(|meta| meta.mode = mode).unwrap();
            let before = bytes_read();
            stores.record_start(&paths).unwrap();
            stores.record_end(&paths, chrono::Utc::now()).unwrap();
            let read = bytes_read() - before;
            assert!(
                read < passes * recording + recording / 2,
                "{harness} {mode:?}: exact capture read {read} bytes of a {recording}-byte recording"
            );
            let boundary: Value = serde_json::from_slice(
                &fs::read(paths.dir.join("exchange-boundary.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(boundary["offset"], content.len());
            assert_eq!(boundary["end"], content.len());
        }
    }
}

// Bytes this process has read through read(2) and its relatives, page cache included.
fn bytes_read() -> u64 {
    let io = fs::read_to_string("/proc/self/io").unwrap();
    io.lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn resume_capture_and_reader_reject_conflicting_claude_tail_identity() {
    use agent_delegate::exchange::Stores;
    let fixture = Fixture::new("claude");
    fixture.append(&fixture.message("opening", "assistant", "opening message"));
    fixture.append(&fixture.message("padding", "assistant", &"x".repeat(2 * 1024 * 1024)));
    let conflicting = fixture
        .message("conflicting", "assistant", "conflicting message")
        .replace(SESSION, "00000000-0000-4000-8000-000000000002");
    fixture.append(&conflicting);
    fixture.add_run("conflicting-tail", 0, None, false);
    let stores = Stores::rooted("claude", fixture.root.join("claude/projects")).unwrap();
    let reader = stores
        .read("claude", SESSION, Default::default())
        .unwrap_err();
    assert!(format!("{reader:#}").contains("native session ID"));
    let capture = stores
        .record_start(&fixture.paths("conflicting-tail"))
        .unwrap_err();
    assert!(format!("{capture:#}").contains("native session ID"));
    assert!(!fixture
        .paths("conflicting-tail")
        .dir
        .join("exchange-boundary.json")
        .exists());
}

#[test]
fn fork_capture_for_header_identity_decodes_only_selected_large_recording() {
    use agent_delegate::exchange::Stores;
    let fixture = Fixture::new("claude");
    let content = fixture.message("opening", "assistant", "opening message")
        + &fixture.message("history", "assistant", &"x".repeat(4 * 1024 * 1024 - 2048));
    fs::write(&fixture.recording, &content).unwrap();
    for index in 2..=65 {
        let id = format!("00000000-0000-4000-8000-{index:012}");
        fs::write(
            fixture.recording.with_file_name(format!("{id}.jsonl")),
            content.replace(SESSION, &id),
        )
        .unwrap();
    }
    let alias = fixture.recording.with_file_name("alias.jsonl");
    fs::rename(&fixture.recording, &alias).unwrap();
    fixture.add_run("alias-fork", 0, None, false);
    let paths = fixture.paths("alias-fork");
    paths
        .modify_meta(|meta| meta.mode = agent_delegate::RunMode::Fork)
        .unwrap();
    let stores = Stores::rooted("claude", fixture.root.join("claude/projects")).unwrap();
    let reads = RecordingReads::new(alias.parent().unwrap());
    stores.record_start(&paths).unwrap();
    let counts = reads.counts();
    assert!(counts[&alias] > 1, "the selected transcript must be read");
    for (path, count) in counts.iter().filter(|(path, _)| **path != alias) {
        assert_eq!(
            *count,
            1,
            "only the discovery header may be read: {}",
            path.display()
        );
    }
    let boundary: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("exchange-boundary.json")).unwrap())
            .unwrap();
    assert_eq!(boundary["path"], alias.to_str().unwrap());
    assert_eq!(boundary["session_id"], SESSION);
    assert_eq!(boundary["after_record"], "history");
    assert!(boundary["unavailable"].is_null());
}

fn conflicting_fork_header(harness: &str) {
    use agent_delegate::exchange::Stores;
    let fixture = Fixture::new(harness);
    fixture.append(&fixture.message("padding", "assistant", &"x".repeat(2 * 1024 * 1024)));
    fixture.append(
        &fixture
            .header
            .replace(SESSION, "00000000-0000-4000-8000-000000000002"),
    );
    fixture.append(&fixture.message("last", "assistant", "last message"));
    fixture.add_run("conflicting-fork", 0, None, false);
    let paths = fixture.paths("conflicting-fork");
    paths
        .modify_meta(|meta| meta.mode = agent_delegate::RunMode::Fork)
        .unwrap();
    let stores = Stores::rooted(harness, fixture.root.join(format!("{harness}/sessions"))).unwrap();
    assert!(
        fs::metadata(&fixture.recording).unwrap().len()
            < agent_tapes_core::backend::DEFAULT_READ_BYTES
    );
    let reader = stores
        .read(harness, SESSION, Default::default())
        .unwrap_err();
    assert!(
        format!("{reader:#}").contains("identity"),
        "{harness}: {reader:#}"
    );
    let capture = stores.record_start(&paths).unwrap_err();
    assert!(
        format!("{capture:#}").contains("identity"),
        "{harness}: {capture:#}"
    );
    assert!(
        !paths.dir.join("exchange-boundary.json").exists(),
        "{harness}"
    );
}

#[test]
fn fork_capture_rejects_conflicting_codex_headers() {
    conflicting_fork_header("codex");
}

#[test]
fn fork_capture_rejects_conflicting_pi_headers() {
    conflicting_fork_header("pi");
}

// IN_OPEN and IN_CLOSE_NOWRITE alternate, preventing coalesced open events.
struct RecordingReads {
    events: fs::File,
    paths: BTreeMap<i32, PathBuf>,
}

impl RecordingReads {
    fn new(directory: &Path) -> Self {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0, "{}", std::io::Error::last_os_error());
        let events = unsafe { fs::File::from_raw_fd(fd) };
        let mut paths = BTreeMap::new();
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            let watch = unsafe {
                libc::inotify_add_watch(fd, name.as_ptr(), libc::IN_OPEN | libc::IN_CLOSE_NOWRITE)
            };
            assert!(watch >= 0, "{}", std::io::Error::last_os_error());
            paths.insert(watch, path);
        }
        Self { events, paths }
    }

    fn counts(mut self) -> BTreeMap<PathBuf, usize> {
        let mut counts: BTreeMap<_, _> =
            self.paths.values().cloned().map(|path| (path, 0)).collect();
        let mut bytes = [0u8; 64 * 1024];
        loop {
            let length = match self.events.read(&mut bytes) {
                Ok(length) => length,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("{error}"),
            };
            assert!(length > 0);
            let mut offset = 0;
            while offset < length {
                let event = unsafe {
                    std::ptr::read_unaligned(
                        bytes.as_ptr().add(offset).cast::<libc::inotify_event>(),
                    )
                };
                assert_eq!(event.mask & libc::IN_Q_OVERFLOW, 0);
                if event.mask & libc::IN_OPEN != 0 {
                    *counts.get_mut(&self.paths[&event.wd]).unwrap() += 1;
                }
                offset += std::mem::size_of::<libc::inotify_event>() + event.len as usize;
            }
        }
        counts
    }
}
