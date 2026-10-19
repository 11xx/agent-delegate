//! A user-facing command whose stdout reader goes away ends quietly.

mod common;

use agent_delegate::{
    deadline_from, FirstArtifact, FirstArtifactKind, RunMeta, RunMode, RunPaths, RunStore,
    DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

static TEST_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Size of the multi-megabyte logs the tests write.
const LARGE_LOG_BYTES: usize = 5 * 1024 * 1024;

struct StoreFixture {
    root: PathBuf,
    store: RunStore,
}

impl StoreFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/cli-output-bounds-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let store = RunStore::new(root.join("agent-delegate"));
        Self { root, store }
    }

    fn record(&self, label: &str) -> RunPaths {
        let started = Utc::now();
        let paths = self.store.create_run(Some(label), "pi").unwrap();
        paths.write_brief("fixture brief").unwrap();
        paths
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                codex_daemon: None,
                memory: None,
                route: common::resolved_route(
                    "extract",
                    "pi",
                    r#"{"backend":"pi","effort":"low","model":"bounds-model","profile":"extract",
                        "provider":"local","route_version":"test","stability":"stable"}"#,
                ),
                backend: "pi".to_owned(),
                mode: RunMode::Run,
                program: "/bin/true".to_owned(),
                argv: Vec::new(),
                cwd: self.root.clone(),
                repo: self.root.clone(),
                brief_path: paths.brief.clone(),
                brief_source: "-".to_owned(),
                label: label.to_owned(),
                caller: None,
                caller_candidates: Vec::new(),
                session_id: None,
                child_pid: None,
                child_start_time_ticks: None,
                supervisor_pid: None,
                supervisor_start_time_ticks: None,
                cancel_commands: Vec::new(),
                cancel_signal_command_id: None,
                cancel_signal_sent: None,
                start_timestamp: started,
                first_output_deadline: deadline_from(started, DEFAULT_FIRST_OUTPUT_TIMEOUT),
                first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
                stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
                first_artifact: Some(FirstArtifact {
                    kind: FirstArtifactKind::LogBytes,
                    appeared_at: started,
                }),
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                report_path: None,
                arc: None,
                lifecycle: None,
            })
            .unwrap();
        paths
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("XDG_STATE_HOME", &self.root)
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"))
            .env_remove("CODEX_THREAD_ID");
        command
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn append(path: &Path, bytes: &[u8]) {
    OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn large_log_body() -> Vec<u8> {
    let line = b"assistant: a line of retained output that nobody appends to\n";
    line.iter()
        .copied()
        .cycle()
        .take(LARGE_LOG_BYTES / line.len() * line.len())
        .collect()
}

/// Runs `command` with stdout on a one-page pipe, reads one line, closes the
/// reader while the command still has output to write, and returns how the
/// command ended and what it printed on stderr.
fn run_into_reader_that_closes_after_one_line(
    command: &mut Command,
) -> (std::process::ExitStatus, String) {
    let mut fds = [0; 2];
    // SAFETY: `fds` has room for the two descriptors pipe2 writes.
    assert_eq!(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
    // SAFETY: pipe2 succeeded, so both descriptors are open and owned here.
    let (reader, writer) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    // SAFETY: F_SETPIPE_SZ only resizes the pipe behind an open descriptor.
    let page = unsafe { libc::fcntl(fds[1], libc::F_SETPIPE_SZ, 4096) };
    assert!(page > 0, "the pipe is resized to one page");

    let child = command
        .stdout(Stdio::from(writer))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = File::from(reader);
    let mut byte = [0u8; 1];
    loop {
        assert_eq!(reader.read(&mut byte).unwrap(), 1, "a first line arrives");
        if byte[0] == b'\n' {
            break;
        }
    }
    drop(reader);
    let output = child.wait_with_output().unwrap();
    (
        output.status,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn assert_ended_quietly(what: &str, status: std::process::ExitStatus, stderr: &str) {
    assert_eq!(stderr, "", "{what} printed nothing on stderr");
    assert_eq!(
        status.signal(),
        Some(libc::SIGPIPE),
        "{what} ended by SIGPIPE like cat: {status}"
    );
}

/// `status` piped into a reader that closes after one line ends by SIGPIPE
/// with an empty stderr. Rust ignores SIGPIPE, so the closed pipe would
/// otherwise surface as a `println!` panic.
#[test]
fn status_ends_quietly_when_its_reader_closes_after_one_line() {
    let fixture = StoreFixture::new();
    for index in 0..80 {
        fixture.record(&format!("open-run-{index}"));
    }
    let full = fixture.command().arg("status").output().unwrap();
    assert!(
        full.stdout.len() > 4 * 4096,
        "status prints several pages: {} bytes",
        full.stdout.len()
    );

    let mut status = fixture.command();
    status.arg("status");
    let (exit, stderr) = run_into_reader_that_closes_after_one_line(&mut status);
    assert_ended_quietly("status", exit, &stderr);
}

/// The guide, a long formatted print, ends the same way.
#[test]
fn guide_ends_quietly_when_its_reader_closes_after_one_line() {
    let fixture = StoreFixture::new();
    let (exit, stderr) = run_into_reader_that_closes_after_one_line(&mut fixture.command());
    assert_ended_quietly("the guide", exit, &stderr);
}

/// `log` writes the log's raw bytes and ends the same way instead of
/// reporting the broken pipe as an error.
#[test]
fn log_ends_quietly_when_its_reader_closes_after_one_line() {
    let fixture = StoreFixture::new();
    let paths = fixture.record("large-log");
    append(&paths.log, &large_log_body());
    let mut log = fixture.command();
    log.args(["log", &paths.handle]);
    let (exit, stderr) = run_into_reader_that_closes_after_one_line(&mut log);
    assert_ended_quietly("log", exit, &stderr);
}
