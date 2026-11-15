//! Bounds on what user-facing commands read and how they end on their output:
//! following a run log reads only the appended bytes, and a command whose
//! stdout reader goes away ends quietly.

mod common;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::{
    deadline_from, spawn_detached_with_supervisor, FirstArtifact, FirstArtifactKind, RunMeta,
    RunMode, RunPaths, RunStore, DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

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
                consumer: None,
                t3_thread: None,
                session_id: None,
                child_pid: None,
                child_start_time_ticks: None,
                supervisor_pid: None,
                supervisor_start_time_ticks: None,
                supervisor_unit: None,
                shared_helpers: Vec::new(),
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
                hosted: None,
            })
            .unwrap();
        paths
    }

    /// A live run whose child writes nothing, so its log changes only when a
    /// test writes it.
    fn launch_silent(&self) -> RunPaths {
        let paths = self.record("silent");
        let meta = paths
            .modify_meta(|meta| {
                meta.program = "/bin/sleep".into();
                meta.argv = vec!["60".into()];
            })
            .unwrap();
        agent_delegate::events::dispatch(&paths, &meta).unwrap();
        spawn_detached_with_supervisor(Path::new(env!("CARGO_BIN_EXE_agent-delegate")), &paths)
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

    fn cancel(&self, paths: &RunPaths) {
        let _ = self.command().args(["cancel", &paths.handle]).output();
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

fn rchar(child: &Child) -> u64 {
    let io = fs::read_to_string(format!("/proc/{}/io", child.id())).unwrap();
    io.lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .expect("rchar in /proc/<pid>/io")
        .parse()
        .unwrap()
}

fn wait_until(what: &str, timeout: Duration, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < timeout, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// A follower of an unchanged multi-megabyte log reads it once to print it,
/// then reads only appended bytes. Rereading the whole log on every 200 ms
/// poll would read it about fifteen times over the measured three seconds.
fn assert_follower_reads_only_appended_bytes(follow_args: &[&str]) {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_silent();
    append(&paths.log, &large_log_body());
    let log_len = fs::metadata(&paths.log).unwrap().len();
    let stdout_path = fixture.root.join("followed.out");

    let mut args = vec![follow_args[0], paths.handle.as_str()];
    args.extend(&follow_args[1..]);
    let mut follower = fixture
        .command()
        .args(&args)
        .stdout(File::create(&stdout_path).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_until("the initial log dump", Duration::from_secs(30), || {
        fs::metadata(&stdout_path).unwrap().len() >= log_len
    });
    let before = rchar(&follower);
    thread::sleep(Duration::from_secs(3));
    assert!(
        follower.try_wait().unwrap().is_none(),
        "the follower is still following the live run"
    );
    let read = rchar(&follower) - before;

    append(&paths.log, b"appended after the measurement\n");
    wait_until("the appended line", Duration::from_secs(10), || {
        fs::metadata(&stdout_path).unwrap().len() > log_len
    });
    let _ = follower.kill();
    let _ = follower.wait();
    fixture.cancel(&paths);

    assert!(
        read < log_len / 10,
        "{} read {read} bytes in 3 s while its {log_len}-byte log was unchanged",
        follow_args.join(" ")
    );
    assert_eq!(
        fs::read(&stdout_path).unwrap(),
        fs::read(&paths.log).unwrap(),
        "the follower printed the log exactly once, including the appended line"
    );
}

#[test]
fn wait_follow_reads_only_appended_bytes_of_an_unchanged_large_log() {
    assert_follower_reads_only_appended_bytes(&["wait", "--follow"]);
}

#[test]
fn log_follow_reads_only_appended_bytes_of_an_unchanged_large_log() {
    assert_follower_reads_only_appended_bytes(&["log", "--follow"]);
}

/// A followed log that is replaced by a longer file, or truncated, is printed
/// again from its start after a notice on stderr. Continuing from the stale
/// offset would print the replacement's tail without its head.
#[test]
fn wait_follow_restarts_a_replaced_or_truncated_log_from_its_start() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_silent();
    let original = b"original line\n";
    append(&paths.log, original);
    let stdout_path = fixture.root.join("followed.out");
    let stderr_path = fixture.root.join("followed.err");
    let mut follower = fixture
        .command()
        .args(["wait", &paths.handle, "--follow"])
        .stdout(File::create(&stdout_path).unwrap())
        .stderr(File::create(&stderr_path).unwrap())
        .spawn()
        .unwrap();
    // Waits for at least `expected` bytes, then a few more polls, so a
    // follower that prints the wrong bytes shows them in the comparison.
    let printed = |expected: &[u8]| {
        let started = Instant::now();
        while fs::metadata(&stdout_path).unwrap().len() < expected.len() as u64
            && started.elapsed() < Duration::from_secs(10)
        {
            thread::sleep(Duration::from_millis(50));
        }
        thread::sleep(Duration::from_millis(500));
        String::from_utf8_lossy(&fs::read(&stdout_path).unwrap()).into_owned()
    };
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();

    assert_eq!(printed(original), text(original));

    let replacement = b"replacement head\nreplacement tail\n";
    let staged = fixture.root.join("log.next");
    fs::write(&staged, replacement).unwrap();
    fs::rename(&staged, &paths.log).unwrap();
    let after_replacement = [&original[..], replacement].concat();
    assert_eq!(printed(&after_replacement), text(&after_replacement));

    fs::write(&paths.log, b"reset\n").unwrap();
    let after_truncation = [&after_replacement[..], b"reset\n"].concat();
    assert_eq!(printed(&after_truncation), text(&after_truncation));
    let _ = follower.kill();
    let _ = follower.wait();
    fixture.cancel(&paths);

    let stderr = fs::read_to_string(&stderr_path).unwrap();
    let notice = format!(
        "followed log {} was truncated or replaced; following it from its start",
        paths.log.display()
    );
    assert_eq!(stderr.matches(&notice).count(), 2, "stderr: {stderr}");
}

/// A followed log that is removed and created again, as rotation by unlink
/// does, keeps the follower running and is printed from its start once it
/// exists. Treating the missing log as an error would end `wait` mid-run.
#[test]
fn wait_follow_outlasts_a_log_that_is_briefly_missing() {
    let fixture = StoreFixture::new();
    let paths = fixture.launch_silent();
    append(&paths.log, b"before rotation\n");
    let stdout_path = fixture.root.join("followed.out");
    let stderr_path = fixture.root.join("followed.err");
    let mut follower = fixture
        .command()
        .args(["wait", &paths.handle, "--follow"])
        .stdout(File::create(&stdout_path).unwrap())
        .stderr(File::create(&stderr_path).unwrap())
        .spawn()
        .unwrap();
    wait_until("the first line", Duration::from_secs(10), || {
        fs::read(&stdout_path).unwrap() == b"before rotation\n"
    });

    fs::remove_file(&paths.log).unwrap();
    thread::sleep(Duration::from_secs(1));
    let running = follower.try_wait().unwrap().is_none();
    fs::write(&paths.log, b"after rotation\n").unwrap();
    if running {
        wait_until("the recreated log", Duration::from_secs(10), || {
            fs::read(&stdout_path).unwrap().len() >= 31
        });
    }
    let _ = follower.kill();
    let _ = follower.wait();
    fixture.cancel(&paths);

    assert!(
        running,
        "the follower kept running while the log was missing; stderr: {}",
        fs::read_to_string(&stderr_path).unwrap()
    );
    assert_eq!(
        fs::read_to_string(&stdout_path).unwrap(),
        "before rotation\nafter rotation\n"
    );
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

/// Every guide topic at once, a long formatted print, ends the same way.
#[test]
fn guide_ends_quietly_when_its_reader_closes_after_one_line() {
    let fixture = StoreFixture::new();
    let mut guide = fixture.command();
    guide.args(["guide", "--all"]);
    let (exit, stderr) = run_into_reader_that_closes_after_one_line(&mut guide);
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
