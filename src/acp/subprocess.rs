//! The subprocesses the front starts, and what may leave the front.
//!
//! A process T3 starts carries T3's MCP credential and thread in its
//! environment ([`T3_VARIABLES`]). Before serving, the front moves them out
//! of its environment into memory ([`withhold_t3_variables`], read back with
//! [`t3_variable`]), so no process anything in the front starts, a library's
//! included, inherits them. Every subprocess the front starts itself, the
//! launcher of runs included, is built by [`child_command`], which removes
//! them as well. Only a T3 bridge call restores its endpoint and authorization.
//! The helper also removes the variables naming a harness session the front runs
//! inside ([`HARNESS_SESSION_VARIABLES`]). Text that leaves the front, on stdout or stderr, passes
//! [`redact`], which replaces the credential's value wherever a subprocess
//! or anything else put it.

use std::ffi::OsStr;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use super::seam::Cancel;

/// The variables T3 gives the process it starts: its MCP endpoint, the
/// credential for it, the node binary and entry point of its bridge, its npm
/// launcher path, and the thread the process serves.
pub const T3_VARIABLES: [&str; 6] = [
    "T3_ACP_MCP_AUTHORIZATION",
    "T3_ACP_MCP_ENDPOINT",
    "T3_ACP_MCP_NODE",
    "T3_ACP_MCP_ENTRYPOINT",
    "T3CODE_NPM_LAUNCHER_PATH",
    crate::events::T3_THREAD_VARIABLE,
];

/// The variables naming a harness session the front itself may run inside,
/// which `run` would otherwise record as the session dispatching the run.
/// Runs the front starts are dispatched by its client, so their origin is
/// recorded only when a directive names one.
pub const HARNESS_SESSION_VARIABLES: [&str; 6] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
];

/// The variables whose values are credentials.
const CREDENTIAL_VARIABLES: [&str; 1] = ["T3_ACP_MCP_AUTHORIZATION"];

/// What replaces a credential's value in output.
pub const REDACTED: &str = "<redacted>";

/// How much of each output stream is kept; the rest is read and dropped.
const OUTPUT_LIMIT: usize = 16 << 20;

/// How long a process that has exited may leave its output open, through a
/// descendant, before that descendant's process group is killed.
const EXIT_GRACE: Duration = Duration::from_millis(500);

/// A command for `program` with [`T3_VARIABLES`] and
/// [`HARNESS_SESSION_VARIABLES`] removed from its environment. Every
/// subprocess the front starts is built here.
pub fn child_command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    for variable in T3_VARIABLES.into_iter().chain(HARNESS_SESSION_VARIABLES) {
        command.env_remove(variable);
    }
    command
}

/// The T3 variables this process was started with, once withheld.
static WITHHELD: OnceLock<Vec<(&'static str, String)>> = OnceLock::new();

/// Move [`T3_VARIABLES`] out of this process's environment into memory.
/// It must run before the process starts a second thread.
pub fn withhold_t3_variables() {
    let values = T3_VARIABLES
        .iter()
        .filter_map(|name| std::env::var(name).ok().map(|value| (*name, value)))
        .collect();
    if WITHHELD.set(values).is_ok() {
        for name in T3_VARIABLES {
            std::env::remove_var(name);
        }
    }
}

/// The value of the T3 variable `name` this process was started with.
pub fn t3_variable(name: &str) -> Option<String> {
    match WITHHELD.get() {
        Some(values) => values
            .iter()
            .find(|(withheld, _)| *withheld == name)
            .map(|(_, value)| value.clone()),
        None => std::env::var(name).ok(),
    }
}

fn credentials() -> &'static [String] {
    static VALUES: OnceLock<Vec<String>> = OnceLock::new();
    VALUES.get_or_init(|| {
        CREDENTIAL_VARIABLES
            .iter()
            .filter_map(|name| t3_variable(name))
            .filter(|value| !value.trim().is_empty())
            .collect()
    })
}

/// `text` with every credential value in this process's environment replaced
/// by [`REDACTED`].
pub fn redact(text: &str) -> String {
    credentials().iter().fold(text.to_owned(), |text, value| {
        text.replace(value.as_str(), REDACTED)
    })
}

/// Write a redacted diagnostic line to stderr.
pub fn diagnostic(message: &str) {
    eprintln!("agent-delegate acp: {}", redact(message));
}

/// A subprocess that ran to its end.
#[derive(Debug)]
pub struct Finished {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Why a subprocess has no result.
#[derive(Debug)]
pub enum Stopped {
    Cancelled,
    /// It, or a descendant holding its output, outlived the deadline.
    TimedOut(Duration),
    Failed(anyhow::Error),
}

fn read_all(mut stream: impl Read) -> Vec<u8> {
    let mut kept = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return kept,
            Ok(read) => {
                let room = OUTPUT_LIMIT.saturating_sub(kept.len());
                kept.extend_from_slice(&buffer[..read.min(room)]);
            }
        }
    }
}

fn kill_group(child: &Child) {
    // The child leads its own process group, so this reaches its descendants.
    unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
}

/// Run `program args` in its own process group with stdin closed, reading
/// both output streams as it runs, in `cwd` or this process's directory. The
/// run, and the collection of its output, ends by `deadline` or when
/// `cancel` is set; either kills the process group.
pub fn run(
    program: &OsStr,
    args: &[String],
    cwd: Option<&Path>,
    deadline: Duration,
    cancel: Option<&Cancel>,
) -> Result<Finished, Stopped> {
    let mut command = child_command(program);
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    command.args(args);
    run_command(command, deadline, cancel)
}

/// Run a prepared command with bounded output and lifetime. Only the T3
/// bridge restores the withheld MCP access on a child command.
pub(super) fn run_command(
    mut command: Command,
    deadline: Duration,
    cancel: Option<&Cancel>,
) -> Result<Finished, Stopped> {
    let until = Instant::now() + deadline;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|error| Stopped::Failed(anyhow::Error::new(error).context("start subprocess")))?;
    let (sender, received) = mpsc::channel();
    for (index, stream) in [
        child
            .stdout
            .take()
            .map(|s| Box::new(s) as Box<dyn Read + Send>),
        child
            .stderr
            .take()
            .map(|s| Box::new(s) as Box<dyn Read + Send>),
    ]
    .into_iter()
    .enumerate()
    {
        let sender = sender.clone();
        let stream = stream.expect("both streams are piped");
        thread::spawn(move || {
            let _ = sender.send((index, read_all(stream)));
        });
    }
    drop(sender);
    let pause = Duration::from_millis(5);
    let abandon = |child: &mut Child, stopped: Stopped| {
        kill_group(child);
        let _ = child.wait();
        Err(stopped)
    };
    let status = loop {
        if cancel.is_some_and(Cancel::is_cancelled) {
            return abandon(&mut child, Stopped::Cancelled);
        }
        if Instant::now() >= until {
            return abandon(&mut child, Stopped::TimedOut(deadline));
        }
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => match cancel {
                Some(cancel) => {
                    cancel.wait(pause);
                }
                None => thread::sleep(pause),
            },
            Err(error) => return abandon(&mut child, Stopped::Failed(error.into())),
        }
    };
    let mut outputs: [Option<Vec<u8>>; 2] = [None, None];
    let mut grace_until = (Instant::now() + EXIT_GRACE).min(until);
    let mut killed = false;
    while outputs.iter().any(Option::is_none) {
        if cancel.is_some_and(Cancel::is_cancelled) {
            kill_group(&child);
            return Err(Stopped::Cancelled);
        }
        let now = Instant::now();
        if now >= grace_until {
            if killed {
                return Err(Stopped::TimedOut(deadline));
            }
            kill_group(&child);
            killed = true;
            grace_until = now + EXIT_GRACE;
        }
        if let Ok((index, bytes)) = received.recv_timeout(pause.max(Duration::from_millis(1))) {
            outputs[index] = Some(bytes);
        }
    }
    let [stdout, stderr] = outputs.map(Option::unwrap_or_default);
    Ok(Finished {
        status,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shell(script: &str, deadline: Duration) -> Result<Finished, Stopped> {
        run(
            OsStr::new("sh"),
            &["-c".to_owned(), script.to_owned()],
            None,
            deadline,
            None,
        )
    }

    #[test]
    fn output_beyond_a_pipe_is_read_while_the_child_runs() {
        let finished = shell(
            "head -c 300000 /dev/zero | tr '\\0' o; head -c 300000 /dev/zero | tr '\\0' e >&2",
            Duration::from_secs(10),
        )
        .unwrap();
        assert!(finished.status.success());
        assert_eq!(finished.stdout.len(), 300_000);
        assert_eq!(finished.stderr.len(), 300_000);
    }

    #[test]
    fn a_descendant_holding_the_output_is_killed_after_the_child_exits() {
        let started = Instant::now();
        let finished = shell("echo done; sleep 30 &", Duration::from_secs(10)).unwrap();
        assert_eq!(finished.stdout, b"done\n");
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn the_deadline_and_cancellation_end_a_run() {
        let started = Instant::now();
        assert!(matches!(
            shell("sleep 30", Duration::from_millis(300)),
            Err(Stopped::TimedOut(_))
        ));
        let cancel = Cancel::default();
        cancel.cancel();
        assert!(matches!(
            run(
                OsStr::new("sleep"),
                &["30".to_owned()],
                None,
                Duration::from_secs(10),
                Some(&cancel)
            ),
            Err(Stopped::Cancelled)
        ));
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn children_lose_the_t3_variables() {
        let command = child_command("env");
        let removed: Vec<_> = command
            .get_envs()
            .filter(|(_, value)| value.is_none())
            .map(|(name, _)| name.to_string_lossy().into_owned())
            .collect();
        for variable in T3_VARIABLES.into_iter().chain(HARNESS_SESSION_VARIABLES) {
            assert!(removed.iter().any(|name| name == variable), "{variable}");
        }
    }
}
