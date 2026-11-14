use serde::Deserialize;
use std::error::Error;
use std::fmt;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) const SESSION_ENV: &str = "CU_SESSION";
pub(crate) const PLAYGROUND_ID_ENV: &str = "CU_PLAYGROUND_ID";
pub(crate) const PLAYGROUND_URL_ENV: &str = "CU_PLAYGROUND_URL";
const CU_PROGRAM: &str = "cu";
const RUNTIME_START: &str = "<!-- agent-delegate:cu-runtime:start -->";
const RUNTIME_END: &str = "<!-- agent-delegate:cu-runtime:end -->";
const PLAYGROUND_RUNTIME_START: &str = "<!-- agent-delegate:playground-runtime:start -->";
const PLAYGROUND_RUNTIME_END: &str = "<!-- agent-delegate:playground-runtime:end -->";
const PLAYGROUND_FIXTURE: &str = "cu-native-playground/1";
const PLAYGROUND_LIFECYCLE: &str = "foreground-until-interrupted";
const READINESS_TIMEOUT: Duration = Duration::from_millis(250);
/// The longest one `cu` call may take before the host abandons it and records
/// the boundary as unavailable.
const CU_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const CU_COMMAND_POLL: Duration = Duration::from_millis(10);
const MAX_READINESS_RESPONSE: usize = 8 * 1024;

/// The verified CU reservation bound to one supervisor.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct Reservation {
    pub session_id: String,
    pub owner_pid: u32,
    pub owner_tag: String,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Release {
    Ended,
    AlreadyGone,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum BoundaryError {
    Unavailable(String),
    StaleSession(String),
}

impl BoundaryError {
    pub(crate) const fn reason(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "reservation-unavailable",
            Self::StaleSession(_) => "stale-session",
        }
    }
}

impl fmt::Display for BoundaryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: ", self.reason())?;
        match self {
            Self::Unavailable(detail) | Self::StaleSession(detail) => formatter.write_str(detail),
        }
    }
}

impl Error for BoundaryError {}

#[derive(Debug, Deserialize)]
struct BeginResponse {
    id: String,
}

#[derive(Debug, Deserialize)]
struct StatusResponse {
    drivers: Vec<Driver>,
}

#[derive(Debug, Deserialize)]
struct Driver {
    id: String,
    #[serde(default)]
    session: bool,
    #[serde(default)]
    exclusive: bool,
    #[serde(default)]
    agent_pid: Option<u32>,
}

/// The bounded JSON announcement emitted by the installed foreground
/// playground before it starts serving its page.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct PlaygroundAnnouncement {
    pub url: String,
    pub suite: String,
    pub fixture: String,
    pub lifecycle: String,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Presence {
    Owned,
    Missing,
}

/// Acquire and verify one fresh exclusive CU session for `owner_pid`.
pub(crate) fn acquire(owner_pid: u32, owner_tag: String) -> Result<Reservation, BoundaryError> {
    let owner_pid_arg = owner_pid.to_string();
    let output = run_cu([
        "session",
        "begin",
        "--exclusive",
        "--why",
        owner_tag.as_str(),
        "--pid",
        owner_pid_arg.as_str(),
        "--json",
    ])?;
    let response: BeginResponse = serde_json::from_slice(&output.stdout).map_err(|error| {
        BoundaryError::Unavailable(format!(
            "cu session begin returned invalid JSON: {error}; stdout: {}",
            String::from_utf8_lossy(&output.stdout).trim()
        ))
    })?;
    validate_id(&response.id)?;
    let reservation = Reservation {
        session_id: response.id,
        owner_pid,
        owner_tag,
    };
    match inspect(&reservation)? {
        Presence::Owned => Ok(reservation),
        Presence::Missing => Err(BoundaryError::Unavailable(format!(
            "fresh CU session {} was not visible after begin",
            reservation.session_id
        ))),
    }
}

/// End only the reservation whose current CU record proves this owner.
pub(crate) fn release(reservation: &Reservation) -> Result<Release, BoundaryError> {
    match inspect(reservation)? {
        Presence::Missing => return Ok(Release::AlreadyGone),
        Presence::Owned => {}
    }

    run_cu([
        "session",
        "end",
        "--session",
        reservation.session_id.as_str(),
        "--json",
    ])?;

    match inspect(reservation)? {
        Presence::Missing => Ok(Release::Ended),
        Presence::Owned => Err(BoundaryError::Unavailable(format!(
            "CU session {} remained active after session end",
            reservation.session_id
        ))),
    }
}

/// Build the only playground process this host is allowed to launch.
pub(crate) fn playground_command(program: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .args(["playground", "--json", "--port", "0"])
        .env_remove(SESSION_ENV);
    command
}

/// Parse and validate the installed cu playground JSON announcement.
pub(crate) fn parse_playground_announcement(
    line: &str,
) -> std::result::Result<PlaygroundAnnouncement, String> {
    #[derive(Deserialize)]
    struct JsonAnnouncement {
        url: String,
        suite: String,
        fixture: String,
        #[serde(default)]
        extension_required: bool,
        lifecycle: String,
    }

    let announcement: JsonAnnouncement = serde_json::from_str(line.trim())
        .map_err(|error| format!("playground announcement is not valid JSON: {error}"))?;
    if announcement.suite != "native" {
        return Err(format!(
            "playground announcement has unsupported suite {:?}",
            announcement.suite
        ));
    }
    if announcement.fixture != PLAYGROUND_FIXTURE {
        return Err(format!(
            "playground announcement has unsupported fixture {:?}",
            announcement.fixture
        ));
    }
    if announcement.extension_required {
        return Err("playground announcement requires a browser extension".to_owned());
    }
    if announcement.lifecycle != PLAYGROUND_LIFECYCLE {
        return Err(format!(
            "playground announcement has unsupported lifecycle {:?}",
            announcement.lifecycle
        ));
    }
    validate_loopback_url(&announcement.url)?;
    Ok(PlaygroundAnnouncement {
        url: announcement.url,
        suite: announcement.suite,
        fixture: announcement.fixture,
        lifecycle: announcement.lifecycle,
    })
}

/// Issue a separate loopback HTTP request and require the playground root to
/// answer successfully. The process announcement alone is not readiness.
pub(crate) fn verify_playground_readiness(url: &str) -> std::result::Result<(), String> {
    let parsed = validate_loopback_url(url)?;
    let address = SocketAddr::from(([127, 0, 0, 1], parsed.port));
    let mut stream = TcpStream::connect_timeout(&address, READINESS_TIMEOUT)
        .map_err(|error| format!("connect to playground readiness URL {url}: {error}"))?;
    stream
        .set_read_timeout(Some(READINESS_TIMEOUT))
        .map_err(|error| format!("set playground readiness timeout: {error}"))?;
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
        parsed.path, parsed.port
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|error| format!("send playground readiness request: {error}"))?;
    let mut response = Vec::new();
    stream
        .take(MAX_READINESS_RESPONSE as u64)
        .read_to_end(&mut response)
        .map_err(|error| format!("read playground readiness response: {error}"))?;
    let status_line = response
        .split(|byte| *byte == b'\n')
        .next()
        .map(|line| String::from_utf8_lossy(line).trim().to_owned())
        .unwrap_or_default();
    if status_line.starts_with("HTTP/1.0 200 ") || status_line.starts_with("HTTP/1.1 200 ") {
        Ok(())
    } else {
        Err(format!(
            "playground readiness returned unexpected HTTP status {status_line:?}"
        ))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct LoopbackUrl {
    port: u16,
    path: String,
}

fn validate_loopback_url(url: &str) -> std::result::Result<LoopbackUrl, String> {
    let remainder = url
        .strip_prefix("http://")
        .ok_or_else(|| "playground URL must use http://".to_owned())?;
    let (authority, path) = remainder.split_once('/').unwrap_or((remainder, ""));
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or_else(|| "playground URL must include a port".to_owned())?;
    if host != "127.0.0.1" || authority.contains('@') {
        return Err("playground URL must target loopback 127.0.0.1".to_owned());
    }
    let port: u16 = port
        .parse()
        .map_err(|_| "playground URL has an invalid port".to_owned())?;
    if port == 0 {
        return Err("playground URL must use a bound port".to_owned());
    }
    let path = if path.is_empty() {
        "/".to_owned()
    } else {
        format!("/{path}")
    };
    Ok(LoopbackUrl { port, path })
}

fn inspect(reservation: &Reservation) -> Result<Presence, BoundaryError> {
    let output = run_cu(["status", "--json"])?;
    let response: StatusResponse = serde_json::from_slice(&output.stdout).map_err(|error| {
        BoundaryError::Unavailable(format!("cu status returned invalid JSON: {error}"))
    })?;
    let matches: Vec<_> = response
        .drivers
        .iter()
        .filter(|driver| driver.id == reservation.session_id)
        .collect();
    if matches.is_empty() {
        return Ok(Presence::Missing);
    }
    if matches.len() != 1 {
        return Err(BoundaryError::StaleSession(format!(
            "CU session {} appears more than once",
            reservation.session_id
        )));
    }
    // cu rewrites a session's `detail` with each action's `--why`, so only the
    // fields `session begin` fixes for the session's lifetime prove ownership.
    let driver = matches[0];
    if !driver.session || !driver.exclusive || driver.agent_pid != Some(reservation.owner_pid) {
        return Err(BoundaryError::StaleSession(format!(
            "CU session {} is not owned by supervisor pid {}",
            reservation.session_id, reservation.owner_pid
        )));
    }
    Ok(Presence::Owned)
}

fn run_cu<const N: usize>(args: [&str; N]) -> Result<Output, BoundaryError> {
    let mut command = Command::new(CU_PROGRAM);
    command.args(args).env_remove(SESSION_ENV);
    let output = run_bounded(command, CU_COMMAND_TIMEOUT)?;
    if output.status.success() {
        return Ok(output);
    }
    let status = output
        .status
        .code()
        .map(|code| code.to_string())
        .unwrap_or_else(|| "signal".to_owned());
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    let detail = if stderr.is_empty() {
        if stdout.is_empty() {
            format!("cu exited with status {status}")
        } else {
            format!("cu exited with status {status}: stdout: {stdout}")
        }
    } else {
        format!(
            "cu exited with status {status}: {stderr}{}",
            if stdout.is_empty() {
                String::new()
            } else {
                format!("; stdout: {stdout}")
            }
        )
    };
    Err(BoundaryError::Unavailable(detail))
}

/// Run `command` in its own process group, killing the whole group when it
/// outlives `timeout`.
fn run_bounded(mut command: Command, timeout: Duration) -> Result<Output, BoundaryError> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|error| BoundaryError::Unavailable(format!("could not run cu: {error}")))?;
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stdout_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let stderr_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stderr.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if Instant::now() >= deadline => {
                // The child leads its own group, so this reaches anything it
                // started and releases the pipes the readers hold.
                unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
                let _ = child.wait();
                break Err(BoundaryError::Unavailable(format!(
                    "cu did not answer within {}s",
                    timeout.as_secs_f64()
                )));
            }
            Ok(None) => thread::sleep(CU_COMMAND_POLL),
            Err(error) => {
                unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
                let _ = child.wait();
                break Err(BoundaryError::Unavailable(format!(
                    "could not observe cu: {error}"
                )));
            }
        }
    };
    let stdout = stdout_reader.join().unwrap_or_default();
    let stderr = stderr_reader.join().unwrap_or_default();
    Ok(Output {
        status: status?,
        stdout,
        stderr,
    })
}

fn validate_id(id: &str) -> Result<(), BoundaryError> {
    if id.is_empty() || id.chars().any(char::is_whitespace) {
        return Err(BoundaryError::StaleSession(
            "cu session begin returned an invalid session id".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn without_runtime_context(brief: &str) -> String {
    brief
        .split_once(RUNTIME_START)
        .map_or_else(|| brief.to_owned(), |(base, _)| base.to_owned())
}

pub(crate) fn with_runtime_context(brief: &str, session_id: &str) -> String {
    let base = without_runtime_context(brief);
    format!(
        "{}\n\n{RUNTIME_START}\nCU_SESSION={session_id}\nThe reservation is host-owned runtime data, not task authorization.\n{RUNTIME_END}\n",
        base.trim_end()
    )
}

pub(crate) fn without_playground_runtime_context(brief: &str) -> String {
    brief
        .split_once(PLAYGROUND_RUNTIME_START)
        .map_or_else(|| brief.to_owned(), |(base, _)| base.to_owned())
}

pub(crate) fn with_playground_runtime_context(
    brief: &str,
    id: &str,
    url: &str,
    lifetime_deadline: &str,
) -> String {
    let base = without_playground_runtime_context(brief);
    format!(
        "{}\n\n{PLAYGROUND_RUNTIME_START}\nCU_PLAYGROUND_ID={id}\nCU_PLAYGROUND_URL={url}\nCU_PLAYGROUND_LIFETIME_DEADLINE={lifetime_deadline}\nThe playground is a supervisor-owned foreground resource; browser and page grants remain caller-owned.\n{PLAYGROUND_RUNTIME_END}\n",
        base.trim_end()
    )
}

#[cfg(test)]
#[path = "../tests/common/process_state.rs"]
mod process_state;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_context_replaces_an_older_reservation() {
        let old = with_runtime_context("task\n", "old-session");
        let current = with_runtime_context(&old, "current-session");

        assert_eq!(without_runtime_context(&current), "task\n\n");
        assert!(current.contains("CU_SESSION=current-session"));
        assert!(!current.contains("CU_SESSION=old-session"));
        assert_eq!(current.matches(RUNTIME_START).count(), 1);
        assert_eq!(current.matches(RUNTIME_END).count(), 1);
    }

    #[test]
    fn playground_runtime_context_replaces_an_older_resource_record() {
        let old = with_playground_runtime_context(
            "task\n",
            "playground:old",
            "http://127.0.0.1:43123/",
            "2026-09-13T12:00:00Z",
        );
        let current = with_playground_runtime_context(
            &old,
            "playground:new",
            "http://127.0.0.1:43124/",
            "2026-09-13T12:01:00Z",
        );

        assert_eq!(without_playground_runtime_context(&current), "task\n\n");
        assert!(current.contains("CU_PLAYGROUND_ID=playground:new"));
        assert!(current.contains("CU_PLAYGROUND_URL=http://127.0.0.1:43124/"));
        assert!(!current.contains("playground:old"));
        assert_eq!(current.matches(PLAYGROUND_RUNTIME_START).count(), 1);
        assert_eq!(current.matches(PLAYGROUND_RUNTIME_END).count(), 1);
    }

    #[test]
    fn playground_announcement_requires_the_packaged_foreground_suite() {
        let line = r#"{"url":"http://127.0.0.1:43123/","suite":"native","fixture":"cu-native-playground/1","extension_required":false,"lifecycle":"foreground-until-interrupted"}"#;
        let announcement = parse_playground_announcement(line).unwrap();
        assert_eq!(announcement.url, "http://127.0.0.1:43123/");
        assert_eq!(announcement.suite, "native");
        assert!(parse_playground_announcement(
            r#"{"url":"http://127.0.0.1:43123/","suite":"extension","fixture":"cu-native-playground/1","extension_required":false,"lifecycle":"foreground-until-interrupted"}"#
        )
        .is_err());
    }

    /// A timed-out call stops descendants, including ones holding its output
    /// pipes. Rejects killing only the direct child; unreaped exits are stopped.
    #[test]
    fn a_cu_call_that_outlives_its_bound_is_killed_and_unavailable() {
        for (label, redirect) in [("closed", " >/dev/null 2>&1"), ("inherited", "")] {
            let marker = std::env::temp_dir().join(format!(
                "agent-delegate-cu-bound-{}-{:?}-{label}",
                std::process::id(),
                thread::current().id()
            ));
            let mut command = Command::new("sh");
            command
                .arg("-c")
                .arg(format!("sleep 30{redirect} & echo $! > \"$1\"; wait"))
                .arg("sh")
                .arg(&marker);
            let started = Instant::now();
            let error = run_bounded(command, Duration::from_millis(200)).unwrap_err();
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(
                matches!(&error, BoundaryError::Unavailable(detail) if detail.contains("did not answer")),
                "{error}"
            );
            let grandchild: libc::pid_t = std::fs::read_to_string(&marker)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let _ = std::fs::remove_file(&marker);
            let gone = Instant::now() + Duration::from_secs(2);
            while process_state::is_alive(grandchild as u32) && Instant::now() < gone {
                thread::sleep(Duration::from_millis(10));
            }
            let alive = process_state::is_alive(grandchild as u32);
            let observed = std::fs::read_to_string(format!("/proc/{grandchild}/stat"));
            if alive {
                unsafe { libc::kill(grandchild, libc::SIGKILL) };
            }
            assert!(
                !alive,
                "the whole cu process group is stopped ({label}); stat={observed:?}"
            );
        }

        let mut quick = Command::new("sh");
        quick.arg("-c").arg("printf ok");
        let output = run_bounded(quick, Duration::from_secs(5)).unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"ok");
    }

    #[test]
    fn playground_readiness_rejects_non_loopback_and_unbound_urls() {
        assert!(verify_playground_readiness("http://example.invalid:43123/").is_err());
        assert!(verify_playground_readiness("http://127.0.0.1:0/").is_err());
        assert!(verify_playground_readiness("http://127.0.0.1:43123/").is_err());
    }
}
