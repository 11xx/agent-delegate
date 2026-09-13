use serde::Deserialize;
use std::error::Error;
use std::fmt;
use std::process::{Command, Output};

pub(crate) const SESSION_ENV: &str = "CU_SESSION";
const CU_PROGRAM: &str = "cu";
const RUNTIME_START: &str = "<!-- agent-delegate:cu-runtime:start -->";
const RUNTIME_END: &str = "<!-- agent-delegate:cu-runtime:end -->";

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
    #[serde(default)]
    detail: String,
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
    let driver = matches[0];
    if !driver.session
        || !driver.exclusive
        || driver.agent_pid != Some(reservation.owner_pid)
        || driver.detail != reservation.owner_tag
    {
        return Err(BoundaryError::StaleSession(format!(
            "CU session {} is not owned by supervisor pid {}",
            reservation.session_id, reservation.owner_pid
        )));
    }
    Ok(Presence::Owned)
}

fn run_cu<const N: usize>(args: [&str; N]) -> Result<Output, BoundaryError> {
    let output = Command::new(CU_PROGRAM)
        .args(args)
        .env_remove(SESSION_ENV)
        .output()
        .map_err(|error| BoundaryError::Unavailable(format!("could not run cu: {error}")))?;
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
}
