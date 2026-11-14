//! A scripted [`Runs`] for exercising the front without starting runs.
//!
//! The front uses it only when [`crate::memory::TESTING_VARIABLE`] is set and
//! [`DOUBLE_VARIABLE`] names a log file. Each call appends one JSON line to
//! that file: `{"call":"turn","session":...,"work":{...},"recorded":...}` or
//! `{"call":"replay","session":...}` or `{"call":"cancel","handle":...}`,
//! where `recorded` is the session's durable record as the call found it on
//! entry.
//!
//! A launch binds the handle `double-<session-id>`; an attach binds the
//! handle it names. Markers in a launch's brief or in input script the rest:
//!
//! - `double: wait`: the turn lasts until it is cancelled.
//! - `double: bind <HANDLE>` (input): binds `HANDLE`.
//! - `double: panic`: the call panics.
//! - `double: env` (launch): starts `env` with a plain
//!   [`std::process::Command`], as a library inside the front would, and
//!   logs `{"call":"env","t3":[...]}` with the names of the `T3`-prefixed
//!   variables it saw.
//! - `double: die-before-bind` (launch): creates the run directory
//!   `double-<session-id>` with a `meta.json` carrying the plan's label, then
//!   ends the process before binding, as a launcher that died there would.
//! - `double: resume-on-cancel` (input): reserves a resume of the session's
//!   latest run, waits for the turn to be cancelled, then creates the run
//!   directory `double-resumed-<session-id>` carrying the reservation's label
//!   and binds it, as a resume that binds after a Stop would.
//! - `double: deliver-after-cancel` (input): waits for the turn to be
//!   cancelled and for the session's pending cancel to be one no front
//!   holds, then records the prompt as delivered, as a steer that completes
//!   after a later Stop would.
//! - `double: reserve-after-settled` (input): waits until the session has no
//!   pending cancel, then tries to reserve a resume and logs
//!   `{"call":"reserved","outcome":...}`.
//!
//! A cancel fails while a file named as the log with `.cancel-fails` appended
//! exists. A reroute logs `{"call":"reroute","handle":...,"route":...}` and
//! answers that it applied live, or fails with the text of a file named as
//! the log with `.reroute-refused` appended while one exists.
//!
//! - `double: reserve-after-cancel` (input): waits for the turn to be
//!   cancelled and the Stop to be recorded, advancing the session's stop
//!   generation, then tries to reserve a resume and logs
//!   `{"call":"reserved","outcome":...}`.

use anyhow::{Context, Result};
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use super::catalog::RouteId;
use super::seam::{LaunchPlan, Rerouted, Reservation, Runs, Turn, Updates, Work};
use super::store::{SessionRecord, SessionStore};
use super::wire::{StopReason, Update};

pub const DOUBLE_VARIABLE: &str = "AGENT_DELEGATE_ACP_DOUBLE";
const WAIT_MARKER: &str = "double: wait";
const BIND_MARKER: &str = "double: bind ";
const PANIC_MARKER: &str = "double: panic";
const DIE_MARKER: &str = "double: die-before-bind";
const ENV_MARKER: &str = "double: env";
const RESUME_ON_CANCEL_MARKER: &str = "double: resume-on-cancel";
const RESERVE_AFTER_CANCEL_MARKER: &str = "double: reserve-after-cancel";
const DELIVER_AFTER_CANCEL_MARKER: &str = "double: deliver-after-cancel";
const RESERVE_AFTER_SETTLED_MARKER: &str = "double: reserve-after-settled";
const WAIT_LIMIT: Duration = Duration::from_secs(60);

pub struct Double {
    log: PathBuf,
}

impl Double {
    /// The double the environment selects, if any.
    pub fn from_env() -> Option<Self> {
        std::env::var_os(crate::memory::TESTING_VARIABLE)?;
        let log = std::env::var_os(DOUBLE_VARIABLE).filter(|value| !value.is_empty())?;
        Some(Self { log: log.into() })
    }

    fn append(&self, line: serde_json::Value) -> Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .with_context(|| format!("open {}", self.log.display()))?;
        file.write_all(format!("{line}\n").as_bytes())?;
        Ok(())
    }

    fn log_environment(&self) -> Result<()> {
        let output = std::process::Command::new("env").output()?;
        let names: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| line.split_once('='))
            .map(|(name, _)| name.to_owned())
            .filter(|name| name.starts_with("T3"))
            .collect();
        self.append(json!({"call": "env", "t3": names}))
    }

    fn finish(turn: &Turn, text: &str) -> StopReason {
        if text.contains(WAIT_MARKER) && turn.wait_cancelled(WAIT_LIMIT) {
            StopReason::Cancelled
        } else {
            StopReason::EndTurn
        }
    }

    fn die_before_bind(handle: &str, plan: &LaunchPlan) -> ! {
        let _ = Self::create_run(handle, &plan.label);
        std::process::exit(17)
    }

    /// Create the run directory `handle` with a `meta.json` carrying `label`.
    fn create_run(handle: &str, label: &str) -> Result<()> {
        let store = crate::RunStore::from_env()?;
        let dir = store.runs_dir().join(handle);
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("meta.json"), json!({"label": label}).to_string())?;
        Ok(())
    }

    fn reserve(
        &self,
        session: &SessionRecord,
        turn: &Turn,
        after_cancel: bool,
    ) -> Result<StopReason> {
        let parent = session.handles.last().context("no run to resume")?;
        let label = if after_cancel {
            format!("double-late-{}", session.session)
        } else {
            format!("double-resume-{}", session.session)
        };
        if after_cancel {
            turn.wait_cancelled(WAIT_LIMIT);
            let until = std::time::Instant::now() + Duration::from_secs(5);
            while recorded(&session.session)["stops"].as_u64() <= Some(session.stops)
                && std::time::Instant::now() < until
            {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        let outcome = match turn.reserve(&label, parent)? {
            Reservation::Held => "held",
            Reservation::Busy => "busy",
            Reservation::Moved(_) => "moved",
            Reservation::Stopped => "stopped",
        };
        if after_cancel {
            self.append(json!({"call": "reserved", "outcome": outcome}))?;
            return Ok(StopReason::Cancelled);
        }
        turn.wait_cancelled(WAIT_LIMIT);
        let handle = format!("double-resumed-{}", session.session);
        Self::create_run(&handle, &label)?;
        turn.bind(&handle)?;
        Ok(StopReason::Cancelled)
    }
}

fn recorded(session: &str) -> serde_json::Value {
    crate::RunStore::from_env()
        .ok()
        .and_then(|store| SessionStore::new(store.root()).read(session).ok().flatten())
        .map_or(serde_json::Value::Null, |record| json!(record))
}

impl Runs for Double {
    fn turn(&self, session: &SessionRecord, work: Work, turn: &Turn) -> Result<StopReason> {
        self.append(
            json!({"call": "turn", "session": session.session, "work": work,
                           "recorded": recorded(&session.session)}),
        )?;
        match work {
            Work::Swarm { id } => {
                turn.update(Update::AgentMessage(format!("swarm {id}")));
                Ok(StopReason::EndTurn)
            }
            Work::Launch(plan) => {
                assert!(!plan.brief.contains(PANIC_MARKER), "the double panics");
                let handle = format!("double-{}", session.session);
                if plan.brief.contains(ENV_MARKER) {
                    self.log_environment()?;
                }
                if plan.brief.contains(DIE_MARKER) {
                    Self::die_before_bind(&handle, &plan);
                }
                turn.bind(&handle)?;
                turn.update(Update::AgentMessage(format!("launched {handle}")));
                Ok(Self::finish(turn, &plan.brief))
            }
            Work::Attach { handle } => {
                turn.bind(&handle)?;
                turn.update(Update::AgentMessage(format!("attached {handle}")));
                Ok(StopReason::EndTurn)
            }
            Work::Adopt => {
                turn.update(Update::AgentMessage(format!(
                    "adopted {}",
                    session.handles.join(" ")
                )));
                Ok(StopReason::EndTurn)
            }
            Work::Input { text } => {
                assert!(!text.contains(PANIC_MARKER), "the double panics");
                if text.contains(RESUME_ON_CANCEL_MARKER) {
                    return self.reserve(session, turn, false);
                }
                if text.contains(RESERVE_AFTER_CANCEL_MARKER) {
                    return self.reserve(session, turn, true);
                }
                if text.contains(RESERVE_AFTER_SETTLED_MARKER) {
                    let until = std::time::Instant::now() + WAIT_LIMIT;
                    while !recorded(&session.session)["pending_cancel"].is_null()
                        && std::time::Instant::now() < until
                    {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    let parent = session.handles.last().context("no run to resume")?;
                    let label = format!("double-settled-{}", session.session);
                    let outcome = match turn.reserve(&label, parent)? {
                        Reservation::Held => "held",
                        Reservation::Busy => "busy",
                        Reservation::Moved(_) => "moved",
                        Reservation::Stopped => "stopped",
                    };
                    self.append(json!({"call": "reserved", "outcome": outcome}))?;
                    return Ok(StopReason::EndTurn);
                }
                if text.contains(DELIVER_AFTER_CANCEL_MARKER) {
                    turn.wait_cancelled(WAIT_LIMIT);
                    let until = std::time::Instant::now() + Duration::from_secs(5);
                    while recorded(&session.session)["pending_cancel"]["held"].is_string()
                        && std::time::Instant::now() < until
                    {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    turn.delivered()?;
                    return Ok(StopReason::Cancelled);
                }
                if let Some(handle) = text
                    .lines()
                    .find_map(|line| line.trim().strip_prefix(BIND_MARKER))
                {
                    turn.bind(handle.trim())?;
                }
                turn.update(Update::AgentMessage(format!("input: {text}")));
                Ok(Self::finish(turn, &text))
            }
        }
    }

    fn cancel(&self, handle: &str, attempt: &str) -> Result<()> {
        let mut failing = self.log.clone().into_os_string();
        failing.push(".cancel-fails");
        if std::path::Path::new(&failing).exists() {
            anyhow::bail!("the double's cancel fails");
        }
        self.append(json!({"call": "cancel", "handle": handle, "attempt": attempt}))
    }

    fn reroute(&self, handle: &str, route: &RouteId, attempt: &str) -> Result<Rerouted> {
        self.append(
            json!({"call": "reroute", "handle": handle, "route": route.to_string(),
            "attempt": attempt}),
        )?;
        let mut refusing = self.log.clone().into_os_string();
        refusing.push(".reroute-refused");
        if let Ok(reason) = fs::read_to_string(&refusing) {
            anyhow::bail!("{}", reason.trim());
        }
        Ok(Rerouted {
            applied: "live".to_owned(),
            run: handle.to_owned(),
        })
    }

    fn replay(&self, session: &SessionRecord, updates: &Updates) -> Result<()> {
        self.append(json!({"call": "replay", "session": session.session}))?;
        updates.send(&Update::AgentMessage(format!(
            "replayed {}",
            session.handles.join(" ")
        )));
        Ok(())
    }
}
