//! A scripted [`Runs`] for exercising the front without starting runs.
//!
//! The front uses it only when [`crate::memory::TESTING_VARIABLE`] is set and
//! [`DOUBLE_VARIABLE`] names a log file. Each call appends one JSON line to
//! that file: `{"call":"turn","session":...,"work":{...}}` or
//! `{"call":"replay","session":...}`. A launch binds the handle
//! `double-<session-id>`; an attach binds the handle it names. A turn whose
//! brief or input contains `double: wait` lasts until it is cancelled.

use anyhow::{Context, Result};
use serde_json::json;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use super::seam::{Runs, Turn, Updates, Work};
use super::store::SessionRecord;
use super::wire::{StopReason, Update};

pub const DOUBLE_VARIABLE: &str = "AGENT_DELEGATE_ACP_DOUBLE";
const WAIT_MARKER: &str = "double: wait";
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

    fn finish(turn: &Turn, text: &str) -> StopReason {
        if text.contains(WAIT_MARKER) && turn.wait_cancelled(WAIT_LIMIT) {
            StopReason::Cancelled
        } else {
            StopReason::EndTurn
        }
    }
}

impl Runs for Double {
    fn turn(&self, session: &SessionRecord, work: Work, turn: &Turn) -> Result<StopReason> {
        self.append(json!({"call": "turn", "session": session.session, "work": work}))?;
        match work {
            Work::Launch(plan) => {
                let handle = format!("double-{}", session.session);
                turn.bind(&handle)?;
                turn.update(Update::AgentMessage(format!("launched {handle}")));
                Ok(Self::finish(turn, &plan.brief))
            }
            Work::Attach { handle } => {
                turn.bind(&handle)?;
                turn.update(Update::AgentMessage(format!("attached {handle}")));
                Ok(StopReason::EndTurn)
            }
            Work::Input { text } => {
                turn.update(Update::AgentMessage(format!("input: {text}")));
                Ok(Self::finish(turn, &text))
            }
        }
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
