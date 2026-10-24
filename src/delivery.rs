//! Delivery stage records.
//!
//! A `notified` event records one stage of a run's result on its way to a
//! caller session. A stage is evidence about a transport or a context
//! boundary, never that a model read or understood the result.

use anyhow::{bail, Result};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::events::{self, RunEvent};
use crate::RunPaths;

pub const NOTIFIED: &str = "notified";
/// The consumer whose obligation the Codex wake and `hook codex` carry.
pub const CODEX_HOOK_CONSUMER: &str = "codex-hook";
const DETAIL_LIMIT: usize = 200;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Stage {
    /// The adapter decided to deliver the result to the caller.
    Released,
    /// The transport took the wake; nothing about the model follows.
    TransportAccepted,
    /// The result was placed in the caller's context.
    ContextEmitted,
    /// A wake was withheld, or could not be sent; the detail says why.
    Suppressed,
    /// A command printed the result for the consumer and acknowledged it.
    Collected,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Released => "released",
            Self::TransportAccepted => "transport-accepted",
            Self::ContextEmitted => "context-emitted",
            Self::Suppressed => "suppressed",
            Self::Collected => "collected",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Adapter {
    CodexWatch,
    CodexHook,
    ClaudePlugin,
    PiExtension,
    /// wait, wait-any, follow and events --pending --ack.
    Wait,
}

impl Adapter {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodexWatch => "codex-watch",
            Self::CodexHook => "codex-hook",
            Self::ClaudePlugin => "claude-plugin",
            Self::PiExtension => "pi-extension",
            Self::Wait => "wait",
        }
    }
}

/// The session a stage concerns, which need not be the run's dispatcher.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Target {
    pub harness: String,
    pub session: String,
}

/// One stage of a run's result for one consumer.
#[derive(Clone, Debug)]
pub struct StageRecord {
    pub consumer: String,
    pub stage: Stage,
    pub adapter: Adapter,
    pub caller: Option<Target>,
    pub detail: Option<String>,
}

impl StageRecord {
    fn data(&self) -> Value {
        json!({
            "consumer": self.consumer,
            "stage": self.stage,
            "adapter": self.adapter,
            "caller": self.caller,
            "detail": self.detail.as_deref().map(bounded),
        })
    }
}

fn bounded(detail: &str) -> String {
    detail.chars().take(DETAIL_LIMIT).collect()
}

/// Record a stage on a run that has an event log.
pub fn record(paths: &RunPaths, stage: &StageRecord) -> Result<RunEvent> {
    if !paths.events.exists() {
        bail!("run {} has no event log", paths.handle);
    }
    match events::append(paths, NOTIFIED, stage.data())? {
        Some(event) => Ok(event),
        None => bail!("run {} recorded no notified event", paths.handle),
    }
}

/// [`record`] for an adapter whose delivery must not depend on the record.
pub fn record_best_effort(paths: &RunPaths, stage: &StageRecord) {
    events::emit_best_effort(paths, NOTIFIED, stage.data());
}

/// Record that `command` took the run's result for `consumer`, attributed to
/// the session the command runs in when its environment names exactly one.
pub fn collected_best_effort(paths: &RunPaths, consumer: &str, command: &str) {
    let caller = events::capture_caller(None, None).0.map(|caller| Target {
        harness: caller.harness,
        session: caller.session,
    });
    record_best_effort(
        paths,
        &StageRecord {
            consumer: consumer.to_owned(),
            stage: Stage::Collected,
            adapter: Adapter::Wait,
            caller,
            detail: Some(command.to_owned()),
        },
    );
}

/// [`events::acknowledge`], recording `collected` when it took the result.
pub fn take(paths: &RunPaths, consumer: &str, command: &str) -> Result<Option<RunEvent>> {
    let taken = events::acknowledge(paths, consumer)?;
    if taken.is_some() {
        collected_best_effort(paths, consumer, command);
    }
    Ok(taken)
}

/// [`events::acknowledge_best_effort`], recording `collected` when it took
/// the result.
pub fn take_best_effort(paths: &RunPaths, consumer: &str, command: &str) {
    if events::acknowledge_best_effort(paths, consumer) {
        collected_best_effort(paths, consumer, command);
    }
}
