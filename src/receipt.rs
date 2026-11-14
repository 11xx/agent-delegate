//! The launch receipt: what `run`, `resume` and `fork --receipt FILE` write
//! about their own outcome, so a program that starts them reads one JSON
//! object instead of their human output.
//!
//! A launch writes
//!
//! ```json
//! {"schema":"agent-delegate-launch-receipt/1","outcome":"launched","handle":"HANDLE",
//!  "route":{...},"arc_dispatch_event":"EVENT-ID","warnings":[]}
//! ```
//!
//! once the supervisor owns the run, including a retained admission waiter,
//! before the command prints its dispatch lines.
//! `route` is the run's recorded route, `arc_dispatch_event` the Arc
//! dispatch event's id, or `null` without one, and `warnings` what failed
//! after the backend started, which leaves the run live and the receipt
//! `launched`. A receipt that cannot be written then fails the command,
//! which names the run on stderr and writes no refusal. A command that
//! starts no run writes
//!
//! ```json
//! {"schema":"agent-delegate-launch-receipt/1","outcome":"refused","kind":"routing",
//!  "message":"...","refusal":{...}}
//! ```
//!
//! where `kind` is `routing` (agent-routing refused the route, and `refusal`
//! is its own `agent-routing-refusal/1` object, or `null` when it gave
//! none), `memory-admission` (memory admission refused the run),
//! `invalid-arguments` (the command line did not parse) or `launch-failed`
//! (anything else), and `message` is the error the command printed. The file
//! is replaced atomically, so a reader sees no receipt or a whole one.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

use crate::route::Route;

pub const SCHEMA: &str = "agent-delegate-launch-receipt/1";

/// Why a command started no run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RefusalKind {
    Routing,
    MemoryAdmission,
    InvalidArguments,
    LaunchFailed,
}

/// A receipt as written.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "kebab-case")]
pub enum Receipt {
    Launched {
        handle: String,
        route: Value,
        arc_dispatch_event: Option<String>,
        /// What failed after the run started; the run is live regardless.
        #[serde(default)]
        warnings: Vec<String>,
    },
    Refused {
        kind: RefusalKind,
        message: String,
        #[serde(default)]
        refusal: Option<Value>,
    },
}

/// Routing refused the route; the error's text is the refusal described.
#[derive(Debug)]
pub struct RoutingRefused {
    pub message: String,
    /// The resolver's `agent-routing-refusal/1` object.
    pub payload: Value,
}

impl std::fmt::Display for RoutingRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RoutingRefused {}

/// Memory admission refused the run.
#[derive(Debug)]
pub struct AdmissionRefused(pub String);

impl std::fmt::Display for AdmissionRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AdmissionRefused {}

impl Receipt {
    pub fn launched(
        handle: &str,
        route: &Route,
        arc_dispatch_event: Option<&str>,
        warnings: Vec<String>,
    ) -> Self {
        Self::Launched {
            handle: handle.to_owned(),
            route: serde_json::to_value(route).unwrap_or(Value::Null),
            arc_dispatch_event: arc_dispatch_event.map(str::to_owned),
            warnings,
        }
    }

    /// The receipt of a command that failed with `error`.
    pub fn refused(error: &anyhow::Error) -> Self {
        let message = format!("{error:#}");
        if let Some(routing) = error
            .chain()
            .find_map(|cause| cause.downcast_ref::<RoutingRefused>())
        {
            return Self::Refused {
                kind: RefusalKind::Routing,
                message,
                refusal: Some(routing.payload.clone()),
            };
        }
        let kind = if error
            .chain()
            .any(|cause| cause.downcast_ref::<AdmissionRefused>().is_some())
        {
            RefusalKind::MemoryAdmission
        } else {
            RefusalKind::LaunchFailed
        };
        Self::Refused {
            kind,
            message,
            refusal: None,
        }
    }

    pub fn invalid_arguments(message: &str) -> Self {
        Self::Refused {
            kind: RefusalKind::InvalidArguments,
            message: message.to_owned(),
            refusal: None,
        }
    }

    pub fn to_json(&self) -> Value {
        let mut value = serde_json::to_value(self).unwrap_or_else(|_| json!({}));
        value["schema"] = json!(SCHEMA);
        value
    }

    pub fn write(&self, path: &Path) -> Result<()> {
        crate::store::write_json_atomic(path, &self.to_json())
    }

    /// The receipt at `path`, or `None` while there is none.
    pub fn read(path: &Path) -> Result<Option<Self>> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let value: Value = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            value.get("schema").and_then(Value::as_str) == Some(SCHEMA),
            "not an {SCHEMA} receipt"
        );
        Ok(Some(serde_json::from_value(value)?))
    }
}

/// The `--receipt FILE` value in a command line clap could not parse, so
/// even a malformed launch can report itself.
pub fn named_in(arguments: &[std::ffi::OsString]) -> Option<std::path::PathBuf> {
    let mut words = arguments.iter();
    while let Some(word) = words.next() {
        let word = word.to_str()?;
        if word == "--" {
            return None;
        }
        if word == "--receipt" {
            return words.next().map(std::path::PathBuf::from);
        }
        if let Some(path) = word.strip_prefix("--receipt=") {
            return Some(path.into());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_are_classified_by_their_cause() {
        let routing = anyhow::Error::new(RoutingRefused {
            message: "refused by routing policy: no".into(),
            payload: json!({"schema": "agent-routing-refusal/1", "kind": "pool"}),
        })
        .context("resolve route");
        let receipt = Receipt::refused(&routing).to_json();
        assert_eq!(receipt["kind"], "routing");
        assert_eq!(receipt["refusal"]["kind"], "pool");
        assert_eq!(receipt["schema"], SCHEMA);
        let admission = anyhow::Error::new(AdmissionRefused("memory admission refused: x".into()));
        assert_eq!(
            Receipt::refused(&admission).to_json()["kind"],
            "memory-admission"
        );
        assert_eq!(
            Receipt::refused(&anyhow::anyhow!("no such file")).to_json()["kind"],
            "launch-failed"
        );
    }

    #[test]
    fn a_receipt_reads_back_as_written() {
        let receipt = Receipt::Launched {
            handle: "h".into(),
            route: json!({"profile": "explore"}),
            arc_dispatch_event: None,
            warnings: vec!["pool-run-unregistered".into()],
        };
        let value = receipt.to_json();
        assert_eq!(value["outcome"], "launched");
        assert!(value["arc_dispatch_event"].is_null());
        assert_eq!(serde_json::from_value::<Receipt>(value).unwrap(), receipt);
    }

    #[test]
    fn the_receipt_path_is_found_in_an_unparsed_command_line() {
        let words =
            |text: &str| -> Vec<std::ffi::OsString> { text.split(' ').map(Into::into).collect() };
        assert_eq!(
            named_in(&words("agent-delegate run --bogus --receipt /r.json")),
            Some("/r.json".into())
        );
        assert_eq!(
            named_in(&words("agent-delegate run --receipt=/r.json")),
            Some("/r.json".into())
        );
        assert_eq!(named_in(&words("agent-delegate run -- --receipt /r")), None);
    }
}
