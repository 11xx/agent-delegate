use std::path::Path;
use std::process::{Command, Stdio};

use crate::store::ExitRecord;
use crate::Route;

/// The optional Arc arguments selected by the caller.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct ArcOptions {
    pub change: Option<String>,
    pub on_behalf_of: Option<String>,
}

/// The terminal outcome vocabulary accepted by `arc run end`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ArcOutcome {
    Completed,
    RefusedOnPremise,
    Stopped,
    Unknown,
}

impl ArcOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::RefusedOnPremise => "refused-on-premise",
            Self::Stopped => "stopped",
            Self::Unknown => "unknown",
        }
    }
}

/// Build the exact `arc run dispatch` argument vector without invoking Arc.
pub fn build_arc_dispatch_args(
    route: &Route,
    repo: &Path,
    options: &ArcOptions,
    note: &str,
) -> Vec<String> {
    let mut args = vec![
        "run".to_owned(),
        "dispatch".to_owned(),
        "--route".to_owned(),
        format!("{}#{} via {}", route.model, route.effort, route.backend),
        "--worktree".to_owned(),
        repo.to_string_lossy().into_owned(),
    ];
    if let Some(change) = &options.change {
        args.extend(["--change".to_owned(), change.clone()]);
    }
    if let Some(on_behalf_of) = &options.on_behalf_of {
        args.extend(["--on-behalf-of".to_owned(), on_behalf_of.clone()]);
    }
    args.extend(["--note".to_owned(), note.to_owned()]);
    args
}

/// Build the exact `arc run end` argument vector without invoking Arc.
pub fn build_arc_end_args(
    dispatch_event_id: &str,
    outcome: ArcOutcome,
    note: Option<&str>,
    on_behalf_of: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "run".to_owned(),
        "end".to_owned(),
        dispatch_event_id.to_owned(),
        "--outcome".to_owned(),
        outcome.as_str().to_owned(),
    ];
    if let Some(note) = note {
        args.extend(["--note".to_owned(), note.to_owned()]);
    }
    if let Some(on_behalf_of) = on_behalf_of {
        args.extend(["--on-behalf-of".to_owned(), on_behalf_of.to_owned()]);
    }
    args
}

/// Map the retained child exit record to Arc's closed outcome vocabulary.
pub fn arc_outcome(exit: &ExitRecord) -> (ArcOutcome, Option<String>) {
    if let Some(reason) = exit
        .reason
        .as_deref()
        .filter(|reason| is_terminal_backend_reason(reason))
    {
        return (ArcOutcome::Stopped, Some(reason.to_owned()));
    }
    if let Some(reason) = exit
        .reason
        .as_deref()
        .filter(|reason| is_computer_use_stop_reason(reason))
    {
        return (ArcOutcome::Stopped, Some(reason.to_owned()));
    }
    if exit.status == 0 {
        (ArcOutcome::Completed, None)
    } else {
        (ArcOutcome::Unknown, Some(format!("status {}", exit.status)))
    }
}

/// Run the optional Arc dispatch ceremony and return its event ID when it can
/// be recovered from the command's successful output.
pub fn record_dispatch(
    route: &Route,
    repo: &Path,
    options: &ArcOptions,
    note: &str,
) -> Option<String> {
    let args = build_arc_dispatch_args(route, repo, options, note);
    let output = match Command::new("arc")
        .args(&args)
        .current_dir(repo)
        .stdin(Stdio::null())
        .output()
    {
        Ok(output) => output,
        Err(error) => {
            warn("arc run dispatch", &error.to_string());
            return None;
        }
    };
    if !output.status.success() {
        warn("arc run dispatch", &command_detail(&output));
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    parse_dispatch_event_id(&stdout)
        .or_else(|| parse_dispatch_event_id(&stderr))
        .or_else(|| {
            warn(
                "arc run dispatch",
                "completed without returning a dispatch event id",
            );
            None
        })
}

/// Run the optional Arc end ceremony. Its result is deliberately ignored.
pub fn record_end(
    repo: &Path,
    dispatch_event_id: &str,
    outcome: ArcOutcome,
    note: Option<&str>,
    on_behalf_of: Option<&str>,
) {
    let args = build_arc_end_args(dispatch_event_id, outcome, note, on_behalf_of);
    let output = match Command::new("arc")
        .args(&args)
        .current_dir(repo)
        .stdin(Stdio::null())
        .output()
    {
        Ok(output) => output,
        Err(error) => {
            warn("arc run end", &error.to_string());
            return;
        }
    };
    if !output.status.success() {
        warn("arc run end", &command_detail(&output));
    }
}

/// Parse common human-readable and JSON-shaped Arc event-id output.
pub fn parse_dispatch_event_id(output: &str) -> Option<String> {
    for line in output.lines() {
        let lower = line.to_ascii_lowercase();
        for marker in ["event id:", "event_id:", "event-id:", "event:"] {
            if let Some(index) = lower.find(marker) {
                if let Some(value) = clean_event_id(&line[index + marker.len()..]) {
                    return Some(value);
                }
            }
        }
    }

    for marker in ["\"event_id\":\"", "\"eventId\":\"", "\"id\":\""] {
        if let Some(index) = output.find(marker) {
            let rest = &output[index + marker.len()..];
            if let Some(value) = clean_event_id(rest.split('"').next().unwrap_or_default()) {
                return Some(value);
            }
        }
    }

    output.lines().rev().find_map(|line| {
        let trimmed = line.trim();
        if trimmed.split_whitespace().count() == 1 {
            clean_event_id(trimmed)
        } else {
            None
        }
    })
}

fn clean_event_id(value: &str) -> Option<String> {
    let value = value
        .trim()
        .trim_matches(|character| matches!(character, '"' | '\'' | ',' | '}' | ']'));
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        None
    } else {
        Some(value.to_owned())
    }
}

fn is_terminal_backend_reason(reason: &str) -> bool {
    let reason = reason.strip_prefix("terminal backend error:").or_else(|| {
        reason
            .split_once("terminal backend error:")
            .map(|(_, rest)| rest)
    });
    let Some(reason) = reason else {
        return false;
    };
    let reason = reason.trim_start();
    reason.starts_with("authentication:")
        || reason.starts_with("usage-limit:")
        || reason.starts_with("capacity:")
}

fn is_computer_use_stop_reason(reason: &str) -> bool {
    matches!(
        reason.split(':').next(),
        Some(
            "first-output-timeout"
                | "user-cancellation"
                | "task-timeout"
                | "failed-startup"
                | "supervisor-crash"
                | "ownership-mismatch"
        )
    )
}

fn command_detail(output: &std::process::Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if stderr.is_empty() {
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if stdout.is_empty() {
            format!("command exited with {}", output.status)
        } else {
            format!("command exited with {}: {stdout}", output.status)
        }
    } else {
        format!("command exited with {}: {stderr}", output.status)
    }
}

fn warn(action: &str, detail: &str) {
    eprintln!("warning: {action} unavailable or failed: {detail}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::ExitRecord;
    use chrono::Utc;
    use std::path::Path;

    fn route() -> Route {
        Route {
            validated: Default::default(),
            author: None,
            review: None,
            selection_kind: crate::SelectionKind::Resolved,
            backend: "codex".to_owned(),
            effort: "high".to_owned(),
            model: "example-model-1".to_owned(),
            profile: "implement".to_owned(),
            provider: "openai-codex".to_owned(),
            route_version: "route".to_owned(),
            stability: "stable".to_owned(),
            cross_pool: None,
            base_profile: None,
            canonical_model: None,
            backend_model: None,
            reason: None,
            direction: None,
            baseline: None,
        }
    }

    #[test]
    fn dispatch_args_leave_the_acting_model_to_the_caller() {
        let options = ArcOptions {
            change: Some("change-123".to_owned()),
            on_behalf_of: Some("lead".to_owned()),
        };
        assert_eq!(
            build_arc_dispatch_args(&route(), Path::new("/repo"), &options, "run-handle"),
            [
                "run",
                "dispatch",
                "--route",
                "example-model-1#high via codex",
                "--worktree",
                "/repo",
                "--change",
                "change-123",
                "--on-behalf-of",
                "lead",
                "--note",
                "run-handle"
            ]
        );
    }

    #[test]
    fn end_args_use_arc_outcome_and_only_present_optional_values() {
        assert_eq!(
            build_arc_end_args(
                "dispatch-1",
                ArcOutcome::Unknown,
                Some("status 7"),
                Some("lead")
            ),
            [
                "run",
                "end",
                "dispatch-1",
                "--outcome",
                "unknown",
                "--note",
                "status 7",
                "--on-behalf-of",
                "lead"
            ]
        );
        assert_eq!(
            build_arc_end_args("dispatch-2", ArcOutcome::Completed, None, None),
            ["run", "end", "dispatch-2", "--outcome", "completed"]
        );
    }

    #[test]
    fn outcome_mapping_preserves_terminal_errors_and_nonzero_status() {
        let terminal = ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some("terminal backend error: usage-limit: hit quota".to_owned()),
        };
        assert_eq!(
            arc_outcome(&terminal),
            (ArcOutcome::Stopped, Some(terminal.reason.clone().unwrap()))
        );

        let capacity = ExitRecord {
            reason: Some(
                "terminal backend error: capacity: ERROR: Selected model is at capacity."
                    .to_owned(),
            ),
            ..terminal.clone()
        };
        assert_eq!(
            arc_outcome(&capacity),
            (ArcOutcome::Stopped, Some(capacity.reason.clone().unwrap()))
        );

        let failed = ExitRecord {
            kind: None,
            signal: None,
            status: 7,
            end_timestamp: Utc::now(),
            reason: None,
        };
        assert_eq!(
            arc_outcome(&failed),
            (ArcOutcome::Unknown, Some("status 7".to_owned()))
        );

        let computer_use_terminal = ExitRecord {
            kind: None,
            signal: None,
            status: 137,
            end_timestamp: Utc::now(),
            reason: Some(
                "model-failure: status 137; terminal backend error: authentication: expired"
                    .to_owned(),
            ),
        };
        assert_eq!(
            arc_outcome(&computer_use_terminal),
            (
                ArcOutcome::Stopped,
                Some(computer_use_terminal.reason.clone().unwrap())
            )
        );
    }

    #[test]
    fn dispatch_event_parser_accepts_marked_and_bare_output() {
        assert_eq!(
            parse_dispatch_event_id("recorded event id: 01ABC\n"),
            Some("01ABC".to_owned())
        );
        assert_eq!(parse_dispatch_event_id("01DEF\n"), Some("01DEF".to_owned()));
    }
}
