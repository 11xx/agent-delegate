use serde::{Deserialize, Serialize};

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// Maximum UTF-8 bytes returned by automatic terminal log collection.
pub const EXCERPT_BYTES: usize = 4096;
const LOG_WINDOW_BYTES: u64 = 65_536;

/// Read a bounded log suffix, retaining text messages and plain diagnostics.
pub fn log_excerpt(path: &Path) -> anyhow::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let start = size.saturating_sub(LOG_WINDOW_BYTES);
    file.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    file.take(LOG_WINDOW_BYTES).read_to_end(&mut bytes)?;
    let bytes = if start > 0 {
        bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(&[][..], |end| &bytes[end + 1..])
    } else {
        bytes.as_slice()
    };
    let text = String::from_utf8_lossy(bytes);
    let mut excerpt = String::new();
    for line in text.lines().rev() {
        let line = line.trim();
        let message = if line.starts_with('{') || line.starts_with('[') {
            let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            record_text(&record)
        } else {
            line.to_owned()
        };
        let mut message = crate::exchange::sanitize(&message);
        let remaining = EXCERPT_BYTES.saturating_sub(excerpt.len() + 1);
        truncate_utf8(&mut message, remaining);
        if message.is_empty() {
            continue;
        }
        if !excerpt.is_empty() {
            message.push('\n');
        }
        message.push_str(&excerpt);
        excerpt = message;
        if excerpt.len() >= EXCERPT_BYTES - 1 {
            break;
        }
    }
    Ok(excerpt)
}

fn truncate_utf8(text: &mut String, limit: usize) {
    let mut end = text.len().min(limit);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
}

fn record_text(record: &serde_json::Value) -> String {
    match record["type"].as_str() {
        Some("result") => record["result"].as_str().unwrap_or_default().to_owned(),
        Some("error") => record["message"].as_str().unwrap_or_default().to_owned(),
        Some("item.completed") if record["item"]["type"] == "agent_message" => record["item"]
            ["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        Some("assistant" | "message_end") => record["message"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// A backend failure that makes retrying or changing route unsafe.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct TerminalError {
    pub kind: String,
    pub message: String,
    pub reset: Option<String>,
}

impl TerminalError {
    pub fn reason(&self) -> String {
        match &self.reset {
            Some(reset) => format!("{}: {}; {}", self.kind, self.message, reset),
            None => format!("{}: {}", self.kind, self.message),
        }
    }
}

/// Detect terminal markers in one backend error channel.
///
/// This parser is deliberately not a classifier for arbitrary model prose.
/// Callers must first establish that the child failed and select the backend's
/// error-bearing portion of its output.
pub fn detect_terminal_error(output: &str) -> Option<TerminalError> {
    for (index, line) in output.lines().enumerate() {
        let raw = line.trim();
        if raw.is_empty() || !is_error_line(raw) {
            continue;
        }
        let message = structured_error_message(raw).unwrap_or_else(|| raw.to_owned());
        let lower = message.to_ascii_lowercase();
        let kind = if lower.contains("refresh_token_invalidated")
            || lower.contains("authentication failed")
            || lower.contains("authentication error")
            || lower.contains("unauthorized")
            || lower.contains("invalid api key")
            || lower.contains("invalid_api_key")
            || lower.contains("no api key")
            || lower.starts_with("not authenticated")
            || lower.starts_with("login required")
            || lower.contains("token expired")
            || lower.contains("token has expired")
            || lower.contains("credential")
            || lower.contains("401")
            || lower.contains("403")
        {
            Some("authentication")
        } else if lower.contains("you've hit your usage limit")
            || lower.contains("you have hit your usage limit")
            || lower.contains("usage limit")
            || lower.contains("rate limit")
            || lower.contains("quota exceeded")
            || lower.contains("quota exhausted")
            || lower.contains("too many requests")
            || lower.contains("429")
        {
            Some("usage-limit")
        } else if lower.contains("at capacity") {
            Some("capacity")
        } else {
            None
        };

        let Some(kind) = kind else { continue };
        let reset = output
            .lines()
            .enumerate()
            .skip(index + 1)
            .map(|(_, candidate)| candidate.trim())
            .find(|candidate| !candidate.is_empty() && is_reset_line(candidate))
            .map(str::to_owned);

        return Some(TerminalError {
            kind: kind.to_owned(),
            message,
            reset,
        });
    }
    None
}

/// Detect a terminal failure using the exit status and each backend's error
/// channel. Successful-run prose is never enough to produce a terminal error.
pub fn detect_backend_terminal_error(
    backend: &str,
    status: i32,
    log_output: &str,
    report_output: &str,
) -> Option<TerminalError> {
    if status == 0 {
        return None;
    }

    let output = match backend {
        // Codex supplies a final-message report and its own error lines in the
        // merged log. Keep the report and the log tail, but still require an
        // error-shaped line in addition to the failed exit.
        "codex" => format!("{report_output}\n{}", trailing_output(log_output)),
        // Claude, Pi, and OpenCode merge stdout and stderr in this store. Their
        // non-interactive commands report failure with a non-zero exit and put
        // the terminal error at the end of that stream.
        "claude" | "pi" | "opencode" => trailing_output(log_output),
        _ => trailing_output(log_output),
    };
    detect_terminal_error(&output)
}

fn trailing_output(output: &str) -> String {
    const MAX_LINES: usize = 64;
    output
        .lines()
        .rev()
        .take(MAX_LINES)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n")
}

fn is_error_line(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    lower.starts_with("error")
        || lower.starts_with("fatal")
        || lower.starts_with("failed")
        || lower.starts_with("authentication failed")
        || lower.starts_with("authentication error")
        || lower.starts_with("credential error")
        || lower.starts_with("credentials error")
        || lower.starts_with("unauthorized")
        || lower.starts_with("invalid api key")
        || lower.starts_with("no api key")
        || lower.starts_with("not authenticated")
        || lower.starts_with("login required")
        || lower.starts_with("token expired")
        || lower.starts_with("token has expired")
        || lower.starts_with("refresh_token_invalidated")
        || lower.starts_with("you've hit your usage limit")
        || lower.starts_with("you have hit your usage limit")
        || lower.starts_with("usage limit")
        || lower.starts_with("rate limit")
        || lower.starts_with("quota exceeded")
        || lower.starts_with("quota exhausted")
        || lower.starts_with("too many requests")
        || lower.starts_with("{\"error\"")
        || (lower.starts_with('{')
            && (lower.contains("\"is_error\":true") || lower.contains("\"subtype\":\"error")))
}

fn structured_error_message(line: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    value
        .get("errors")
        .and_then(serde_json::Value::as_array)
        .and_then(|errors| errors.iter().find_map(serde_json::Value::as_str))
        .or_else(|| value.get("error").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
}

fn is_reset_line(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    lower.contains("reset")
        || lower.contains("try again")
        || lower.contains("available again")
        || lower.contains("retry after")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_pi_authentication_failure_verbatim() {
        let error = detect_terminal_error(
            "pi output\nError: refresh_token_invalidated\nThe session cannot continue\n",
        )
        .unwrap();

        assert_eq!(error.kind, "authentication");
        assert_eq!(error.message, "Error: refresh_token_invalidated");
        assert_eq!(
            error.reason(),
            "authentication: Error: refresh_token_invalidated"
        );
    }

    #[test]
    fn ignores_authentication_language_in_successful_run_output() {
        let output = "I audited the authentication failure handling and credential scope.\n";
        assert_eq!(
            detect_backend_terminal_error("codex", 0, output, "completed the requested work\n"),
            None
        );
        assert_eq!(
            detect_backend_terminal_error("pi", 0, output, "completed the requested work\n"),
            None
        );
        assert_eq!(
            detect_backend_terminal_error("claude", 0, output, "completed the requested work\n"),
            None
        );
        assert_eq!(
            detect_backend_terminal_error("opencode", 0, output, "completed the requested work\n"),
            None
        );
    }

    #[test]
    fn detects_claude_usage_limit_from_stream_json() {
        let output = r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["You've hit your usage limit; try again at 08:00"]}"#;
        let error = detect_backend_terminal_error("claude", 1, output, "").unwrap();

        assert_eq!(error.kind, "usage-limit");
        assert_eq!(
            error.message,
            "You've hit your usage limit; try again at 08:00"
        );
    }

    #[test]
    fn detects_codex_usage_limit_from_a_failed_run() {
        let error = detect_backend_terminal_error(
            "codex",
            1,
            "OpenAI Codex\ncompleted with an error\n",
            "You've hit your usage limit\nResets at 2026-08-29 01:00 UTC\n",
        )
        .unwrap();

        assert_eq!(error.kind, "usage-limit");
        assert_eq!(
            error.reset.as_deref(),
            Some("Resets at 2026-08-29 01:00 UTC")
        );
    }

    #[test]
    fn detects_codex_model_capacity_from_a_failed_run() {
        let error = detect_backend_terminal_error(
            "codex",
            1,
            "OpenAI Codex\nsession id: 0199\nERROR: Selected model is at capacity. Please try a different model.\n",
            "",
        )
        .unwrap();

        assert_eq!(error.kind, "capacity");
        assert_eq!(
            error.reason(),
            "capacity: ERROR: Selected model is at capacity. Please try a different model."
        );
        assert_eq!(
            detect_backend_terminal_error(
                "codex",
                0,
                "ERROR: Selected model is at capacity.\n",
                ""
            ),
            None
        );
    }

    #[test]
    fn restricts_pi_and_opencode_to_trailing_error_lines() {
        let prose = "The earlier notes mention authentication failed and usage limit.\n";
        assert_eq!(
            detect_backend_terminal_error("pi", 1, &format!("{prose}completed\n"), ""),
            None
        );
        assert_eq!(
            detect_backend_terminal_error(
                "opencode",
                1,
                &format!("{prose}Error: authentication failed\n"),
                ""
            )
            .map(|error| error.kind),
            Some("authentication".to_owned())
        );
    }

    #[test]
    fn detects_codex_usage_limit_and_keeps_reset_time() {
        let error =
            detect_terminal_error("You've hit your usage limit\nResets at 2026-08-29 01:00 UTC\n")
                .unwrap();

        assert_eq!(error.kind, "usage-limit");
        assert_eq!(
            error.reset.as_deref(),
            Some("Resets at 2026-08-29 01:00 UTC")
        );
        assert!(error.reason().contains("Resets at 2026-08-29 01:00 UTC"));
    }

    #[test]
    fn ignores_output_without_a_terminal_failure() {
        assert_eq!(
            detect_terminal_error("working on the requested change\n"),
            None
        );
    }
}
