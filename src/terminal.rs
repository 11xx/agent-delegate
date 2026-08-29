use serde::{Deserialize, Serialize};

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

/// Detect usage-limit and authentication failures in backend output.
pub fn detect_terminal_error(output: &str) -> Option<TerminalError> {
    for (index, line) in output.lines().enumerate() {
        let lower = line.to_ascii_lowercase();
        let kind = if lower.contains("refresh_token_invalidated")
            || lower.contains("authentication failed")
            || lower.contains("authentication error")
            || lower.contains("unauthorized")
            || lower.contains("invalid api key")
            || lower.contains("invalid_api_key")
            || lower.contains("no api key")
            || lower.contains("not authenticated")
            || lower.contains("login required")
            || lower.contains("token expired")
            || lower.contains("token has expired")
            || lower.contains("credential")
        {
            Some("authentication")
        } else if lower.contains("you've hit your usage limit")
            || lower.contains("you have hit your usage limit")
            || lower.contains("usage limit")
            || lower.contains("rate limit")
            || lower.contains("quota exceeded")
            || lower.contains("quota exhausted")
        {
            Some("usage-limit")
        } else {
            None
        };

        let Some(kind) = kind else { continue };
        let message = line.trim();
        if message.is_empty() {
            continue;
        }
        let reset = output
            .lines()
            .enumerate()
            .filter(|(candidate_index, candidate)| {
                *candidate_index != index && is_reset_line(candidate)
            })
            .map(|(_, candidate)| candidate.trim())
            .find(|candidate| !candidate.is_empty())
            .map(str::to_owned);

        return Some(TerminalError {
            kind: kind.to_owned(),
            message: message.to_owned(),
            reset,
        });
    }
    None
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
