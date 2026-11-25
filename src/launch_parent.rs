//! The launch-parent marker: the first line of a run's prompt names the
//! session that dispatched it, in the form tapes reads as the launched
//! session's parent.
//!
//! ```text
//! tapes-parent: <harness>:<session-id>
//! ```
//!
//! `<harness>` is `antigravity`, `claude`, `codex`, `pi` or `opencode`; `<session-id>` is 1
//! to 128 ASCII letters, digits, `-`, `_` or `.`. A caller the marker cannot
//! name gets no marker, since tapes reads any other `tapes-parent:` line as
//! malformed.

use crate::events::Caller;

const PREFIX: &str = "tapes-parent: ";

const HARNESSES: [&str; 5] = ["antigravity", "claude", "codex", "pi", "opencode"];

const MAX_ID_BYTES: usize = 128;

/// The marker line naming `caller`, without its line feed.
pub fn marker(caller: &Caller) -> Option<String> {
    let id = caller.session.as_str();
    let nameable = HARNESSES.contains(&caller.harness.as_str())
        && !id.is_empty()
        && id.len() <= MAX_ID_BYTES
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte));
    nameable.then(|| format!("{PREFIX}{}:{id}", caller.harness))
}

/// `brief` opening with the marker line naming `caller`.
pub fn with_marker(brief: &str, caller: Option<&Caller>) -> String {
    match caller.and_then(marker) {
        Some(line) => format!("{line}\n{brief}"),
        None => brief.to_owned(),
    }
}

/// `brief` without the marker line [`with_marker`] opens it with for `caller`.
pub fn without_marker(brief: &str, caller: Option<&Caller>) -> String {
    caller
        .and_then(marker)
        .and_then(|line| brief.strip_prefix(&format!("{line}\n")))
        .unwrap_or(brief)
        .to_owned()
}
