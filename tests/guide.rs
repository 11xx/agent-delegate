//! Contract tests for the no-argument workflow guide.

use std::process::Command;

fn guide() -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .output()
        .expect("run agent-delegate with no arguments");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("guide is valid UTF-8");
    // Line wrapping is not part of the contract; compare single-spaced text.
    stdout.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn guide_names_a_wait_path_for_every_supervisor_and_the_follow_up_shapes() {
    let guide = guide();
    for required in [
        "Only Codex has a delivery adapter here",
        "Codex: watch <HANDLE> --notify <SESSION-ID>",
        "agent-tapes-discovery at arm time",
        "unsupported harnesses and incomplete discovery fail before arming",
        "Claude Code: run `agent-delegate wait <HANDLE>` as a backgrounded Bash call",
        "pi: its bash tool cannot background a call, so wait through the subagent tool",
        "resume in place while the cache is warm",
        "fork when two directions must run from one prefix",
        "harness-status is the authority",
        "Claude, Codex, and Pi report their non-interactive runs",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
}

#[test]
fn watch_help_uses_native_session_selection_and_names_delivery_limits() {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["watch", "--help"])
        .output()
        .expect("run watch help");
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).expect("help is valid UTF-8");
    assert!(help.contains("--notify <SESSION-ID>"));
    assert!(help.contains("unambiguous prefix"));
    assert!(help.contains("delivery supports Codex only"));
}

fn stdout_of(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(args)
        .output()
        .expect("run agent-delegate");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("output is valid UTF-8");
    stdout.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn computer_use_guide_describes_awaiting_context_as_the_queued_state() {
    let guide = stdout_of(&["computer-use"]);
    assert!(
        !guide.contains("reserved for a future"),
        "awaiting-context is a live state"
    );
    assert!(guide.contains("A queued follow-up waits as awaiting-context"));
}

#[test]
fn context_flags_advertise_only_what_they_accept() {
    for command in ["run", "resume", "fork"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(help.contains("--context <FILE>"), "{command}: {help}");
        assert!(!help.contains("FILE|-"), "{command} advertises stdin");
    }
}
