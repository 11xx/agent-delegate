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
        "Only Codex has a watch adapter here",
        "Codex: watch <HANDLE> --notify-codex <PARENT-THREAD>",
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
