//! Arming a completion watch runs `codex queue --help` under a deadline. This
//! binary holds a single test so that its thread count is the arming call's
//! alone.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::{arm_completion_watch_for, NotificationTarget, RunStore};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

const HELD_HELP: &str = r#"#!/bin/sh
printf '%s\n' 'Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>'
(while [ -e "$BOUNDED_PIPE_HOLD" ]; do sleep 0.1; done) &
exit 0
"#;

fn threads() -> usize {
    fs::read_dir("/proc/self/task").unwrap().count()
}

/// Claim: a capability check whose `codex` exits while a descendant keeps its
/// output pipes open returns at the deadline with the collection failure and
/// leaves no thread of its own running. Rejects collection that abandons a
/// blocked reader per call, which accumulates in a long-lived caller.
#[test]
fn a_held_capability_pipe_leaves_no_reader_behind() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "target/bounded-collection-tests-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let bin = root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    // Written before this process forks anything, so no child holds it open.
    let codex = bin.join("codex");
    fs::write(&codex, HELD_HELP).unwrap();
    fs::set_permissions(&codex, fs::Permissions::from_mode(0o755)).unwrap();
    let hold = root.join("pipe-hold");
    fs::write(&hold, "").unwrap();
    let mut path = OsString::from(&bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    std::env::set_var("PATH", path);
    std::env::set_var("BOUNDED_PIPE_HOLD", &hold);

    let paths = RunStore::new(root.join("store")).paths("probe").unwrap();
    let before = threads();
    let started = Instant::now();
    let result = arm_completion_watch_for(
        &paths,
        NotificationTarget {
            session_id: "019f0000-0000-7000-8000-0000000000a1".into(),
            harness: "codex".into(),
        },
        false,
    );
    let elapsed = started.elapsed();
    let after = threads();
    fs::remove_file(&hold).unwrap();

    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("output stayed open past"), "{error}");
    assert!(
        elapsed < Duration::from_secs(20),
        "returned after {elapsed:?}"
    );
    assert_eq!(after, before, "the arming call left threads running");
    let _ = fs::remove_dir_all(&root);
}
