//! Waits for the detached writers adapters hand their delivery stages to.
//!
//! A writer starts before the command that spawned it exits, and until it
//! has finished its command line names the run directory it writes to. Once
//! no such process remains for any run below a fixture's root, every stage
//! those commands deferred is in its run's event log.

use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

/// Wait until no stage writer for a run below `root` is running.
#[track_caller]
pub fn settle(root: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while running(root) {
        assert!(
            Instant::now() < deadline,
            "a stage writer below {} is still running",
            root.display()
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Whether a stage writer for a run below `root` is running.
pub fn running(root: &Path) -> bool {
    let root = root.to_string_lossy();
    fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| {
            fs::read(entry.path().join("cmdline")).is_ok_and(|cmdline| {
                let arguments: Vec<_> = cmdline
                    .split(|byte| *byte == 0)
                    .map(String::from_utf8_lossy)
                    .collect();
                arguments
                    .iter()
                    .any(|argument| argument == "__record-stages")
                    && arguments
                        .iter()
                        .any(|argument| argument.starts_with(root.as_ref()))
            })
        })
}
