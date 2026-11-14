//! Process liveness for fixtures whose children may be reaped by a runner.
#![allow(dead_code)]

use std::{fs, io};

fn stat(pid: u32) -> Option<String> {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => Some(stat),
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            None
        }
        Err(error) => panic!("read state of process {pid}: {error}"),
    }
}

fn live_group(stat: &str) -> Option<libc::pid_t> {
    let (_, fields) = stat.rsplit_once(") ").expect("process stat has a command");
    let mut fields = fields.split_whitespace();
    let state = fields.next().expect("process stat has a state");
    let _parent = fields.next().expect("process stat has a parent");
    let group = fields
        .next()
        .expect("process stat has a group")
        .parse()
        .expect("process group is numeric");
    (!matches!(state, "Z" | "X")).then_some(group)
}

/// A zombie or dead process has exited even while its reaper retains its PID.
/// Sleeping and signal-stopped processes remain alive.
pub fn is_alive(pid: u32) -> bool {
    stat(pid).is_some_and(|stat| live_group(&stat).is_some())
}

/// Whether any member of `group` has yet to exit, including descendants whose
/// leader has already been reaped.
pub fn group_is_alive(group: libc::pid_t) -> bool {
    assert!(group > 0);
    fs::read_dir("/proc").unwrap().any(|entry| {
        let entry = entry.expect("read process directory");
        let Ok(pid) = entry.file_name().to_string_lossy().parse() else {
            return false;
        };
        stat(pid).is_some_and(|stat| live_group(&stat) == Some(group))
    })
}
