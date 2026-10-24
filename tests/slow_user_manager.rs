//! A user manager that never answers costs a helper launch no more than the
//! launch deadline. The only test in its binary, since it points `PATH` at a
//! `systemctl` that stalls.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::user_unit;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// The launch deadline `user_unit` applies, and the slack a loaded machine
/// may add before the fallback returns.
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(10);
const SLACK: Duration = Duration::from_secs(5);

/// A `systemctl` that stalls makes `spawn` fall back to the caller's cgroup
/// within the launch deadline, with the reason recorded, and the stalled
/// query is killed and reaped. The rejected behaviour is a launch that blocks
/// on the query for as long as it stalls.
#[test]
fn a_stalled_user_manager_query_falls_back_within_the_launch_deadline() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("target/slow-user-manager-{}", std::process::id()));
    let bin = root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let pid_file = root.join("systemctl.pid");
    let systemctl = bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n",
            pid_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();
    let mut path = bin.clone().into_os_string();
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    std::env::set_var("PATH", path);

    let (sender, receiver) = mpsc::channel();
    let started = Instant::now();
    thread::spawn(move || {
        let launched = user_unit::spawn(
            &format!("agent-delegate-test-slow-manager-{}", std::process::id()),
            Path::new("/bin/true"),
            |command| {
                command.stdout(Stdio::null());
                Ok(())
            },
        );
        let _ = sender.send(launched.map(|(mut child, placement)| {
            let _ = child.wait();
            placement
        }));
    });
    let placement = receiver
        .recv_timeout(LAUNCH_TIMEOUT + SLACK)
        .unwrap_or_else(|_| {
            panic!(
                "spawn did not return within {:?} of a stalled systemctl",
                LAUNCH_TIMEOUT + SLACK
            )
        })
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(placement.unit, None, "{placement:?}");
    let reason = placement.shared_reason.unwrap_or_default();
    assert!(
        reason.starts_with("user systemd manager unavailable")
            && reason.contains("launch deadline"),
        "{reason}"
    );
    assert!(
        elapsed >= LAUNCH_TIMEOUT,
        "fell back after only {elapsed:?}"
    );
    let query = fs::read_to_string(&pid_file).unwrap();
    assert!(
        !Path::new(&format!("/proc/{}", query.trim())).exists(),
        "the stalled systemctl {} is still running or unreaped",
        query.trim()
    );
    let _ = fs::remove_dir_all(root);
}
