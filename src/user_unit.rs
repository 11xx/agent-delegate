//! Transient user units for detached helpers that must outlive their caller.
//!
//! A process inherits its caller's control group, and a systemd unit stopped
//! under the default `KillMode=control-group` kills everything in it. Each
//! helper that outlives its caller therefore starts in its own transient scope
//! of the user manager. `systemd-run --user --scope` registers itself in the
//! new scope and only then executes the helper, so the helper never runs in the
//! caller's control group. Without a reachable user manager the helper runs
//! where its caller does, and the caller's unit decides its lifetime.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

/// How long `systemd-run` may take to register a scope and start the helper.
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(10);
const LAUNCH_POLL: Duration = Duration::from_millis(5);

/// Where a detached process runs relative to its caller's control group.
#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct Placement {
    /// The transient scope that owns the process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// The unified control group the process read from its own
    /// `/proc/self/cgroup`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup: Option<String>,
    /// Why the process shares its caller's control group instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_reason: Option<String>,
}

impl Placement {
    fn scoped(unit: String) -> Self {
        Self {
            unit: Some(unit),
            ..Self::default()
        }
    }

    fn shared(reason: String) -> Self {
        Self {
            shared_reason: Some(reason),
            ..Self::default()
        }
    }

    /// One line naming the unit, or why there is none.
    pub fn render(&self) -> String {
        match (&self.unit, &self.shared_reason) {
            (Some(unit), _) => format!(
                "{unit}; cgroup {}",
                self.cgroup.as_deref().unwrap_or("not yet recorded")
            ),
            (None, Some(reason)) => format!("none; shares the caller's cgroup: {reason}"),
            (None, None) => "not recorded".to_owned(),
        }
    }
}

/// Check that a user manager answers, returning why it does not.
pub fn manager_available() -> std::result::Result<(), String> {
    let output = Command::new("systemctl")
        .args(["--user", "show", "--property=ControlGroup"])
        .output()
        .map_err(|error| format!("user systemd manager unavailable: systemctl: {error}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "user systemd manager unavailable: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

/// This process's unified control group.
pub fn own_cgroup() -> Option<String> {
    process_cgroup("self")
}

fn process_cgroup(process: &str) -> Option<String> {
    fs::read_to_string(format!("/proc/{process}/cgroup"))
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(str::to_owned)
}

/// Spawn `program` in the transient scope `<name>.scope`. `configure` adds the
/// helper's arguments, stdio and pre-exec hooks; it runs once for the scoped
/// launch and again for a launch in the caller's control group when the scope
/// cannot be created. The scoped child is returned only once it is running
/// `program` inside the scope, so the caller may exit as soon as this returns.
pub fn spawn(
    name: &str,
    program: &Path,
    configure: impl Fn(&mut Command) -> Result<()>,
) -> Result<(Child, Placement)> {
    let unit = format!("{name}.scope");
    let shared = |reason: String| -> Result<(Child, Placement)> {
        let mut command = Command::new(program);
        configure(&mut command)?;
        let child = command
            .spawn()
            .with_context(|| format!("spawn {}", program.display()))?;
        Ok((child, Placement::shared(reason)))
    };
    if let Err(reason) = manager_available() {
        return shared(reason);
    }
    let mut command = Command::new("systemd-run");
    command
        .args(["--user", "--scope", "--quiet", "--collect"])
        .arg(format!("--unit={name}"))
        .arg("--")
        .arg(program);
    configure(&mut command)?;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return shared(format!("systemd-run: {error}")),
    };
    // The child runs the caller's image until its exec completes, then
    // systemd-run, which joins the scope and executes the helper in place. It
    // is the helper once it is in the scope and its command line is the
    // helper's: a read of systemd-run's can come back truncated, so only a
    // whole helper command line that never names the unit counts. A zombie
    // keeps its cgroup, so an exit inside the scope was the helper's and one
    // outside it was systemd-run failing.
    let unit_argument = format!("--unit={name}");
    let mut helper_cmdline = Vec::new();
    for argument in command
        .get_args()
        .skip_while(|argument| *argument != "--")
        .skip(1)
    {
        helper_cmdline.extend_from_slice(argument.as_encoded_bytes());
        helper_cmdline.push(0);
    }
    let in_scope = |pid: &str| {
        process_cgroup(pid).is_some_and(|cgroup| {
            cgroup
                .trim_end_matches(" (deleted)")
                .ends_with(&format!("/{unit}"))
        })
    };
    let started = Instant::now();
    loop {
        let pid = child.id().to_string();
        if exited_unreaped(child.id()).context("wait for systemd-run")? {
            if in_scope(&pid) {
                return Ok((child, Placement::scoped(unit)));
            }
            let status = child.wait().context("reap systemd-run")?;
            return shared(format!("systemd-run could not start {unit}: {status}"));
        }
        let running_helper = fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|cmdline| {
            let whole = cmdline == helper_cmdline
                || cmdline
                    .strip_suffix(helper_cmdline.as_slice())
                    .is_some_and(|prefix| prefix.ends_with(b"\0"));
            whole
                && !cmdline
                    .split(|byte| *byte == 0)
                    .any(|argument| argument == unit_argument.as_bytes())
        });
        if running_helper && in_scope(&pid) {
            return Ok((child, Placement::scoped(unit)));
        }
        if started.elapsed() >= LAUNCH_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            return shared(format!(
                "systemd-run did not start {unit} within {LAUNCH_TIMEOUT:?}"
            ));
        }
        thread::sleep(LAUNCH_POLL);
    }
}

/// Whether the child `pid` has exited, observed without reaping it.
fn exited_unreaped(pid: u32) -> std::io::Result<bool> {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if result == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(unsafe { info.si_pid() } != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn counter(name: &str) -> PathBuf {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/user-unit-{name}-{}", std::process::id()));
        let _ = fs::remove_file(&path);
        path
    }

    fn launches(path: &Path) -> usize {
        fs::read_to_string(path).map_or(0, |text| text.lines().count())
    }

    fn counting_helper(path: &Path) -> impl Fn(&mut Command) -> Result<()> + '_ {
        move |command| {
            command
                .args(["-c", "echo launched >> \"$1\"; exit 3", "sh"])
                .arg(path);
            Ok(())
        }
    }

    /// A helper that exits before its launch is observed still ran in its
    /// scope and is reported once. The rejected behaviour is reading that exit
    /// as a failed systemd-run and launching the helper a second time.
    #[test]
    fn a_helper_that_exits_at_once_is_launched_once_in_its_scope() {
        if let Err(reason) = manager_available() {
            eprintln!("skipping user-unit test: {reason}");
            return;
        }
        let path = counter("fast");
        let name = format!("agent-delegate-test-fast-{}", std::process::id());
        let (mut child, placement) =
            spawn(&name, Path::new("/bin/sh"), counting_helper(&path)).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(3));
        assert_eq!(placement.unit.as_deref(), Some(&*format!("{name}.scope")));
        assert_eq!(launches(&path), 1);
        let _ = fs::remove_file(path);
    }

    /// `spawn` returns only once the child is the helper inside its scope, so
    /// a caller may exit at once even when the helper's path, such as
    /// `/proc/<caller>/exe`, dies with it. The rejected behaviour is returning
    /// while the child is still the caller's image or systemd-run.
    #[test]
    fn spawn_returns_the_helper_already_running_in_its_scope() {
        if let Err(reason) = manager_available() {
            eprintln!("skipping user-unit test: {reason}");
            return;
        }
        let launches: Vec<_> = (0..8)
            .map(|worker| {
                thread::spawn(move || {
                    for attempt in 0..25 {
                        let name = format!(
                            "agent-delegate-test-ready-{}-{worker}-{attempt}",
                            std::process::id()
                        );
                        let (mut child, placement) =
                            spawn(&name, Path::new("/bin/sleep"), |command| {
                                command.arg("30");
                                Ok(())
                            })
                            .unwrap();
                        let pid = child.id().to_string();
                        let cmdline = fs::read(format!("/proc/{pid}/cmdline")).unwrap();
                        let cgroup = process_cgroup(&pid);
                        let _ = child.kill();
                        let status = child.wait();
                        assert_eq!(placement.unit.as_deref(), Some(&*format!("{name}.scope")));
                        assert_eq!(cmdline, b"/bin/sleep\x0030\x00", "{name}: {status:?}");
                        assert!(
                            cgroup
                                .is_some_and(|cgroup| cgroup.ends_with(&format!("/{name}.scope"))),
                            "{name}"
                        );
                    }
                })
            })
            .collect();
        for launch in launches {
            launch.join().unwrap();
        }
    }

    /// A systemd-run that cannot create the scope, here because a live unit
    /// already holds its name, leaves the helper to run once in the caller's
    /// cgroup, with the reason recorded.
    #[test]
    fn a_scope_systemd_run_cannot_create_falls_back_once() {
        if let Err(reason) = manager_available() {
            eprintln!("skipping user-unit test: {reason}");
            return;
        }
        let path = counter("taken");
        let name = format!("agent-delegate-test-taken-{}", std::process::id());
        let mut holder = Command::new("systemd-run")
            .args(["--user", "--scope", "--quiet", "--collect"])
            .arg(format!("--unit={name}"))
            .args(["--", "sleep", "60"])
            .spawn()
            .unwrap();
        let deadline = Instant::now() + LAUNCH_TIMEOUT;
        while !process_cgroup(&holder.id().to_string())
            .is_some_and(|cgroup| cgroup.ends_with(&format!("/{name}.scope")))
        {
            assert!(Instant::now() < deadline, "holder scope did not start");
            thread::sleep(LAUNCH_POLL);
        }
        let launched = spawn(&name, Path::new("/bin/sh"), counting_helper(&path));
        let _ = holder.kill();
        let _ = holder.wait();
        let (mut child, placement) = launched.unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(3));
        assert_eq!(placement.unit, None);
        assert!(
            placement
                .shared_reason
                .as_deref()
                .is_some_and(|reason| reason.starts_with("systemd-run could not start")),
            "{placement:?}"
        );
        assert_eq!(launches(&path), 1);
        let _ = fs::remove_file(path);
    }
}
