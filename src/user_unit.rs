//! Transient user units for detached helpers that must outlive their caller.
//!
//! A process inherits its caller's control group, and a systemd unit stopped
//! under the default `KillMode=control-group` kills everything in it. Each
//! helper that outlives its caller therefore starts in its own transient scope
//! of the user manager. `systemd-run --user --scope` registers itself in the
//! new scope and only then executes the helper, so the helper never runs in the
//! caller's control group. Without a reachable user manager the helper runs
//! where its caller does, and the caller's unit decides its lifetime.
//!
//! The helper's arguments reach it verbatim. A systemd-run that can expand
//! `${VARIABLE}` in them, by default since systemd 258 and switchable since
//! 254, is told not to; an older one never expands a scope's command line.
//!
//! A unit name stays within systemd's 255-character limit: a longer one keeps
//! its leading part and ends in a digest of the whole name.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

/// How long a launch may take to query the user manager, have `systemd-run`
/// register a scope and start the helper.
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(10);
const LAUNCH_POLL: Duration = Duration::from_millis(5);

/// systemd's limit on a unit name, suffix included.
const UNIT_NAME_MAX: usize = 255;
const SCOPE_SUFFIX: &str = ".scope";
/// Hex digits of the full name's SHA-256 kept in a shortened unit name.
const DIGEST_DIGITS: usize = 32;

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

/// Check within the 10-second launch deadline that a user manager answers,
/// returning why it does not.
pub fn manager_available() -> std::result::Result<(), String> {
    manager_answers(launch_deadline())
}

/// The deadline for a launch that starts now.
pub(crate) fn launch_deadline() -> Instant {
    Instant::now() + LAUNCH_TIMEOUT
}

pub(crate) fn manager_answers(deadline: Instant) -> std::result::Result<(), String> {
    let output = probe(
        Command::new("systemctl").args(["--user", "show", "--property=ControlGroup"]),
        deadline,
    )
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

/// The systemd-run option that keeps a scope's command line verbatim, when
/// this systemd-run has one. Learned from its help once per process.
pub(crate) fn verbatim_switch(
    deadline: Instant,
) -> std::result::Result<Option<&'static str>, String> {
    static SWITCH: OnceLock<Option<&'static str>> = OnceLock::new();
    if let Some(switch) = SWITCH.get() {
        return Ok(*switch);
    }
    let output = probe(Command::new("systemd-run").arg("--help"), deadline)
        .map_err(|error| format!("systemd-run --help: {error}"))?;
    if !output.status.success() {
        return Err(format!("systemd-run --help: {}", output.status));
    }
    let switch = String::from_utf8_lossy(&output.stdout)
        .contains("--expand-environment")
        .then_some("--expand-environment=no");
    Ok(*SWITCH.get_or_init(|| switch))
}

/// Run a short query to completion by `deadline`. Its process group is killed
/// once it exits or the deadline passes, so neither the query nor anything it
/// left behind holds the output pipes open.
pub(crate) fn probe(
    command: &mut Command,
    deadline: Instant,
) -> std::result::Result<Output, String> {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|error| error.to_string())?;
    let group = child.id() as libc::pid_t;
    let finished = loop {
        match exited_unreaped(child.id()) {
            Ok(true) => break Ok(()),
            Ok(false) if Instant::now() >= deadline => {
                break Err(format!(
                    "did not answer by the {LAUNCH_TIMEOUT:?} launch deadline"
                ))
            }
            Ok(false) => thread::sleep(LAUNCH_POLL),
            Err(error) => break Err(error.to_string()),
        }
    };
    // The unreaped leader keeps the group's id from being reused.
    unsafe { libc::killpg(group, libc::SIGKILL) };
    let output = child
        .wait_with_output()
        .map_err(|error| error.to_string())?;
    finished.map(|()| output)
}

/// A helper that outlives its caller yet shares the caller's control group,
/// because its own scope could not be started.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct SharedHelper {
    /// What the helper does, such as `wait guardian`.
    pub helper: String,
    /// The scope it would have run in.
    pub unit: String,
    pub reason: String,
}

impl SharedHelper {
    /// One line naming the helper, its intended scope and the reason.
    pub fn render(&self) -> String {
        format!(
            "{} shares the caller's cgroup instead of {}: {}",
            self.helper, self.unit, self.reason
        )
    }
}

/// The scope unit for `name`, within systemd's unit-name limit. A name too
/// long for it keeps its leading part and ends in a digest of the whole name,
/// so distinct names keep distinct units.
pub fn scope_unit(name: &str) -> String {
    let stem_max = UNIT_NAME_MAX - SCOPE_SUFFIX.len();
    if name.len() <= stem_max {
        return format!("{name}{SCOPE_SUFFIX}");
    }
    let digest = format!("{:x}", Sha256::digest(name.as_bytes()));
    let mut keep = stem_max - 1 - DIGEST_DIGITS;
    while !name.is_char_boundary(keep) {
        keep -= 1;
    }
    format!(
        "{}-{}{SCOPE_SUFFIX}",
        &name[..keep],
        &digest[..DIGEST_DIGITS]
    )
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

/// Spawn `program` in the transient scope [`scope_unit`] names for `name`.
/// `configure` adds the helper's arguments, stdio and pre-exec hooks; it runs
/// once for the scoped launch and again for a launch in the caller's control
/// group when the scope cannot be created. The scoped child is returned only
/// once it is running `program` inside the scope, so the caller may exit as
/// soon as this returns. The whole launch, the manager and systemd-run queries
/// included, takes at most 10 seconds before it falls back.
pub fn spawn(
    name: &str,
    program: &Path,
    configure: impl Fn(&mut Command) -> Result<()>,
) -> Result<(Child, Placement)> {
    let unit = scope_unit(name);
    let shared = |reason: String| -> Result<(Child, Placement)> {
        let mut command = Command::new(program);
        configure(&mut command)?;
        let child = command
            .spawn()
            .with_context(|| format!("spawn {}", program.display()))?;
        Ok((child, Placement::shared(reason)))
    };
    let deadline = launch_deadline();
    if let Err(reason) = manager_answers(deadline) {
        return shared(reason);
    }
    let verbatim = match verbatim_switch(deadline) {
        Ok(verbatim) => verbatim,
        Err(reason) => return shared(reason),
    };
    let mut command = Command::new("systemd-run");
    command
        .args(["--user", "--scope", "--quiet", "--collect"])
        .args(verbatim)
        .arg(format!("--unit={unit}"))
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
    let unit_argument = format!("--unit={unit}");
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
        if Instant::now() >= deadline {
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

    /// A helper whose name is longer than systemd's unit-name limit still runs
    /// in a scope of its own, and names that differ only past the limit keep
    /// distinct scopes. The rejected behaviours are a scope name systemd
    /// refuses, which leaves the helper in its caller's cgroup, and a
    /// shortening that lets two helpers contend for one unit.
    #[test]
    fn a_name_past_the_unit_name_limit_still_gets_a_scope_of_its_own() {
        let long = |tail: &str| {
            format!(
                "agent-delegate-test-long-{}-{}-{tail}",
                std::process::id(),
                "x".repeat(UNIT_NAME_MAX)
            )
        };
        let (first, second) = (long("0"), long("1"));
        assert_ne!(scope_unit(&first), scope_unit(&second));
        assert_eq!(scope_unit(&first), scope_unit(&first));
        for name in [&first, &second] {
            let unit = scope_unit(name);
            assert_eq!(unit.len(), UNIT_NAME_MAX, "{unit}");
            assert!(unit.starts_with(&name[..64]), "{unit}");
        }
        let short = "agent-delegate-test-short";
        assert_eq!(scope_unit(short), format!("{short}.scope"));

        if let Err(reason) = manager_available() {
            eprintln!("skipping user-unit test: {reason}");
            return;
        }
        let helpers: Vec<_> = [&first, &second]
            .into_iter()
            .map(|name| {
                spawn(name, Path::new("/bin/sleep"), |command| {
                    command.arg("30");
                    Ok(())
                })
                .unwrap()
            })
            .collect();
        for (mut child, placement) in helpers {
            let cgroup = process_cgroup(&child.id().to_string());
            let _ = child.kill();
            let _ = child.wait();
            let unit = placement
                .unit
                .unwrap_or_else(|| panic!("long name fell back: {:?}", placement.shared_reason));
            assert!(
                cgroup.is_some_and(|cgroup| cgroup.ends_with(&format!("/{unit}"))),
                "{unit}"
            );
        }
    }

    /// A helper argument holding a literal `${VARIABLE}` reaches the helper
    /// unchanged. The rejected behaviour is systemd-run expanding it, here to
    /// an empty string, before it executes the helper.
    #[test]
    fn helper_arguments_reach_the_helper_verbatim() {
        if let Err(reason) = manager_available() {
            eprintln!("skipping user-unit test: {reason}");
            return;
        }
        let literal = "literal-${AGENT_DELEGATE_TEST_UNSET}-$AGENT_DELEGATE_TEST_UNSET-$$";
        let name = format!("agent-delegate-test-verbatim-{}", std::process::id());
        let (child, placement) = spawn(&name, Path::new("/usr/bin/printf"), |command| {
            command.args(["%s", literal]).stdout(Stdio::piped());
            Ok(())
        })
        .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(placement.unit.is_some(), "{placement:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), literal);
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
