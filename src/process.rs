use anyhow::{bail, Context, Result};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::thread;

use crate::store::{ExitRecord, RunPaths};
use crate::terminal::detect_backend_terminal_error;
use crate::{extract_claude_result, extract_claude_session_id, extract_codex_session_id, RunStore};
use chrono::Utc;

/// Spawn the Rust supervisor and return the backend child pid without waiting
/// for either process. The supervisor remains responsible for writing `exit`.
pub fn spawn_detached(paths: &RunPaths) -> Result<u32> {
    let supervisor = std::env::current_exe().context("locate agent-delegate supervisor")?;
    spawn_detached_with_supervisor(&supervisor, paths)
}

/// Testable form of [`spawn_detached`] with an explicit supervisor executable.
pub fn spawn_detached_with_supervisor(supervisor_program: &Path, paths: &RunPaths) -> Result<u32> {
    let mut supervisor_command = Command::new(supervisor_program);
    supervisor_command
        .arg("__supervise")
        .arg("--run-dir")
        .arg(&paths.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    install_new_session(&mut supervisor_command)?;
    let mut supervisor = supervisor_command
        .spawn()
        .with_context(|| format!("spawn supervisor {}", supervisor_program.display()))?;

    let stdout = supervisor
        .stdout
        .take()
        .context("capture supervisor child-pid announcement")?;
    let mut line = String::new();
    BufReader::new(stdout)
        .read_line(&mut line)
        .context("read supervisor child-pid announcement")?;
    let line = line.trim();
    if let Some(error) = line.strip_prefix("supervisor-error:") {
        bail!("supervisor refused run: {}", error.trim());
    }
    let Some(pid) = line.strip_prefix("child-pid:") else {
        bail!("supervisor exited without announcing a child pid")
    };
    let pid = pid
        .trim()
        .parse::<u32>()
        .context("parse supervisor child pid")?;

    // Dropping Child does not wait for or terminate it. Its backend child is
    // already in its own session and the supervisor has its own null stdio.
    drop(supervisor);
    Ok(pid)
}

/// Run the hidden intermediate process that owns the backend child.
pub fn run_supervisor(run_dir: &Path) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let initial_meta = paths.read_meta()?;
    let prompt = if initial_meta.prompt_on_stdin {
        Some(paths.read_brief()?)
    } else {
        None
    };

    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
        .with_context(|| format!("open log {}", paths.log.display()))?;
    let log_stderr = log.try_clone().context("duplicate log descriptor")?;

    let mut command = Command::new(&initial_meta.program);
    command
        .args(&initial_meta.argv)
        .current_dir(&initial_meta.cwd)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_stderr));
    if prompt.is_some() {
        command.stdin(Stdio::piped());
    } else {
        command.stdin(Stdio::null());
    }

    install_new_session(&mut command)?;
    let mut child = command.spawn().with_context(|| {
        format!(
            "spawn backend {} in {}",
            initial_meta.program,
            initial_meta.cwd.display()
        )
    })?;

    let child_pid = child.id();
    paths.modify_meta(|meta| meta.child_pid = Some(child_pid))?;
    println!("child-pid:{child_pid}");
    std::io::stdout()
        .flush()
        .context("flush supervisor child-pid announcement")?;

    let prompt_writer = prompt.map(|prompt| {
        let mut stdin = child
            .stdin
            .take()
            .expect("stdin was configured as piped for a prompt");
        thread::spawn(move || {
            let _ = stdin.write_all(prompt.as_bytes());
        })
    });

    let status = child.wait().context("wait for backend child")?;
    if let Some(writer) = prompt_writer {
        let _ = writer.join();
    }

    finish_run(&paths, status)
}

fn finish_run(paths: &RunPaths, status: ExitStatus) -> Result<()> {
    let log_output = read_log(&paths.log)?;
    let meta = paths.modify_meta(|meta| {
        if meta.session_id.is_none() {
            meta.session_id = extract_backend_session_id(&meta.backend, &log_output);
        }
    })?;

    if meta.backend == "claude" {
        if let (Some(report_path), Some(report)) = (
            meta.report_path.as_deref(),
            extract_claude_result(&log_output),
        ) {
            fs::write(report_path, report)
                .with_context(|| format!("write claude report {}", report_path.display()))?;
        }
    }

    let report_output = meta
        .report_path
        .as_deref()
        .and_then(|path| fs::read(path).ok())
        .map(|output| String::from_utf8_lossy(&output).into_owned())
        .unwrap_or_default();
    let reason = meta.stall_reason.clone().or_else(|| {
        detect_backend_terminal_error(
            &meta.backend,
            exit_status_code(status),
            &log_output,
            &report_output,
        )
        .map(|error| format!("terminal backend error: {}", error.reason()))
    });
    paths.write_exit(&ExitRecord {
        status: exit_status_code(status),
        end_timestamp: Utc::now(),
        reason,
    })
}

/// Kill a backend child and any descendants in the session it owns.
pub fn kill_child(pid: u32) -> Result<()> {
    if pid == 0 || pid == std::process::id() {
        bail!("refused to kill invalid backend child pid {pid}");
    }

    #[cfg(unix)]
    {
        let process_group = -(pid as libc::pid_t);
        let result = unsafe { libc::kill(process_group, libc::SIGKILL) };
        if result == 0 {
            return Ok(());
        }

        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error).context("kill backend process group");
        }

        let result = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        if result == -1 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error).context("kill backend child");
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let _ = pid;
        bail!("killing detached backend sessions requires a Unix host")
    }
}

fn extract_backend_session_id(backend: &str, output: &str) -> Option<String> {
    match backend {
        "claude" => extract_claude_session_id(output),
        "codex" => extract_codex_session_id(output),
        "opencode" => extract_opencode_session_id(output),
        _ => None,
    }
}

fn extract_opencode_session_id(output: &str) -> Option<String> {
    for marker in ["session id:", "session_id:", "sessionID:"] {
        if let Some(id) = output.lines().find_map(|line| {
            let value = line.trim().strip_prefix(marker)?.trim();
            valid_session_token(value).then(|| value.to_owned())
        }) {
            return Some(id);
        }
    }

    for marker in ["\"session_id\":\"", "\"sessionID\":\""] {
        if let Some(start) = output.find(marker) {
            let value = &output[start + marker.len()..];
            let value = value.split('"').next().unwrap_or_default();
            if valid_session_token(value) {
                return Some(value.to_owned());
            }
        }
    }
    None
}

fn valid_session_token(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_whitespace)
}

fn read_log(path: &Path) -> Result<String> {
    let output = fs::read(path).with_context(|| format!("read log {}", path.display()))?;
    Ok(String::from_utf8_lossy(&output).into_owned())
}

fn paths_for_directory(run_dir: &Path) -> Result<RunPaths> {
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("run directory has no valid handle")?;
    RunStore::new(
        run_dir
            .parent()
            .and_then(Path::parent)
            .context("run directory is not below a runs directory")?,
    )
    .paths(handle)
}

fn install_new_session(command: &mut Command) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        // `pre_exec` is the child-side hook: no backend code runs before the
        // session boundary is established.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = command;
        bail!("detached backend sessions require a Unix host")
    }
}

fn exit_status_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        128 + status.signal().unwrap_or(1)
    }
    #[cfg(not(unix))]
    {
        1
    }
}

/// Record failures in the intermediate process so a malformed run does not
/// remain indistinguishable from a backend that is still working.
pub fn record_supervisor_failure(run_dir: &Path, error: &anyhow::Error) -> Result<()> {
    let paths = paths_for_directory(run_dir)?;
    let reason = format!("supervisor failure: {error:#}");
    if let Ok(mut log) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log)
    {
        let _ = writeln!(log, "{reason}");
    }
    paths.write_exit(&ExitRecord {
        status: 1,
        end_timestamp: Utc::now(),
        reason: Some(reason),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_token_extraction_requires_an_explicit_opencode_label() {
        assert_eq!(
            extract_opencode_session_id("reasoning id: not-a-session\nsessionID: abc-123\n"),
            Some("abc-123".to_owned())
        );
        assert_eq!(extract_opencode_session_id("message id: abc-123"), None);
    }

    #[test]
    fn backend_session_extraction_reads_claude_stream_json() {
        let id = "00000000-0000-4000-8000-000000000001";
        let output = format!("{{\"type\":\"result\",\"session_id\":\"{id}\"}}\n");
        assert_eq!(
            extract_backend_session_id("claude", &output),
            Some(id.to_owned())
        );
    }
}
