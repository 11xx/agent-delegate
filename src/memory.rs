use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const DEFAULT_RUN_BYTES: u64 = 6 * 1024 * 1024 * 1024;
pub const DEFAULT_TOTAL_BYTES: u64 = 16 * 1024 * 1024 * 1024;
pub const SLICE: &str = "agent-delegate.slice";

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct MemoryLimit {
    pub requested_bytes: u64,
    pub total_bytes: u64,
    #[serde(default)]
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup: Option<String>,
    #[serde(default)]
    pub oom_kill: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    memory_max: Option<String>,
    #[serde(default)]
    memory_total: Option<String>,
}

pub fn parse_size(value: &str) -> Result<u64> {
    let value = value.trim();
    let digits = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let multiple: u64 = match value[digits.len()..].to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "K" | "KIB" => 1024,
        "M" | "MIB" => 1024 * 1024,
        "G" | "GIB" => 1024 * 1024 * 1024,
        _ => bail!("invalid memory size {value:?}; use bytes, K, M, or G"),
    };
    let count: u64 = digits
        .parse()
        .context("memory size needs a positive integer")?;
    let bytes = count
        .checked_mul(multiple)
        .context("memory size is too large")?;
    if bytes == 0 {
        bail!("memory size must be greater than zero");
    }
    Ok(bytes)
}

pub fn selected(run: Option<&str>) -> Result<MemoryLimit> {
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .context("HOME is not set")?;
    let path = config_home.join("agent-delegate/config.json");
    let config: Config = match fs::read(&path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))?
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Config::default(),
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    let requested_bytes = run
        .or(config.memory_max.as_deref())
        .map(parse_size)
        .transpose()?
        .unwrap_or(DEFAULT_RUN_BYTES);
    let total_bytes = config
        .memory_total
        .as_deref()
        .map(parse_size)
        .transpose()?
        .unwrap_or(DEFAULT_TOTAL_BYTES);
    if requested_bytes > total_bytes {
        bail!("per-run memory limit exceeds the shared slice budget");
    }
    Ok(MemoryLimit {
        requested_bytes,
        total_bytes,
        applied: false,
        unavailable_reason: None,
        unit: None,
        cgroup: None,
        oom_kill: 0,
    })
}

fn output(command: &mut Command) -> std::result::Result<(), String> {
    let result = command.output().map_err(|error| error.to_string())?;
    if result.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&result.stderr).trim().to_owned())
    }
}

pub fn prepare(limit: &MemoryLimit, handle: &str) -> std::result::Result<String, String> {
    output(Command::new("systemctl").args(["--user", "show", "--property=ControlGroup"]))
        .map_err(|error| format!("user systemd manager unavailable: {error}"))?;
    output(Command::new("systemctl").args([
        "--user",
        "set-property",
        "--runtime",
        SLICE,
        &format!("MemoryMax={}", limit.total_bytes),
        "MemorySwapMax=0",
    ]))
    .map_err(|error| format!("user memory controller unavailable: {error}"))?;
    let unit = format!("agent-delegate-{handle}");
    output(Command::new("systemd-run").args([
        "--user",
        "--scope",
        "--quiet",
        &format!("--unit=agent-delegate-probe-{handle}"),
        "-p",
        &format!("Slice={SLICE}"),
        "-p",
        "MemoryMax=16777216",
        "-p",
        "MemorySwapMax=0",
        "-p",
        "OOMPolicy=continue",
        "--",
        "true",
    ]))
    .map_err(|error| format!("delegated memory scope unavailable: {error}"))?;
    Ok(unit)
}

pub fn scope_command(
    command: &mut Command,
    limit: &MemoryLimit,
    unit: &str,
    executable: &Path,
    run_dir: &Path,
) {
    command.args([
        "--user",
        "--scope",
        "--quiet",
        &format!("--unit={unit}"),
        "-p",
        &format!("Slice={SLICE}"),
        "-p",
        &format!("MemoryMax={}", limit.requested_bytes),
        "-p",
        "MemorySwapMax=0",
        // The default stop policy tears the scope down as soon as the kernel
        // OOM-kills a child, which races the helper that reaps the child and
        // records its status. continue keeps the helper alive to report 137.
        "-p",
        "OOMPolicy=continue",
        "--",
    ]);
    command
        .arg(executable)
        .arg("__scope_exec")
        .arg("--run-dir")
        .arg(run_dir);
}

pub fn stop(unit: &str) {
    let _ = Command::new("systemctl")
        .args(["--user", "stop", &format!("{unit}.scope")])
        .output();
}
