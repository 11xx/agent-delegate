use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Instant;

pub const DEFAULT_RUN_BYTES: u64 = 6 * 1024 * 1024 * 1024;
pub const DEFAULT_TOTAL_BYTES: u64 = 16 * 1024 * 1024 * 1024;
pub const SLICE: &str = "agent-delegate.slice";
const PROBE_LIMIT_BYTES: u64 = 16 * 1024 * 1024;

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
    #[serde(default)]
    pub oom_kill_observed: bool,
    #[serde(default)]
    pub effective_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct MemoryObservation {
    pub requested_bytes: u64,
    pub applied: Option<bool>,
    pub effective_bytes: Option<u64>,
    pub oom_kill: Option<u64>,
    pub terminal_reason: Option<String>,
}

pub(crate) fn effective_limit(root: &Path, scope: &Path) -> Option<u64> {
    if !scope.starts_with(root)
        || scope
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return None;
    }
    let mut cap = None;
    let mut current = scope;
    loop {
        let text = match fs::read_to_string(current.join("memory.max")) {
            Ok(text) => text,
            Err(error) if current == root && error.kind() == std::io::ErrorKind::NotFound => {
                return cap
            }
            Err(_) => return None,
        };
        if text.trim() != "max" {
            let bytes = text.trim().parse::<u64>().ok()?;
            cap = Some(cap.map_or(bytes, |value: u64| value.min(bytes)));
        }
        if current == root {
            return cap;
        }
        current = current.parent().filter(|path| path.starts_with(root))?;
    }
}

pub fn observe(
    paths: &crate::RunPaths,
    meta: &crate::RunMeta,
    status: Option<i32>,
) -> Option<MemoryObservation> {
    let memory = meta.memory.as_ref()?;
    let retained = fs::read(paths.dir.join("scope-status"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let retained_kills = retained.as_ref().and_then(|value| {
        let count = value["oom_kill"].as_u64()?;
        (count > 0 || value["oom_kill_observed"] == true).then_some(count)
    });
    let kills = (memory.oom_kill_observed || memory.oom_kill > 0).then_some(memory.oom_kill);
    let oom_kill = match (kills, retained_kills) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let effective_bytes = memory.effective_bytes.or_else(|| {
        let root = Path::new("/sys/fs/cgroup");
        effective_limit(
            root,
            &root.join(memory.cgroup.as_ref()?.trim_start_matches('/')),
        )
    });
    let terminal_reason = (status == Some(137) && oom_kill.is_some_and(|count| count > 0)).then(|| {
        format!("memory-limit: effective MemoryMax={}; scope memory.events oom_kill={}; exit status 137",
            effective_bytes.map_or_else(|| "unknown".into(), |bytes| format!("{bytes} bytes")), oom_kill.unwrap())
    });
    Some(MemoryObservation {
        requested_bytes: memory.requested_bytes,
        applied: if memory.applied {
            Some(true)
        } else if memory.unavailable_reason.is_some() {
            Some(false)
        } else {
            None
        },
        effective_bytes,
        oom_kill,
        terminal_reason,
    })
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
    let config = crate::config::load()?;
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
        oom_kill_observed: false,
        effective_bytes: None,
    })
}

/// A memory scope `prepare` readied: its unit and the systemd-run option
/// that keeps the helper's command line verbatim.
#[derive(Debug, Clone)]
pub struct Scope {
    pub unit: String,
    pub(crate) verbatim: Option<&'static str>,
}

fn query(command: &mut Command, deadline: Instant) -> std::result::Result<(), String> {
    let result = crate::user_unit::probe(command, deadline)?;
    if result.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&result.stderr).trim().to_owned())
    }
}

/// The memory unit `agent-delegate-<name>`, without its `.scope` suffix and
/// within systemd's unit-name limit.
fn unit(name: &str) -> String {
    let unit = crate::user_unit::scope_unit(&format!("agent-delegate-{name}"));
    unit.trim_end_matches(".scope").to_owned()
}

/// Set the slice's limit and check that a scope can start beneath it, all
/// within the 10-second launch deadline.
pub fn prepare(limit: &MemoryLimit, handle: &str) -> std::result::Result<Scope, String> {
    let deadline = crate::user_unit::launch_deadline();
    crate::user_unit::manager_answers(deadline)?;
    query(
        Command::new("systemctl").args([
            "--user",
            "set-property",
            "--runtime",
            SLICE,
            &format!("MemoryMax={}", limit.total_bytes),
            "MemorySwapMax=0",
        ]),
        deadline,
    )
    .map_err(|error| format!("user memory controller unavailable: {error}"))?;
    let verbatim = crate::user_unit::verbatim_switch(deadline)
        .map_err(|error| format!("delegated memory scope unavailable: {error}"))?;
    query(
        Command::new("systemd-run")
            .args(["--user", "--scope", "--quiet", "--collect"])
            .args(verbatim)
            .arg(format!("--unit={}", unit(&format!("probe-{handle}"))))
            .args([
                "-p",
                &format!("Slice={SLICE}"),
                "-p",
                &format!("MemoryMax={PROBE_LIMIT_BYTES}"),
                "-p",
                "MemorySwapMax=0",
                "-p",
                "OOMPolicy=continue",
                "--",
                "true",
            ]),
        deadline,
    )
    .map_err(|error| format!("delegated memory scope unavailable: {error}"))?;
    Ok(Scope {
        unit: unit(handle),
        verbatim,
    })
}

pub fn scope_command(
    command: &mut Command,
    limit: &MemoryLimit,
    scope: &Scope,
    executable: &Path,
    run_dir: &Path,
) {
    command
        .args(["--user", "--scope", "--quiet", "--collect"])
        .args(scope.verbatim)
        .arg(format!("--unit={}", scope.unit))
        .args([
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// A memory unit name stays within systemd's limit. The rejected
    /// behaviour is a name systemd refuses to mangle for a long handle, which
    /// leaves the run without its limit.
    #[test]
    fn memory_units_are_bounded() {
        let handle = format!("{}-20261024T000000Z-abcd", "x".repeat(230));
        let name = unit(&handle);
        assert!(name.len() + ".scope".len() <= 255, "{name}");
        assert!(name.starts_with("agent-delegate-xxx"), "{name}");
        assert_ne!(name, unit(&format!("{handle}0")));
        assert_eq!(unit("pi-1"), "agent-delegate-pi-1");
    }

    #[test]
    fn retained_scope_evidence_distinguishes_oom_from_unknown() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/memory-observation-{}", std::process::id()));
        let paths = crate::RunStore::new(&root)
            .create_run(Some("memory"), "pi")
            .unwrap();
        fs::write(&paths.meta, serde_json::json!({
            "route":{"backend":"pi","provider":"fixture","model":"fixture-model","effort":"low","profile":"implement","route_version":"fixture","stability":"stable"},
            "backend":"pi","mode":"run","program":"pi","argv":[],"cwd":"/fixtures/project",
            "brief_path":paths.brief,"brief_source":"fixture","label":"memory",
            "start_timestamp":chrono::Utc::now(),"first_output_deadline":chrono::Utc::now(),
            "memory":{"requested_bytes":4096,"total_bytes":8192,"applied":false,"oom_kill":0}
        }).to_string()).unwrap();
        let mut meta = paths.read_meta().unwrap();
        let missing = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(missing.applied, None);
        assert_eq!(missing.effective_bytes, None);
        assert_eq!(missing.oom_kill, None);
        assert_eq!(missing.terminal_reason, None);
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":137,"oom_kill":1}"#,
        )
        .unwrap();
        let killed = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(killed.oom_kill, Some(1));
        assert!(killed
            .terminal_reason
            .unwrap()
            .contains("effective MemoryMax=unknown"));
        assert_eq!(
            observe(&paths, &meta, Some(0)).unwrap().terminal_reason,
            None
        );
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":0,"oom_kill":0}"#,
        )
        .unwrap();
        assert_eq!(observe(&paths, &meta, Some(137)).unwrap().oom_kill, None);
        fs::write(
            paths.dir.join("scope-status"),
            r#"{"status":0,"oom_kill":0,"oom_kill_observed":true}"#,
        )
        .unwrap();
        assert_eq!(observe(&paths, &meta, Some(137)).unwrap().oom_kill, Some(0));
        let memory = meta.memory.as_mut().unwrap();
        memory.applied = true;
        memory.effective_bytes = Some(2048);
        memory.oom_kill = 2;
        let retained = observe(&paths, &meta, Some(137)).unwrap();
        assert_eq!(retained.applied, Some(true));
        assert_eq!(retained.effective_bytes, Some(2048));
        assert_eq!(retained.oom_kill, Some(2));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn effective_cap_includes_all_ancestors_and_requires_readable_limits() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/memory-ancestry-{}", std::process::id()));
        let parent = root.join("slice");
        let scope = parent.join("scope");
        fs::create_dir_all(&scope).unwrap();
        fs::write(root.join("memory.max"), "max\n").unwrap();
        fs::write(parent.join("memory.max"), "128\n").unwrap();
        fs::write(scope.join("memory.max"), "256\n").unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(128));
        fs::remove_file(root.join("memory.max")).unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(128));
        fs::write(root.join("memory.max"), "64\n").unwrap();
        assert_eq!(effective_limit(&root, &scope), Some(64));
        fs::remove_file(parent.join("memory.max")).unwrap();
        assert_eq!(effective_limit(&root, &scope), None);
        fs::remove_dir_all(root).unwrap();
    }
}
