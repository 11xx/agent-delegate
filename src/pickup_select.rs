//! Choosing what `agent-delegate pickup` picks up and where: tapes selectors
//! resolved to one session with a bounded read, the per-session default
//! bundle, and the next-step block printed after a pickup.

use crate::pickup::tapes_program;
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The verified-fact kinds the lead rereads at their reference before they
/// enter an account; `claim` facts are included for the lead to keep those
/// of completion, approval or exposure.
pub const REREAD_KINDS: [&str; 5] = [
    "operator-direction",
    "side-effect",
    "debt",
    "question",
    "claim",
];
/// Text `tapes locate` returns per reread turn.
pub const REREAD_TEXT_BYTES: usize = 16384;

/// tapes' session selectors, passed through unchanged.
#[derive(Debug, Clone, Default)]
pub struct Selection {
    pub session: Option<String>,
    pub latest: bool,
    pub exclude: Vec<String>,
    pub harness: Option<String>,
    pub here: bool,
    pub project: Option<PathBuf>,
    pub global: bool,
}

impl Selection {
    fn args(&self) -> Vec<String> {
        let mut args = Vec::new();
        args.extend(self.session.clone());
        if self.latest {
            args.push("--latest".to_owned());
        }
        if self.here {
            args.push("--here".to_owned());
        }
        if let Some(project) = &self.project {
            args.extend(["--project".to_owned(), project.display().to_string()]);
        }
        if self.global {
            args.push("--global".to_owned());
        }
        if let Some(harness) = &self.harness {
            args.extend(["--harness".to_owned(), harness.clone()]);
        }
        for excluded in &self.exclude {
            args.extend(["--exclude".to_owned(), excluded.clone()]);
        }
        args
    }

    fn describe(&self) -> String {
        if !self.latest {
            return "named".to_owned();
        }
        if self.here {
            "latest in this project".to_owned()
        } else if let Some(project) = &self.project {
            format!("latest in {}", project.display())
        } else if self.global {
            "latest on this machine".to_owned()
        } else {
            "latest".to_owned()
        }
    }
}

/// One concrete session.
#[derive(Debug, Clone)]
pub struct Resolved {
    pub id: String,
    pub harness: String,
}

/// Resolve `selection` with one `tapes show --tail 1 --json` read, forwarding
/// tapes' notes and refusals on stderr.
pub fn resolve(selection: &Selection) -> Result<Resolved> {
    let program = tapes_program();
    let mut args = vec!["show".to_owned()];
    args.extend(selection.args());
    args.extend(["--tail".to_owned(), "1".to_owned(), "--json".to_owned()]);
    let output = Command::new(&program)
        .args(&args)
        .output()
        .with_context(|| format!("run {program:?} show"))?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        bail!(
            "tapes could not resolve the session ({}): {}",
            output.status,
            stderr.trim()
        );
    }
    eprint!("{stderr}");
    let shown: Value = serde_json::from_slice(&output.stdout).context("parse tapes show output")?;
    let session = &shown["session"];
    let id = session["id"]
        .as_str()
        .context("tapes show named no session id")?
        .to_owned();
    let harness = session["source"]["recorded_harness"]
        .as_str()
        .or(session["source"]["origin"].as_str())
        .or(selection.harness.as_deref())
        .context("tapes show named no harness")?
        .to_owned();
    eprintln!("pickup: {harness} session {id} ({})", selection.describe());
    Ok(Resolved { id, harness })
}

/// `${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/pickup/<harness>-<id>`,
/// refused when it would fall inside a Git repository.
pub fn default_bundle(resolved: &Resolved) -> Result<PathBuf> {
    let cache = match std::env::var_os("XDG_CACHE_HOME") {
        Some(value) if Path::new(&value).is_absolute() => PathBuf::from(value),
        _ => PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?).join(".cache"),
    };
    let name: String = format!("{}-{}", resolved.harness, resolved.id)
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let bundle = cache.join("agent-delegate/pickup").join(name);
    let existing = bundle
        .ancestors()
        .find(|ancestor| ancestor.is_dir())
        .unwrap_or(Path::new("/"));
    let inside = Command::new("git")
        .arg("-C")
        .arg(existing)
        .args(["rev-parse", "--is-inside-work-tree"])
        .output()
        .is_ok_and(|output| output.status.success());
    if inside {
        bail!(
            "the default bundle {} is inside a Git repository; pass --bundle DIR outside any repository",
            bundle.display()
        );
    }
    Ok(bundle)
}

/// The lead's next step, as plain lines with absolute paths. Writes
/// `pickup/reread.jsonl`, the refs of the verified facts to reread, when
/// `facts.verified.jsonl` exists.
pub fn next_block(bundle: &Path, dry_run: bool) -> Result<String> {
    let dir = bundle.join("pickup");
    let verified = dir.join("facts.verified.jsonl");
    let reread = dir.join("reread.jsonl");
    let joins = dir.join("reconcile.verified.jsonl");
    // Streamed: the verified facts are not held in memory at once.
    if let Ok(file) = crate::pickup_io::open_regular(&verified, u64::MAX) {
        let refs: String = std::io::BufRead::lines(std::io::BufReader::new(file))
            .map_while(Result::ok)
            .filter_map(|line| serde_json::from_str::<Value>(&line).ok())
            .filter(|fact| {
                fact["kind"]
                    .as_str()
                    .is_some_and(|kind| REREAD_KINDS.contains(&kind))
            })
            .map(|fact| format!("{}\n", json!({"ref": fact["ref"], "lane": fact["lane"]})))
            .collect();
        fs::write(&reread, refs).with_context(|| format!("write {}", reread.display()))?;
    }
    let mut lines = vec!["next:".to_owned()];
    if dry_run {
        lines.push("  launch: run this command again without --dry-run, with --backend, to launch the scout lanes".to_owned());
    }
    lines.push(format!("  verified facts: {}", verified.display()));
    lines.push(
        "  reread every operator-direction, side-effect, debt and question fact, and every claim of completion, approval or exposure, at its reference before it enters the account:".to_owned(),
    );
    lines.push(format!(
        "    tapes locate --workset {} --refs {} --text-bytes {REREAD_TEXT_BYTES} --json",
        bundle.display(),
        reread.display()
    ));
    lines.push(format!(
        "    ({} lists those kinds and every claim; keep the claims of completion, approval or exposure)",
        reread.display()
    ));
    lines.push("  reread other kinds when contradicted or cited".to_owned());
    if joins.exists() {
        lines.push(format!("  reconcile joins: {}", joins.display()));
    }
    lines.push(
        "  current state: arc catchup, and arc resume CHANGE for a change you continue".to_owned(),
    );
    lines.push("  then write the account or handoff".to_owned());
    Ok(lines.join("\n") + "\n")
}
