//! Choosing what `agent-delegate pickup` picks up and where: tapes selectors
//! resolved to one session with a bounded read, the per-session default
//! bundle, and the next-step block printed after a pickup.

use crate::pickup::tapes_program;
use crate::pickup_run::LOCATE_BATCH_REFS;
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

/// `value` as one shell word: unchanged when it holds only characters no
/// shell treats specially, else single-quoted.
pub fn shell_quote(value: &str) -> String {
    let plain = !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._-+:@%=,".contains(&b));
    if plain {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', r"'\''"))
    }
}

/// Write `pickup/reread/<kind>.jsonl` for each kind the lead rereads, one
/// `{"ref","lane"}` object per line, split into `<kind>-<n>.jsonl` files of
/// at most `LOCATE_BATCH_REFS` refs so each stays under tapes locate's
/// limit. Returns each kind's ref count and files.
fn write_reread(dir: &Path, verified: &Path) -> Result<Vec<(&'static str, usize, Vec<PathBuf>)>> {
    // Streamed: the verified facts are not held in memory at once.
    let file = match crate::pickup_io::open_regular(verified, u64::MAX) {
        Ok(file) => Some(file),
        Err(crate::pickup_io::ReadRefusal::Missing) => None,
        Err(refusal) => bail!("{} {refusal}", verified.display()),
    };
    let mut by_kind: Vec<(&'static str, Vec<String>)> = REREAD_KINDS
        .iter()
        .map(|kind| (*kind, Vec::new()))
        .collect();
    if let Some(file) = file {
        for line in std::io::BufRead::lines(std::io::BufReader::new(file)) {
            let line = line.with_context(|| format!("read {}", verified.display()))?;
            let Ok(fact) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if let Some((_, refs)) = by_kind.iter_mut().find(|(kind, _)| fact["kind"] == *kind) {
                refs.push(json!({"ref": fact["ref"], "lane": fact["lane"]}).to_string());
            }
        }
    }
    let reread = dir.join("reread");
    if reread.exists() {
        fs::remove_dir_all(&reread).with_context(|| format!("remove {}", reread.display()))?;
    }
    let _ = fs::remove_file(dir.join("reread.jsonl"));
    fs::create_dir_all(&reread).with_context(|| format!("create {}", reread.display()))?;
    let mut written = Vec::new();
    for (kind, refs) in by_kind.into_iter().filter(|(_, refs)| !refs.is_empty()) {
        let chunks: Vec<&[String]> = refs.chunks(LOCATE_BATCH_REFS).collect();
        let mut files = Vec::new();
        for (number, chunk) in chunks.iter().enumerate() {
            let name = if chunks.len() == 1 {
                format!("{kind}.jsonl")
            } else {
                format!("{kind}-{}.jsonl", number + 1)
            };
            let path = reread.join(name);
            let body: String = chunk.iter().map(|line| format!("{line}\n")).collect();
            fs::write(&path, body).with_context(|| format!("write {}", path.display()))?;
            files.push(path);
        }
        written.push((kind, refs.len(), files));
    }
    Ok(written)
}

/// The lead's next step, as plain lines with absolute paths and commands
/// that run as printed. Writes the reread refs under `pickup/reread/`.
pub fn next_block(bundle: &Path, dry_run: bool) -> Result<String> {
    let dir = bundle.join("pickup");
    let verified = dir.join("facts.verified.jsonl");
    let joins = dir.join("reconcile.verified.jsonl");
    let reread = write_reread(&dir, &verified)?;
    let mut lines = vec!["next:".to_owned()];
    if dry_run {
        lines.push("  launch: run this command again without --dry-run, with --backend, to launch the scout lanes".to_owned());
    }
    lines.push(format!("  verified facts: {}", verified.display()));
    lines.push(
        "  reread every operator-direction, side-effect, debt and question fact, and every claim of completion, approval or exposure, at its reference before it enters the account:".to_owned(),
    );
    if reread.is_empty() {
        lines.push(format!(
            "    (no such facts yet; refs are written by kind to {} after a launch)",
            dir.join("reread").display()
        ));
    }
    for (kind, count, files) in &reread {
        let note = if *kind == "claim" {
            "; keep the claims of completion, approval or exposure you rely on"
        } else {
            ""
        };
        let spread = if files.len() > 1 {
            format!(" in {} files", files.len())
        } else {
            String::new()
        };
        lines.push(format!("  reread {kind} ({count} refs{spread}{note}):"));
        for file in files {
            lines.push(format!(
                "    tapes locate --workset {} --refs {} --text-bytes {REREAD_TEXT_BYTES} --json",
                shell_quote(&bundle.display().to_string()),
                shell_quote(&file.display().to_string())
            ));
        }
    }
    lines.push("  reread other kinds when contradicted or cited".to_owned());
    if joins.exists() {
        lines.push(format!("  reconcile joins: {}", joins.display()));
    } else if let Some(record) = reconcile_record(&dir) {
        let reason = record["skip_reason"]
            .as_str()
            .map(|reason| format!(": {reason}"))
            .unwrap_or_default();
        lines.push(format!(
            "  reconcile joins: none current (reconcile {}{reason})",
            record["state"].as_str().unwrap_or("did not run")
        ));
    }
    lines.push(
        "  current state: arc catchup, and arc resume CHANGE for a change you continue".to_owned(),
    );
    lines.push("  then write the account or handoff".to_owned());
    Ok(lines.join("\n") + "\n")
}

/// The reconcile record of the bundle's `coverage.json`, when one ran.
fn reconcile_record(dir: &Path) -> Option<Value> {
    let bytes =
        crate::pickup_io::read_bounded(&dir.join("coverage.json"), 16 * 1024 * 1024).ok()?;
    let report: Value = serde_json::from_slice(&bytes).ok()?;
    let record = report["reconcile"].clone();
    record.is_object().then_some(record)
}

/// The session a bundle's `workset.json` froze, with its harness, when the
/// bundle holds one.
pub fn frozen_session(bundle: &Path) -> Option<(String, Option<String>)> {
    let workset = crate::pickup_io::read_workset(&bundle.join("workset.json")).ok()?;
    let root = workset["root"].as_str()?.to_owned();
    let harness = workset["sources"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|source| source["session_id"] == root.as_str() || source["key"] == "s0")
        .and_then(|source| source["harness"].as_str())
        .map(str::to_owned);
    Some((root, harness))
}

/// Refuse a bundle that froze another session than `resolved`.
pub fn check_frozen_session(bundle: &Path, resolved: &Resolved) -> Result<()> {
    let Some((root, harness)) = frozen_session(bundle) else {
        return Ok(());
    };
    let same_harness = harness
        .as_deref()
        .is_none_or(|harness| harness == resolved.harness);
    if root != resolved.id || !same_harness {
        bail!(
            "bundle {} holds {} session {root}, but the selection resolved {} session {}; pick that bundle's session or pass another --bundle",
            bundle.display(),
            harness.as_deref().unwrap_or("an unrecorded harness's"),
            resolved.harness,
            resolved.id
        );
    }
    Ok(())
}

/// Hold `bundle/pickup.lock` for the rest of this pickup, refusing a bundle
/// another pickup is using: two pickups would both write its run state,
/// lane outputs and results.
pub fn lock_bundle(bundle: &Path) -> Result<fs::File> {
    use std::os::fd::AsRawFd;
    fs::create_dir_all(bundle).with_context(|| format!("create {}", bundle.display()))?;
    let path = bundle.join("pickup.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    // SAFETY: flock takes a descriptor this function keeps open in `file`.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
            bail!("another pickup is using {}", bundle.display());
        }
        return Err(error).with_context(|| format!("lock {}", path.display()));
    }
    Ok(file)
}
