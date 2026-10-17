//! Machine facts for `pickup --reconcile`: Arc changes, owed debt, journal
//! artifacts and Git commits around the picked-up session, collected by
//! read-only `tapes`, `arc` and `git` commands with no model involved.
//!
//! Each fact is one `pickup-machine-fact/1` line of
//! `DIR/pickup/machine-facts.jsonl`. A source that cannot be read, or does not
//! exist, is an `absence` fact, never an omission.

use crate::pickup::{tapes_program, Plan};
use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

pub const MACHINE_FACT_SCHEMA: &str = "pickup-machine-fact/1";
pub const DEFAULT_MAX_COMMITS: usize = 500;
/// Most commits of `HEAD`'s history examined for author or committer dates in
/// the span; reaching it while still inside the span is recorded.
const WALK_COMMITS: usize = 20_000;
/// Most changes read with `arc show` per repository.
const MAX_CHANGES: usize = 2000;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_OUTPUT_BYTES: usize = 64 << 20;
const MAX_STDERR_CHARS: usize = 2000;
const MAX_TEXT_CHARS: usize = 400;

#[derive(Debug, Clone)]
pub struct CollectOptions {
    pub max_commits: usize,
}

/// The time span facts are collected for, inclusive.
#[derive(Debug, Clone, Copy)]
struct Span {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl Span {
    fn contains(&self, at: DateTime<Utc>) -> bool {
        self.start <= at && at <= self.end
    }

    fn contains_text(&self, at: &str) -> bool {
        parse_time(at).is_some_and(|at| self.contains(at))
    }
}

fn parse_time(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

fn rfc3339(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// The millisecond time a ULID event id encodes.
fn ulid_time(id: &str) -> Option<DateTime<Utc>> {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    if id.len() != 26 {
        return None;
    }
    let mut millis: i64 = 0;
    for byte in id.bytes().take(10) {
        let digit = ALPHABET
            .iter()
            .position(|&c| c == byte.to_ascii_uppercase())?;
        millis = millis.checked_mul(32)?.checked_add(digit as i64)?;
    }
    DateTime::from_timestamp_millis(millis)
}

fn bounded(text: &str, chars: usize) -> String {
    let mut out: String = text.trim().chars().take(chars).collect();
    if text.trim().chars().count() > chars {
        out.push('…');
    }
    out
}

struct Ran {
    success: bool,
    stdout: Vec<u8>,
    stderr: String,
}

/// Run `program args` in `dir`, killed at the timeout, its output capped.
fn run(program: &OsStr, args: &[&str], dir: Option<&Path>) -> Result<Ran, String> {
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(dir) = dir {
        command.current_dir(dir);
    }
    let mut child = command.spawn().map_err(|error| error.to_string())?;
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let out = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = (&mut stdout)
            .take(MAX_OUTPUT_BYTES as u64)
            .read_to_end(&mut bytes);
        bytes
    });
    let err = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = (&mut stderr).take(1 << 20).read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + COMMAND_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("timed out after {}s", COMMAND_TIMEOUT.as_secs()));
            }
            Err(error) => return Err(error.to_string()),
        }
    };
    Ok(Ran {
        success: status.success(),
        stdout: out.join().unwrap_or_default(),
        stderr: String::from_utf8_lossy(&err.join().unwrap_or_default()).into_owned(),
    })
}

struct Collector {
    facts: Vec<Value>,
}

impl Collector {
    fn fact(
        &mut self,
        kind: &str,
        id: &str,
        repository: Option<&Path>,
        command: &str,
        schema: &str,
        data: Value,
    ) {
        self.facts.push(json!({
            "schema": MACHINE_FACT_SCHEMA,
            "kind": kind,
            "id": id,
            "repository": repository,
            "observed_by": {"command": command, "schema": schema},
            "data": data,
        }));
    }

    fn absence(
        &mut self,
        source: &str,
        subject: &Path,
        repository: Option<&Path>,
        command: &str,
        reason: &str,
        stderr: &str,
    ) {
        self.fact(
            "absence",
            &format!("{source}:{}", subject.display()),
            repository,
            command,
            "exit status and stderr",
            json!({
                "source": source,
                "subject": subject,
                "reason": reason,
                "stderr": bounded(stderr, MAX_STDERR_CHARS),
            }),
        );
    }

    /// Run a command whose stdout is JSON, recording an absence on failure.
    fn json(
        &mut self,
        source: &str,
        subject: &Path,
        repository: Option<&Path>,
        program: &OsStr,
        args: &[&str],
    ) -> Option<Value> {
        let command = format!("{} {}", program.to_string_lossy(), args.join(" "));
        match run(program, args, repository) {
            Err(error) => {
                self.absence(
                    source,
                    subject,
                    repository,
                    &command,
                    "could not run",
                    &error,
                );
                None
            }
            Ok(ran) if !ran.success => {
                self.absence(source, subject, repository, &command, "failed", &ran.stderr);
                None
            }
            Ok(ran) => match serde_json::from_slice(&ran.stdout) {
                Ok(value) => Some(value),
                Err(error) => {
                    self.absence(
                        source,
                        subject,
                        repository,
                        &command,
                        "unparseable output",
                        &error.to_string(),
                    );
                    None
                }
            },
        }
    }
}

/// Collect the machine facts for `plan` and write them to
/// `DIR/pickup/machine-facts.jsonl`, returning them.
pub fn collect(plan: &Plan, options: &CollectOptions) -> Result<Vec<Value>> {
    let collected_at = Utc::now();
    let mut collector = Collector { facts: Vec::new() };
    let tapes = tapes_program();

    let sessions = workset_sessions(&plan.workset.file)?;
    let mut span: Option<Span> = None;
    let mut directories: Vec<PathBuf> = Vec::new();
    for (index, (session, harness)) in sessions.iter().enumerate() {
        let subject = PathBuf::from(format!("session {session}"));
        // A sub-agent source, `<root>::<agent>`, ran in the root's process
        // and tapes brief does not address it by id.
        if index > 0 && session.contains("::") {
            collector.absence(
                "tapes-brief",
                &subject,
                None,
                "none",
                "a sub-agent recording has no directory of its own to brief; the root's stands",
                "",
            );
            continue;
        }
        let mut args = vec!["brief", session.as_str(), "--json"];
        if let Some(harness) = harness {
            args.extend(["--harness", harness.as_str()]);
        }
        let Some(brief) = collector.json("tapes-brief", &subject, None, &tapes, &args) else {
            continue;
        };
        let session_view = &brief["session"];
        if let Some(directory) = session_view["directory"].as_str() {
            directories.push(PathBuf::from(directory));
        } else {
            collector.absence(
                "tapes-brief",
                &subject,
                None,
                &format!("tapes brief {session} --json"),
                "no recorded directory",
                "",
            );
        }
        if index > 0 {
            continue;
        }
        let start = session_view["started_at"].as_str().and_then(parse_time);
        let end = session_view["last_activity_at"]
            .as_str()
            .and_then(parse_time);
        let Some(start) = start else {
            collector.absence(
                "session-span",
                &subject,
                None,
                &format!("tapes brief {session} --json"),
                "no start time",
                "",
            );
            continue;
        };
        let end = end.unwrap_or_else(|| {
            collector.absence(
                "session-span",
                &subject,
                None,
                &format!("tapes brief {session} --json"),
                &format!(
                    "no end time; the collection time {} stands in",
                    rfc3339(collected_at)
                ),
                "",
            );
            collected_at
        });
        span = Some(Span { start, end });
    }
    // Without a root span there is nothing to bound collection by.
    let Some(span) = span else {
        return write(plan, collector.facts);
    };

    let mut repositories = BTreeSet::new();
    for directory in directories {
        if !directory.is_dir() {
            collector.absence(
                "directory",
                &directory,
                None,
                "test -d",
                "the recorded directory does not exist",
                "",
            );
            continue;
        }
        let git = OsStr::new("git");
        match run(git, &["rev-parse", "--show-toplevel"], Some(&directory)) {
            Ok(ran) if ran.success => {
                repositories.insert(PathBuf::from(String::from_utf8_lossy(&ran.stdout).trim()));
            }
            Ok(ran) => collector.absence(
                "git-repository",
                &directory,
                None,
                "git rev-parse --show-toplevel",
                "not inside a Git repository",
                &ran.stderr,
            ),
            Err(error) => collector.absence(
                "git-repository",
                &directory,
                None,
                "git rev-parse --show-toplevel",
                "could not run",
                &error,
            ),
        }
    }
    for repository in &repositories {
        let named = collect_arc(&mut collector, repository, span);
        collect_commits(
            &mut collector,
            repository,
            span,
            options.max_commits,
            &named,
        );
    }
    write(plan, collector.facts)
}

fn write(plan: &Plan, facts: Vec<Value>) -> Result<Vec<Value>> {
    let path = plan.bundle.join("pickup/machine-facts.jsonl");
    let body: String = facts.iter().map(|fact| format!("{fact}\n")).collect();
    fs::write(&path, body).with_context(|| format!("write {}", path.display()))?;
    Ok(facts)
}

/// The root session, then each other source's session and harness.
fn workset_sessions(workset: &Path) -> Result<Vec<(String, Option<String>)>> {
    let value = crate::pickup_io::read_workset(workset)?;
    let root = value["root"].as_str().unwrap_or_default().to_owned();
    let mut sessions = vec![(root, None)];
    for source in value["sources"].as_array().into_iter().flatten() {
        if let Some(session) = source["session_id"].as_str() {
            if !sessions.iter().any(|(known, _)| known == session) {
                let harness = source["harness"].as_str().map(str::to_owned);
                sessions.push((session.to_owned(), harness));
            }
        }
    }
    Ok(sessions)
}

/// A commit an Arc change names, and the rule that named it.
struct NamedCommit {
    sha: String,
    rule: &'static str,
    change: String,
}

/// Collect Arc facts, returning the commits the collected changes name.
fn collect_arc(collector: &mut Collector, repository: &Path, span: Span) -> Vec<NamedCommit> {
    let arc = OsStr::new("arc");
    let Some(doctor) = collector.json(
        "arc",
        repository,
        Some(repository),
        arc,
        &["doctor", "--json"],
    ) else {
        return Vec::new();
    };
    let roots = &doctor["roots"];
    let ledger = roots["ledger"].as_str().map(PathBuf::from);
    let mut named = Vec::new();
    match &ledger {
        Some(ledger) if ledger.join("changes").is_dir() => {
            named = collect_changes(collector, repository, span)
        }
        _ => collector.absence(
            "arc-ledger",
            repository,
            Some(repository),
            "arc doctor --json",
            &format!(
                "no Arc ledger at {}",
                ledger.as_deref().unwrap_or(Path::new("?")).display()
            ),
            "",
        ),
    }
    match roots["journal_dir"].as_str().map(PathBuf::from) {
        Some(journal) if journal.is_dir() => collect_journal(collector, repository, span),
        journal => collector.absence(
            "arc-journal",
            repository,
            Some(repository),
            "arc doctor --json",
            &format!(
                "no journal at {}",
                journal.as_deref().unwrap_or(Path::new("?")).display()
            ),
            "",
        ),
    }
    named
}

/// Every recorded timestamp of a change: open, patchsets, verdicts,
/// verification, changelog, and the integration event's ULID time.
fn change_times(show: &Value) -> Vec<DateTime<Utc>> {
    let mut times = Vec::new();
    let mut push = |value: &Value| {
        if let Some(at) = value.as_str().and_then(parse_time) {
            times.push(at);
        }
    };
    push(&show["opened_at"]);
    push(&show["changelog"]["created_at"]);
    for list in [
        "patchsets",
        "verdicts",
        "verifications",
        "verification_runs",
    ] {
        for entry in show[list].as_array().into_iter().flatten() {
            push(&entry["created_at"]);
        }
    }
    if let Some(at) = show["closure"]["event_id"].as_str().and_then(ulid_time) {
        times.push(at);
    }
    times
}

/// Collect changes and debt, returning the commits the collected changes
/// name: each patchset head and the integrated range.
fn collect_changes(collector: &mut Collector, repository: &Path, span: Span) -> Vec<NamedCommit> {
    let mut named = Vec::new();
    let arc = OsStr::new("arc");
    let Some(list) = collector.json(
        "arc-ledger",
        repository,
        Some(repository),
        arc,
        &["list", "--json"],
    ) else {
        return named;
    };
    let changes: Vec<&Value> = list.as_array().into_iter().flatten().collect();
    if changes.len() > MAX_CHANGES {
        collector.absence(
            "arc-ledger",
            repository,
            Some(repository),
            "arc list --json",
            &format!(
                "{} changes; only the first {MAX_CHANGES} were read",
                changes.len()
            ),
            "",
        );
    }
    for change in changes.into_iter().take(MAX_CHANGES) {
        let Some(id) = change["change_id"].as_str() else {
            continue;
        };
        let open = change["state"] == "open";
        let Some(show) = collector.json(
            "arc-ledger",
            repository,
            Some(repository),
            arc,
            &["show", id, "--json"],
        ) else {
            continue;
        };
        let times = change_times(&show);
        let in_span: Vec<&DateTime<Utc>> = times.iter().filter(|at| span.contains(**at)).collect();
        if !open && in_span.is_empty() {
            continue;
        }
        let show_schema = show["schema"]
            .as_str()
            .unwrap_or("arc show JSON")
            .to_owned();
        collector.fact(
            "arc-change",
            id,
            Some(repository),
            &format!("arc show {id} --json"),
            &show_schema,
            json!({
                "state": change["state"],
                "status": change["status"],
                "slug": change["slug"],
                "title": change["title"],
                "branch": change["branch"],
                "integrated_revision": show["closure"]["integrated_commit"],
                "last_activity": times.iter().max().map(|at| rfc3339(*at)),
                "active_in_span": !in_span.is_empty(),
            }),
        );
        for patchset in show["patchsets"].as_array().into_iter().flatten() {
            if let Some(head) = patchset["head"].as_str() {
                named.push(NamedCommit {
                    sha: head.to_owned(),
                    rule: "patchset-head",
                    change: id.to_owned(),
                });
            }
        }
        let closure = &show["closure"];
        if let Some(integrated) = closure["integrated_commit"].as_str() {
            let range = match closure["target_before"].as_str() {
                Some(before) => format!("{before}..{integrated}"),
                None => integrated.to_owned(),
            };
            named.push(NamedCommit {
                sha: range,
                rule: "integrated-range",
                change: id.to_owned(),
            });
        }
        let debt = &show["debt"];
        if debt.is_object() && change["debt_missing"].is_string() {
            let debt_id = debt["event_id"].as_str().unwrap_or(id);
            collector.fact(
                "arc-debt",
                debt_id,
                Some(repository),
                &format!("arc show {id} --json"),
                &show_schema,
                json!({
                    "change": id,
                    "kind": debt["missing"],
                    "reason": debt["reason"].as_str().map(|reason| bounded(reason, MAX_TEXT_CHARS)),
                    "declared_at": debt["declared_at"],
                }),
            );
        }
    }
    // Owed debt is listed even for changes outside the span.
    let Some(owed) = collector.json(
        "arc-ledger",
        repository,
        Some(repository),
        arc,
        &["query", "--debt", "--json"],
    ) else {
        return named;
    };
    for change in owed.as_array().into_iter().flatten() {
        let Some(id) = change["change_id"].as_str() else {
            continue;
        };
        let recorded = collector
            .facts
            .iter()
            .any(|fact| fact["kind"] == "arc-debt" && fact["data"]["change"] == id);
        if recorded {
            continue;
        }
        let Some(show) = collector.json(
            "arc-ledger",
            repository,
            Some(repository),
            arc,
            &["show", id, "--json"],
        ) else {
            continue;
        };
        let debt = &show["debt"];
        collector.fact(
            "arc-debt",
            debt["event_id"].as_str().unwrap_or(id),
            Some(repository),
            &format!("arc show {id} --json"),
            show["schema"].as_str().unwrap_or("arc show JSON"),
            json!({
                "change": id,
                "kind": debt["missing"].as_str().or(change["debt_missing"].as_str()),
                "reason": debt["reason"].as_str().map(|reason| bounded(reason, MAX_TEXT_CHARS)),
                "declared_at": debt["declared_at"],
            }),
        );
    }
    named
}

/// An artifact's filing and consumption, from its own journal events.
#[derive(Default)]
struct ArtifactEvents {
    filed_at: Option<String>,
    consumed_at: Option<String>,
    outcome: Option<String>,
    title: Option<String>,
}

/// Collect the artifacts filed or consumed in the span, judged by the
/// timestamps of their `note` and `consumed` events, so an artifact archived
/// after the session still counts.
fn collect_journal(collector: &mut Collector, repository: &Path, span: Span) {
    let arc = OsStr::new("arc");
    let filed = collector.json(
        "arc-journal",
        repository,
        Some(repository),
        arc,
        &["journal", "filed", "--json"],
    );
    let summaries: HashMap<String, Value> = filed
        .iter()
        .flat_map(|filed| filed["sessions"].as_array().into_iter().flatten())
        .flat_map(|session| session["items"].as_array().into_iter().flatten())
        .filter_map(|item| Some((item["file"].as_str()?.to_owned(), item.clone())))
        .collect();
    let command = "arc journal events";
    let ran = match run(arc, &["journal", "events"], Some(repository)) {
        Ok(ran) if ran.success => ran,
        Ok(ran) => {
            collector.absence(
                "arc-journal",
                repository,
                Some(repository),
                command,
                "failed",
                &ran.stderr,
            );
            return;
        }
        Err(error) => {
            collector.absence(
                "arc-journal",
                repository,
                Some(repository),
                command,
                "could not run",
                &error,
            );
            return;
        }
    };
    let mut artifacts: BTreeMap<String, ArtifactEvents> = BTreeMap::new();
    for line in String::from_utf8_lossy(&ran.stdout).lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let (Some(file), Some(ts)) = (event["file"].as_str(), event["ts"].as_str()) else {
            continue;
        };
        let entry = artifacts.entry(file.to_owned()).or_default();
        match event["event"].as_str() {
            Some("note") => {
                entry.filed_at.get_or_insert_with(|| ts.to_owned());
                if let Some(title) = event["title"].as_str() {
                    entry.title.get_or_insert_with(|| title.to_owned());
                }
            }
            Some("consumed") => {
                entry.consumed_at = Some(ts.to_owned());
                entry.outcome = event["outcome"].as_str().map(str::to_owned);
            }
            _ => {}
        }
    }
    for (file, events) in artifacts {
        let filed_in_span = events
            .filed_at
            .as_deref()
            .is_some_and(|at| span.contains_text(at));
        let consumed_in_span = events
            .consumed_at
            .as_deref()
            .is_some_and(|at| span.contains_text(at));
        if !filed_in_span && !consumed_in_span {
            continue;
        }
        let summary = summaries.get(&file).cloned().unwrap_or(Value::Null);
        let kind = summary["kind"].as_str().map(str::to_owned).or_else(|| {
            file.strip_suffix(".md")
                .and_then(|stem| stem.rsplit_once('-'))
                .map(|(_, kind)| kind.to_owned())
        });
        collector.fact(
            "journal-artifact",
            &file,
            Some(repository),
            command,
            "journal-events/1",
            json!({
                "kind": kind,
                "topic": summary["title"].as_str().map(str::to_owned).or(events.title),
                "state": summary["fate"].as_str().map(str::to_owned).or(events.outcome.clone()),
                "consumed_by": summary["changes"],
                "filed_at": events.filed_at,
                "consumed_at": events.consumed_at,
                "outcome": events.outcome,
                "filed_in_span": filed_in_span,
                "consumed_in_span": consumed_in_span,
            }),
        );
    }
}

/// One commit as `git log` printed it.
struct Commit {
    sha: String,
    authored_at: String,
    committed_at: String,
    subject: String,
    trailers: Vec<String>,
}

const COMMIT_FORMAT: &str = "--format=%H%x1f%aI%x1f%cI%x1f%s%x1f%(trailers:only,unfold)%x1e";

fn parse_commits(text: &str) -> Vec<Commit> {
    text.split('\x1e')
        .map(|record| record.trim_matches('\n'))
        .filter(|record| !record.is_empty())
        .filter_map(|record| {
            let mut fields = record.split('\x1f');
            Some(Commit {
                sha: fields.next()?.to_owned(),
                authored_at: fields.next()?.to_owned(),
                committed_at: fields.next()?.to_owned(),
                subject: fields.next()?.to_owned(),
                trailers: fields
                    .next()
                    .unwrap_or_default()
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                    .map(str::to_owned)
                    .collect(),
            })
        })
        .collect()
}

/// Run `git args` in `repository`, recording an absence when it fails.
fn git_log(
    collector: &mut Collector,
    repository: &Path,
    args: &[&str],
    subject: &str,
) -> Option<Vec<Commit>> {
    let command = format!("git {}", args.join(" "));
    match run(OsStr::new("git"), args, Some(repository)) {
        Ok(ran) if ran.success => Some(parse_commits(&String::from_utf8_lossy(&ran.stdout))),
        Ok(ran) => {
            collector.absence(
                "git-log",
                &PathBuf::from(subject),
                Some(repository),
                &command,
                "failed",
                &ran.stderr,
            );
            None
        }
        Err(error) => {
            collector.absence(
                "git-log",
                &PathBuf::from(subject),
                Some(repository),
                &command,
                "could not run",
                &error,
            );
            None
        }
    }
}

/// Collect the commits on `HEAD` authored or committed in the span, so a
/// commit rewritten after the session still counts, and the commits the
/// collected changes name, each with the rules that selected it, up to
/// `max_commits` per repository.
fn collect_commits(
    collector: &mut Collector,
    repository: &Path,
    span: Span,
    max_commits: usize,
    named: &[NamedCommit],
) {
    let mut selected: Vec<(Commit, Vec<&'static str>, Vec<String>)> = Vec::new();
    let add = |selected: &mut Vec<(Commit, Vec<&'static str>, Vec<String>)>,
               commit: Commit,
               rule: &'static str,
               change: Option<&str>| {
        let position = selected
            .iter()
            .position(|(known, _, _)| known.sha == commit.sha);
        let index = position.unwrap_or_else(|| {
            selected.push((commit, Vec::new(), Vec::new()));
            selected.len() - 1
        });
        let (_, rules, changes) = &mut selected[index];
        if !rules.contains(&rule) {
            rules.push(rule);
        }
        if let Some(change) = change {
            if !changes.iter().any(|known| known == change) {
                changes.push(change.to_owned());
            }
        }
    };

    let walk = format!("--max-count={WALK_COMMITS}");
    let walk_args = ["log", &walk, COMMIT_FORMAT, "HEAD"];
    let walk_command = format!("git {}", walk_args.join(" "));
    if let Some(commits) = git_log(
        collector,
        repository,
        &walk_args,
        &repository.display().to_string(),
    ) {
        let walked = commits.len();
        let oldest_in_span = commits
            .last()
            .and_then(|commit| parse_time(&commit.committed_at))
            .is_some_and(|at| at >= span.start);
        for commit in commits {
            let authored = span.contains_text(&commit.authored_at);
            let committed = span.contains_text(&commit.committed_at);
            if committed {
                add(&mut selected, commit, "committer-date", None);
            } else if authored {
                add(&mut selected, commit, "author-date", None);
            }
        }
        if walked >= WALK_COMMITS && oldest_in_span {
            collector.absence(
                "git-log",
                repository,
                Some(repository),
                &walk_command,
                &format!("the history walk stopped at {WALK_COMMITS} commits; older commits in the span are not listed"),
                "",
            );
        }
    }
    for name in named {
        let limit = format!("--max-count={}", max_commits + 1);
        let args: Vec<&str> = if name.rule == "integrated-range" {
            vec!["log", &limit, COMMIT_FORMAT, &name.sha]
        } else {
            vec!["log", "--no-walk", COMMIT_FORMAT, &name.sha]
        };
        let subject = format!("{} {} of {}", name.rule, name.sha, name.change);
        match git_log(collector, repository, &args, &subject) {
            Some(commits) if !commits.is_empty() => {
                for commit in commits {
                    add(&mut selected, commit, name.rule, Some(&name.change));
                }
            }
            Some(_) => collector.absence(
                "git-log",
                &PathBuf::from(&subject),
                Some(repository),
                &format!("git {}", args.join(" ")),
                "the named commit is unreachable",
                "",
            ),
            None => {}
        }
    }

    let total = selected.len();
    for (commit, rules, changes) in selected.into_iter().take(max_commits) {
        collector.fact(
            "git-commit",
            &commit.sha,
            Some(repository),
            &walk_command,
            "git log",
            json!({
                "subject": commit.subject,
                "authored_at": commit.authored_at,
                "committed_at": commit.committed_at,
                "trailers": commit.trailers,
                "selected_by": rules,
                "named_by": changes,
            }),
        );
    }
    if total > max_commits {
        collector.absence(
            "git-log",
            repository,
            Some(repository),
            &walk_command,
            &format!(
                "commit cap of {max_commits} reached; {} more selected commits are not listed",
                total - max_commits
            ),
            "",
        );
    }
}
