use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fs::{self, Metadata};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use crate::store::{ExitRecord, FirstArtifact, FirstArtifactKind, RunMeta, RunPaths, RunStore};
use crate::{extract_antigravity_session_id, extract_claude_session_id, extract_codex_session_id};

const HARNESS_STATUS_TIMEOUT: Duration = Duration::from_millis(250);

/// Whether a backend is expected to appear in the native registry.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RegistryExpectation {
    Reports,
    Unknown,
}

/// How a registry entry was joined to the retained run.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RegistryMatch {
    SessionId,
    Cwd,
}

impl std::fmt::Display for RegistryMatch {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::SessionId => "session id",
            Self::Cwd => "cwd",
        })
    }
}

/// The result of querying the external agent-status registry.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum HarnessObservation {
    Working {
        matched_by: RegistryMatch,
    },
    Idle {
        matched_by: RegistryMatch,
    },
    Reported {
        state: String,
        matched_by: RegistryMatch,
    },
    Unavailable {
        detail: String,
    },
    NotRegistered,
}

/// The result of locating the backend's own retained session file.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum SessionFileObservation {
    Found {
        path: PathBuf,
        /// Seconds since the last write, or null when the file's modification
        /// time cannot be read.
        age_secs: Option<u64>,
    },
    Missing {
        expected: PathBuf,
    },
    Unavailable {
        detail: String,
    },
    NotApplicable,
}

/// The result of checking all first-artifact sources for a run.
///
/// Absence is a positive finding: every source answered and none shows the
/// run has started. A source that has not answered leaves the run
/// `Undetermined`, which authorizes nothing a started run would forbid.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum FirstArtifactObservation {
    Found(FirstArtifact),
    Absent,
    Undetermined { reason: String },
}

impl FirstArtifactObservation {
    /// The artifact, when one was observed.
    pub fn found(&self) -> Option<&FirstArtifact> {
        match self {
            Self::Found(artifact) => Some(artifact),
            Self::Absent | Self::Undetermined { .. } => None,
        }
    }

    /// Whether absence was established, as opposed to found or unanswered.
    pub fn is_absent(&self) -> bool {
        matches!(self, Self::Absent)
    }
}

/// Each liveness signal is retained separately so a process cannot stand in
/// for progress, and an unregistered harness session cannot stand in for death.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct StatusSignals {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission: Option<crate::admission::Entry>,
    pub steering: crate::control::SteeringStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<crate::memory::MemoryObservation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claude_bash_timeouts: Option<crate::ClaudeBashTimeouts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codex_daemon: Option<crate::daemon::DaemonRun>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review: Option<serde_json::Value>,
    pub handle: String,
    /// Who is told when the run ends, apart from its caller.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumer: Option<crate::events::Consumer>,
    pub process: String,
    pub log: String,
    pub first_output: String,
    pub harness_status: String,
    pub backend_session_file: String,
    /// The observation `backend_session_file` renders, reported beside the
    /// signals so consumers read the path without parsing prose.
    #[serde(skip)]
    pub backend_session: SessionFileObservation,
    pub exit: String,
    /// The transient user unit the supervisor runs in, or why it shares the
    /// dispatching caller's control group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supervisor_unit: Option<crate::user_unit::Placement>,
    /// Caller-outliving helpers that share their caller's control group
    /// because their own scope could not be started.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub shared_helpers: Vec<crate::user_unit::SharedHelper>,
    pub stall: Option<String>,
    pub completion_watch: Option<String>,
    pub follow_up: Vec<crate::control::ControlOutcome>,
    pub lifecycle: Option<String>,
}

/// Inspect one run using live process, harness, and backend-session probes.
/// Admission waiters are reconciled. Session and first-artifact evidence is
/// reported from a local copy of the record, without persisting those probes.
pub fn inspect_status(store: &RunStore, handle: &str) -> Result<StatusSignals> {
    let paths = store.paths(handle)?;
    crate::admission::reconcile_run(&paths)?;
    let mut meta = paths.read_meta()?;
    if meta.session_id.is_none()
        && !crate::codex::is_app_server(&meta)
        && matches!(meta.backend.as_str(), "antigravity" | "claude" | "codex")
    {
        if let Ok(log) = fs::read(&paths.log) {
            let log = String::from_utf8_lossy(&log);
            let session_id = match meta.backend.as_str() {
                "antigravity" => extract_antigravity_session_id(&log),
                "claude" => extract_claude_session_id(&log),
                "codex" => extract_codex_session_id(&log),
                _ => None,
            };
            if let Some(session_id) = session_id {
                meta.session_id = Some(session_id);
            }
        }
    }
    let process_alive = meta
        .codex_daemon
        .as_ref()
        .and_then(|daemon| daemon.proxy_pid)
        .or(meta.child_pid)
        .map(is_process_alive)
        .unwrap_or(false);
    let harness = query_harness_status(&meta);
    let session_file = locate_session_file(&meta);
    inspect_with_observations(&paths, meta, process_alive, harness, session_file)
}

/// Build a status report from supplied observations. Tests use this seam to
/// keep fabricated runs independent of backend processes and network state.
pub fn inspect_status_with_observations(
    store: &RunStore,
    handle: &str,
    process_alive: bool,
    harness: HarnessObservation,
    session_file: SessionFileObservation,
) -> Result<StatusSignals> {
    let paths = store.paths(handle)?;
    let meta = paths.read_meta()?;
    inspect_with_observations(&paths, meta, process_alive, harness, session_file)
}

fn inspect_with_observations(
    paths: &RunPaths,
    mut meta: RunMeta,
    process_alive: bool,
    harness: HarnessObservation,
    session_file: SessionFileObservation,
) -> Result<StatusSignals> {
    if meta.codex_daemon.is_none() {
        if let FirstArtifactObservation::Found(artifact) =
            detect_first_artifact_since(paths, Some(meta.start_timestamp), &harness, &session_file)
        {
            if meta.first_artifact.is_none() {
                meta.first_artifact = Some(artifact);
            }
        }
    }
    let exit = paths.read_exit_stored()?;
    build_status_signals(
        paths,
        &meta,
        exit.as_ref(),
        process_alive,
        harness,
        session_file,
    )
}

/// Render the independent status sources in a shell-readable form.
pub fn render_status(signals: &StatusSignals) -> String {
    let mut report = format!(
        "handle: {}\nprocess: {}\nlog: {}\nfirst artifact: {}\nharness-status: {}\nbackend session file: {}\nexit: {}\n",
        signals.handle,
        signals.process,
        signals.log,
        signals.first_output,
        signals.harness_status,
        signals.backend_session_file,
        signals.exit,
    );
    if let Some(entry) = &signals.admission {
        if entry.phase == crate::admission::Phase::Queued {
            report.push_str(&format!(
                "queued: {} (position {})\n",
                entry.reason,
                entry.position.unwrap_or(0)
            ));
        }
    }
    if let Some(consumer) = &signals.consumer {
        report.push_str(&format!("consumer: {consumer}\n"));
    }
    report.push_str(&format!("steering: {}\n", signals.steering.render()));
    if let Some(placement) = &signals.supervisor_unit {
        report.push_str(&format!("supervisor unit: {}\n", placement.render()));
    }
    for helper in &signals.shared_helpers {
        report.push_str(&format!("helper unit: {}\n", helper.render()));
    }
    if let Some(memory) = &signals.memory {
        report.push_str(&format!(
            "memory: mechanism={}; enclosing limit={}; effective MemoryMax={} bytes; oom_kill={}\n",
            memory
                .mechanism
                .map_or("unrecorded", |mechanism| mechanism.as_str()),
            memory
                .enclosing_bytes
                .map_or_else(|| "unrecorded".into(), |value| format!("{value} bytes")),
            memory
                .effective_bytes
                .map_or_else(|| "unknown".into(), |value| value.to_string()),
            memory
                .oom_kill
                .map_or_else(|| "unknown".into(), |value| value.to_string())
        ));
    }
    if let Some(review) = &signals.review {
        report.push_str(&format!(
            "review: author={} independence={}\n",
            signals
                .author
                .as_deref()
                .or_else(|| review["author"].as_str())
                .unwrap_or("unspecified"),
            review["independence"].as_str().unwrap_or("unverified")
        ));
    }
    if let Some(timeouts) = signals.claude_bash_timeouts {
        report.push_str(&format!(
            "Claude Bash timeouts: default={} ms maximum={} ms\n",
            timeouts.default_ms, timeouts.max_ms
        ));
    }
    if let Some(daemon) = &signals.codex_daemon {
        report.push_str(&format!("Codex daemon: turn={} archive={}; cancellation is logical, OS exit status and executor memory scope are unavailable\n",
            daemon.turn_status.as_deref().unwrap_or("pending"), daemon.archive_outcome.as_deref().unwrap_or("pending collection")));
    }
    if let Some(stall) = &signals.stall {
        report.push_str(&format!("stall: {stall}\n"));
    }
    if let Some(completion_watch) = &signals.completion_watch {
        report.push_str(&format!("completion watch: {completion_watch}\n"));
    }
    report.push_str(&crate::control::render_follow_up_outcomes(
        &signals.follow_up,
    ));
    if let Some(lifecycle) = &signals.lifecycle {
        report.push_str(&format!("lifecycle: {lifecycle}\n"));
    }
    report
}

fn build_status_signals(
    paths: &RunPaths,
    meta: &RunMeta,
    exit: Option<&ExitRecord>,
    process_alive: bool,
    harness: HarnessObservation,
    session_file: SessionFileObservation,
) -> Result<StatusSignals> {
    let now = Utc::now();
    let memory = crate::memory::observe(paths, meta, exit.map(|exit| exit.status));
    let log_metadata = fs::metadata(&paths.log).ok();
    let log_size = log_metadata.as_ref().map(Metadata::len).unwrap_or(0);
    let log_age = log_metadata
        .as_ref()
        .and_then(|metadata| metadata.modified().ok())
        .map(|modified| age_since(modified, SystemTime::now()))
        .unwrap_or_else(|| "unknown".to_owned());

    let process = if meta.codex_daemon.is_some() {
        format!(
            "proxy transport {}; daemon executor has no owned process group",
            if process_alive { "alive" } else { "gone" }
        )
    } else {
        match meta.child_pid {
        Some(pid) => format!(
            "pid {pid} is {}; this says nothing about progress; healthy network-bound runs can burn about a second of CPU",
            if process_alive { "alive" } else { "not alive" }
        ),
        None => "child pid is not recorded".to_owned(),
    }
    };
    let log = format!("{log_size} bytes; last write age {log_age}");
    let first_output = if crate::admission::queued(paths) {
        "pending admission; first-artifact deadline begins at admission".to_owned()
    } else {
        match &meta.first_artifact {
            Some(artifact) => format!(
                "{} appeared at {}",
                artifact.kind,
                artifact.appeared_at.to_rfc3339()
            ),
            None => {
                let silent_for = age_since(meta.start_timestamp, now);
                let deadline_state = if now >= meta.first_output_deadline {
                    "deadline passed"
                } else {
                    "deadline not reached"
                };
                format!(
                "none; silent for {silent_for} against first-artifact deadline {} ({deadline_state})",
                meta.first_output_deadline.to_rfc3339()
            )
            }
        }
    };

    let mut exit = match exit {
        Some(exit) => match &exit.reason {
            Some(reason) => format!(
                "status {}; ended {}; reason: {reason}",
                exit.status,
                exit.end_timestamp.to_rfc3339()
            ),
            None => format!(
                "status {}; ended {}",
                exit.status,
                exit.end_timestamp.to_rfc3339()
            ),
        },
        None => "not recorded".to_owned(),
    };
    if let Some(reason) = memory
        .as_ref()
        .and_then(|memory| memory.terminal_reason.as_ref())
    {
        if !exit.contains("memory-limit:") {
            exit.push_str(&format!("; reason: {reason}"));
        }
    }
    let completion_watch = paths
        .read_completion_watch()?
        .as_ref()
        .map(crate::watch::render_completion_watch);

    Ok(StatusSignals {
        admission: crate::admission::local(paths)?,
        steering: crate::control::steering_status(paths, meta),
        memory,
        claude_bash_timeouts: meta.claude_bash_timeouts,
        codex_daemon: meta.codex_daemon.clone(),
        author: meta.route.author.clone(),
        review: meta.route.review.clone(),
        handle: paths.handle.clone(),
        consumer: meta.consumer.clone(),
        process,
        log,
        first_output,
        harness_status: harness.render_for_backend(&meta.backend),
        backend_session_file: session_file.to_string(),
        backend_session: session_file,
        exit,
        supervisor_unit: meta.supervisor_unit.clone(),
        shared_helpers: meta.shared_helpers.clone(),
        stall: crate::activity::active_stall(paths).map(|(tool, age)| {
            format!(
                "last event: unanswered `{tool}` call, {} ago",
                age_since(Utc::now() - chrono::Duration::seconds(age as i64), Utc::now())
            )
        }),
        completion_watch,
        follow_up: crate::control::follow_up_outcomes_stored(paths)?,
        lifecycle: meta.lifecycle.as_ref().map(|lifecycle| {
            format!(
                "state={} round={} deadline={} outcome={} cleanup={} cu-session={} cu-reservation-cleanup={}{}{}{}",
                lifecycle.state.as_str(),
                lifecycle.round.as_str(),
                lifecycle.round_deadline.to_rfc3339(),
                lifecycle
                    .outcome
                    .map(|outcome| outcome.as_str())
                    .unwrap_or("pending"),
                lifecycle.cleanup.as_str(),
                lifecycle.cu_session_id.as_deref().unwrap_or("not-acquired"),
                lifecycle
                    .cu_reservation_cleanup
                    .map(|cleanup| cleanup.as_str())
                    .unwrap_or("not-acquired"),
                lifecycle
                    .termination_reason
                    .map(|reason| format!(" reason={}", reason.as_str()))
                    .unwrap_or_default(),
                lifecycle
                    .cu_reservation_error
                    .as_deref()
                    .map(|error| format!(" cu-reservation-error={error}"))
                    .unwrap_or_default(),
                lifecycle
                    .playground
                    .as_ref()
                    .map(|playground| {
                        format!(
                            " playground={} playground-id={} playground-retention={} playground-deadline={} playground-cleanup={}{}{}{}",
                            playground.state.as_str(),
                            playground.id,
                            playground.retention.as_str(),
                            playground.lifetime_deadline.to_rfc3339(),
                            playground.cleanup.as_str(),
                            playground
                                .url
                                .as_deref()
                                .map(|url| format!(" playground-url={url}"))
                                .unwrap_or_default(),
                            playground
                                .error
                                .as_deref()
                                .map(|error| format!(" playground-error={error}"))
                                .unwrap_or_default(),
                            playground
                                .handed_off_to
                                .as_deref()
                                .map(|owner| format!(" playground-handed-off-to={owner}"))
                                .unwrap_or_default()
                        )
                    })
                    .unwrap_or_default(),
            )
        }),
    })
}

impl std::fmt::Display for HarnessObservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Working { matched_by } => {
                write!(formatter, "working (matched {matched_by})")
            }
            Self::Idle { matched_by } => write!(formatter, "idle (matched {matched_by})"),
            Self::Reported { state, matched_by } => {
                write!(formatter, "{state} (matched {matched_by})")
            }
            Self::Unavailable { detail } => write!(formatter, "unavailable ({detail})"),
            Self::NotRegistered => write!(formatter, "not registered"),
        }
    }
}

/// The detail of an `Unavailable` registry observation when no `agent-status`
/// command exists. That is a standing fact about the host, not a probe that
/// failed to answer.
const COMMAND_UNAVAILABLE: &str = "command unavailable";

impl HarnessObservation {
    /// Why the registry gave no answer, when it was asked and failed to
    /// answer. A host with no registry command has nothing to ask.
    pub(crate) fn unanswered(&self) -> Option<String> {
        match self {
            Self::Unavailable { detail } if detail != COMMAND_UNAVAILABLE => {
                Some(format!("agent-status unanswered ({detail})"))
            }
            _ => None,
        }
    }

    /// Render an observation with the registry expectation for one backend.
    pub fn render_for_backend(&self, backend: &str) -> String {
        if !matches!(self, Self::NotRegistered) {
            return self.to_string();
        }

        match registry_expectation(backend) {
            RegistryExpectation::Reports => "not registered".to_owned(),
            RegistryExpectation::Unknown => {
                format!("not registered; registry reporting status for {backend} is unknown")
            }
        }
    }

    /// Return the join evidence when the registry matched a run.
    pub fn registry_match(&self) -> Option<RegistryMatch> {
        match self {
            Self::Working { matched_by }
            | Self::Idle { matched_by }
            | Self::Reported { matched_by, .. } => Some(*matched_by),
            Self::Unavailable { .. } | Self::NotRegistered => None,
        }
    }

    /// Whether an entry was identified by the run's session ID or unique prefix.
    pub fn is_session_registry_entry(&self) -> bool {
        self.registry_match() == Some(RegistryMatch::SessionId)
    }

    /// Whether an entry was identified only by the working directory.
    pub fn is_cwd_match(&self) -> bool {
        self.registry_match() == Some(RegistryMatch::Cwd)
    }
}

/// Return the measured registry reporting behavior for a backend.
pub fn registry_expectation(backend: &str) -> RegistryExpectation {
    if matches!(
        backend.to_ascii_lowercase().as_str(),
        "claude" | "codex" | "pi"
    ) {
        RegistryExpectation::Reports
    } else {
        RegistryExpectation::Unknown
    }
}

impl std::fmt::Display for FirstArtifactKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::LogBytes => "log bytes",
            Self::BackendSessionFile => "backend session file",
            Self::RegistryEntry => "agent-status registry entry",
        };
        formatter.write_str(label)
    }
}

impl SessionFileObservation {
    /// Why the lookup gave no answer, when it neither found nor ruled out the
    /// recording.
    pub(crate) fn unanswered(&self) -> Option<String> {
        match self {
            Self::Unavailable { detail } => Some(format!("backend session lookup ({detail})")),
            Self::Found { .. } | Self::Missing { .. } | Self::NotApplicable => None,
        }
    }
}

impl std::fmt::Display for SessionFileObservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Found { path, age_secs } => write!(
                formatter,
                "exists: {}; last write age {}",
                path.display(),
                age_secs.map_or_else(|| "unknown".to_owned(), format_duration)
            ),
            Self::Missing { expected } => {
                write!(formatter, "absent: expected {}", expected.display())
            }
            Self::Unavailable { detail } => write!(formatter, "unavailable ({detail})"),
            Self::NotApplicable => write!(formatter, "not applicable for this backend"),
        }
    }
}

/// Detect the first artifact without consulting any external process.
pub fn detect_first_artifact(
    paths: &RunPaths,
    harness: &HarnessObservation,
    session_file: &SessionFileObservation,
) -> FirstArtifactObservation {
    detect_first_artifact_since(paths, None, harness, session_file)
}

fn detect_first_artifact_since(
    paths: &RunPaths,
    started_at: Option<DateTime<Utc>>,
    harness: &HarnessObservation,
    session_file: &SessionFileObservation,
) -> FirstArtifactObservation {
    if let Ok(meta) = paths.read_meta() {
        if meta.codex_daemon.is_some() {
            return meta.first_artifact.map_or_else(
                || FirstArtifactObservation::Undetermined { reason: "shared-daemon output notification pending; the supervisor owns its notification deadline".into() },
                FirstArtifactObservation::Found,
            );
        }
    }
    let now = Utc::now();
    let mut candidates = Vec::new();

    if let Ok(metadata) = fs::metadata(&paths.log) {
        if metadata.len() > 0 {
            let appeared_at = metadata
                .modified()
                .map(DateTime::<Utc>::from)
                .unwrap_or(now);
            candidates.push((FirstArtifactKind::LogBytes, appeared_at));
        }
    }
    if let SessionFileObservation::Found { path, .. } = session_file {
        let session_modified = fs::metadata(path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .map(DateTime::<Utc>::from);
        if started_at
            .is_none_or(|started_at| session_modified.is_none_or(|modified| modified >= started_at))
        {
            candidates.push((
                FirstArtifactKind::BackendSessionFile,
                session_modified.unwrap_or(now),
            ));
        }
    }
    if harness.is_session_registry_entry() {
        candidates.push((FirstArtifactKind::RegistryEntry, now));
    }

    candidates.sort_by_key(|(_, appeared_at)| *appeared_at);
    if let Some((kind, appeared_at)) = candidates.into_iter().next() {
        return FirstArtifactObservation::Found(FirstArtifact { kind, appeared_at });
    }
    let unanswered: Vec<String> = [harness.unanswered(), session_file.unanswered()]
        .into_iter()
        .flatten()
        .collect();
    if unanswered.is_empty() {
        FirstArtifactObservation::Absent
    } else {
        FirstArtifactObservation::Undetermined {
            reason: unanswered.join("; "),
        }
    }
}

/// Observe and retain the first artifact for a run using live sibling probes.
/// A probe that has not answered within its bound leaves the observation
/// `Undetermined`; only a run every probe has answered for is `Absent`.
pub fn observe_first_artifact(store: &RunStore, handle: &str) -> Result<FirstArtifactObservation> {
    let paths = store.paths(handle)?;
    if crate::admission::queued(&paths) {
        return Ok(FirstArtifactObservation::Undetermined {
            reason: "queued for admission; first artifact deadline begins at admission".into(),
        });
    }
    let mut meta = paths.read_meta()?;
    if let Some(artifact) = meta.first_artifact.clone() {
        return Ok(FirstArtifactObservation::Found(artifact));
    }
    if meta.session_id.is_none() && meta.backend == "codex" && !crate::codex::is_app_server(&meta) {
        if let Ok(log) = fs::read(&paths.log) {
            let log = String::from_utf8_lossy(&log);
            if let Some(session_id) = extract_codex_session_id(&log) {
                meta = paths.modify_meta(|stored| {
                    if stored.session_id.is_none() {
                        stored.session_id = Some(session_id.clone());
                    }
                })?;
            }
        }
    }
    let harness = query_harness_status(&meta);
    // A run with no recorded session has no recording to look for.
    let session_file = if meta.session_id.is_some() {
        locate_session_file_bounded(&meta)
    } else {
        SessionFileObservation::NotApplicable
    };
    let detected =
        detect_first_artifact_since(&paths, Some(meta.start_timestamp), &harness, &session_file);
    let remembered = remember_first_artifact(&paths, &meta, &detected)?;
    Ok(match remembered.first_artifact {
        Some(artifact) => FirstArtifactObservation::Found(artifact),
        None => detected,
    })
}

/// Observe until the probes answer or `patience` elapses, for callers that
/// make one decision and cannot retry on a later poll.
pub fn settle_first_artifact(
    store: &RunStore,
    handle: &str,
    patience: Duration,
) -> Result<FirstArtifactObservation> {
    settle(patience, || observe_first_artifact(store, handle))
}

fn settle(
    patience: Duration,
    mut observe: impl FnMut() -> Result<FirstArtifactObservation>,
) -> Result<FirstArtifactObservation> {
    let deadline = Instant::now() + patience;
    loop {
        let observation = observe()?;
        if !matches!(observation, FirstArtifactObservation::Undetermined { .. })
            || Instant::now() >= deadline
        {
            return Ok(observation);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn remember_first_artifact(
    paths: &RunPaths,
    meta: &RunMeta,
    detected: &FirstArtifactObservation,
) -> Result<RunMeta> {
    let FirstArtifactObservation::Found(artifact) = detected else {
        return Ok(meta.clone());
    };
    if meta.first_artifact.is_some() {
        return Ok(meta.clone());
    }
    paths.modify_meta(|stored| {
        if stored.first_artifact.is_none() {
            stored.first_artifact = Some(artifact.clone());
        }
    })
}

fn query_harness_status(meta: &RunMeta) -> HarnessObservation {
    let exact_identity = crate::codex::is_app_server(meta) || meta.mode == crate::RunMode::Fork;
    if exact_identity && meta.session_id.is_none() {
        return HarnessObservation::NotRegistered;
    }
    let started = Instant::now();
    let mut child = match Command::new("agent-status")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return HarnessObservation::Unavailable {
                detail: COMMAND_UNAVAILABLE.to_owned(),
            }
        }
        Err(error) => {
            return HarnessObservation::Unavailable {
                detail: format!("command could not start: {error}"),
            }
        }
    };

    loop {
        match child.try_wait() {
            Ok(Some(_)) => {
                let output = match child.wait_with_output() {
                    Ok(output) => output,
                    Err(error) => {
                        return HarnessObservation::Unavailable {
                            detail: format!("command output could not be collected: {error}"),
                        }
                    }
                };
                if !output.status.success() {
                    let detail = String::from_utf8_lossy(&output.stderr).trim().to_owned();
                    return HarnessObservation::Unavailable {
                        detail: if detail.is_empty() {
                            format!("command exited with {}", output.status)
                        } else {
                            format!("command exited with {}: {detail}", output.status)
                        },
                    };
                }
                let output = String::from_utf8_lossy(&output.stdout);
                return parse_harness_status_for_backend_with_cwd(
                    &output,
                    &meta.backend,
                    meta.session_id.as_deref(),
                    &meta.cwd,
                    !exact_identity,
                );
            }
            Ok(None) if started.elapsed() >= HARNESS_STATUS_TIMEOUT => {
                let _ = child.kill();
                let _ = child.wait();
                return HarnessObservation::Unavailable {
                    detail: "command timed out after 250ms".to_owned(),
                };
            }
            Ok(None) => thread::sleep(Duration::from_millis(5)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return HarnessObservation::Unavailable {
                    detail: format!("command status could not be read: {error}"),
                };
            }
        }
    }
}

/// Parse one fabricated or live `agent-status` JSON snapshot without
/// consulting the command or any external process.
pub fn parse_harness_status(
    raw_json: &str,
    session_id: Option<&str>,
    cwd: &Path,
) -> HarnessObservation {
    parse_harness_status_for_backend(raw_json, "", session_id, cwd)
}

fn parse_harness_status_for_backend(
    raw_json: &str,
    backend: &str,
    session_id: Option<&str>,
    cwd: &Path,
) -> HarnessObservation {
    parse_harness_status_for_backend_with_cwd(raw_json, backend, session_id, cwd, true)
}

fn parse_harness_status_for_backend_with_cwd(
    raw_json: &str,
    backend: &str,
    session_id: Option<&str>,
    cwd: &Path,
    allow_cwd: bool,
) -> HarnessObservation {
    let snapshot = match serde_json::from_str::<HarnessStatusSnapshot>(raw_json) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            return HarnessObservation::Unavailable {
                detail: format!("invalid command output: {error}"),
            }
        }
    };

    if let Some(session_id) = session_id {
        if let Some(thread) = snapshot
            .threads
            .iter()
            .find(|thread| thread.id == session_id && !declares_other_backend(thread, backend))
        {
            return harness_state(thread.state.clone(), RegistryMatch::SessionId);
        }
        let mut candidates = snapshot.threads.iter().filter(|thread| {
            !session_id.is_empty()
                && thread.id.starts_with(session_id)
                && !declares_other_backend(thread, backend)
        });
        if let Some(thread) = candidates.next() {
            if candidates.next().is_some() {
                return HarnessObservation::Unavailable {
                    detail: "session id prefix matches multiple registry entries".into(),
                };
            }
            return harness_state(thread.state.clone(), RegistryMatch::SessionId);
        }
    }
    if let Some(thread) = snapshot.threads.iter().find(|thread| {
        allow_cwd && Path::new(&thread.cwd) == cwd && backend_matches(thread, backend)
    }) {
        return harness_state(thread.state.clone(), RegistryMatch::Cwd);
    }
    HarnessObservation::NotRegistered
}

#[derive(Debug, Deserialize)]
struct HarnessStatusSnapshot {
    threads: Vec<HarnessThread>,
}

#[derive(Debug, Deserialize)]
struct HarnessThread {
    id: String,
    state: String,
    cwd: String,
    #[serde(default)]
    harness: String,
}

/// An exact session id is unique on its own, so it matches unless the
/// snapshot positively attributes that thread to another harness.
fn declares_other_backend(thread: &HarnessThread, backend: &str) -> bool {
    !backend.is_empty()
        && !thread.harness.is_empty()
        && !thread.harness.eq_ignore_ascii_case(backend)
}

/// A working directory is shared by every harness running there, so the
/// fallback matches only a thread that declares this backend.
fn backend_matches(thread: &HarnessThread, backend: &str) -> bool {
    backend.is_empty() || thread.harness.eq_ignore_ascii_case(backend)
}

fn harness_state(state: String, matched_by: RegistryMatch) -> HarnessObservation {
    match state.to_ascii_lowercase().as_str() {
        "working" | "running" => HarnessObservation::Working { matched_by },
        "idle" => HarnessObservation::Idle { matched_by },
        _ => HarnessObservation::Reported { state, matched_by },
    }
}

/// Supervisor probes share in-flight native resolution and wait at most 50 ms.
/// Completed observations expire after one second so late recordings are visible.
pub(crate) fn locate_session_file_bounded(meta: &RunMeta) -> SessionFileObservation {
    locate_session_file_cached(meta, false)
}

/// Terminal discovery refreshes completed probes and waits at most one second.
pub(crate) fn locate_session_file_for_drain(meta: &RunMeta) -> SessionFileObservation {
    locate_session_file_cached(meta, true)
}

fn locate_session_file_cached(meta: &RunMeta, fresh: bool) -> SessionFileObservation {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<crate::native_lookup::LookupCache>> =
        std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let lock_deadline = Instant::now() + Duration::from_millis(if fresh { 500 } else { 0 });
    let mut cache = loop {
        match cache.try_lock() {
            Ok(cache) => break cache,
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return crate::native_lookup::unavailable("native lookup cache unavailable");
            }
            Err(std::sync::TryLockError::WouldBlock) if Instant::now() < lock_deadline => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return crate::native_lookup::unavailable("native lookup pending"),
        }
    };
    let roots: Vec<_> = [
        "HOME",
        "GEMINI_HOME",
        "CLAUDE_CONFIG_DIR",
        "CODEX_HOME",
        "PI_CODING_AGENT_DIR",
        "PI_CODING_AGENT_SESSION_DIR",
    ]
    .into_iter()
    .map(std::env::var_os)
    .collect();
    let key = format!("{:?}", (&meta.backend, &meta.session_id, &meta.cwd, roots));
    let meta = meta.clone();
    let load = move || locate_session_file(&meta);
    let observation = if fresh {
        cache.observe_fresh(key, load)
    } else {
        cache.observe(key, load)
    };
    match observation {
        SessionFileObservation::Found { path, .. } => found_session_file(path),
        other => other,
    }
}

pub(crate) fn locate_session_file(meta: &RunMeta) -> SessionFileObservation {
    let Some(session_id) = meta.session_id.as_deref() else {
        return SessionFileObservation::Unavailable {
            detail: "session id is not recorded".to_owned(),
        };
    };
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return SessionFileObservation::Unavailable {
            detail: "HOME is not set".to_owned(),
        };
    };

    if !matches!(
        meta.backend.as_str(),
        "antigravity" | "claude" | "pi" | "codex"
    ) {
        return SessionFileObservation::NotApplicable;
    }
    if meta.backend == "antigravity" {
        if let Some(path) = crate::exchange::locate_antigravity_standalone_transcript(session_id) {
            return found_session_file(path);
        }
    }
    let backends: Vec<_> = agent_tapes_core::backend::backends()
        .into_iter()
        .filter(|backend| backend.harness() == meta.backend)
        .collect();
    match agent_tapes_core::resolve_session(&backends, session_id) {
        Ok(resolved) => {
            if let Some(location) = resolved.session.source.location {
                let path = PathBuf::from(location.locator);
                if path.is_file() {
                    return found_session_file(path);
                }
            }
            SessionFileObservation::Unavailable {
                detail: "session has no recording file".into(),
            }
        }
        Err(agent_tapes_core::ResolveError::NotFound {
            truncated: false, ..
        }) => {
            if meta.backend == "claude" {
                return locate_claude_session(&home, meta, session_id);
            }
            if meta.backend == "antigravity" {
                let expected = crate::exchange::antigravity_standalone_candidates(session_id)
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| {
                        home.join(".gemini/antigravity-cli/brain")
                            .join(session_id)
                            .join(".system_generated/logs/transcript_full.jsonl")
                    });
                return SessionFileObservation::Missing { expected };
            }
            let discovery = agent_tapes_discovery::Discovery::from_env();
            let root = discovery
                .stores()
                .iter()
                .find(|store| store.harness().as_str() == meta.backend)
                .and_then(|store| store.root())
                .unwrap_or(&home);
            SessionFileObservation::Missing {
                expected: root.join(if meta.backend == "pi" {
                    format!("<project>/<timestamp>_{session_id}.jsonl")
                } else {
                    format!("<YYYY>/<MM>/<DD>/rollout-<timestamp>-{session_id}.jsonl")
                }),
            }
        }
        Err(error) => SessionFileObservation::Unavailable {
            detail: error.to_string(),
        },
    }
}

fn locate_claude_session(home: &Path, meta: &RunMeta, session_id: &str) -> SessionFileObservation {
    let slug: String = meta
        .cwd
        .to_string_lossy()
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' {
                character
            } else {
                '-'
            }
        })
        .collect();
    let expected = home
        .join(".claude/projects")
        .join(slug)
        .join(format!("{session_id}.jsonl"));
    if expected.is_file() {
        found_session_file(expected)
    } else {
        let directory = expected.parent().unwrap();
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return SessionFileObservation::Missing { expected }
            }
            Err(error) => {
                return SessionFileObservation::Unavailable {
                    detail: format!("cannot read {}: {error}", directory.display()),
                }
            }
        };
        let mut found = None;
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    return SessionFileObservation::Unavailable {
                        detail: format!("cannot read session entry: {error}"),
                    }
                }
            };
            let path = entry.path();
            if path.is_file()
                && path.extension().is_some_and(|ext| ext == "jsonl")
                && path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|stem| stem.starts_with(session_id))
            {
                if found.is_some() {
                    return SessionFileObservation::Unavailable {
                        detail: "session prefix is ambiguous".into(),
                    };
                }
                found = Some(path);
            }
        }
        found.map_or(
            SessionFileObservation::Missing { expected },
            found_session_file,
        )
    }
}

fn found_session_file(path: PathBuf) -> SessionFileObservation {
    let age_secs = fs::metadata(&path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .map(|modified| {
            SystemTime::now()
                .duration_since(modified)
                .unwrap_or(Duration::ZERO)
                .as_secs()
        });
    SessionFileObservation::Found { path, age_secs }
}

pub fn is_process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        let result = unsafe { libc::kill(pid as libc::pid_t, 0) };
        if result == 0 {
            return true;
        }
        std::io::Error::last_os_error().kind() == std::io::ErrorKind::PermissionDenied
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

fn age_since(start: impl Into<AgeStart>, end: impl Into<AgeEnd>) -> String {
    let seconds = match (start.into(), end.into()) {
        (AgeStart::Timestamp(start), AgeEnd::Timestamp(end)) => {
            (end - start).num_seconds().max(0) as u64
        }
        (AgeStart::System(start), AgeEnd::System(end)) => end
            .duration_since(start)
            .unwrap_or(Duration::ZERO)
            .as_secs(),
        _ => 0,
    };
    format_duration(seconds)
}

enum AgeStart {
    Timestamp(DateTime<Utc>),
    System(SystemTime),
}

enum AgeEnd {
    Timestamp(DateTime<Utc>),
    System(SystemTime),
}

impl From<DateTime<Utc>> for AgeStart {
    fn from(value: DateTime<Utc>) -> Self {
        Self::Timestamp(value)
    }
}

impl From<SystemTime> for AgeStart {
    fn from(value: SystemTime) -> Self {
        Self::System(value)
    }
}

impl From<DateTime<Utc>> for AgeEnd {
    fn from(value: DateTime<Utc>) -> Self {
        Self::Timestamp(value)
    }
}

impl From<SystemTime> for AgeEnd {
    fn from(value: SystemTime) -> Self {
        Self::System(value)
    }
}

fn format_duration(seconds: u64) -> String {
    if seconds < 60 {
        return format!("{seconds}s");
    }
    if seconds < 3600 {
        return format!("{}m{}s", seconds / 60, seconds % 60);
    }
    format!("{}h{}m", seconds / 3600, (seconds % 3600) / 60)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{deadline_from, RunMode};
    use crate::Route;
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn test_store() -> (RunStore, RunPaths) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/status-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("status"), "pi").unwrap();
        let start = Utc::now();
        paths
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
                route: Route {
                    validated: Default::default(),
                    author: None,
                    review: None,
                    selection_kind: crate::SelectionKind::Resolved,
                    backend: "pi".to_owned(),
                    effort: "low".to_owned(),
                    model: "model".to_owned(),
                    profile: "extract".to_owned(),
                    provider: "provider".to_owned(),
                    route_version: "version".to_owned(),
                    stability: "stable".to_owned(),
                    cross_pool: None,
                    operator_named: false,
                    unrouted: None,
                    base_profile: None,
                    canonical_model: None,
                    backend_model: None,
                    reason: None,
                    direction: None,
                    baseline: None,
                },
                backend: "pi".to_owned(),
                mode: RunMode::Run,
                program: "pi".to_owned(),
                argv: vec!["-p".to_owned()],
                cwd: PathBuf::from("/repo"),
                repo: PathBuf::from("/repo"),
                brief_path: paths.brief.clone(),
                brief_source: "-".to_owned(),
                label: "status".to_owned(),
                caller: None,
                caller_candidates: Vec::new(),
                consumer: None,
                t3_thread: None,
                session_id: None,
                child_pid: Some(0),
                child_start_time_ticks: None,
                supervisor_pid: None,
                supervisor_start_time_ticks: None,
                supervisor_unit: None,
                shared_helpers: Vec::new(),
                cancel_commands: Vec::new(),
                cancel_signal_command_id: None,
                cancel_signal_sent: None,
                start_timestamp: start,
                first_output_deadline: deadline_from(start, 60),
                first_output_timeout_secs: 60,
                stall_after_secs: crate::activity::DEFAULT_STALL_AFTER,
                first_artifact: None,
                parent_handle: None,
                rerouted_from: None,
                rerouted_to: None,
                stall_reason: None,
                prompt_on_stdin: false,
                arc: None,
                lifecycle: None,
                hosted: None,
            })
            .unwrap();
        (store, paths)
    }

    #[test]
    fn backend_session_file_serializes_its_path_and_age() {
        let found = SessionFileObservation::Found {
            path: PathBuf::from("/sessions/rollout.jsonl"),
            age_secs: Some(26),
        };
        assert_eq!(
            serde_json::to_value(&found).unwrap(),
            serde_json::json!({
                "state": "found",
                "path": "/sessions/rollout.jsonl",
                "age_secs": 26
            })
        );
        assert_eq!(
            found.to_string(),
            "exists: /sessions/rollout.jsonl; last write age 26s"
        );
        assert_eq!(
            serde_json::to_value(SessionFileObservation::Missing {
                expected: PathBuf::from("/sessions/absent.jsonl")
            })
            .unwrap(),
            serde_json::json!({"state": "missing", "expected": "/sessions/absent.jsonl"})
        );
        assert_eq!(
            serde_json::to_value(SessionFileObservation::NotApplicable).unwrap(),
            serde_json::json!({"state": "not-applicable"})
        );
    }

    #[test]
    fn fabricated_run_reports_independent_status_sources() {
        let (store, paths) = test_store();
        fs::write(&paths.log, "partial output\n").unwrap();
        let signals = inspect_status_with_observations(
            &store,
            &paths.handle,
            false,
            HarnessObservation::NotRegistered,
            SessionFileObservation::Missing {
                expected: PathBuf::from("/home/user/session.jsonl"),
            },
        )
        .unwrap();
        let report = render_status(&signals);

        assert!(report.contains("process: pid 0 is not alive"));
        assert!(report.contains("log: "));
        assert!(report.contains("first artifact: log bytes appeared at "));
        assert!(report.contains("harness-status: not registered"));
        assert!(report.contains("backend session file: absent"));
        assert!(report.contains("exit: not recorded"));

        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn not_registered_rendering_uses_the_backend_expectation() {
        let (store, paths) = test_store();
        for (backend, expected) in [
            ("claude", "harness-status: not registered"),
            ("codex", "harness-status: not registered"),
            ("pi", "harness-status: not registered"),
            (
                "opencode",
                "registry reporting status for opencode is unknown",
            ),
        ] {
            paths
                .modify_meta(|meta| meta.backend = backend.to_owned())
                .unwrap();
            let report = render_status(
                &inspect_status_with_observations(
                    &store,
                    &paths.handle,
                    false,
                    HarnessObservation::NotRegistered,
                    SessionFileObservation::NotApplicable,
                )
                .unwrap(),
            );
            assert!(report.contains(expected), "{backend}: {report}");
        }
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn claude_session_file_uses_the_native_project_slug() {
        let (store, paths) = test_store();
        let home = store.root().join("home");
        let id = "00000000-0000-4000-8000-000000000001";
        let directory = home
            .join(".claude/projects")
            .join("-workspace--worktrees-example");
        fs::create_dir_all(&directory).unwrap();
        let expected = directory.join(format!("{id}.jsonl"));
        fs::write(&expected, "{}\n").unwrap();
        let meta = paths
            .modify_meta(|meta| {
                meta.backend = "claude".to_owned();
                meta.cwd = PathBuf::from("/workspace/.worktrees/example");
                meta.session_id = Some(id.to_owned());
            })
            .unwrap();

        assert!(matches!(
            locate_claude_session(&home, &meta, id),
            SessionFileObservation::Found { path, .. } if path == expected
        ));
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn status_reports_silence_against_the_first_artifact_deadline() {
        let (store, paths) = test_store();
        let start = Utc::now() - chrono::Duration::seconds(120);
        paths
            .modify_meta(|meta| {
                meta.start_timestamp = start;
                meta.first_output_deadline = deadline_from(start, 90);
            })
            .unwrap();
        let report = render_status(
            &inspect_status_with_observations(
                &store,
                &paths.handle,
                true,
                HarnessObservation::NotRegistered,
                SessionFileObservation::Missing {
                    expected: paths.dir.join("missing-session.jsonl"),
                },
            )
            .unwrap(),
        );

        assert!(report
            .contains("first artifact: none; silent for 2m0s against first-artifact deadline"));
        assert!(report.contains("(deadline passed)"));
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn first_artifact_detector_finds_each_source_and_none() {
        let cases = [
            (
                FirstArtifactKind::LogBytes,
                true,
                HarnessObservation::NotRegistered,
            ),
            (
                FirstArtifactKind::BackendSessionFile,
                false,
                HarnessObservation::NotRegistered,
            ),
            (
                FirstArtifactKind::RegistryEntry,
                false,
                HarnessObservation::Working {
                    matched_by: RegistryMatch::SessionId,
                },
            ),
        ];

        for (expected_kind, log_present, harness) in cases {
            let (store, paths) = test_store();
            let session_file = if expected_kind == FirstArtifactKind::BackendSessionFile {
                let path = paths.dir.join("backend-session.jsonl");
                fs::write(&path, "session\n").unwrap();
                SessionFileObservation::Found {
                    path,
                    age_secs: Some(0),
                }
            } else {
                SessionFileObservation::Missing {
                    expected: paths.dir.join("missing-session.jsonl"),
                }
            };
            if log_present {
                fs::write(&paths.log, "log\n").unwrap();
            }

            let detected = detect_first_artifact(&paths, &harness, &session_file);
            assert!(matches!(
                detected,
                FirstArtifactObservation::Found(FirstArtifact { kind, .. }) if kind == expected_kind
            ));
            fs::remove_dir_all(store.root()).unwrap();
        }

        let (store, paths) = test_store();
        let detected = detect_first_artifact(
            &paths,
            &HarnessObservation::NotRegistered,
            &SessionFileObservation::Missing {
                expected: paths.dir.join("missing-session.jsonl"),
            },
        );
        assert_eq!(detected, FirstArtifactObservation::Absent);
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn an_unanswered_probe_leaves_absence_undetermined() {
        let unanswered_lookup = SessionFileObservation::Unavailable {
            detail: "native lookup pending".into(),
        };
        let unanswered_registry = HarnessObservation::Unavailable {
            detail: "command timed out after 250ms".into(),
        };
        let missing = SessionFileObservation::Missing {
            expected: "recording.jsonl".into(),
        };
        for (harness, session_file, reason) in [
            (
                HarnessObservation::NotRegistered,
                unanswered_lookup.clone(),
                "backend session lookup (native lookup pending)",
            ),
            (
                unanswered_registry.clone(),
                missing.clone(),
                "agent-status unanswered (command timed out after 250ms)",
            ),
            (
                unanswered_registry,
                unanswered_lookup,
                "agent-status unanswered (command timed out after 250ms); backend session lookup (native lookup pending)",
            ),
        ] {
            let (store, paths) = test_store();
            assert_eq!(
                detect_first_artifact(&paths, &harness, &session_file),
                FirstArtifactObservation::Undetermined {
                    reason: reason.into()
                }
            );
            fs::remove_dir_all(store.root()).unwrap();
        }
    }

    #[test]
    fn a_host_without_a_registry_command_has_no_registry_to_ask() {
        let (store, paths) = test_store();
        let detected = detect_first_artifact(
            &paths,
            &HarnessObservation::Unavailable {
                detail: COMMAND_UNAVAILABLE.into(),
            },
            &SessionFileObservation::NotApplicable,
        );
        assert_eq!(detected, FirstArtifactObservation::Absent);
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn an_artifact_outranks_an_unanswered_probe() {
        let (store, paths) = test_store();
        fs::write(&paths.log, "log\n").unwrap();
        let detected = detect_first_artifact(
            &paths,
            &HarnessObservation::Unavailable {
                detail: "command timed out after 250ms".into(),
            },
            &SessionFileObservation::Unavailable {
                detail: "native lookup pending".into(),
            },
        );
        assert!(detected.found().is_some());
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn settling_waits_out_an_unanswered_probe_and_stops_at_its_patience() {
        let undetermined = || {
            Ok(FirstArtifactObservation::Undetermined {
                reason: "pending".into(),
            })
        };
        let mut polls = 0;
        let observed = settle(Duration::from_secs(5), || {
            polls += 1;
            if polls < 3 {
                undetermined()
            } else {
                Ok(FirstArtifactObservation::Absent)
            }
        })
        .unwrap();
        assert_eq!((observed, polls), (FirstArtifactObservation::Absent, 3));

        let started = Instant::now();
        let observed = settle(Duration::from_millis(250), undetermined).unwrap();
        assert!(matches!(
            observed,
            FirstArtifactObservation::Undetermined { .. }
        ));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn cwd_registry_match_is_not_a_first_artifact() {
        let (store, paths) = test_store();
        let detected = detect_first_artifact(
            &paths,
            &HarnessObservation::Working {
                matched_by: RegistryMatch::Cwd,
            },
            &SessionFileObservation::Missing {
                expected: paths.dir.join("missing-session.jsonl"),
            },
        );
        assert_eq!(detected, FirstArtifactObservation::Absent);
        fs::remove_dir_all(store.root()).unwrap();
    }

    #[test]
    fn registry_prefix_prefers_identity_and_refuses_ambiguity() {
        let raw = r#"{"threads":[
            {"id":"unrelated","harness":"pi","state":"idle","cwd":"/repo"},
            {"id":"legacy-full","harness":"pi","state":"working","cwd":"/repo"}
        ]}"#;
        assert_eq!(
            parse_harness_status_for_backend(raw, "pi", Some("legacy-"), Path::new("/repo")),
            HarnessObservation::Working {
                matched_by: RegistryMatch::SessionId
            }
        );
        let ambiguous = raw.replace("unrelated", "legacy-other");
        assert!(matches!(
            parse_harness_status_for_backend(&ambiguous, "pi", Some("legacy-"), Path::new("/repo")),
            HarnessObservation::Unavailable { .. }
        ));
        assert_eq!(
            parse_harness_status_for_backend(
                &ambiguous,
                "pi",
                Some("legacy-full"),
                Path::new("/repo")
            ),
            HarnessObservation::Working {
                matched_by: RegistryMatch::SessionId
            }
        );
        let foreign = raw.replace(
            "\"id\":\"legacy-full\",\"harness\":\"pi\"",
            "\"id\":\"legacy-full\",\"harness\":\"codex\"",
        );
        assert!(matches!(
            parse_harness_status_for_backend(&foreign, "pi", Some("legacy-"), Path::new("/repo")),
            HarnessObservation::Idle {
                matched_by: RegistryMatch::Cwd
            }
        ));
    }

    #[test]
    fn harness_snapshot_prefers_session_id_over_cwd() {
        let raw = r#"{"threads":[
            {"id":"other","harness":"pi","state":"idle","cwd":"/repo","model":"other-model"},
            {"id":"session-1","harness":"codex","state":"working","cwd":"/another-repo","model":"model"}
        ]}"#;

        assert_eq!(
            parse_harness_status(raw, Some("session-1"), Path::new("/repo")),
            HarnessObservation::Working {
                matched_by: RegistryMatch::SessionId
            }
        );
    }

    #[test]
    fn harness_snapshot_falls_back_to_cwd() {
        let raw = r#"{"threads":[{"id":"other","harness":"pi","state":"idle","cwd":"/repo","model":"model"}]}"#;

        assert_eq!(
            parse_harness_status(raw, Some("missing"), Path::new("/repo")),
            HarnessObservation::Idle {
                matched_by: RegistryMatch::Cwd
            }
        );
    }

    #[test]
    fn live_harness_snapshot_does_not_cross_backend_on_cwd_fallback() {
        let raw = r#"{"threads":[{"id":"other","harness":"pi","state":"idle","cwd":"/repo","model":"model"}]}"#;

        assert_eq!(
            parse_harness_status_for_backend(raw, "codex", Some("missing"), Path::new("/repo")),
            HarnessObservation::NotRegistered
        );
        assert_eq!(
            parse_harness_status_for_backend(raw, "pi", Some("missing"), Path::new("/repo")),
            HarnessObservation::Idle {
                matched_by: RegistryMatch::Cwd
            }
        );
    }

    #[test]
    fn session_id_match_survives_a_snapshot_without_harness_attribution() {
        let raw = r#"{"threads":[{"id":"session","state":"idle","cwd":"/repo","model":"model"}]}"#;

        assert_eq!(
            parse_harness_status_for_backend(
                raw,
                "codex",
                Some("session"),
                Path::new("/elsewhere")
            ),
            HarnessObservation::Idle {
                matched_by: RegistryMatch::SessionId
            }
        );
        assert_eq!(
            parse_harness_status_for_backend(raw, "codex", Some("missing"), Path::new("/repo")),
            HarnessObservation::NotRegistered
        );
    }

    #[test]
    fn harness_snapshot_reports_unavailable_and_not_registered_distinctly() {
        assert!(matches!(
            parse_harness_status("not json", None, Path::new("/repo")),
            HarnessObservation::Unavailable { .. }
        ));
        assert!(matches!(
            parse_harness_status(r#"{"threads":[]}"#, None, Path::new("/repo")),
            HarnessObservation::NotRegistered
        ));

        let working = HarnessObservation::Working {
            matched_by: RegistryMatch::SessionId,
        };
        assert_eq!(working.to_string(), "working (matched session id)");
        assert!(working.to_string().contains("matched session id"));
        assert!(HarnessObservation::Unavailable {
            detail: "command unavailable".to_owned()
        }
        .to_string()
        .starts_with("unavailable ("));
        let not_registered = HarnessObservation::NotRegistered.to_string();
        assert_eq!(not_registered, "not registered");
    }
}
