use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::fs::{self, create_dir_all, read_dir, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration as StdDuration, Instant, SystemTime, UNIX_EPOCH};

use crate::route::RouteJson;
use crate::Route;

/// The default first-artifact deadline for every supported backend.
///
/// Backend-specific selection remains explicit so a backend can receive a
/// measured deadline without changing the run-record format or its override.
pub const DEFAULT_FIRST_OUTPUT_TIMEOUT: u64 = 90;
pub const CLAUDE_FIRST_OUTPUT_TIMEOUT: u64 = 90;
pub const CODEX_FIRST_OUTPUT_TIMEOUT: u64 = 90;
pub const PI_FIRST_OUTPUT_TIMEOUT: u64 = 90;
pub const OPENCODE_FIRST_OUTPUT_TIMEOUT: u64 = 90;
pub const ANTIGRAVITY_FIRST_OUTPUT_TIMEOUT: u64 = 90;

static HANDLE_COUNTER: AtomicU64 = AtomicU64::new(0);
static KEY_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct DeferredBindings {
    cancellation_locks: usize,
    runs: Vec<RunPaths>,
}

thread_local! {
    static DEFERRED_BINDINGS: RefCell<DeferredBindings> = RefCell::new(DeferredBindings::default());
}

/// Identification and exit work leaves the locked operation before any Arc
/// ceremony is invoked. Nested cancellation locks defer it until the calling
/// thread releases them all.
struct CancellationLock {
    file: Option<File>,
}

impl CancellationLock {
    fn acquired(file: File) -> Self {
        DEFERRED_BINDINGS.with(|state| state.borrow_mut().cancellation_locks += 1);
        Self { file: Some(file) }
    }
}

impl Drop for CancellationLock {
    fn drop(&mut self) {
        drop(self.file.take());
        let runs = DEFERRED_BINDINGS.with(|state| {
            let mut state = state.borrow_mut();
            state.cancellation_locks -= 1;
            if state.cancellation_locks == 0 {
                std::mem::take(&mut state.runs)
            } else {
                Vec::new()
            }
        });
        if !std::thread::panicking() {
            for paths in runs {
                crate::arc::bind_identified_executor(&paths);
                if let Ok(Some(exit)) = paths.read_exit_unchecked() {
                    crate::arc::record_arc_end(&paths, &exit);
                }
            }
        }
    }
}

/// The persistent state location for delegated runs.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RunStore {
    root: PathBuf,
}

/// The paths owned by one retained run.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RunPaths {
    pub handle: String,
    pub dir: PathBuf,
    pub meta: PathBuf,
    pub log: PathBuf,
    pub playground_log: PathBuf,
    pub brief: PathBuf,
    pub context: PathBuf,
    pub follow_up: PathBuf,
    pub queue: PathBuf,
    pub exit: PathBuf,
    pub events: PathBuf,
    pub state: PathBuf,
    pub completion_watch: PathBuf,
}

/// Length, modification and change times, and inode of a run file that is
/// replaced whole whenever it changes, such as `meta.json`, so a stamp names
/// one version of it.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub(crate) struct FileStamp {
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
    inode: u64,
}

impl FileStamp {
    pub(crate) fn of(metadata: &fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            len: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
            inode: metadata.ino(),
        }
    }
}

const SESSION_KEY_SCHEMA: &str = "agent-delegate-session-key/1";
const SESSION_KEYS: &str = "session-keys";

/// The backend and session id that one version of a run's `meta.json`
/// records. It is the target of the symlink `session-keys/<handle>` beside
/// the store's runs, so a scan of the store learns it without reading the
/// metadata or touching the run's directory, and it holds only while
/// `meta.json` keeps the stamp it names.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub(crate) struct SessionKey {
    schema: String,
    stamp: FileStamp,
    pub(crate) backend: String,
    pub(crate) session_id: Option<String>,
}

/// The operation that produced a run.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RunMode {
    Run,
    Resume,
    Fork,
}

/// The first durable signal that a delegated run has started.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum FirstArtifactKind {
    LogBytes,
    BackendSessionFile,
    RegistryEntry,
}

/// A first-artifact observation retained with the run metadata.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FirstArtifact {
    pub kind: FirstArtifactKind,
    pub appeared_at: DateTime<Utc>,
}

/// Optional Arc lifecycle data for a delegated run. `change` and `journal`
/// are alternative dispatch subjects; `bound_session` is the backend session
/// `arc run bind` recorded for the dispatch, and `bind_failure` the fixed
/// reason category for a failed ceremony. `main_checkout` is the repository's
/// main worktree at dispatch, where Arc can still reach the repository's
/// ledger after the run's own worktree is removed. `end_recorded` is set only
/// once `arc run end` succeeded.
#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct ArcMeta {
    #[serde(default)]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<String>,
    #[serde(default)]
    pub on_behalf_of: Option<String>,
    #[serde(default)]
    pub dispatch_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_session: Option<String>,
    /// The same-harness session copied by this fork, as recorded at launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_failure: Option<String>,
    #[serde(default)]
    pub end_recorded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_checkout: Option<PathBuf>,
}

/// The host-owned lifecycle of an experimental computer-use worker.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkerLifecycleState {
    Created,
    RunningRound,
    AwaitingContext,
    Stopping,
    Completed,
    Failed,
    Aborted,
}

impl WorkerLifecycleState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::RunningRound => "running-round",
            Self::AwaitingContext => "awaiting-context",
            Self::Stopping => "stopping",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Aborted)
    }
}

/// The state of the currently dispatched computer-use round.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkerRoundState {
    Pending,
    Running,
    AwaitingContext,
    Stopping,
    Completed,
    Failed,
    Aborted,
}

impl WorkerRoundState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::AwaitingContext => "awaiting-context",
            Self::Stopping => "stopping",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
        }
    }
}

/// The reason a computer-use round stopped or failed.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkerTerminationReason {
    MemoryLimit,
    FirstOutputTimeout,
    UserCancellation,
    TaskTimeout,
    ModelFailure,
    FailedStartup,
    PlaygroundStartupFailed,
    PlaygroundReadinessFailed,
    PlaygroundOwnershipMismatch,
    SupervisorCrash,
    OwnershipMismatch,
    ReservationUnavailable,
    StaleSession,
    Superseded,
}

impl WorkerTerminationReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MemoryLimit => "memory-limit",
            Self::FirstOutputTimeout => "first-output-timeout",
            Self::UserCancellation => "user-cancellation",
            Self::TaskTimeout => "task-timeout",
            Self::ModelFailure => "model-failure",
            Self::FailedStartup => "failed-startup",
            Self::PlaygroundStartupFailed => "playground-startup-failed",
            Self::PlaygroundReadinessFailed => "playground-readiness-failed",
            Self::PlaygroundOwnershipMismatch => "playground-ownership-mismatch",
            Self::SupervisorCrash => "supervisor-crash",
            Self::OwnershipMismatch => "ownership-mismatch",
            Self::ReservationUnavailable => "reservation-unavailable",
            Self::StaleSession => "stale-session",
            Self::Superseded => "superseded",
        }
    }
}

/// The version of the caller-managed computer-use handoff envelope.
pub const COMPUTER_USE_CONTEXT_VERSION: u32 = 1;
pub const COMPUTER_USE_QUEUE_VERSION: u32 = 1;

/// The visible container in which a computer-use worker is authorized to act.
/// The fields are descriptive rather than coordinates: a fresh frame must
/// rebind every input target at runtime.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseScope {
    pub container: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub application: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pane: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document: Option<String>,
}

/// One effect that the lead has verified as part of a reusable prefix.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct VerifiedCompletedEffect {
    pub description: String,
    pub evidence: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_identity: Option<String>,
}

/// An unresolved boundary that must be observed or decided before another
/// effect is attempted.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PendingException {
    pub code: String,
    pub description: String,
    #[serde(default)]
    pub requires_fresh_observation: bool,
}

/// A stable caller-owned resource reference. Fresh lease, frame and
/// playground identifiers are host runtime bindings and do not belong here.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseResourceReference {
    pub kind: String,
    pub identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

/// The small durable handoff envelope carried between computer-use rounds.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseContext {
    pub version: u32,
    pub operator_intent: String,
    #[serde(default)]
    pub lead_resolved_assumptions: Vec<String>,
    pub current_scope: ComputerUseScope,
    #[serde(default)]
    pub permitted_targets: Vec<String>,
    #[serde(default)]
    pub permitted_effects: Vec<String>,
    pub task_id: String,
    pub task_version: u64,
    pub attempt: u32,
    #[serde(default)]
    pub verified_completed_prefix: Vec<VerifiedCompletedEffect>,
    #[serde(default)]
    pub pending_exceptions: Vec<PendingException>,
    #[serde(default)]
    pub requested_postconditions: Vec<String>,
    #[serde(default)]
    pub resource_references: Vec<ComputerUseResourceReference>,
    #[serde(default)]
    pub omitted_assumptions: Vec<String>,
}

impl ComputerUseContext {
    /// Make a conservative context for a plain brief that carries no JSON
    /// envelope. The missing scope is retained as an explicit omission.
    pub fn from_brief(brief: &str) -> Self {
        use sha2::{Digest, Sha256};

        Self {
            version: COMPUTER_USE_CONTEXT_VERSION,
            operator_intent: "see supplied brief (the only task context)".to_owned(),
            lead_resolved_assumptions: Vec::new(),
            current_scope: ComputerUseScope {
                container: "see supplied brief".to_owned(),
                application: None,
                window: None,
                pane: None,
                document: None,
            },
            permitted_targets: Vec::new(),
            permitted_effects: Vec::new(),
            task_id: format!("brief-sha256:{:x}", Sha256::digest(brief.as_bytes())),
            task_version: 1,
            attempt: 1,
            verified_completed_prefix: Vec::new(),
            pending_exceptions: Vec::new(),
            requested_postconditions: Vec::new(),
            resource_references: Vec::new(),
            omitted_assumptions: vec![
                "envelope fields were not extracted; use the supplied brief for scope, targets, effects and postconditions".to_owned(),
            ],
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != COMPUTER_USE_CONTEXT_VERSION {
            bail!(
                "unsupported computer-use context version {}; expected {}",
                self.version,
                COMPUTER_USE_CONTEXT_VERSION
            );
        }
        if self.operator_intent.trim().is_empty() {
            bail!("computer-use context operator_intent must not be empty");
        }
        if self.task_id.trim().is_empty() {
            bail!("computer-use context task_id must not be empty");
        }
        if self.current_scope.container.trim().is_empty() {
            bail!("computer-use context current_scope.container must not be empty");
        }
        for effect in &self.verified_completed_prefix {
            if effect.description.trim().is_empty() || effect.evidence.trim().is_empty() {
                bail!("verified completed effects require description and evidence");
            }
        }
        for reference in &self.resource_references {
            if reference.kind.trim().is_empty() || reference.identity.trim().is_empty() {
                bail!("computer-use resource references require kind and identity");
            }
            if matches!(
                reference.kind.as_str(),
                "cu-session" | "frame" | "playground" | "lease"
            ) {
                bail!(
                    "fresh runtime binding {} must not be stored as a durable resource reference",
                    reference.kind
                );
            }
        }
        Ok(())
    }

    /// Whether the verified prefix has enough evidence to be considered for a
    /// follow-up with the same task, intent and stable resources.
    pub fn can_reuse_completed_prefix(&self, next: &Self) -> bool {
        self.version == next.version
            && self.task_id == next.task_id
            && self.task_version == next.task_version
            && self.operator_intent == next.operator_intent
            && self.current_scope == next.current_scope
            && self.resource_references == next.resource_references
            && self
                .verified_completed_prefix
                .iter()
                .all(|effect| !effect.evidence.trim().is_empty())
            && self
                .pending_exceptions
                .iter()
                .all(|exception| !exception.requires_fresh_observation)
            && next
                .pending_exceptions
                .iter()
                .all(|exception| !exception.requires_fresh_observation)
    }

    /// Produce the next round's context without replaying an invalid prefix.
    pub fn for_follow_up(&self, requested: &Self, uncertain_in_flight: bool) -> Self {
        let mut next = requested.clone();
        next.version = COMPUTER_USE_CONTEXT_VERSION;
        next.attempt = requested.attempt.max(self.attempt.saturating_add(1));
        let same_identity = self.can_reuse_completed_prefix(requested);
        if same_identity {
            if next.verified_completed_prefix.is_empty() {
                next.verified_completed_prefix = self.verified_completed_prefix.clone();
            }
        } else {
            if !self.verified_completed_prefix.is_empty() {
                next.pending_exceptions.push(PendingException {
                    code: "completed-prefix-invalidated".to_owned(),
                    description:
                        "task, intent, or stable resource identity changed; observe before acting"
                            .to_owned(),
                    requires_fresh_observation: true,
                });
            }
            next.verified_completed_prefix.clear();
        }
        if uncertain_in_flight {
            next.pending_exceptions.push(PendingException {
                code: "uncertain-in-flight-effects".to_owned(),
                description:
                    "the prior round was cancelled or interrupted; observe effects before acting"
                        .to_owned(),
                requires_fresh_observation: true,
            });
            next.verified_completed_prefix.clear();
        }
        next
    }

    /// Render only durable, task-scoped context. Host runtime bindings are
    /// appended separately by the supervisor for the one live round.
    pub fn render_brief(&self) -> String {
        let brief_only = self.operator_intent == "see supplied brief (the only task context)";
        let values = |values: &[String]| {
            if values.is_empty() {
                if brief_only {
                    "see supplied brief".to_owned()
                } else {
                    "none recorded".to_owned()
                }
            } else {
                values.join("; ")
            }
        };

        let scope = &self.current_scope;
        let scope_details = [
            scope
                .application
                .as_deref()
                .map(|value| format!("app={value}")),
            scope
                .window
                .as_deref()
                .map(|value| format!("window={value}")),
            scope.pane.as_deref().map(|value| format!("pane={value}")),
            scope
                .document
                .as_deref()
                .map(|value| format!("document={value}")),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        let prefix = if self.verified_completed_prefix.is_empty() {
            "none recorded".to_owned()
        } else {
            self.verified_completed_prefix
                .iter()
                .map(|effect| format!("{} (evidence: {})", effect.description, effect.evidence))
                .collect::<Vec<_>>()
                .join("; ")
        };
        let exceptions = if self.pending_exceptions.is_empty() {
            "none recorded".to_owned()
        } else {
            self.pending_exceptions
                .iter()
                .map(|exception| {
                    if exception.requires_fresh_observation {
                        format!(
                            "{}: {} [fresh observation required]",
                            exception.code, exception.description
                        )
                    } else {
                        format!("{}: {}", exception.code, exception.description)
                    }
                })
                .collect::<Vec<_>>()
                .join("; ")
        };
        let resources = self
            .resource_references
            .iter()
            .map(|reference| {
                format!(
                    "{}={}{}",
                    reference.kind,
                    reference.identity,
                    reference
                        .revision
                        .as_deref()
                        .map(|revision| format!("@{revision}"))
                        .unwrap_or_default()
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "Computer-use context v{}\n\
- Operator intent: {}\n\
- Current container: {}{}\n\
- Lead-resolved assumptions: {}\n\
- Omitted assumptions: {}\n\
- Permitted targets: {}\n\
- Permitted effects: {}\n\
- Task identity: {} (version {}, attempt {})\n\
- Verified completed prefix: {}\n\
- Pending exceptions: {}\n\
- Requested postconditions: {}\n\
- Stable resource references: {}\n\
- Fresh CU lease, frame and playground identifiers are runtime bindings, not task instructions.\n\
- A backend tool call is indivisible; corrections apply to the next round.\n",
            self.version,
            self.operator_intent,
            scope.container,
            if scope_details.is_empty() {
                String::new()
            } else {
                format!(" ({})", scope_details.join(", "))
            },
            values(&self.lead_resolved_assumptions),
            values(&self.omitted_assumptions),
            values(&self.permitted_targets),
            values(&self.permitted_effects),
            self.task_id,
            self.task_version,
            self.attempt,
            prefix,
            exceptions,
            values(&self.requested_postconditions),
            if resources.is_empty() {
                "none recorded"
            } else {
                &resources
            },
        )
    }
}

/// Fresh CU/session/frame/resource facts supplied to the live worker. This is
/// deliberately separate from [`ComputerUseContext`].
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseRuntimeBindings {
    pub cu_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_id: Option<String>,
    #[serde(default)]
    pub resource_ids: Vec<String>,
}

/// Link metadata for a follow-up that is waiting for an earlier round.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseFollowUp {
    pub version: u32,
    pub parent_handle: String,
    pub order: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
}

/// The parent-owned, ordered queue of follow-up handles.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseQueue {
    pub version: u32,
    pub next_order: u64,
    pub entries: Vec<ComputerUseQueueEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseQueueEntry {
    pub handle: String,
    pub order: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
}

impl Default for ComputerUseQueue {
    fn default() -> Self {
        Self {
            version: COMPUTER_USE_QUEUE_VERSION,
            next_order: 1,
            entries: Vec::new(),
        }
    }
}

/// The strongest outcome statement the host can make about a round.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkerOutcome {
    None,
    Complete,
    Partial,
    Uncertain,
}

impl WorkerOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Uncertain => "uncertain",
        }
    }
}

/// Cleanup status is retained separately from the worker's task outcome.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkerCleanupState {
    Pending,
    Complete,
    Uncertain,
}

impl WorkerCleanupState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Complete => "complete",
            Self::Uncertain => "uncertain",
        }
    }
}

/// The lifecycle of the one foreground playground resource owned by a
/// computer-use job.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum PlaygroundState {
    Requested,
    Starting,
    Ready,
    Retained,
    /// A warm follow-up took the retained process over; its own record owns
    /// every later close.
    HandedOff,
    Closing,
    Closed,
    Failed,
    Uncertain,
}

impl PlaygroundState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Retained => "retained",
            Self::HandedOff => "handed-off",
            Self::Closing => "closing",
            Self::Closed => "closed",
            Self::Failed => "failed",
            Self::Uncertain => "uncertain",
        }
    }
}

/// The explicit lifetime selected for a playground resource.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum PlaygroundRetention {
    Round,
    Job,
}

impl PlaygroundRetention {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Round => "round",
            Self::Job => "job",
        }
    }
}

/// Durable identity, readiness and lifetime facts for the supervisor-owned
/// foreground `cu playground` process.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PlaygroundResource {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub state: PlaygroundState,
    pub retention: PlaygroundRetention,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_group_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time_ticks: Option<u64>,
    pub ownership_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<DateTime<Utc>>,
    pub lifetime_deadline: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<DateTime<Utc>>,
    pub cleanup: WorkerCleanupState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The follow-up handle that owns the process once this record is
    /// handed off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handed_off_to: Option<String>,
}

impl PlaygroundResource {
    pub fn requested(
        handle: &str,
        lifetime_deadline: DateTime<Utc>,
        retention: PlaygroundRetention,
    ) -> Self {
        let id = format!("playground:{handle}");
        Self {
            ownership_token: format!("{id}:owner"),
            id,
            url: None,
            state: PlaygroundState::Requested,
            retention,
            pid: None,
            process_group_id: None,
            start_time_ticks: None,
            started_at: None,
            ready_at: None,
            lifetime_deadline,
            closed_at: None,
            cleanup: WorkerCleanupState::Pending,
            error: None,
            handed_off_to: None,
        }
    }
}

/// Durable host-owned state for one computer-use backend round.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct ComputerUseLifecycle {
    pub state: WorkerLifecycleState,
    pub round: WorkerRoundState,
    pub round_timeout_secs: u64,
    pub round_deadline: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatched_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_start_time_ticks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_group_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_start_time_ticks: Option<u64>,
    pub ownership_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cu_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cu_session_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_bindings: Option<ComputerUseRuntimeBindings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cu_reservation_cleanup: Option<WorkerCleanupState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cu_reservation_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playground: Option<PlaygroundResource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<WorkerTerminationReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<WorkerOutcome>,
    #[serde(default)]
    pub observed_output_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_message_bytes: Option<u64>,
    pub cleanup: WorkerCleanupState,
}

impl ComputerUseLifecycle {
    pub fn new(
        round_timeout_secs: u64,
        round_deadline: DateTime<Utc>,
        ownership_token: String,
    ) -> Self {
        Self {
            state: WorkerLifecycleState::Created,
            round: WorkerRoundState::Pending,
            round_timeout_secs,
            round_deadline,
            dispatched_at: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            process_group_id: None,
            child_start_time_ticks: None,
            ownership_token,
            cu_session_id: None,
            cu_session_owner: None,
            runtime_bindings: None,
            cu_reservation_cleanup: None,
            cu_reservation_error: None,
            playground: None,
            termination_reason: None,
            outcome: None,
            observed_output_bytes: 0,
            observed_message_bytes: None,
            cleanup: WorkerCleanupState::Pending,
        }
    }
}

/// One completed cancellation command and its stable response.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct CancelCommand {
    pub command_id: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct CancelSignal {
    pub command_id: String,
    pub sent_at: DateTime<Utc>,
}

/// The durable record of the exact child invocation.
#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct RunMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_bash_timeouts: Option<crate::ClaudeBashTimeouts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_daemon: Option<crate::daemon::DaemonRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<crate::memory::MemoryLimit>,
    pub route: Route,
    pub backend: String,
    pub mode: RunMode,
    pub program: String,
    /// Arguments passed to `Command::args`; `program` is stored separately.
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    #[serde(default)]
    pub repo: PathBuf,
    /// The retained copy of the brief sent to the backend.
    pub brief_path: PathBuf,
    /// The caller's original `--brief` value, retained for provenance.
    #[serde(default)]
    pub brief_source: String,
    pub label: String,
    #[serde(default)]
    pub caller: Option<crate::events::Caller>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caller_candidates: Vec<crate::events::Caller>,
    /// Who is told when the run ends, apart from its caller
    /// ([`crate::events::Consumer`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer: Option<crate::events::Consumer>,
    /// The T3 Code thread the run is shown in: its T3 consumer of record, or
    /// the thread its dispatching process ran in or its first ACP view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_thread: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub child_pid: Option<u32>,
    #[serde(default)]
    pub child_start_time_ticks: Option<u64>,
    #[serde(default)]
    pub supervisor_pid: Option<u32>,
    #[serde(default)]
    pub supervisor_start_time_ticks: Option<u64>,
    /// The transient user unit the supervisor runs in, or why it shares the
    /// caller's control group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_unit: Option<crate::user_unit::Placement>,
    /// Caller-outliving helpers whose own scope could not be started, the
    /// latest of each kind.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_helpers: Vec<crate::user_unit::SharedHelper>,
    #[serde(default)]
    pub cancel_commands: Vec<CancelCommand>,
    #[serde(default)]
    pub cancel_signal_command_id: Option<String>,
    #[serde(default)]
    pub cancel_signal_sent: Option<CancelSignal>,
    pub start_timestamp: DateTime<Utc>,
    pub first_output_deadline: DateTime<Utc>,
    #[serde(default)]
    pub first_output_timeout_secs: u64,
    #[serde(default = "crate::activity::default_stall_after")]
    pub stall_after_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_artifact: Option<FirstArtifact>,
    #[serde(default)]
    pub parent_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerouted_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerouted_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall_reason: Option<String>,
    /// Whether the retained brief must be written to child stdin.
    #[serde(default)]
    pub prompt_on_stdin: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arc: Option<ArcMeta>,
    /// Present only for the separately bounded computer-use lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<ComputerUseLifecycle>,
    /// Present only for a hosted run, whose truth is a provider session
    /// rather than a local child process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted: Option<crate::hosted::HostedRun>,
}

/// The on-disk run record. Route deserialization stays private so persisted
/// state can be restored without making `Route` caller-constructible.
#[derive(Deserialize)]
struct RunMetaJson {
    #[serde(default)]
    claude_bash_timeouts: Option<crate::ClaudeBashTimeouts>,
    #[serde(default)]
    read_only: Option<bool>,
    #[serde(default)]
    codex_daemon: Option<crate::daemon::DaemonRun>,
    #[serde(default)]
    memory: Option<crate::memory::MemoryLimit>,
    route: RouteJson,
    backend: String,
    mode: RunMode,
    program: String,
    argv: Vec<String>,
    cwd: PathBuf,
    #[serde(default)]
    repo: PathBuf,
    brief_path: PathBuf,
    #[serde(default)]
    brief_source: String,
    label: String,
    #[serde(default)]
    caller: Option<crate::events::Caller>,
    #[serde(default)]
    caller_candidates: Vec<crate::events::Caller>,
    #[serde(default)]
    consumer: Option<crate::events::Consumer>,
    #[serde(default)]
    t3_thread: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    child_pid: Option<u32>,
    #[serde(default)]
    child_start_time_ticks: Option<u64>,
    #[serde(default)]
    supervisor_pid: Option<u32>,
    #[serde(default)]
    supervisor_start_time_ticks: Option<u64>,
    #[serde(default)]
    supervisor_unit: Option<crate::user_unit::Placement>,
    #[serde(default)]
    shared_helpers: Vec<crate::user_unit::SharedHelper>,
    #[serde(default)]
    cancel_commands: Vec<CancelCommand>,
    #[serde(default)]
    cancel_signal_command_id: Option<String>,
    #[serde(default)]
    cancel_signal_sent: Option<CancelSignal>,
    start_timestamp: DateTime<Utc>,
    first_output_deadline: DateTime<Utc>,
    #[serde(default)]
    first_output_timeout_secs: u64,
    #[serde(default = "crate::activity::default_stall_after")]
    stall_after_secs: u64,
    #[serde(default)]
    first_artifact: Option<FirstArtifact>,
    #[serde(default)]
    parent_handle: Option<String>,
    #[serde(default)]
    rerouted_from: Option<String>,
    #[serde(default)]
    rerouted_to: Option<String>,
    #[serde(default)]
    stall_reason: Option<String>,
    #[serde(default)]
    prompt_on_stdin: bool,
    #[serde(default)]
    arc: Option<ArcMeta>,
    #[serde(default)]
    lifecycle: Option<ComputerUseLifecycle>,
    #[serde(default)]
    hosted: Option<crate::hosted::HostedRun>,
}

impl From<RunMetaJson> for RunMeta {
    fn from(meta: RunMetaJson) -> Self {
        Self {
            claude_bash_timeouts: meta.claude_bash_timeouts,
            read_only: meta.read_only,
            codex_daemon: meta.codex_daemon,
            memory: meta.memory,
            route: meta.route.into(),
            backend: meta.backend,
            mode: meta.mode,
            program: meta.program,
            argv: meta.argv,
            cwd: meta.cwd,
            repo: meta.repo,
            brief_path: meta.brief_path,
            brief_source: meta.brief_source,
            label: meta.label,
            caller: meta.caller,
            caller_candidates: meta.caller_candidates,
            consumer: meta.consumer,
            t3_thread: meta.t3_thread,
            session_id: meta.session_id,
            child_pid: meta.child_pid,
            child_start_time_ticks: meta.child_start_time_ticks,
            supervisor_pid: meta.supervisor_pid,
            supervisor_start_time_ticks: meta.supervisor_start_time_ticks,
            supervisor_unit: meta.supervisor_unit,
            shared_helpers: meta.shared_helpers,
            cancel_commands: meta.cancel_commands,
            cancel_signal_command_id: meta.cancel_signal_command_id,
            cancel_signal_sent: meta.cancel_signal_sent,
            start_timestamp: meta.start_timestamp,
            first_output_deadline: meta.first_output_deadline,
            first_output_timeout_secs: meta.first_output_timeout_secs,
            stall_after_secs: meta.stall_after_secs,
            first_artifact: meta.first_artifact,
            parent_handle: meta.parent_handle,
            rerouted_from: meta.rerouted_from,
            rerouted_to: meta.rerouted_to,
            stall_reason: meta.stall_reason,
            prompt_on_stdin: meta.prompt_on_stdin,
            arc: meta.arc,
            lifecycle: meta.lifecycle,
            hosted: meta.hosted,
        }
    }
}

/// The terminal outcome written after the backend child exits.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct ExitRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    pub status: i32,
    pub end_timestamp: DateTime<Utc>,
    #[serde(default)]
    pub reason: Option<String>,
}

impl ExitRecord {
    /// Process exit for follow, wait-any and wait; retained child status is unchanged.
    pub fn caller_status(&self) -> i32 {
        match self.kind.as_deref() {
            None | Some("exited") => self.status,
            Some(_) => 126,
        }
    }
}

/// The durable state of a completion notification watcher. There is no
/// delivery receipt channel, so `Queued` is the terminal success state: it
/// records that the Codex CLI accepted the message, never that the parent
/// session received it.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum CompletionWatchState {
    Armed,
    Notifying,
    Queued,
    Failed,
}

impl CompletionWatchState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Armed => "armed",
            Self::Notifying => "notifying",
            Self::Queued => "queued",
            Self::Failed => "failed",
        }
    }
}

/// The recipient is a canonical identity resolved from a native session
/// store. Harness remains a string so an unknown persisted value cannot be
/// mistaken for a supported delivery adapter.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NotificationTarget {
    pub session_id: String,
    pub harness: String,
}

/// The durable record for one explicit native-session notification. The
/// watcher identity is retained after terminal notification so later
/// duplicate-arm and wait decisions can distinguish a live process from a
/// stale or reused PID.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CompletionWatch {
    pub version: u32,
    pub handle: String,
    pub notify_target: NotificationTarget,
    pub state: CompletionWatchState,
    pub armed_at: DateTime<Utc>,
    #[serde(default)]
    pub watcher_pid: Option<u32>,
    /// Linux boot identity captured by the subscribed watcher process.
    #[serde(default)]
    pub watcher_boot_id: Option<String>,
    /// Linux process start-time ticks captured by the subscribed watcher.
    #[serde(default)]
    pub watcher_start_time_ticks: Option<u64>,
    #[serde(default)]
    pub terminal_status: Option<i32>,
    #[serde(default)]
    pub terminal_end_timestamp: Option<DateTime<Utc>>,
    #[serde(default)]
    pub queued_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub delivery_uncertain: bool,
}

pub const COMPLETION_WATCH_VERSION: u32 = 3;

impl RunStore {
    /// Construct a store at an explicit root. This is useful for hermetic tests.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: absolute_path(root.into()),
        }
    }

    /// Resolve `${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate`.
    pub fn from_env() -> Result<Self> {
        let state_home = match std::env::var_os("XDG_STATE_HOME") {
            Some(value) if !value.is_empty() => PathBuf::from(value),
            _ => {
                let home = std::env::var_os("HOME").context("HOME is not set")?;
                PathBuf::from(home).join(".local/state")
            }
        };
        let root = absolute_path(state_home.join("agent-delegate"));
        if is_tmp_path(&root) {
            bail!("refusing to store runs under /tmp: {}", root.display());
        }
        Ok(Self::new(root))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn runs_dir(&self) -> PathBuf {
        self.root.join("runs")
    }

    pub fn paths(&self, handle: &str) -> Result<RunPaths> {
        validate_handle(handle)?;
        let dir = self.runs_dir().join(handle);
        Ok(RunPaths::from_dir(handle.to_owned(), dir))
    }

    /// The directory indexing the runs `session` dispatched, one empty entry
    /// per run named by its handle, or `None` for a session id that is not a
    /// single safe path component.
    fn caller_index_dir(&self, session: &str) -> Option<PathBuf> {
        validate_handle(session).ok()?;
        Some(self.root.join("callers").join(session))
    }

    /// Record in the caller index that `session` dispatched `handle`. The
    /// index lists candidates only: a reader still checks each run's recorded
    /// caller, and a run it misses is found by a full scan of the store.
    pub fn index_caller_run(&self, session: &str, handle: &str) -> Result<()> {
        validate_handle(handle)?;
        let Some(dir) = self.caller_index_dir(session) else {
            return Ok(());
        };
        create_dir_all(&dir).with_context(|| format!("create caller index {}", dir.display()))?;
        let entry = dir.join(handle);
        match OpenOptions::new().write(true).create_new(true).open(&entry) {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => {
                Err(error).with_context(|| format!("index caller run {}", entry.display()))
            }
        }
    }

    /// The runs the caller index lists for `session`, sorted by handle.
    pub fn indexed_caller_paths(&self, session: &str) -> Result<Vec<RunPaths>> {
        let Some(dir) = self.caller_index_dir(session) else {
            return Ok(Vec::new());
        };
        let entries = match read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(error).with_context(|| format!("read caller index {}", dir.display()))
            }
        };
        let mut paths = Vec::new();
        for entry in entries {
            let entry = entry.context("read caller index entry")?;
            if let Ok(paths_for) = self.paths(&entry.file_name().to_string_lossy()) {
                paths.push(paths_for);
            }
        }
        paths.sort_by(|left, right| left.handle.cmp(&right.handle));
        Ok(paths)
    }

    pub fn has_handle(&self, handle: &str) -> bool {
        self.paths(handle)
            .map(|paths| paths.dir.is_dir())
            .unwrap_or(false)
    }

    /// Allocate a unique, sortable run directory and create its live files.
    pub fn create_run(&self, label: Option<&str>, backend: &str) -> Result<RunPaths> {
        if is_tmp_path(&self.root) {
            bail!("refusing to store runs under /tmp: {}", self.root.display());
        }
        create_dir_all(self.runs_dir())
            .with_context(|| format!("create run store {}", self.runs_dir().display()))?;

        let prefix = label.filter(|value| !value.is_empty()).unwrap_or(backend);
        let timestamp = Utc::now();
        let seed = handle_nonce();
        for attempt in 0..=u16::MAX {
            let nonce = seed.wrapping_add(attempt);
            let handle = format_handle(prefix, timestamp, nonce)?;
            let paths = self.paths(&handle)?;
            match fs::create_dir(&paths.dir) {
                Ok(()) => {
                    File::create(&paths.log)
                        .with_context(|| format!("create log {}", paths.log.display()))?;
                    return Ok(paths);
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("create run directory {}", paths.dir.display()))
                }
            }
        }
        bail!("could not allocate a unique run handle")
    }

    pub fn list_paths(&self) -> Result<Vec<RunPaths>> {
        let entries = match read_dir(self.runs_dir()) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("read run store {}", self.runs_dir().display()))
            }
        };

        let mut paths = Vec::new();
        for entry in entries {
            let entry = entry.context("read run-store entry")?;
            if entry
                .file_type()
                .context("read run-store entry type")?
                .is_dir()
            {
                let handle = entry.file_name().to_string_lossy().into_owned();
                if validate_handle(&handle).is_ok() {
                    paths.push(self.paths(&handle)?);
                }
            }
        }
        paths.sort_by(|left, right| left.handle.cmp(&right.handle));
        Ok(paths)
    }
}

impl RunPaths {
    pub(crate) fn from_dir(handle: String, dir: PathBuf) -> Self {
        Self {
            handle,
            meta: dir.join("meta.json"),
            log: dir.join("log"),
            playground_log: dir.join("playground.log"),
            brief: dir.join("brief"),
            context: dir.join("context.json"),
            follow_up: dir.join("follow-up.json"),
            queue: dir.join("queue.json"),
            exit: dir.join("exit"),
            events: dir.join("events.jsonl"),
            state: dir.join("state.json"),
            completion_watch: dir.join("watch.json"),
            dir,
        }
    }

    pub fn write_brief(&self, brief: &str) -> Result<()> {
        fs::write(&self.brief, brief)
            .with_context(|| format!("write retained brief {}", self.brief.display()))
    }

    pub fn read_brief(&self) -> Result<String> {
        fs::read_to_string(&self.brief)
            .with_context(|| format!("read retained brief {}", self.brief.display()))
    }

    pub fn write_context(&self, context: &ComputerUseContext) -> Result<()> {
        context.validate()?;
        self.with_meta_lock(|| write_json_atomic(&self.context, context))
    }

    pub fn read_context(&self) -> Result<Option<ComputerUseContext>> {
        match read_json::<ComputerUseContext>(&self.context) {
            Ok(context) => {
                context.validate()?;
                Ok(Some(context))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn modify_context<F>(&self, update: F) -> Result<ComputerUseContext>
    where
        F: FnOnce(&mut ComputerUseContext),
    {
        self.with_meta_lock(|| {
            let mut context = self
                .read_context()?
                .context("computer-use context is not present")?;
            update(&mut context);
            context.validate()?;
            write_json_atomic(&self.context, &context)?;
            Ok(context)
        })
    }

    /// Attach a fresh observed frame identity to the live runtime bindings.
    /// Frame identities never enter the durable context envelope.
    pub fn bind_runtime_frame(&self, frame_id: &str) -> Result<()> {
        if frame_id.trim().is_empty() {
            bail!("runtime frame id must not be empty");
        }
        if !self
            .read_meta()?
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.runtime_bindings.is_some())
        {
            bail!("runtime frame binding requires an active CU reservation");
        }
        self.modify_meta(|meta| {
            if let Some(bindings) = meta
                .lifecycle
                .as_mut()
                .and_then(|lifecycle| lifecycle.runtime_bindings.as_mut())
            {
                bindings.frame_id = Some(frame_id.to_owned());
            }
        })?;
        Ok(())
    }

    pub fn write_follow_up(&self, follow_up: &ComputerUseFollowUp) -> Result<()> {
        if follow_up.version != COMPUTER_USE_QUEUE_VERSION {
            bail!(
                "unsupported computer-use follow-up version {}; expected {}",
                follow_up.version,
                COMPUTER_USE_QUEUE_VERSION
            );
        }
        write_json_atomic(&self.follow_up, follow_up)
    }

    pub fn read_follow_up(&self) -> Result<Option<ComputerUseFollowUp>> {
        match read_json::<ComputerUseFollowUp>(&self.follow_up) {
            Ok(follow_up) => {
                if follow_up.version != COMPUTER_USE_QUEUE_VERSION {
                    bail!(
                        "unsupported computer-use follow-up version {}; expected {}",
                        follow_up.version,
                        COMPUTER_USE_QUEUE_VERSION
                    );
                }
                Ok(Some(follow_up))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn read_queue(&self) -> Result<Option<ComputerUseQueue>> {
        match read_json::<ComputerUseQueue>(&self.queue) {
            Ok(queue) => {
                if queue.version != COMPUTER_USE_QUEUE_VERSION {
                    bail!(
                        "unsupported computer-use queue version {}; expected {}",
                        queue.version,
                        COMPUTER_USE_QUEUE_VERSION
                    );
                }
                Ok(Some(queue))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn modify_queue<F>(&self, update: F) -> Result<ComputerUseQueue>
    where
        F: FnOnce(&mut ComputerUseQueue) -> Result<()>,
    {
        self.with_queue_lock(|| {
            let mut queue = self.read_queue()?.unwrap_or_default();
            update(&mut queue)?;
            write_json_atomic(&self.queue, &queue)?;
            Ok(queue)
        })
    }

    pub fn with_queue_lock<T, F>(&self, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let lock_path = self.dir.join(".queue.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open queue lock {}", lock_path.display()))?;
        lock_metadata(&lock)?;
        operation()
    }

    pub fn with_cancel_lock<T, F>(&self, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let path = self.dir.join(".cancel.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        lock_metadata(&lock)?;
        let _lock = CancellationLock::acquired(lock);
        operation()
    }

    pub fn with_cancel_lock_bounded<T, F>(&self, wait: StdDuration, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        use std::os::fd::AsRawFd;
        let path = self.dir.join(".cancel.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        let deadline = Instant::now() + wait;
        loop {
            if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                break;
            }
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            if error.kind() != std::io::ErrorKind::WouldBlock || Instant::now() >= deadline {
                return Err(error)
                    .with_context(|| format!("lock cancellation for {}", self.handle));
            }
            std::thread::sleep(StdDuration::from_millis(10));
        }
        let _lock = CancellationLock::acquired(lock);
        operation()
    }

    pub fn write_meta(&self, meta: &RunMeta) -> Result<()> {
        self.with_meta_lock(|| self.install_meta(meta))
    }

    /// Replace `meta.json` with `meta` and record its session key.
    fn install_meta(&self, meta: &RunMeta) -> Result<()> {
        let inode = install_json(&self.meta, meta)?;
        if let Ok(metadata) = fs::symlink_metadata(&self.meta) {
            let stamp = FileStamp::of(&metadata);
            if stamp.inode == inode {
                self.record_session_key(stamp, meta);
            }
        }
        Ok(())
    }

    /// The session key of the `meta.json` version `stamp` names, or none when
    /// the recorded key is missing or names another version.
    pub(crate) fn session_key(&self, stamp: &FileStamp) -> Option<SessionKey> {
        let key: SessionKey = self.read_key(SESSION_KEYS)?;
        (key.schema == SESSION_KEY_SCHEMA && key.stamp == *stamp).then_some(key)
    }

    /// Record that the `meta.json` version `stamp` names holds `meta`.
    pub(crate) fn record_session_key(&self, stamp: FileStamp, meta: &RunMeta) {
        self.record_key(
            SESSION_KEYS,
            &SessionKey {
                schema: SESSION_KEY_SCHEMA.into(),
                stamp,
                backend: meta.backend.clone(),
                session_id: meta.session_id.clone(),
            },
        );
    }

    /// The key this run holds in the store's `index`: the JSON target of the
    /// symlink `<index>/<handle>` beside the store's runs, which a scan of the
    /// store reads without touching the run's directory.
    pub(crate) fn read_key<T: serde::de::DeserializeOwned>(&self, index: &str) -> Option<T> {
        let target = fs::read_link(self.key_path(index)?).ok()?;
        serde_json::from_str(target.to_str()?).ok()
    }

    /// Replace this run's key in the store's `index` with `key`. A key that
    /// cannot be written costs only a later read of the files it summarizes.
    pub(crate) fn record_key<T: Serialize>(&self, index: &str, key: &T) {
        let (Some(path), Ok(target)) = (self.key_path(index), serde_json::to_string(key)) else {
            return;
        };
        let temporary = path.with_file_name(format!(
            ".{}.tmp-{}-{}",
            self.handle,
            std::process::id(),
            KEY_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let mut linked = std::os::unix::fs::symlink(&target, &temporary);
        if linked
            .as_ref()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            if let Some(keys) = path.parent() {
                let _ = create_dir_all(keys);
            }
            linked = std::os::unix::fs::symlink(&target, &temporary);
        }
        if linked.is_ok() && fs::rename(&temporary, &path).is_err() {
            let _ = fs::remove_file(&temporary);
        }
    }

    fn key_path(&self, index: &str) -> Option<PathBuf> {
        Some(self.dir.parent()?.parent()?.join(index).join(&self.handle))
    }

    /// Apply one metadata update while preserving concurrent lifecycle fields.
    pub fn modify_meta<F>(&self, update: F) -> Result<RunMeta>
    where
        F: FnOnce(&mut RunMeta),
    {
        let (identified, meta) = self.with_meta_lock(|| {
            let mut meta = self.read_meta()?;
            let before = meta.clone();
            update(&mut meta);
            self.install_meta(&meta)?;
            self.emit_meta_events(&before, &meta);
            Ok((before.session_id != meta.session_id, meta))
        })?;
        self.bind_after_identification(identified, &meta);
        Ok(meta)
    }

    /// Apply one fallible metadata update; nothing is written when it fails.
    pub fn try_modify_meta<F>(&self, update: F) -> Result<RunMeta>
    where
        F: FnOnce(&mut RunMeta) -> Result<()>,
    {
        let (identified, meta) = self.with_meta_lock(|| {
            let mut meta = self.read_meta()?;
            let before = meta.clone();
            update(&mut meta)?;
            self.install_meta(&meta)?;
            self.emit_meta_events(&before, &meta);
            Ok((before.session_id != meta.session_id, meta))
        })?;
        self.bind_after_identification(identified, &meta);
        Ok(meta)
    }

    /// An `executor-identified` change binds an Arc dispatch to its executor.
    /// The ceremony runs after metadata and enclosing cancellation locks are
    /// released, since it spawns `arc` and records its answer through metadata.
    fn bind_after_identification(&self, identified: bool, meta: &RunMeta) {
        if identified
            && meta.session_id.is_some()
            && meta
                .arc
                .as_ref()
                .is_some_and(|arc| arc.dispatch_event_id.is_some())
        {
            crate::arc::bind_identified_executor(self);
        }
    }

    pub(crate) fn defer_arc_bind(&self) -> bool {
        DEFERRED_BINDINGS.with(|state| {
            let mut state = state.borrow_mut();
            if state.cancellation_locks == 0 {
                return false;
            }
            if !state.runs.iter().any(|paths| paths.dir == self.dir) {
                state.runs.push(self.clone());
            }
            true
        })
    }

    fn emit_meta_events(&self, before: &RunMeta, after: &RunMeta) {
        if !self.events.exists() {
            return;
        }
        if before.session_id != after.session_id {
            if let Some(session_id) = &after.session_id {
                crate::events::emit_best_effort(
                    self,
                    "executor-identified",
                    serde_json::json!({"session_id": session_id}),
                );
            }
        }
        if before.first_artifact != after.first_artifact {
            if let Some(artifact) = &after.first_artifact {
                crate::events::emit_best_effort(
                    self,
                    "first-output",
                    serde_json::json!({"artifact_kind": artifact.kind}),
                );
            }
        }
        if before.stall_reason != after.stall_reason {
            if let Some(reason) = &after.stall_reason {
                crate::events::emit_best_effort(
                    self,
                    "stalled",
                    serde_json::json!({"evidence": reason}),
                );
            }
        }
    }

    /// Retain the requested Codex context separately from executor identity.
    pub fn write_codex_thread_request(&self, session_id: &str) -> Result<()> {
        write_json_atomic(
            &self.dir.join("codex-thread-request.json"),
            &serde_json::json!({
                "schema":"agent-delegate-codex-thread-request/1", "session_id":session_id
            }),
        )
    }

    pub(crate) fn read_codex_thread_request(&self) -> Result<Option<String>> {
        let path = self.dir.join("codex-thread-request.json");
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes)?;
        if value["schema"] != "agent-delegate-codex-thread-request/1" {
            bail!("unsupported Codex thread request");
        }
        Ok(Some(
            value["session_id"]
                .as_str()
                .context("Codex thread request has no session id")?
                .into(),
        ))
    }

    pub fn read_meta(&self) -> Result<RunMeta> {
        let bytes = crate::state_file::read(&self.meta)
            .with_context(|| format!("read {}", self.meta.display()))?;
        let meta: RunMetaJson = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse {}", self.meta.display()))?;
        Ok(meta.into())
    }

    /// Write the exit record. The first one also records the run's Arc end.
    pub fn write_exit(&self, exit: &ExitRecord) -> Result<()> {
        let first = self.with_lifecycle_lock(|| {
            let previous = self.read_exit_unchecked()?;
            if let Some(previous) = &previous {
                if self.events.exists() {
                    crate::events::terminal_best_effort(
                        self,
                        previous.kind.as_deref().unwrap_or("exited"),
                        previous,
                    );
                }
            }
            let mut recorded = exit.clone();
            recorded.kind = previous
                .as_ref()
                .and_then(|exit| exit.kind.clone())
                .or(recorded.kind)
                .or(Some("exited".into()));
            write_json_atomic(&self.exit, &recorded)?;
            let first = previous.is_none();
            if self.events.exists() {
                match previous {
                    Some(previous) if previous != recorded => {
                        crate::events::annotated_best_effort(self, &recorded)
                    }
                    Some(_) => {}
                    None => crate::events::terminal_best_effort(
                        self,
                        recorded.kind.as_deref().unwrap_or("exited"),
                        &recorded,
                    ),
                }
            }
            Ok(first.then_some(recorded))
        })?;
        if let Some(exit) = first {
            self.record_arc_end_at_exit(&exit);
        }
        Ok(())
    }

    /// Record the first terminal result and preserve it on repeated cleanup.
    /// The first one also records the run's Arc end.
    pub fn write_exit_once(&self, exit: &ExitRecord) -> Result<ExitRecord> {
        self.write_terminal_once(exit, "exited")
    }

    pub fn write_terminal_once(&self, exit: &ExitRecord, kind: &str) -> Result<ExitRecord> {
        let (recorded, first) = self.with_lifecycle_lock(|| {
            if let Some(existing) = self.read_exit_unchecked()? {
                if self.events.exists() {
                    crate::events::terminal_best_effort(
                        self,
                        existing.kind.as_deref().unwrap_or("exited"),
                        &existing,
                    );
                }
                return Ok((existing, false));
            }
            let mut recorded = exit.clone();
            recorded.kind = Some(kind.into());
            write_json_atomic(&self.exit, &recorded)?;
            if self.events.exists() {
                crate::events::terminal_best_effort(self, kind, &recorded);
            }
            Ok((recorded, true))
        })?;
        if first {
            self.record_arc_end_at_exit(&recorded);
        }
        Ok(recorded)
    }

    /// The run has just exited. Arc's `run end` spawns `arc` and records its
    /// answer through metadata, so it waits for any enclosing cancellation
    /// lock to be released, like a bind.
    fn record_arc_end_at_exit(&self, exit: &ExitRecord) {
        if !self.defer_arc_bind() {
            crate::arc::record_arc_end(self, exit);
        }
    }

    pub fn read_exit(&self) -> Result<Option<ExitRecord>> {
        crate::admission::reconcile_run(self)?;
        let exit = self.read_exit_unchecked()?;
        if exit.is_some() && self.events.exists() {
            crate::events::backfill_best_effort(self);
        }
        Ok(exit)
    }

    /// The exit record as stored. Unlike [`Self::read_exit`], it never
    /// repairs the event log, so reading leaves the run directory untouched.
    pub fn read_exit_stored(&self) -> Result<Option<ExitRecord>> {
        self.read_exit_unchecked()
    }

    pub(crate) fn read_exit_unchecked(&self) -> Result<Option<ExitRecord>> {
        match read_json(&self.exit) {
            Ok(exit) => Ok(Some(exit)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn read_completion_watch(&self) -> Result<Option<CompletionWatch>> {
        match read_json::<serde_json::Value>(&self.completion_watch) {
            Ok(value) => {
                let version = value
                    .get("version")
                    .and_then(serde_json::Value::as_u64)
                    .context("completion watch has no valid version")?;
                if version != u64::from(COMPLETION_WATCH_VERSION) {
                    let kind = if version < u64::from(COMPLETION_WATCH_VERSION) {
                        "stale"
                    } else {
                        "unsupported"
                    };
                    bail!(
                        "{kind} completion watch version {version}; expected {}; records are not migrated",
                        COMPLETION_WATCH_VERSION
                    );
                }
                let watch = serde_json::from_value(value).context("decode completion watch")?;
                Ok(Some(watch))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn write_completion_watch_locked(&self, watch: &CompletionWatch) -> Result<()> {
        if watch.version != COMPLETION_WATCH_VERSION {
            bail!(
                "unsupported completion watch version {}; expected {}",
                watch.version,
                COMPLETION_WATCH_VERSION
            );
        }
        write_json_atomic(&self.completion_watch, watch)
    }

    pub(crate) fn with_watch_lock<T, F>(&self, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let lock_path = self.dir.join(".watch.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open completion watch lock {}", lock_path.display()))?;
        lock_metadata(&lock)?;
        operation()
    }

    pub fn ensure_log(&self) -> Result<()> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .map(|_| ())
            .with_context(|| format!("create log {}", self.log.display()))
    }

    /// Link a run that was rerouted to a fresh run in both metadata records.
    pub fn link_rerouted_runs(original: &RunPaths, rerouted: &RunPaths) -> Result<()> {
        rerouted.modify_meta(|meta| meta.rerouted_from = Some(original.handle.clone()))?;
        original.modify_meta(|meta| meta.rerouted_to = Some(rerouted.handle.clone()))?;
        crate::events::emit_best_effort(
            original,
            "rerouted",
            serde_json::json!({"to": rerouted.handle}),
        );
        Ok(())
    }

    /// Claim the one Arc end ceremony allowed for this run.
    pub fn claim_arc_end(&self) -> Result<bool> {
        self.claim_arc("end")
    }

    /// Claim the one Arc bind ceremony allowed for this run.
    pub fn claim_arc_bind(&self) -> Result<bool> {
        self.claim_arc("bind")
    }

    /// Whether a bind is claimed and has not yet recorded a binding.
    pub(crate) fn arc_bind_in_flight(&self) -> bool {
        self.dir.join(".arc-bind-claimed").exists()
            && self
                .read_meta()
                .ok()
                .and_then(|meta| meta.arc)
                .is_some_and(|arc| arc.bound_session.is_none())
    }

    /// Give back a claimed end ceremony that did not succeed, so the next
    /// observer attempts it again.
    pub fn release_arc_end(&self) {
        self.release_arc("end");
    }

    /// Give back a claimed bind ceremony that did not succeed.
    pub fn release_arc_bind(&self) {
        self.release_arc("bind");
    }

    fn claim_arc(&self, ceremony: &str) -> Result<bool> {
        let claim = self.dir.join(format!(".arc-{ceremony}-claimed"));
        match OpenOptions::new().write(true).create_new(true).open(&claim) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(error)
                .with_context(|| format!("claim Arc {ceremony} ceremony {}", claim.display())),
        }
    }

    fn release_arc(&self, ceremony: &str) {
        let _ = fs::remove_file(self.dir.join(format!(".arc-{ceremony}-claimed")));
    }

    fn with_meta_lock<T, F>(&self, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let lock_path = self.dir.join(".meta.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open metadata lock {}", lock_path.display()))?;
        lock_metadata(&lock)?;
        operation()
    }

    /// Take the run's launch fence, waiting for it. The run's supervisor
    /// holds it from its last check that the run has not ended until it has
    /// recorded the backend child it started, and a process deciding whether
    /// an orphaned launch completed holds it while it decides and, for one
    /// that did not, ends the run: so a launch either records its child or
    /// finds the run ended and starts none.
    pub fn launch_fence(&self) -> Result<File> {
        self.open_launch_fence(libc::LOCK_EX)?
            .context("lock the run's launch fence")
    }

    /// Take the run's launch fence if no one holds it.
    pub fn try_launch_fence(&self) -> Result<Option<File>> {
        self.open_launch_fence(libc::LOCK_EX | libc::LOCK_NB)
    }

    fn open_launch_fence(&self, operation: libc::c_int) -> Result<Option<File>> {
        use std::os::fd::AsRawFd;
        let path = self.dir.join(".launch.lock");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("open launch fence {}", path.display()))?;
        // SAFETY: flock(2) on a descriptor this function owns.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == -1 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(None);
            }
            return Err(error).context("lock the run's launch fence");
        }
        Ok(Some(file))
    }

    fn with_lifecycle_lock<T, F>(&self, operation: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let lock_path = self.dir.join(".lifecycle.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open lifecycle lock {}", lock_path.display()))?;
        lock_metadata(&lock)?;
        operation()
    }
}

const COMPUTER_USE_CONTEXT_BEGIN: &str = "\n\n--- agent-delegate computer-use context ---\n";
const COMPUTER_USE_CONTEXT_END: &str = "--- end agent-delegate computer-use context ---\n";

/// Remove a previously rendered durable context block before the caller's
/// brief is rendered for another round.
pub fn without_computer_use_context(brief: &str) -> String {
    let Some((prefix, _)) = brief.split_once(COMPUTER_USE_CONTEXT_BEGIN) else {
        return brief.to_owned();
    };
    prefix.to_owned()
}

/// Add the minimal durable handoff context without copying live runtime IDs.
pub fn with_computer_use_context(brief: &str, context: &ComputerUseContext) -> Result<String> {
    context.validate()?;
    let base = without_computer_use_context(brief);
    let mut rendered = base.trim_end().to_owned();
    rendered.push_str(COMPUTER_USE_CONTEXT_BEGIN);
    rendered.push_str(&context.render_brief());
    rendered.push_str(COMPUTER_USE_CONTEXT_END);
    Ok(format!("{rendered}\n"))
}

/// Format the stable portion of a run handle.
pub fn format_handle(label: &str, timestamp: DateTime<Utc>, nonce: u16) -> Result<String> {
    let label = sanitize_label(label)?;
    Ok(format!(
        "{}-{}-{:04x}",
        label,
        timestamp.format("%Y%m%dT%H%M%SZ"),
        nonce
    ))
}

pub fn sanitize_label(label: &str) -> Result<String> {
    let mut result = String::with_capacity(label.len());
    for character in label.chars() {
        if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
            result.push(character);
        } else {
            result.push('-');
        }
    }
    let result = result.trim_matches('-').to_owned();
    if result.is_empty() || result == "." || result == ".." {
        bail!("label must contain a filesystem-safe name")
    }
    Ok(result)
}

pub fn validate_handle(handle: &str) -> Result<()> {
    if handle.is_empty()
        || handle == "."
        || handle == ".."
        || handle.chars().any(|character| {
            !(character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.'))
        })
    {
        bail!("invalid run handle {handle:?}")
    }
    Ok(())
}

pub(crate) fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    install_json(path, value).map(|_| ())
}

/// Replace `path` with `value` by rename, and return the inode installed.
fn install_json<T: Serialize>(path: &Path, value: &T) -> Result<u64> {
    use std::os::unix::fs::MetadataExt;
    let temporary = path.with_file_name(format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("json"),
        std::process::id()
    ));
    let result = (|| -> Result<u64> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .with_context(|| format!("create temporary file {}", temporary.display()))?;
        let inode = file
            .metadata()
            .with_context(|| format!("inspect temporary file {}", temporary.display()))?
            .ino();
        let bytes = serde_json::to_vec_pretty(value).context("serialize run record")?;
        file.write_all(&bytes)
            .with_context(|| format!("write temporary file {}", temporary.display()))?;
        file.write_all(b"\n")
            .with_context(|| format!("finish temporary file {}", temporary.display()))?;
        file.sync_all()
            .with_context(|| format!("sync temporary file {}", temporary.display()))?;
        fs::rename(&temporary, path).with_context(|| format!("install {}", path.display()))?;
        Ok(inode)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    let bytes =
        crate::state_file::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

fn is_not_found(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
        .any(|cause| cause.kind() == std::io::ErrorKind::NotFound)
}

fn lock_metadata(file: &File) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;

        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if result == -1 {
            return Err(std::io::Error::last_os_error()).context("lock run metadata");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = file;
    }
    Ok(())
}

fn absolute_path(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(&path))
            .unwrap_or(path)
    }
}

fn is_tmp_path(path: &Path) -> bool {
    path == Path::new("/tmp") || path.starts_with("/tmp/")
}

fn handle_nonce() -> u16 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    let counter = HANDLE_COUNTER.fetch_add(1, Ordering::Relaxed) as u128;
    let pid = std::process::id() as u128;
    let mixed = nanos ^ (counter.wrapping_mul(0x9e3779b97f4a7c15)) ^ (pid << 17);
    (mixed ^ (mixed >> 32) ^ (mixed >> 64) ^ (mixed >> 96)) as u16
}

pub fn deadline_from(start: DateTime<Utc>, timeout_secs: u64) -> DateTime<Utc> {
    let seconds = timeout_secs.min(i64::MAX as u64) as i64;
    start + Duration::seconds(seconds)
}

/// Select the default first-artifact deadline for a backend name.
pub fn default_first_output_timeout(backend: &str) -> u64 {
    match backend {
        "claude" => CLAUDE_FIRST_OUTPUT_TIMEOUT,
        "codex" => CODEX_FIRST_OUTPUT_TIMEOUT,
        "pi" => PI_FIRST_OUTPUT_TIMEOUT,
        "opencode" => OPENCODE_FIRST_OUTPUT_TIMEOUT,
        "antigravity" => ANTIGRAVITY_FIRST_OUTPUT_TIMEOUT,
        _ => DEFAULT_FIRST_OUTPUT_TIMEOUT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Route;
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn test_root() -> PathBuf {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/store-tests-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn route() -> Route {
        Route {
            validated: Default::default(),
            author: None,
            review: None,
            selection_kind: crate::SelectionKind::Resolved,
            backend: "pi".to_owned(),
            effort: "low".to_owned(),
            model: "example-model-1".to_owned(),
            profile: "extract".to_owned(),
            provider: "openai-codex".to_owned(),
            route_version: "route-v".to_owned(),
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
        }
    }

    #[test]
    fn handles_are_utc_sortable_and_four_hex_digits() {
        let timestamp = DateTime::parse_from_rfc3339("2026-08-29T00:45:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            format_handle("agent-delegate", timestamp, 0x9f3a).unwrap(),
            "agent-delegate-20260829T004500Z-9f3a"
        );
    }

    #[test]
    fn first_artifact_deadline_defaults_are_selected_per_backend() {
        assert_eq!(default_first_output_timeout("claude"), 90);
        assert_eq!(default_first_output_timeout("codex"), 90);
        assert_eq!(default_first_output_timeout("pi"), 90);
        assert_eq!(default_first_output_timeout("opencode"), 90);
        assert_eq!(default_first_output_timeout("antigravity"), 90);
        assert_eq!(
            default_first_output_timeout("unknown"),
            DEFAULT_FIRST_OUTPUT_TIMEOUT
        );
    }

    #[test]
    fn store_creates_the_documented_layout() {
        let root = test_root();
        let store = RunStore::new(&root);
        let paths = store.create_run(None, "pi").unwrap();

        assert_eq!(paths.dir.parent(), Some(store.runs_dir().as_path()));
        assert!(paths.dir.is_dir());
        assert!(paths.log.is_file());
        assert_eq!(paths.meta.file_name().unwrap(), "meta.json");
        assert_eq!(paths.brief.file_name().unwrap(), "brief");
        assert_eq!(paths.context.file_name().unwrap(), "context.json");
        assert_eq!(paths.follow_up.file_name().unwrap(), "follow-up.json");
        assert_eq!(paths.queue.file_name().unwrap(), "queue.json");
        assert_eq!(paths.exit.file_name().unwrap(), "exit");
        assert_eq!(paths.completion_watch.file_name().unwrap(), "watch.json");

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn metadata_round_trips_all_reproduction_fields() {
        let root = test_root();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("round-trip"), "pi").unwrap();
        let start_timestamp = Utc::now();
        let meta = RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
            route: route(),
            backend: "pi".to_owned(),
            mode: RunMode::Resume,
            program: "pi".to_owned(),
            argv: vec!["-p".to_owned(), "brief".to_owned()],
            cwd: PathBuf::from("/repo"),
            repo: PathBuf::from("/repo"),
            brief_path: paths.brief.clone(),
            brief_source: "brief.md".to_owned(),
            label: "round-trip".to_owned(),
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: Some("session".to_owned()),
            child_pid: Some(42),
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp,
            first_output_deadline: deadline_from(start_timestamp, 60),
            first_output_timeout_secs: 60,
            stall_after_secs: crate::activity::DEFAULT_STALL_AFTER,
            first_artifact: None,
            parent_handle: Some("parent-20260829T004500Z-0001".to_owned()),
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            arc: None,
            lifecycle: None,
            hosted: None,
        };
        paths.write_meta(&meta).unwrap();
        assert_eq!(paths.read_meta().unwrap(), meta);

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rerouted_metadata_links_both_directions() {
        let root = test_root();
        let store = RunStore::new(&root);
        let original = store.create_run(Some("original"), "pi").unwrap();
        let rerouted = store.create_run(Some("rerouted"), "pi").unwrap();
        let start_timestamp = Utc::now();
        let meta = RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
            route: route(),
            backend: "pi".to_owned(),
            mode: RunMode::Run,
            program: "pi".to_owned(),
            argv: vec!["-p".to_owned()],
            cwd: PathBuf::from("/repo"),
            repo: PathBuf::from("/repo"),
            brief_path: original.brief.clone(),
            brief_source: "brief.md".to_owned(),
            label: "original".to_owned(),
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: None,
            child_pid: None,
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp,
            first_output_deadline: deadline_from(start_timestamp, 90),
            first_output_timeout_secs: 90,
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
        };
        original.write_meta(&meta).unwrap();
        rerouted
            .write_meta(&RunMeta {
                claude_bash_timeouts: None,
                read_only: None,
                codex_daemon: None,
                memory: None,
                brief_path: rerouted.brief.clone(),
                label: "rerouted".to_owned(),
                ..meta
            })
            .unwrap();

        RunPaths::link_rerouted_runs(&original, &rerouted).unwrap();

        assert_eq!(
            original.read_meta().unwrap().rerouted_to,
            Some(rerouted.handle.clone())
        );
        assert_eq!(
            rerouted.read_meta().unwrap().rerouted_from,
            Some(original.handle.clone())
        );

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn arc_end_claim_is_at_most_once() {
        let root = test_root();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("arc"), "codex").unwrap();

        assert!(paths.claim_arc_end().unwrap());
        assert!(!paths.claim_arc_end().unwrap());
        assert!(paths.dir.join(".arc-end-claimed").is_file());

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn terminal_exit_record_is_preserved_on_repeated_cleanup() {
        let root = test_root();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("once"), "pi").unwrap();
        let first = ExitRecord {
            kind: Some("exited".into()),
            signal: None,
            status: 137,
            end_timestamp: Utc::now(),
            reason: Some("task-timeout: round deadline elapsed".to_owned()),
        };
        let second = ExitRecord {
            kind: None,
            signal: None,
            status: 1,
            end_timestamp: Utc::now(),
            reason: Some("model-failure: status 1".to_owned()),
        };
        assert_eq!(paths.write_exit_once(&first).unwrap(), first);
        assert_eq!(paths.write_exit_once(&second).unwrap(), first);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn plain_brief_is_the_only_context_and_has_a_compact_identity() {
        let brief = "Operator intent: adjust the queue\nCurrent container: player\nPermitted targets: current queue\n";
        let context = ComputerUseContext::from_brief(brief);
        let prompt = with_computer_use_context(brief, &context).unwrap();
        assert_eq!(prompt.matches(brief).count(), 1);
        assert!(!context.operator_intent.contains('\n'));
        assert!(!context.task_id.contains('\n'));
        assert!(prompt.contains("the only task context"));
        assert!(prompt.contains("Permitted targets: see supplied brief"));
        assert!(prompt.contains("Current container: see supplied brief"));
        assert_eq!(context, ComputerUseContext::from_brief(brief));
        let changed = ComputerUseContext::from_brief("adjust another queue");
        assert!(!context.can_reuse_completed_prefix(&changed));
    }

    #[test]
    fn computer_use_context_reuses_only_evidence_backed_identity() {
        let root = test_root();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("context"), "pi").unwrap();
        let context = ComputerUseContext {
            version: COMPUTER_USE_CONTEXT_VERSION,
            operator_intent: "finish the current queue".to_owned(),
            lead_resolved_assumptions: vec!["queue is visible".to_owned()],
            current_scope: ComputerUseScope {
                container: "current queue".to_owned(),
                application: Some("music".to_owned()),
                window: Some("player".to_owned()),
                pane: Some("queue".to_owned()),
                document: None,
            },
            permitted_targets: vec!["form".to_owned()],
            permitted_effects: vec!["fill".to_owned()],
            task_id: "queue-task".to_owned(),
            task_version: 2,
            attempt: 1,
            verified_completed_prefix: vec![VerifiedCompletedEffect {
                description: "form opened".to_owned(),
                evidence: "receipt:opened".to_owned(),
                resource_identity: Some("form".to_owned()),
            }],
            pending_exceptions: Vec::new(),
            requested_postconditions: vec!["saved".to_owned()],
            resource_references: vec![ComputerUseResourceReference {
                kind: "document".to_owned(),
                identity: "form".to_owned(),
                revision: None,
            }],
            omitted_assumptions: vec!["frame is rebound".to_owned()],
        };
        paths.write_context(&context).unwrap();
        assert_eq!(paths.read_context().unwrap(), Some(context.clone()));

        let same = context.for_follow_up(&context, false);
        assert_eq!(
            same.verified_completed_prefix,
            context.verified_completed_prefix
        );
        assert_eq!(same.attempt, 2);

        let mut changed = context.clone();
        changed.operator_intent = "search the global catalog".to_owned();
        changed.task_id = "catalog-task".to_owned();
        let changed = context.for_follow_up(&changed, true);
        assert!(changed.verified_completed_prefix.is_empty());
        assert!(changed
            .pending_exceptions
            .iter()
            .any(|exception| exception.code == "completed-prefix-invalidated"));
        assert!(changed
            .pending_exceptions
            .iter()
            .any(|exception| exception.code == "uncertain-in-flight-effects"));

        let rendered = with_computer_use_context("task brief\n", &context).unwrap();
        assert!(rendered.contains("current queue"));
        assert!(rendered.contains("Fresh CU lease, frame and playground identifiers"));
        assert!(!rendered.contains("fake-cu"));
        assert_eq!(without_computer_use_context(&rendered), "task brief");

        fs::remove_dir_all(root).unwrap();
    }
}
