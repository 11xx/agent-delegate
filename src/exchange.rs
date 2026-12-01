//! Backend recording discovery, run-boundary capture and session accounting.
//!
//! Conversation items are read by [`crate::timeline`]. Boundary capture keeps
//! native recording coordinates; terminal safety and wrapping are shared by
//! the command-line and dashboard renderers.

use std::path::{Path, PathBuf};

use agent_tapes_core::backend::{self, Backend};
use agent_tapes_core::model::{AccountingBasis, Transcript};
use agent_tapes_core::span::SpanBounds;
use agent_tapes_core::ResolveError;
use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

fn safe_session_component(session_id: &str) -> bool {
    !session_id.is_empty()
        && session_id != "."
        && session_id != ".."
        && !session_id.contains('/')
        && !session_id.contains('\\')
        && !session_id.contains('\0')
}

/// Candidate standalone `agy` transcript paths for `session_id`:
/// `$GEMINI_HOME/antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl`
/// first when `GEMINI_HOME` is not bound to an isolated ACP profile, then
/// `$HOME/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl`.
pub(crate) fn antigravity_standalone_candidates(session_id: &str) -> Vec<PathBuf> {
    antigravity_standalone_candidates_with(session_id, |key| std::env::var_os(key))
}

fn antigravity_standalone_candidates_with(
    session_id: &str,
    var: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<PathBuf> {
    if !safe_session_component(session_id) {
        return Vec::new();
    }
    let non_empty = |key: &str| var(key).filter(|v| !v.is_empty()).map(PathBuf::from);
    let suffix = Path::new("antigravity-cli")
        .join("brain")
        .join(session_id)
        .join(".system_generated/logs/transcript_full.jsonl");
    let mut candidates = Vec::new();
    if let Some(gemini_home) = non_empty("GEMINI_HOME") {
        let force_file_storage = non_empty("AGY_ACP_FORCE_FILE_STORAGE").is_some();
        let foreign_app_data = non_empty("ANTIGRAVITY_APP_DATA_DIR")
            .as_deref()
            .is_some_and(|dir| dir != gemini_home.join("antigravity-cli"));
        if !force_file_storage && !foreign_app_data {
            candidates.push(gemini_home.join(&suffix));
        }
    }
    if let Some(home) = non_empty("HOME") {
        let default_path = home.join(".gemini").join(&suffix);
        if !candidates.contains(&default_path) {
            candidates.push(default_path);
        }
    }
    candidates
}

/// Locate a standalone `agy` transcript file under `$GEMINI_HOME` or `$HOME/.gemini`.
pub(crate) fn locate_antigravity_standalone_transcript(session_id: &str) -> Option<PathBuf> {
    antigravity_standalone_candidates(session_id)
        .into_iter()
        .find(|path| path.is_file())
}

/// Locate a standalone `agy` transcript under an explicit root directory.
pub(crate) fn locate_antigravity_rooted_transcript(
    root: &Path,
    session_id: &str,
) -> Option<PathBuf> {
    if !safe_session_component(session_id) {
        return None;
    }
    let rel = Path::new("brain")
        .join(session_id)
        .join(".system_generated/logs/transcript_full.jsonl");
    [root.join("antigravity-cli").join(&rel), root.join(&rel)]
        .into_iter()
        .find(|path| path.is_file())
}

fn antigravity_transcript_for_locator(session_id: &str, locator: PathBuf) -> Option<PathBuf> {
    if locator.extension().is_some_and(|ext| ext == "jsonl") && locator.is_file() {
        return Some(locator);
    }
    let acp = locator.parent().and_then(Path::parent)?;
    let transcript = acp
        .join("brain")
        .join(session_id)
        .join(".system_generated/logs/transcript_full.jsonl");
    transcript.is_file().then_some(transcript)
}

fn antigravity_session_shared(paths: &crate::RunPaths, canonical: &str) -> Result<bool> {
    for candidate in store_of(paths)?.list_paths()? {
        if candidate.handle == paths.handle {
            continue;
        }
        let other = match candidate.read_meta() {
            Ok(other) => other,
            Err(_) if candidate.meta.exists() => return Ok(true),
            Err(_) => continue,
        };
        if other.backend == "antigravity"
            && other
                .session_id
                .as_deref()
                .is_some_and(|id| canonical.starts_with(id) || id.starts_with(canonical))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs found sharing one session, and what kept the scan from being complete.
#[derive(Default)]
struct PeerScan {
    runs: Vec<(crate::RunPaths, crate::RunMeta)>,
    unknown: Option<anyhow::Error>,
}

/// The session stores an exchange is read from.
pub struct Stores {
    backends: Vec<Box<dyn Backend>>,
    native_stores: Vec<agent_tapes_discovery::NativeStore>,
    opened: Opened,
}

/// What a `Stores` was opened from, so it can be opened again.
enum Opened {
    Env,
    Rooted(String, PathBuf),
    #[cfg(test)]
    Given,
}

impl Stores {
    /// Every harness store tapes discovers from the environment.
    pub fn from_env() -> Self {
        Self {
            backends: backend::backends(),
            native_stores: agent_tapes_discovery::Discovery::from_env()
                .stores()
                .to_vec(),
            opened: Opened::Env,
        }
    }

    /// One file-backed store: Claude's `projects` directory, the `sessions`
    /// directory of Codex or Pi, or Antigravity's T3 home or standalone CLI
    /// root.
    pub fn rooted(harness: &str, root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let opened = Opened::Rooted(harness.to_owned(), root.clone());
        let native_store = match harness {
            "antigravity" => {
                if root.join("antigravity-cli/conversations").is_dir()
                    || root.join("antigravity-cli/brain").is_dir()
                {
                    agent_tapes_discovery::NativeStore::antigravity_cli(
                        root.join("antigravity-cli"),
                    )
                } else if root.join("conversations").is_dir() || root.join("brain").is_dir() {
                    agent_tapes_discovery::NativeStore::antigravity_cli(&root)
                } else {
                    agent_tapes_discovery::NativeStore::antigravity(&root)
                }
            }
            "claude" => agent_tapes_discovery::NativeStore::claude(&root),
            "codex" => agent_tapes_discovery::NativeStore::codex(&root),
            "pi" => agent_tapes_discovery::NativeStore::pi(&root),
            other => bail!("{other} has no file-backed session store"),
        };
        let backends: Vec<Box<dyn Backend>> = match harness {
            "antigravity" => {
                backend::backends_from_stores([native_store.clone()], backend::DEFAULT_READ_BYTES)?
            }
            "claude" => vec![Box::new(backend::claude::ClaudeBackend::new(root))],
            "codex" => vec![Box::new(backend::codex::CodexBackend::new(root))],
            "pi" => vec![Box::new(backend::pi::PiBackend::new(root))],
            other => bail!("{other} has no file-backed session store"),
        };
        Ok(Self {
            backends,
            native_stores: vec![native_store],
            opened,
        })
    }

    /// Open the same stores again. A reader keeps the store listing it first
    /// walked, so a caller that polls reopens before each read to see
    /// recordings written since.
    pub fn reopen(&mut self) {
        let reopened = match &self.opened {
            Opened::Env => Self::from_env(),
            Opened::Rooted(harness, root) => match Self::rooted(harness, root.clone()) {
                Ok(stores) => stores,
                Err(_) => return,
            },
            #[cfg(test)]
            Opened::Given => return,
        };
        *self = reopened;
    }

    /// The selected recording's file, resolved by the same store as reads.
    pub fn session_file(&self, harness: &str, session: &str) -> Option<PathBuf> {
        if harness == "opencode" {
            return None;
        }
        let (_, path) = self.boundary_session(harness, session).ok()?;
        let path = path?;
        path.is_file().then_some(path)
    }

    // Boundary locations need identity and a locator, not normalized turns.
    pub(crate) fn boundary_session(
        &self,
        harness: &str,
        query: &str,
    ) -> Result<(String, Option<PathBuf>), ResolveError> {
        if harness == "antigravity" {
            let standalone = match &self.opened {
                Opened::Env => locate_antigravity_standalone_transcript(query),
                Opened::Rooted(_, root) => locate_antigravity_rooted_transcript(root, query),
                #[cfg(test)]
                Opened::Given => None,
            };
            if let Some(path) = standalone {
                return Ok((query.to_owned(), Some(path)));
            }
        }
        if self.native_stores.is_empty() {
            let session = self.resolve_session(harness, query)?.session;
            let locator = session
                .source
                .location
                .map(|location| PathBuf::from(location.locator));
            let locator = if harness == "antigravity" {
                locator.and_then(|path| antigravity_transcript_for_locator(&session.id, path))
            } else {
                locator
            };
            return Ok((session.id, locator));
        }
        let discovery = agent_tapes_discovery::Discovery::new(
            self.native_stores
                .iter()
                .filter(|store| store.harness().as_str() == harness)
                .cloned(),
        );
        let session = discovery.resolve(query)?;
        let id = session.id().to_owned();
        let locator = session.locator().map(PathBuf::from);
        let locator = if harness == "antigravity" {
            locator.and_then(|path| antigravity_transcript_for_locator(&id, path))
        } else {
            locator
        };
        Ok((id, locator))
    }

    /// The native stores of `harness` these stores read, as discovery names
    /// them.
    pub(crate) fn native_stores(&self, harness: &str) -> Vec<agent_tapes_discovery::NativeStore> {
        self.native_stores
            .iter()
            .filter(|store| store.harness().as_str() == harness)
            .cloned()
            .collect()
    }

    /// The recording of a run without a usable boundary, and whether another
    /// run may share it: one whose session is the same or whose own session
    /// cannot be established.
    pub(crate) fn unbounded_session(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
    ) -> Result<(PathBuf, bool)> {
        if meta.backend == "antigravity" {
            let id = meta.session_id.as_deref().ok_or(NoExchangeRecorded)?;
            if let Ok((canonical, Some(path))) = self.boundary_session("antigravity", id) {
                if path.is_file() {
                    let shared = antigravity_session_shared(paths, &canonical)?;
                    return Ok((path, shared));
                }
            }
        }
        let located = locate_run_session(self.run_backends(meta)?, meta)?;
        let path = located
            .session
            .source
            .location
            .as_ref()
            .map(|location| PathBuf::from(&location.locator))
            .ok_or_else(|| anyhow!("the run's session has no recording file"))?;
        let scan = self.session_peers(paths, meta, &located)?;
        Ok((path, !scan.runs.is_empty() || scan.unknown.is_some()))
    }

    /// The accounting bases tapes' readers of `harness` can attach to a
    /// figure, or none when no installed reader declares any.
    pub fn accounting_bases(&self, harness: &str) -> Vec<AccountingBasis> {
        let mut bases = Vec::new();
        for basis in self
            .harness_backends(harness)
            .iter()
            .flat_map(|backend| backend.accounting_bases())
        {
            if !bases.contains(basis) {
                bases.push(*basis);
            }
        }
        bases
    }

    fn harness_backends(&self, harness: &str) -> &[Box<dyn Backend>] {
        let start = self
            .backends
            .iter()
            .position(|backend| backend.harness() == harness);
        start.map_or(&self.backends[0..0], |start| {
            let count = self.backends[start..]
                .iter()
                .take_while(|backend| backend.harness() == harness)
                .count();
            &self.backends[start..start + count]
        })
    }

    fn resolve_session(
        &self,
        harness: &str,
        query: &str,
    ) -> std::result::Result<agent_tapes_core::ResolvedSession, agent_tapes_core::ResolveError>
    {
        agent_tapes_core::resolve_session(self.harness_backends(harness), query)
    }

    /// The stores of `meta`'s harness, which must exist to read its runs.
    fn run_backends(&self, meta: &crate::RunMeta) -> Result<&[Box<dyn Backend>]> {
        let backends = self.harness_backends(&meta.backend);
        anyhow::ensure!(
            !backends.is_empty(),
            "no {} session store is available",
            meta.backend
        );
        Ok(backends)
    }

    /// Whether the run `other` recorded into `located`'s session. Both
    /// identities resolve through the same lookup, so an abbreviated and a
    /// full session id of one recording compare equal. A peer whose identity
    /// cannot be established is an error, never a different session.
    ///
    /// Discovery answers an id with the session of exactly that id or with
    /// one whose id begins with it, so only a peer whose recorded id
    /// abbreviates this session's id can share it. The canonical id the
    /// peer's boundary captured at its start settles most of those; the rest
    /// resolve through the stores.
    fn shares_session(
        &self,
        located: &Located,
        peer: &crate::RunPaths,
        other: &crate::RunMeta,
    ) -> Result<bool> {
        let ours = located.session.id.as_str();
        let Some(id) = other
            .session_id
            .as_deref()
            .filter(|id| ours.starts_with(id))
        else {
            return Ok(false);
        };
        if id == ours {
            return Ok(true);
        }
        if let Some(captured) = peer_boundary(peer, other)
            .ok()
            .flatten()
            .and_then(|boundary| boundary.session_id)
        {
            if captured == ours {
                return Ok(true);
            }
            if !ours.starts_with(&captured) {
                return Ok(false);
            }
        }
        match locate_run_session(self.harness_backends(&other.backend), other) {
            Ok(peer) => Ok(peer.session.id == located.session.id
                || peer
                    .session
                    .locator()
                    .is_some_and(|locator| located.session.locator() == Some(locator))),
            Err(error) if is_unrecorded(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Other runs sharing the canonical session, and failures to establish
    /// a peer's identity. Session keys rule out unrelated runs without opening
    /// their metadata; an unresolved peer makes sharing conservative.
    fn session_peers(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
        located: &Located,
    ) -> Result<PeerScan> {
        let mut scan = PeerScan::default();
        for candidate in store_of(paths)?.list_paths()? {
            if candidate.handle == paths.handle {
                continue;
            }
            let stamp = match std::fs::metadata(&candidate.meta) {
                Ok(metadata) => Some(crate::store::FileStamp::of(&metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => None,
            };
            if let Some(stamp) = stamp {
                if let Some(key) = candidate.session_key(&stamp) {
                    let ours = located.session.id.as_str();
                    if key.backend != meta.backend
                        || !key.session_id.is_some_and(|id| ours.starts_with(&id))
                    {
                        continue;
                    }
                }
            }
            let other = match candidate.read_meta() {
                Ok(other) => {
                    if let Some(stamp) = stamp {
                        candidate.record_session_key(stamp, &other);
                    }
                    other
                }
                Err(error) => {
                    scan.unknown.get_or_insert(
                        error.context(format!("run {} metadata is unreadable", candidate.handle)),
                    );
                    continue;
                }
            };
            let sharing = if other.backend == meta.backend {
                self.shares_session(located, &candidate, &other)
            } else {
                Ok(false)
            };
            match sharing {
                Ok(shares) => {
                    if shares {
                        scan.runs.push((candidate, other));
                    }
                }
                Err(error) => {
                    scan.unknown.get_or_insert(error.context(format!(
                        "cannot tell whether run {} shares this session",
                        candidate.handle
                    )));
                }
            }
        }
        Ok(scan)
    }

    /// One run's backend session read whole into tapes' usage view. The view
    /// is the session's measurement, whichever runs executed in it; `spans`,
    /// when any are given, divide the same read into tapes' span figures. The
    /// run's recorded session ID is canonical, so lookup is exact and never
    /// scans a store for a prefix.
    pub fn run_usage(&self, meta: &crate::RunMeta, spans: &[SpanBounds]) -> Result<SessionRead> {
        let backends = self.harness_backends(&meta.backend);
        anyhow::ensure!(
            !backends.is_empty(),
            "no {} session store is available",
            meta.backend
        );
        let id = meta.session_id.as_deref().ok_or(NoExchangeRecorded)?;
        let mut failure = None;
        for backend in backends {
            match backend.locate(id) {
                Ok(Some(session)) if session.id == id => {
                    match whole_usage(backend.as_ref(), &session, spans) {
                        Ok(view) => return Ok(view),
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if meta.backend == "claude" {
            if let crate::status::SessionFileObservation::Found { path, .. } =
                crate::status::locate_session_file(meta)
            {
                if let (Some(root), Some(canonical)) = (
                    path.parent().and_then(std::path::Path::parent),
                    path.file_stem().and_then(|name| name.to_str()),
                ) {
                    let backend = backend::claude::ClaudeBackend::new(root);
                    match backend.locate(canonical) {
                        Ok(Some(session)) => match whole_usage(&backend, &session, spans) {
                            Ok(view) => return Ok(view),
                            Err(error) => {
                                failure.get_or_insert(error);
                            }
                        },
                        Ok(None) => {}
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }
            }
        }
        Err(failure.unwrap_or_else(|| NoExchangeRecorded.into()))
    }
}

// A one-recording store lets tapes validate and normalize a discovered locator
// through its native backend without inspecting other candidate transcripts.
fn read_selected_recording(
    paths: &crate::RunPaths,
    harness: &str,
    id: &str,
    path: &std::path::Path,
    inherited: bool,
) -> Result<Option<Transcript>> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = paths.dir.join(format!(
        ".exchange-selection-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&root)?;
    let scratch = SelectedRecordingStore(root);
    let project = scratch.0.join("project");
    std::fs::create_dir(&project)?;
    let name = path
        .file_name()
        .ok_or_else(|| anyhow!("recording has no filename"))?;
    std::os::unix::fs::symlink(std::fs::canonicalize(path)?, project.join(name))?;
    let stores = Stores::rooted(harness, &scratch.0)?;
    let backend = &stores.backends[0];
    let mut query = backend::Query::unscoped(1);
    query.ceiling = 1;
    let mut listing = backend.list(&query)?;
    anyhow::ensure!(
        listing.unavailable.is_empty(),
        "{}",
        listing.unavailable.join("; ")
    );
    let session = listing
        .sessions
        .pop()
        .ok_or_else(|| anyhow!("selected recording has no session"))?;
    anyhow::ensure!(
        session.id == id,
        "selected recording identity changed during capture"
    );
    // The normalized session owns the scratch locator until this read finishes.
    inherited
        .then(|| backend.transcript(&session, 1))
        .transpose()
}

struct SelectedRecordingStore(PathBuf);
impl Drop for SelectedRecordingStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Plain absence wording shared by terminal and native task surfaces.
pub const NO_EXCHANGE_RECORDED: &str = "no exchange recorded for this run yet";

#[derive(Debug)]
struct NoExchangeRecorded;
impl std::fmt::Display for NoExchangeRecorded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(NO_EXCHANGE_RECORDED)
    }
}
impl std::error::Error for NoExchangeRecorded {}

pub fn is_unrecorded(error: &anyhow::Error) -> bool {
    error.downcast_ref::<NoExchangeRecorded>().is_some()
}

#[derive(Debug)]
struct ExecutorMismatch;
impl std::fmt::Display for ExecutorMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Codex boundary belongs to another executor")
    }
}
impl std::error::Error for ExecutorMismatch {}

/// The boundary a run's files hold belongs to another executor's turn.
pub(crate) fn is_executor_mismatch(error: &anyhow::Error) -> bool {
    error.downcast_ref::<ExecutorMismatch>().is_some()
}

/// A session's usage and, when spans were asked for, the same read divided
/// into them. A span read that fails leaves the session's figure standing.
pub struct SessionRead {
    pub view: agent_tapes_core::usage::UsageView,
    pub spans: Option<Result<agent_tapes_core::usage::SpanUsage>>,
    /// The session as the read normalized it, with what its recording and
    /// its store say about history it shares with other sessions.
    pub recording: agent_tapes_core::model::Session,
}

/// One session's recording read whole: turns fold as they stream and the
/// counters fold from every record up to the length the read observed. Span
/// figures replay that same read, so they and the session describe one
/// recording.
fn whole_usage(
    backend: &dyn Backend,
    session: &agent_tapes_core::model::Session,
    spans: &[SpanBounds],
) -> Result<SessionRead> {
    let mut turns = agent_tapes_core::usage::TurnTally::default();
    let read = backend.stream_transcript(session, None, &mut |turn| {
        turns.add(&turn);
        Ok(())
    })?;
    let mut whole = backend.stream_session(session, &read)?;
    let divided = (!spans.is_empty()).then(|| {
        backend
            .stream_spans(session, &read, spans)
            .map(|figures| agent_tapes_core::usage::spans(&figures, &turns, &read))
    });
    // A failed store read leaves the recording's own evidence, as a tapes
    // listing does.
    if let Ok(Some(declared)) = backend
        .declared_origins(&[&whole])
        .map(|mut declared| declared.pop())
    {
        declare_origins(&mut whole, declared);
    }
    Ok(SessionRead {
        view: agent_tapes_core::usage::streamed(&whole, turns, &read),
        spans: divided,
        recording: whole,
    })
}

/// Add the fork origins and parents a store declares outside the recording
/// to the session's copy evidence, each marked copied where the session holds
/// a copy of its history.
fn declare_origins(
    session: &mut agent_tapes_core::model::Session,
    declared: Vec<agent_tapes_core::overlap::DeclaredOrigin>,
) {
    if declared.is_empty() {
        return;
    }
    let evidence = session
        .usage_detail
        .get_or_insert_with(Default::default)
        .copy_evidence
        .get_or_insert_with(Default::default);
    for origin in declared {
        if origin.copied && !evidence.copied_origins.contains(&origin.id) {
            evidence.copied_origins.push(origin.id.clone());
        }
        if !evidence.origins.contains(&origin.id) {
            evidence.origins.push(origin.id);
        }
    }
}

struct Located {
    session: agent_tapes_core::model::Session,
}

/// A run's native recording remains readable across observer store overrides.
/// Only genuine absence falls through to the run's own recording; every other
/// resolver failure is the caller's error.
fn locate_run_session(backends: &[Box<dyn Backend>], meta: &crate::RunMeta) -> Result<Located> {
    let id = meta.session_id.as_deref().ok_or(NoExchangeRecorded)?;
    let truncated = match agent_tapes_core::resolve_session(backends, id) {
        Ok(resolved) => {
            return Ok(Located {
                session: resolved.session,
            })
        }
        Err(ResolveError::NotFound { truncated, .. }) => truncated,
        Err(error) => return Err(error.into()),
    };
    if meta.backend == "claude" {
        match crate::status::locate_session_file(meta) {
            crate::status::SessionFileObservation::Found { path, .. } => {
                let root = path
                    .parent()
                    .and_then(std::path::Path::parent)
                    .ok_or_else(|| anyhow!("recording {} has no store root", path.display()))?;
                let canonical = path
                    .file_stem()
                    .and_then(|name| name.to_str())
                    .ok_or_else(|| anyhow!("recording {} has no session id", path.display()))?;
                if let Some(session) =
                    backend::claude::ClaudeBackend::new(root).locate(canonical)?
                {
                    return Ok(Located { session });
                }
            }
            crate::status::SessionFileObservation::Unavailable { detail } => {
                bail!("session {id} could not be looked up: {detail}")
            }
            crate::status::SessionFileObservation::Missing { .. }
            | crate::status::SessionFileObservation::NotApplicable => {}
        }
    }
    if truncated {
        bail!("session {id} was not found, but candidate coverage is incomplete");
    }
    Err(NoExchangeRecorded.into())
}

/// The start position is captured before the backend receives its brief.
/// A fork can relocate inherited records, so its last inherited record id
/// complements the byte position in the parent recording.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunBoundary {
    pub(crate) schema: String,
    pub(crate) backend: String,
    pub(crate) session_id: Option<String>,
    pub(crate) path: Option<PathBuf>,
    pub(crate) offset: u64,
    #[serde(default)]
    pub(crate) after_record: Option<String>,
    #[serde(default)]
    pub(crate) record_mode: bool,
    #[serde(default)]
    pub(crate) end_record: Option<String>,
    #[serde(default)]
    pub(crate) started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) unavailable: Option<String>,
    #[serde(default)]
    pub(crate) turn_id: Option<String>,
    #[serde(default)]
    pub(crate) end: Option<u64>,
    #[serde(default)]
    pub(crate) end_path: Option<PathBuf>,
    #[serde(default)]
    pub(crate) ended_at: Option<DateTime<Utc>>,
}

const BOUNDARY_SCHEMA: &str = "agent-delegate-exchange-boundary/1";
const RECORDING_BYTES: u64 = 4 * 1024 * 1024;
const RECORD_BYTES: u64 = RECORDING_BYTES;

const EXCHANGE_BOUNDARY: &str = "exchange-boundary.json";
const CODEX_ACTIVITY_BOUNDARY: &str = "codex-activity-boundary.json";
/// The files a run's boundary can be read from. Only the first that exists
/// can hold it.
const BOUNDARY_FILES: [&str; 2] = [EXCHANGE_BOUNDARY, CODEX_ACTIVITY_BOUNDARY];

fn boundary_path(paths: &crate::RunPaths) -> PathBuf {
    paths.dir.join(EXCHANGE_BOUNDARY)
}

/// The boundary file a run's boundary was read from, and the version read.
type BoundaryVersion = (&'static str, crate::store::FileStamp);

/// The bytes of the run file `name`, with the stamp of the version read.
fn read_stamped(
    paths: &crate::RunPaths,
    name: &'static str,
) -> std::io::Result<(Vec<u8>, BoundaryVersion)> {
    use std::io::Read;
    let mut file = std::fs::File::open(paths.dir.join(name))?;
    let stamp = crate::store::FileStamp::of(&file.metadata()?);
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok((bytes, (name, stamp)))
}

pub(crate) fn run_boundary(paths: &crate::RunPaths, meta: &crate::RunMeta) -> Result<RunBoundary> {
    read_boundary(paths, meta).map(|(boundary, _)| boundary)
}

fn read_boundary(
    paths: &crate::RunPaths,
    meta: &crate::RunMeta,
) -> Result<(RunBoundary, BoundaryVersion)> {
    match read_stamped(paths, EXCHANGE_BOUNDARY) {
        Ok((bytes, version)) => {
            let boundary: RunBoundary = serde_json::from_slice(&bytes)?;
            anyhow::ensure!(
                boundary.schema == BOUNDARY_SCHEMA && boundary.backend == meta.backend,
                "run exchange boundary does not match its backend"
            );
            Ok((boundary, version))
        }
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && crate::codex::is_app_server(meta) =>
        {
            let (bytes, version) = read_stamped(paths, CODEX_ACTIVITY_BOUNDARY)?;
            let value: Value = serde_json::from_slice(&bytes)?;
            anyhow::ensure!(
                value["schema"] == "agent-delegate-codex-activity-boundary/1",
                "unsupported Codex activity boundary"
            );
            let session = value["thread_id"]
                .as_str()
                .ok_or_else(|| anyhow!("Codex boundary has no thread"))?;
            if meta.session_id.as_deref() != Some(session) {
                return Err(ExecutorMismatch.into());
            }
            let boundary = RunBoundary {
                schema: BOUNDARY_SCHEMA.into(),
                backend: "codex".into(),
                session_id: Some(session.into()),
                path: serde_json::from_value(value["path"].clone())?,
                offset: value["offset"]
                    .as_u64()
                    .ok_or_else(|| anyhow!("Codex boundary has no position"))?,
                after_record: None,
                record_mode: false,
                end_record: None,
                started_at: Some(meta.start_timestamp),
                unavailable: value["unavailable"].as_str().map(str::to_owned),
                turn_id: value["turn_id"].as_str().map(str::to_owned),
                end: None,
                end_path: None,
                ended_at: None,
            };
            Ok((boundary, version))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Err(BoundaryAbsent(format!("run exchange boundary unavailable: {error}")).into())
        }
        Err(error) => Err(anyhow!("run exchange boundary unavailable: {error}")),
    }
}

/// The run has captured no boundary, as opposed to one that cannot be read.
#[derive(Debug)]
struct BoundaryAbsent(String);
impl std::fmt::Display for BoundaryAbsent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for BoundaryAbsent {}

pub(crate) fn is_boundary_absent(error: &anyhow::Error) -> bool {
    error.downcast_ref::<BoundaryAbsent>().is_some()
        || error.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|cause| cause.kind() == std::io::ErrorKind::NotFound)
        })
}

/// A peer's captured boundary, or none while it has captured nothing or
/// belongs to another executor. A boundary that cannot be read is an error:
/// the peer's span is unknown, not absent.
fn peer_boundary(paths: &crate::RunPaths, meta: &crate::RunMeta) -> Result<Option<RunBoundary>> {
    Ok(versioned_peer_boundary(paths, meta)?.map(|(boundary, _)| boundary))
}

/// A peer's captured boundary, as `peer_boundary` reads it, with the version
/// of the file it was read from.
fn versioned_peer_boundary(
    paths: &crate::RunPaths,
    meta: &crate::RunMeta,
) -> Result<Option<(RunBoundary, BoundaryVersion)>> {
    match read_boundary(paths, meta) {
        Ok(found) => Ok(Some(found)),
        Err(error)
            if is_boundary_absent(&error) || error.downcast_ref::<ExecutorMismatch>().is_some() =>
        {
            Ok(None)
        }
        Err(error) => Err(error.context(format!("run {} exchange boundary", paths.handle))),
    }
}

const BOUNDARY_KEY_SCHEMA: &str = "agent-delegate-boundary-key/1";
const BOUNDARY_KEYS: &str = "boundary-keys";

/// The backend and recording that one version of a run's boundary file
/// names, kept as the run's key in the store's `boundary-keys` index. It holds
/// only while that file is the run's first boundary file and keeps the stamp
/// the key records.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct BoundaryKey {
    schema: String,
    file: String,
    stamp: crate::store::FileStamp,
    backend: String,
    path: Option<PathBuf>,
}

/// What a run's boundary files and key settle about where a run of
/// `backend` started, without reading its files.
enum IndexedStart {
    /// The run has no boundary file, or its current key names another
    /// recording: it captured no start in the recording asked about.
    Elsewhere,
    /// Its current key names the recording asked about.
    Here,
    /// Its key is missing, out of date or names another backend.
    Unknown,
}

fn indexed_start(
    candidate: &crate::RunPaths,
    backend: &str,
    path: &std::path::Path,
) -> IndexedStart {
    for file in BOUNDARY_FILES {
        let stamp = match std::fs::metadata(candidate.dir.join(file)) {
            Ok(metadata) => crate::store::FileStamp::of(&metadata),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return IndexedStart::Unknown,
        };
        return match candidate.read_key::<BoundaryKey>(BOUNDARY_KEYS) {
            Some(key)
                if key.schema == BOUNDARY_KEY_SCHEMA
                    && key.file == file
                    && key.stamp == stamp
                    && key.backend == backend =>
            {
                if key.path.as_deref() == Some(path) {
                    IndexedStart::Here
                } else {
                    IndexedStart::Elsewhere
                }
            }
            _ => IndexedStart::Unknown,
        };
    }
    IndexedStart::Elsewhere
}

/// Record that the boundary file version `version` holds `boundary`.
fn record_boundary_key(
    candidate: &crate::RunPaths,
    (file, stamp): BoundaryVersion,
    boundary: &RunBoundary,
) {
    candidate.record_key(
        BOUNDARY_KEYS,
        &BoundaryKey {
            schema: BOUNDARY_KEY_SCHEMA.into(),
            file: file.into(),
            stamp,
            backend: boundary.backend.clone(),
            path: boundary.path.clone(),
        },
    );
}

/// The run store holding `paths`.
fn store_of(paths: &crate::RunPaths) -> Result<crate::RunStore> {
    Ok(crate::RunStore::new(
        paths
            .dir
            .parent()
            .and_then(std::path::Path::parent)
            .ok_or_else(|| anyhow!("run is not beneath a store"))?,
    ))
}

pub(crate) fn record_id(value: &Value) -> Option<&str> {
    [
        value.get("uuid"),
        value.get("id"),
        value.pointer("/payload/id"),
        value.pointer("/payload/item/id"),
        value.pointer("/message/id"),
    ]
    .into_iter()
    .flatten()
    .find_map(Value::as_str)
}

pub(crate) fn prepare_run(paths: &crate::RunPaths) -> Result<()> {
    let meta = paths.read_meta()?;
    if crate::codex::is_app_server(&meta) || boundary_path(paths).exists() {
        return Ok(());
    }
    Stores::from_env().record_start(paths)
}

pub(crate) fn finish_run(paths: &crate::RunPaths, observed_at: DateTime<Utc>) -> Result<()> {
    let meta = paths.read_meta()?;
    if meta.lifecycle.is_none() {
        Stores::from_env().record_terminal_end(paths, observed_at)?;
    }
    Ok(())
}

/// Native task progress uses the same captured start as exchange readers.
/// Claude's stdout is already a separate recording owned by the run.
pub(crate) fn activity_start(paths: &crate::RunPaths, path: &std::path::Path) -> Result<u64> {
    use std::io::{BufRead, Read};
    let meta = paths.read_meta()?;
    let boundary = run_boundary(paths, &meta)?;
    if let Some(reason) = boundary.unavailable {
        bail!("activity boundary unavailable: {reason}");
    }
    if boundary
        .path
        .as_deref()
        .is_none_or(|original| original == path)
    {
        return Ok(boundary.offset);
    }
    let record = boundary
        .after_record
        .ok_or_else(|| anyhow!("recording changed without a native record boundary"))?;
    let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut offset = 0;
    let mut line = Vec::new();
    loop {
        line.clear();
        let count = reader
            .by_ref()
            .take(RECORD_BYTES + 1)
            .read_until(b'\n', &mut line)?;
        if count == 0 {
            break;
        }
        anyhow::ensure!(
            count as u64 <= RECORD_BYTES,
            "activity record exceeds its bound"
        );
        offset += count as u64;
        if serde_json::from_slice::<Value>(&line)
            .is_ok_and(|value| record_id(&value) == Some(record.as_str()))
        {
            return Ok(offset);
        }
    }
    bail!("inherited activity boundary is absent")
}

/// The first later run's start in `path`, which bounds this run's span there.
/// Runs are compared by recording, which is one canonical locator per session,
/// so abbreviated and full session ids of a recording agree. A peer whose
/// boundary cannot be read is an error: the bound is unknown, not absent.
/// A run whose current session key names another backend, or whose boundary
/// files and current boundary key show it started in another recording, is
/// ruled out without reading its files; any other run's files are read and
/// the keys they settle recorded.
pub(crate) fn activity_end(paths: &crate::RunPaths, path: &std::path::Path) -> Result<Option<u64>> {
    let meta = paths.read_meta()?;
    let Some(boundary) = peer_boundary(paths, &meta)? else {
        return Ok(None);
    };
    let mut end = boundary
        .end
        .filter(|_| boundary.end_path.as_deref().is_none_or(|end| end == path));
    let read_meta = |candidate: &crate::RunPaths| {
        candidate
            .read_meta()
            .with_context(|| format!("run {} metadata is unreadable", candidate.handle))
    };
    for candidate in store_of(paths)?.list_paths()? {
        if candidate.handle == paths.handle {
            continue;
        }
        let Ok(metadata) = std::fs::metadata(&candidate.meta) else {
            continue;
        };
        let stamp = crate::store::FileStamp::of(&metadata);
        let mut read = None;
        let backend = match candidate.session_key(&stamp) {
            Some(key) => key.backend,
            None => {
                let other = read_meta(&candidate)?;
                candidate.record_session_key(stamp, &other);
                read.insert(other).backend.clone()
            }
        };
        if backend != meta.backend {
            continue;
        }
        let indexed = indexed_start(&candidate, &backend, path);
        if matches!(indexed, IndexedStart::Elsewhere) {
            continue;
        }
        let other = match read {
            Some(other) => other,
            None => read_meta(&candidate)?,
        };
        let Some((next, version)) = versioned_peer_boundary(&candidate, &other)? else {
            continue;
        };
        if matches!(indexed, IndexedStart::Unknown) {
            record_boundary_key(&candidate, version, &next);
        }
        let later = next.offset > boundary.offset
            || next.started_at.unwrap_or(other.start_timestamp)
                > boundary.started_at.unwrap_or(meta.start_timestamp);
        if next.path.as_deref() == Some(path) && next.offset >= boundary.offset && later {
            end = Some(end.map_or(next.offset, |end| end.min(next.offset)));
        }
    }
    Ok(end)
}

/// How long the terminal path waits for a store read that has no retained
/// answer.
const TERMINAL_LOOKUP: std::time::Duration = std::time::Duration::from_secs(1);

/// Close `boundary` at the current length of the recording at `path`.
fn close_at(boundary: &mut RunBoundary, path: PathBuf) -> Result<()> {
    let relocated = boundary.path.as_ref().is_some_and(|old| old != &path);
    if relocated && boundary.after_record.is_none() {
        boundary.unavailable =
            Some("executor recording changed without an inherited record boundary".into());
    }
    boundary.end = Some(std::fs::metadata(&path)?.len());
    boundary.end_path = Some(path);
    Ok(())
}

/// The terminal counterpart of `Stores::capture_end`, which reads no store
/// synchronously. The identity is the recorded one, or the canonical one the
/// span was opened with when the recorded one abbreviates it.
fn capture_terminal_end(
    meta: &crate::RunMeta,
    session: &str,
    boundary: &mut RunBoundary,
    locate: impl FnOnce(&crate::RunMeta) -> crate::status::SessionFileObservation,
) -> String {
    let unavailable = |boundary: &mut RunBoundary, what: &str, reason: String| {
        boundary
            .unavailable
            .get_or_insert(format!("the run's {what} could not be captured: {reason}"));
    };
    if boundary.record_mode {
        let (harness, query) = (meta.backend.clone(), session.to_owned());
        match crate::native_lookup::bounded(TERMINAL_LOOKUP, move || {
            Stores::from_env().end_record(&harness, &query)
        }) {
            Some(Ok(record)) => boundary.end_record = record,
            Some(Err(error)) => unavailable(boundary, "end record", format!("{error:#}")),
            None => unavailable(
                boundary,
                "end record",
                format!("the store did not answer within {TERMINAL_LOOKUP:?}"),
            ),
        }
    }
    if meta.backend == "opencode" {
        return session.to_owned();
    }
    let retained = boundary
        .session_id
        .clone()
        .filter(|id| id.starts_with(session));
    let identity = retained.clone().unwrap_or_else(|| session.to_owned());
    let path = match (
        retained,
        boundary.path.clone().filter(|path| path.is_file()),
    ) {
        (Some(_), Some(path)) => Some(path),
        _ => match locate(meta) {
            crate::status::SessionFileObservation::Found { path, .. } => Some(path),
            crate::status::SessionFileObservation::Unavailable { detail } => {
                unavailable(boundary, "end position", detail);
                None
            }
            crate::status::SessionFileObservation::Missing { .. }
            | crate::status::SessionFileObservation::NotApplicable => None,
        },
    };
    if let Some(path) = path {
        if let Err(error) = close_at(boundary, path) {
            unavailable(boundary, "end position", error.to_string());
        }
    }
    identity
}

impl Stores {
    /// Retain the run's start before delivering its brief. Missing source
    /// evidence remains explicit rather than claiming existing session turns.
    pub fn record_start(&self, paths: &crate::RunPaths) -> Result<()> {
        let meta = paths.read_meta()?;
        let requested = meta.session_id.clone().or_else(|| {
            meta.argv
                .windows(2)
                .find(|pair| {
                    matches!(
                        pair[0].as_str(),
                        "--resume" | "--session" | "--fork" | "--conversation" | "resume" | "fork"
                    )
                })
                .map(|pair| pair[1].clone())
        });
        let resolved = match requested.as_deref() {
            Some(query) => match self.boundary_session(&meta.backend, query) {
                Ok(resolved) => Some(resolved),
                Err(agent_tapes_core::ResolveError::NotFound { .. }) => None,
                Err(error) => return Err(error.into()),
            },
            None => None,
        };
        let record_mode = meta.backend == "opencode";
        let path = resolved
            .as_ref()
            .filter(|_| !record_mode)
            .and_then(|(_, path)| path.clone())
            .filter(|path| path.is_file());
        let offset = path
            .as_ref()
            .map(std::fs::metadata)
            .transpose()?
            .map_or(0, |file| file.len());
        let session_id = resolved.as_ref().map(|(id, _)| id.clone()).or(requested);
        let mut after_record = None;
        let mut missing_record_identity = false;
        let mut source_found = path.is_some();
        if let Some((id, locator)) = resolved {
            let transcript = if meta.backend == "antigravity" {
                None
            } else if let Some(path) = locator.filter(|_| !record_mode) {
                read_selected_recording(
                    paths,
                    &meta.backend,
                    &id,
                    &path,
                    meta.mode == crate::RunMode::Fork,
                )?
            } else if meta.mode == crate::RunMode::Fork || record_mode {
                let resolved = self.resolve_session(&meta.backend, &id)?;
                let backend = &self.harness_backends(&meta.backend)[resolved.backend_index];
                Some(backend.transcript(&resolved.session, 1)?)
            } else {
                None
            };
            if let Some(transcript) = transcript {
                source_found = true;
                after_record = transcript
                    .turns
                    .last()
                    .and_then(|turn| turn.native_id.clone());
                missing_record_identity =
                    record_mode && !transcript.turns.is_empty() && after_record.is_none();
            }
        }
        let unavailable = if missing_record_identity {
            Some("the session has no stable native record identity".into())
        } else if meta.mode != crate::RunMode::Run && !source_found {
            Some("the existing session's start position could not be captured".into())
        } else {
            None
        };
        let boundary = RunBoundary {
            schema: BOUNDARY_SCHEMA.into(),
            backend: meta.backend,
            session_id,
            path,
            offset,
            after_record,
            record_mode,
            end_record: None,
            started_at: Some(Utc::now()),
            unavailable,
            turn_id: None,
            end: None,
            end_path: None,
            ended_at: None,
        };
        crate::store::write_json_atomic(&boundary_path(paths), &boundary)
    }

    /// Retain a terminal source position separately from the mutable session.
    pub fn record_end(&self, paths: &crate::RunPaths, observed_at: DateTime<Utc>) -> Result<()> {
        self.close_span(paths, observed_at, false)
    }

    /// Retain the terminal position on the path that publishes a run's exit.
    /// Publication never waits on a store read: the end position comes from
    /// the locator retained since the span opened or from a lookup bounded by
    /// its probe's wait, and whatever cannot be established in time is
    /// recorded as unavailable with its reason.
    fn record_terminal_end(
        &self,
        paths: &crate::RunPaths,
        observed_at: DateTime<Utc>,
    ) -> Result<()> {
        self.close_span(paths, observed_at, true)
    }

    fn close_span(
        &self,
        paths: &crate::RunPaths,
        observed_at: DateTime<Utc>,
        terminal: bool,
    ) -> Result<()> {
        let meta = paths.read_meta()?;
        // A run without a readable boundary has no span to close; its
        // readers report the boundary's absence or failure.
        let Ok(mut boundary) = run_boundary(paths, &meta) else {
            return Ok(());
        };
        if let Some(session) = meta.session_id.as_deref() {
            let identity = if terminal {
                capture_terminal_end(
                    &meta,
                    session,
                    &mut boundary,
                    crate::status::locate_session_file_bounded,
                )
            } else {
                self.capture_end(&meta, session, &mut boundary)?
            };
            // Fork identity is bound only after the executor reports it.
            boundary.session_id = Some(identity);
        }
        boundary.ended_at = Some(observed_at);
        crate::store::write_json_atomic(&boundary_path(paths), &boundary)
    }

    /// The last record of `session` as the harness's store holds it, or none
    /// when the store does not have the session.
    fn end_record(&self, harness: &str, session: &str) -> Result<Option<String>> {
        match self.resolve_session(harness, session) {
            Ok(resolved) => {
                let backend = &self.harness_backends(harness)[resolved.backend_index];
                Ok(backend
                    .transcript(&resolved.session, 1)?
                    .turns
                    .last()
                    .and_then(|turn| turn.native_id.clone()))
            }
            Err(ResolveError::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Resolve the session through the stores and capture where its recording
    /// ends, returning the session's canonical identity.
    fn capture_end(
        &self,
        meta: &crate::RunMeta,
        session: &str,
        boundary: &mut RunBoundary,
    ) -> Result<String> {
        if boundary.record_mode {
            boundary.end_record = self.end_record(&meta.backend, session)?;
        }
        let mut identity = session.to_owned();
        if meta.backend != "opencode" {
            match self.boundary_session(&meta.backend, session) {
                Ok((canonical, path)) => {
                    identity = canonical;
                    if let Some(path) = path.filter(|path| path.is_file()) {
                        close_at(boundary, path)?;
                    }
                }
                Err(ResolveError::NotFound { .. }) => {}
                Err(error) => {
                    boundary.unavailable.get_or_insert(format!(
                        "the run's end position could not be captured: {error}"
                    ));
                }
            }
        }
        Ok(identity)
    }
}

pub fn sanitize(text: &str) -> String {
    let mut safe = String::new();
    for ch in text.chars() {
        match ch {
            '\n' | '\t' => safe.push(ch),
            '\x00'..='\x1f' => safe.push(char::from_u32(0x2400 + ch as u32).unwrap()),
            '\x7f' => safe.push('␡'),
            _ if ch.is_control()
                || matches!(ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                safe.push_str(&format!("\\u{{{:04x}}}", ch as u32));
            }
            _ => safe.push(ch),
        }
    }
    let mut out = String::new();
    let mut column = 0;
    for grapheme in safe.graphemes(true) {
        match grapheme {
            "\n" => {
                out.push('\n');
                column = 0;
            }
            "\t" => {
                let spaces = 4 - column % 4;
                out.push_str(&" ".repeat(spaces));
                column += spaces;
            }
            _ => {
                out.push_str(grapheme);
                column += cells(grapheme);
            }
        }
    }
    out
}

/// Terminal-safe whitespace runs as single spaces, on one line.
pub fn collapse(text: &str) -> String {
    sanitize(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Display cells occupied by plain text.
pub fn cells(text: &str) -> usize {
    UnicodeWidthStr::width(text)
}

/// `text` cut to `width` cells at a grapheme boundary, with an ellipsis when
/// it was longer. Run-controlled text is sanitized before measuring it.
pub fn fit(text: &str, width: usize) -> String {
    let text = sanitize(text).replace('\n', " ");
    if cells(&text) <= width {
        return text;
    }
    let mut kept = String::new();
    let mut used = 0;
    for grapheme in text.graphemes(true) {
        let size = cells(grapheme);
        if used + size > width.saturating_sub(1) {
            break;
        }
        kept.push_str(grapheme);
        used += size;
    }
    if width > 0 {
        kept.push('…');
    }
    kept
}

/// Stable source coordinates of a wrapped conversation line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub entry: String,
    pub part: usize,
    pub offset: usize,
}

/// Wrap terminal-safe text to display cells.
pub fn wrap(text: &str, width: usize) -> Vec<String> {
    wrap_positions(text, width)
        .into_iter()
        .map(|(line, _)| line)
        .collect()
}

/// Wrapped lines paired with their start byte in sanitized text.
pub fn wrap_positions(text: &str, width: usize) -> Vec<(String, usize)> {
    let text = sanitize(text);
    if width == 0 {
        return vec![(String::new(), 0)];
    }
    let mut lines = Vec::new();
    let mut base = 0;
    for paragraph in text.split('\n') {
        let graphemes: Vec<_> = paragraph.grapheme_indices(true).collect();
        if graphemes.is_empty() {
            lines.push((String::new(), base));
        }
        let mut start = 0;
        while start < graphemes.len() {
            let mut end = start;
            let mut used = 0;
            while end < graphemes.len() && used + cells(graphemes[end].1) <= width {
                used += cells(graphemes[end].1);
                end += 1;
            }
            if end == start {
                lines.push(("�".into(), base + graphemes[start].0));
                start += 1;
                continue;
            }
            let mut next = end;
            if end < graphemes.len() && graphemes[end].1 != " " {
                if let Some(space) = (start..end).rfind(|index| graphemes[*index].1 == " ") {
                    if graphemes[start..space].iter().any(|(_, text)| *text != " ") {
                        end = space;
                        next = space + 1;
                    }
                }
            }
            let stop = graphemes
                .get(end)
                .map_or(paragraph.len(), |(offset, _)| *offset);
            lines.push((
                paragraph[graphemes[start].0..stop].trim_end().to_owned(),
                base + graphemes[start].0,
            ));
            while next < graphemes.len() && graphemes[next].1 == " " {
                next += 1;
            }
            start = next;
        }
        base += paragraph.len() + 1;
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    struct UnreadableUsageStore(Box<dyn Backend>);
    impl Backend for UnreadableUsageStore {
        fn harness(&self) -> &'static str {
            self.0.harness()
        }
        fn available(&self) -> bool {
            self.0.available()
        }
        fn list(&self, query: &backend::Query) -> Result<backend::Listing> {
            self.0.list(query)
        }
        fn locate(&self, id: &str) -> Result<Option<agent_tapes_core::model::Session>> {
            self.0.locate(id)
        }
        fn transcript(
            &self,
            session: &agent_tapes_core::model::Session,
            tail: usize,
        ) -> Result<Transcript> {
            self.0.transcript(session, tail)
        }
        fn kinds(&self) -> agent_tapes_core::model::KindDeclaration {
            self.0.kinds()
        }
    }

    #[test]
    fn unreadable_usage_candidate_does_not_hide_a_readable_recording() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/usage-candidate-{}", std::process::id()));
        let project = root.join("recordings/project");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join("fixture.jsonl"), serde_json::json!({
            "type":"assistant", "sessionId":"fixture", "uuid":"a1", "timestamp":"2026-01-01T10:00:00Z",
            "message":{"role":"assistant", "model":"fixture-model", "usage":{"input_tokens":11,"output_tokens":22}, "content":[]}
        }).to_string() + "\n").unwrap();
        let stores = Stores {
            native_stores: Vec::new(),
            opened: Opened::Given,
            backends: vec![
                Box::new(UnreadableUsageStore(Box::new(
                    backend::claude::ClaudeBackend::new(root.join("recordings")),
                ))),
                Box::new(backend::claude::ClaudeBackend::new(root.join("recordings"))),
            ],
        };
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("fixture"), "claude")
            .unwrap();
        let now = Utc::now();
        std::fs::write(&paths.meta, serde_json::json!({
            "route":{"backend":"claude","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"run","program":"fixture","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"fixture",
            "session_id":"fixture","start_timestamp":now,"first_output_deadline":now
        }).to_string()).unwrap();
        let view = stores
            .run_usage(&paths.read_meta().unwrap(), &[])
            .unwrap()
            .view;
        assert_eq!(view.tokens.unwrap().input, Some(11));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn wrap_breaks_on_words_and_splits_long_ones() {
        assert_eq!(
            wrap("the quick brown fox jumps", 10),
            vec!["the quick", "brown fox", "jumps"]
        );
        assert_eq!(wrap("abcdefghijkl", 5), vec!["abcde", "fghij", "kl"]);
        assert_eq!(wrap("a\n\nb", 10), vec!["a", "", "b"]);
        assert_eq!(wrap("", 10), vec![""]);
    }

    #[test]
    fn sanitizer_expands_tabs_by_grapheme_cells_and_exposes_controls() {
        assert_eq!(sanitize("界\tx"), "界  x");
        assert_eq!(sanitize("e\u{301}\tx"), "e\u{301}   x");
        assert_eq!(sanitize("👩‍💻\tx"), "👩‍💻  x");
        assert_eq!(
            sanitize("a\r\x1b[2J\x07\u{009b}2J\n\tx"),
            "a␍␛[2J␇\\u{009b}2J\n    x"
        );
        assert_eq!(sanitize(&sanitize("x\t\x1b")), sanitize("x\t\x1b"));
    }
    #[test]
    fn terminal_capture_closes_a_resumed_span_at_its_retained_locator() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-retained-locator-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let recording = root.join("recording.jsonl");
        std::fs::write(&recording, "0123456789\n").unwrap();
        let canonical = "00000020-0000-4000-8000-000000000000";
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("retained"), "claude")
            .unwrap();
        let time = Utc::now();
        std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"claude","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"resume","program":"claude","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"retained",
            "session_id":"00000020","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
        let mut boundary: RunBoundary = serde_json::from_value(serde_json::json!({
            "schema":BOUNDARY_SCHEMA,"backend":"claude","session_id":canonical,"path":recording,"offset":4
        }))
        .unwrap();
        // The retained locator answers; no store is consulted to find it.
        let identity = capture_terminal_end(
            &paths.read_meta().unwrap(),
            "00000020",
            &mut boundary,
            |_| panic!("the retained locator needs no lookup"),
        );
        assert_eq!(identity, canonical);
        assert_eq!(boundary.end, Some(11));
        assert_eq!(boundary.end_path, Some(recording));
        assert_eq!(boundary.unavailable, None);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_continued_codex_thread_that_cannot_be_located_starts_an_estimated_span() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-codex-start-{}",
            std::process::id()
        ));
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("continued"), "codex")
            .unwrap();
        let time = Utc::now();
        std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"codex","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"codex","mode":"resume","program":"codex","argv":["app-server"],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"continued",
            "session_id":"thread-1","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
        let meta = paths.read_meta().unwrap();
        crate::activity::capture_codex_thread(
            &paths,
            &meta,
            crate::status::SessionFileObservation::Unavailable {
                detail: "native lookup pending".into(),
            },
        )
        .expect("a lookup that cannot be established never fails the start");
        let boundary = run_boundary(&paths, &meta).unwrap();
        assert_eq!(boundary.offset, 0);
        assert!(
            boundary
                .unavailable
                .as_deref()
                .is_some_and(|reason| reason.contains("native lookup pending")),
            "{:?}",
            boundary.unavailable
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn terminal_capture_of_a_fresh_run_follows_its_bounded_lookup() {
        use crate::status::SessionFileObservation;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-bounded-end-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let recording = root.join("recording.jsonl");
        std::fs::write(&recording, "0123456789\n").unwrap();
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("fresh"), "claude")
            .unwrap();
        let time = Utc::now();
        std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"claude","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"claude","mode":"run","program":"claude","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"fresh",
            "session_id":"fresh-session","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
        let meta = paths.read_meta().unwrap();
        let open = || -> RunBoundary {
            serde_json::from_value(serde_json::json!({
                "schema":BOUNDARY_SCHEMA,"backend":"claude","session_id":null,"path":null,"offset":0
            }))
            .unwrap()
        };

        let mut found = open();
        let observed = SessionFileObservation::Found {
            path: recording.clone(),
            age_secs: Some(0),
        };
        let identity = capture_terminal_end(&meta, "fresh-session", &mut found, |_| observed);
        assert_eq!(identity, "fresh-session");
        assert_eq!(found.end, Some(11));
        assert_eq!(found.end_path, Some(recording));
        assert_eq!(found.unavailable, None);

        let mut missing = open();
        let observed = SessionFileObservation::Missing {
            expected: "recording.jsonl".into(),
        };
        capture_terminal_end(&meta, "fresh-session", &mut missing, |_| observed);
        assert_eq!((missing.end, missing.unavailable), (None, None));

        let mut pending = open();
        let observed = SessionFileObservation::Unavailable {
            detail: "native lookup pending".into(),
        };
        capture_terminal_end(&meta, "fresh-session", &mut pending, |_| observed);
        assert_eq!(pending.end, None);
        assert_eq!(
            pending.unavailable.as_deref(),
            Some("the run's end position could not be captured: native lookup pending")
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rooted_antigravity_store_opens_with_antigravity_backend() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-antigravity-rooted-{}",
            std::process::id()
        ));
        let stores = Stores::rooted("antigravity", &root).unwrap();
        assert_eq!(stores.native_stores("antigravity").len(), 1);
        assert_eq!(stores.backends.len(), 1);
        assert_eq!(stores.backends[0].harness(), "antigravity");
    }

    #[test]
    fn rooted_antigravity_cli_store_resolves_standalone_transcript_through_tapes() {
        let root = std::env::temp_dir().join(format!(
            "agent-delegate-ag-cli-rooted-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let session_id = "11111111-2222-4333-8444-555555555555";
        let cli_root = root.join("antigravity-cli");
        let db = cli_root
            .join("conversations")
            .join(format!("{session_id}.db"));
        std::fs::create_dir_all(db.parent().unwrap()).unwrap();
        let status = std::process::Command::new("sqlite3")
            .arg(&db)
            .arg(format!(
                "CREATE TABLE trajectory_meta (cascade_id TEXT); INSERT INTO trajectory_meta VALUES ('{session_id}');"
            ))
            .status()
            .unwrap();
        assert!(status.success(), "sqlite3 fixture setup failed");
        let transcript = cli_root
            .join("brain")
            .join(session_id)
            .join(".system_generated/logs/transcript_full.jsonl");
        std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        std::fs::write(
            &transcript,
            concat!(
                r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-12-01T15:00:00Z","content":"ping"}"#,
                "\n",
                r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T15:00:01Z","model":"example-model-1-high","input_tokens":10,"cache_read_tokens":0,"output_tokens":4,"content":"pong"}"#,
                "\n"
            ),
        )
        .unwrap();

        let from_parent = Stores::rooted("antigravity", &root).unwrap();
        let resolved = from_parent
            .resolve_session("antigravity", session_id)
            .unwrap();
        assert_eq!(resolved.session.id, session_id);
        assert_eq!(
            resolved.session.source.representation,
            "antigravity-cli-transcript"
        );

        let from_cli_dir = Stores::rooted("antigravity", root.join("antigravity-cli")).unwrap();
        let resolved_direct = from_cli_dir
            .resolve_session("antigravity", session_id)
            .unwrap();
        assert_eq!(resolved_direct.session.id, session_id);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn antigravity_standalone_candidates_ignore_t3_isolated_gemini_home() {
        let id = "4f7bfda6-e078-4c60-8b0d-15f76a97dc27";
        let suffix =
            format!("antigravity-cli/brain/{id}/.system_generated/logs/transcript_full.jsonl");
        let t3_candidates = antigravity_standalone_candidates_with(id, |key| match key {
            "GEMINI_HOME" => Some("/t3/profile".into()),
            "AGY_ACP_FORCE_FILE_STORAGE" => Some("1".into()),
            "ANTIGRAVITY_APP_DATA_DIR" => Some("/t3/profile/antigravity-acp".into()),
            "HOME" => Some("/home/u".into()),
            _ => None,
        });
        assert_eq!(
            t3_candidates,
            vec![PathBuf::from("/home/u/.gemini").join(&suffix)]
        );

        let standalone = antigravity_standalone_candidates_with(id, |key| match key {
            "GEMINI_HOME" => Some("/custom/gemini".into()),
            "ANTIGRAVITY_APP_DATA_DIR" => Some("/custom/gemini/antigravity-cli".into()),
            "HOME" => Some("/home/u".into()),
            _ => None,
        });
        assert_eq!(
            standalone,
            vec![
                PathBuf::from("/custom/gemini").join(&suffix),
                PathBuf::from("/home/u/.gemini").join(&suffix),
            ]
        );
    }
}
