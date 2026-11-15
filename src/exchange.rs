//! A delegated agent's exchange: what it was asked, what it said while it
//! worked, and the tools it ran, read from its backend session through tapes.
//!
//! A run's `meta.json` names its backend and session id; tapes owns the
//! recordings of every harness and normalizes them into turns. This module
//! reduces those turns to what a person watching the run wants to see:
//! operator and assistant messages, and tool calls paired with their
//! results. Rendering is plain text so any surface can show the same
//! exchange.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;

use agent_tapes_core::backend::{self, Backend};
use agent_tapes_core::event::{EventKind, ToolEvent};
use agent_tapes_core::model::{AccountingBasis, Role, Transcript, Turn, TurnKind};
use agent_tapes_core::span::SpanBounds;
use agent_tapes_core::{ResolveError, Selection};
use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Local, Utc};
use serde_json::Value;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// How much of a session one read takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Turns read from the end of the session.
    pub tail: usize,
    /// Characters kept of each message; the rest is counted.
    pub message_chars: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            tail: 200,
            message_chars: 2000,
        }
    }
}

/// Position through complete records in one run's file-backed exchange.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct RunCursor {
    path: Option<PathBuf>,
    offset: u64,
    in_turn: bool,
    found_turn: bool,
    complete: bool,
    inherited_found: bool,
    legacy_start: Option<DateTime<Utc>>,
    legacy_estimated: Option<bool>,
    located: Option<Located>,
    requested: Option<(String, String)>,
    retained: Option<Vec<(Turn, usize)>>,
    earlier: usize,
    /// Length and modification time of the recording when it was last read
    /// through. An unchanged recording holds nothing new to decode.
    observed: Option<(u64, std::time::SystemTime)>,
    #[serde(skip)]
    peers: PeerVerdicts,
    streaming: bool,
    more: bool,
    partial: Vec<u8>,
    header: Option<Vec<u8>>,
    pending_tools: HashMap<String, Entry>,
}

/// Each peer run's answer to whether it shares the cursor's session, keyed by
/// handle and valid while the peer's `meta.json` keeps its stamp. Only an
/// answer settled by the peer's own files is kept. A sharing peer keeps the
/// metadata its answer was read from.
type PeerVerdicts = BTreeMap<String, (crate::store::FileStamp, Option<crate::RunMeta>)>;

impl RunCursor {
    pub(crate) fn streaming() -> Self {
        Self {
            streaming: true,
            ..Self::default()
        }
    }

    pub(crate) fn source_path(&self) -> Option<&std::path::Path> {
        self.path.as_deref()
    }
    pub(crate) fn has_more(&self) -> bool {
        self.more
    }
    /// Retain a bounded window of normalized turns across file appends.
    /// Tool results can then complete calls from an earlier read.
    pub fn retaining() -> Self {
        Self {
            retained: Some(Vec::new()),
            ..Self::default()
        }
    }
}

fn from_updates(
    mut transcript: Transcript,
    limits: Limits,
    mut cursor: Option<&mut RunCursor>,
    full: bool,
) -> Result<Exchange> {
    if let Some(cursor) = cursor.as_deref_mut().filter(|cursor| cursor.streaming) {
        return Exchange::from_stream(transcript, limits, &mut cursor.pending_tools);
    }
    if full {
        return Exchange::from_stream(transcript, limits, &mut HashMap::new());
    }
    let mut earlier = None;
    if let Some(cursor) = cursor {
        if let Some(retained) = &mut cursor.retained {
            cursor.earlier += transcript
                .truncation
                .window
                .as_ref()
                .map_or(0, |window| window.omitted);
            for turn in transcript.turns {
                let id = entry_id(&turn);
                let bytes = serde_json::to_vec(&turn)
                    .map_or(RECORDING_BYTES as usize + 1, |encoded| encoded.len());
                if let Some(previous) = retained
                    .iter_mut()
                    .find(|(previous, _)| entry_id(previous) == id)
                {
                    *previous = (turn, bytes);
                } else {
                    retained.push((turn, bytes));
                }
            }
            let mut bytes = 0usize;
            let kept = retained
                .iter()
                .rev()
                .take(limits.tail)
                .take_while(|(_, size)| {
                    bytes = bytes.saturating_add(*size);
                    bytes <= RECORDING_BYTES as usize
                })
                .count();
            let dropped = retained.len() - kept;
            retained.drain(..dropped);
            cursor.earlier += dropped;
            transcript.turns = retained.iter().map(|(turn, _)| turn.clone()).collect();
            earlier = Some(cursor.earlier);
        }
    }
    let mut exchange = Exchange::from_transcript(transcript, limits);
    if let Some(earlier) = earlier {
        exchange.earlier = earlier;
    }
    Ok(exchange)
}

/// Whether a peer run shares a session, and what the answer rests on.
#[derive(Clone, Copy)]
enum Sharing {
    /// Settled by the peer's recorded session id and captured boundary.
    Recorded(bool),
    /// Resolved from an abbreviated id through the stores, whose recordings
    /// can change while the peer's files do not.
    Resolved(bool),
}

/// Runs found sharing one session, and what kept the scan from being complete.
#[derive(Default)]
struct PeerScan {
    runs: Vec<(crate::RunPaths, crate::RunMeta)>,
    unknown: Option<anyhow::Error>,
}

impl PeerScan {
    /// The peers, or the failure that left the set unknown.
    fn complete(self) -> Result<Vec<(crate::RunPaths, crate::RunMeta)>> {
        match self.unknown {
            Some(error) => Err(error),
            None => Ok(self.runs),
        }
    }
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
    #[cfg(test)]
    pub(crate) fn with_backend(backend: Box<dyn Backend>) -> Self {
        Self {
            backends: vec![backend],
            native_stores: Vec::new(),
            opened: Opened::Given,
        }
    }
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

    /// One file-backed store: Claude's `projects` directory, or the
    /// `sessions` directory of Codex or Pi.
    pub fn rooted(harness: &str, root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let opened = Opened::Rooted(harness.to_owned(), root.clone());
        let native_store = match harness {
            "claude" => agent_tapes_discovery::NativeStore::claude(&root),
            "codex" => agent_tapes_discovery::NativeStore::codex(&root),
            "pi" => agent_tapes_discovery::NativeStore::pi(&root),
            other => bail!("{other} has no file-backed session store"),
        };
        let backend: Box<dyn Backend> = match harness {
            "claude" => Box::new(backend::claude::ClaudeBackend::new(root)),
            "codex" => Box::new(backend::codex::CodexBackend::new(root)),
            "pi" => Box::new(backend::pi::PiBackend::new(root)),
            other => bail!("{other} has no file-backed session store"),
        };
        Ok(Self {
            backends: vec![backend],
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
        if self.native_stores.is_empty() {
            let session = self.resolve_session(harness, query)?.session;
            return Ok((
                session.id,
                session
                    .source
                    .location
                    .map(|location| PathBuf::from(location.locator)),
            ));
        }
        let discovery = agent_tapes_discovery::Discovery::new(
            self.native_stores
                .iter()
                .filter(|store| store.harness().as_str() == harness)
                .cloned(),
        );
        let session = discovery.resolve(query)?;
        Ok((
            session.id().to_owned(),
            session.locator().map(PathBuf::from),
        ))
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
        let located = locate_run_session(self.run_backends(meta)?, meta)?;
        let path = located
            .session
            .source
            .location
            .as_ref()
            .map(|location| PathBuf::from(&location.locator))
            .ok_or_else(|| anyhow!("the run's session has no recording file"))?;
        let scan = self.session_peers(paths, meta, &located, None)?;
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

    fn origin_backend(&self, harness: &str, origin: &Origin) -> OriginBackend<'_> {
        match origin {
            Origin::Store(index) => {
                OriginBackend::Store(self.harness_backends(harness)[*index].as_ref())
            }
            Origin::Claude(root) => {
                OriginBackend::Claude(backend::claude::ClaudeBackend::new(root))
            }
        }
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
    ) -> Result<Sharing> {
        let ours = located.session.id.as_str();
        let Some(id) = other
            .session_id
            .as_deref()
            .filter(|id| ours.starts_with(id))
        else {
            return Ok(Sharing::Recorded(false));
        };
        if id == ours {
            return Ok(Sharing::Recorded(true));
        }
        if let Some(captured) = peer_boundary(peer, other)
            .ok()
            .flatten()
            .and_then(|boundary| boundary.session_id)
        {
            if captured == ours {
                return Ok(Sharing::Recorded(true));
            }
            if !ours.starts_with(&captured) {
                return Ok(Sharing::Recorded(false));
            }
        }
        match locate_run_session(self.harness_backends(&other.backend), other) {
            Ok(peer) => Ok(Sharing::Resolved(
                peer.session.id == located.session.id
                    || peer
                        .session
                        .locator()
                        .is_some_and(|locator| located.session.locator() == Some(locator)),
            )),
            Err(error) if is_unrecorded(&error) => Ok(Sharing::Resolved(false)),
            Err(error) => Err(error),
        }
    }

    /// The other runs of `meta`'s backend that recorded into `located`'s
    /// session, and the first failure to tell whether some run did. Answers
    /// in `known` stand while the peer's `meta.json` is unchanged, so a scan
    /// reads only the metadata of runs that are new or were rewritten, and of
    /// runs whose answer rests on the stores. A run whose current session key
    /// names another backend, or a session id that cannot name this session,
    /// is ruled out without reading its metadata; any other run's metadata is
    /// read and its key recorded.
    fn session_peers(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
        located: &Located,
        mut known: Option<&mut PeerVerdicts>,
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
            let settled = known
                .as_deref()
                .and_then(|known| known.get(&candidate.handle))
                .filter(|(known, _)| stamp.as_ref() == Some(known));
            if let Some((_, shared)) = settled {
                if let Some(other) = shared {
                    scan.runs.push((candidate, other.clone()));
                }
                continue;
            }
            if let Some(stamp) = stamp {
                if let Some(key) = candidate.session_key(&stamp) {
                    let ours = located.session.id.as_str();
                    if key.backend != meta.backend
                        || !key.session_id.is_some_and(|id| ours.starts_with(&id))
                    {
                        if let Some(known) = known.as_deref_mut() {
                            known.insert(candidate.handle.clone(), (stamp, None));
                        }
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
                Ok(Sharing::Recorded(false))
            };
            match sharing {
                Ok(sharing) => {
                    let (Sharing::Recorded(shares) | Sharing::Resolved(shares)) = sharing;
                    let shared = shares.then_some(other);
                    if let (Sharing::Recorded(_), Some(known), Some(stamp)) =
                        (sharing, known.as_deref_mut(), stamp)
                    {
                        known.insert(candidate.handle.clone(), (stamp, shared.clone()));
                    }
                    if let Some(other) = shared {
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

    /// Read the exchange of `session` as recorded by `harness`.
    pub fn read(&self, harness: &str, session: &str, limits: Limits) -> Result<Exchange> {
        let backends = self.harness_backends(harness);
        anyhow::ensure!(
            !backends.is_empty(),
            "no {harness} session store is available"
        );
        let transcript =
            agent_tapes_core::show_with_backends(backends, Selection::Id(session), limits.tail)?;
        Ok(Exchange::from_transcript(transcript, limits))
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
struct PendingTurn(&'static str);
impl std::fmt::Display for PendingTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for PendingTurn {}

#[derive(Debug)]
struct IncrementalUnsupported;
impl std::fmt::Display for IncrementalUnsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("exchange has no incremental file source")
    }
}
impl std::error::Error for IncrementalUnsupported {}

/// This store supports snapshots, but cannot advance by a recording byte cursor.
pub fn is_incremental_unsupported(error: &anyhow::Error) -> bool {
    error.downcast_ref::<IncrementalUnsupported>().is_some()
}

/// Absence or a native turn whose recording has not caught up yet.
pub fn is_pending(error: &anyhow::Error) -> bool {
    is_unrecorded(error) || error.downcast_ref::<PendingTurn>().is_some()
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

/// Where a run's session was found: a store of the run's harness group, by
/// its position there, or a Claude store reached through the run's own
/// recording when the observer's configured stores do not hold it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
enum Origin {
    Store(usize),
    Claude(PathBuf),
}

/// A run's session with the store that resolved it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Located {
    session: agent_tapes_core::model::Session,
    origin: Origin,
}

enum OriginBackend<'a> {
    Store(&'a dyn Backend),
    Claude(backend::claude::ClaudeBackend),
}

impl OriginBackend<'_> {
    fn get(&self) -> &dyn Backend {
        match self {
            Self::Store(backend) => *backend,
            Self::Claude(backend) => backend,
        }
    }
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
                origin: Origin::Store(resolved.backend_index),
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
                    return Ok(Located {
                        session,
                        origin: Origin::Claude(root.to_path_buf()),
                    });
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

#[derive(Debug)]
struct SpanComplete;
impl std::fmt::Display for SpanComplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("run span complete")
    }
}
impl std::error::Error for SpanComplete {}

struct Snapshot(PathBuf);
impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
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
                        "--resume" | "--session" | "--fork" | "resume" | "fork"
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
            let transcript = if let Some(path) = locator.filter(|_| !record_mode) {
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

    /// Read the handle's recorded span, or degrade to its exclusive session
    /// or an explicitly estimated time window before applying the tail.
    pub fn read_run(&self, paths: &crate::RunPaths, limits: Limits) -> Result<Exchange> {
        self.read_run_from(paths, limits, None, false)
    }

    pub(crate) fn read_run_text(
        &self,
        paths: &crate::RunPaths,
        limits: Limits,
        full: bool,
    ) -> Result<Exchange> {
        self.read_run_from(paths, limits, None, full)
    }

    /// Decode newly completed records, retaining the same attribution as read_run.
    /// Legacy sessions are read once before advancing by their file position.
    pub fn read_updates(
        &self,
        paths: &crate::RunPaths,
        limits: Limits,
        cursor: &mut RunCursor,
    ) -> Result<Exchange> {
        self.read_run_from(paths, limits, Some(cursor), false)
    }

    fn read_run_from(
        &self,
        paths: &crate::RunPaths,
        limits: Limits,
        mut cursor: Option<&mut RunCursor>,
        full: bool,
    ) -> Result<Exchange> {
        use std::io::{BufRead, Read, Seek, SeekFrom, Write};
        if let Some(cursor) = cursor.as_deref_mut() {
            cursor.more = false;
        }
        let streaming = cursor.as_ref().is_some_and(|cursor| cursor.streaming);
        if cursor.as_ref().is_some_and(|cursor| cursor.complete) {
            return Err(NoExchangeRecorded.into());
        }
        let meta = paths.read_meta()?;
        let id = meta.session_id.as_deref().ok_or(NoExchangeRecorded)?;
        anyhow::ensure!(
            cursor
                .as_ref()
                .and_then(|cursor| cursor.requested.as_ref())
                .is_none_or(|(backend, session)| backend == &meta.backend && session == id),
            "exchange session changed while following"
        );
        let recorded = run_boundary(paths, &meta);
        let legacy = !matches!(&recorded, Ok(boundary) if boundary.unavailable.is_none());
        let boundary = match recorded {
            Ok(boundary) if boundary.unavailable.is_none() => boundary,
            Err(error) if error.downcast_ref::<ExecutorMismatch>().is_some() => return Err(error),
            _ => {
                let Some(cursor) = cursor.as_deref_mut() else {
                    return self.read_legacy_run(paths, &meta, limits, full);
                };
                let path = if cursor.legacy_estimated.is_some() {
                    cursor.path.clone().ok_or(NoExchangeRecorded)?
                } else {
                    let located = locate_run_session(self.run_backends(&meta)?, &meta)?;
                    if meta.backend == "opencode" {
                        return Err(IncrementalUnsupported.into());
                    }
                    let path = located
                        .session
                        .source
                        .location
                        .as_ref()
                        .map(|location| PathBuf::from(&location.locator))
                        .filter(|path| path.is_file())
                        .ok_or(NoExchangeRecorded)?;
                    cursor.located = Some(located);
                    cursor.requested = Some((meta.backend.clone(), id.to_owned()));
                    path
                };
                if cursor.legacy_estimated.is_none() && cursor.streaming {
                    let located = cursor.located.as_ref().ok_or(NoExchangeRecorded)?;
                    let scan =
                        self.session_peers(paths, &meta, located, Some(&mut cursor.peers))?;
                    cursor.legacy_estimated = Some(!scan.runs.is_empty() || scan.unknown.is_some());
                    cursor.legacy_start = crate::events::read_recorded(paths)
                        .ok()
                        .and_then(|rows| rows.into_iter().find(|row| row.kind == "dispatched"))
                        .map(|row| row.ts)
                        .or(Some(meta.start_timestamp));
                    cursor.path = Some(path.clone());
                }
                if cursor.legacy_estimated.is_none() {
                    // Capture the complete endpoint before decoding so concurrent
                    // appends are read on the next update rather than skipped.
                    let mut input = std::fs::File::open(&path)?;
                    let length = input.metadata()?.len();
                    input.seek(SeekFrom::Start(length.saturating_sub(RECORD_BYTES)))?;
                    let mut tail = Vec::new();
                    input.read_to_end(&mut tail)?;
                    let end = tail
                        .iter()
                        .rposition(|byte| *byte == b'\n')
                        .map_or(0, |last| {
                            length.saturating_sub(tail.len() as u64) + last as u64 + 1
                        });
                    let located = cursor.located.clone();
                    let exchange = self.read_legacy_run_from(
                        paths,
                        &meta,
                        limits,
                        located.as_ref(),
                        Some(cursor),
                        full,
                    );
                    cursor.legacy_start = crate::events::read_recorded(paths)
                        .ok()
                        .and_then(|events| {
                            events.into_iter().find(|event| event.kind == "dispatched")
                        })
                        .map(|event| event.ts)
                        .or(Some(meta.start_timestamp));
                    cursor.path = Some(path);
                    cursor.offset = end;
                    return exchange;
                }
                RunBoundary {
                    schema: BOUNDARY_SCHEMA.into(),
                    backend: meta.backend.clone(),
                    session_id: Some(id.into()),
                    path: Some(path),
                    offset: 0,
                    after_record: None,
                    record_mode: false,
                    end_record: None,
                    started_at: Some(meta.start_timestamp),
                    unavailable: None,
                    turn_id: None,
                    end: None,
                    end_path: None,
                    ended_at: None,
                }
            }
        };
        let located =
            if let Some(cached) = cursor.as_ref().and_then(|cursor| cursor.located.as_ref()) {
                cached.clone()
            } else {
                let located = locate_run_session(self.run_backends(&meta)?, &meta)?;
                if let Some(cursor) = cursor.as_deref_mut() {
                    cursor.located = Some(located.clone());
                    cursor.requested = Some((meta.backend.clone(), id.to_owned()));
                }
                located
            };
        let backend = self.origin_backend(&meta.backend, &located.origin);
        let backend = backend.get();
        let mut session = located.session.clone();
        anyhow::ensure!(
            boundary
                .session_id
                .as_deref()
                .is_none_or(|boundary_id| boundary_id == id || boundary_id == session.id)
                || (meta.mode == crate::RunMode::Fork && boundary.after_record.is_some()),
            "run exchange boundary belongs to another session"
        );
        if boundary.record_mode {
            if cursor.is_some() {
                return Err(IncrementalUnsupported.into());
            }
            return self.read_record_span(paths, &meta, &located, &boundary, limits, full);
        }
        let path = PathBuf::from(
            session
                .source
                .location
                .as_ref()
                .ok_or_else(|| anyhow!("exchange has no file source"))?
                .locator
                .clone(),
        );
        let mut input = std::fs::File::open(&path)
            .map_err(|error| anyhow!("open exchange recording {}: {error}", path.display()))?;
        let metadata = input.metadata()?;
        let length = metadata.len();
        let observed = metadata.modified().ok().map(|modified| (length, modified));
        let relocated = boundary.path.as_ref().is_some_and(|old| old != &path);
        let mut start = if relocated { 0 } else { boundary.offset };
        if let Some(cursor) = cursor.as_ref().filter(|cursor| cursor.path.is_some()) {
            anyhow::ensure!(
                cursor.path.as_ref() == Some(&path),
                "exchange recording changed while following"
            );
            if observed.is_some() && cursor.observed == observed {
                return Err(NoExchangeRecorded.into());
            }
            start = start.max(cursor.offset);
        }
        let inherited = if relocated && cursor.as_ref().is_none_or(|cursor| !cursor.inherited_found)
        {
            boundary.after_record.as_deref()
        } else {
            None
        };
        anyhow::ensure!(
            !relocated
                || inherited.is_some()
                || cursor.as_ref().is_some_and(|cursor| cursor.path.is_some()),
            "fork recording has no inherited record boundary"
        );
        let captured_end = boundary.end.filter(|_| {
            boundary
                .end_path
                .as_ref()
                .is_none_or(|end_path| end_path == &path)
        });
        let mut end = captured_end.unwrap_or(length).min(length);
        if crate::codex::is_app_server(&meta) && boundary.turn_id.is_none() && !legacy {
            return Err(PendingTurn("the Codex turn is not confirmed").into());
        }
        let ended_at = boundary
            .ended_at
            .or(paths.read_exit_unchecked()?.map(|exit| exit.end_timestamp));
        let store = store_of(paths)?;
        let known = cursor.as_deref_mut().map(|cursor| &mut cursor.peers);
        for (candidate, other) in self
            .session_peers(paths, &meta, &located, known)?
            .complete()?
        {
            if let Some(next) = peer_boundary(&candidate, &other)? {
                let later = next.offset > start
                    || next.started_at.unwrap_or(other.start_timestamp)
                        > boundary.started_at.unwrap_or(meta.start_timestamp);
                if next.path.as_ref() == Some(&path) && next.offset >= start && later {
                    end = end.min(next.offset);
                }
            }
        }
        anyhow::ensure!(
            start <= length && start <= end,
            "run recording was truncated or its boundary is invalid"
        );
        if start > 0 {
            input.seek(SeekFrom::Start(start - 1))?;
            let mut preceding = [0];
            input.read_exact(&mut preceding)?;
            if preceding[0] != b'\n' {
                input.seek(SeekFrom::Start(start))?;
                let mut skipped = Vec::new();
                let count = std::io::BufReader::new((&mut input).take(end - start))
                    .read_until(b'\n', &mut skipped)?;
                start += count as u64;
            }
        }
        let mut found_inherited = inherited.is_none();
        let mut in_turn =
            boundary.turn_id.is_none() || cursor.as_ref().is_some_and(|cursor| cursor.in_turn);
        let mut found_turn = in_turn || cursor.as_ref().is_some_and(|cursor| cursor.found_turn);
        let mut complete = false;
        let prefix = cursor
            .as_deref_mut()
            .filter(|cursor| cursor.streaming)
            .map_or_else(Vec::new, |cursor| std::mem::take(&mut cursor.partial));
        anyhow::ensure!(
            start + prefix.len() as u64 <= end,
            "run recording was truncated while a record was incomplete"
        );
        input.seek(SeekFrom::Start(start + prefix.len() as u64))?;
        let remaining = end - start - prefix.len() as u64;
        let mut reader =
            std::io::BufReader::new(std::io::Cursor::new(prefix).chain(input.take(remaining)));
        let mut position = start;
        let mut line = Vec::new();
        let mut batch = Vec::new();
        let mut more = false;
        loop {
            line.clear();
            let size = reader
                .by_ref()
                .take(RECORD_BYTES + 1)
                .read_until(b'\n', &mut line)?;
            if size == 0 {
                break;
            }
            anyhow::ensure!(
                size as u64 <= RECORD_BYTES,
                "exchange record exceeds its read bound"
            );
            if streaming && position > start && position - start + size as u64 > RECORDING_BYTES {
                more = true;
                if let Some(cursor) = cursor.as_deref_mut() {
                    cursor.partial = line.clone();
                }
                break;
            }
            let line_start = position;
            if line.last() != Some(&b'\n') {
                if streaming {
                    if let Some(cursor) = cursor.as_deref_mut() {
                        cursor.partial = line.clone();
                    }
                }
                break;
            }
            position += size as u64;
            let Ok(value) = serde_json::from_slice::<Value>(&line) else {
                if streaming && found_inherited && in_turn {
                    batch.extend_from_slice(&line);
                }
                continue;
            };
            if !found_inherited {
                if record_id(&value) == inherited {
                    start = position;
                    found_inherited = true;
                }
                continue;
            }
            let payload = &value["payload"];
            let native_start = value["type"] == "event_msg"
                && matches!(
                    payload["type"].as_str(),
                    Some("task_started" | "turn_started")
                )
                || value["type"] == "turn_context";
            if let Some(turn) = &boundary.turn_id {
                if native_start && payload["turn_id"].as_str().is_some() {
                    if payload["turn_id"].as_str() == Some(turn) {
                        if !found_turn {
                            start = line_start;
                            found_turn = true;
                            in_turn = true;
                        }
                    } else if in_turn {
                        end = line_start;
                        complete = true;
                        break;
                    }
                }
                if !in_turn {
                    continue;
                }
                if value["type"] == "event_msg"
                    && matches!(
                        payload["type"].as_str(),
                        Some("task_complete" | "turn_complete" | "turn_aborted")
                    )
                    && payload["turn_id"].as_str() == Some(turn)
                {
                    end = position;
                    complete = true;
                    if streaming {
                        batch.extend_from_slice(&line);
                    }
                    break;
                }
            }
            if ended_at.is_some_and(|ended| {
                value["timestamp"]
                    .as_str()
                    .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
                    .is_some_and(|ts| ts.with_timezone(&Utc) > ended)
            }) {
                end = line_start;
                complete = true;
                break;
            }
            if streaming {
                batch.extend_from_slice(&line);
            }
        }
        end = end.min(position);
        if let Some(cursor) = cursor.as_deref_mut() {
            cursor.path = Some(path.clone());
            cursor.offset = end;
            cursor.in_turn = in_turn;
            cursor.found_turn = found_turn;
            cursor.inherited_found = found_inherited;
            cursor.complete = complete || captured_end.is_some_and(|captured| end >= captured);
            cursor.more = more && !cursor.complete;
            cursor.observed = observed.filter(|_| found_inherited && found_turn && !cursor.more);
        }
        anyhow::ensure!(
            found_inherited,
            "fork's inherited record boundary is absent"
        );
        if !found_turn {
            return Err(PendingTurn("the confirmed Codex turn has not been recorded yet").into());
        }
        // Materialize only bounded source bytes for the native tapes decoder.
        // Header records carry format metadata; message history is excluded.
        let mut input = std::fs::File::open(&path)?;
        let mut header = cursor
            .as_ref()
            .and_then(|cursor| cursor.header.clone())
            .unwrap_or_default();
        if !streaming || cursor.as_ref().is_none_or(|cursor| cursor.header.is_none()) {
            std::io::BufReader::new((&mut input).take(64 * 1024)).read_until(b'\n', &mut header)?;
            if !serde_json::from_slice::<Value>(&header).is_ok_and(|value| {
                matches!(value["type"].as_str(), Some("session_meta" | "session"))
            }) {
                header.clear();
            }
            if streaming {
                if let Some(cursor) = cursor.as_deref_mut() {
                    cursor.header = Some(header.clone());
                }
            }
        }
        let budget = if streaming {
            RECORDING_BYTES
        } else {
            RECORDING_BYTES.saturating_sub(header.len() as u64)
        };
        let clipped = end.saturating_sub(start) > budget;
        let mut copied_start = start.max(end.saturating_sub(budget));
        input.seek(SeekFrom::Start(copied_start))?;
        if copied_start > start {
            let mut skip = Vec::new();
            let size = std::io::BufReader::new((&mut input).take(end - copied_start))
                .read_until(b'\n', &mut skip)?;
            copied_start += size as u64;
        }
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let directory = store.root().join("exchange-cache");
        std::fs::create_dir_all(&directory)?;
        let snapshot_path = directory.join(format!(
            "{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        use std::os::unix::fs::OpenOptionsExt;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&snapshot_path)?;
        let snapshot = Snapshot(snapshot_path);
        output.write_all(&header)?;
        if streaming {
            output.write_all(&batch)?;
        } else {
            input.seek(SeekFrom::Start(copied_start))?;
            std::io::copy(
                &mut input.take(end.saturating_sub(copied_start)),
                &mut output,
            )?;
        }
        drop(output);
        session.source.location = Some(serde_json::from_value(
            serde_json::json!({"locator":snapshot.0,"member":null,"container":null}),
        )?);
        let full_backend: Box<dyn Backend>;
        let decoder = if streaming {
            full_backend = match meta.backend.as_str() {
                "claude" => Box::new(
                    backend::claude::ClaudeBackend::new(store.root())
                        .with_read_bytes(RECORDING_BYTES + 64 * 1024),
                ),
                "codex" => Box::new(
                    backend::codex::CodexBackend::new(store.root())
                        .with_read_bytes(RECORDING_BYTES + 64 * 1024),
                ),
                "pi" => Box::new(
                    backend::pi::PiBackend::new(store.root())
                        .with_read_bytes(RECORDING_BYTES + 64 * 1024),
                ),
                _ => return Err(IncrementalUnsupported.into()),
            };
            full_backend.as_ref()
        } else {
            backend
        };
        let mut transcript = decoder.transcript(&session, limits.tail)?;
        for turn in &mut transcript.turns {
            if let Some(record) = &mut turn.record_ref {
                record.domain = format!("file:{}", path.display());
                if let Some(span) = &mut record.span {
                    span.start = copied_start + span.start.saturating_sub(header.len() as u64);
                    span.end = copied_start + span.end.saturating_sub(header.len() as u64);
                }
            }
        }
        if streaming
            && cursor
                .as_ref()
                .is_some_and(|cursor| cursor.legacy_estimated == Some(true))
        {
            let from = cursor
                .as_ref()
                .and_then(|cursor| cursor.legacy_start)
                .unwrap_or(meta.start_timestamp);
            transcript
                .turns
                .retain(|turn| turn.ts.is_some_and(|ts| ts >= from));
        }
        let mut exchange = from_updates(transcript, limits, cursor.as_deref_mut(), full)?;
        exchange.model = None;
        if cursor
            .as_ref()
            .is_some_and(|cursor| cursor.legacy_estimated == Some(true))
        {
            exchange.estimated = true;
            exchange.entries.retain(|entry| {
                entry.ts.is_some_and(|ts| {
                    ts >= cursor
                        .as_ref()
                        .and_then(|cursor| cursor.legacy_start)
                        .unwrap_or(meta.start_timestamp)
                })
            });
        }
        if clipped {
            exchange
                .notes
                .push("earlier bytes of this run's recording are not shown".into());
        }
        if exchange.entries.is_empty() {
            return Err(NoExchangeRecorded.into());
        }
        Ok(exchange)
    }

    fn read_legacy_run(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
        limits: Limits,
        full: bool,
    ) -> Result<Exchange> {
        self.read_legacy_run_from(paths, meta, limits, None, None, full)
    }

    fn read_legacy_run_from(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
        limits: Limits,
        cached: Option<&Located>,
        mut cursor: Option<&mut RunCursor>,
        full: bool,
    ) -> Result<Exchange> {
        meta.session_id.as_deref().ok_or(NoExchangeRecorded)?;
        let located = match cached {
            Some(located) => located.clone(),
            None => locate_run_session(self.run_backends(meta)?, meta)?,
        };
        let backend = self.origin_backend(&meta.backend, &located.origin);
        let backend = backend.get();
        let session = located.session.clone();
        // A peer whose session cannot be established may share it, so the
        // attribution is estimated rather than claimed exclusive.
        let known = cursor.as_deref_mut().map(|cursor| &mut cursor.peers);
        let scan = self.session_peers(paths, meta, &located, known)?;
        let shared = !scan.runs.is_empty() || scan.unknown.is_some();
        if let Some(cursor) = cursor.as_deref_mut() {
            cursor.legacy_estimated = Some(shared);
        }
        if !shared {
            let transcript = backend.transcript(&session, limits.tail)?;
            let exchange = from_updates(transcript, limits, cursor, full)?;
            if exchange.entries.is_empty() {
                return Err(NoExchangeRecorded.into());
            }
            return Ok(exchange);
        }
        let events = crate::events::read_recorded(paths).ok();
        let start = events
            .as_ref()
            .and_then(|events| events.iter().find(|event| event.kind == "dispatched"))
            .map_or(meta.start_timestamp, |event| event.ts);
        let end = events
            .as_ref()
            .and_then(|events| {
                events
                    .iter()
                    .find(|event| crate::events::is_terminal(&event.kind))
            })
            .map(|event| event.ts)
            .or(paths
                .read_exit_unchecked()
                .ok()
                .flatten()
                .map(|exit| exit.end_timestamp))
            .unwrap_or_else(Utc::now);
        let mut sink = TimedTurns {
            session: Some(session.clone()),
            turns: std::collections::VecDeque::new(),
            start,
            end,
            total: 0,
            limit: limits.tail,
        };
        backend.stream_transcript(&session, None, &mut |turn| {
            agent_tapes_core::TurnSink::turn(&mut sink, turn)
        })?;
        if sink.total == 0 {
            return Err(NoExchangeRecorded.into());
        }
        let earlier = sink.total.saturating_sub(sink.turns.len());
        let transcript = Transcript::new(
            sink.session.ok_or(NoExchangeRecorded)?,
            sink.turns.into_iter().collect(),
            agent_tapes_core::model::Truncation::default(),
            None,
            Vec::new(),
        );
        if let Some(cursor) = cursor
            .as_deref_mut()
            .filter(|cursor| cursor.retained.is_some())
        {
            cursor.earlier += earlier;
        }
        let mut exchange = from_updates(transcript, limits, cursor, full)?;
        exchange.earlier = earlier;
        exchange.model = None;
        exchange.estimated = true;
        if exchange.entries.is_empty() {
            return Err(NoExchangeRecorded.into());
        }
        Ok(exchange)
    }

    fn read_record_span(
        &self,
        paths: &crate::RunPaths,
        meta: &crate::RunMeta,
        located: &Located,
        boundary: &RunBoundary,
        limits: Limits,
        full: bool,
    ) -> Result<Exchange> {
        let backend = self.origin_backend(&meta.backend, &located.origin);
        let backend = backend.get();
        let session = &located.session;
        let mut ends: BTreeSet<String> = boundary.end_record.iter().cloned().collect();
        for (candidate, other) in self.session_peers(paths, meta, located, None)?.complete()? {
            if let Some(next) = peer_boundary(&candidate, &other)? {
                if next.started_at.unwrap_or(other.start_timestamp)
                    > boundary.started_at.unwrap_or(meta.start_timestamp)
                {
                    ends.extend(next.after_record);
                }
            }
        }
        let ended_at = boundary
            .ended_at
            .or(paths.read_exit_unchecked()?.map(|exit| exit.end_timestamp));
        let mut turns = std::collections::VecDeque::new();
        let mut found = boundary.after_record.is_none();
        let mut started = found;
        let mut reached_end: Option<String> = None;
        let mut total = 0usize;
        let empty = boundary.after_record.is_some() && boundary.after_record == boundary.end_record;
        if !empty {
            let read = backend.stream_transcript(session, None, &mut |turn| {
                let id = turn.native_id.as_deref().or_else(|| {
                    turn.record_ref
                        .as_ref()
                        .and_then(|record| record.native_id.as_deref())
                });
                if !started {
                    if id == boundary.after_record.as_deref() {
                        found = true;
                        return Ok(());
                    }
                    if !found {
                        return Ok(());
                    }
                    started = true;
                }
                if reached_end.as_deref().is_some_and(|end| id != Some(end)) {
                    return Err(SpanComplete.into());
                }
                if ended_at.is_some_and(|end| turn.ts.is_some_and(|ts| ts > end)) {
                    return Err(SpanComplete.into());
                }
                if ended_at.is_some() && ends.is_empty() && turn.ts.is_none() {
                    return Ok(());
                }
                if reached_end.is_none() {
                    reached_end = id.filter(|id| ends.contains(*id)).map(str::to_owned);
                }
                total += 1;
                turns.push_back(turn);
                if turns.len() > limits.tail {
                    turns.pop_front();
                }
                Ok(())
            });
            if let Err(error) = read {
                if error.downcast_ref::<SpanComplete>().is_none() {
                    return Err(error);
                }
            }
            anyhow::ensure!(found, "run's native record boundary is absent");
        }
        if full {
            let earlier = total.saturating_sub(turns.len());
            let transcript = Transcript::new(
                session.clone(),
                turns.into_iter().collect(),
                agent_tapes_core::model::Truncation::default(),
                None,
                Vec::new(),
            );
            let mut exchange = from_updates(transcript, limits, None, true)?;
            exchange.earlier = earlier;
            return Ok(exchange);
        }
        let mut exchange = Exchange {
            estimated: false,
            harness: meta.backend.clone(),
            session: session.id.clone(),
            model: None,
            earlier: total.saturating_sub(turns.len()),
            entries: Vec::new(),
            omitted: BTreeMap::new(),
            notes: Vec::new(),
        };
        let mut pending = HashMap::new();
        for turn in turns {
            exchange.admit(&turn, limits, &mut pending);
        }
        if exchange.entries.is_empty() {
            return Err(NoExchangeRecorded.into());
        }
        Ok(exchange)
    }
}

struct TimedTurns {
    session: Option<agent_tapes_core::model::Session>,
    turns: std::collections::VecDeque<Turn>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    total: usize,
    limit: usize,
}
impl agent_tapes_core::TurnSink for TimedTurns {
    fn session(&mut self, session: &agent_tapes_core::model::Session) -> Result<()> {
        self.session = Some(session.clone());
        Ok(())
    }
    fn turn(&mut self, turn: Turn) -> Result<()> {
        if turn.ts.is_some_and(|ts| ts >= self.start && ts <= self.end) {
            self.total += 1;
            self.turns.push_back(turn);
            if self.turns.len() > self.limit {
                self.turns.pop_front();
            }
        }
        Ok(())
    }
}

/// Whether a read failed because the store holds no such session, which for
/// a run that has just started means its agent has not written yet.
pub fn is_not_found(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ResolveError>(),
        Some(ResolveError::NotFound { .. })
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct Exchange {
    /// Attribution uses recorded run times because its session is shared and
    /// no readable source boundary is available.
    pub estimated: bool,
    pub harness: String,
    pub session: String,
    pub model: Option<String>,
    pub entries: Vec<Entry>,
    /// Turns recorded before the window this read covered.
    pub earlier: usize,
    /// Turns inside the window the exchange leaves out, counted by kind.
    pub omitted: BTreeMap<String, usize>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Entry {
    /// Stable source record and normalized part, independent of the tail window.
    pub id: String,
    pub ts: Option<DateTime<Utc>>,
    pub body: Body,
    /// Additional recorded content retained by full-mode readers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Details>,
}

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Details {
    pub thought: bool,
    pub arguments: Option<Value>,
    /// The normalized row carries evidence of source-side text clipping.
    pub elided: bool,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Body {
    Message(Message),
    Tool(ToolAction),
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Message {
    pub speaker: Speaker,
    pub text: String,
    /// Characters cut from the end of `text` by the read's limit.
    pub omitted_chars: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Speaker {
    Operator,
    Assistant,
}

impl Speaker {
    pub fn label(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Assistant => "assistant",
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ToolAction {
    pub name: String,
    /// The call's arguments reduced to one line.
    pub input: String,
    /// Absent while the call is unanswered.
    pub result: Option<ToolResult>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ToolResult {
    pub text: String,
    pub error: bool,
}

impl Exchange {
    fn from_stream(
        mut transcript: Transcript,
        limits: Limits,
        pending: &mut HashMap<String, Entry>,
    ) -> Result<Self> {
        let turns = std::mem::take(&mut transcript.turns);
        let mut exchange = Self::from_transcript(
            Transcript {
                turns: Vec::new(),
                ..transcript
            },
            limits,
        );
        for turn in turns {
            anyhow::ensure!(
                turn.text.len() <= RECORD_BYTES as usize,
                "exchange record exceeds its read bound"
            );
            let details = recorded_details(&turn);
            if details.thought {
                if !turn.text.is_empty() {
                    exchange.entries.push(Entry {
                        id: entry_id(&turn),
                        ts: turn.ts,
                        details: Some(details),
                        body: Body::Message(Message {
                            speaker: Speaker::Assistant,
                            text: turn.text,
                            omitted_chars: 0,
                        }),
                    });
                }
                continue;
            }
            if !matches!(turn.role, Role::Tool) && turn.kind != TurnKind::Tool {
                let before = exchange.entries.len();
                exchange.admit(&turn, limits, &mut HashMap::new());
                if exchange.entries.len() > before {
                    if let Body::Message(message) = &mut exchange.entries.last_mut().unwrap().body {
                        message.text = turn.text;
                        message.omitted_chars = turn.text_chars.map_or(0, |total| {
                            total.saturating_sub(message.text.chars().count())
                        });
                    }
                    exchange.entries.last_mut().unwrap().details = Some(details);
                }
                continue;
            }
            let record = match &turn.tool {
                Some(event) => tool_from_event(event),
                None => tool_from_text(&turn.text),
            };
            match record {
                ToolRecord::Call { id, name, input } => {
                    let mut entry = Entry {
                        id: entry_id(&turn),
                        ts: turn.ts,
                        details: Some(details),
                        body: Body::Tool(ToolAction {
                            name,
                            input,
                            result: inline_result_full(&turn),
                        }),
                    };
                    if let Some(id) = id {
                        if let Some(previous) = pending.remove(&id) {
                            entry.id = previous.id;
                            entry.ts = previous.ts;
                            if let (Some(current), Some(previous)) =
                                (&mut entry.details, previous.details)
                            {
                                if current.arguments.is_none() {
                                    current.arguments = previous.arguments;
                                }
                                current.elided |= previous.elided;
                            }
                        }
                        if matches!(&entry.body, Body::Tool(tool) if tool.result.is_none()) {
                            pending.insert(id, entry.clone());
                        }
                    }
                    exchange.entries.push(entry);
                }
                ToolRecord::Result { id, mut result } => {
                    if let Some(text) = full_output(&turn.text) {
                        result.text = text;
                    }
                    let mut entry =
                        id.and_then(|id| pending.remove(&id))
                            .unwrap_or_else(|| Entry {
                                id: entry_id(&turn),
                                ts: turn.ts,
                                details: Some(details.clone()),
                                body: Body::Tool(ToolAction {
                                    name: "result".into(),
                                    input: String::new(),
                                    result: None,
                                }),
                            });
                    if let Body::Tool(tool) = &mut entry.body {
                        tool.result = Some(result);
                    }
                    entry.details.get_or_insert_with(Details::default).elided |= details.elided;
                    exchange.entries.push(entry);
                }
            }
        }
        let mut positions = HashMap::new();
        let mut entries = Vec::new();
        for entry in exchange.entries {
            if let Some(index) = positions.get(&entry.id).copied() {
                entries[index] = entry;
            } else {
                positions.insert(entry.id.clone(), entries.len());
                entries.push(entry);
            }
        }
        exchange.entries = entries;
        Ok(exchange)
    }

    fn from_transcript(transcript: Transcript, limits: Limits) -> Self {
        let Transcript {
            session,
            turns,
            truncation,
            notes,
            ..
        } = transcript;
        let mut exchange = Self {
            estimated: false,
            harness: session.harness().to_owned(),
            session: session.id.clone(),
            model: session.model.as_ref().map(|model| model.identity()),
            entries: Vec::new(),
            earlier: truncation.window.map_or(0, |window| window.omitted),
            omitted: BTreeMap::new(),
            notes,
        };
        let mut pending: HashMap<String, usize> = HashMap::new();
        let folded = if exchange.harness == "codex" {
            command_wrappers(&turns)
        } else {
            BTreeSet::new()
        };
        for (index, turn) in turns.iter().enumerate() {
            if !folded.contains(&index) {
                exchange.admit(turn, limits, &mut pending);
            }
        }
        if !folded.is_empty() {
            exchange
                .omitted
                .insert("command wrapper".into(), folded.len());
        }
        exchange
    }

    fn admit(&mut self, turn: &Turn, limits: Limits, pending: &mut HashMap<String, usize>) {
        let speaker = match (&turn.role, turn.kind) {
            (Role::Tool, _) | (_, TurnKind::Tool) => {
                self.admit_tool(turn, pending);
                return;
            }
            (Role::User, TurnKind::Operator | TurnKind::Unknown) => Speaker::Operator,
            (Role::Assistant, _) => Speaker::Assistant,
            _ => {
                *self
                    .omitted
                    .entry(turn.kind.label().to_owned())
                    .or_default() += 1;
                return;
            }
        };
        let text = turn.text.trim();
        if text.is_empty() {
            return;
        }
        let total = text.chars().count();
        let kept: String = text.chars().take(limits.message_chars).collect();
        self.entries.push(Entry {
            id: entry_id(turn),
            ts: turn.ts,
            details: None,
            body: Body::Message(Message {
                speaker,
                text: kept,
                omitted_chars: total.saturating_sub(limits.message_chars),
            }),
        });
    }

    fn admit_tool(&mut self, turn: &Turn, pending: &mut HashMap<String, usize>) {
        let event = match &turn.tool {
            Some(event) => tool_from_event(event),
            None => tool_from_text(&turn.text),
        };
        match event {
            ToolRecord::Call { id, name, input } => {
                if let Some(id) = id {
                    pending.insert(id, self.entries.len());
                }
                self.entries.push(Entry {
                    id: entry_id(turn),
                    ts: turn.ts,
                    details: None,
                    body: Body::Tool(ToolAction {
                        name,
                        input,
                        result: inline_result(turn),
                    }),
                });
            }
            ToolRecord::Result { id, result } => {
                let call = id.and_then(|id| pending.remove(&id));
                match call.and_then(|index| self.entries.get_mut(index)) {
                    Some(Entry {
                        body: Body::Tool(action),
                        ..
                    }) => action.result = Some(result),
                    _ => self.entries.push(Entry {
                        id: entry_id(turn),
                        ts: turn.ts,
                        details: None,
                        body: Body::Tool(ToolAction {
                            name: "result".into(),
                            input: String::new(),
                            result: Some(result),
                        }),
                    }),
                }
            }
        }
    }

    /// The newest entry, as one line.
    pub fn latest(&self, width: usize) -> Option<String> {
        let entry = self.entries.last()?;
        Some(match &entry.body {
            Body::Message(message) => fit(
                &format!("{}: {}", message.speaker.label(), collapse(&message.text)),
                width,
            ),
            Body::Tool(action) => fit(&tool_line(action), width),
        })
    }
}

fn recorded_details(turn: &Turn) -> Details {
    let raw = (turn.role == Role::Tool || turn.kind == TurnKind::Tool)
        .then(|| serde_json::from_str::<Value>(&turn.text).ok())
        .flatten();
    let arguments = raw.as_ref().and_then(|raw| {
        let encoded = raw["type"] == "function_call"
            || turn
                .tool
                .as_ref()
                .is_some_and(|tool| tool.subtype == "function_call");
        let value = if encoded {
            raw.get("arguments")
        } else {
            let source = raw
                .get("state")
                .filter(|state| state.is_object())
                .unwrap_or(raw);
            ["input", "arguments", "args", "command"]
                .into_iter()
                .find_map(|key| source.get(key))
        }?
        .clone();
        match value {
            Value::Null => None,
            Value::String(text) if encoded => {
                Some(serde_json::from_str(&text).unwrap_or(Value::String(text)))
            }
            value => Some(value),
        }
    });
    Details {
        thought: turn.role == Role::Reasoning || turn.kind == TurnKind::Reasoning,
        arguments,
        elided: turn.text_truncated == Some(true)
            || raw
                .as_ref()
                .is_some_and(|raw| raw["truncated"] == true || raw["truncated"] == 1),
    }
}

fn full_output(text: &str) -> Option<String> {
    let value: Value = serde_json::from_str(text).ok()?;
    let value = value
        .get("state")
        .filter(|state| state.is_object())
        .unwrap_or(&value);
    let keys = if value["status"] == "error" {
        [
            "error",
            "output",
            "content",
            "result",
            "aggregated_output",
            "aggregatedOutput",
        ]
    } else {
        [
            "content",
            "output",
            "result",
            "aggregated_output",
            "aggregatedOutput",
            "error",
        ]
    };
    keys.into_iter()
        .find_map(|key| value.get(key).filter(|value| !value.is_null()))
        .map(|value| {
            plain_output(
                &value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned),
            )
        })
}

fn inline_result_full(turn: &Turn) -> Option<ToolResult> {
    let mut result = inline_result(turn)?;
    if let Some(text) = full_output(&turn.text) {
        result.text = text;
    }
    Some(result)
}

fn inline_result(turn: &Turn) -> Option<ToolResult> {
    let event = turn.tool.as_ref()?;
    let complete = matches!(
        event.subtype.as_str(),
        "CommandExecution" | "commandExecution"
    ) && matches!(
        event.status.as_deref(),
        Some("completed" | "failed" | "error")
    );
    if event.output.is_none() && !complete {
        return None;
    }
    let value = serde_json::from_str::<Value>(&turn.text).ok();
    let failed_exit = value
        .as_ref()
        .and_then(|value| value.get("exit_code").or_else(|| value.get("exitCode")))
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0);
    Some(ToolResult {
        text: event
            .output
            .as_ref()
            .map_or_else(String::new, |output| plain_output(&output.preview)),
        error: failed_exit || matches!(event.status.as_deref(), Some("failed" | "error")),
    })
}

fn code_command_wrapper(event: &ToolEvent) -> bool {
    event.kind == EventKind::ToolCall
        && event
            .name
            .as_deref()
            .is_some_and(|name| name == "exec" || name.ends_with(".exec"))
        && event
            .arguments
            .as_ref()
            .is_some_and(|args| args.preview.contains("tools.exec_command"))
}

/// Native command items carry execution and result evidence. An enclosing
/// code-mode call and its receipt do not add another command execution.
fn command_wrappers(turns: &[Turn]) -> BTreeSet<usize> {
    let mut folded = BTreeSet::new();
    for (index, turn) in turns.iter().enumerate() {
        let Some(wrapper) = turn
            .tool
            .as_ref()
            .filter(|event| code_command_wrapper(event))
        else {
            continue;
        };
        let end = turns
            .iter()
            .enumerate()
            .skip(index + 1)
            .find(|(_, turn)| {
                turn.tool.as_ref().is_some_and(|event| {
                    event.kind == EventKind::ToolResult
                        && wrapper.call_id.is_some()
                        && event.call_id == wrapper.call_id
                })
            })
            .map(|(index, _)| index);
        if turns[index + 1..end.unwrap_or(turns.len())]
            .iter()
            .any(|turn| {
                turn.tool.as_ref().is_some_and(|event| {
                    matches!(
                        event.subtype.as_str(),
                        "CommandExecution" | "commandExecution"
                    )
                })
            })
        {
            folded.insert(index);
            if let Some(end) = end {
                folded.insert(end);
            }
        }
    }
    folded
}

fn entry_id(turn: &Turn) -> String {
    match &turn.record_ref {
        Some(record) => format!(
            "{}:{:?}:{:?}:{}",
            record.domain,
            record.span.as_ref().map(|span| span.start),
            record.native_id,
            record.part_index
        ),
        None => format!("turn:{}", turn.ordinal),
    }
}

enum ToolRecord {
    Call {
        id: Option<String>,
        name: String,
        input: String,
    },
    Result {
        id: Option<String>,
        result: ToolResult,
    },
}

fn tool_from_event(event: &ToolEvent) -> ToolRecord {
    match event.kind {
        EventKind::ToolCall => ToolRecord::Call {
            id: event.call_id.clone(),
            name: if matches!(
                event.subtype.as_str(),
                "CommandExecution" | "commandExecution"
            ) {
                "command".into()
            } else {
                event.name.clone().unwrap_or_else(|| event.subtype.clone())
            },
            input: event
                .arguments
                .as_ref()
                .map_or_else(String::new, |arguments| {
                    if code_command_wrapper(event) {
                        let declarations: Vec<_> = event
                            .invocations
                            .iter()
                            .filter_map(|invocation| {
                                let program = invocation.program.as_ref()?;
                                let mut words = vec![program.clone()];
                                words.extend(invocation.subcommand.iter().cloned());
                                words.extend(
                                    invocation.arguments.iter().map(|arg| arg.text.clone()),
                                );
                                Some(words.join(" "))
                            })
                            .collect();
                        if declarations.is_empty() {
                            "code-mode exec".into()
                        } else {
                            format!("declared: {}", declarations.join("; "))
                        }
                    } else if matches!(
                        event.subtype.as_str(),
                        "CommandExecution" | "commandExecution"
                    ) {
                        command_input(&arguments.preview)
                    } else {
                        summarize_input(&arguments.preview)
                    }
                }),
        },
        EventKind::ToolResult => ToolRecord::Result {
            id: event.call_id.clone(),
            result: ToolResult {
                text: event
                    .output
                    .as_ref()
                    .map_or_else(String::new, |output| plain_output(&output.preview)),
                error: event.status.as_deref() == Some("error"),
            },
        },
    }
}

fn command_input(text: &str) -> String {
    let Ok(Value::Array(argv)) = serde_json::from_str(text) else {
        return summarize_input(text);
    };
    let words: Option<Vec<_>> = argv.iter().map(Value::as_str).collect();
    let Some(words) = words else {
        return collapse(text);
    };
    if words.len() == 3
        && matches!(words[1], "-c" | "-lc")
        && matches!(
            std::path::Path::new(words[0])
                .file_name()
                .and_then(|name| name.to_str()),
            Some("sh" | "bash" | "zsh")
        )
    {
        return collapse(words[2]);
    }
    words
        .into_iter()
        .map(|word| {
            if word.chars().any(char::is_whitespace) {
                serde_json::to_string(word).unwrap()
            } else {
                word.into()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A tool turn whose reader attached no event keeps the harness envelope as
/// its text: Claude's `tool_use`/`tool_result`, Codex's `function_call`
/// family, and Pi's `toolCall`/`toolResult` are read from there.
fn tool_from_text(text: &str) -> ToolRecord {
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return ToolRecord::Call {
            id: None,
            name: "tool".into(),
            input: collapse(text),
        };
    };
    let string = |keys: &[&str]| {
        keys.iter()
            .find_map(|key| value.get(*key))
            .filter(|found| !found.is_null())
    };
    let kind = value["type"].as_str().unwrap_or_default();
    let is_result = matches!(kind, "tool_result" | "function_call_output" | "toolResult")
        || value.get("output").is_some()
        || value.get("tool_use_id").is_some();
    if is_result {
        let output = string(&["content", "output", "result"])
            .map(|found| {
                found
                    .as_str()
                    .map_or_else(|| found.to_string(), str::to_owned)
            })
            .unwrap_or_default();
        ToolRecord::Result {
            id: string(&["tool_use_id", "call_id", "toolCallId", "id"])
                .and_then(Value::as_str)
                .map(str::to_owned),
            result: ToolResult {
                text: plain_output(&output),
                error: value["is_error"].as_bool() == Some(true)
                    || value["isError"].as_bool() == Some(true),
            },
        }
    } else {
        let input = string(&["input", "arguments", "args"])
            .map(|found| {
                found
                    .as_str()
                    .map_or_else(|| found.to_string(), str::to_owned)
            })
            .unwrap_or_default();
        ToolRecord::Call {
            id: string(&["call_id", "id"])
                .and_then(Value::as_str)
                .map(str::to_owned),
            name: value["name"]
                .as_str()
                .unwrap_or(if kind.is_empty() { "tool" } else { kind })
                .to_owned(),
            input: summarize_input(&input),
        }
    }
}

/// The argument a person would name the call by, when the arguments carry a
/// recognizable one; otherwise the arguments on one line.
fn summarize_input(arguments: &str) -> String {
    const NAMED: [&str; 10] = [
        "command",
        "cmd",
        "file_path",
        "path",
        "pattern",
        "query",
        "url",
        "description",
        "prompt",
        "message",
    ];
    match serde_json::from_str::<Value>(arguments) {
        Ok(Value::Object(map)) => NAMED
            .iter()
            .find_map(|key| map.get(*key).and_then(Value::as_str))
            .map(collapse)
            .unwrap_or_else(|| collapse(&Value::Object(map).to_string())),
        Ok(Value::String(text)) => collapse(&text),
        Ok(other) => collapse(&other.to_string()),
        Err(_) => collapse(arguments),
    }
}

/// Tool output as text: a Claude result carries its text in a list of
/// content blocks, which reads as the blocks' text joined.
fn plain_output(output: &str) -> String {
    if let Ok(Value::Array(blocks)) = serde_json::from_str::<Value>(output) {
        let texts: Vec<&str> = blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect();
        if !texts.is_empty() {
            return texts.join("\n");
        }
    }
    output.to_owned()
}

/// Terminal-safe run text. Newlines are retained, tabs expand to four-cell
/// stops, and control characters (including ESC and C1) become visible text.
/// Surfaces apply their own terminal styling only after this boundary.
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

pub(crate) fn tool_line(action: &ToolAction) -> String {
    let mut line = format!("⚙ {}", action.name);
    if !action.input.is_empty() {
        line.push(' ');
        line.push_str(&action.input);
    }
    match &action.result {
        None => line.push_str(" …"),
        Some(result) => {
            let first = result
                .text
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or_default();
            let mark = if result.error { "✗" } else { "→" };
            line.push_str(&format!(" {mark} {}", collapse(first)));
            let lines = result
                .text
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
            if lines > 1 {
                line.push_str(&format!(" (+{} lines)", lines - 1));
            }
        }
    }
    line.trim_end().to_owned()
}

/// What a rendered line is, so a surface can style it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineKind {
    /// A message header: the speaker and the time.
    Speaker(Speaker),
    /// Message text, wrapped.
    Text,
    Tool,
    /// A pending tool call.
    ToolPending,
    ToolError,
    Note,
    Blank,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub kind: LineKind,
    pub text: String,
    pub position: Position,
}

/// A content coordinate: the entry, its rendered part and a byte offset in
/// sanitized text. It is stable across appends and width changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub entry: String,
    pub part: usize,
    pub offset: usize,
}

const INDENT: &str = "  ";

/// The exchange as lines at most `width` columns wide. Messages open with a
/// speaker header and wrap under a two-column indent; tool actions take one
/// line each; the read's bounds and omissions read as notes.
pub fn lines(exchange: &Exchange, width: usize) -> Vec<Line> {
    let indent = " ".repeat(width.min(INDENT.len()));
    let mut lines = Vec::new();
    let mut push = |kind, text: String, entry: &str, part, offset| {
        lines.push(Line {
            kind,
            text,
            position: Position {
                entry: entry.into(),
                part,
                offset,
            },
        });
    };
    if exchange.earlier > 0 {
        push(
            LineKind::Note,
            fit(
                &format!("… {} earlier turns not shown", exchange.earlier),
                width,
            ),
            "earlier",
            0,
            0,
        );
    }
    if !exchange.omitted.is_empty() {
        let kinds: Vec<_> = exchange
            .omitted
            .iter()
            .map(|(kind, count)| format!("{count} {kind}"))
            .collect();
        push(
            LineKind::Note,
            fit(&format!("({} turns folded)", kinds.join(", ")), width),
            "omitted",
            0,
            0,
        );
    }
    for (index, entry) in exchange.entries.iter().enumerate() {
        match &entry.body {
            Body::Message(message) => {
                if index > 0 || exchange.earlier > 0 {
                    push(LineKind::Blank, String::new(), &entry.id, 0, 0);
                }
                let mut header = message.speaker.label().to_owned();
                if let Some(ts) = entry.ts {
                    header.push_str(&format!(
                        "  {}",
                        ts.with_timezone(&Local).format("%H:%M:%S")
                    ));
                }
                push(
                    LineKind::Speaker(message.speaker),
                    fit(&header, width),
                    &entry.id,
                    1,
                    0,
                );
                for (wrapped, offset) in
                    wrap_positions(&message.text, width.saturating_sub(indent.len()))
                {
                    push(
                        LineKind::Text,
                        format!("{indent}{wrapped}"),
                        &entry.id,
                        2,
                        offset,
                    );
                }
                if message.omitted_chars > 0 {
                    push(
                        LineKind::Note,
                        fit(
                            &format!("{INDENT}(+{} characters)", message.omitted_chars),
                            width,
                        ),
                        &entry.id,
                        3,
                        0,
                    );
                }
            }
            Body::Tool(action) => {
                let kind = match &action.result {
                    None => LineKind::ToolPending,
                    Some(result) if result.error => LineKind::ToolError,
                    Some(_) => LineKind::Tool,
                };
                push(
                    kind,
                    fit(&format!("{INDENT}{}", tool_line(action)), width),
                    &entry.id,
                    1,
                    0,
                );
            }
        }
    }
    for (index, note) in exchange.notes.iter().enumerate() {
        push(
            LineKind::Note,
            fit(&format!("note: {}", collapse(note)), width),
            &format!("note:{index}"),
            0,
            0,
        );
    }
    lines
}

/// Word-wrap `text` to `width` columns, keeping its own line breaks and
/// splitting a word longer than a line.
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
    fn input_summary_prefers_the_named_argument() {
        assert_eq!(
            summarize_input(r#"{"command":"cargo  test\n--all","timeout":5}"#),
            "cargo test --all"
        );
        assert_eq!(summarize_input(r#"{"path":"fixture"}"#), "fixture");
        assert_eq!(summarize_input(r#"{"x":1}"#), r#"{"x":1}"#);
        assert_eq!(summarize_input("plain  text"), "plain text");
    }

    #[test]
    fn tool_envelopes_read_from_text() {
        let call = tool_from_text(
            r#"{"id":"tool-1","input":{"path":"fixture"},"name":"fixture_tool","type":"tool_use"}"#,
        );
        match call {
            ToolRecord::Call { id, name, input } => {
                assert_eq!(id.as_deref(), Some("tool-1"));
                assert_eq!(name, "fixture_tool");
                assert_eq!(input, "fixture");
            }
            ToolRecord::Result { .. } => panic!("a tool_use is a call"),
        }
        let result = tool_from_text(
            r#"{"content":[{"type":"text","text":"Tool complete."}],"tool_use_id":"tool-1","type":"tool_result"}"#,
        );
        match result {
            ToolRecord::Result { id, result } => {
                assert_eq!(id.as_deref(), Some("tool-1"));
                assert_eq!(result.text, "Tool complete.");
                assert!(!result.error);
            }
            ToolRecord::Call { .. } => panic!("a tool_result is a result"),
        }
    }

    #[test]
    fn tool_lines_pair_calls_with_results() {
        let done = ToolAction {
            name: "Bash".into(),
            input: "cargo test".into(),
            result: Some(ToolResult {
                text: "running 3 tests\nok\n".into(),
                error: false,
            }),
        };
        assert_eq!(
            tool_line(&done),
            "⚙ Bash cargo test → running 3 tests (+1 lines)"
        );
        let pending = ToolAction {
            name: "Read".into(),
            input: "src/main.rs".into(),
            result: None,
        };
        assert_eq!(tool_line(&pending), "⚙ Read src/main.rs …");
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
    struct RecordStore(Box<dyn Backend>);
    impl Backend for RecordStore {
        fn harness(&self) -> &'static str {
            "opencode"
        }
        fn available(&self) -> bool {
            self.0.available()
        }
        fn list(&self, query: &backend::Query) -> Result<backend::Listing> {
            self.0.list(query)
        }
        fn locate(&self, id: &str) -> Result<Option<agent_tapes_core::model::Session>> {
            Ok(self.0.locate(id)?.map(|mut session| {
                session.source.recorded_harness = Some("opencode".into());
                session
            }))
        }
        fn transcript(
            &self,
            session: &agent_tapes_core::model::Session,
            tail: usize,
        ) -> Result<Transcript> {
            self.0.transcript(session, tail)
        }
        fn stream_transcript(
            &self,
            session: &agent_tapes_core::model::Session,
            replay: Option<&backend::StreamedTranscript>,
            turn: &mut dyn FnMut(Turn) -> Result<()>,
        ) -> Result<backend::StreamedTranscript> {
            self.0.stream_transcript(session, replay, turn)
        }
        fn kinds(&self) -> agent_tapes_core::model::KindDeclaration {
            self.0.kinds()
        }
    }

    #[test]
    fn opaque_native_record_spans_stop_at_the_first_endpoint() {
        use std::io::Write;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-record-spans-{}",
            std::process::id()
        ));
        let project = root.join("recordings/project");
        std::fs::create_dir_all(&project).unwrap();
        let recording = project.join("shared-records.jsonl");
        let record = |id: &str, text: &str| {
            serde_json::json!({"type":"assistant","sessionId":"shared-records","uuid":id,
            "timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project","message":{"role":"assistant","content":[{"type":"text","text":text},
                {"type":"tool_use","id":format!("tool-{id}"),"name":"fixture_tool","input":{"path":"fixture"}}]}}).to_string() + "\n"
        };
        std::fs::write(&recording, record("history", "prior history")).unwrap();
        let stores = Stores {
            native_stores: Vec::new(),
            opened: Opened::Given,
            backends: vec![Box::new(RecordStore(Box::new(
                backend::claude::ClaudeBackend::new(root.join("recordings")),
            )))],
        };
        let store = crate::RunStore::new(root.join("state"));
        let mut handles = Vec::new();
        for (index, label) in ["first", "second", "third"].iter().enumerate() {
            let paths = store.create_run(Some(label), "opencode").unwrap();
            let time = Utc::now() + chrono::Duration::seconds(index as i64);
            std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"opencode","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
                "backend":"opencode","mode":"resume","program":"opencode","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":label,
                "session_id":"shared-records","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
            stores.record_start(&paths).unwrap();
            std::fs::OpenOptions::new()
                .append(true)
                .open(&recording)
                .unwrap()
                .write_all(record(label, label).as_bytes())
                .unwrap();
            stores.record_end(&paths, Utc::now()).unwrap();
            handles.push(paths);
        }
        for (index, paths) in handles.iter().take(2).enumerate() {
            let exchange = stores.read_run(paths, Limits::default()).unwrap();
            let texts: Vec<_> = exchange
                .entries
                .iter()
                .filter_map(|entry| match &entry.body {
                    Body::Message(message) => Some(message.text.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(texts, vec![if index == 0 { "first" } else { "second" }]);
            assert_eq!(
                exchange
                    .entries
                    .iter()
                    .filter(|entry| matches!(entry.body, Body::Tool(_)))
                    .count(),
                1
            );
        }
        let _ = std::fs::remove_dir_all(root);
    }

    /// An OpenCode store that holds no session, placed before the store that does.
    struct EmptyRecordStore(Box<dyn Backend>);
    impl Backend for EmptyRecordStore {
        fn harness(&self) -> &'static str {
            "opencode"
        }
        fn available(&self) -> bool {
            true
        }
        fn list(&self, _query: &backend::Query) -> Result<backend::Listing> {
            Ok(backend::Listing::default())
        }
        fn locate(&self, _id: &str) -> Result<Option<agent_tapes_core::model::Session>> {
            Ok(None)
        }
        fn transcript(
            &self,
            _session: &agent_tapes_core::model::Session,
            _tail: usize,
        ) -> Result<Transcript> {
            bail!("this store holds no sessions")
        }
        fn kinds(&self) -> agent_tapes_core::model::KindDeclaration {
            self.0.kinds()
        }
    }

    #[test]
    fn record_runs_read_through_the_store_that_resolved_the_session() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-second-store-{}",
            std::process::id()
        ));
        let recordings = root.join("recordings");
        let project = recordings.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let stores = Stores {
            native_stores: Vec::new(),
            opened: Opened::Given,
            backends: vec![
                Box::new(EmptyRecordStore(Box::new(
                    backend::claude::ClaudeBackend::new(&recordings),
                ))),
                Box::new(RecordStore(Box::new(backend::claude::ClaudeBackend::new(
                    &recordings,
                )))),
            ],
        };
        let paths = crate::RunStore::new(root.join("state"))
            .create_run(Some("second-store"), "opencode")
            .unwrap();
        let time = Utc::now();
        std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"opencode","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"opencode","mode":"resume","program":"opencode","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"second-store",
            "session_id":"second-store","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
        std::fs::write(project.join("second-store.jsonl"), "").unwrap();
        stores.record_start(&paths).unwrap();
        std::fs::write(
            project.join("second-store.jsonl"),
            serde_json::json!({"type":"assistant","sessionId":"second-store","uuid":"m1",
                "timestamp":"2026-01-01T10:00:00Z","cwd":"/fixtures/project",
                "message":{"role":"assistant","content":[{"type":"text","text":"from the second store"}]}})
            .to_string()
                + "\n",
        )
        .unwrap();
        stores.record_end(&paths, Utc::now()).unwrap();
        let exchange = stores.read_run(&paths, Limits::default()).unwrap();
        let texts: Vec<_> = exchange
            .entries
            .iter()
            .filter_map(|entry| match &entry.body {
                Body::Message(message) => Some(message.text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(texts, vec!["from the second store"]);
        let _ = std::fs::remove_dir_all(root);
    }

    /// A store whose resolver fails for a reason other than absence.
    struct UnreadableStore;
    impl Backend for UnreadableStore {
        fn harness(&self) -> &'static str {
            "claude"
        }
        fn available(&self) -> bool {
            true
        }
        fn list(&self, _query: &backend::Query) -> Result<backend::Listing> {
            bail!("permission denied reading the store")
        }
        fn locate(&self, _id: &str) -> Result<Option<agent_tapes_core::model::Session>> {
            bail!("permission denied reading the store")
        }
        fn transcript(
            &self,
            _session: &agent_tapes_core::model::Session,
            _tail: usize,
        ) -> Result<Transcript> {
            bail!("permission denied reading the store")
        }
        fn kinds(&self) -> agent_tapes_core::model::KindDeclaration {
            backend::claude::ClaudeBackend::new("unused").kinds()
        }
    }

    #[test]
    fn resolver_failures_are_errors_and_never_absence() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/exchange-resolver-failure-{}",
            std::process::id()
        ));
        let stores = Stores::with_backend(Box::new(UnreadableStore));
        for captured in [false, true] {
            let paths = crate::RunStore::new(root.join(format!("state-{captured}")))
                .create_run(Some("unreadable"), "claude")
                .unwrap();
            let time = Utc::now();
            std::fs::write(&paths.meta, serde_json::json!({"route":{"backend":"claude","model":"fixture-model","provider":"fixture","profile":"implement","effort":"low","route_version":"fixture","stability":"stable"},
                "backend":"claude","mode":"resume","program":"claude","argv":[],"cwd":"/fixtures/project","brief_path":paths.brief,"brief_source":"fixture","label":"unreadable",
                "session_id":"unreadable-session","start_timestamp":time,"first_output_deadline":time}).to_string()).unwrap();
            if captured {
                std::fs::write(boundary_path(&paths), serde_json::json!({
                    "schema":BOUNDARY_SCHEMA,"backend":"claude","session_id":"unreadable-session","path":null,"offset":0
                }).to_string()).unwrap();
            }
            let read = stores.read_run(&paths, Limits::default()).unwrap_err();
            assert!(!is_pending(&read), "captured={captured}: {read:#}");
            assert!(read.to_string().contains("permission denied"), "{read:#}");
            let update = stores
                .read_updates(&paths, Limits::default(), &mut RunCursor::default())
                .unwrap_err();
            assert!(!is_pending(&update), "captured={captured}: {update:#}");
            assert!(
                update.to_string().contains("permission denied"),
                "{update:#}"
            );
        }
        let _ = std::fs::remove_dir_all(root);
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
}
