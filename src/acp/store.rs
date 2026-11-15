//! The front's durable session records, under the run store's root:
//!
//! ```text
//! acp/sessions/<session-id>/session.json   the session record
//! acp/sessions/<session-id>/brief.md       the brief its launch plan names
//! acp/sessions/<session-id>/task.md        its first prompt's whole task, directive
//!                                          line included, as a JSON string
//! acp/sessions/<session-id>/input/         later prompts' text, as briefs for
//!                                          steer and resume, and
//!                                          the receipt of each launch with
//!                                          its stdout (.out) and stderr (.err)
//! acp/sessions/<session-id>/position.json  where its last turn stopped
//!                                          following its run (mode 0600)
//! acp/threads/<sha256 of the thread>.json  {"thread": ..., "session": ...}
//! acp/locks/thread-<sha256>.lock           a thread's update lock
//! acp/locks/session-<session-id>.lock      the update lock of a session with no thread
//! acp/locks/launch-<session-id>.lock       held while a reserved launch is unbound
//! acp/locks/cancel-<session-id>.lock       held by the front holding the session's
//!                                          pending cancel: delivering a prompt as
//!                                          a steer against it, or carrying it out
//! ```
//!
//! Several front processes can serve one thread at once. Every change to a
//! record or to the thread index is a read-modify-write under the update lock
//! of the record's thread, or of the session when it has no thread
//! ([`SessionStore::lock`]); [`SessionStore::write`] and
//! [`SessionStore::set_index`] take that lock as proof.
//!
//! Every launch, a first `run` or a `resume`, is reserved before it starts:
//! the record gains a [`LaunchIntent`] naming the label the run is launched
//! under, and the session's launch lock is taken. The reserving front holds
//! the lock until the run is bound to the record, and the `run` or `resume`
//! subprocess inherits it ([`LAUNCH_LOCK_VARIABLE`]) and holds it until that
//! subprocess exits, by which time the run's metadata, carrying the label,
//! exists if the run started. A reservation whose launch lock is free
//! therefore belongs to a launch that has finished: its run, if it started,
//! is the one carrying the label ([`SessionStore::find_labelled_run`]).
//!
//! Sessions on one thread form a chain through `adopted_from` and
//! `adopted_by`; a reservation anywhere on the chain holds back every launch
//! and adoption on it until it is settled.
//!
//! Every recorded Stop advances the record's stop generation (`stops`) once,
//! when it is recorded. A turn that may launch or resume remembers the
//! conversation's generation when it starts, and its reservation, made under the update
//! lock, starts nothing when the generation has moved since: a Stop taken
//! by any front reaches text another front holds.
//!
//! A cancel the client asked for is a [`PendingCancel`] on the record of the
//! session that received it, until a front carries it out or withdraws it.
//! It names the conversation's current launch: the run a reserved, unbound
//! launch produces, else the latest run. The update lock is held only to read
//! and write it, never across the work in between: a front that delivers a
//! prompt as a steer against it, or runs the cancel command, first marks it
//! `held` and takes the session's cancel lock, and other fronts wait for that
//! lock to be released rather than for the update lock. A marked cancel whose
//! cancel lock is free belongs to a front that ended, and is carried out when
//! due.
//!
//! The thread index names one session for a thread: the first session
//! recorded on it, then each session that adopts the indexed one. Saving a
//! record never moves it.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const SESSION_SCHEMA: &str = "agent-delegate-acp-session/1";

/// How long an update waits for its lock.
const LOCK_WAIT: Duration = Duration::from_secs(10);

/// A launch reserved for a session and not yet bound to a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchIntent {
    /// The label the run is launched under, unique to this launch.
    pub label: String,
    pub reserved_at: DateTime<Utc>,
}

/// One session the front has accepted a prompt on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub schema: String,
    pub session: String,
    /// The working directory the client opened the session in.
    pub cwd: PathBuf,
    /// The selected `model` value, `<backend>/<profile>[:<variant>]`, or
    /// none for a session fronting an existing run.
    pub route: Option<String>,
    /// The client thread, from `T3CODE_THREAD_ID`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_thread: Option<String>,
    /// The runs this session has fronted, oldest first.
    #[serde(default)]
    pub handles: Vec<String>,
    /// The swarm this session fronts, instead of a single run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<String>,
    /// Whether the session shows reasoning, tool calls and tool results
    /// beside the prose: its `tools` config option.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tools: bool,
    /// The run's last assistant message, repeated for projected-task notices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_message: Option<String>,
    /// A launch reserved and not yet bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch: Option<LaunchIntent>,
    /// The session whose runs this one took over on the same thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted_from: Option<String>,
    /// The session that took this one's runs over; a run bound here later is
    /// bound there too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// A cancel the client asked for and no front has carried out or
    /// withdrawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_cancel: Option<PendingCancel>,
    /// The stop generation: advanced once per Stop, under the update lock,
    /// when it is recorded on this session. A conversation's generation is
    /// the sum over its adoption chain.
    #[serde(default)]
    pub stops: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// A cancel the client asked for: the run is cancelled once `until` passes,
/// unless a prompt delivered as a steer before then withdraws it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingCancel {
    /// Unique to this cancel across every front and process: the time and
    /// random bits, never a per-process counter, so a steer withdraws only
    /// the cancel it claimed. Each attempt's command id extends it.
    pub id: String,
    /// What the cancel stops.
    pub target: CancelTarget,
    /// When the cancel window ends.
    pub until: DateTime<Utc>,
    pub requested_at: DateTime<Utc>,
    /// Which front holds the cancel, by holding the session's cancel lock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<Hold>,
    /// Attempts made that failed or were rejected.
    #[serde(default)]
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// What a pending cancel stops.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelTarget {
    Swarm(String),
    /// The run with this handle.
    Run(String),
    /// The run the launch reserved under this label produces, once it
    /// exists; nothing, if that launch ends without starting one.
    Launch(String),
}

/// What the front holding a pending cancel is doing with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hold {
    /// Delivering a prompt read inside the window as a steer, which
    /// withdraws the cancel once the run takes it.
    Steer,
    /// Running the cancel command.
    Carry,
}

impl SessionRecord {
    pub fn new(
        session: &str,
        cwd: &Path,
        route: Option<String>,
        t3_thread: Option<String>,
    ) -> Self {
        let now = Utc::now();
        Self {
            schema: SESSION_SCHEMA.to_owned(),
            session: session.to_owned(),
            cwd: cwd.to_owned(),
            route,
            t3_thread,
            handles: Vec::new(),
            swarm: None,
            tools: false,
            final_message: None,
            launch: None,
            adopted_from: None,
            adopted_by: None,
            title: None,
            pending_cancel: None,
            stops: 0,
            created_at: now,
            updated_at: now,
        }
    }

    /// Whether the session has a run behind it.
    pub fn has_run(&self) -> bool {
        !self.handles.is_empty() || self.swarm.is_some()
    }

    /// Add `handle` unless it is already listed; answer whether it was added.
    pub fn add_handle(&mut self, handle: &str) -> bool {
        if self.handles.iter().any(|known| known == handle) {
            return false;
        }
        self.handles.push(handle.to_owned());
        self.updated_at = Utc::now();
        true
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct ThreadEntry {
    thread: String,
    session: String,
}

/// What an update lock covers.
#[derive(Debug, Clone, Copy)]
pub enum Scope<'a> {
    Thread(&'a str),
    Session(&'a str),
}

impl<'a> Scope<'a> {
    /// The scope of a session on `thread`, or of the session alone.
    pub fn of(thread: Option<&'a str>, session: &'a str) -> Self {
        thread.map_or(Self::Session(session), Self::Thread)
    }
}

/// A held update lock.
pub struct StoreLock {
    _file: File,
}

/// A held launch or cancel lock: what it guards is live while it is held.
pub struct LaunchLock {
    file: File,
}

impl LaunchLock {
    /// The descriptor the lock is held on, for a launch subprocess to
    /// inherit under [`LAUNCH_LOCK_VARIABLE`].
    pub fn descriptor(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.file.as_raw_fd()
    }
}

/// Names the descriptor of an inherited launch lock in a launch subprocess's
/// environment.
pub const LAUNCH_LOCK_VARIABLE: &str = "AGENT_DELEGATE_ACP_LAUNCH_LOCK";

/// Keep a launch lock this process inherited for the rest of its life, and
/// out of every process it starts: the descriptor named by
/// [`LAUNCH_LOCK_VARIABLE`] is marked close-on-exec and the variable is
/// removed. It must run before the process starts a second thread.
pub fn keep_inherited_launch_lock() {
    let Some(value) = std::env::var_os(LAUNCH_LOCK_VARIABLE) else {
        return;
    };
    std::env::remove_var(LAUNCH_LOCK_VARIABLE);
    let Some(descriptor) = value
        .to_str()
        .and_then(|text| text.parse::<std::os::fd::RawFd>().ok())
        .filter(|descriptor| *descriptor > 2)
    else {
        return;
    };
    // SAFETY: fcntl on a descriptor number changes only that descriptor's
    // flags, and fails harmlessly when none is open under it.
    unsafe {
        libc::fcntl(descriptor, libc::F_SETFD, libc::FD_CLOEXEC);
    }
}

fn digest(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Debug, Clone)]
pub struct SessionStore {
    root: PathBuf,
    runs: PathBuf,
}

impl SessionStore {
    /// The store under `run_store_root`, the run store's root directory.
    pub fn new(run_store_root: &Path) -> Self {
        Self {
            root: run_store_root.join("acp"),
            runs: run_store_root.join("runs"),
        }
    }

    fn session_dir(&self, session: &str) -> Result<PathBuf> {
        crate::store::validate_handle(session)
            .with_context(|| format!("invalid session id {session:?}"))?;
        Ok(self.root.join("sessions").join(session))
    }

    fn lock_path(&self, name: &str) -> Result<PathBuf> {
        let dir = self.root.join("locks");
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        Ok(dir.join(format!("{name}.lock")))
    }

    /// Wait for the update lock of `scope`.
    pub fn lock(&self, scope: Scope) -> Result<StoreLock> {
        let name = match scope {
            Scope::Thread(thread) => format!("thread-{}", digest(thread)),
            Scope::Session(session) => {
                crate::store::validate_handle(session)?;
                format!("session-{session}")
            }
        };
        let path = self.lock_path(&name)?;
        Ok(StoreLock {
            _file: crate::events::lock(&path, Some(Instant::now() + LOCK_WAIT))?,
        })
    }

    /// Take the launch lock of `session`, or `None` when another holder has
    /// it.
    pub fn claim_launch(&self, session: &str) -> Result<Option<LaunchLock>> {
        crate::store::validate_handle(session)?;
        let path = self.lock_path(&format!("launch-{session}"))?;
        Ok(crate::events::lock(&path, Some(Instant::now()))
            .ok()
            .map(|file| LaunchLock { file }))
    }

    /// Whether some holder has the launch lock of `session`.
    pub fn launch_is_live(&self, session: &str) -> Result<bool> {
        Ok(self.claim_launch(session)?.is_none())
    }

    /// Take the cancel lock of `session`, held while a front holds its
    /// pending cancel, or `None` when another holder has it.
    pub fn claim_cancel(&self, session: &str) -> Result<Option<LaunchLock>> {
        crate::store::validate_handle(session)?;
        let path = self.lock_path(&format!("cancel-{session}"))?;
        Ok(crate::events::lock(&path, Some(Instant::now()))
            .ok()
            .map(|file| LaunchLock { file }))
    }

    /// Whether some front holds the cancel lock of `session`.
    pub fn cancel_is_held(&self, session: &str) -> Result<bool> {
        Ok(self.claim_cancel(session)?.is_none())
    }

    pub fn brief_path(&self, session: &str) -> Result<PathBuf> {
        Ok(self.session_dir(session)?.join("brief.md"))
    }

    fn task_path(&self, session: &str) -> Result<PathBuf> {
        Ok(self.session_dir(session)?.join("task.md"))
    }

    /// Record `task`, a first prompt's whole task with its directive line,
    /// as the session's first task.
    pub fn write_task(&self, session: &str, task: &str) -> Result<()> {
        let path = self.task_path(session)?;
        let dir = path.parent().context("task path has no parent")?;
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        crate::store::write_json_atomic(&path, &task)
    }

    /// The session's first task, if it recorded one.
    pub fn read_task(&self, session: &str) -> Result<Option<String>> {
        let path = self.task_path(session)?;
        match crate::state_file::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .with_context(|| format!("parse {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
        }
    }

    pub fn read(&self, session: &str) -> Result<Option<SessionRecord>> {
        let path = self.session_dir(session)?.join("session.json");
        match crate::state_file::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .with_context(|| format!("parse {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
        }
    }

    /// Install `record`, under the update lock of its scope.
    pub fn write(&self, _lock: &StoreLock, record: &SessionRecord) -> Result<()> {
        let dir = self.session_dir(&record.session)?;
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        crate::store::write_json_atomic(&dir.join("session.json"), record)
    }

    /// Write `brief` as the session's brief file and answer its path.
    pub fn write_brief(&self, session: &str, brief: &str) -> Result<PathBuf> {
        let path = self.brief_path(session)?;
        let dir = path.parent().context("brief path has no parent")?;
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temporary = dir.join(format!(".brief.md.tmp-{}", std::process::id()));
        let written = (|| -> Result<()> {
            let mut file = fs::File::create(&temporary)
                .with_context(|| format!("create {}", temporary.display()))?;
            file.write_all(brief.as_bytes())?;
            if !brief.ends_with('\n') {
                file.write_all(b"\n")?;
            }
            file.sync_all()?;
            fs::rename(&temporary, &path).with_context(|| format!("install {}", path.display()))
        })();
        if written.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        written.map(|()| path)
    }

    /// The receipt path of the launch labelled `label`, in the session's
    /// `input` directory, which the launcher creates.
    pub fn receipt_path(&self, session: &str, label: &str) -> Result<PathBuf> {
        Ok(self
            .session_dir(session)?
            .join("input")
            .join(format!("receipt-{label}.json")))
    }

    /// A new file path under the session's `input` directory, named from
    /// `stem` and `extension`, with the directory created (mode 0700).
    pub fn input_path(&self, session: &str, stem: &str, extension: &str) -> Result<PathBuf> {
        use std::os::unix::fs::DirBuilderExt;
        let dir = self.session_dir(session)?.join("input");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .with_context(|| format!("create {}", dir.display()))?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        Ok(dir.join(format!("{stem}-{nanos}-{}.{extension}", std::process::id())))
    }

    fn position_path(&self, session: &str) -> Result<PathBuf> {
        Ok(self.session_dir(session)?.join("position.json"))
    }

    /// Where the session last stopped following a run, if it recorded it.
    /// An unreadable position reads as none.
    pub fn position<T: serde::de::DeserializeOwned>(&self, session: &str) -> Option<T> {
        let bytes = crate::state_file::read(&self.position_path(session).ok()?).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Record where the session stopped following a run. It holds text the
    /// run exchanged, so only the owner can read it.
    pub fn set_position<T: Serialize>(&self, session: &str, position: &T) -> Result<()> {
        use std::os::unix::fs::OpenOptionsExt;
        let path = self.position_path(session)?;
        let dir = path.parent().context("position path has no parent")?;
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temporary = dir.join(format!(".position.json.tmp-{}", std::process::id()));
        let written = (|| -> Result<()> {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&temporary)
                .with_context(|| format!("create {}", temporary.display()))?;
            file.write_all(&serde_json::to_vec(position)?)?;
            file.sync_all()?;
            fs::rename(&temporary, &path).with_context(|| format!("install {}", path.display()))
        })();
        if written.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        written
    }

    /// Give session `to` the follow position of session `from`, when it has
    /// one.
    pub fn copy_position(&self, from: &str, to: &str) -> Result<()> {
        if let Some(position) = self.position::<serde_json::Value>(from) {
            self.set_position(to, &position)?;
        }
        Ok(())
    }

    /// Every readable session record, newest update first.
    pub fn list(&self) -> Result<Vec<SessionRecord>> {
        let dir = self.root.join("sessions");
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error).with_context(|| format!("read {}", dir.display())),
        };
        let mut records = Vec::new();
        for entry in entries {
            let name = entry?.file_name();
            if let Ok(Some(record)) = self.read(&name.to_string_lossy()) {
                records.push(record);
            }
        }
        records.sort_by_key(|record| std::cmp::Reverse(record.updated_at));
        Ok(records)
    }

    fn thread_path(&self, thread: &str) -> PathBuf {
        self.root
            .join("threads")
            .join(format!("{}.json", digest(thread)))
    }

    /// Name `session` as `thread`'s session, under the thread's update lock.
    pub fn set_index(&self, _lock: &StoreLock, thread: &str, session: &str) -> Result<()> {
        let path = self.thread_path(thread);
        let dir = path.parent().context("thread index has no parent")?;
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        crate::store::write_json_atomic(
            &path,
            &ThreadEntry {
                thread: thread.to_owned(),
                session: session.to_owned(),
            },
        )
    }

    /// The session the thread index names for `thread`.
    pub fn indexed(&self, thread: &str) -> Result<Option<String>> {
        let path = self.thread_path(thread);
        let bytes = match crate::state_file::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
        };
        let entry: ThreadEntry =
            serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))?;
        Ok((entry.thread == thread).then_some(entry.session))
    }

    /// The handle of the retained run launched under `label`.
    pub fn find_labelled_run(&self, label: &str) -> Result<Option<String>> {
        let entries = match fs::read_dir(&self.runs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(error).with_context(|| format!("read {}", self.runs.display()))
            }
        };
        for entry in entries {
            let entry = entry?;
            let handle = entry.file_name().to_string_lossy().into_owned();
            if crate::store::validate_handle(&handle).is_err() {
                continue;
            }
            let Ok(bytes) = crate::state_file::read(&entry.path().join("meta.json")) else {
                continue;
            };
            let labelled = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .is_some_and(|meta| meta["label"] == label);
            if labelled {
                return Ok(Some(handle));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(name: &str) -> (SessionStore, PathBuf) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/acp-store-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        (SessionStore::new(&root), root)
    }

    #[test]
    fn a_record_round_trips_and_the_index_names_it() {
        let (store, root) = store("round-trip");
        let thread = "thread:a%3Ab";
        let mut record = SessionRecord::new(
            "acp-1",
            Path::new("/work"),
            Some("claude/implement".into()),
            Some(thread.into()),
        );
        record.add_handle("run-1");
        let lock = store.lock(Scope::Thread(thread)).unwrap();
        store.write(&lock, &record).unwrap();
        assert_eq!(store.indexed(thread).unwrap(), None);
        store.set_index(&lock, thread, "acp-1").unwrap();
        drop(lock);
        assert_eq!(store.read("acp-1").unwrap(), Some(record.clone()));
        assert_eq!(store.indexed(thread).unwrap().as_deref(), Some("acp-1"));
        assert_eq!(store.indexed("thread:other").unwrap(), None);
        assert_eq!(store.list().unwrap(), vec![record]);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_launch_lock_is_live_while_held() {
        let (store, root) = store("launch");
        let held = store.claim_launch("acp-2").unwrap().expect("a free lock");
        assert!(store.launch_is_live("acp-2").unwrap());
        drop(held);
        // A child that another test's thread is starting holds a copy of the
        // lock's descriptor from its fork until its exec closes it, so the
        // lock can outlast its holder by that long.
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while store.launch_is_live("acp-2").unwrap() && Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!store.launch_is_live("acp-2").unwrap());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_run_is_found_by_its_label() {
        let (store, root) = store("label");
        let run = root.join("runs/acp-label-1");
        fs::create_dir_all(&run).unwrap();
        fs::write(run.join("meta.json"), r#"{"label":"acp-9f"}"#).unwrap();
        assert_eq!(
            store.find_labelled_run("acp-9f").unwrap().as_deref(),
            Some("acp-label-1")
        );
        assert_eq!(store.find_labelled_run("acp-other").unwrap(), None);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn an_unsafe_session_id_is_refused() {
        let (store, _) = store("unsafe");
        assert!(store.read("../escape").is_err());
        assert!(store.brief_path("a/b").is_err());
        assert!(store.lock(Scope::Session("a/b")).is_err());
    }

    #[test]
    fn the_brief_is_written_beside_the_record() {
        let (store, root) = store("brief");
        let path = store.write_brief("acp-2", "Do it.").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "Do it.\n");
        assert_eq!(path, store.brief_path("acp-2").unwrap());
        let _ = fs::remove_dir_all(root);
    }
}
