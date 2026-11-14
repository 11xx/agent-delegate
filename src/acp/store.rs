//! The front's durable session records, under the run store's root:
//!
//! ```text
//! acp/sessions/<session-id>/session.json   the session record
//! acp/sessions/<session-id>/brief.md       the brief its launch plan names
//! acp/threads/<sha256 of the thread>.json  {"thread": ..., "session": ...}
//! ```
//!
//! A session is recorded when its first prompt is accepted, never at
//! `session/new`. The thread index names the newest session recorded for a
//! client thread, so a thread's next process finds the session, and its run,
//! that thread already has.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub const SESSION_SCHEMA: &str = "agent-delegate-acp-session/1";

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
    /// The session whose runs this one took over on the same thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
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
            adopted_from: None,
            title: None,
            created_at: now,
            updated_at: now,
        }
    }

    /// Whether the session has a run behind it.
    pub fn has_run(&self) -> bool {
        !self.handles.is_empty()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct ThreadEntry {
    thread: String,
    session: String,
}

#[derive(Debug, Clone)]
pub struct SessionStore {
    root: PathBuf,
}

impl SessionStore {
    /// The store under `run_store_root`, the run store's root directory.
    pub fn new(run_store_root: &Path) -> Self {
        Self {
            root: run_store_root.join("acp"),
        }
    }

    fn session_dir(&self, session: &str) -> Result<PathBuf> {
        crate::store::validate_handle(session)
            .with_context(|| format!("invalid session id {session:?}"))?;
        Ok(self.root.join("sessions").join(session))
    }

    pub fn brief_path(&self, session: &str) -> Result<PathBuf> {
        Ok(self.session_dir(session)?.join("brief.md"))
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

    pub fn write(&self, record: &SessionRecord) -> Result<()> {
        let dir = self.session_dir(&record.session)?;
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        crate::store::write_json_atomic(&dir.join("session.json"), record)?;
        if let Some(thread) = &record.t3_thread {
            self.index_thread(thread, &record.session)?;
        }
        Ok(())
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
        let digest = Sha256::digest(thread.as_bytes());
        let name: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        self.root.join("threads").join(format!("{name}.json"))
    }

    fn index_thread(&self, thread: &str, session: &str) -> Result<()> {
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
    pub fn by_thread(&self, thread: &str) -> Result<Option<SessionRecord>> {
        let path = self.thread_path(thread);
        let bytes = match crate::state_file::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
        };
        let entry: ThreadEntry =
            serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))?;
        if entry.thread != thread {
            return Ok(None);
        }
        self.read(&entry.session)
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
    fn a_record_round_trips_and_the_thread_finds_it() {
        let (store, root) = store("round-trip");
        let mut record = SessionRecord::new(
            "acp-1",
            Path::new("/work"),
            Some("claude/implement".into()),
            Some("thread:a%3Ab".into()),
        );
        record.handles.push("run-1".into());
        store.write(&record).unwrap();
        assert_eq!(store.read("acp-1").unwrap(), Some(record.clone()));
        assert_eq!(
            store.by_thread("thread:a%3Ab").unwrap(),
            Some(record.clone())
        );
        assert_eq!(store.by_thread("thread:other").unwrap(), None);
        assert_eq!(store.list().unwrap(), vec![record]);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn an_unsafe_session_id_is_refused() {
        let (store, _) = store("unsafe");
        assert!(store.read("../escape").is_err());
        assert!(store.brief_path("a/b").is_err());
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
