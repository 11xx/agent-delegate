//! Durable T3 views of runs. A per-run reservation is written before the
//! bridge is called and survives its front. A known refusal is retryable on
//! another turn; an interrupted, unanswered reservation is retained because
//! the remote task may already exist. A stable client request id also makes
//! retries within the provider session idempotent at T3's command boundary.
//!
//! Bridge calls belong to the front process, not to its prompt worker: a
//! parent's turn can end while a child's wait call is still live. No run's
//! caller or completion consumer is changed by a projection.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use super::seam::Turn;
use super::store::SessionRecord;
use super::subprocess::{self, Stopped};
use super::wire::Update;
use crate::events::EventMonitor;
use crate::{RunPaths, RunStore};

#[derive(Serialize, Deserialize)]
struct Projection {
    schema: String,
    handle: String,
    parent_thread: String,
    request_id: String,
    state: String,
    task_id: Option<String>,
    child_thread: Option<String>,
}

fn directory(root: &Path) -> PathBuf {
    root.join("acp/projections")
}

fn record_path(root: &Path, handle: &str) -> PathBuf {
    directory(root).join(format!("{handle}.json"))
}

fn read(path: &Path) -> Result<Option<Projection>> {
    match crate::state_file::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The id in T3's terminal-child notice. Only an id the front recorded is
/// special; a message about somebody else's task remains ordinary input.
pub fn notice_id(text: &str) -> Option<&str> {
    let rest = text.strip_prefix("Delegated task ")?;
    let (id, rest) = rest.split_once(" (")?;
    let (_, status) = rest.lines().next()?.rsplit_once(") [")?;
    let (status, _) = status.split_once("]:")?;
    (!id.is_empty()
        && !id.contains(char::is_whitespace)
        && matches!(status, "completed" | "failed" | "cancelled" | "interrupted"))
    .then_some(id)
}

pub fn owns_notice(root: &Path, thread: Option<&str>, text: &str) -> bool {
    let (Some(thread), Some(id)) = (thread, notice_id(text)) else {
        return false;
    };
    for entry in fs::read_dir(directory(root))
        .into_iter()
        .flatten()
        .flatten()
    {
        if entry.path().extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        if let Ok(Some(record)) = read(&entry.path()) {
            // T3's local task id encodes its command id, whose final part
            // is our clientRequestId. This identifies an accepted call even
            // if its front died before the wait result could be recorded.
            let requested = id.starts_with("node:delegated-task:")
                && id.ends_with(&format!("%3A{}", record.request_id));
            if record.parent_thread == thread
                && (record.task_id.as_deref() == Some(id) || requested)
            {
                return true;
            }
        }
    }
    false
}

/// One turn's event-driven discovery and once-only diagnostic.
pub struct Projector {
    root: PathBuf,
    thread: Option<String>,
    monitor: Option<EventMonitor>,
    initial: bool,
    executor: Option<(String, String)>,
    attempted: HashSet<String>,
    failures: Receiver<String>,
    sender: Sender<String>,
    warned: bool,
}

impl Projector {
    pub fn new(root: &Path, session: &SessionRecord) -> Self {
        let (sender, failures) = mpsc::channel();
        Self {
            root: root.to_owned(),
            thread: session.t3_thread.clone(),
            monitor: None,
            initial: true,
            executor: None,
            attempted: HashSet::new(),
            failures,
            sender,
            warned: false,
        }
    }

    pub fn run(&mut self, parent: &RunPaths, turn: &Turn) {
        if self.thread.is_none() {
            return;
        }
        if let Err(error) = self.discover(parent) {
            self.warn(turn, &format!("{error:#}"));
        }
        self.drain(turn);
    }

    fn discover(&mut self, parent: &RunPaths) -> Result<()> {
        let meta = parent.read_meta()?;
        let executor = meta.session_id.map(|session| (meta.backend, session));
        let changed = self.executor != executor;
        self.executor = executor;
        if self.monitor.is_none() {
            self.monitor = Some(EventMonitor::new(&RunStore::new(&self.root).runs_dir())?);
        }
        let changes = self
            .monitor
            .as_ref()
            .expect("monitor opened")
            .wait_until(Some(Instant::now()))?;
        let all = self.initial || changed || changes.as_ref().is_some_and(|c| c.rescan);
        let runs = RunStore::new(&self.root);
        let paths = if all {
            self.initial = false;
            runs.list_paths()?
        } else if let Some(changes) = changes {
            let handles: HashSet<String> = changes
                .new_runs
                .into_iter()
                .chain(changes.directories.iter().filter_map(|dir| {
                    dir.file_name()
                        .and_then(|name| name.to_str())
                        .map(str::to_owned)
                }))
                .collect();
            handles
                .into_iter()
                .filter_map(|handle| runs.paths(&handle).ok())
                .collect()
        } else {
            Vec::new()
        };
        for paths in paths {
            self.monitor
                .as_ref()
                .expect("monitor opened")
                .watch(&paths.dir)?;
            let Ok(meta) = paths.read_meta() else {
                continue;
            };
            if self.executor.as_ref().is_some_and(|(backend, session)| {
                meta.caller
                    .as_ref()
                    .is_some_and(|caller| &caller.harness == backend && &caller.session == session)
            }) {
                self.project(&paths.handle)?;
            }
        }
        Ok(())
    }

    /// Swarm lane handles use the same global per-run reservation.
    pub fn lanes(&mut self, handles: impl Iterator<Item = String>, turn: &Turn) {
        if self.thread.is_none() {
            return;
        }
        for handle in handles {
            if let Err(error) = self.project(&handle) {
                self.warn(turn, &format!("{error:#}"));
            }
        }
        self.drain(turn);
    }

    fn drain(&mut self, turn: &Turn) {
        while let Ok(error) = self.failures.try_recv() {
            self.warn(turn, &error);
        }
    }

    fn warn(&mut self, turn: &Turn, reason: &str) {
        if !self.warned {
            self.warned = true;
            turn.update(Update::AgentMessage(subprocess::redact(&format!(
                "Descendants are not shown in T3: {reason}. The run continues; a later turn retries missing views."
            ))));
        }
    }

    fn project(&mut self, handle: &str) -> Result<()> {
        if self.attempted.contains(handle) {
            return Ok(());
        }
        let paths = RunStore::new(&self.root).paths(handle)?;
        if paths.read_meta()?.t3_thread.is_some() {
            self.attempted.insert(handle.to_owned());
            return Ok(());
        }
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory(&self.root))?;
        let Ok(lock) = crate::events::lock(
            &directory(&self.root).join(format!("{handle}.lock")),
            Some(Instant::now()),
        ) else {
            return Ok(());
        };
        let path = record_path(&self.root, handle);
        if read(&path)?.is_some_and(|record| record.state != "failed") {
            self.attempted.insert(handle.to_owned());
            return Ok(());
        }
        let thread = self.thread.as_ref().context("no T3 thread")?;
        let request_id = format!(
            "ad-{:x}",
            Sha256::digest(format!("{thread}\0{handle}").as_bytes())
        );
        let record = Projection {
            schema: "agent-delegate-acp-projection/1".into(),
            handle: handle.to_owned(),
            parent_thread: thread.clone(),
            request_id,
            state: "pending".into(),
            task_id: None,
            child_thread: None,
        };
        crate::store::write_json_atomic(&path, &record)?;
        self.attempted.insert(handle.to_owned());
        let sender = self.sender.clone();
        thread::spawn(move || {
            let _lock = lock;
            let mut record = record;
            match delegate(&record) {
                Ok(answer) => {
                    record.task_id = answer["taskId"].as_str().map(subprocess::redact);
                    record.child_thread = answer["childThreadId"].as_str().map(subprocess::redact);
                    record.state = "created".into();
                    if let Some(thread) = &record.child_thread {
                        let _ = paths.modify_meta(|meta| {
                            if meta.t3_thread.is_none() {
                                meta.t3_thread = Some(thread.clone());
                            }
                        });
                    }
                }
                Err(error) => {
                    record.state =
                        if paths.read_meta().is_ok_and(|meta| meta.t3_thread.is_some()) {
                            "created"
                        } else {
                            "failed"
                        }
                        .into();
                    let _ = sender.send(subprocess::redact(&format!("{error:#}")));
                }
            }
            if let Err(error) = crate::store::write_json_atomic(&path, &record) {
                let _ = sender.send(subprocess::redact(&format!(
                    "record the projected task: {error:#}"
                )));
            }
        });
        Ok(())
    }
}

fn delegate(record: &Projection) -> Result<Value> {
    let node = subprocess::t3_variable("T3_ACP_MCP_NODE").context("T3's bridge is missing")?;
    let endpoint =
        subprocess::t3_variable("T3_ACP_MCP_ENDPOINT").context("T3's endpoint is missing")?;
    let authorization = subprocess::t3_variable("T3_ACP_MCP_AUTHORIZATION")
        .context("T3's authorization is missing")?;
    let mut command = subprocess::child_command(node);
    // Omitting target inherits this thread's provider instance and model.
    command.args([
        "acp-mcp-call",
        "delegate_task",
        &json!({
            "task": format!("agent-delegate: handle {}", record.handle),
            "title": format!("run {}", record.handle),
            "mode": "wait", "timeoutMs": 3600000,
            "clientRequestId": record.request_id,
        })
        .to_string(),
    ]);
    command
        .env("ELECTRON_RUN_AS_NODE", "1")
        .env("T3_ACP_MCP_ENDPOINT", endpoint)
        .env("T3_ACP_MCP_AUTHORIZATION", authorization);
    let finished =
        subprocess::run_command(command, Duration::from_secs(3660), None).map_err(|stopped| {
            match stopped {
                Stopped::Failed(error) => error,
                Stopped::TimedOut(_) => anyhow::anyhow!("T3's bridge timed out"),
                Stopped::Cancelled => anyhow::anyhow!("T3's bridge was interrupted"),
            }
        })?;
    if !finished.status.success() {
        bail!(
            "T3's bridge refused the call: {}",
            subprocess::redact(&String::from_utf8_lossy(&finished.stderr))
        );
    }
    let raw: Value =
        serde_json::from_slice(&finished.stdout).context("T3's bridge answered no JSON")?;
    let raw = raw.get("result").unwrap_or(&raw);
    if raw["isError"] == true || raw.get("error").is_some() {
        bail!(
            "T3 refused the projection: {}",
            subprocess::redact(&raw.to_string())
        );
    }
    let answer = raw
        .get("structuredContent")
        .cloned()
        .or_else(|| {
            raw["content"]
                .as_array()?
                .iter()
                .find_map(|part| serde_json::from_str(part["text"].as_str()?).ok())
        })
        .unwrap_or_else(|| raw.clone());
    if answer["taskId"].as_str().is_none() {
        bail!("T3's bridge returned no task id");
    }
    Ok(answer)
}
