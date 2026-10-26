use super::manifest::{component, FrozenRoute, Manifest, ValidatedManifest};
use super::resources::ResourceLimits;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LanePhase {
    Queued,
    Launching,
    Running,
    Frozen,
    RetryWait,
    Succeeded,
    Failed,
    Cancelled,
    Blocked,
    Uncertain,
    Handoff,
}

impl LanePhase {
    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Blocked | Self::Handoff
        )
    }
    pub fn active(self) -> bool {
        matches!(self, Self::Launching | Self::Running | Self::Frozen)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneState {
    pub phase: LanePhase,
    pub handle: Option<String>,
    pub handles: Vec<String>,
    pub attempt: u32,
    pub capacity_retries: usize,
    pub launch_label: Option<String>,
    pub launch_process: Option<ProcessIdentity>,
    pub intent_at: Option<DateTime<Utc>>,
    pub retry_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub reason: Option<String>,
    pub cancel_requested: bool,
    pub freeze_intent: Option<bool>,
    pub fresh: bool,
    pub replacement_brief: Option<PathBuf>,
    pub route: FrozenRoute,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwarmState {
    pub schema: String,
    pub id: String,
    pub revision: u64,
    pub sequence: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub paused: bool,
    pub quota_stop: Option<String>,
    pub launches: u64,
    pub guards: ResourceLimits,
    pub controller: Option<ProcessIdentity>,
    #[serde(default)]
    pub controller_stopping: bool,
    pub controller_placement: Option<crate::user_unit::Placement>,
    pub controller_failure: Option<String>,
    pub lanes: BTreeMap<String, LaneState>,
}

impl SwarmState {
    pub fn terminal(&self) -> bool {
        self.lanes.values().all(|lane| lane.phase.terminal())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub boot_id: String,
    pub start_time_ticks: u64,
}

impl ProcessIdentity {
    pub fn capture(pid: u32) -> Result<Self> {
        let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
            .trim()
            .to_owned();
        let start_time_ticks = process_start(pid).context("read process start time")?;
        Ok(Self {
            pid,
            boot_id,
            start_time_ticks,
        })
    }
    pub fn is_live(&self) -> bool {
        fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .is_ok_and(|boot| boot.trim() == self.boot_id)
            && process_start(self.pid).is_some_and(|start| start == self.start_time_ticks)
            && crate::is_process_alive(self.pid)
    }
}

fn process_start(pid: u32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(19)?
        .parse()
        .ok()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwarmEvent {
    pub schema: String,
    pub sequence: u64,
    pub at: DateTime<Utc>,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
    pub data: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
struct Transaction {
    schema: String,
    state: SwarmState,
    events: Vec<SwarmEvent>,
}

pub struct Lock(File);
impl Drop for Lock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

pub fn lock(path: &Path, nonblocking: bool) -> Result<Lock> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)?;
    let operation = libc::LOCK_EX | if nonblocking { libc::LOCK_NB } else { 0 };
    if unsafe { libc::flock(file.as_raw_fd(), operation) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("lock {}", path.display()));
    }
    Ok(Lock(file))
}

pub fn root(store: &crate::RunStore) -> PathBuf {
    store.root().join("swarms")
}

pub fn directory(store: &crate::RunStore, id: &str) -> Result<PathBuf> {
    component(id)?;
    let dir = root(store).join(id);
    if !fs::symlink_metadata(&dir).is_ok_and(|metadata| metadata.file_type().is_dir()) {
        bail!("swarm {id:?} is not a retained swarm directory");
    }
    Ok(dir)
}

pub fn create(run_store: &crate::RunStore, mut validated: ValidatedManifest) -> Result<PathBuf> {
    let swarm_root = root(run_store);
    fs::create_dir_all(&swarm_root)?;
    let _lock = lock(&run_store.root().join("swarm-admission.lock"), false)?;
    let dir = swarm_root.join(&validated.manifest.id);
    fs::create_dir(&dir).with_context(|| {
        format!(
            "create swarm {}; ids are unique and cannot overwrite retained work",
            validated.manifest.id
        )
    })?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    fs::create_dir(dir.join("transactions"))?;
    fs::create_dir(dir.join("lanes"))?;
    for lane in &mut validated.manifest.lanes {
        let lane_dir = dir.join("lanes").join(&lane.id);
        fs::create_dir(&lane_dir)?;
        let retained = lane_dir.join("brief.md");
        write_private(&retained, &fs::read(&lane.brief)?)?;
        File::open(&lane_dir)?.sync_all()?;
        lane.brief = retained;
    }
    File::open(dir.join("lanes"))?.sync_all()?;
    write_private(
        &dir.join("manifest.json"),
        &serde_json::to_vec_pretty(&validated)?,
    )?;
    let now = Utc::now();
    let lanes = validated
        .manifest
        .lanes
        .iter()
        .map(|lane| {
            (
                lane.id.clone(),
                LaneState {
                    phase: LanePhase::Queued,
                    handle: None,
                    handles: Vec::new(),
                    attempt: 0,
                    capacity_retries: 0,
                    launch_label: None,
                    launch_process: None,
                    intent_at: None,
                    retry_at: None,
                    finished_at: None,
                    reason: None,
                    cancel_requested: false,
                    freeze_intent: None,
                    fresh: false,
                    replacement_brief: None,
                    route: validated.routes[&lane.id].clone(),
                },
            )
        })
        .collect();
    let state = SwarmState {
        schema: "agent-delegate-swarm-state/1".into(),
        id: validated.manifest.id.clone(),
        revision: 0,
        sequence: 0,
        created_at: now,
        updated_at: now,
        paused: false,
        quota_stop: None,
        launches: 0,
        guards: validated.manifest.guards.clone(),
        controller: None,
        controller_stopping: false,
        controller_placement: None,
        controller_failure: None,
        lanes,
    };
    publish(
        &dir,
        state,
        vec![event(
            "created",
            None,
            serde_json::json!({"lanes":validated.manifest.lanes.len()}),
        )],
    )?;
    File::open(&swarm_root)?.sync_all()?;
    Ok(dir)
}

pub fn read_manifest(dir: &Path) -> Result<Manifest> {
    let validated: ValidatedManifest =
        serde_json::from_slice(&fs::read(dir.join("manifest.json"))?)?;
    if validated.manifest.schema != super::manifest::SCHEMA {
        bail!("unsupported retained swarm manifest schema");
    }
    Ok(validated.manifest)
}

fn transaction_paths(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir.join("transactions"))? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.len() == 25
            && name.ends_with(".json")
            && name[..20].bytes().all(|b| b.is_ascii_digit())
        {
            if !entry.file_type()?.is_file() {
                bail!("swarm transaction is not a regular file");
            }
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

fn read_transaction(path: &Path) -> Result<Transaction> {
    let transaction: Transaction = serde_json::from_slice(&fs::read(path)?)
        .with_context(|| format!("read swarm transaction {}", path.display()))?;
    if transaction.schema != "agent-delegate-swarm-transaction/1"
        || transaction.state.schema != "agent-delegate-swarm-state/1"
    {
        bail!("unsupported swarm transaction schema");
    }
    Ok(transaction)
}

pub fn read_state(dir: &Path) -> Result<SwarmState> {
    let paths = transaction_paths(dir)?;
    let newest = paths.last().context("swarm has no published state")?;
    let transaction = read_transaction(newest)?;
    if newest
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse::<u64>().ok())
        != Some(transaction.state.revision)
    {
        bail!("swarm transaction revision does not match its identity");
    }
    Ok(transaction.state)
}

pub fn read_events(dir: &Path) -> Result<Vec<SwarmEvent>> {
    let mut events = Vec::new();
    let mut revision = 0;
    for path in transaction_paths(dir)? {
        let transaction = read_transaction(&path)?;
        revision += 1;
        if transaction.state.revision != revision {
            bail!("swarm transaction history has a gap");
        }
        for event in transaction.events {
            if event.sequence != events.len() as u64 + 1 {
                bail!("swarm event history has a gap");
            }
            events.push(event);
        }
    }
    Ok(events)
}

pub fn read_events_after(dir: &Path, after: u64) -> Result<Vec<SwarmEvent>> {
    if after == 0 {
        return read_events(dir);
    }
    let paths = transaction_paths(dir)?;
    let mut low = 0;
    let mut high = paths.len();
    while low < high {
        let middle = low + (high - low) / 2;
        if read_transaction(&paths[middle])?.state.sequence <= after {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    let mut events = Vec::new();
    let mut expected = after.checked_add(1).context("event cursor overflow")?;
    for path in &paths[low..] {
        for event in read_transaction(path)?.events {
            if event.sequence <= after {
                continue;
            }
            if event.sequence != expected {
                bail!("swarm event history has a gap after cursor {after}");
            }
            expected = expected.checked_add(1).context("event sequence overflow")?;
            events.push(event);
        }
    }
    Ok(events)
}

pub fn event(kind: &str, lane: Option<&str>, data: serde_json::Value) -> SwarmEvent {
    SwarmEvent {
        schema: "agent-delegate-swarm-event/1".into(),
        sequence: 0,
        at: Utc::now(),
        kind: kind.into(),
        lane: lane.map(str::to_owned),
        data,
    }
}

pub fn update<T>(
    dir: &Path,
    change: impl FnOnce(&mut SwarmState, &mut Vec<SwarmEvent>) -> Result<T>,
) -> Result<T> {
    let _lock = lock(&dir.join("state.lock"), false)?;
    let mut state = read_state(dir)?;
    let before = serde_json::to_vec(&state)?;
    let mut events = Vec::new();
    let result = change(&mut state, &mut events)?;
    if before != serde_json::to_vec(&state)? || !events.is_empty() {
        publish(dir, state, events)?;
    }
    Ok(result)
}

fn publish(dir: &Path, mut state: SwarmState, mut events: Vec<SwarmEvent>) -> Result<()> {
    state.revision += 1;
    state.updated_at = Utc::now();
    for event in &mut events {
        state.sequence += 1;
        event.sequence = state.sequence;
    }
    let destination = dir
        .join("transactions")
        .join(format!("{:020}.json", state.revision));
    let temporary = dir.join("transactions").join(format!(
        ".{}-{}.partial",
        state.revision,
        std::process::id()
    ));
    let cache = serde_json::to_vec(&state)?;
    let cache_temporary = dir.join(format!(
        ".state-{}-{}.partial",
        state.revision,
        std::process::id()
    ));
    let bytes = serde_json::to_vec(&Transaction {
        schema: "agent-delegate-swarm-transaction/1".into(),
        state,
        events,
    })?;
    write_private(&temporary, &bytes)?;
    // The lock gives one publisher a revision; link never replaces its history.
    fs::hard_link(&temporary, &destination)?;
    fs::remove_file(temporary)?;
    File::open(dir.join("transactions"))?.sync_all()?;
    // Transactions are authoritative; the cache also wakes event monitors.
    write_private(&cache_temporary, &cache)?;
    fs::rename(cache_temporary, dir.join("state.json"))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
