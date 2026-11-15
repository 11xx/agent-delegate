use super::*;

const RUN_PAGE: usize = 100;

/// Directory-name order and retained live tickets, independent of run metadata.
#[derive(Clone)]
pub struct RunList {
    handles: Vec<String>,
    ordered: Vec<String>,
    times: BTreeMap<String, Option<DateTime<Utc>>>,
    dirty: BTreeSet<String>,
    pub(super) loaded: BTreeMap<String, Row>,
    pub(super) excluded: BTreeSet<String>,
    active: BTreeMap<String, crate::admission::Entry>,
    limit: usize,
    pub admission: crate::admission::Ledger,
}

impl Default for RunList {
    fn default() -> Self {
        Self {
            handles: Vec::new(),
            ordered: Vec::new(),
            times: BTreeMap::new(),
            dirty: BTreeSet::new(),
            loaded: BTreeMap::new(),
            excluded: BTreeSet::new(),
            active: BTreeMap::new(),
            limit: RUN_PAGE,
            admission: Default::default(),
        }
    }
}

fn dispatch(handle: &str) -> Option<DateTime<Utc>> {
    handle
        .as_bytes()
        .windows(16)
        .enumerate()
        .find_map(|(index, bytes)| {
            if bytes[8] != b'T'
                || bytes[15] != b'Z'
                || bytes
                    .iter()
                    .enumerate()
                    .any(|(i, b)| i != 8 && i != 15 && !b.is_ascii_digit())
            {
                return None;
            }
            chrono::NaiveDateTime::parse_from_str(&handle[index..index + 16], "%Y%m%dT%H%M%SZ")
                .ok()
                .map(|time| time.and_utc())
        })
}

impl RunList {
    /// Opens one directory listing and no file beneath a run directory.
    pub fn open(store: &RunStore, admission: crate::admission::Ledger) -> Result<Self> {
        let mut list = Self::default();
        list.discover(store)?;
        list.admission(admission, store);
        Ok(list)
    }

    pub(super) fn discover(&mut self, store: &RunStore) -> Result<()> {
        self.handles = store
            .list_paths()?
            .into_iter()
            .map(|paths| paths.handle)
            .collect();
        self.handles.sort_by_cached_key(|handle| {
            (
                std::cmp::Reverse(dispatch(handle)),
                std::cmp::Reverse(handle.clone()),
            )
        });
        self.times = self
            .handles
            .iter()
            .map(|handle| (handle.clone(), dispatch(handle)))
            .collect();
        self.loaded
            .retain(|handle, _| self.times.contains_key(handle));
        self.excluded
            .retain(|handle| self.times.contains_key(handle));
        self.order();
        Ok(())
    }

    pub(super) fn admission(&mut self, admission: crate::admission::Ledger, store: &RunStore) {
        self.active = admission
            .entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry.phase,
                    crate::admission::Phase::Queued | crate::admission::Phase::Admitted
                ) && entry.dir.parent() == Some(store.runs_dir().as_path())
            })
            .map(|entry| (entry.handle.clone(), entry.clone()))
            .collect();
        self.admission = admission;
        self.order();
    }

    /// Handles whose ticket is still admitted though the run's own record
    /// says it ended: nothing has reconciled the ledger since.
    pub(super) fn ended_tickets(&self) -> Vec<String> {
        self.active
            .iter()
            .filter(|(handle, entry)| {
                entry.phase == crate::admission::Phase::Admitted
                    && self
                        .loaded
                        .get(*handle)
                        .is_some_and(|row| row.ended.is_some())
            })
            .map(|(handle, _)| handle.clone())
            .collect()
    }

    fn order(&mut self) {
        self.ordered = self
            .handles
            .iter()
            .filter(|handle| self.active.contains_key(*handle))
            .chain(
                self.handles
                    .iter()
                    .filter(|handle| !self.active.contains_key(*handle)),
            )
            .cloned()
            .collect();
    }

    /// Expose the next page without opening its run files.
    pub fn older(&mut self) {
        self.limit = self.limit.saturating_add(RUN_PAGE);
    }

    pub fn more(&self) -> bool {
        self.limit < self.handles.len()
    }

    pub(super) fn invalidate(&mut self, handle: String) {
        self.dirty.insert(handle.clone());
        self.excluded.remove(&handle);
    }

    /// Metadata is loaded only for the handles the viewport requests.
    pub fn load_visible(
        &mut self,
        store: &RunStore,
        scope: &Scope,
        handles: &[String],
    ) -> RowChanges {
        let mut retry = RowChanges::default();
        for handle in handles {
            if (self.loaded.contains_key(handle) && !self.dirty.contains(handle))
                || self.excluded.contains(handle)
            {
                continue;
            }
            if !self.update(store, scope, handle) {
                retry.handles.insert(handle.clone());
            }
        }
        retry
    }

    fn update(&mut self, store: &RunStore, scope: &Scope, handle: &str) -> bool {
        let Ok(paths) = store.paths(handle) else {
            return true;
        };
        if !paths.dir.is_dir() {
            self.handles.retain(|item| item != handle);
            self.ordered.retain(|item| item != handle);
            self.times.remove(handle);
            self.loaded.remove(handle);
            return true;
        }
        if !in_scope(&paths, scope) {
            self.excluded.insert(handle.into());
            self.loaded.remove(handle);
            return true;
        }
        let deadline = Instant::now() + ACTION_CHECK_WAIT;
        match events::read_until(&paths, deadline) {
            Ok(events) => {
                self.loaded
                    .insert(handle.into(), row_with_events(&paths, Some(events)));
                self.dirty.remove(handle);
                true
            }
            Err(_) => {
                self.loaded
                    .entry(handle.into())
                    .or_insert_with(|| row_with_events(&paths, None));
                if Instant::now() >= deadline {
                    self.dirty.insert(handle.into());
                    false
                } else {
                    self.dirty.remove(handle);
                    true
                }
            }
        }
    }

    pub fn rows(&self) -> Vec<Row> {
        self.ordered
            .iter()
            .filter(|handle| !self.excluded.contains(*handle))
            .take(self.limit.max(self.active.len()))
            .map(|handle| {
                let mut row = self.loaded.get(handle).cloned().unwrap_or_else(|| Row {
                    metadata_loaded: false,
                    handle: handle.clone(),
                    label: handle.clone(),
                    indicator: Indicator::Unknown,
                    backend: "…".into(),
                    model: "…".into(),
                    effort: "…".into(),
                    arc: None,
                    dispatched: self.times.get(handle).copied().flatten(),
                    ended: None,
                    activity: "loading metadata…".into(),
                    session: None,
                    steer: SteerSupport::Blocked("metadata is loading".into()),
                });
                if let Some(entry) = self.active.get(handle) {
                    if row.ended.is_none() && entry.phase == crate::admission::Phase::Queued {
                        row.indicator = Indicator::Queued;
                        row.activity = queue_text(entry);
                    } else if !self.loaded.contains_key(handle) {
                        row.indicator = Indicator::Running;
                    }
                }
                row
            })
            .collect()
    }
}

pub(super) fn queue_text(entry: &crate::admission::Entry) -> String {
    format!(
        "queued #{} · {}",
        entry
            .position
            .map_or_else(|| "?".into(), |position| position.to_string()),
        entry.reason
    )
}

/// The admission screen: the launches waiting in order, each cap with what
/// it holds, and the seats in use by backend. What is waiting comes first so
/// a short terminal still shows it. A heading starts its line and what it
/// holds is indented under it.
pub(super) fn admission_text(ledger: &crate::admission::Ledger) -> String {
    use crate::admission::Phase;
    let admitted = |matches: &dyn Fn(&crate::admission::Entry) -> bool| {
        ledger
            .entries
            .iter()
            .filter(|entry| entry.phase == Phase::Admitted && matches(entry))
            .count()
    };
    let mut running: std::collections::BTreeMap<&str, usize> = Default::default();
    for entry in &ledger.entries {
        if entry.phase == Phase::Admitted {
            *running.entry(entry.backend.as_str()).or_default() += 1;
        }
    }
    let mut text = String::from("Host admission\n\nWaiting launches\n");
    let mut queued: Vec<_> = ledger
        .entries
        .iter()
        .filter(|entry| entry.phase == Phase::Queued)
        .collect();
    queued.sort_by_key(|entry| entry.position);
    if queued.is_empty() {
        text.push_str("  none\n");
    }
    for entry in queued {
        text.push_str(&format!(
            "  {} · {} · {}\n",
            entry.handle,
            entry.backend,
            queue_text(entry)
        ));
    }
    text.push_str("\nBackend caps\n");
    if ledger.caps.backend.is_empty() {
        text.push_str("  none: every backend is unlimited\n");
    }
    for (key, cap) in &ledger.caps.backend {
        let used = admitted(&|entry| entry.backend == *key);
        text.push_str(&format!("  {key}: {cap}, {used} in use\n"));
    }
    text.push_str("\nRepository caps\n");
    if ledger.caps.repository.is_empty() {
        text.push_str("  none: every repository is unlimited\n");
    }
    for (key, cap) in &ledger.caps.repository {
        let used = admitted(&|entry| entry.repository.to_string_lossy() == *key);
        text.push_str(&format!("  {key}: {cap}, {used} in use\n"));
    }
    text.push_str("\nRunning\n");
    if running.is_empty() {
        text.push_str("  nothing\n");
    }
    for (backend, count) in &running {
        text.push_str(&format!("  {backend}: {count}\n"));
    }
    text
}
