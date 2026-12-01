use super::manifest::{self, Lane, Manifest};
use super::resources::{self, LaneResources, ResourceUse};
use super::store::{self, LanePhase, ProcessIdentity};
use anyhow::{bail, Context, Result};
use chrono::Utc;
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const RESOURCE_RECHECK: Duration = Duration::from_secs(30);
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(60);

pub fn start_controller(dir: &Path) -> Result<()> {
    let _lock = store::lock(&dir.join("launch-controller.lock"), false)?;
    let state = store::read_state(dir)?;
    if state.terminal()
        || (!state.controller_stopping
            && state
                .controller
                .as_ref()
                .is_some_and(ProcessIdentity::is_live))
    {
        return Ok(());
    }
    let image = crate::own_image();
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join("controller.log"))?;
    let (mut child, placement) = crate::user_unit::spawn(
        &format!("agent-delegate-swarm-{}-{}", state.id, state.revision),
        &image,
        |command| {
            command
                .args(["swarm-controller", "--swarm-dir"])
                .arg(dir)
                .stdin(Stdio::null())
                .stdout(log.try_clone()?)
                .stderr(log.try_clone()?)
                .process_group(0);
            Ok(())
        },
    )?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let current = store::read_state(dir)?;
        if current
            .controller
            .as_ref()
            .is_some_and(|identity| identity.pid == child.id() && identity.is_live())
            || current.terminal()
        {
            store::update(dir, |state, events| {
                state.controller_placement = Some(placement.clone());
                events.push(store::event(
                    "controller-placement",
                    None,
                    serde_json::json!(placement),
                ));
                Ok(())
            })?;
            return Ok(());
        }
        if let Some(status) = child.try_wait()? {
            bail!("swarm controller exited before registering: {status}; inspect its retained controller.log");
        }
        if Instant::now() >= deadline {
            bail!("swarm controller has not registered; its launch is retained and must not be duplicated");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub fn run_controller(dir: &Path) -> Result<()> {
    let _owner = store::lock(&dir.join("controller.lock"), false)?;
    let run_store = crate::RunStore::from_env()?;
    let manifest = store::read_manifest(dir)?;
    store::update(dir, |state, events| {
        state.controller = Some(ProcessIdentity::capture(std::process::id())?);
        state.controller_stopping = false;
        state.controller_failure = None;
        events.push(store::event(
            "controller-started",
            None,
            serde_json::json!({"pid":std::process::id()}),
        ));
        Ok(())
    })?;
    let result = controller_loop(dir, &run_store, &manifest);
    store::update(dir, |state, events| {
        state.controller = None;
        state.controller_stopping = false;
        state.controller_failure = result.as_ref().err().map(|error| format!("{error:#}"));
        events.push(store::event(
            if result.is_ok() {
                "controller-ended"
            } else {
                "controller-failed"
            },
            None,
            serde_json::json!({"terminal":state.terminal(),"error":state.controller_failure}),
        ));
        Ok(())
    })?;
    result
}

fn controller_loop(dir: &Path, run_store: &crate::RunStore, manifest: &Manifest) -> Result<()> {
    fs::create_dir_all(run_store.runs_dir())?;
    let monitor = crate::events::EventMonitor::new(&run_store.runs_dir())?;
    monitor.watch(dir)?;
    let mut watched = BTreeSet::new();
    loop {
        {
            let _admission = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
            reconcile(dir, run_store, manifest)?;
        }
        let state = store::read_state(dir)?;
        if state.terminal() {
            return Ok(());
        }
        if (state.paused || state.quota_stop.is_some())
            && !state
                .lanes
                .values()
                .any(|lane| lane.phase.active() || lane.phase == LanePhase::Uncertain)
        {
            let halted = store::update(dir, |state, events| {
                if (!state.paused && state.quota_stop.is_none())
                    || state
                        .lanes
                        .values()
                        .any(|lane| lane.phase.active() || lane.phase == LanePhase::Uncertain)
                {
                    return Ok(false);
                }
                state.controller_stopping = true;
                for lane in &manifest.lanes {
                    let retained = &state.lanes[&lane.id];
                    if !retained.phase.terminal() {
                        events.push(store::event("handoff", Some(&lane.id), serde_json::json!({
                            "schema":"agent-delegate-swarm-handoff/1","reason":state.quota_stop.as_deref().unwrap_or("swarm paused"),
                            "handle":retained.handle,"attempt":retained.attempt,"subject":lane.subject,"phase":retained.phase
                        })));
                    }
                }
                Ok(true)
            })?;
            if halted {
                return Ok(());
            }
        }
        let mut candidates: Vec<_> = manifest.lanes.iter().collect();
        candidates.sort_by_key(|lane| (std::cmp::Reverse(lane.priority), lane.id.as_str()));
        let mut launched = false;
        for lane in candidates {
            let _admission = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
            let state = store::read_state(dir)?;
            let retained = &state.lanes[&lane.id];
            let ready = retained.phase == LanePhase::Queued
                || (retained.phase == LanePhase::RetryWait
                    && retained.retry_at.is_some_and(|at| at <= Utc::now()));
            if !ready || state.paused || state.quota_stop.is_some() {
                continue;
            }
            if !lane
                .depends_on
                .iter()
                .all(|dependency| state.lanes[dependency].phase == LanePhase::Succeeded)
            {
                continue;
            }
            if manifest
                .max_launches
                .is_some_and(|maximum| state.launches >= maximum)
            {
                store::update(dir, |state, events| {
                    state.paused = true;
                    events.push(store::event(
                        "launch-budget-reached",
                        None,
                        serde_json::json!({"launches":state.launches}),
                    ));
                    Ok(())
                })?;
                break;
            }
            if let Some(reason) = allowance_hold(manifest)? {
                set_hold(dir, &lane.id, &reason)?;
                if reason.starts_with("allowance threshold:") {
                    store::update(dir, |state, events| {
                        state.quota_stop = Some(reason.clone());
                        events.push(store::event(
                            "allowance-stop",
                            None,
                            serde_json::json!({"reason":reason}),
                        ));
                        Ok(())
                    })?;
                    break;
                }
                continue;
            }
            let uses = resource_uses(run_store, Some(&state.id))?;
            if let Some(reason) = resources::admit(
                &state.guards,
                &lane_resources(lane, &retained.route.model)?,
                &uses,
            )? {
                set_hold(dir, &lane.id, &reason)?;
                continue;
            }
            if let Some(reason) = repository_item_hold(run_store, &state.id, lane)? {
                set_hold(dir, &lane.id, &reason)?;
                continue;
            }
            launch_lane(dir, run_store, manifest, lane)?;
            launched = true;
        }
        let state = store::read_state(dir)?;
        if state.terminal() {
            continue;
        }
        for swarm in swarm_directories(run_store)? {
            for lane in store::read_state(&swarm)?
                .lanes
                .values()
                .filter(|lane| lane.phase.active() || lane.phase == LanePhase::Uncertain)
            {
                if let Some(handle) = &lane.handle {
                    let paths = run_store.paths(handle)?;
                    if paths.dir.is_dir() && watched.insert(paths.dir.clone()) {
                        monitor.watch(&paths.dir)?;
                    }
                }
            }
        }
        if launched {
            continue;
        }
        let now = Utc::now();
        let retry_delay = state
            .lanes
            .values()
            .filter_map(|lane| lane.retry_at)
            .filter(|at| *at > now)
            .map(|at| (at - now).to_std().unwrap_or_default())
            .min();
        let delay = retry_delay.map_or(RESOURCE_RECHECK, |delay| delay.min(RESOURCE_RECHECK));
        monitor.wait_until(Some(Instant::now() + delay))?;
    }
}

fn set_hold(dir: &Path, lane: &str, reason: &str) -> Result<()> {
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(lane).context("unknown lane")?;
        if retained.reason.as_deref() != Some(reason) {
            retained.reason = Some(reason.into());
            events.push(store::event(
                "held",
                Some(lane),
                serde_json::json!({"reason":reason}),
            ));
        }
        Ok(())
    })
}

fn lane_resources(lane: &Lane, model: &str) -> Result<LaneResources> {
    Ok(LaneResources {
        backend: lane.backend.clone(),
        model: model.into(),
        repository: lane.repo.display().to_string(),
        builds: lane.builds,
        memory_bytes: crate::memory::parse_size(&lane.memory_max)?,
    })
}

fn swarm_directories(run_store: &crate::RunStore) -> Result<Vec<PathBuf>> {
    let entries = match fs::read_dir(store::root(run_store)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut directories = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() && entry.path().join("manifest.json").is_file() {
            directories.push(entry.path());
        }
    }
    directories.sort();
    Ok(directories)
}

/// The seats in use on the host. A lane frees its seat once its run has
/// stored an exit, except a lane of the swarm `admitting` names, the one
/// whose controller is choosing its next launch: that lane holds its seat
/// until its swarm's state records the outcome, which may stop the swarm.
/// The seat and the stop then change in one reconciliation, and no lane is
/// launched between them.
fn resource_uses(run_store: &crate::RunStore, admitting: Option<&str>) -> Result<Vec<ResourceUse>> {
    let mut uses = Vec::new();
    for dir in swarm_directories(run_store)? {
        let state = store::read_state(&dir)?;
        let manifest = store::read_manifest(&dir)?;
        for lane in &manifest.lanes {
            let retained = &state.lanes[&lane.id];
            if retained.phase.active() || retained.phase == LanePhase::Uncertain {
                if admitting != Some(state.id.as_str())
                    && matches!(retained.phase, LanePhase::Running | LanePhase::Frozen)
                    && retained
                        .handle
                        .as_ref()
                        .map(|handle| run_store.paths(handle)?.read_exit_stored())
                        .transpose()?
                        .flatten()
                        .is_some()
                {
                    continue;
                }
                uses.push(ResourceUse {
                    lane_id: format!("{}:{}", state.id, lane.id),
                    backend: lane.backend.clone(),
                    model: retained.route.model.clone(),
                    repository: lane.repo.display().to_string(),
                    builds: lane.builds,
                    memory_bytes: crate::memory::parse_size(&lane.memory_max)?,
                    frozen: retained.phase == LanePhase::Frozen
                        && retained.freeze_intent != Some(false),
                });
            }
        }
    }
    Ok(uses)
}

fn repository_item_hold(
    run_store: &crate::RunStore,
    current_id: &str,
    candidate: &Lane,
) -> Result<Option<String>> {
    let items: BTreeSet<_> = candidate
        .items
        .iter()
        .chain(candidate.subject.journal.iter())
        .collect();
    if items.is_empty() {
        return Ok(None);
    }
    for dir in swarm_directories(run_store)? {
        let state = store::read_state(&dir)?;
        let manifest = store::read_manifest(&dir)?;
        for lane in &manifest.lanes {
            if state.id == current_id && lane.id == candidate.id {
                continue;
            }
            if lane.repo != candidate.repo {
                continue;
            }
            let retained = &state.lanes[&lane.id];
            if !retained.phase.active() && retained.phase != LanePhase::Uncertain {
                continue;
            }
            if let Some(item) = lane
                .items
                .iter()
                .chain(lane.subject.journal.iter())
                .find(|item| items.contains(item))
            {
                return Ok(Some(format!(
                    "item {item:?} is held by {}:{}",
                    state.id, lane.id
                )));
            }
        }
    }
    Ok(None)
}

fn allowance_hold(manifest: &Manifest) -> Result<Option<String>> {
    let Some(policy) = &manifest.allowance else {
        return Ok(None);
    };
    let mut command = Command::new(&policy.probe[0]);
    command.args(&policy.probe[1..]);
    let output =
        match crate::user_unit::probe(&mut command, Instant::now() + Duration::from_secs(5)) {
            Ok(output) if output.status.success() => output,
            _ => {
                return Ok(Some(
                    "allowance probe unavailable; no launch admitted".into(),
                ))
            }
        };
    let value: serde_json::Value = match serde_json::from_slice(&output.stdout) {
        Ok(value) => value,
        Err(_) => {
            return Ok(Some(
                "allowance probe returned invalid JSON; no launch admitted".into(),
            ))
        }
    };
    let Some(used) = value["used_percent"]
        .as_f64()
        .filter(|used| used.is_finite() && (0.0..=100.0).contains(used))
    else {
        return Ok(Some(
            "allowance probe omitted used_percent in [0,100]; no launch admitted".into(),
        ));
    };
    Ok(
        (used + policy.reserve_percent >= policy.stop_percent).then(|| {
            format!(
                "allowance threshold: {used}% used plus {}% finish reserve reaches {}%",
                policy.reserve_percent, policy.stop_percent
            )
        }),
    )
}

fn launch_lane(
    dir: &Path,
    run_store: &crate::RunStore,
    manifest: &Manifest,
    lane: &Lane,
) -> Result<()> {
    let state = store::read_state(dir)?;
    let retained = &state.lanes[&lane.id];
    let resolved = match manifest::resolve_lane(lane) {
        Ok(route) => route,
        Err(error) => {
            return handoff(
                dir,
                &lane.id,
                &format!("route no longer validates: {error:#}"),
            )
        }
    };
    if resolved.model != retained.route.model
        || resolved.effort != retained.route.effort
        || resolved.provider != retained.route.provider
    {
        return handoff(
            dir,
            &lane.id,
            "resolved route changed since manifest validation; submit an explicitly revised swarm",
        );
    }
    let resume = retained.handle.clone().filter(|_| !retained.fresh);
    if let Some(previous) = &resume {
        let previous_paths = run_store.paths(previous)?;
        let meta = previous_paths.read_meta()?;
        let ended = previous_paths
            .read_exit_stored()?
            .map(|exit| exit.end_timestamp);
        if meta.session_id.is_none()
            || ended
                .is_none_or(|at| (Utc::now() - at).num_seconds() >= manifest.warm_seconds as i64)
        {
            return handoff(dir, &lane.id, "retained session is unavailable or cold; requeue --fresh requires a reconstruction --brief and --reason");
        }
    }
    let attempt = retained
        .attempt
        .checked_add(1)
        .context("lane attempt overflow")?;
    let label = format!("swarm-{}-{}-{attempt}", state.id, lane.id);
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
        retained.phase = LanePhase::Launching;
        retained.attempt = attempt;
        retained.launch_label = Some(label.clone());
        retained.launch_process = None;
        retained.intent_at = Some(Utc::now());
        retained.retry_at = None;
        retained.reason = None;
        retained.cancel_requested = false;
        state.launches += 1;
        events.push(store::event(
            "launch-intent",
            Some(&lane.id),
            serde_json::json!({"label":label,"resume":resume,"attempt":attempt}),
        ));
        Ok(())
    })?;
    let log = dir
        .join("lanes")
        .join(&lane.id)
        .join(format!("launch-{attempt}.log"));
    let output_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&log)?;
    let mut child = Command::new(crate::own_image())
        .args([
            "swarm",
            "launch-internal",
            &state.id,
            &lane.id,
            &attempt.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(output_file.try_clone()?)
        .stderr(output_file)
        .process_group(0)
        .spawn()
        .context("start swarm lane launch helper")?;
    let deadline = Instant::now() + LAUNCH_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break Some(status);
        }
        if Instant::now() >= deadline {
            // Killing a launch process cannot remove a run it already retained.
            unsafe {
                libc::killpg(child.id() as libc::pid_t, libc::SIGKILL);
            }
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let detail = fs::read_to_string(&log).unwrap_or_default();
    let reported = detail.lines().find_map(|line| {
        line.strip_prefix("handle:")
            .map(str::trim)
            .filter(|handle| !handle.is_empty())
            .map(str::to_owned)
    });
    let matches = matching_runs(run_store, &label)?;
    let handle = reported
        .filter(|reported| matches.iter().any(|paths| &paths.handle == reported))
        .or_else(|| (matches.len() == 1).then(|| matches[0].handle.clone()));
    if let Some(handle) = handle {
        bind_handle(dir, &lane.id, &handle)?;
    } else if status.is_some_and(|status| !status.success())
        && matches.is_empty()
        && detail.contains(crate::memory::ADMISSION_REFUSED)
    {
        store::update(dir, |state, events| {
            let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
            retained.phase = LanePhase::RetryWait;
            retained.retry_at = Some(Utc::now() + chrono::Duration::seconds(30));
            retained.reason = Some("native memory admission held the launch".into());
            events.push(store::event(
                "admission-held",
                Some(&lane.id),
                serde_json::json!({"retry_seconds":30}),
            ));
            Ok(())
        })?;
    } else if matches.is_empty() && status.is_some() {
        store::update(dir, |state, events| {
            let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
            retained.phase = LanePhase::Failed;
            retained.finished_at = Some(Utc::now());
            retained.reason = Some(
                "launch exited without creating a retained run; inspect its launch log".into(),
            );
            events.push(store::event("lane-outcome",Some(&lane.id),serde_json::json!({"schema":"agent-delegate-swarm-outcome/2","phase":"failed","dispatched":false,"attempt":attempt,"subject":lane.subject})));
            Ok(())
        })?;
    } else {
        store::update(dir, |state, events| {
            let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
            retained.phase = LanePhase::Uncertain;
            retained.reason = Some(
                "launch has no unique retained run; inspect its launch log before recovery".into(),
            );
            events.push(store::event(
                "launch-uncertain",
                Some(&lane.id),
                serde_json::json!({"label":label,"matches":matches.len()}),
            ));
            Ok(())
        })?;
    }
    Ok(())
}

pub fn launch_worker(dir: &Path, lane_id: &str, attempt: u32) -> Result<()> {
    let run_store = crate::RunStore::from_env()?;
    let manifest = store::read_manifest(dir)?;
    let lane = manifest
        .lanes
        .iter()
        .find(|lane| lane.id == lane_id)
        .context("unknown launch lane")?;
    let state = store::read_state(dir)?;
    let retained = &state.lanes[lane_id];
    if retained.phase != LanePhase::Launching || retained.attempt != attempt {
        bail!("lane launch intent is no longer current");
    }
    let label = retained
        .launch_label
        .clone()
        .context("lane launch has no label")?;
    if !matching_runs(&run_store, &label)?.is_empty() {
        bail!("lane launch already has a retained run");
    }
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(lane_id).context("lane missing")?;
        if retained.phase != LanePhase::Launching
            || retained.attempt != attempt
            || retained
                .launch_process
                .as_ref()
                .is_some_and(ProcessIdentity::is_live)
        {
            bail!("lane launch intent already has an owner");
        }
        retained.launch_process = Some(ProcessIdentity::capture(std::process::id())?);
        events.push(store::event(
            "launch-owned",
            Some(lane_id),
            serde_json::json!({"attempt":attempt}),
        ));
        Ok(())
    })?;
    let resume = retained.handle.clone().filter(|_| !retained.fresh);
    let brief = retained.replacement_brief.as_ref().unwrap_or(&lane.brief);
    let mut command = Command::new(crate::own_image());
    if let Some(previous) = &resume {
        command.args(["resume", previous]);
    } else {
        command.args([
            "run",
            "--profile",
            &lane.profile,
            "--backend",
            &lane.backend,
        ]);
        route_arguments(&mut command, lane);
        command.arg("--repo").arg(&lane.repo);
    }
    command
        .arg("--brief")
        .arg(brief)
        .args([
            "--label",
            &label,
            "--memory-max",
            &lane.memory_max,
            "--no-watch",
            "--arc",
        ])
        .arg("--priority")
        .arg(lane.priority.to_string())
        .current_dir(&lane.repo)
        .env("CARGO_BUILD_JOBS", state.guards.build_jobs.to_string())
        .env(
            "CMAKE_BUILD_PARALLEL_LEVEL",
            state.guards.build_jobs.to_string(),
        )
        .env("MAKEFLAGS", format!("-j{}", state.guards.build_jobs));
    command.env_remove(crate::memory::CPU_QUOTA_VARIABLE);
    command.env_remove(crate::memory::CPU_QUOTA_BEST_EFFORT_VARIABLE);
    if let Some(quota) = state.guards.cpu_quota_percent {
        command.env(crate::memory::CPU_QUOTA_VARIABLE, quota.percent.to_string());
        if !quota.required {
            command.env(crate::memory::CPU_QUOTA_BEST_EFFORT_VARIABLE, "1");
        }
    }
    if let Some(change) = &lane.subject.change {
        command.args(["--change", change]);
    }
    if let Some(journal) = &lane.subject.journal {
        command.args(["--journal", journal]);
    }
    Err(command.exec()).context("execute retained swarm launch")
}

fn route_arguments(command: &mut Command, lane: &Lane) {
    if let Some(directed) = &lane.directed {
        command.args([
            "--model",
            &directed.model,
            "--effort",
            &directed.effort,
            "--provider",
            &directed.provider,
            "--reason",
            &directed.reason,
        ]);
        if directed.operator_named {
            command.arg("--operator-named");
        }
    }
    if let Some(variant) = &lane.variant {
        command.args(["--variant", variant]);
    }
    if let Some(author) = &lane.author {
        command.args(["--author", author]);
    }
    if lane.allow_experimental {
        command.arg("--allow-experimental");
    }
    if lane.allow_cross_pool {
        command.arg("--allow-cross-pool");
    }
}

fn matching_runs(store: &crate::RunStore, label: &str) -> Result<Vec<crate::RunPaths>> {
    let mut found = Vec::new();
    for paths in store.list_paths()? {
        if !paths
            .handle
            .starts_with(&format!("{}-", crate::sanitize_label(label)?))
        {
            continue;
        }
        match paths.read_meta() {
            Ok(meta) if meta.label == label => found.push(paths),
            Ok(_) => {}
            Err(error) => {
                // A half-written metadata file can be this launch; do not turn
                // an unreadable run into proof that dispatch did not happen.
                if paths.meta.exists() {
                    return Err(error).context("read run metadata during swarm launch recovery");
                }
            }
        }
    }
    Ok(found)
}

fn bind_handle(dir: &Path, lane: &str, handle: &str) -> Result<()> {
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(lane).context("lane missing")?;
        retained.phase = LanePhase::Running;
        retained.handle = Some(handle.into());
        if !retained.handles.iter().any(|previous| previous == handle) {
            retained.handles.push(handle.into());
        }
        retained.launch_process = None;
        retained.fresh = false;
        retained.reason = None;
        events.push(store::event(
            "launched",
            Some(lane),
            serde_json::json!({"handle":handle,"attempt":retained.attempt}),
        ));
        Ok(())
    })
}

fn reconcile(dir: &Path, run_store: &crate::RunStore, manifest: &Manifest) -> Result<()> {
    let state = store::read_state(dir)?;
    for lane in &manifest.lanes {
        let retained = &state.lanes[&lane.id];
        if let Some(wanted) = retained.freeze_intent {
            let paths = run_store.paths(
                retained
                    .handle
                    .as_ref()
                    .context("freeze intent has no run handle")?,
            )?;
            if paths.read_exit_stored()?.is_none() {
                if resources::observe_run_frozen(&paths)? != wanted {
                    resources::set_run_frozen(&paths, wanted)?;
                }
                store::update(dir, |state, events| {
                    let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
                    retained.phase = if wanted {
                        LanePhase::Frozen
                    } else {
                        LanePhase::Running
                    };
                    retained.freeze_intent = None;
                    events.push(store::event(
                        "freeze-reconciled",
                        Some(&lane.id),
                        serde_json::json!({"frozen":wanted,"handle":paths.handle}),
                    ));
                    Ok(())
                })?;
                continue;
            }
        }
        if matches!(retained.phase, LanePhase::Launching | LanePhase::Uncertain) {
            if let Some(label) = &retained.launch_label {
                let found = matching_runs(run_store, label)?;
                if found.len() == 1 {
                    bind_handle(dir, &lane.id, &found[0].handle)?;
                    continue;
                }
            }
            if retained.phase == LanePhase::Launching
                && !retained
                    .launch_process
                    .as_ref()
                    .is_some_and(ProcessIdentity::is_live)
                && retained.intent_at.is_some_and(|at| {
                    (Utc::now() - at).num_seconds() >= LAUNCH_TIMEOUT.as_secs() as i64
                })
            {
                store::update(dir, |state, events| {
                    let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
                    retained.phase = LanePhase::Uncertain;
                    retained.reason = Some("controller ended during dispatch; no unique retained run establishes its outcome".into());
                    events.push(store::event(
                        "launch-uncertain",
                        Some(&lane.id),
                        serde_json::json!({"recovered":true}),
                    ));
                    Ok(())
                })?;
            }
            continue;
        }
        if !matches!(retained.phase, LanePhase::Running | LanePhase::Frozen) {
            continue;
        }
        let handle = retained
            .handle
            .as_ref()
            .context("running lane has no run handle")?;
        let paths = run_store.paths(handle)?;
        let Some(exit) = paths
            .read_exit_stored()?
            .or(crate::reconcile_lost_executor(&paths)?)
        else {
            continue;
        };
        store::update(dir, |state, events| {
            let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
            retained.finished_at = Some(exit.end_timestamp);
            retained.freeze_intent = None;
            retained.reason = exit.reason.clone();
            let reason_text = exit.reason.as_deref().map(terminal_reason);
            let quota = reason_text.is_some_and(|reason| reason.starts_with("usage-limit:"));
            let policy = reason_text.is_some_and(|reason| reason.starts_with("policy:"));
            let authentication =
                reason_text.is_some_and(|reason| reason.starts_with("authentication:"));
            let capacity = reason_text.is_some_and(|reason| reason.starts_with("capacity:"));
            if quota {
                state.quota_stop = Some(format!("{} exhausted its allowance", lane.id));
                events.push(store::event(
                    "quota-stop",
                    Some(&lane.id),
                    serde_json::json!({"handle":handle}),
                ));
            } else if policy {
                state.quota_stop = Some(format!(
                    "{} hit a backend policy error; investigate before resuming",
                    lane.id
                ));
                events.push(store::event(
                    "policy-stop",
                    Some(&lane.id),
                    serde_json::json!({"handle":handle,"reason":exit.reason}),
                ));
            } else if authentication {
                state.quota_stop = Some(format!(
                    "{} hit a backend authentication error; investigate before resuming",
                    lane.id
                ));
                events.push(store::event(
                    "auth-stop",
                    Some(&lane.id),
                    serde_json::json!({"handle":handle,"reason":exit.reason}),
                ));
            }
            if capacity
                && retained.capacity_retries < manifest.capacity_backoff_seconds.len()
                && !retained.cancel_requested
            {
                let delay = manifest.capacity_backoff_seconds[retained.capacity_retries];
                retained.capacity_retries += 1;
                retained.phase = LanePhase::RetryWait;
                retained.retry_at =
                    Some(exit.end_timestamp + chrono::Duration::seconds(delay as i64));
                events.push(store::event("capacity-backoff", Some(&lane.id), serde_json::json!({"handle":handle,"retry":retained.capacity_retries,"retry_at":retained.retry_at})));
            } else {
                retained.phase =
                    if retained.cancel_requested || exit.kind.as_deref() == Some("cancelled") {
                        LanePhase::Cancelled
                    } else if exit.caller_status() == 0 {
                        LanePhase::Succeeded
                    } else {
                        LanePhase::Failed
                    };
                events.push(store::event("lane-outcome", Some(&lane.id), serde_json::json!({
                    "schema":"agent-delegate-swarm-outcome/2", "handle":handle,"phase":retained.phase,
                    "status":exit.caller_status(),"reason":exit.reason,"subject":lane.subject,
                    "attempt":retained.attempt,"end_timestamp":exit.end_timestamp
                })));
            }
            Ok(())
        })?;
    }
    store::update(dir, |state, events| {
        for lane in &manifest.lanes {
            if !matches!(
                state.lanes[&lane.id].phase,
                LanePhase::Queued | LanePhase::RetryWait
            ) {
                continue;
            }
            if let Some(dependency) = lane.depends_on.iter().find(|dependency| {
                let phase = state.lanes[*dependency].phase;
                phase.terminal() && phase != LanePhase::Succeeded
            }) {
                let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
                retained.phase = LanePhase::Blocked;
                retained.reason = Some(format!("dependency {dependency} did not succeed"));
                events.push(store::event(
                    "dependency-blocked",
                    Some(&lane.id),
                    serde_json::json!({"dependency":dependency}),
                ));
            }
        }
        Ok(())
    })
}

fn handoff(dir: &Path, lane: &str, reason: &str) -> Result<()> {
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(lane).context("lane missing")?;
        retained.phase = LanePhase::Handoff;
        retained.reason = Some(reason.into());
        events.push(store::event("handoff", Some(lane), serde_json::json!({"schema":"agent-delegate-swarm-handoff/1","reason":reason,"handle":retained.handle,"attempt":retained.attempt})));
        Ok(())
    })
}

fn terminal_reason(reason: &str) -> &str {
    reason
        .strip_prefix("terminal backend error: ")
        .unwrap_or(reason)
}

pub fn set_frozen(dir: &Path, selection: Option<&str>, frozen: bool) -> Result<()> {
    let run_store = crate::RunStore::from_env()?;
    let _global = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
    let manifest = store::read_manifest(dir)?;
    let state = store::read_state(dir)?;
    if let Some(lane) = selection {
        if !state.lanes.contains_key(lane) {
            bail!("unknown lane {lane}");
        }
    }
    for lane in &manifest.lanes {
        if selection.is_some_and(|selected| selected != lane.id) {
            continue;
        }
        let current = store::read_state(dir)?;
        let retained = &current.lanes[&lane.id];
        let expected = if frozen {
            LanePhase::Running
        } else {
            LanePhase::Frozen
        };
        if retained.phase != expected {
            if selection.is_some() {
                bail!(
                    "lane {} is {:?}, expected {expected:?}",
                    lane.id,
                    retained.phase
                );
            }
            continue;
        }
        if !frozen {
            let mut uses = resource_uses(&run_store, None)?;
            uses.retain(|usage| usage.lane_id != format!("{}:{}", current.id, lane.id));
            if let Some(reason) = resources::admit(
                &current.guards,
                &lane_resources(lane, &retained.route.model)?,
                &uses,
            )? {
                bail!("cannot thaw {}: {reason}", lane.id);
            }
        }
        let paths = run_store.paths(
            retained
                .handle
                .as_ref()
                .context("running lane has no handle")?,
        )?;
        store::update(dir, |state, events| {
            state
                .lanes
                .get_mut(&lane.id)
                .context("lane missing")?
                .freeze_intent = Some(frozen);
            events.push(store::event(
                "freeze-intent",
                Some(&lane.id),
                serde_json::json!({"frozen":frozen,"handle":paths.handle}),
            ));
            Ok(())
        })?;
        resources::set_run_frozen(&paths, frozen)?;
        store::update(dir, |state, events| {
            let retained = state.lanes.get_mut(&lane.id).context("lane missing")?;
            retained.freeze_intent = None;
            retained.phase = if frozen {
                LanePhase::Frozen
            } else {
                LanePhase::Running
            };
            events.push(store::event(
                if frozen { "frozen" } else { "thawed" },
                Some(&lane.id),
                serde_json::json!({"handle":paths.handle}),
            ));
            Ok(())
        })?;
    }
    Ok(())
}

pub fn requeue(
    dir: &Path,
    id: &str,
    fresh: bool,
    reason: Option<&str>,
    brief: Option<&Path>,
) -> Result<()> {
    super::manifest::component(id)?;
    let run_store = crate::RunStore::from_env()?;
    let _global = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
    if fresh && (reason.is_none_or(|reason| reason.trim().is_empty()) || brief.is_none()) {
        bail!("a fresh requeue requires --reason and a self-contained --brief");
    }
    let replacement = if let Some(brief) = brief {
        let contents = fs::read(brief)?;
        let state = store::read_state(dir)?;
        let destination = dir
            .join("lanes")
            .join(id)
            .join(format!("reconstruction-{}.md", state.revision));
        store::write_private(&destination, &contents)?;
        Some(destination)
    } else {
        None
    };
    store::update(dir, |state, events| {
        let retained = state.lanes.get_mut(id).context("unknown lane")?;
        if !retained.phase.terminal() || retained.phase == LanePhase::Uncertain {
            bail!(
                "lane {id} is {:?}; an active or uncertain dispatch cannot be requeued",
                retained.phase
            );
        }
        retained.phase = LanePhase::Queued;
        retained.fresh = fresh;
        retained.replacement_brief = replacement;
        retained.retry_at = None;
        retained.reason = reason.map(str::to_owned);
        retained.cancel_requested = false;
        events.push(store::event(
            "requeued",
            Some(id),
            serde_json::json!({"fresh":fresh,"reason":reason}),
        ));
        Ok(())
    })
}

pub fn cancel(dir: &Path, selection: Option<&str>) -> Result<()> {
    let run_store = crate::RunStore::from_env()?;
    let _global = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
    let state = store::read_state(dir)?;
    if let Some(lane) = selection {
        if !state.lanes.contains_key(lane) {
            bail!("unknown lane {lane}");
        }
    }
    if selection.is_none() {
        store::update(dir, |state, _| {
            state.paused = true;
            Ok(())
        })?;
    }
    for (id, retained) in &state.lanes {
        if selection.is_some_and(|selected| selected != id) || retained.phase.terminal() {
            continue;
        }
        if matches!(retained.phase, LanePhase::Launching | LanePhase::Uncertain) {
            bail!("lane {id} has an active or uncertain dispatch; establish its retained handle before cancellation");
        }
        if matches!(retained.phase, LanePhase::Running | LanePhase::Frozen) {
            let handle = retained
                .handle
                .as_ref()
                .context("running lane has no handle")?;
            let paths = run_store.paths(handle)?;
            if retained.phase == LanePhase::Frozen {
                resources::set_run_frozen(&paths, false)?;
            }
            let output = crate::user_unit::probe(
                Command::new(crate::own_image()).args(["cancel", handle]),
                Instant::now() + Duration::from_secs(15),
            )
            .map_err(anyhow::Error::msg)?;
            if !output.status.success() {
                bail!("cancel refused for {id}; its run is retained");
            }
            store::update(dir, |state, events| {
                let retained = state.lanes.get_mut(id).context("lane missing")?;
                retained.cancel_requested = true;
                retained.phase = LanePhase::Running;
                events.push(store::event(
                    "cancel-requested",
                    Some(id),
                    serde_json::json!({"handle":handle}),
                ));
                Ok(())
            })?;
        } else {
            store::update(dir, |state, events| {
                let retained = state.lanes.get_mut(id).context("lane missing")?;
                retained.phase = LanePhase::Cancelled;
                retained.reason = Some("cancelled before dispatch".into());
                events.push(store::event("lane-outcome", Some(id), serde_json::json!({"schema":"agent-delegate-swarm-outcome/2","phase":"cancelled","dispatched":false})));
                Ok(())
            })?;
        }
    }
    Ok(())
}
