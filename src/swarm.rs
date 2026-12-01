//! Durable resource-governed queues of delegated lanes.

mod controller;
mod manifest;
pub mod resources;
mod store;

pub use controller::run_controller;
pub use manifest::{AllowancePolicy, ArcSubject, DirectedRoute, Lane, Manifest, ValidatedManifest};
pub use store::{LanePhase, LaneState, SwarmEvent, SwarmState};

use anyhow::{bail, Context, Result};
use clap::{Args, Subcommand};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Debug, Args)]
pub struct SwarmArgs {
    #[command(subcommand)]
    pub command: SwarmCommand,
}

#[derive(Debug, Subcommand)]
pub enum SwarmCommand {
    #[command(hide = true)]
    LaunchInternal {
        id: String,
        lane: String,
        attempt: u32,
    },
    /// Validate every lane, dependency, item owner and route without launching.
    Validate { manifest: PathBuf },
    /// Retain a validated manifest and start its durable controller.
    Start {
        manifest: PathBuf,
        /// Run the controller in this foreground process.
        #[arg(long)]
        foreground: bool,
        /// Permit a manifest that explicitly enables quota burn.
        #[arg(long)]
        allow_quota_burn: bool,
    },
    /// Read the retained queue, holds, outcomes and controller identity.
    Status { id: String },
    /// Assemble retained lane outcomes and actionable handoffs without inference.
    Report { id: String },
    /// Read the central JSON Lines event feed.
    Events {
        id: String,
        #[arg(long)]
        follow: bool,
        #[arg(long, default_value_t = 0)]
        after: u64,
        /// Emit only failures, resource holds, quota stops and handoffs.
        #[arg(long)]
        attention: bool,
        /// Stop following when every lane has a terminal outcome.
        #[arg(long, requires = "follow")]
        until_terminal: bool,
    },
    /// Stop admitting lanes while running lanes finish.
    Pause { id: String },
    /// Admit lanes again and recover a stopped controller.
    Resume {
        id: String,
        /// Acknowledge a quota stop before admitting more work.
        #[arg(long)]
        clear_quota: bool,
    },
    /// Freeze one running lane, or every running lane.
    Freeze { id: String, lane: Option<String> },
    /// Thaw one frozen lane, or every frozen lane, subject to its caps.
    Thaw { id: String, lane: Option<String> },
    /// Requeue a terminal lane, resuming its retained session while warm.
    Requeue {
        id: String,
        lane: String,
        /// Explicitly start a fresh session with a reconstruction brief.
        #[arg(long, requires = "reason")]
        fresh: bool,
        #[arg(long)]
        reason: Option<String>,
        /// Self-contained reconstruction brief required for a fresh session.
        #[arg(long, requires = "fresh")]
        brief: Option<PathBuf>,
    },
    /// Cancel one lane or the whole swarm, preserving retained outcomes.
    Cancel { id: String, lane: Option<String> },
    /// Replace live resource caps from a ResourceLimits JSON document.
    Caps { id: String, file: PathBuf },
}

pub fn command(args: SwarmArgs) -> Result<()> {
    command_with_output(args, &mut io::stdout().lock())
}

pub fn command_with_output(args: SwarmArgs, output: &mut impl Write) -> Result<()> {
    let mut output = SwarmOutput(output);
    let run_store = crate::RunStore::from_env()?;
    match args.command {
        SwarmCommand::LaunchInternal { id, lane, attempt } => {
            controller::launch_worker(&store::directory(&run_store, &id)?, &lane, attempt)?;
        }
        SwarmCommand::Validate { manifest } => {
            let validated = manifest::load_and_validate(&manifest)?;
            output.json(&serde_json::json!({
                "schema": "agent-delegate-swarm-validation/1",
                "id": validated.manifest.id,
                "lanes": validated.manifest.lanes.len(),
                "routes": validated.routes,
                "valid": true
            }))?;
        }
        SwarmCommand::Start {
            manifest,
            foreground,
            allow_quota_burn,
        } => {
            let validated = manifest::load_and_validate(&manifest)?;
            if validated.manifest.quota_burn && !allow_quota_burn {
                bail!("quota burn requires both quota_burn in the manifest and --allow-quota-burn");
            }
            let dir = store::create(&run_store, validated)?;
            if foreground {
                run_controller(&dir)?;
            } else {
                controller::start_controller(&dir)?;
            }
            output.json(&store::read_state(&dir)?)?;
        }
        SwarmCommand::Status { id } => {
            let dir = store::directory(&run_store, &id)?;
            let state = store::read_state(&dir)?;
            output.json(&serde_json::json!({
                "schema":"agent-delegate-swarm-status/1",
                "controller_live": state.controller.as_ref().is_some_and(store::ProcessIdentity::is_live),
                "manifest":store::read_manifest(&dir)?,
                "state": state
            }))?;
        }
        SwarmCommand::Report { id } => {
            let dir = store::directory(&run_store, &id)?;
            output.json(&report(&dir)?)?;
        }
        SwarmCommand::Events {
            id,
            follow,
            after,
            attention,
            until_terminal,
        } => {
            let dir = store::directory(&run_store, &id)?;
            follow_events(&dir, follow, after, until_terminal, attention, output.0)?;
        }
        SwarmCommand::Pause { id } => {
            let dir = store::directory(&run_store, &id)?;
            store::update(&dir, |state, events| {
                state.paused = true;
                events.push(store::event("paused", None, serde_json::json!({})));
                Ok(())
            })?;
            output.json(&store::read_state(&dir)?)?;
        }
        SwarmCommand::Resume { id, clear_quota } => {
            let dir = store::directory(&run_store, &id)?;
            store::update(&dir, |state, events| {
                if state.quota_stop.is_some() && !clear_quota {
                    bail!("swarm stopped on quota; --clear-quota acknowledges another allowance window");
                }
                state.paused = false;
                if clear_quota {
                    state.quota_stop = None;
                }
                events.push(store::event(
                    "resumed",
                    None,
                    serde_json::json!({"clear_quota":clear_quota}),
                ));
                Ok(())
            })?;
            controller::start_controller(&dir)?;
            output.json(&store::read_state(&dir)?)?;
        }
        SwarmCommand::Freeze { id, lane } => {
            controller::set_frozen(&store::directory(&run_store, &id)?, lane.as_deref(), true)?;
        }
        SwarmCommand::Thaw { id, lane } => {
            controller::set_frozen(&store::directory(&run_store, &id)?, lane.as_deref(), false)?;
        }
        SwarmCommand::Requeue {
            id,
            lane,
            fresh,
            reason,
            brief,
        } => {
            let dir = store::directory(&run_store, &id)?;
            controller::requeue(&dir, &lane, fresh, reason.as_deref(), brief.as_deref())?;
            controller::start_controller(&dir)?;
            output.json(&store::read_state(&dir)?)?;
        }
        SwarmCommand::Cancel { id, lane } => {
            controller::cancel(&store::directory(&run_store, &id)?, lane.as_deref())?;
        }
        SwarmCommand::Caps { id, file } => {
            let dir = store::directory(&run_store, &id)?;
            let _admission = store::lock(&run_store.root().join("swarm-admission.lock"), false)?;
            let mut limits: resources::ResourceLimits =
                serde_json::from_slice(&std::fs::read(&file)?)
                    .with_context(|| format!("read caps {}", file.display()))?;
            let file = std::fs::canonicalize(file)?;
            manifest::normalize_repository_caps(
                &mut limits,
                file.parent().context("caps file has no directory")?,
            )?;
            limits.validate()?;
            crate::admission::validate_swarm(&limits)?;
            store::update(&dir, |state, events| {
                state.guards = limits;
                events.push(store::event(
                    "caps-changed",
                    None,
                    serde_json::json!({"guards":state.guards}),
                ));
                Ok(())
            })?;
            output.json(&store::read_state(&dir)?)?;
        }
    }
    Ok(())
}

/// The retained central feed and state, shared by the CLI and ACP front.
pub(crate) fn front_directory(root: &Path, id: &str) -> Result<PathBuf> {
    store::directory(&crate::RunStore::new(root), id)
}
pub(crate) fn front_state(dir: &Path) -> Result<SwarmState> {
    store::read_state(dir)
}
pub(crate) fn front_events(dir: &Path, after: u64) -> Result<Vec<SwarmEvent>> {
    store::read_events_after(dir, after)
}
pub(crate) fn report(dir: &Path) -> Result<serde_json::Value> {
    let state = store::read_state(dir)?;
    let manifest = store::read_manifest(dir)?;
    let run_store = crate::RunStore::new(
        dir.parent()
            .context("swarm directory has no parent")?
            .parent()
            .context("swarm root has no parent")?,
    );
    let stores = crate::exchange::Stores::from_env();
    let lanes = manifest.lanes.iter().map(|lane| {
        let retained = &state.lanes[&lane.id];
        let result = match retained.handle.as_deref() {
            Some(handle) => crate::timeline::RunResult::read(&stores, &run_store.paths(handle)?),
            None => crate::timeline::RunResult {
                message: None,
                message_unreadable: Some(crate::timeline::Unreadable::Missing { reason: "the lane has no run".into() }),
            },
        };
        Ok(serde_json::json!({"id":lane.id,"repo":lane.repo,"brief":retained.replacement_brief.as_ref().unwrap_or(&lane.brief),
            "subject":lane.subject,"phase":retained.phase,"handles":retained.handles,
            "attempts":retained.attempt,"reason":retained.reason,"finished_at":retained.finished_at,
            "handoff_required":retained.phase!=LanePhase::Succeeded,
            "message":result.message,"message_unreadable":result.message_unreadable}))
    }).collect::<Result<Vec<_>>>()?;
    Ok(
        serde_json::json!({"schema":"agent-delegate-swarm-report/2","id":state.id,
        "terminal":state.terminal(),"all_runs_exited_zero":state.lanes.values().all(|lane|lane.phase==LanePhase::Succeeded),
        "paused":state.paused,"quota_stop":state.quota_stop,"lanes":lanes}),
    )
}

struct SwarmOutput<'a, W: Write>(&'a mut W);

impl<W: Write> SwarmOutput<'_, W> {
    fn json(&mut self, value: &impl serde::Serialize) -> Result<()> {
        serde_json::to_writer_pretty(&mut self.0, value)?;
        writeln!(self.0)?;
        Ok(())
    }
}

fn follow_events(
    dir: &Path,
    follow: bool,
    mut after: u64,
    until_terminal: bool,
    attention: bool,
    output: &mut impl Write,
) -> Result<()> {
    let monitor =
        crate::events::EventMonitor::new(dir.parent().context("swarm directory has no parent")?)?;
    monitor.watch(dir)?;
    loop {
        for event in store::read_events_after(dir, after)? {
            if event.sequence > after {
                if !attention || needs_attention(&event) {
                    writeln!(output, "{}", serde_json::to_string(&event)?)?;
                }
                after = event.sequence;
            }
        }
        output.flush()?;
        if !follow || (until_terminal && store::read_state(dir)?.terminal()) {
            return Ok(());
        }
        // The deadline also checks controller loss when no writer remains.
        monitor.wait_until(Some(Instant::now() + Duration::from_secs(30)))?;
        if !store::read_state(dir)?.terminal()
            && !store::read_state(dir)?
                .controller
                .as_ref()
                .is_some_and(store::ProcessIdentity::is_live)
        {
            bail!("swarm controller is not live; swarm resume recovers retained work");
        }
    }
}

fn needs_attention(event: &SwarmEvent) -> bool {
    matches!(
        event.kind.as_str(),
        "held"
            | "admission-held"
            | "quota-stop"
            | "policy-stop"
            | "auth-stop"
            | "allowance-stop"
            | "capacity-backoff"
            | "launch-budget-reached"
            | "launch-uncertain"
            | "handoff"
            | "dependency-blocked"
            | "controller-failed"
    ) || (event.kind == "lane-outcome" && event.data["phase"] != "succeeded")
}
