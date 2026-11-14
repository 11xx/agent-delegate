//! The [`Runs`] that starts, steers and follows real runs.
//!
//! Every run is started by this executable's own `run` or `resume`, as a
//! subprocess built by [`super::subprocess::child_command`], with
//! `--receipt` naming a file in the session's `input` directory. The handle
//! is bound to the session as soon as the receipt names it; a refusal's
//! message becomes the turn's agent message. Live input goes through the
//! `steer` command and cancellation through `cancel`, as subprocesses built
//! the same way. Input a live run cannot take is held by the turn, which
//! follows the run to its end and then resumes it with that input; the
//! front never queues a follow-up.
//!
//! A turn follows its run through a [`Subscription`] in full mode and maps
//! each exchange row to ACP updates:
//!
//! | row                              | update                          |
//! |----------------------------------|---------------------------------|
//! | assistant message                | `agent_message_chunk`           |
//! | thought                          | `agent_thought_chunk`           |
//! | tool, first seen                 | `tool_call` (`rawInput` = input)|
//! | tool, replaced with its result   | `tool_call_update` with text    |
//! | operator message (brief, steers) | nothing live; `user_message_chunk` on replay |
//! | metadata, note, absence          | nothing                         |
//!
//! A `tool_call`'s title is what the call does: a shell command's first
//! line, a file tool's verb and path, otherwise the tool's name.
//!
//! Each message row, and each message of the front's own, starts a paragraph:
//! it follows a blank line when other agent text came before it in the turn
//! or replay. A message row replaced under its id with text that extends
//! what was sent sends only the addition, which continues its paragraph; replaced with any other text, it is sent whole
//! after a [`REVISED`] line. Rows are read capped at [`ROW_BYTES`]; text the
//! cap shortened ends with a line giving the bytes omitted and where the whole
//! text is, and a call whose arguments were clipped says so. The turn ends
//! with the run: after the final
//! message of a run that exited 0, nothing more is sent; any other end adds
//! one agent message stating the outcome, its status or reason, and the
//! handle. A run of which no assistant message was shown, its recording
//! absent or unreadable, ends with its retained final report, or, without
//! one, a message giving how it ended and naming `agent-delegate log HANDLE`.
//! When the recording of a live run cannot be read, the turn says so once,
//! follows the run's lifecycle to its end and then ends the same way, with
//! the final report or that message; that turn records no position, so the
//! next one reads the recording afresh. A replay that meets an unreadable
//! recording says so once and records no position either. Otherwise where a
//! turn stopped is kept as the session's position, so the next turn, in
//! this process or another, continues from there.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use super::catalog::RouteId;
use super::projection::Projector;
use super::seam::{dispatch_consumer, Rerouted, Reservation, Runs, Spacing, Turn, Updates, Work};
use super::store::{SessionRecord, SessionStore};
use super::subprocess::{self, Finished, Stopped};
use super::wire::{StopReason, ToolStatus, Update};
use crate::delivery::{self, Adapter, Stage, StageRecord, Target};
use crate::receipt::Receipt;
use crate::subscription::{Cursor, Item, Options, Outcome, Subscription};
use crate::{RunMeta, RunPaths, RunStore};

/// How long `run` or `resume` may take to report its launch.
const LAUNCH_DEADLINE: Duration = Duration::from_secs(300);
/// How long `steer` or `cancel` may take; `steer` itself waits up to 30
/// seconds for delivery.
const CONTROL_DEADLINE: Duration = Duration::from_secs(60);
/// How long one wait for the next row lasts before cancellation is checked.
const FOLLOW_POLL: Duration = Duration::from_millis(200);
/// How often a turn records its position while rows arrive.
const SAVE_EVERY: Duration = Duration::from_secs(1);
/// The largest exchange row a turn reads whole.
const ROW_BYTES: usize = 256 * 1024;
const RECEIPT_POLL: Duration = Duration::from_millis(20);
/// The reason a cancel from the client records.
const STOP_REASON: &str = "stopped from the ACP client";
/// How long a Stop of a run a reroute is carrying over waits for the
/// reroute's handoff to settle, unless [`FORWARD_WAIT_VARIABLE`] says
/// otherwise.
const FORWARD_WAIT: Duration = Duration::from_secs(60);
/// The wait for a reroute's handoff in whole milliseconds.
pub const FORWARD_WAIT_VARIABLE: &str = "AGENT_DELEGATE_ACP_FORWARD_WAIT_MS";

/// The wait [`FORWARD_WAIT_VARIABLE`] sets, or the default.
fn forward_wait() -> Duration {
    std::env::var(FORWARD_WAIT_VARIABLE)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .map_or(FORWARD_WAIT, Duration::from_millis)
}
/// How often a turn retries a reservation another launch holds.
const RESERVE_POLL: Duration = Duration::from_millis(100);
/// The line before a message row sent again whole, its earlier text having
/// been replaced rather than extended.
const REVISED: &str = "[revised: the text above was replaced by the following]";

pub struct Launcher {
    program: PathBuf,
    root: PathBuf,
}

/// Where a session stopped following a run.
#[derive(Serialize, Deserialize)]
struct Position {
    handle: String,
    cursor: Cursor,
    shown: BTreeMap<String, Shown>,
    /// Whether an assistant message of the run was sent.
    #[serde(default)]
    answered: bool,
    #[serde(default)]
    final_message: Option<String>,
}

/// What a turn already sent for one row.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Shown {
    /// `bytes` of the row's text were sent, whose SHA-256 is `digest`;
    /// `noted` when an omission line followed them.
    Text {
        bytes: usize,
        digest: String,
        noted: bool,
    },
    Tool {
        done: bool,
    },
}

/// One update a row adds, and whether it continues the message the row sent
/// before rather than starting a new one.
struct Piece {
    update: Update,
    continues: bool,
}

impl Piece {
    fn new(update: Update) -> Self {
        Self {
            update,
            continues: false,
        }
    }
}

/// How a launch subprocess ended.
enum Launched {
    /// The run `handle` started and is bound; `warnings` say what failed
    /// after it started.
    Bound {
        handle: String,
        warnings: Vec<String>,
    },
    Refused(String),
}

impl Launcher {
    /// The launcher of the run store rooted at `root`, starting runs with
    /// this process's own executable.
    pub fn new(root: PathBuf) -> Self {
        Self {
            program: crate::own_image(),
            root,
        }
    }

    fn runs(&self) -> RunStore {
        RunStore::new(&self.root)
    }

    fn sessions(&self) -> SessionStore {
        SessionStore::new(&self.root)
    }

    /// Run this executable with `args`, in `cwd` when given.
    fn command(&self, args: &[String], cwd: Option<&Path>, deadline: Duration) -> Result<Finished> {
        let program = self.program.as_os_str();
        match subprocess::run(program, args, cwd, deadline, None) {
            Ok(finished) => Ok(finished),
            Err(Stopped::TimedOut(limit)) => {
                bail!(
                    "agent-delegate {} did not finish within {}s",
                    args.first().map_or("", String::as_str),
                    limit.as_secs()
                )
            }
            Err(Stopped::Cancelled) => bail!("agent-delegate was cancelled"),
            Err(Stopped::Failed(error)) => Err(error),
        }
    }

    /// Run a control command and read its `--json` answer.
    fn control(&self, args: &[String]) -> Result<Value> {
        let finished = self.command(args, None, CONTROL_DEADLINE)?;
        if !finished.status.success() {
            bail!(
                "agent-delegate {} failed: {}",
                args.first().map_or("", String::as_str),
                stderr_tail(&finished.stderr)
            );
        }
        let stdout = String::from_utf8_lossy(&finished.stdout);
        let line = stdout
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .unwrap_or("");
        serde_json::from_str(line).with_context(|| {
            format!(
                "agent-delegate {} answered no JSON",
                args.first().map_or("", String::as_str)
            )
        })
    }

    /// Start `args` (`run` or `resume`), launching under `label`, and bind
    /// the run its receipt names the moment it names one. The subprocess
    /// inherits the turn's launch lock and writes its output to files beside
    /// the receipt, so it finishes its launch whatever becomes of the front.
    /// A subprocess that ends without a receipt is settled by the label.
    fn launch(
        &self,
        args: Vec<String>,
        cwd: &Path,
        receipt: &Path,
        label: &str,
        turn: &Turn,
    ) -> Result<Launched> {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        use std::os::unix::process::CommandExt;
        let dir = receipt
            .parent()
            .context("the receipt path has no directory")?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("create {}", dir.display()))?;
        let output = |path: &Path| {
            std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(path)
                .with_context(|| format!("create {}", path.display()))
        };
        let errors = receipt.with_extension("err");
        let mut command = subprocess::child_command(&self.program);
        command
            .args(&args)
            .current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .stdout(output(&receipt.with_extension("out"))?)
            .stderr(output(&errors)?)
            .process_group(0);
        if let Some(descriptor) = turn.launch_lock() {
            command.env(super::store::LAUNCH_LOCK_VARIABLE, descriptor.to_string());
            // SAFETY: between fork and exec the closure only calls fcntl(2),
            // which is async-signal-safe, on the child's copy of the
            // descriptor.
            unsafe {
                command.pre_exec(move || {
                    if libc::fcntl(descriptor, libc::F_SETFD, 0) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let mut child = command.spawn().context("start agent-delegate")?;
        let deadline = Instant::now() + LAUNCH_DEADLINE;
        let status = loop {
            let exited = child.try_wait().context("watch agent-delegate")?;
            match Receipt::read(receipt) {
                Ok(Some(Receipt::Launched {
                    handle, warnings, ..
                })) => {
                    reap(child);
                    turn.bind(&handle)?;
                    return Ok(Launched::Bound { handle, warnings });
                }
                Ok(Some(Receipt::Refused { message, .. })) => {
                    reap(child);
                    return Ok(Launched::Refused(message));
                }
                _ if exited.is_some() => break exited,
                _ if Instant::now() >= deadline => break None,
                _ => thread::sleep(RECEIPT_POLL),
            }
        };
        let tail = stderr_tail(&std::fs::read(&errors).unwrap_or_default());
        if let Some(handle) = self.sessions().find_labelled_run(label)? {
            reap(child);
            turn.bind(&handle)?;
            return Ok(Launched::Bound {
                handle,
                warnings: vec![format!("agent-delegate wrote no launch receipt: {tail}")],
            });
        }
        reap(child);
        Ok(Launched::Refused(match status {
            Some(status) => {
                format!("agent-delegate wrote no launch receipt; it exited with {status}: {tail}")
            }
            None => format!(
                "agent-delegate has not reported its launch within {}s; a run it starts is bound to this conversation by the next message.",
                LAUNCH_DEADLINE.as_secs()
            ),
        }))
    }

    fn turn_launch(
        &self,
        session: &SessionRecord,
        plan: super::seam::LaunchPlan,
        turn: &Turn,
    ) -> Result<StopReason> {
        if let Some(title) = &session.title {
            turn.update(Update::SessionInfo {
                title: title.clone(),
            });
        }
        let launched = self.launch(plan.args, &plan.cwd, &plan.receipt, &plan.label, turn)?;
        self.follow_launched(session, launched, turn)
    }

    /// Follow a launched run, after saying what failed around its launch, or
    /// say why none started.
    fn follow_launched(
        &self,
        session: &SessionRecord,
        launched: Launched,
        turn: &Turn,
    ) -> Result<StopReason> {
        match launched {
            Launched::Refused(message) => {
                turn.update(Update::AgentMessage(message));
                Ok(StopReason::EndTurn)
            }
            Launched::Bound { handle, warnings } => {
                if !warnings.is_empty() {
                    turn.update(Update::AgentMessage(subprocess::redact(&format!(
                        "The run {handle} started with warnings: {}\n\n",
                        warnings.join("; ")
                    ))));
                }
                self.follow(session, &handle, false, turn)
            }
        }
    }

    /// Resume the session's ended run with `text` as the brief, inheriting
    /// its route, repository, memory cap and Arc subject, with the session's
    /// consumer of record. The resume is
    /// reserved first; while another launch on the thread is reserved the
    /// turn waits, and when that launch moved the conversation to another
    /// run, `text` is input to that run instead.
    fn resume(
        &self,
        session: &SessionRecord,
        parent: &RunPaths,
        text: &str,
        turn: &Turn,
    ) -> Result<StopReason> {
        let meta = parent.read_meta()?;
        let label = super::server::launch_label(Some(label_prefix(&meta.label)))
            .map_err(anyhow::Error::msg)?;
        let until = Instant::now() + super::server::LAUNCH_WAIT;
        loop {
            match turn.reserve(&label, &parent.handle)? {
                Reservation::Held => break,
                Reservation::Stopped if turn.is_cancelled() => return Ok(StopReason::Cancelled),
                Reservation::Stopped => {
                    turn.update(Update::AgentMessage(super::server::STOPPED.to_owned()));
                    return Ok(StopReason::EndTurn);
                }
                Reservation::Moved(handle) => return self.input(session, &handle, text, turn),
                Reservation::Busy if Instant::now() >= until => {
                    turn.update(Update::AgentMessage(super::server::BUSY.to_owned()));
                    return Ok(StopReason::EndTurn);
                }
                Reservation::Busy => {
                    if turn.wait_cancelled(RESERVE_POLL) {
                        return Ok(StopReason::Cancelled);
                    }
                }
            }
        }
        let sessions = self.sessions();
        let brief = sessions.input_path(&session.session, "resume", "md")?;
        std::fs::write(&brief, text).with_context(|| format!("write {}", brief.display()))?;
        let receipt = sessions.receipt_path(&session.session, &label)?;
        let consumer = dispatch_consumer(session.t3_thread.as_deref(), &session.session);
        let mut args = vec![
            "resume".to_owned(),
            parent.handle.clone(),
            "--brief".to_owned(),
            brief.display().to_string(),
            "--label".to_owned(),
            label.clone(),
            "--consumer".to_owned(),
            consumer.to_string(),
            "--receipt".to_owned(),
            receipt.display().to_string(),
        ];
        args.extend(selected_route(session, &meta));
        let launched = self.launch(args, &meta.repo, &receipt, &label, turn)?;
        if let Launched::Bound { .. } = launched {
            turn.delivered()?;
        }
        self.follow_launched(session, launched, turn)
    }

    /// A later prompt on the run `handle`: live input to it while it runs,
    /// or a resume once it has ended.
    fn input(
        &self,
        session: &SessionRecord,
        handle: &str,
        text: &str,
        turn: &Turn,
    ) -> Result<StopReason> {
        let paths = self.current(handle, turn)?;
        let handle = paths.handle.as_str();
        if paths.read_exit()?.is_some() {
            return self.resume(session, &paths, text, turn);
        }
        let unavailable = crate::control::steer_unavailable(&paths)?;
        if unavailable.is_none() {
            let brief = self
                .sessions()
                .input_path(&session.session, "steer", "md")?;
            std::fs::write(&brief, text).with_context(|| format!("write {}", brief.display()))?;
            let answer = self.control(&[
                "steer".to_owned(),
                handle.to_owned(),
                "--brief".to_owned(),
                brief.display().to_string(),
                "--command-id".to_owned(),
                command_id("steer", &session.session),
                "--json".to_owned(),
            ])?;
            if answer["outcome"] == "accepted" {
                turn.delivered()?;
                return self.follow(session, handle, true, turn);
            }
            if paths.read_exit()?.is_some() {
                return self.resume(session, &paths, text, turn);
            }
            let reason = answer["detail"].as_str().unwrap_or("the run refused it");
            return self.hold(session, &paths, text, reason, turn);
        }
        let reason = unavailable.unwrap_or_default();
        self.hold(session, &paths, text, &reason, turn)
    }

    /// Hold `text` for a live run that cannot take it: say so, follow the
    /// run to its end, then resume its session with `text`, all in this
    /// turn. The text is given only to a run that ended on its own: a turn
    /// cancelled, or a run whose end is a cancellation, whoever asked for
    /// it, drops the text, which is kept nowhere else.
    fn hold(
        &self,
        session: &SessionRecord,
        paths: &RunPaths,
        text: &str,
        reason: &str,
        turn: &Turn,
    ) -> Result<StopReason> {
        turn.delivered()?;
        turn.update(Update::AgentMessage(format!(
            "The run {} cannot take live input ({reason}), so this message is held here and resumes its session when the run ends.\n\n",
            paths.handle
        )));
        let stop = self.follow(session, &paths.handle, true, turn)?;
        if stop == StopReason::Cancelled {
            return Ok(stop);
        }
        match paths.read_exit()? {
            None => {
                turn.update(Update::AgentMessage(format!(
                    "The run {} could not be followed to its end, so the held message was not given to it; send it again once the run has ended.",
                    paths.handle
                )));
                Ok(StopReason::EndTurn)
            }
            Some(exit) if exit.kind.as_deref() == Some("cancelled") => {
                turn.update(Update::AgentMessage(format!(
                    "The run {} was stopped, so the held message was not given to it and nothing was started.",
                    paths.handle
                )));
                Ok(StopReason::EndTurn)
            }
            Some(_) => self.resume(session, paths, text, turn),
        }
    }

    /// Follow `handle` until it ends or the turn is cancelled: from the
    /// session's recorded position when `resume` is set and the position is
    /// on this run, else from its first row.
    fn follow(
        &self,
        session: &SessionRecord,
        handle: &str,
        resume: bool,
        turn: &Turn,
    ) -> Result<StopReason> {
        let sessions = self.sessions();
        let position = resume
            .then(|| sessions.position::<Position>(&session.session))
            .flatten()
            .filter(|position| position.handle == handle);
        let mut paths = self.runs().paths(handle)?;
        let mut follower = Follower::open(&paths, position, false)?;
        let mut saved = Instant::now();
        let mut projector = Projector::new(&self.root, session);
        if let Err(error) = self.show_thread(session, &paths) {
            turn.update(Update::AgentMessage(subprocess::redact(&format!(
                "The T3 view could not be recorded: {error:#}. The run continues."
            ))));
        }
        loop {
            if turn.is_cancelled() {
                follower.save(&sessions, &session.session);
                return Ok(StopReason::Cancelled);
            }
            projector.run(&paths, turn);
            let handle = paths.handle.clone();
            match follower.subscription.next(FOLLOW_POLL) {
                Some(Item::Forwarded { from, to }) => {
                    turn.bind(&to)?;
                    turn.update(Update::AgentMessage(format!(
                        "The run {from} was rerouted: its turn was interrupted and its session resumed as run {to}, which this conversation follows from here.\n\n"
                    )));
                    paths = self.runs().paths(&to)?;
                    follower.rows.handle = to;
                    follower.save(&sessions, &session.session);
                }
                Some(Item::Exchange(row)) => {
                    for piece in follower.show(&row) {
                        if piece.continues {
                            turn.extend(piece.update);
                        } else {
                            turn.update(piece.update);
                        }
                    }
                }
                Some(Item::Event(_)) => {}
                Some(Item::Terminal(Outcome::Failed { reason })) => {
                    turn.update(Update::AgentMessage(subprocess::redact(&format!(
                        "The recording of run {handle} cannot be read: {reason}. The run goes on, and this turn follows it until it ends.\n\n"
                    ))));
                    return self.await_end(session, &paths, turn);
                }
                Some(Item::Terminal(outcome)) => {
                    follower.save(&sessions, &session.session);
                    for text in ending(&paths, &outcome, follower.rows.answered) {
                        turn.update(Update::AgentMessage(text));
                    }
                    if let Some(message) = follower
                        .rows
                        .final_message
                        .clone()
                        .or_else(|| retained_report(&paths))
                    {
                        if matches!(&outcome, Outcome::Ended { event, data } if event == "exited" && data["status"] == 0)
                            && turn.final_message().as_deref() != Some(&message)
                        {
                            turn.update(Update::AgentMessage(message.clone()));
                        }
                        turn.retain_final_message(message);
                    }
                    deliver(session, &paths);
                    return Ok(stop_reason(&outcome));
                }
                None if follower.subscription.is_finished() => {
                    follower.save(&sessions, &session.session);
                    return Ok(StopReason::EndTurn);
                }
                None => {}
            }
            if saved.elapsed() >= SAVE_EVERY {
                follower.save(&sessions, &session.session);
                saved = Instant::now();
            }
        }
    }
}

impl Launcher {
    /// The run doing `handle`'s work: `handle`'s own, or, when it was
    /// rerouted, the run it forwards to, once a forward in progress settles.
    /// A forwarded run is bound to the session like any new run.
    fn current(&self, handle: &str, turn: &Turn) -> Result<RunPaths> {
        let runs = self.runs();
        let mut paths = crate::reroute::resolve(&runs, handle)?.paths;
        if paths.read_exit()?.is_some() {
            let until = Instant::now() + super::server::LAUNCH_WAIT;
            if let Some(next) = crate::reroute::continuation(&runs, &paths, Some(until))? {
                paths = next;
            }
        }
        if paths.handle != handle {
            turn.bind(&paths.handle)?;
        }
        Ok(paths)
    }

    /// Cancel the run `handle` under the command id `attempt`, failing when
    /// `cancel` fails or rejects it.
    fn cancel_one(&self, handle: &str, attempt: &str) -> Result<()> {
        let answer = self.control(&[
            "cancel".to_owned(),
            handle.to_owned(),
            "--command-id".to_owned(),
            attempt.to_owned(),
            "--reason".to_owned(),
            STOP_REASON.to_owned(),
            "--json".to_owned(),
        ])?;
        match answer["outcome"].as_str() {
            Some("applied" | "accepted" | "in-flight") => Ok(()),
            outcome => bail!(
                "the cancel of {handle} was {}: {}",
                outcome.unwrap_or("unanswered"),
                answer["reason"].as_str().unwrap_or("no reason given")
            ),
        }
    }

    /// Follow the lifecycle of the run at `paths`, whose recording cannot be
    /// read, until it ends, then report its result. Nothing is recorded as
    /// the session's position, so the next turn reads the recording afresh.
    fn await_end(
        &self,
        session: &SessionRecord,
        paths: &RunPaths,
        turn: &Turn,
    ) -> Result<StopReason> {
        let mut paths = paths.clone();
        let mut lifecycle = Subscription::open(
            paths.clone(),
            crate::exchange::Stores::from_env(),
            Options::events(0),
            None,
        )?;
        let mut projector = Projector::new(&self.root, session);
        loop {
            projector.run(&paths, turn);
            if turn.is_cancelled() {
                return Ok(StopReason::Cancelled);
            }
            match lifecycle.next(FOLLOW_POLL) {
                // The run's work continues in another run, which this turn
                // binds and follows to its end as it followed this one.
                Some(Item::Forwarded { from, to }) => {
                    turn.bind(&to)?;
                    turn.update(Update::AgentMessage(format!(
                        "The run {from} was rerouted: its turn was interrupted and its session resumed as run {to}, which this conversation follows from here.\n\n"
                    )));
                    paths = self.runs().paths(&to)?;
                }
                Some(Item::Terminal(Outcome::Failed { reason })) => {
                    turn.update(Update::AgentMessage(subprocess::redact(&format!(
                        "The run {} cannot be followed either: {reason}. `agent-delegate status {}` shows it.",
                        paths.handle, paths.handle
                    ))));
                    return Ok(StopReason::EndTurn);
                }
                Some(Item::Terminal(outcome)) => {
                    for text in ending(&paths, &outcome, false) {
                        turn.update(Update::AgentMessage(text));
                    }
                    if let Some(message) = retained_report(&paths) {
                        turn.retain_final_message(message);
                    }
                    deliver(session, &paths);
                    return Ok(stop_reason(&outcome));
                }
                None if lifecycle.is_finished() => return Ok(StopReason::EndTurn),
                _ => {}
            }
        }
    }
}

impl Launcher {
    fn show_thread(&self, session: &SessionRecord, paths: &RunPaths) -> Result<()> {
        if let Some(thread) = &session.t3_thread {
            if paths.read_meta()?.t3_thread.is_none() {
                paths.modify_meta(|meta| {
                    if meta.t3_thread.is_none() {
                        meta.t3_thread = Some(thread.clone());
                    }
                })?;
            }
        }
        Ok(())
    }

    fn swarm(&self, session: &SessionRecord, id: &str, turn: &Turn) -> Result<StopReason> {
        let dir = crate::swarm::front_directory(&self.root, id)?;
        let monitor =
            crate::events::EventMonitor::new(dir.parent().context("swarm has no parent")?)?;
        monitor.watch(&dir)?;
        let mut projector = Projector::new(&self.root, session);
        let mut after = 0;
        loop {
            if turn.is_cancelled() {
                return Ok(StopReason::Cancelled);
            }
            let state = crate::swarm::front_state(&dir)?;
            projector.lanes(
                state
                    .lanes
                    .values()
                    .flat_map(|lane| lane.handles.iter().cloned()),
                turn,
            );
            for event in crate::swarm::front_events(&dir, after)? {
                after = event.sequence;
                turn.update(Update::AgentMessage(swarm_progress(&event)));
            }
            if state.terminal() {
                turn.update(Update::AgentMessage(swarm_report(&dir)?));
                return Ok(StopReason::EndTurn);
            }
            loop {
                if turn.is_cancelled() {
                    return Ok(StopReason::Cancelled);
                }
                projector.lanes(std::iter::empty(), turn);
                if monitor
                    .wait_until(Some(Instant::now() + FOLLOW_POLL))?
                    .is_some()
                {
                    break;
                }
            }
        }
    }
}

fn swarm_progress(event: &crate::swarm::SwarmEvent) -> String {
    let lane = event
        .lane
        .as_ref()
        .map(|lane| format!(" lane {lane}"))
        .unwrap_or_default();
    format!(
        "Swarm #{}{lane}: {} {}",
        event.sequence, event.kind, event.data
    )
}

fn swarm_report(dir: &Path) -> Result<String> {
    Ok(format!(
        "{}\n",
        serde_json::to_string_pretty(&crate::swarm::report(dir)?)?
    ))
}

impl Runs for Launcher {
    fn cancel_swarm(&self, id: &str, _attempt: &str) -> Result<()> {
        let finished = self.command(
            &["swarm".into(), "cancel".into(), id.into()],
            None,
            CONTROL_DEADLINE,
        )?;
        if !finished.status.success() {
            bail!("swarm cancel failed: {}", stderr_tail(&finished.stderr));
        }
        Ok(())
    }

    fn turn(&self, session: &SessionRecord, work: Work, turn: &Turn) -> Result<StopReason> {
        match work {
            Work::Swarm { id } => self.swarm(session, &id, turn),
            Work::Launch(plan) => self.turn_launch(session, *plan, turn),
            Work::Attach { handle } => {
                turn.bind(&handle)?;
                self.follow(session, &handle, false, turn)
            }
            Work::Input { text } => {
                let handle = session
                    .handles
                    .last()
                    .context("the session fronts no run")?;
                self.input(session, handle, &text, turn)
            }
            Work::Adopt => {
                let last = session
                    .handles
                    .last()
                    .context("the session fronts no run")?;
                let current = self.current(last, turn)?;
                let handle = &current.handle;
                let resume = self
                    .sessions()
                    .position::<Position>(&session.session)
                    .is_some_and(|position| &position.handle == handle);
                self.follow(session, handle, resume, turn)
            }
        }
    }

    fn replay(&self, session: &SessionRecord, updates: &Updates) -> Result<()> {
        if let Some(id) = &session.swarm {
            let dir = crate::swarm::front_directory(&self.root, id)?;
            for event in crate::swarm::front_events(&dir, 0)? {
                updates.send(&Update::AgentMessage(swarm_progress(&event)));
            }
            if crate::swarm::front_state(&dir)?.terminal() {
                updates.send(&Update::AgentMessage(swarm_report(&dir)?));
            }
            return Ok(());
        }
        let sessions = self.sessions();
        let mut spacing = Spacing::default();
        let mut send = |piece: Piece| {
            let update = match piece.update {
                Update::AgentMessage(text) if piece.continues => {
                    Update::AgentMessage(spacing.extend(text))
                }
                Update::AgentMessage(text) => Update::AgentMessage(spacing.paragraph(text)),
                user @ Update::UserMessage(_) => {
                    spacing.reset();
                    user
                }
                other => other,
            };
            updates.send(&update);
        };
        for handle in &session.handles {
            let paths = self.runs().paths(handle)?;
            if let Err(error) = self.show_thread(session, &paths) {
                subprocess::diagnostic(&format!("record the T3 view of {handle}: {error:#}"));
            }
            let mut follower = Follower::open(&paths, None, true)?;
            let mut unreadable = false;
            while let Some(item) = follower.subscription.next(Duration::ZERO) {
                match item {
                    Item::Exchange(row) => {
                        for piece in follower.show(&row) {
                            send(piece);
                        }
                    }
                    Item::Event(_) => {}
                    // The run continuing this one is replayed as the
                    // session's next run when the session binds it.
                    Item::Forwarded { to, .. } if session.handles.contains(&to) => break,
                    Item::Forwarded { to, .. } => follower.rows.handle = to,
                    Item::Terminal(failed @ Outcome::Failed { .. }) => {
                        unreadable = true;
                        if let Some(text) = outcome_message(handle, &failed) {
                            send(Piece::new(Update::AgentMessage(subprocess::redact(&text))));
                        }
                    }
                    Item::Terminal(outcome) => {
                        for text in ending(&paths, &outcome, follower.rows.answered) {
                            send(Piece::new(Update::AgentMessage(text)));
                        }
                    }
                }
            }
            // A failed subscription is finished whether or not its run is;
            // the next turn reads the recording afresh instead.
            if !unreadable {
                follower.save(&sessions, &session.session);
            }
        }
        Ok(())
    }

    fn reroute(&self, handle: &str, route: &RouteId, attempt: &str) -> Result<Rerouted> {
        let mut args = vec![
            "reroute".to_owned(),
            handle.to_owned(),
            "--backend".to_owned(),
            route.backend.clone(),
            "--command-id".to_owned(),
            attempt.to_owned(),
            "--json".to_owned(),
        ];
        if let Some(variant) = &route.variant {
            args.extend(["--variant".to_owned(), variant.clone()]);
        }
        let answer = self.control(&args)?;
        Ok(Rerouted {
            applied: answer["applied"].as_str().unwrap_or("live").to_owned(),
            run: answer["run"].as_str().unwrap_or(handle).to_owned(),
        })
    }

    /// Cancel the work of `handle`. A run that ended into a reroute in
    /// progress has the cancel recorded on the reroute before anything waits
    /// on it, and is cancelled through its continuation once the reroute
    /// settles; one still settling when the wait ends fails the cancel, which
    /// stays pending and is tried again.
    fn cancel(&self, handle: &str, attempt: &str) -> Result<()> {
        let runs = self.runs();
        let mut paths = crate::reroute::resolve(&runs, handle)?.paths;
        if paths.read_exit()?.is_some() {
            crate::reroute::record_cancel(&paths, attempt)?;
            match crate::reroute::settle(&runs, &paths, Some(Instant::now() + forward_wait()))? {
                crate::reroute::Settled::To(next) => paths = *next,
                crate::reroute::Settled::Ended => return Ok(()),
                crate::reroute::Settled::Pending => match crate::reroute::held_reroute(&paths) {
                    Some(notice) => bail!(
                        "the Stop is recorded on the reroute, which carries it to the work. {}",
                        notice.text
                    ),
                    None => bail!(
                        "run {} is being rerouted and its handoff has not settled; the Stop is recorded on the reroute, which carries it to the work",
                        paths.handle
                    ),
                },
            }
            if paths.read_exit()?.is_some() {
                return Ok(());
            }
        }
        self.cancel_one(&paths.handle, attempt)
    }
}

/// One run's subscription and what a turn has sent of it.
struct Follower {
    subscription: Subscription,
    rows: Rows,
}

impl Follower {
    fn open(paths: &RunPaths, position: Option<Position>, operator: bool) -> Result<Self> {
        let (cursor, shown, answered, final_message) = match position {
            Some(position) => (
                Some(position.cursor),
                position.shown,
                position.answered,
                position.final_message,
            ),
            None => (None, BTreeMap::new(), false, None),
        };
        let subscription = Subscription::open(
            paths.clone(),
            crate::exchange::Stores::from_env(),
            Options::full(ROW_BYTES),
            cursor,
        )?;
        Ok(Self {
            subscription,
            rows: Rows {
                handle: paths.handle.clone(),
                shown,
                operator,
                answered,
                final_message,
            },
        })
    }

    fn show(&mut self, row: &Value) -> Vec<Piece> {
        self.rows.show(row)
    }

    fn save(&self, sessions: &SessionStore, session: &str) {
        let position = Position {
            handle: self.rows.handle.clone(),
            cursor: self.subscription.cursor(),
            shown: self.rows.shown.clone(),
            answered: self.rows.answered,
            final_message: self.rows.final_message.clone(),
        };
        if let Err(error) = sessions.set_position(session, &position) {
            subprocess::diagnostic(&format!(
                "record where session {session} stopped following {}: {error:#}",
                self.rows.handle
            ));
        }
    }
}

/// What a turn has sent of one run's rows.
struct Rows {
    handle: String,
    shown: BTreeMap<String, Shown>,
    /// Whether operator rows are shown, as on replay.
    operator: bool,
    /// Whether an assistant message was sent.
    answered: bool,
    final_message: Option<String>,
}

impl Rows {
    /// The updates `row` adds to what was already sent.
    fn show(&mut self, row: &Value) -> Vec<Piece> {
        let Some(id) = row["id"].as_str() else {
            return Vec::new();
        };
        let kind = row["kind"].as_str().unwrap_or("");
        let key = format!("{kind}:{id}");
        match kind {
            "message" | "thought" => {
                let text = row["text"].as_str().unwrap_or("");
                let operator = kind == "message" && row["role"] == "operator";
                let what = if kind == "thought" {
                    "this thought"
                } else {
                    "this message"
                };
                let omitted = omission(row, &self.handle, what);
                let sent = match self.shown.get(&key) {
                    Some(Shown::Text {
                        bytes,
                        digest,
                        noted,
                    }) => Some((*bytes, digest.as_str(), *noted)),
                    _ => None,
                };
                let (mut added, continues) = match sent {
                    None => (text.to_owned(), false),
                    Some((_, digest, _)) if *digest == text_digest(text) => (String::new(), true),
                    Some((bytes, digest, false))
                        if text.is_char_boundary(bytes)
                            && *digest == text_digest(&text[..bytes]) =>
                    {
                        (text[bytes..].to_owned(), true)
                    }
                    Some(_) => (format!("{REVISED}\n{text}"), false),
                };
                let noted = sent.is_some_and(|(_, _, noted)| noted);
                if let (Some(note), false) = (&omitted, noted) {
                    added.push_str(&format!("\n{note}"));
                }
                if added.is_empty() {
                    return Vec::new();
                }
                self.shown.insert(
                    key,
                    Shown::Text {
                        bytes: text.len(),
                        digest: text_digest(text),
                        noted: noted || omitted.is_some(),
                    },
                );
                let update = match (kind, operator) {
                    ("thought", _) => Update::AgentThought(added),
                    (_, false) => {
                        self.answered = true;
                        self.final_message = Some(text.to_owned());
                        Update::AgentMessage(added)
                    }
                    (_, true) if self.operator => Update::UserMessage(added),
                    (_, true) => return Vec::new(),
                };
                vec![Piece { update, continues }]
            }
            "tool" => {
                let call = format!("{}/{id}", self.handle);
                let result = row["result"].as_object();
                let mut updates = Vec::new();
                let done = match self.shown.get(&key) {
                    Some(Shown::Tool { done }) => *done,
                    _ => {
                        let name = row["name"].as_str().unwrap_or("tool");
                        let input = match &row["arguments"] {
                            Value::Null => row.get("input").filter(|input| !input.is_null()),
                            arguments => Some(arguments),
                        };
                        updates.push(Piece::new(Update::ToolCall {
                            id: call.clone(),
                            title: tool_title(name, input),
                            kind: tool_kind(name).to_owned(),
                            status: ToolStatus::InProgress,
                            raw_input: input.cloned(),
                            text: (row["arguments_elided"] == true).then(|| {
                                format!(
                                    "[the arguments shown are clipped to fit the front's {} KiB row; \
                                     the whole call is in the run's recording, named as \
                                     backend_session_file by `agent-delegate status {} --json`]",
                                    ROW_BYTES / 1024,
                                    self.handle
                                )
                            }),
                        }));
                        false
                    }
                };
                if let (false, Some(result)) = (done, result) {
                    let failed = result.get("error").and_then(Value::as_bool) == Some(true);
                    updates.push(Piece::new(Update::ToolCallUpdate {
                        id: call,
                        status: if failed {
                            ToolStatus::Failed
                        } else {
                            ToolStatus::Completed
                        },
                        text: result.get("text").and_then(Value::as_str).map(
                            |text| match omission(
                                &Value::Object(result.clone()),
                                &self.handle,
                                "this result",
                            ) {
                                Some(note) => format!("{text}\n{note}"),
                                None => text.to_owned(),
                            },
                        ),
                    }));
                }
                self.shown.insert(
                    key,
                    Shown::Tool {
                        done: done || result.is_some(),
                    },
                );
                updates
            }
            _ => Vec::new(),
        }
    }
}

/// The line saying how much of `what` the row cap left out of `row`, and
/// where the whole of it is.
fn omission(row: &Value, handle: &str, what: &str) -> Option<String> {
    let omitted = row["omitted_bytes"].as_u64()?;
    Some(format!(
        "[{omitted} bytes of {what} omitted: the front shows at most {} KiB of a row; \
         the whole text is in the run's recording, named as backend_session_file \
         by `agent-delegate status {handle} --json`]",
        ROW_BYTES / 1024
    ))
}

fn text_digest(text: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

/// The longest tool title sent, in characters.
const TITLE_CHARS: usize = 160;

/// What a tool call does, as a title: a shell command's first line, a file
/// tool's verb and path, otherwise the tool's name.
fn tool_title(name: &str, input: Option<&Value>) -> String {
    let argument = |keys: &[&str]| {
        keys.iter()
            .find_map(|key| input.and_then(|input| input.get(*key)))
            .cloned()
    };
    let title = match tool_kind(name) {
        "execute" => match argument(&["command", "cmd"]) {
            Some(Value::String(command)) => Some(command),
            Some(Value::Array(words)) => {
                let words: Vec<&str> = words.iter().filter_map(Value::as_str).collect();
                Some(match words.as_slice() {
                    [_, "-c" | "-lc", script] => (*script).to_owned(),
                    words => words.join(" "),
                })
            }
            _ => None,
        },
        kind @ ("read" | "edit" | "delete" | "move") => argument(&[
            "file_path",
            "path",
            "filePath",
            "notebook_path",
            "target_file",
            "file",
        ])
        .and_then(|path| path.as_str().map(str::to_owned))
        .map(|path| {
            let verb = match (kind, name.to_ascii_lowercase().as_str()) {
                (_, "write" | "write_file" | "create_file") => "Write",
                ("read", _) => "Read",
                ("edit", _) => "Edit",
                ("delete", _) => "Delete",
                _ => "Move",
            };
            format!("{verb} {path}")
        }),
        _ => None,
    };
    let title = title
        .as_deref()
        .and_then(|title| title.lines().map(str::trim).find(|line| !line.is_empty()))
        .unwrap_or(name);
    title.chars().take(TITLE_CHARS).collect()
}

/// ACP's kind for a tool, from its name.
fn tool_kind(name: &str) -> &'static str {
    let name = name.to_ascii_lowercase();
    let name = name.rsplit(['.', ':', '/']).next().unwrap_or("");
    match name {
        "read" | "read_file" | "view" | "cat" | "notebookread" | "ls" | "list_dir" => "read",
        "edit"
        | "multiedit"
        | "write"
        | "write_file"
        | "apply_patch"
        | "str_replace"
        | "str_replace_based_edit_tool"
        | "notebookedit"
        | "create_file" => "edit",
        "bash" | "shell" | "exec_command" | "local_shell" | "run" | "execute" | "unified_exec"
        | "write_stdin" => "execute",
        "grep" | "glob" | "search" | "find" | "rg" | "codebase_search" | "file_search" => "search",
        "webfetch" | "fetch" | "web_fetch" | "websearch" | "web_search" => "fetch",
        "delete" | "rm" | "delete_file" => "delete",
        "move" | "mv" | "rename" => "move",
        "think" | "todowrite" | "update_plan" => "think",
        _ => "other",
    }
}

/// The agent messages a run's end adds: when no assistant message of it was
/// `answered`, its retained final report, or how it ended and the command
/// that shows its output; then its outcome, unless it exited 0.
fn ending(paths: &RunPaths, outcome: &Outcome, answered: bool) -> Vec<String> {
    let handle = &paths.handle;
    let mut texts = Vec::new();
    if !answered {
        texts.push(retained_report(paths).unwrap_or_else(|| {
            let how = match outcome {
                Outcome::Ended { event, data } => match (event.as_str(), data["status"].as_i64()) {
                    ("exited", Some(status)) => format!(" with exit status {status}"),
                    (event, Some(status)) => format!(" ({event}, exit status {status})"),
                    (event, None) => format!(" ({event})"),
                },
                Outcome::Failed { .. } => String::new(),
            };
            format!(
                "The run {handle} ended{how} with no readable recording or final report; `agent-delegate log {handle}` shows its output.\n\n"
            )
        }));
    }
    texts.extend(outcome_message(handle, outcome));
    if let Outcome::Ended { data, .. } = outcome {
        for notice in ["abandoned_reroute", "held_reroute"] {
            if let Some(message) = data[notice]["message"].as_str() {
                texts.push(format!("\n\n{message}"));
            }
        }
    }
    texts
}

/// How a turn that followed a run to `outcome` ends: `refusal` when the
/// run's end was the interrupt of a reroute that was abandoned, or is held
/// by a continuation's scope, so the work stopped short of what was asked,
/// and `end_turn` otherwise.
fn stop_reason(outcome: &Outcome) -> StopReason {
    match outcome {
        Outcome::Ended { data, .. }
            if data["abandoned_reroute"].is_object() || data["held_reroute"].is_object() =>
        {
            StopReason::Refusal
        }
        _ => StopReason::EndTurn,
    }
}

/// The final report the run at `paths` retained, when it has one.
fn retained_report(paths: &RunPaths) -> Option<String> {
    let path = paths
        .read_meta()
        .ok()
        .and_then(|meta| meta.report_path)
        .unwrap_or_else(|| paths.report.clone());
    std::fs::read_to_string(path)
        .ok()
        .filter(|report| !report.trim().is_empty())
}

/// The agent message a run's end adds, or none for a run that exited 0.
fn outcome_message(handle: &str, outcome: &Outcome) -> Option<String> {
    match outcome {
        Outcome::Ended { event, data } => {
            let status = data["status"].as_i64();
            let reason = data["reason"].as_str().filter(|reason| !reason.is_empty());
            let mut text = match (event.as_str(), status) {
                ("exited", Some(0)) => return None,
                ("exited", Some(status)) => {
                    format!("The run {handle} failed with exit status {status}")
                }
                ("exited", None) => format!("The run {handle} exited"),
                ("cancelled", _) => format!("The run {handle} was cancelled"),
                ("launch-failed", _) => format!("The run {handle} failed to start"),
                ("executor-lost", _) => format!("The run {handle} was lost"),
                (other, _) => format!("The run {handle} ended: {other}"),
            };
            if event != "exited" {
                if let Some(status) = status {
                    text.push_str(&format!(" (exit status {status})"));
                }
            }
            if let Some(signal) = data["signal"].as_i64() {
                text.push_str(&format!(", signal {signal}"));
            }
            if let Some(reason) = reason {
                text.push_str(&format!(": {reason}"));
            }
            text.push('.');
            Some(text)
        }
        Outcome::Failed { reason } => {
            Some(format!("The run {handle} could not be followed: {reason}."))
        }
    }
}

/// Record that the run's consumer of record took its result: the
/// consumer named by its kind acknowledges it, and the stage says the
/// result was placed in the thread or session.
fn deliver(session: &SessionRecord, paths: &RunPaths) {
    let consumer = dispatch_consumer(session.t3_thread.as_deref(), &session.session);
    if paths
        .read_meta()
        .ok()
        .and_then(|meta| meta.consumer)
        .as_ref()
        != Some(&consumer)
    {
        return;
    }
    match crate::events::acknowledge(paths, &consumer.kind) {
        Ok(Some(_)) => {
            let stage = StageRecord::new(
                &consumer.kind,
                Stage::ContextEmitted,
                Adapter::Acp,
                Some(Target {
                    harness: consumer.kind.clone(),
                    session: consumer.id.clone(),
                }),
                None,
            );
            if let Err(error) = delivery::record(paths, &stage) {
                subprocess::diagnostic(&format!(
                    "record the delivery of {}: {error:#}",
                    paths.handle
                ));
            }
        }
        Ok(None) => {}
        Err(error) => subprocess::diagnostic(&format!(
            "acknowledge {} for {}: {error:#}",
            paths.handle, consumer.kind
        )),
    }
}

/// Reap `child` once it exits, without waiting for it here.
/// The route flags a resume takes from the session's selection: none while
/// the selection resolves to the route the run ran under, or while nothing
/// is routed, where a resume keeps the run's own values; else the selected
/// profile and variant, so a route chosen after the run ended applies to
/// the next resume.
fn selected_route(session: &SessionRecord, meta: &RunMeta) -> Vec<String> {
    let Some(route) = session.route.as_deref().and_then(RouteId::parse) else {
        return Vec::new();
    };
    if !matches!(crate::routing(), Ok(crate::Routing::Routed)) {
        return Vec::new();
    }
    let mut request = crate::RouteRequest::new(&route.profile, &route.backend);
    request.variant = route.variant.clone();
    if crate::resolve_route(&request).is_ok_and(|resolved| {
        resolved.model == meta.route.model
            && resolved.effort == meta.route.effort
            && resolved.provider == meta.route.provider
    }) {
        return Vec::new();
    }
    let mut flags = vec!["--profile".to_owned(), route.profile.clone()];
    if let Some(variant) = route.variant {
        flags.extend(["--variant".to_owned(), variant]);
    }
    flags
}

fn reap(mut child: std::process::Child) {
    thread::spawn(move || {
        let _ = child.wait();
    });
}

/// `label` without the random suffix a launch label ends with.
fn label_prefix(label: &str) -> &str {
    match label.rsplit_once('-') {
        Some((prefix, suffix))
            if !prefix.is_empty()
                && suffix.len() == 12
                && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            prefix
        }
        _ => label,
    }
}

/// A control command id unique to this call.
fn command_id(kind: &str, session: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    format!("acp-{kind}-{session}-{nanos}")
}

/// The last lines of a subprocess's stderr, redacted.
fn stderr_tail(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let tail = lines[lines.len().saturating_sub(8)..].join("\n");
    subprocess::redact(&tail)
}

/// The run recorded for `handle` under `root`, for listing.
pub fn run_meta(root: &Path, handle: &str) -> Option<RunMeta> {
    RunStore::new(root).paths(handle).ok()?.read_meta().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn follower_rows(rows: &[Value], operator: bool) -> Vec<Value> {
        let mut state = Rows {
            handle: "h".into(),
            shown: BTreeMap::new(),
            operator,
            answered: false,
            final_message: None,
        };
        rows.iter()
            .flat_map(|row| state.show(row))
            .map(|piece| piece.update.to_json())
            .collect()
    }

    #[test]
    fn rows_map_to_updates_once() {
        let rows = [
            json!({"kind":"metadata","handle":"h"}),
            json!({"kind":"message","id":"u","role":"operator","text":"brief"}),
            json!({"kind":"thought","id":"t","role":"assistant","text":"hmm"}),
            json!({"kind":"tool","id":"c","name":"Bash","arguments":{"command":"ls"},"result":null}),
            json!({"kind":"tool","id":"c","name":"Bash","arguments":{"command":"ls"},"result":{"text":"a\nb","error":false}}),
            json!({"kind":"tool","id":"c","name":"Bash","arguments":{"command":"ls"},"result":{"text":"a\nb","error":false}}),
            json!({"kind":"message","id":"m","role":"assistant","text":"done"}),
            json!({"kind":"message","id":"m","role":"assistant","text":"done, really"}),
        ];
        let updates = follower_rows(&rows, false);
        let kinds: Vec<&str> = updates
            .iter()
            .map(|update| update["sessionUpdate"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "agent_thought_chunk",
                "tool_call",
                "tool_call_update",
                "agent_message_chunk",
                "agent_message_chunk"
            ]
        );
        assert_eq!(updates[1]["kind"], "execute");
        assert_eq!(updates[1]["rawInput"]["command"], "ls");
        assert_eq!(updates[1]["toolCallId"], "h/c");
        assert_eq!(updates[2]["content"][0]["content"]["text"], "a\nb");
        assert_eq!(updates[4]["content"]["text"], ", really");
        let replayed = follower_rows(&rows[..2], true);
        assert_eq!(replayed[0]["sessionUpdate"], "user_message_chunk");
    }

    /// Claim: a message row is sent as its new suffix only when its text
    /// extends what was sent; a row replaced by other text, of any length,
    /// is sent whole after a line saying the earlier text was revised.
    /// Rejects tracking rows by length alone.
    #[test]
    fn a_replaced_message_is_sent_whole_after_a_revision_marker() {
        let message =
            |text: &str| json!({"kind":"message","id":"m","role":"assistant","text":text});
        let texts = |rows: &[Value]| -> Vec<String> {
            follower_rows(rows, false)
                .iter()
                .map(|update| update["content"]["text"].as_str().unwrap().to_owned())
                .collect()
        };
        let revised = |text: &str| format!("{REVISED}\n{text}");
        assert_eq!(
            texts(&[message("draft one"), message("draft one, then two")]),
            ["draft one", ", then two"]
        );
        assert_eq!(
            texts(&[message("draft one"), message("final one")]),
            ["draft one".to_owned(), revised("final one")]
        );
        assert_eq!(
            texts(&[message("a long draft"), message("short")]),
            ["a long draft".to_owned(), revised("short")]
        );
        assert_eq!(
            texts(&[message("same"), message("same"), message("same, more")]),
            ["same", ", more"]
        );
    }

    /// Claim: a row the row cap shortened ends with a line saying how many
    /// bytes were omitted and which command finds the whole row; tool
    /// results say the same. Rejects dropping the clipping disclosure.
    #[test]
    fn a_clipped_row_says_what_was_omitted_and_where() {
        let rows = [
            json!({"kind":"message","id":"m","role":"assistant","text":"head","byte_limit":true,"elided":true,"omitted_bytes":4096}),
            json!({"kind":"tool","id":"c","name":"Bash","arguments":{"command":"ls"},
                   "result":{"text":"first","error":false,"elided":true,"omitted_bytes":70000},"byte_limit":true}),
        ];
        let updates = follower_rows(&rows, false);
        let message = updates[0]["content"]["text"].as_str().unwrap();
        assert!(message.starts_with("head\n"), "{message}");
        let note = message.lines().last().unwrap();
        assert!(note.contains("4096 bytes"), "{note}");
        assert!(note.contains("agent-delegate status h --json"), "{note}");
        let result = updates[2]["content"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(result.starts_with("first\n"), "{result}");
        assert!(
            result.lines().last().unwrap().contains("70000 bytes"),
            "{result}"
        );
        let clipped = follower_rows(
            &[
                json!({"kind":"tool","id":"d","name":"Write","arguments":{"path":"a"},
                     "arguments_elided":true,"byte_limit":true,"elided":true,"result":null}),
            ],
            false,
        );
        let note = clipped[0]["content"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(note.contains("arguments shown are clipped"), "{note}");
    }

    /// Claim: a tool call's title says what the call does: a shell
    /// command's first line, a file tool's verb and path, otherwise the
    /// tool's name; its kind is unchanged. Rejects titling every call with
    /// its tool's bare name, which T3 shows as a generic row.
    #[test]
    fn tool_titles_say_what_the_call_does() {
        let titles: Vec<(String, String)> = [
            json!({"kind":"tool","id":"a","name":"Bash","arguments":{"command":"cargo test\n--quiet"}}),
            json!({"kind":"tool","id":"b","name":"exec_command","arguments":{"command":["bash","-lc","ls -la\npwd"]}}),
            json!({"kind":"tool","id":"c","name":"Read","arguments":{"file_path":"src/main.rs"}}),
            json!({"kind":"tool","id":"d","name":"Write","arguments":{"file_path":"notes.md","content":"x"}}),
            json!({"kind":"tool","id":"e","name":"Edit","arguments":{"path":"lib.rs"}}),
            json!({"kind":"tool","id":"f","name":"Grep","arguments":{"pattern":"todo"}}),
            json!({"kind":"tool","id":"g","name":"Read","arguments":{}}),
        ]
        .iter()
        .flat_map(|row| follower_rows(std::slice::from_ref(row), false))
        .map(|update| {
            (
                update["title"].as_str().unwrap().to_owned(),
                update["kind"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
        let expected: Vec<(String, String)> = [
            ("cargo test", "execute"),
            ("ls -la", "execute"),
            ("Read src/main.rs", "read"),
            ("Write notes.md", "edit"),
            ("Edit lib.rs", "edit"),
            ("Grep", "search"),
            ("Read", "read"),
        ]
        .iter()
        .map(|(title, kind)| (title.to_string(), kind.to_string()))
        .collect();
        assert_eq!(titles, expected);
    }

    #[test]
    fn outcomes_name_the_handle_and_why() {
        let ended = |event: &str, data: Value| Outcome::Ended {
            event: event.into(),
            data,
        };
        assert_eq!(
            outcome_message("h", &ended("exited", json!({"status": 0}))),
            None
        );
        assert_eq!(
            outcome_message("h", &ended("exited", json!({"status": 3}))).unwrap(),
            "The run h failed with exit status 3."
        );
        assert_eq!(
            outcome_message(
                "h",
                &ended("cancelled", json!({"status": 143, "reason": "stopped"}))
            )
            .unwrap(),
            "The run h was cancelled (exit status 143): stopped."
        );
    }

    #[test]
    fn a_resume_keeps_the_label_prefix() {
        assert_eq!(label_prefix("acp-0123456789ab"), "acp");
        assert_eq!(label_prefix("fix-parser-0123456789ab"), "fix-parser");
        assert_eq!(label_prefix("plain"), "plain");
        assert_eq!(tool_kind("mcp__fs.read_file"), "read");
        assert_eq!(tool_kind("Thread"), "other");
    }
}
