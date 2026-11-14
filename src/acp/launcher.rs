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
//! A turn follows its run through a [`Subscription`] of its timeline and
//! maps each item to ACP updates. The session's `tools` option selects the
//! view: prose by default, every item when it is on, with the meaning
//! `exchange --tools` has.
//!
//! | item                             | update                          |
//! |----------------------------------|---------------------------------|
//! | assistant message                | `agent_message_chunk`           |
//! | operator message (brief, steers) | nothing live; `user_message_chunk` on replay |
//! | reasoning (tools on)             | `agent_thought_chunk`           |
//! | tool call (tools on)             | `tool_call` (`rawInput` = arguments) |
//! | tool result (tools on)           | `tool_call_update` with its text, after a `tool_call` when its call was not shown |
//! | note                             | an agent message, once          |
//!
//! A `tool_call`'s title is what the call does: a shell command's first
//! line, a file tool's verb and path, otherwise the tool's name.
//!
//! Each message, and each message of the front's own, starts a paragraph:
//! it follows a blank line when other agent text came before it in the turn
//! or replay. Items are complete and are sent whole, once. The turn ends
//! with the run, and the run's final message is the last assistant message
//! of its span, already sent; a run that exited 0 adds nothing after it, and
//! any other end adds one agent message stating the outcome, its status or
//! reason, and the handle. A run of which no assistant message was shown
//! ends with its last assistant message read from its recording, or, when
//! there is none, a message saying so, with the state of a recording that
//! cannot be read, and naming `agent-delegate log HANDLE`. When the
//! recording of a live run cannot be read, the turn says so once, follows
//! the run's lifecycle to its end and then ends the same way; that turn
//! records no position, so the next one reads the recording afresh.
//! Otherwise where a turn stopped is kept as the session's position, so the
//! next turn, in this process or another, continues from there.
//!
//! `session/load` replays each conversation the session's runs recorded
//! into, from its session file through the same reader, in the session's
//! view, operator messages included; then the outcome of each run that did
//! not exit 0. A conversation that cannot be read is said once and records
//! no position.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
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
use crate::timeline::{self, Timeline, Unreadable, View};
use crate::{RunMeta, RunPaths, RunStore};

/// How long `run` or `resume` may take to report its launch.
const LAUNCH_DEADLINE: Duration = Duration::from_secs(300);
/// How long `steer` or `cancel` may take; `steer` itself waits up to 30
/// seconds for delivery.
const CONTROL_DEADLINE: Duration = Duration::from_secs(60);
/// How long one wait for the next row lasts before cancellation is checked.
const FOLLOW_POLL: Duration = Duration::from_millis(200);
/// How often a turn records its position while items arrive.
const SAVE_EVERY: Duration = Duration::from_secs(1);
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

pub struct Launcher {
    program: PathBuf,
    root: PathBuf,
}

/// Where a session stopped following a run.
#[derive(Serialize, Deserialize)]
struct Position {
    handle: String,
    cursor: Cursor,
    /// The tool calls sent, so a result completes its call.
    #[serde(default)]
    calls: BTreeSet<String>,
    /// Whether an assistant message of the run was sent.
    #[serde(default)]
    answered: bool,
    #[serde(default)]
    final_message: Option<String>,
}

/// One update an item adds, and whether it continues the message sent
/// before it rather than starting a new one.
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
        let mut follower = Follower::open(&paths, position, false, View::tools(session.tools))?;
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
                Some(Item::Timeline(item)) => {
                    for piece in follower.show(&item) {
                        if piece.continues {
                            turn.extend(piece.update);
                        } else {
                            turn.update(piece.update);
                        }
                    }
                }
                Some(Item::Note(note)) => {
                    turn.update(Update::AgentMessage(format!("({note})")));
                }
                Some(Item::Unreadable(state)) => follower.unreadable = Some(state),
                Some(Item::Event(event)) if event.kind == "admission-queued" => {
                    turn.update(Update::AgentMessage(format!(
                        "queued: {}",
                        event.data["reason"]
                            .as_str()
                            .unwrap_or("awaiting admission")
                    )));
                }
                Some(Item::Event(_)) => {}
                Some(Item::Terminal(Outcome::Failed { reason })) => {
                    turn.update(Update::AgentMessage(subprocess::redact(&format!(
                        "Run {handle}: {reason}. The run goes on, and this turn follows it until it ends.\n\n"
                    ))));
                    return self.await_end(session, &paths, turn);
                }
                Some(Item::Terminal(outcome)) => {
                    follower.save(&sessions, &session.session);
                    let (texts, message) = ending(
                        &paths,
                        &outcome,
                        follower.rows.final_message.clone(),
                        follower.unreadable.as_ref(),
                        false,
                    );
                    for text in texts {
                        turn.update(Update::AgentMessage(text));
                    }
                    if let Some(message) = message {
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
                    let (texts, message) = ending(&paths, &outcome, None, None, true);
                    for text in texts {
                        turn.update(Update::AgentMessage(text));
                    }
                    if let Some(message) = message {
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
        let view = View::tools(session.tools);
        let stores = crate::exchange::Stores::from_env();
        // The session's runs, grouped by the conversation each recorded
        // into, in the order the session first fronted them.
        type Conversation = (String, Option<String>);
        let mut conversations: Vec<(Conversation, Vec<RunPaths>)> = Vec::new();
        for handle in &session.handles {
            let paths = self.runs().paths(handle)?;
            if let Err(error) = self.show_thread(session, &paths) {
                subprocess::diagnostic(&format!("record the T3 view of {handle}: {error:#}"));
            }
            let key = paths
                .read_meta()
                .map(|meta| (meta.backend, meta.session_id))
                .unwrap_or_else(|_| (String::new(), None));
            match conversations
                .iter_mut()
                .find(|(known, _)| known.1.is_some() && *known == key)
            {
                Some((_, runs)) => runs.push(paths),
                None => conversations.push((key, vec![paths])),
            }
        }
        let mut position: Option<Position> = None;
        let mut readable = true;
        for ((backend, conversation), runs) in &conversations {
            let last = runs.last().expect("a group holds a run");
            let opened = match conversation {
                Some(id) => Timeline::conversation(&stores, backend, id, view),
                None => Err(Unreadable::Missing {
                    reason: "the run has recorded no session".into(),
                }),
            };
            let mut rows = Rows::new(&last.handle, true);
            let mut end = None;
            match opened.and_then(|timeline| {
                replay_items(&timeline, &mut rows, &mut send)
                    .map_err(|error| Unreadable::of(&error))
            }) {
                Ok(mark) => end = mark,
                Err(unreadable) => {
                    readable = false;
                    send(Piece::new(Update::AgentMessage(subprocess::redact(
                        &format!("The conversation of run {}: {unreadable}.", last.handle),
                    ))));
                }
            }
            for paths in runs {
                if let Some(outcome) = run_outcome(paths) {
                    if let Some(text) = outcome_message(&paths.handle, &outcome) {
                        send(Piece::new(Update::AgentMessage(text)));
                    }
                }
            }
            // The next turn follows the session's last run from where the
            // replay of its conversation stopped.
            position = match (end, readable) {
                (Some(end), true) => Follower::at(last, view, end).ok().map(|follower| Position {
                    handle: last.handle.clone(),
                    cursor: follower.subscription.cursor(),
                    calls: rows.calls.clone(),
                    answered: rows.answered,
                    final_message: rows.final_message.clone(),
                }),
                _ => None,
            };
        }
        if let (Some(position), true) = (position, readable) {
            if let Err(error) = sessions.set_position(&session.session, &position) {
                subprocess::diagnostic(&format!(
                    "record where session {} stopped replaying: {error:#}",
                    session.session
                ));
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

/// Send every item of `timeline` from its start, answering the position
/// after the last one. A conversation replayed whole needs no note that it
/// is the whole conversation.
fn replay_items(
    timeline: &Timeline,
    rows: &mut Rows,
    send: &mut impl FnMut(Piece),
) -> Result<Option<timeline::Mark>> {
    let mut mark = None;
    loop {
        let page = timeline.after(mark.as_ref(), timeline::PAGE_ITEMS)?;
        for item in &page.items {
            for piece in rows.show(item) {
                send(piece);
            }
        }
        mark = Some(page.end);
        if !page.more_after {
            return Ok(mark);
        }
    }
}

/// How the run at `paths` ended, when it has.
fn run_outcome(paths: &RunPaths) -> Option<Outcome> {
    let exit = paths.read_exit_unchecked().ok()??;
    Some(Outcome::Ended {
        event: exit.kind.clone().unwrap_or_else(|| "exited".into()),
        data: serde_json::to_value(exit).ok()?,
    })
}

/// One run's subscription and what a turn has sent of it.
struct Follower {
    subscription: Subscription,
    rows: Rows,
    /// The state of a recording that could not be read, while it lasts.
    unreadable: Option<Unreadable>,
}

impl Follower {
    fn open(
        paths: &RunPaths,
        position: Option<Position>,
        operator: bool,
        view: View,
    ) -> Result<Self> {
        let mut rows = Rows::new(&paths.handle, operator);
        let options = Options::timeline(view);
        let subscription = match position {
            Some(position) => {
                rows.calls = position.calls;
                rows.answered = position.answered;
                rows.final_message = position.final_message;
                let mark = position.cursor.mark().cloned();
                match Subscription::open(
                    paths.clone(),
                    crate::exchange::Stores::from_env(),
                    options.clone(),
                    Some(position.cursor),
                ) {
                    Ok(subscription) => subscription,
                    // A position saved in another view continues from the
                    // same place in this one.
                    Err(_) => Subscription::open(
                        paths.clone(),
                        crate::exchange::Stores::from_env(),
                        match mark {
                            Some(mark) => options.from_mark(mark),
                            None => options,
                        },
                        None,
                    )?,
                }
            }
            None => Subscription::open(
                paths.clone(),
                crate::exchange::Stores::from_env(),
                options,
                None,
            )?,
        };
        Ok(Self {
            subscription,
            rows,
            unreadable: None,
        })
    }

    /// A follower of the run at `paths` from `mark`.
    fn at(paths: &RunPaths, view: View, mark: timeline::Mark) -> Result<Self> {
        Ok(Self {
            subscription: Subscription::open(
                paths.clone(),
                crate::exchange::Stores::from_env(),
                Options::timeline(view).from_mark(mark),
                None,
            )?,
            rows: Rows::new(&paths.handle, false),
            unreadable: None,
        })
    }

    fn show(&mut self, item: &timeline::Item) -> Vec<Piece> {
        self.rows.show(item)
    }

    fn save(&self, sessions: &SessionStore, session: &str) {
        let position = Position {
            handle: self.rows.handle.clone(),
            cursor: self.subscription.cursor(),
            calls: self.rows.calls.clone(),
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

/// What a turn has sent of one run's items.
struct Rows {
    handle: String,
    calls: BTreeSet<String>,
    /// Whether operator messages are shown, as on replay.
    operator: bool,
    /// Whether an assistant message was sent.
    answered: bool,
    final_message: Option<String>,
    /// The native message the last assistant item belonged to.
    message: Option<String>,
}

impl Rows {
    fn new(handle: &str, operator: bool) -> Self {
        Self {
            handle: handle.to_owned(),
            calls: BTreeSet::new(),
            operator,
            answered: false,
            final_message: None,
            message: None,
        }
    }

    /// The updates `item` adds.
    fn show(&mut self, item: &timeline::Item) -> Vec<Piece> {
        match item.kind.as_str() {
            "assistant" => {
                self.answered = true;
                self.final_message = Some(match (&self.final_message, &self.message) {
                    (Some(earlier), Some(message)) if item.message_id.as_ref() == Some(message) => {
                        format!("{earlier}\n\n{}", item.text)
                    }
                    _ => item.text.clone(),
                });
                self.message = item.message_id.clone();
                vec![Piece::new(Update::AgentMessage(item.text.clone()))]
            }
            "user" => {
                self.message = None;
                if self.operator {
                    vec![Piece::new(Update::UserMessage(item.text.clone()))]
                } else {
                    Vec::new()
                }
            }
            "reasoning" => vec![Piece::new(Update::AgentThought(item.text.clone()))],
            "tool-call" | "tool-result" => {
                let call = format!(
                    "{}/{}",
                    self.handle,
                    item.call_id.as_deref().unwrap_or(item.id.as_str())
                );
                let tool = item.tool.clone().unwrap_or(timeline::Tool {
                    name: None,
                    arguments: None,
                    output: None,
                    status: None,
                });
                let name = tool.name.clone().unwrap_or_else(|| "tool".to_owned());
                let mut pieces = Vec::new();
                if self.calls.insert(call.clone()) {
                    pieces.push(Piece::new(Update::ToolCall {
                        id: call.clone(),
                        title: tool_title(&name, tool.arguments.as_ref()),
                        kind: tool_kind(&name).to_owned(),
                        status: ToolStatus::InProgress,
                        raw_input: tool.arguments.clone(),
                        text: None,
                    }));
                }
                if item.kind == "tool-result" {
                    pieces.push(Piece::new(Update::ToolCallUpdate {
                        id: call,
                        status: if tool.failed() {
                            ToolStatus::Failed
                        } else {
                            ToolStatus::Completed
                        },
                        text: tool.output_text(),
                    }));
                }
                pieces
            }
            _ => Vec::new(),
        }
    }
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

/// The agent messages a run's end adds, and the run's final message. A run
/// whose final message was `shown` adds only its outcome, unless it exited
/// 0. Otherwise its last assistant message is read from its recording and
/// sent; without one, a message says there is none, with the state of a
/// recording that cannot be read (`unreadable` when following found it)
/// unless the turn `said` it already, and names the command that shows the
/// run's output.
fn ending(
    paths: &RunPaths,
    outcome: &Outcome,
    shown: Option<String>,
    unreadable: Option<&Unreadable>,
    said: bool,
) -> (Vec<String>, Option<String>) {
    let handle = &paths.handle;
    let mut texts = Vec::new();
    let message = match shown {
        Some(message) => Some(message),
        None => {
            let read = Timeline::run_message(&crate::exchange::Stores::from_env(), paths);
            match read {
                Ok(Some(message)) => {
                    texts.push(message.text.clone());
                    Some(message.text)
                }
                read => {
                    let how = match outcome {
                        Outcome::Ended { event, data } => {
                            match (event.as_str(), data["status"].as_i64()) {
                                ("exited", Some(status)) => format!(" with exit status {status}"),
                                (event, Some(status)) => {
                                    format!(" ({event}, exit status {status})")
                                }
                                (event, None) => format!(" ({event})"),
                            }
                        }
                        Outcome::Failed { .. } => String::new(),
                    };
                    let why = match (read, unreadable) {
                        (Err(_), _) if said => " without a readable assistant message".to_owned(),
                        (Err(state), _) => format!(": {state}"),
                        (Ok(None), Some(state)) if !state.is_pending() => format!(": {state}"),
                        _ => " with no assistant message in its recording".to_owned(),
                    };
                    texts.push(subprocess::redact(&format!(
                        "The run {handle} ended{how}{why}; `agent-delegate log {handle}` shows its output.\n\n"
                    )));
                    None
                }
            }
        }
    };
    texts.extend(outcome_message(handle, outcome));
    if let Outcome::Ended { data, .. } = outcome {
        for notice in ["abandoned_reroute", "held_reroute"] {
            if let Some(message) = data[notice]["message"].as_str() {
                texts.push(format!("\n\n{message}"));
            }
        }
    }
    (texts, message)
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

    fn item(kind: &str, text: &str, call: Option<&str>, tool: Option<Value>) -> timeline::Item {
        serde_json::from_value(json!({
            "id": format!("0.{kind}-{text}"), "end": "0.end", "kind": kind, "text": text,
            "call_id": call, "message_id": "m", "tool": tool,
        }))
        .unwrap()
    }

    fn updates(items: &[timeline::Item], operator: bool) -> Vec<Value> {
        let mut rows = Rows::new("h", operator);
        items
            .iter()
            .flat_map(|item| rows.show(item))
            .map(|piece| piece.update.to_json())
            .collect()
    }

    /// Claim: each timeline item maps to its ACP update once, a result
    /// completes the call it answers, and an operator message is shown only
    /// on replay. Rejects sending a call twice or a result under another id.
    #[test]
    fn items_map_to_updates_once() {
        let items = [
            item("user", "brief", None, None),
            item("reasoning", "hmm", None, None),
            item(
                "tool-call",
                "",
                Some("c"),
                Some(json!({"name":"Bash","arguments":{"command":"ls"}})),
            ),
            item(
                "tool-result",
                "",
                Some("c"),
                Some(json!({"name":"Bash","output":"a\nb"})),
            ),
            item(
                "tool-result",
                "",
                Some("orphan"),
                Some(json!({"name":"Bash","output":"late","status":"failed"})),
            ),
            item("assistant", "done", None, None),
        ];
        let sent = updates(&items, false);
        let kinds: Vec<&str> = sent
            .iter()
            .map(|update| update["sessionUpdate"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "agent_thought_chunk",
                "tool_call",
                "tool_call_update",
                "tool_call",
                "tool_call_update",
                "agent_message_chunk"
            ]
        );
        assert_eq!(sent[1]["kind"], "execute");
        assert_eq!(sent[1]["rawInput"]["command"], "ls");
        assert_eq!(sent[1]["toolCallId"], "h/c");
        assert_eq!(sent[2]["toolCallId"], "h/c");
        assert_eq!(sent[2]["content"][0]["content"]["text"], "a\nb");
        assert_eq!(sent[4]["status"], "failed");
        assert_eq!(sent[5]["content"]["text"], "done");
        let replayed = updates(&items[..1], true);
        assert_eq!(replayed[0]["sessionUpdate"], "user_message_chunk");
    }

    /// Claim: the final message is the run's last assistant message, its
    /// parts joined. Rejects keeping only its last part.
    #[test]
    fn the_final_message_joins_the_last_message_parts() {
        let mut rows = Rows::new("h", false);
        for text in ["earlier", "first part", "second part"] {
            let mut part = item("assistant", text, None, None);
            if text == "earlier" {
                part.message_id = Some("other".into());
            }
            rows.show(&part);
        }
        assert_eq!(
            rows.final_message.as_deref(),
            Some("first part\n\nsecond part")
        );
    }

    /// Claim: a tool call's title says what the call does: a shell
    /// command's first line, a file tool's verb and path, otherwise the
    /// tool's name; its kind is unchanged. Rejects titling every call with
    /// its tool's bare name, which T3 shows as a generic row.
    #[test]
    fn tool_titles_say_what_the_call_does() {
        let titles: Vec<(String, String)> = [
            ("Bash", json!({"command":"cargo test\n--quiet"})),
            (
                "exec_command",
                json!({"command":["bash","-lc","ls -la\npwd"]}),
            ),
            ("Read", json!({"file_path":"src/main.rs"})),
            ("Write", json!({"file_path":"notes.md","content":"x"})),
            ("Edit", json!({"path":"lib.rs"})),
            ("Grep", json!({"pattern":"todo"})),
            ("Read", json!({})),
        ]
        .iter()
        .enumerate()
        .flat_map(|(index, (name, arguments))| {
            updates(
                &[item(
                    "tool-call",
                    "",
                    Some(&index.to_string()),
                    Some(json!({"name": name, "arguments": arguments})),
                )],
                false,
            )
        })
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
