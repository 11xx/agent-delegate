//! The seam between the front and the runs behind it.
//!
//! The front reads prompts, keeps sessions and plans launches; [`Runs`]
//! starts, attaches to and follows runs. A turn hands [`Runs::turn`] one
//! [`Work`] item and a [`Turn`], through which the implementation streams
//! updates, records each run it fronts and observes cancellation; the call
//! returns when the turn ends.
//!
//! An implementation starts every subprocess through
//! [`super::subprocess::child_command`], so no run inherits the client's
//! credential, and passes any text from them through
//! [`super::subprocess::redact`] before it becomes an update or an error.

use anyhow::Result;
use serde::Serialize;
use std::path::PathBuf;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use super::catalog::RouteId;
use super::store::SessionRecord;
use super::wire::{Output, StopReason, Update};
use crate::events::Consumer;

/// What a first prompt asks to start: a `run` invocation the front has
/// already validated with `run`'s own parser.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LaunchPlan {
    /// The arguments after the executable, from `run` on.
    pub args: Vec<String>,
    /// The brief, as written to the file `--brief` names.
    pub brief: String,
    pub brief_path: PathBuf,
    /// The label the run is launched under, unique to this launch and
    /// already in `args` as `--label`. The session's reservation names it,
    /// so a run whose launcher ended before binding is found by it.
    pub label: String,
    /// The directory the run is started in: the session's cwd.
    pub cwd: PathBuf,
    /// The run's consumer of record, already in `args`: the client thread
    /// the session belongs to, or the session itself.
    pub consumer: Consumer,
    /// The client thread the session belongs to.
    pub t3_thread: Option<String>,
    /// The launch receipt `args` names.
    pub receipt: PathBuf,
}

/// The consumer of record of a session's runs: its client thread, or,
/// without one, the session itself. Either keeps the run's result out of
/// every harness adapter's delivery; the session acknowledges it as the
/// consumer named by its kind.
pub fn dispatch_consumer(thread: Option<&str>, session: &str) -> Consumer {
    match thread {
        Some(thread) => Consumer {
            kind: crate::events::T3_CONSUMER.to_owned(),
            id: thread.to_owned(),
        },
        None => Consumer {
            kind: crate::events::ACP_CONSUMER.to_owned(),
            id: session.to_owned(),
        },
    }
}

/// What one prompt asks of the runs behind its session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "work", rename_all = "snake_case")]
pub enum Work {
    /// Follow a retained swarm's central feed and lane runs.
    Swarm { id: String },
    /// A first prompt's launch.
    Launch(Box<LaunchPlan>),
    /// A prompt whose `handle` directive fronts the existing run `handle`.
    Attach { handle: String },
    /// A prompt on a session that already has a run, including a first
    /// prompt on a session that adopted its thread's recorded session.
    Input { text: String },
    /// A prompt in the client's first-prompt framing, on a session that
    /// already has a run, whose whole task, directive included, is the
    /// session's first: the client resending its conversation, not new
    /// input. The turn follows
    /// the session's latest run without giving it the text.
    Adopt,
}

/// The runs behind the front's sessions.
pub trait Runs: Send + Sync {
    /// Cancel every lane as `swarm cancel` does.
    fn cancel_swarm(&self, id: &str, _attempt: &str) -> Result<()> {
        anyhow::bail!("cannot cancel swarm {id}")
    }
    /// Carry out `work` for `session`, streaming through `turn`, and answer
    /// why the turn ended. An error ends the turn with its text shown to the
    /// user.
    fn turn(&self, session: &SessionRecord, work: Work, turn: &Turn) -> Result<StopReason>;

    /// Stream `session`'s history through `updates` for `session/load`.
    fn replay(&self, session: &SessionRecord, updates: &Updates) -> Result<()>;

    /// Cancel the run `handle`, if it is still running, under the command
    /// id `attempt`. An error is a cancel that failed or was rejected; it is
    /// retried under another id.
    fn cancel(&self, handle: &str, attempt: &str) -> Result<()>;

    /// Change the live run `handle` to `route`, a route of its own backend
    /// and profile, under the command id `attempt`. An error is a change
    /// refused or failed, with the run as it was unless the error says
    /// otherwise.
    fn reroute(&self, handle: &str, route: &RouteId, attempt: &str) -> Result<Rerouted>;
}

/// How a live run's route was changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rerouted {
    /// `live` when the backend took the route on its running session, or
    /// `resumed` when the turn was interrupted and the session resumed as
    /// another run.
    pub applied: String,
    /// The run doing the work after the change.
    pub run: String,
}

/// The `session/update` stream of one session.
#[derive(Clone)]
pub struct Updates {
    output: Output,
    session: String,
}

impl Updates {
    pub fn new(output: Output, session: &str) -> Self {
        Self {
            output,
            session: session.to_owned(),
        }
    }

    pub fn send(&self, update: &Update) {
        self.output.send(&update.notification(&self.session));
    }
}

/// Where the agent text sent so far ends, so each new message starts a
/// paragraph of its own: a message that begins a new row, or any message
/// of the front's own, is preceded by a blank line unless the text before
/// it already ends with one; text extending the row before it is not.
#[derive(Debug, Default)]
pub struct Spacing {
    /// Whether any agent text was sent.
    sent: bool,
    /// The newlines the text sent so far ends with.
    trailing: usize,
}

impl Spacing {
    /// `text` as a new message: after a blank line when text came before.
    pub fn paragraph(&mut self, text: String) -> String {
        let leading = text
            .chars()
            .take_while(|character| *character == '\n')
            .count();
        let text = if self.sent && !text.is_empty() {
            let missing = 2usize.saturating_sub(self.trailing + leading);
            format!("{}{text}", "\n".repeat(missing))
        } else {
            text
        };
        self.extend(text)
    }

    /// `text` continuing the message before it.
    pub fn extend(&mut self, text: String) -> String {
        if text.is_empty() {
            return text;
        }
        let trailing = text
            .chars()
            .rev()
            .take_while(|character| *character == '\n')
            .count();
        self.trailing = if trailing == text.chars().count() {
            self.trailing + trailing
        } else {
            trailing
        };
        self.sent = true;
        text
    }

    /// Forget what was sent, as when another speaker's message comes
    /// between.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// A cancellation flag a waiter can block on.
#[derive(Debug, Default)]
pub struct Cancel {
    cancelled: Mutex<bool>,
    changed: Condvar,
}

impl Cancel {
    pub fn cancel(&self) {
        *self.cancelled.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.changed.notify_all();
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancelled.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Wait up to `timeout` for cancellation; answer whether it came.
    pub fn wait(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut cancelled = self.cancelled.lock().unwrap_or_else(|p| p.into_inner());
        while !*cancelled {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            cancelled = self
                .changed
                .wait_timeout(cancelled, deadline - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        true
    }
}

type Bind<'a> = Box<dyn Fn(&str) -> Result<()> + Send + Sync + 'a>;
type Reserve<'a> = Box<dyn Fn(&str, &str) -> Result<Reservation> + Send + Sync + 'a>;
type Descriptor<'a> = Box<dyn Fn() -> Option<std::os::fd::RawFd> + Send + Sync + 'a>;
type Delivered<'a> = Box<dyn Fn() -> Result<()> + Send + Sync + 'a>;

/// What a turn asks of the front that runs it.
pub struct Hooks<'a> {
    /// Record durably that the session fronts a run.
    pub bind: Bind<'a>,
    /// Reserve a launch: its label and the run it continues.
    pub reserve: Reserve<'a>,
    /// The descriptor of the turn's launch lock.
    pub launch_lock: Descriptor<'a>,
    /// Record that the prompt became input to the session's run.
    pub delivered: Delivered<'a>,
}

/// The answer to [`Turn::reserve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reservation {
    /// The launch is reserved; [`Turn::launch_lock`] names its lock.
    Held,
    /// Another launch on the session's thread is reserved and unsettled.
    Busy,
    /// The session's latest run is no longer the one the launch continues:
    /// it is this one.
    Moved(String),
    /// The conversation was stopped, by any front, since the turn started;
    /// nothing is launched and the turn's text is dropped.
    Stopped,
}

/// One prompt turn, as the seam sees it.
pub struct Turn<'a> {
    updates: Updates,
    cancel: &'a Cancel,
    hooks: Hooks<'a>,
    spacing: Mutex<Spacing>,
    final_message: Mutex<Option<String>>,
}

impl<'a> Turn<'a> {
    pub fn new(updates: Updates, cancel: &'a Cancel, hooks: Hooks<'a>) -> Self {
        Self {
            updates,
            cancel,
            hooks,
            spacing: Mutex::new(Spacing::default()),
            final_message: Mutex::new(None),
        }
    }

    /// Reserve a launch under `label` that continues the run `parent`, as a
    /// first prompt's launch is reserved before the turn starts: a front
    /// that sees the reservation waits for it to settle, and settles it by
    /// the label when its launch has ended unbound. Nothing is reserved once
    /// any front has stopped the conversation since the turn started.
    pub fn reserve(&self, label: &str, parent: &str) -> Result<Reservation> {
        (self.hooks.reserve)(label, parent)
    }

    /// The descriptor of the launch lock this turn holds while its launch is
    /// unbound. The `run` or `resume` subprocess must inherit it, so the
    /// reservation lasts as long as the launch, whatever becomes of the
    /// front.
    pub fn launch_lock(&self) -> Option<std::os::fd::RawFd> {
        (self.hooks.launch_lock)()
    }

    /// Record that the prompt is now input to the session's run: a steer it
    /// accepted, text the turn holds until the run ends, or a resume of it.
    /// A cancel the prompt was sent inside the window of is withdrawn.
    pub fn delivered(&self) -> Result<()> {
        (self.hooks.delivered)()
    }

    /// Send `update`; an agent message starts a paragraph of its own.
    pub fn update(&self, update: Update) {
        self.send(update, false);
    }

    /// Send `update`; an agent message continues the one before it.
    pub fn extend(&self, update: Update) {
        self.send(update, true);
    }

    fn send(&self, update: Update, continues: bool) {
        let update = match update {
            Update::AgentMessage(text) => {
                let mut last = self.final_message.lock().unwrap_or_else(|p| p.into_inner());
                if continues {
                    last.get_or_insert_with(String::new).push_str(&text);
                } else {
                    *last = Some(text.clone());
                }
                let mut spacing = self.spacing.lock().unwrap_or_else(|p| p.into_inner());
                Update::AgentMessage(if continues {
                    spacing.extend(text)
                } else {
                    spacing.paragraph(text)
                })
            }
            other => other,
        };
        self.updates.send(&update);
    }

    /// The last assistant message, with streamed additions joined verbatim.
    pub fn final_message(&self) -> Option<String> {
        self.final_message
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Retain the backend's final message independently of frontend outcome
    /// annotations, so a projected-child notice repeats only the run's reply.
    pub fn retain_final_message(&self, text: String) {
        *self.final_message.lock().unwrap_or_else(|p| p.into_inner()) = Some(text);
    }

    pub fn updates(&self) -> &Updates {
        &self.updates
    }

    /// Record durably that the session fronts the run `handle`. Binding a
    /// launched run also ends the session's launch reservation, so a launcher
    /// binds as soon as the run's handle exists.
    pub fn bind(&self, handle: &str) -> Result<()> {
        (self.hooks.bind)(handle)
    }

    /// Whether the client has sent `session/cancel` for this turn.
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Wait up to `timeout` for `session/cancel`; answer whether it came.
    pub fn wait_cancelled(&self, timeout: Duration) -> bool {
        self.cancel.wait(timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::Spacing;

    /// Claim: distinct messages are separated by a blank line, text that
    /// extends a message is not, and text already ending or starting with
    /// newlines gets only what it lacks. Rejects messages run together, as
    /// "No response requested.resumed after stop".
    #[test]
    fn distinct_messages_are_paragraphs_and_extensions_are_not() {
        let mut spacing = Spacing::default();
        let sent: Vec<String> = [
            spacing.paragraph("No response requested.".into()),
            spacing.paragraph("resumed".into()),
            spacing.extend(" after stop".into()),
            spacing.paragraph("held.\n\n".into()),
            spacing.paragraph("final".into()),
            spacing.paragraph("\nnext".into()),
        ]
        .into();
        assert_eq!(
            sent.concat(),
            "No response requested.\n\nresumed after stop\n\nheld.\n\nfinal\n\nnext"
        );
        spacing.reset();
        assert_eq!(spacing.paragraph("fresh".into()), "fresh");
    }
}
