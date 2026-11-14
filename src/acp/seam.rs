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

use super::store::SessionRecord;
use super::wire::{Output, StopReason, Update};
use crate::events::Caller;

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
    /// The caller the run is dispatched by, already in `args`: the client
    /// thread the session belongs to, or the session itself.
    pub caller: Caller,
    /// The client thread the session belongs to.
    pub t3_thread: Option<String>,
    /// The launch receipt `args` names.
    pub receipt: PathBuf,
}

/// The caller a session's runs are dispatched by: its client thread, or,
/// without one, the session itself. Either keeps the run's result out of
/// every harness adapter's delivery; the session acknowledges it as the
/// consumer named by the caller's harness.
pub fn dispatch_caller(thread: Option<&str>, session: &str) -> Caller {
    match thread {
        Some(thread) => Caller {
            harness: crate::events::T3_HARNESS.to_owned(),
            session: thread.to_owned(),
            inbox: None,
        },
        None => Caller {
            harness: crate::events::ACP_HARNESS.to_owned(),
            session: session.to_owned(),
            inbox: None,
        },
    }
}

/// What one prompt asks of the runs behind its session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "work", rename_all = "snake_case")]
pub enum Work {
    /// A first prompt's launch.
    Launch(Box<LaunchPlan>),
    /// A first prompt that fronts the existing run `handle`.
    Attach { handle: String },
    /// A prompt on a session that already has a run, including a first
    /// prompt on a session that adopted its thread's recorded session.
    Input { text: String },
    /// A first prompt in the client's framing on a session that already has
    /// a run: the client resending its conversation, not new input. The
    /// turn follows the session's latest run without giving it the text.
    Adopt,
}

/// The runs behind the front's sessions.
pub trait Runs: Send + Sync {
    /// Carry out `work` for `session`, streaming through `turn`, and answer
    /// why the turn ended. An error ends the turn with its text shown to the
    /// user.
    fn turn(&self, session: &SessionRecord, work: Work, turn: &Turn) -> Result<StopReason>;

    /// Stream `session`'s history through `updates` for `session/load`.
    fn replay(&self, session: &SessionRecord, updates: &Updates) -> Result<()>;

    /// Cancel `session`'s latest run, if it is still running: the end of a
    /// cancel window no prompt closed.
    fn cancel(&self, session: &SessionRecord) -> Result<()>;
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
}

/// One prompt turn, as the seam sees it.
pub struct Turn<'a> {
    updates: Updates,
    cancel: &'a Cancel,
    bind: Bind<'a>,
    reserve: Reserve<'a>,
    launch_lock: Descriptor<'a>,
}

impl<'a> Turn<'a> {
    pub fn new(
        updates: Updates,
        cancel: &'a Cancel,
        bind: Bind<'a>,
        reserve: Reserve<'a>,
        launch_lock: Descriptor<'a>,
    ) -> Self {
        Self {
            updates,
            cancel,
            bind,
            reserve,
            launch_lock,
        }
    }

    /// Reserve a launch under `label` that continues the run `parent`, as a
    /// first prompt's launch is reserved before the turn starts: a front
    /// that sees the reservation waits for it to settle, and settles it by
    /// the label when its launch has ended unbound.
    pub fn reserve(&self, label: &str, parent: &str) -> Result<Reservation> {
        (self.reserve)(label, parent)
    }

    /// The descriptor of the launch lock this turn holds while its launch is
    /// unbound. The `run` or `resume` subprocess must inherit it, so the
    /// reservation lasts as long as the launch, whatever becomes of the
    /// front.
    pub fn launch_lock(&self) -> Option<std::os::fd::RawFd> {
        (self.launch_lock)()
    }

    pub fn update(&self, update: Update) {
        self.updates.send(&update);
    }

    pub fn updates(&self) -> &Updates {
        &self.updates
    }

    /// Record durably that the session fronts the run `handle`. Binding a
    /// launched run also ends the session's launch reservation, so a launcher
    /// binds as soon as the run's handle exists.
    pub fn bind(&self, handle: &str) -> Result<()> {
        (self.bind)(handle)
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
