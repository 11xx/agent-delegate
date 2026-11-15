//! The server loop and the session model.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::io::BufRead;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::catalog::{Catalog, CatalogSource, RouteId};
use super::prompt::{self, Directive, Task};
use super::seam::{
    dispatch_consumer, Cancel, Hooks, LaunchPlan, Reservation, Runs, Turn, Updates, Work,
};
use super::store::{
    CancelTarget, Hold, LaunchIntent, LaunchLock, PendingCancel, Scope, SessionRecord,
    SessionStore, StoreLock,
};
use super::subprocess::{self, Stopped};
use super::wire::{
    self, Incoming, Output, RpcError, StopReason, Update, INVALID_REQUEST, METHOD_NOT_FOUND,
    PARSE_ERROR,
};
use crate::route::{
    check_resolution_request, interpret_resolution, route_command_args, Route, RouteRequest,
    Routing,
};

/// Check a `run` argument list, from `run` on, with `run`'s own parser,
/// answering the parser's error.
pub type ValidateRun = fn(&[String]) -> Result<(), String>;

/// The longest message line the front reads; a longer one is answered with
/// a parse error and skipped.
pub const MESSAGE_LIMIT: usize = 32 << 20;
/// How long a prompt waits for another process's reserved launch to bind.
pub const LAUNCH_WAIT: Duration = Duration::from_secs(60);
/// How long a prompt waits for routing to resolve its route.
pub const RESOLVE_DEADLINE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(50);
/// How long a cancelled prompt's run waits for a steer before it is
/// cancelled, unless [`CANCEL_WINDOW_VARIABLE`] says otherwise.
pub const CANCEL_WINDOW: Duration = Duration::from_millis(1500);
/// The cancel window in whole milliseconds.
pub const CANCEL_WINDOW_VARIABLE: &str = "AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS";
/// The refusal of a prompt that waited a whole [`LAUNCH_WAIT`] for another
/// process's launch, steer or cancel on its conversation.
pub const BUSY: &str = "Another agent-delegate process is still starting, steering or stopping this conversation's run; send the message again shortly.";
/// What a turn says when the conversation was stopped, by any front, after
/// it started and before it could launch or resume.
pub const STOPPED: &str = "This conversation was stopped after this message was sent, so the message was not given to the run and nothing was started.";
/// The prefix of a listed session that names a run no session fronts.
pub const RUN_SESSION_PREFIX: &str = "run.";
/// The first wait before a failed cancel is retried; each failure doubles it.
const CANCEL_RETRY: Duration = Duration::from_millis(500);
/// The longest wait between attempts at a failing cancel.
const CANCEL_RETRY_MAX: Duration = Duration::from_secs(30);
/// How long an ending front waits for its turns to stop before carrying out
/// its pending cancels.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(10);
/// Attempts an ending front makes at each pending cancel.
const SHUTDOWN_ATTEMPTS: u32 = 3;
/// How long an ending front waits for a cancel it could not record to be
/// carried out directly.
const UNRECORDED_WAIT: Duration = Duration::from_secs(90);

/// What the front is built from.
pub struct Config {
    pub runs: Arc<dyn Runs>,
    pub validate: ValidateRun,
    pub catalog: CatalogSource,
    /// The run store's root, or why it could not be resolved.
    pub state_root: Result<PathBuf, String>,
    /// The routing program a prompt resolves its route through.
    pub routing: OsString,
    /// The client thread this process serves, from `T3CODE_THREAD_ID`.
    pub t3_thread: Option<String>,
    /// How long a cancelled prompt's run waits for a steer.
    pub cancel_window: Duration,
    /// Whether a termination signal is caught, so pending cancels are
    /// carried out before the process exits.
    pub signals: bool,
}

/// The cancel window [`CANCEL_WINDOW_VARIABLE`] sets, or the default.
pub fn cancel_window_from_env() -> Duration {
    match std::env::var(CANCEL_WINDOW_VARIABLE) {
        Err(_) => CANCEL_WINDOW,
        Ok(value) => value.trim().parse().map(Duration::from_millis).unwrap_or_else(|_| {
            subprocess::diagnostic(&format!(
                "{CANCEL_WINDOW_VARIABLE}={value:?} is not a whole number of milliseconds; using {}ms",
                CANCEL_WINDOW.as_millis()
            ));
            CANCEL_WINDOW
        }),
    }
}

struct Session {
    cwd: PathBuf,
    selection: Option<String>,
    /// Whether the session shows tool detail.
    tools: bool,
    catalog: Catalog,
    /// The client thread the session's records belong to.
    thread: Option<String>,
}

/// The prompts of one session, in the order they are read. It outlives a
/// reload of the session.
#[derive(Default)]
struct Lane {
    state: Mutex<LaneState>,
    changed: Condvar,
}

#[derive(Default)]
struct LaneState {
    /// The prompt the client is waiting on, from the moment it is read.
    prompt: Option<Running>,
    /// Prompt workers past their wait and still running, a cancelled
    /// prompt's included. A prompt waits for none to be running.
    working: usize,
}

/// A prompt the client is waiting on.
struct Running {
    id: Value,
    cancel: Arc<Cancel>,
    answered: Arc<AtomicBool>,
}

/// What a front found trying to carry out a pending cancel.
enum Fire {
    /// Carried out, or no longer pending: withdrawn or replaced.
    Settled,
    /// Its window has not ended.
    NotDue(DateTime<Utc>),
    /// Another front holds it, or the launch it names has not produced its
    /// run yet.
    Deferred,
    /// The cancel failed or was rejected; it stays pending.
    Failed(anyhow::Error),
}

/// A pending cancel a turn holds while it delivers its prompt as a steer.
struct SteerClaim {
    /// The session whose record carries the cancel.
    session: String,
    /// The cancel's id.
    id: String,
    _lock: LaunchLock,
}

/// What the pending cancels on a session's chain leave a prompt to do.
enum Gate {
    /// Another front holds one: delivering a prompt as a steer against it,
    /// or carrying it out.
    Wait,
    /// The cancel `pending` of `session` is due and must be carried out
    /// before the prompt is taken.
    Due { session: String, pending: String },
    /// Go on, holding the cancel this prompt steers against, if any.
    Proceed(Option<SteerClaim>),
}

impl Lane {
    fn state(&self) -> MutexGuard<'_, LaneState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait on the lane until `ready` holds, answering the state.
    fn wait_until(&self, mut ready: impl FnMut(&LaneState) -> bool) -> MutexGuard<'_, LaneState> {
        let mut state = self.state();
        while !ready(&state) {
            state = self
                .changed
                .wait_timeout(state, POLL)
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .0;
        }
        state
    }
}

/// How a prompt turn ends short of the seam.
enum Ended {
    /// Shown to the user as an agent message; the turn ends normally.
    Refused(String),
    Cancelled,
    /// Answered as a JSON-RPC error.
    Fault(RpcError),
}

fn fault(error: anyhow::Error) -> Ended {
    Ended::Fault(RpcError::internal(subprocess::redact(&format!(
        "{error:#}"
    ))))
}

/// Who owns a session's run, as read under its update lock.
enum Decision {
    /// The session has a run, its own or one it just adopted.
    Run(Box<SessionRecord>),
    /// Another process has reserved the run and not yet bound it.
    Wait,
    /// No run and no live reservation: this prompt may start one.
    Free,
}

/// What settling a reservation found.
#[derive(PartialEq, Eq)]
enum Settled {
    /// Its launch lock is held: the launch has not finished.
    Live,
    /// Its run was found by its label and bound.
    Bound,
    /// No run carries its label; the reservation is cleared.
    Abandoned,
}

/// A first prompt's work, ready to be reserved.
enum Prepared {
    Swarm(String),
    Launch {
        route: String,
        plan: Box<LaunchPlan>,
        title: Option<String>,
    },
    Attach(String),
}

struct Front {
    config: Config,
    output: Output,
    sessions: Mutex<HashMap<String, Session>>,
    lanes: Mutex<HashMap<String, Arc<Lane>>>,
    next_id: AtomicU64,
    /// The pending cancels this process watches, by id, with the session
    /// whose record carries each.
    cancels: Mutex<HashMap<String, String>>,
    /// Cancels this process could not record and is carrying out directly.
    unrecorded: AtomicUsize,
    /// This front, for the threads it starts.
    me: std::sync::Weak<Front>,
}

enum Line {
    Message(Vec<u8>),
    Oversized,
    End,
}

/// The next line of `input`, at most `limit` bytes; a longer line is read
/// through and reported as oversized.
fn read_line(input: &mut impl BufRead, limit: usize) -> std::io::Result<Line> {
    let mut bytes = Vec::new();
    let mut oversized = false;
    loop {
        let buffer = input.fill_buf()?;
        if buffer.is_empty() {
            return Ok(match (oversized, bytes.is_empty()) {
                (true, _) => Line::Oversized,
                (false, true) => Line::End,
                (false, false) => Line::Message(bytes),
            });
        }
        let (take, ended) = match buffer.iter().position(|byte| *byte == b'\n') {
            Some(at) => (at, true),
            None => (buffer.len(), false),
        };
        if !oversized {
            if bytes.len() + take > limit {
                oversized = true;
                bytes = Vec::new();
            } else {
                bytes.extend_from_slice(&buffer[..take]);
            }
        }
        input.consume(take + usize::from(ended));
        if ended {
            return Ok(if oversized {
                Line::Oversized
            } else {
                Line::Message(bytes)
            });
        }
    }
}

/// Serve ACP over `input` and `output` until `input` ends. A prompt runs on
/// its own thread, so other requests are answered while it lasts.
pub fn serve(mut input: impl BufRead, output: Output, config: Config) {
    let signals = config.signals;
    let front = Arc::new_cyclic(|me| Front {
        config,
        output,
        sessions: Mutex::new(HashMap::new()),
        lanes: Mutex::new(HashMap::new()),
        next_id: AtomicU64::new(1),
        cancels: Mutex::new(HashMap::new()),
        unrecorded: AtomicUsize::new(0),
        me: me.clone(),
    });
    if signals {
        catch_termination(Arc::clone(&front));
    }
    loop {
        let line = match read_line(&mut input, MESSAGE_LIMIT) {
            Ok(Line::Message(line)) => line,
            Ok(Line::Oversized) => {
                front.output.send(&wire::error_response(
                    &Value::Null,
                    PARSE_ERROR,
                    &format!("a message exceeds {MESSAGE_LIMIT} bytes"),
                ));
                continue;
            }
            Ok(Line::End) => break,
            Err(error) => {
                subprocess::diagnostic(&format!("read from client failed: {error}"));
                break;
            }
        };
        let Ok(line) = String::from_utf8(line) else {
            front.output.send(&wire::error_response(
                &Value::Null,
                PARSE_ERROR,
                "a message is not UTF-8",
            ));
            continue;
        };
        if line.trim().is_empty() {
            continue;
        }
        match wire::parse(&line) {
            Err(response) => front.output.send(&response),
            Ok(Incoming::Request { id, method, params }) => front.request(id, &method, params),
            Ok(Incoming::Notification { method, params }) => front.notification(&method, &params),
            Ok(Incoming::Response) => {}
        }
    }
    front.shutdown();
}

/// Carry out pending cancels when the process is asked to terminate, then
/// exit with the signal's conventional status. The signals are caught by a
/// handler that only wakes a thread of their own, so the signal mask stays
/// empty and every process the front starts gets default dispositions.
fn catch_termination(front: Arc<Front>) {
    let mut ends = [0; 2];
    // SAFETY: `ends` has room for the two descriptors pipe2 writes.
    if unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return;
    }
    TERMINATION_PIPE.store(ends[1], Ordering::SeqCst);
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        // SAFETY: the handler only calls write(2), which is async-signal-safe.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = on_termination as *const () as libc::sighandler_t;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            libc::sigaction(signal, &action, std::ptr::null_mut());
        }
    }
    thread::spawn(move || loop {
        let mut signal = 0u8;
        // SAFETY: reads one byte into `signal` from the pipe this thread owns.
        let read = unsafe { libc::read(ends[0], (&mut signal as *mut u8).cast(), 1) };
        if read == 1 {
            front.shutdown();
            std::process::exit(128 + i32::from(signal));
        }
        if read < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return;
    });
}

/// The write end of the pipe [`on_termination`] wakes its thread through.
static TERMINATION_PIPE: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_termination(signal: libc::c_int) {
    let byte = signal as u8;
    // SAFETY: write(2) is async-signal-safe and `byte` outlives the call.
    unsafe {
        libc::write(
            TERMINATION_PIPE.load(Ordering::SeqCst),
            (&byte as *const u8).cast(),
            1,
        );
    }
}

fn string_param<'p>(params: &'p Value, key: &str) -> Result<&'p str, RpcError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::invalid_params(format!("{key} must be a string")))
}

impl Front {
    fn sessions(&self) -> MutexGuard<'_, HashMap<String, Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn store(&self) -> Result<SessionStore, RpcError> {
        self.config
            .state_root
            .as_ref()
            .map(|root| SessionStore::new(root))
            .map_err(|error| RpcError::internal(format!("no session store: {error}")))
    }

    /// The route session `id` has selected now.
    fn selection(&self, id: &str) -> Option<String> {
        self.sessions()
            .get(id)
            .and_then(|session| session.selection.clone())
    }

    fn tools(&self, id: &str) -> Option<bool> {
        self.sessions().get(id).map(|session| session.tools)
    }

    /// A new record of session `id`, carrying the options it has selected.
    fn new_record(
        &self,
        id: &str,
        cwd: &Path,
        route: Option<String>,
        thread: Option<String>,
    ) -> SessionRecord {
        let mut record = SessionRecord::new(id, cwd, route, thread);
        record.tools = self.tools(id).unwrap_or(false);
        record
    }

    fn answer(&self, id: &Value, answer: Result<Value, RpcError>) {
        self.output.send(&match answer {
            Ok(result) => wire::result_response(id, result),
            Err(error) => wire::error_response(id, error.code, &error.message),
        });
    }

    fn request(self: &Arc<Self>, id: Value, method: &str, params: Value) {
        let answer = match method {
            "initialize" => Ok(initialize()),
            "session/new" => self.new_session(&params),
            "session/set_config_option" => self.set_config_option(&params),
            "session/list" => self.list(&params),
            "session/load" => self.load(&params),
            "session/prompt" => {
                match self.begin_prompt(&id, &params) {
                    Ok((session, lane, cancel, answered)) => {
                        let front = Arc::clone(self);
                        let read_at = Utc::now();
                        thread::spawn(move || {
                            lane.wait_until(|state| state.working == 0).working += 1;
                            let answer = panic::catch_unwind(AssertUnwindSafe(|| {
                                front.prompt(&session, &params, &cancel, read_at)
                            }))
                            .unwrap_or_else(|_| {
                                Err(RpcError::internal("the prompt's turn failed unexpectedly"))
                            });
                            front.end_prompt(&lane, &cancel);
                            if !answered.swap(true, Ordering::SeqCst) {
                                front.answer(&id, answer);
                            }
                        });
                    }
                    Err(error) => self.answer(&id, Err(error)),
                }
                return;
            }
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("method not found: {method}"),
            )),
        };
        self.answer(&id, answer);
    }

    /// `session/cancel`: the running prompt's turn stops, a cancel of the
    /// conversation's current launch is recorded as pending on the session's
    /// record, to be carried out when the cancel window ends unless a prompt
    /// read inside the window is delivered as a steer first, and only then is
    /// the prompt answered `cancelled`. The answer is claimed here before the
    /// turn is stopped, so the turn never answers a cancelled prompt itself.
    /// A cancel that cannot be recorded is carried out directly before the
    /// answer, or reported in the thread when that fails too.
    fn notification(self: &Arc<Self>, method: &str, params: &Value) {
        if method != "session/cancel" {
            return;
        }
        let Some(id) = params.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        let lane = self.lane(id);
        let mut state = lane.state();
        let Some(running) = state.prompt.take() else {
            return;
        };
        let answers = !running.answered.swap(true, Ordering::SeqCst);
        running.cancel.cancel();
        drop(state);
        lane.changed.notify_all();
        match self.record_cancel(id) {
            Ok(Some(pending)) => self.watch_cancel(id, &pending),
            Ok(None) => {}
            Err(error) => {
                subprocess::diagnostic(&format!(
                    "record the cancel of session {id}, carrying it out now: {error:#}"
                ));
                self.cancel_unrecorded(id, &lane);
            }
        }
        if answers {
            self.answer(
                &running.id,
                Ok(json!({"stopReason": StopReason::Cancelled.as_str()})),
            );
        }
    }

    /// Carry out at once the cancel of session `id` that could not be
    /// recorded, once its cancelled turn has stopped, or say in the thread
    /// that it could not be.
    fn cancel_unrecorded(&self, id: &str, lane: &Lane) {
        self.unrecorded.fetch_add(1, Ordering::SeqCst);
        let deadline = Instant::now() + SHUTDOWN_WAIT;
        drop(lane.wait_until(|state| state.working == 0 || Instant::now() >= deadline));
        let attempt = format!("acp-cancel-{id}-{}-direct", unique_suffix());
        let cancelled = (|| -> anyhow::Result<()> {
            let store = self
                .store()
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let Some(record) = store.read(id)? else {
                return Ok(());
            };
            let handle = match Self::target(&store, &record)? {
                None => return Ok(()),
                Some(CancelTarget::Swarm(id)) => {
                    return self.config.runs.cancel_swarm(&id, &attempt)
                }
                Some(CancelTarget::Run(handle)) => handle,
                Some(CancelTarget::Launch(label)) => {
                    store.find_labelled_run(&label)?.ok_or_else(|| {
                        anyhow::anyhow!("its launch {label} has not started a run yet")
                    })?
                }
            };
            self.config
                .runs
                .cancel(&handle, &attempt)
                .map_err(|error| error.context(format!("cancel {handle}")))
        })();
        if let Err(error) = cancelled {
            Updates::new(self.output.clone(), id).send(&Update::AgentMessage(subprocess::redact(
                &format!(
                    "Stop could not cancel the run: {error:#}. Nothing records the Stop, so the run goes on; `agent-delegate cancel HANDLE` stops it."
                ),
            )));
        }
        self.unrecorded.fetch_sub(1, Ordering::SeqCst);
    }

    fn lane(&self, id: &str) -> Arc<Lane> {
        let mut lanes = self.lanes.lock().unwrap_or_else(|p| p.into_inner());
        Arc::clone(lanes.entry(id.to_owned()).or_default())
    }

    /// The update lock scope of session `id`'s record, from the record.
    fn record_scope(store: &SessionStore, id: &str) -> anyhow::Result<Option<String>> {
        Ok(store.read(id)?.and_then(|record| record.t3_thread))
    }

    /// The client thread of session `id` as this process opened it, else as
    /// its record names it.
    fn thread_of(&self, store: &SessionStore, id: &str) -> anyhow::Result<Option<String>> {
        if let Some(session) = self.sessions().get(id) {
            return Ok(session.thread.clone());
        }
        Self::record_scope(store, id)
    }

    /// Record a pending cancel of the conversation's current launch on
    /// session `id`'s record, and answer its id; none when the session
    /// fronts no run and is launching none. It is recorded under the same
    /// update lock a turn reserves its launches under, and after the turn's
    /// cancellation is set, so either the turn sees the cancel before it
    /// reserves, or the cancel sees the reservation.
    fn record_cancel(&self, id: &str) -> anyhow::Result<Option<String>> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let thread = self.thread_of(&store, id)?;
        let lock = store.lock(Scope::of(thread.as_deref(), id))?;
        let Some(record) = store.read(id)? else {
            return Ok(None);
        };
        Self::settle_chain(&store, &lock, &record)?;
        let mut record = store
            .read(id)?
            .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
        let now = Utc::now();
        record.stops += 1;
        record.updated_at = now;
        let Some(target) = Self::target(&store, &record)? else {
            store.write(&lock, &record)?;
            return Ok(None);
        };
        let pending = PendingCancel {
            id: format!("acp-cancel-{id}-{}", unique_suffix()),
            target,
            until: now
                + chrono::Duration::from_std(self.config.cancel_window)
                    .unwrap_or_else(|_| chrono::Duration::zero()),
            requested_at: now,
            held: None,
            attempts: 0,
            last_error: None,
        };
        let pending_id = pending.id.clone();
        record.pending_cancel = Some(pending);
        record.updated_at = now;
        store.write(&lock, &record)?;
        Ok(Some(pending_id))
    }

    /// The conversation's current launch on `record`'s adoption chain: a
    /// reserved launch still unbound, else the latest run.
    fn target(
        store: &SessionStore,
        record: &SessionRecord,
    ) -> anyhow::Result<Option<CancelTarget>> {
        let chain = Self::chain(store, record)?;
        if let Some(id) = chain.iter().rev().find_map(|member| member.swarm.as_ref()) {
            return Ok(Some(CancelTarget::Swarm(id.clone())));
        }
        if let Some(intent) = chain.iter().rev().find_map(|member| member.launch.as_ref()) {
            return Ok(Some(CancelTarget::Launch(intent.label.clone())));
        }
        Ok(chain
            .iter()
            .rev()
            .find_map(|member| member.handles.last().cloned())
            .map(CancelTarget::Run))
    }

    /// The stop generation of `record`'s conversation: the sum of its
    /// adoption chain's.
    fn generation(store: &SessionStore, record: &SessionRecord) -> anyhow::Result<u64> {
        Ok(Self::chain(store, record)?
            .iter()
            .map(|member| member.stops)
            .sum())
    }

    /// The stop generation of session `id`'s conversation, zero before it
    /// is recorded.
    fn generation_of(store: &SessionStore, id: &str) -> anyhow::Result<u64> {
        match store.read(id)? {
            Some(record) => Self::generation(store, &record),
            None => Ok(0),
        }
    }

    /// Whether a launch reserved on `record`'s chain under `label` is still
    /// running.
    fn launch_is_live(
        store: &SessionStore,
        record: &SessionRecord,
        label: &str,
    ) -> anyhow::Result<bool> {
        for member in Self::chain(store, record)? {
            if member
                .launch
                .as_ref()
                .is_some_and(|intent| intent.label == label)
                && store.launch_is_live(&member.session)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Carry out the pending cancel of session `id` named `pending` once its
    /// window has ended, retrying with backoff while it fails, for as long
    /// as this process lives. Each session's cancel is watched once.
    fn watch_cancel(&self, id: &str, pending: &str) {
        let Some(front) = self.me.upgrade() else {
            return;
        };
        {
            let mut cancels = self.cancels.lock().unwrap_or_else(|p| p.into_inner());
            if cancels.contains_key(pending) {
                return;
            }
            cancels.insert(pending.to_owned(), id.to_owned());
        }
        let (id, pending) = (id.to_owned(), pending.to_owned());
        thread::spawn(move || {
            let mut backoff = CANCEL_RETRY;
            loop {
                // The cancelled turn binds its run, and a prompt read meanwhile
                // delivers its steer, before the cancel is weighed.
                drop(
                    front
                        .lane(&id)
                        .wait_until(|state| state.working == 0 && state.prompt.is_none()),
                );
                match front.fire(&id, &pending, false) {
                    Ok(Fire::Settled) => break,
                    Ok(Fire::NotDue(until)) => {
                        thread::sleep((until - Utc::now()).to_std().unwrap_or_default().max(POLL))
                    }
                    Ok(Fire::Deferred) => thread::sleep(CANCEL_RETRY),
                    Ok(Fire::Failed(error)) | Err(error) => {
                        subprocess::diagnostic(&format!(
                            "cancel the run of session {id}, retrying in {}ms: {error:#}",
                            backoff.as_millis()
                        ));
                        thread::sleep(backoff);
                        backoff = (backoff * 2).min(CANCEL_RETRY_MAX);
                    }
                }
            }
            front
                .cancels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&pending);
        });
    }

    /// Carry out session `id`'s pending cancel `pending` if it is still
    /// there, held by no other front, and due, or `force`d. The cancel is
    /// marked held under the update lock, the cancel command runs with no
    /// lock held but the session's cancel lock, and the outcome is written
    /// under the update lock again: cleared once carried out, or left pending
    /// with the failure recorded.
    fn fire(&self, id: &str, pending: &str, force: bool) -> anyhow::Result<Fire> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let thread = Self::record_scope(&store, id)?;
        let scope = Scope::of(thread.as_deref(), id);
        let (target, attempt, claim) = {
            let lock = store.lock(scope)?;
            let Some(mut record) = store.read(id)? else {
                return Ok(Fire::Settled);
            };
            let Some(current) = record
                .pending_cancel
                .clone()
                .filter(|current| current.id == pending)
            else {
                return Ok(Fire::Settled);
            };
            if current.held.is_some() && store.cancel_is_held(id)? {
                return Ok(Fire::Deferred);
            }
            if !force && Utc::now() < current.until {
                return Ok(Fire::NotDue(current.until));
            }
            let target = match &current.target {
                CancelTarget::Swarm(id) => CancelTarget::Swarm(id.clone()),
                CancelTarget::Run(handle) => CancelTarget::Run(handle.clone()),
                CancelTarget::Launch(label) => match store.find_labelled_run(label)? {
                    Some(handle) => CancelTarget::Run(handle),
                    None if Self::launch_is_live(&store, &record, label)? => {
                        return Ok(Fire::Deferred)
                    }
                    None => {
                        record.pending_cancel = None;
                        record.updated_at = Utc::now();
                        store.write(&lock, &record)?;
                        return Ok(Fire::Settled);
                    }
                },
            };
            let Some(claim) = store.claim_cancel(id)? else {
                return Ok(Fire::Deferred);
            };
            let attempt = format!("{}-{}", current.id, current.attempts + 1);
            record.pending_cancel = Some(PendingCancel {
                target: target.clone(),
                held: Some(Hold::Carry),
                ..current
            });
            record.updated_at = Utc::now();
            store.write(&lock, &record)?;
            (target, attempt, claim)
        };
        let cancelled = match target {
            CancelTarget::Swarm(id) => self.config.runs.cancel_swarm(&id, &attempt),
            CancelTarget::Run(handle) => self.config.runs.cancel(&handle, &attempt),
            CancelTarget::Launch(_) => unreachable!("launch target was settled"),
        };
        let lock = store.lock(scope)?;
        if let Some(mut record) = store.read(id)? {
            if let Some(current) = record
                .pending_cancel
                .as_mut()
                .filter(|current| current.id == pending)
            {
                match &cancelled {
                    Ok(()) => record.pending_cancel = None,
                    Err(error) => {
                        current.attempts += 1;
                        current.last_error = Some(subprocess::redact(&format!("{error:#}")));
                        current.held = None;
                    }
                }
                record.updated_at = Utc::now();
                store.write(&lock, &record)?;
            }
        }
        drop(lock);
        drop(claim);
        Ok(match cancelled {
            Ok(()) => Fire::Settled,
            Err(error) => Fire::Failed(error),
        })
    }

    /// Weigh the pending cancels on `record`'s chain before a prompt read at
    /// `read_at` is taken. One another front holds makes the prompt wait;
    /// one whose window had ended is due, unless this prompt already tried
    /// it (`tried`). For a prompt that is input to the run (`steer`), the
    /// cancel whose window it was read inside is held for it, so delivering
    /// the prompt withdraws it. Every cancel left pending is watched by this
    /// process too.
    fn gate(
        &self,
        store: &SessionStore,
        lock: &StoreLock,
        record: &SessionRecord,
        steer: bool,
        read_at: DateTime<Utc>,
        tried: &HashSet<String>,
    ) -> anyhow::Result<Gate> {
        let pending: Vec<(SessionRecord, PendingCancel)> = Self::chain(store, record)?
            .into_iter()
            .filter_map(|member| {
                member
                    .pending_cancel
                    .clone()
                    .map(|pending| (member, pending))
            })
            .collect();
        for (member, pending) in &pending {
            if pending.held.is_some() && store.cancel_is_held(&member.session)? {
                return Ok(Gate::Wait);
            }
            if read_at >= pending.until && !tried.contains(&pending.id) {
                return Ok(Gate::Due {
                    session: member.session.clone(),
                    pending: pending.id.clone(),
                });
            }
        }
        let mut claim = None;
        for (mut member, pending) in pending {
            if read_at >= pending.until || !steer || claim.is_some() {
                self.watch_cancel(&member.session, &pending.id);
                continue;
            }
            let Some(held) = store.claim_cancel(&member.session)? else {
                return Ok(Gate::Wait);
            };
            member.pending_cancel = Some(PendingCancel {
                held: Some(Hold::Steer),
                ..pending.clone()
            });
            member.updated_at = Utc::now();
            store.write(lock, &member)?;
            claim = Some(SteerClaim {
                session: member.session.clone(),
                id: pending.id,
                _lock: held,
            });
        }
        Ok(Gate::Proceed(claim))
    }

    /// End the steer `claim`: withdraw its cancel once the prompt was
    /// delivered, else hand it back, to be carried out when due.
    fn end_steer(&self, scope: Scope, claim: SteerClaim, delivered: bool) -> anyhow::Result<()> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let lock = store.lock(scope)?;
        let Some(mut record) = store.read(&claim.session)? else {
            return Ok(());
        };
        let Some(pending) = record
            .pending_cancel
            .as_mut()
            .filter(|pending| pending.id == claim.id)
        else {
            return Ok(());
        };
        if delivered {
            record.pending_cancel = None;
        } else {
            pending.held = None;
        }
        record.updated_at = Utc::now();
        store.write(&lock, &record)?;
        drop(lock);
        if !delivered {
            self.watch_cancel(&claim.session, &claim.id);
        }
        Ok(())
    }

    /// Carry out every pending cancel this process watches before it ends,
    /// whether or not its window has ended. One that still fails is
    /// reported in its session and stays pending for the next front.
    fn shutdown(&self) {
        let deadline = Instant::now() + UNRECORDED_WAIT;
        while self.unrecorded.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        let watched: Vec<(String, String)> = self
            .cancels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(pending, session)| (pending.clone(), session.clone()))
            .collect();
        for (pending, session) in watched {
            let deadline = Instant::now() + SHUTDOWN_WAIT;
            drop(
                self.lane(&session)
                    .wait_until(|state| state.working == 0 || Instant::now() >= deadline),
            );
            let mut failure = None;
            let mut attempt = 0;
            while attempt < SHUTDOWN_ATTEMPTS {
                match self.fire(&session, &pending, true) {
                    // Held by a front mid-attempt, this one's watcher
                    // included: wait for that attempt to end, within bound.
                    Ok(Fire::Deferred) if Instant::now() < deadline => thread::sleep(POLL),
                    Ok(Fire::Failed(error)) | Err(error) => {
                        attempt += 1;
                        failure = Some(error);
                        thread::sleep(CANCEL_RETRY * attempt);
                    }
                    Ok(_) => {
                        failure = None;
                        break;
                    }
                }
            }
            if let Some(error) = failure {
                Updates::new(self.output.clone(), &session).send(&Update::AgentMessage(
                    subprocess::redact(&format!(
                        "Stop could not cancel the run: {error:#}. The cancel stays pending, and the next message in this conversation carries it out."
                    )),
                ));
            }
        }
    }

    fn new_id(&self) -> String {
        format!(
            "acp-{}-{}-{}",
            Utc::now().format("%Y%m%dT%H%M%S%3fZ"),
            std::process::id(),
            self.next_id.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn catalog(&self) -> Result<Catalog, RpcError> {
        self.config.catalog.load().map_err(|error| {
            RpcError::internal(subprocess::redact(&format!(
                "the route catalog is unavailable: {error:#}"
            )))
        })
    }

    fn new_session(&self, params: &Value) -> Result<Value, RpcError> {
        let cwd = string_param(params, "cwd")?;
        if !Path::new(cwd).is_absolute() {
            return Err(RpcError::invalid_params("cwd must be an absolute path"));
        }
        let catalog = self.catalog()?;
        let id = self.new_id();
        let options = catalog.config_options(None, false);
        self.sessions().insert(
            id.clone(),
            Session {
                cwd: PathBuf::from(cwd),
                selection: None,
                tools: false,
                catalog,
                thread: self.config.t3_thread.clone(),
            },
        );
        Ok(json!({"sessionId": id, "configOptions": options}))
    }

    fn set_config_option(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let option = string_param(params, "configId")?;
        let value = string_param(params, "value")?;
        if option == super::catalog::TOOLS_OPTION {
            return self.set_tools(id, value);
        }
        if option != "model" {
            return Err(RpcError::invalid_params(format!(
                "unknown config option {option}"
            )));
        }
        let offered = self
            .sessions()
            .get(id)
            .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?
            .catalog
            .contains(value);
        // A route the session's list lacks is looked up in routing's list
        // before it is refused: the list may be older than the route.
        let refreshed = (!offered)
            .then(|| self.config.catalog.fetch_for(value))
            .flatten();
        let (options, thread) = {
            let mut sessions = self.sessions();
            let session = sessions
                .get_mut(id)
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
            if let Some(catalog) = refreshed {
                session.catalog = catalog;
            }
            if !session.catalog.contains(value) {
                return Err(RpcError::invalid_params(format!(
                    "{value} is not a route this front offers: the route list came from {}",
                    session.catalog.source()
                )));
            }
            (
                session.catalog.config_options(Some(value), session.tools),
                session.thread.clone(),
            )
        };
        if let Some(refusal) = self.reroute_selection(id, thread.as_deref(), value) {
            Updates::new(self.output.clone(), id)
                .send(&Update::AgentMessage(subprocess::redact(&refusal)));
            let sessions = self.sessions();
            let session = sessions
                .get(id)
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
            return Ok(
                json!({"configOptions": session.catalog.config_options(session.selection.as_deref(), session.tools)}),
            );
        }
        if let Some(session) = self.sessions().get_mut(id) {
            session.selection = Some(value.to_owned());
        }
        self.persist_selection(id, thread.as_deref(), value)
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        Ok(json!({"configOptions": options}))
    }

    /// Carry a route selection to the session's run: a live run is rerouted
    /// through the seam, and the way it was applied is said in the thread; an
    /// ended run takes it at its next resume. Answers why the selection is
    /// refused, leaving the run and the selection as they were.
    fn reroute_selection(&self, id: &str, thread: Option<&str>, value: &str) -> Option<String> {
        let store = self.store().ok()?;
        let record = store.read(id).ok().flatten()?;
        // A client re-sends the selection it shows before its prompts; only
        // a changed selection changes the run.
        if record.route.as_deref() == Some(value) {
            return None;
        }
        let last = record.handles.last()?.clone();
        let root = self.config.state_root.as_ref().ok()?;
        let runs = crate::RunStore::new(root);
        let paths = match crate::reroute::resolve(&runs, &last) {
            Ok(resolved) => resolved.paths,
            Err(error) => return Some(format!("The route was not changed: {error:#}")),
        };
        let Ok(meta) = paths.read_meta() else {
            return None;
        };
        let route = RouteId::parse(value)?;
        let handle = paths.handle.clone();
        let profile = meta.route.base_profile.clone().unwrap_or_else(|| {
            meta.route
                .profile
                .split(':')
                .next()
                .unwrap_or("")
                .to_owned()
        });
        if route.backend != meta.backend {
            return Some(format!(
                "The route was not changed: run {handle} runs on {}, and {value} runs on {}, which cannot continue its session. Start a new conversation to run on {}.",
                meta.backend, route.backend, route.backend
            ));
        }
        if route.profile != profile {
            return Some(format!(
                "The route was not changed: run {handle} runs the {profile} profile, and {value} is a route of {}. A run keeps its profile; start a new conversation for another.",
                route.profile
            ));
        }
        if paths.read_exit().ok().flatten().is_some() && !crate::reroute::ended_into_another(&paths)
        {
            return None;
        }
        let unchanged = self.sessions().get(id).is_some_and(|session| {
            session.catalog.routes.iter().any(|listed| {
                listed.id().to_string() == value
                    && listed.model == meta.route.model
                    && listed.effort == meta.route.effort
                    && listed.provider == meta.route.provider
            })
        });
        if unchanged {
            return None;
        }
        let attempt = format!("acp-reroute-{id}-{}", unique_suffix());
        match self.config.runs.reroute(&handle, &route, &attempt) {
            Ok(rerouted) => {
                let text = if rerouted.run == handle {
                    format!("Run {handle} now runs {value}: its backend took the route on the running session, and the run keeps its turn.\n\n")
                } else {
                    if let Err(error) = self.bind_forwarded(id, thread, &rerouted.run) {
                        subprocess::diagnostic(&format!(
                            "bind the rerouted run {} to session {id}: {error:#}",
                            rerouted.run
                        ));
                    }
                    format!("Run {handle} now runs {value}: its backend cannot change route mid-turn, so the turn was interrupted and its session resumed as run {}, which this conversation follows.\n\n", rerouted.run)
                };
                Updates::new(self.output.clone(), id).send(&Update::AgentMessage(text));
                None
            }
            Err(error) => Some(format!("The route was not changed: {error:#}")),
        }
    }

    /// Record that session `id` fronts `handle`, the run a reroute
    /// continued its run in.
    fn bind_forwarded(&self, id: &str, thread: Option<&str>, handle: &str) -> anyhow::Result<()> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let lock = store.lock(Scope::of(thread, id))?;
        let Some(mut record) = store.read(id)? else {
            return Ok(());
        };
        if record.add_handle(handle) {
            record.updated_at = Utc::now();
            store.write(&lock, &record)?;
        }
        Self::forward(&store, &lock, &record, handle)
    }

    /// Record `value` as the route of session `id` when it is recorded.
    /// Switch the session's tool detail on or off, recording it on the
    /// session's record when the session is recorded. It applies from the
    /// session's next turn or load.
    fn set_tools(&self, id: &str, value: &str) -> Result<Value, RpcError> {
        let tools = match value {
            "on" => true,
            "off" => false,
            other => {
                return Err(RpcError::invalid_params(format!(
                    "{other} is not a tools value: on or off"
                )))
            }
        };
        let (options, thread) = {
            let mut sessions = self.sessions();
            let session = sessions
                .get_mut(id)
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
            session.tools = tools;
            (
                session
                    .catalog
                    .config_options(session.selection.as_deref(), tools),
                session.thread.clone(),
            )
        };
        if let Ok(store) = self.store() {
            let persisted = (|| -> anyhow::Result<()> {
                let lock = store.lock(Scope::of(thread.as_deref(), id))?;
                if let Some(mut record) = store.read(id)? {
                    record.tools = tools;
                    record.updated_at = Utc::now();
                    store.write(&lock, &record)?;
                }
                Ok(())
            })();
            persisted.map_err(|error| RpcError::internal(format!("{error:#}")))?;
        }
        Ok(json!({"configOptions": options}))
    }

    fn persist_selection(&self, id: &str, thread: Option<&str>, value: &str) -> anyhow::Result<()> {
        let Ok(store) = self.store() else {
            return Ok(());
        };
        let lock = store.lock(Scope::of(thread, id))?;
        if let Some(mut record) = store.read(id)? {
            record.route = Some(value.to_owned());
            record.updated_at = Utc::now();
            store.write(&lock, &record)?;
        }
        Ok(())
    }

    /// The sessions recorded for the cwd, then the retained runs in it that
    /// no session fronts, each as a session whose id names its handle;
    /// newest first.
    fn list(&self, params: &Value) -> Result<Value, RpcError> {
        let cwd = params.get("cwd").and_then(Value::as_str).map(Path::new);
        let records = self
            .store()?
            .list()
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        let fronted: HashSet<&str> = records
            .iter()
            .flat_map(|record| record.handles.iter().map(String::as_str))
            .collect();
        let mut sessions: Vec<(chrono::DateTime<Utc>, Value)> = records
            .iter()
            .filter(|record| cwd.is_none_or(|cwd| record.cwd == cwd))
            .map(|record| {
                let entry = json!({"sessionId": record.session, "cwd": record.cwd,
                                   "title": record.title,
                                   "updatedAt": record.updated_at.to_rfc3339()});
                (record.updated_at, entry)
            })
            .collect();
        if let Ok(root) = &self.config.state_root {
            let runs = crate::RunStore::new(root);
            for paths in runs.list_paths().unwrap_or_default() {
                if fronted.contains(paths.handle.as_str()) {
                    continue;
                }
                let Ok(meta) = paths.read_meta() else {
                    continue;
                };
                if cwd.is_some_and(|cwd| meta.repo != cwd && meta.cwd != cwd) {
                    continue;
                }
                let updated = paths
                    .read_exit()
                    .ok()
                    .flatten()
                    .map_or(meta.start_timestamp, |exit| exit.end_timestamp);
                let title = std::fs::read_to_string(&paths.brief)
                    .ok()
                    .and_then(|brief| title(&brief))
                    .unwrap_or_else(|| paths.handle.clone());
                sessions.push((
                    updated,
                    json!({"sessionId": format!("{RUN_SESSION_PREFIX}{}", paths.handle),
                           "cwd": meta.repo, "title": title,
                           "updatedAt": updated.to_rfc3339()}),
                ));
            }
        }
        sessions.sort_by_key(|(updated, _)| std::cmp::Reverse(*updated));
        Ok(json!({"sessions": sessions.into_iter().map(|(_, entry)| entry).collect::<Vec<_>>()}))
    }

    /// The record of `id` when it names a retained run no session fronts,
    /// created to front that run.
    fn front_run(
        &self,
        store: &SessionStore,
        id: &str,
        catalog: &Catalog,
    ) -> Result<Option<SessionRecord>, RpcError> {
        let Some(handle) = id.strip_prefix(RUN_SESSION_PREFIX) else {
            return Ok(None);
        };
        let internal = |error: anyhow::Error| RpcError::internal(format!("{error:#}"));
        let Ok(root) = &self.config.state_root else {
            return Ok(None);
        };
        let runs = crate::RunStore::new(root);
        if crate::store::validate_handle(handle).is_err() || !runs.has_handle(handle) {
            return Ok(None);
        }
        let paths = runs.paths(handle).map_err(internal)?;
        let meta = paths.read_meta().map_err(internal)?;
        let thread = self.config.t3_thread.clone();
        let lock = store
            .lock(Scope::of(thread.as_deref(), id))
            .map_err(internal)?;
        if let Some(record) = store.read(id).map_err(internal)? {
            return Ok(Some(record));
        }
        let route = format!("{}/{}", meta.backend, meta.route.profile);
        let route = catalog.contains(&route).then_some(route);
        let mut record = SessionRecord::new(id, &meta.repo, route, thread.clone());
        record.add_handle(handle);
        record.title = std::fs::read_to_string(&paths.brief)
            .ok()
            .and_then(|brief| title(&brief));
        store.write(&lock, &record).map_err(internal)?;
        if let Some(thread) = &thread {
            store.set_index(&lock, thread, id).map_err(internal)?;
        }
        Ok(Some(record))
    }

    fn load(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let store = self.store()?;
        let mut catalog = self.catalog()?;
        let record = match store.read(id).ok().flatten() {
            Some(record) => record,
            None => self
                .front_run(&store, id, &catalog)?
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?,
        };
        // A recorded route the cached list lacks is looked up in routing's
        // list, so the session is answered with the list that has it.
        if let Some(route) = record
            .route
            .as_deref()
            .filter(|route| !catalog.contains(route))
        {
            if let Some(refreshed) = self.config.catalog.fetch_for(route) {
                catalog = refreshed;
            }
        }
        let options = catalog.config_options(record.route.as_deref(), record.tools);
        self.sessions().insert(
            id.to_owned(),
            Session {
                cwd: record.cwd.clone(),
                selection: record.route.clone(),
                tools: record.tools,
                catalog,
                thread: record.t3_thread.clone(),
            },
        );
        self.config
            .runs
            .replay(&record, &Updates::new(self.output.clone(), id))
            .map_err(|error| RpcError::internal(subprocess::redact(&format!("{error:#}"))))?;
        Ok(json!({"configOptions": options}))
    }

    /// Register a prompt as its session's running turn, before any of its
    /// work starts, so a cancel read right after it finds it.
    #[allow(clippy::type_complexity)]
    fn begin_prompt(
        &self,
        request: &Value,
        params: &Value,
    ) -> Result<(String, Arc<Lane>, Arc<Cancel>, Arc<AtomicBool>), RpcError> {
        let id = string_param(params, "sessionId")?;
        if !self.sessions().contains_key(id) {
            return Err(RpcError::not_found(format!("unknown session {id}")));
        }
        let lane = self.lane(id);
        let mut state = lane.state();
        if state.prompt.is_some() {
            return Err(RpcError::new(
                INVALID_REQUEST,
                "a prompt is already running on this session",
            ));
        }
        let cancel = Arc::new(Cancel::default());
        let answered = Arc::new(AtomicBool::new(false));
        state.prompt = Some(Running {
            id: request.clone(),
            cancel: Arc::clone(&cancel),
            answered: Arc::clone(&answered),
        });
        drop(state);
        lane.changed.notify_all();
        Ok((id.to_owned(), lane, cancel, answered))
    }

    fn end_prompt(&self, lane: &Lane, cancel: &Arc<Cancel>) {
        let mut state = lane.state();
        state.working -= 1;
        if state
            .prompt
            .as_ref()
            .is_some_and(|running| Arc::ptr_eq(&running.cancel, cancel))
        {
            state.prompt = None;
        }
        drop(state);
        lane.changed.notify_all();
    }

    fn prompt(
        &self,
        id: &str,
        params: &Value,
        cancel: &Cancel,
        read_at: DateTime<Utc>,
    ) -> Result<Value, RpcError> {
        let blocks = params
            .get("prompt")
            .and_then(Value::as_array)
            .ok_or_else(|| RpcError::invalid_params("prompt must be an array of content blocks"))?;
        let (cwd, thread) = {
            let sessions = self.sessions();
            let session = sessions
                .get(id)
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
            (session.cwd.clone(), session.thread.clone())
        };
        let ended = match prompt::task_text(blocks) {
            Ok(task) => self.turn(id, &cwd, thread, &task, cancel, read_at),
            Err(refusal) => Err(Ended::Refused(refusal)),
        };
        let stop = match ended {
            Ok(stop) => stop,
            Err(Ended::Refused(text)) => {
                Updates::new(self.output.clone(), id).send(&Update::AgentMessage(text));
                StopReason::EndTurn
            }
            Err(Ended::Cancelled) => StopReason::Cancelled,
            Err(Ended::Fault(error)) => return Err(error),
        };
        Ok(json!({"stopReason": stop.as_str()}))
    }

    /// Decide, under the session's update lock, whether the prompt is input
    /// to a run the session has or adopts, must wait for another process's
    /// reserved launch, or may start its own; prepare and reserve the last
    /// before the seam is entered.
    #[allow(clippy::too_many_arguments)]
    fn turn(
        &self,
        id: &str,
        cwd: &Path,
        thread: Option<String>,
        task: &Task,
        cancel: &Cancel,
        read_at: DateTime<Utc>,
    ) -> Result<StopReason, Ended> {
        let store = self.store().map_err(Ended::Fault)?;
        let scope = Scope::of(thread.as_deref(), id);
        let wait_until = Instant::now() + LAUNCH_WAIT;
        let mut prepared: Option<Prepared> = None;
        let mut tried = HashSet::new();
        let mut generation = 0;
        loop {
            let lock = store.lock(scope).map_err(fault)?;
            // Checked under the lock a cancel is recorded under, so a cancel
            // either stops the turn here or finds what it reserves.
            if cancel.is_cancelled() {
                return Err(Ended::Cancelled);
            }
            let mut decision = self
                .decide(&store, &lock, id, cwd, thread.as_deref())
                .map_err(fault)?;
            if let Decision::Run(record) = &decision {
                let root = self
                    .config
                    .state_root
                    .as_ref()
                    .map_err(|error| fault(anyhow::anyhow!(error.clone())))?;
                if super::projection::owns_notice(root, thread.as_deref(), &task.text) {
                    if let Some(message) = Self::chain(&store, record)
                        .map_err(fault)?
                        .iter()
                        .rev()
                        .find_map(|member| member.final_message.clone())
                    {
                        Updates::new(self.output.clone(), id).send(&Update::AgentMessage(message));
                    }
                    return Ok(StopReason::EndTurn);
                }
            }
            let mut steer = None;
            let mut later = None;
            if let Decision::Run(record) = &decision {
                let work = self.later_work(&store, record, task)?;
                let input = matches!(work, Work::Input { .. });
                later = Some(work);
                match self
                    .gate(&store, &lock, record, input, read_at, &tried)
                    .map_err(fault)?
                {
                    Gate::Wait => decision = Decision::Wait,
                    Gate::Due { session, pending } => {
                        drop(lock);
                        match self.fire(&session, &pending, false) {
                            Ok(Fire::Settled | Fire::NotDue(_)) => {}
                            Ok(Fire::Deferred) => {
                                if Instant::now() >= wait_until {
                                    return Err(Ended::Refused(BUSY.to_owned()));
                                }
                                if cancel.wait(POLL) {
                                    return Err(Ended::Cancelled);
                                }
                            }
                            Ok(Fire::Failed(error)) | Err(error) => {
                                subprocess::diagnostic(&format!(
                                    "cancel the run of session {session}: {error:#}"
                                ));
                                tried.insert(pending.clone());
                                self.watch_cancel(&session, &pending);
                            }
                        }
                        continue;
                    }
                    Gate::Proceed(claim) => steer = claim,
                }
            }
            match decision {
                Decision::Run(record) => {
                    let generation = Self::generation(&store, &record).map_err(fault)?;
                    drop(lock);
                    let work = later.ok_or_else(|| {
                        Ended::Fault(RpcError::internal("a run's prompt has no work"))
                    })?;
                    return self.enter(scope, *record, work, None, steer, cancel, generation);
                }
                Decision::Wait => {
                    drop(lock);
                    if Instant::now() >= wait_until {
                        return Err(Ended::Refused(BUSY.to_owned()));
                    }
                    if cancel.wait(POLL) {
                        return Err(Ended::Cancelled);
                    }
                }
                Decision::Free => match prepared.take() {
                    None => {
                        generation = Self::generation_of(&store, id).map_err(fault)?;
                        drop(lock);
                        prepared = Some(self.prepare(
                            &store,
                            id,
                            cwd,
                            self.selection(id),
                            thread.as_deref(),
                            task,
                            cancel,
                        )?);
                    }
                    Some(Prepared::Swarm(swarm)) => {
                        if Self::generation_of(&store, id).map_err(fault)? != generation {
                            return Err(Ended::Refused(STOPPED.to_owned()));
                        }
                        store.write_task(id, &task.text).map_err(fault)?;
                        let mut record = store.read(id).map_err(fault)?.unwrap_or_else(|| {
                            self.new_record(id, cwd, self.selection(id), thread.clone())
                        });
                        record.swarm = Some(swarm.clone());
                        record.title = Some(format!("swarm {swarm}"));
                        store.write(&lock, &record).map_err(fault)?;
                        if let Some(thread) = &thread {
                            store.set_index(&lock, thread, id).map_err(fault)?;
                        }
                        drop(lock);
                        return self.enter(
                            scope,
                            record,
                            Work::Swarm { id: swarm },
                            None,
                            None,
                            cancel,
                            generation,
                        );
                    }
                    Some(Prepared::Attach(handle)) => {
                        store.write_task(id, &task.text).map_err(fault)?;
                        let mut record = store.read(id).map_err(fault)?.unwrap_or_else(|| {
                            self.new_record(id, cwd, self.selection(id), thread.clone())
                        });
                        record.add_handle(&handle);
                        record.title = Some(format!("run {handle}"));
                        record.updated_at = Utc::now();
                        store.write(&lock, &record).map_err(fault)?;
                        if let Some(thread) = &thread {
                            store.set_index(&lock, thread, id).map_err(fault)?;
                        }
                        drop(lock);
                        return self.enter(
                            scope,
                            record,
                            Work::Attach { handle },
                            None,
                            None,
                            cancel,
                            generation,
                        );
                    }
                    Some(Prepared::Launch { route, plan, title }) => {
                        if Self::generation_of(&store, id).map_err(fault)? != generation {
                            return Err(Ended::Refused(STOPPED.to_owned()));
                        }
                        let Some(claim) = store.claim_launch(id).map_err(fault)? else {
                            drop(lock);
                            prepared = Some(Prepared::Launch { route, plan, title });
                            if cancel.wait(POLL) {
                                return Err(Ended::Cancelled);
                            }
                            continue;
                        };
                        store.write_brief(id, &plan.brief).map_err(fault)?;
                        store.write_task(id, &task.text).map_err(fault)?;
                        let mut record = store
                            .read(id)
                            .map_err(fault)?
                            .unwrap_or_else(|| self.new_record(id, cwd, None, thread.clone()));
                        record.route = Some(route);
                        record.launch = Some(LaunchIntent {
                            label: plan.label.clone(),
                            reserved_at: Utc::now(),
                        });
                        record.title = title;
                        record.updated_at = Utc::now();
                        store.write(&lock, &record).map_err(fault)?;
                        if let Some(thread) = &thread {
                            store.set_index(&lock, thread, id).map_err(fault)?;
                        }
                        drop(lock);
                        return self.enter(
                            scope,
                            record,
                            Work::Launch(plan),
                            Some(claim),
                            None,
                            cancel,
                            generation,
                        );
                    }
                },
            }
        }
    }

    fn decide(
        &self,
        store: &SessionStore,
        lock: &StoreLock,
        id: &str,
        cwd: &Path,
        thread: Option<&str>,
    ) -> anyhow::Result<Decision> {
        if let Some(own) = store.read(id)? {
            if Self::settle_chain(store, lock, &own)? {
                return Ok(Decision::Wait);
            }
            let own = store
                .read(id)?
                .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
            if own.has_run() {
                return Ok(Decision::Run(Box::new(own)));
            }
        }
        let Some(thread) = thread else {
            return Ok(Decision::Free);
        };
        let Some(indexed) = store.indexed(thread)?.filter(|indexed| indexed != id) else {
            return Ok(Decision::Free);
        };
        let Some(prior) = store.read(&indexed)? else {
            return Ok(Decision::Free);
        };
        if Self::settle_chain(store, lock, &prior)? {
            return Ok(Decision::Wait);
        }
        let Some(mut prior) = store.read(&indexed)?.filter(SessionRecord::has_run) else {
            return Ok(Decision::Free);
        };
        let mut record = store
            .read(id)?
            .unwrap_or_else(|| self.new_record(id, cwd, self.selection(id), None));
        record.route = prior.route.clone().or(record.route);
        record.t3_thread = Some(thread.to_owned());
        record.handles = prior.handles.clone();
        record.swarm = prior.swarm.clone();
        record.final_message = prior.final_message.clone();
        record.adopted_from = Some(prior.session.clone());
        record.title = prior.title.clone();
        record.updated_at = Utc::now();
        store.write(lock, &record)?;
        store.copy_position(&prior.session, id)?;
        prior.adopted_by = Some(id.to_owned());
        prior.updated_at = Utc::now();
        store.write(lock, &prior)?;
        store.set_index(lock, thread, id)?;
        Ok(Decision::Run(Box::new(record)))
    }

    /// The sessions on `record`'s adoption chain, oldest first.
    fn chain(store: &SessionStore, record: &SessionRecord) -> anyhow::Result<Vec<SessionRecord>> {
        let mut seen = HashSet::from([record.session.clone()]);
        let mut older = Vec::new();
        let mut next = record.adopted_from.clone();
        while let Some(session) = next.take() {
            if !seen.insert(session.clone()) {
                break;
            }
            let Some(found) = store.read(&session)? else {
                break;
            };
            next = found.adopted_from.clone();
            older.push(found);
        }
        older.reverse();
        older.push(record.clone());
        let mut next = record.adopted_by.clone();
        while let Some(session) = next.take() {
            if !seen.insert(session.clone()) {
                break;
            }
            let Some(found) = store.read(&session)? else {
                break;
            };
            next = found.adopted_by.clone();
            older.push(found);
        }
        Ok(older)
    }

    /// Settle every reservation on `record`'s adoption chain, and answer
    /// whether one is still live.
    fn settle_chain(
        store: &SessionStore,
        lock: &StoreLock,
        record: &SessionRecord,
    ) -> anyhow::Result<bool> {
        for member in Self::chain(store, record)? {
            if member.launch.is_some() && Self::settle(store, lock, member)? == Settled::Live {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Settle `record`'s reservation: live while its launch lock is held;
    /// otherwise bound to the run carrying its label, or cleared.
    fn settle(
        store: &SessionStore,
        lock: &StoreLock,
        mut record: SessionRecord,
    ) -> anyhow::Result<Settled> {
        let Some(intent) = record.launch.take() else {
            return Ok(Settled::Abandoned);
        };
        if store.launch_is_live(&record.session)? {
            return Ok(Settled::Live);
        }
        let handle = store.find_labelled_run(&intent.label)?;
        if let Some(handle) = &handle {
            record.add_handle(handle);
        }
        record.updated_at = Utc::now();
        store.write(lock, &record)?;
        let Some(handle) = handle else {
            return Ok(Settled::Abandoned);
        };
        Self::forward(store, lock, &record, &handle)?;
        Ok(Settled::Bound)
    }

    /// Reserve, for session `id`, a launch under `label` continuing its run
    /// `parent`: stopped when the conversation's stop generation is no
    /// longer `generation`, the one its turn started under; busy while a
    /// reservation on its chain is live; moved when the chain's latest run is
    /// no longer `parent`.
    #[allow(clippy::too_many_arguments)]
    fn reserve(
        &self,
        id: &str,
        scope: Scope,
        label: &str,
        parent: &str,
        claim: &Mutex<Option<LaunchLock>>,
        generation: u64,
    ) -> anyhow::Result<Reservation> {
        claim
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let lock = store.lock(scope)?;
        let record = store
            .read(id)?
            .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
        if Self::generation(&store, &record)? != generation {
            return Ok(Reservation::Stopped);
        }
        if Self::settle_chain(&store, &lock, &record)? {
            return Ok(Reservation::Busy);
        }
        let chain = Self::chain(&store, &store.read(id)?.unwrap_or(record))?;
        let latest = chain
            .last()
            .and_then(|newest| newest.handles.last())
            .cloned();
        if let Some(latest) = latest.filter(|latest| latest != parent) {
            return Ok(Reservation::Moved(latest));
        }
        let Some(held) = store.claim_launch(id)? else {
            return Ok(Reservation::Busy);
        };
        let mut record = store
            .read(id)?
            .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
        record.launch = Some(LaunchIntent {
            label: label.to_owned(),
            reserved_at: Utc::now(),
        });
        record.updated_at = Utc::now();
        store.write(&lock, &record)?;
        *claim
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(held);
        Ok(Reservation::Held)
    }

    /// Bind `handle` to every session that adopted `record`, in turn.
    fn forward(
        store: &SessionStore,
        lock: &StoreLock,
        record: &SessionRecord,
        handle: &str,
    ) -> anyhow::Result<()> {
        let mut seen = HashSet::from([record.session.clone()]);
        let mut next = record.adopted_by.clone();
        while let Some(session) = next.take() {
            if !seen.insert(session.clone()) {
                break;
            }
            let Some(mut adopter) = store.read(&session)? else {
                break;
            };
            if adopter.add_handle(handle) {
                store.write(lock, &adopter)?;
            }
            next = adopter.adopted_by.clone();
        }
        Ok(())
    }

    /// Record that session `id` fronts the run `handle`, ending its launch
    /// reservation.
    fn bind(
        &self,
        id: &str,
        scope: Scope,
        handle: &str,
        claim: &Mutex<Option<LaunchLock>>,
    ) -> anyhow::Result<()> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let lock = store.lock(scope)?;
        let mut record = store
            .read(id)?
            .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
        record.add_handle(handle);
        record.launch = None;
        store.write(&lock, &record)?;
        Self::forward(&store, &lock, &record, handle)?;
        drop(lock);
        claim
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        Ok(())
    }

    /// Hand `work` to the seam. `generation` is the conversation's stop
    /// generation when the turn started; a reservation the turn makes
    /// starts nothing once a Stop has moved it.
    #[allow(clippy::too_many_arguments)]
    fn enter(
        &self,
        scope: Scope,
        record: SessionRecord,
        work: Work,
        claim: Option<LaunchLock>,
        steer: Option<SteerClaim>,
        cancel: &Cancel,
        generation: u64,
    ) -> Result<StopReason, Ended> {
        let mut record = record;
        record.tools = self.tools(&record.session).unwrap_or(record.tools);
        let claim = Mutex::new(claim);
        let steer = Mutex::new(steer);
        let session = record.session.clone();
        let take_steer = || {
            steer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
        };
        let turn = Turn::new(
            Updates::new(self.output.clone(), &session),
            cancel,
            Hooks {
                bind: Box::new(|handle| self.bind(&session, scope, handle, &claim)),
                reserve: Box::new(|label, parent| {
                    self.reserve(&session, scope, label, parent, &claim, generation)
                }),
                launch_lock: Box::new(|| {
                    claim
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .as_ref()
                        .map(LaunchLock::descriptor)
                }),
                delivered: Box::new(|| match take_steer() {
                    Some(held) => self.end_steer(scope, held, true),
                    None => Ok(()),
                }),
            },
        );
        let stop = self.config.runs.turn(&record, work, &turn);
        if let Some(message) = turn.final_message() {
            let saved = (|| -> anyhow::Result<()> {
                let store = self
                    .store()
                    .map_err(|error| anyhow::anyhow!(error.message))?;
                let lock = store.lock(scope)?;
                if let Some(current) = store.read(&session)? {
                    for mut member in Self::chain(&store, &current)? {
                        if member.handles.last() == current.handles.last()
                            && member.swarm == current.swarm
                        {
                            member.final_message = Some(message.clone());
                            store.write(&lock, &member)?;
                        }
                    }
                }
                Ok(())
            })();
            if let Err(error) = saved {
                subprocess::diagnostic(&format!("retain the run's final message: {error:#}"));
            }
        }
        if let Some(held) = take_steer() {
            if let Err(error) = self.end_steer(scope, held, false) {
                subprocess::diagnostic(&format!(
                    "hand back the pending cancel of session {session}: {error:#}"
                ));
            }
        }
        stop.map_err(|error| Ended::Refused(subprocess::redact(&format!("{error:#}"))))
    }

    /// Refuse `handle` unless a run in the store has it.
    fn known_run(&self, handle: &str) -> Result<(), Ended> {
        let root =
            self.config.state_root.as_ref().map_err(|error| {
                Ended::Fault(RpcError::internal(format!("no run store: {error}")))
            })?;
        if !crate::RunStore::new(root).has_handle(handle) {
            return Err(Ended::Refused(format!("no run has the handle {handle}")));
        }
        Ok(())
    }

    /// The work of a prompt on a session that already has a run. A plain
    /// prompt is input to the run. A prompt in the client's first-prompt
    /// framing is the client resending the conversation when its whole task,
    /// directive line included and nothing stripped, equals the first task
    /// recorded on the chain; otherwise it is input too, its preamble kept,
    /// unless it carries a directive: `handle` fronts that run, and `run` or
    /// `swarm` is refused on a run conversation. A swarm conversation
    /// reattaches to its retained feed.
    fn later_work(
        &self,
        store: &SessionStore,
        record: &SessionRecord,
        task: &Task,
    ) -> Result<Work, Ended> {
        if let Some(id) = &record.swarm {
            return Ok(Work::Swarm { id: id.clone() });
        }
        if !task.framed {
            return Ok(Work::Input {
                text: task.text.clone(),
            });
        }
        let first = Self::chain(store, record)
            .map_err(fault)?
            .iter()
            .find_map(|member| store.read_task(&member.session).ok().flatten());
        if first.is_some_and(|first| first.trim() == task.text.trim()) {
            return Ok(Work::Adopt);
        }
        let parsed = prompt::parse_task(task).map_err(Ended::Refused)?;
        match parsed.directive {
            None => Ok(Work::Input { text: parsed.brief }),
            Some(Directive::Handle(handle)) => {
                self.known_run(&handle)?;
                Ok(Work::Attach { handle })
            }
            Some(Directive::Run(_)) => Err(Ended::Refused(
                "agent-delegate: run starts a run only in a conversation's first prompt, and this conversation already has one; start a new thread to start another run."
                    .to_owned(),
            )),
            Some(Directive::Swarm(_)) => Err(Ended::Refused(
                "Start a new thread to front a swarm.".into()
            )),
        }
    }

    /// Read a first prompt's directive and plan its work, without recording
    /// anything.
    #[allow(clippy::too_many_arguments)]
    fn prepare(
        &self,
        store: &SessionStore,
        id: &str,
        cwd: &Path,
        selection: Option<String>,
        thread: Option<&str>,
        task: &Task,
        cancel: &Cancel,
    ) -> Result<Prepared, Ended> {
        let parsed = prompt::parse_task(task).map_err(Ended::Refused)?;
        let flags = match parsed.directive {
            Some(Directive::Swarm(swarm)) => {
                let root = self
                    .config
                    .state_root
                    .as_ref()
                    .map_err(|error| fault(anyhow::anyhow!(error.clone())))?;
                let dir = crate::swarm::front_directory(root, &swarm)
                    .map_err(|error| Ended::Refused(format!("{error:#}")))?;
                crate::swarm::front_state(&dir)
                    .map_err(|error| Ended::Refused(format!("{error:#}")))?;
                return Ok(Prepared::Swarm(swarm));
            }
            Some(Directive::Handle(handle)) => {
                self.known_run(&handle)?;
                return Ok(Prepared::Attach(handle));
            }
            Some(Directive::Run(flags)) => flags,
            None => Vec::new(),
        };
        let Some(selected) = selection else {
            return Err(Ended::Refused(
                "No route is selected for this session: choose a model before sending the task."
                    .to_owned(),
            ));
        };
        let routing = self
            .config
            .catalog
            .routing()
            .map_err(|error| Ended::Refused(subprocess::redact(&format!("{error:#}"))))?;
        let unrouted = matches!(routing, Routing::Unrouted(_));
        if let Some(flag) = prompt::refused_flag(&flags, unrouted) {
            return Err(Ended::Refused(format!(
                "agent-delegate: run does not take {flag}: the route is chosen in the client's model selector, and the brief is the task text."
            )));
        }
        if let Some(flag) = prompt::front_flag(&flags) {
            return Err(Ended::Refused(format!(
                "agent-delegate: run does not take {flag} here: the front sets it on every launch."
            )));
        }
        let brief = parsed.brief;
        if brief.is_empty() {
            return Err(Ended::Refused("The task has no brief to run.".to_owned()));
        }
        let route = RouteId::parse(&selected).ok_or_else(|| {
            Ended::Fault(RpcError::internal(format!("unreadable route {selected}")))
        })?;
        let (flags, named) = prompt::take_label(&flags);
        let label = launch_label(named.as_deref()).map_err(Ended::Refused)?;
        // Unrouted, the launched run takes the named values as given and
        // nothing is resolved here.
        if !unrouted {
            let mut request = RouteRequest::new(&route.profile, &route.backend);
            request.variant = route.variant.clone();
            request.author = flag_value(&flags, "--author");
            request.allow_experimental = flags.iter().any(|flag| flag == "--allow-experimental");
            request.allow_cross_pool = flags.iter().any(|flag| flag == "--allow-cross-pool");
            let resolved = self.resolve(&request, cancel)?;
            self.config.catalog.refresh_unless(&resolved.route_version);
        }
        let brief_path = store.brief_path(id).map_err(fault)?;
        let receipt = store.receipt_path(id, &label).map_err(fault)?;
        let consumer = dispatch_consumer(thread, id);
        let mut args = prompt::run_arguments(&route, &label, &flags, &brief_path);
        if flag_value(&flags, "--repo").is_none() {
            args.extend(["--repo".to_owned(), cwd.display().to_string()]);
        }
        args.extend([
            "--consumer".to_owned(),
            consumer.to_string(),
            "--receipt".to_owned(),
            receipt.display().to_string(),
        ]);
        (self.config.validate)(&args).map_err(Ended::Refused)?;
        let title = title(&brief);
        let plan = LaunchPlan {
            args,
            brief,
            brief_path,
            label,
            cwd: cwd.to_owned(),
            consumer,
            t3_thread: thread.map(str::to_owned),
            receipt,
        };
        Ok(Prepared::Launch {
            route: selected,
            plan: Box::new(plan),
            title,
        })
    }

    /// Resolve `request` through routing, bounded by [`RESOLVE_DEADLINE`] and
    /// abandoned on cancel.
    fn resolve(&self, request: &RouteRequest, cancel: &Cancel) -> Result<Route, Ended> {
        let refused =
            |error: anyhow::Error| Ended::Refused(subprocess::redact(&format!("{error:#}")));
        check_resolution_request(request).map_err(refused)?;
        let args = route_command_args(request);
        match subprocess::run(
            &self.config.routing,
            &args,
            None,
            RESOLVE_DEADLINE,
            Some(cancel),
        ) {
            Ok(finished) => {
                interpret_resolution(request, finished.status, &finished.stdout, &finished.stderr)
                    .map_err(refused)
            }
            Err(Stopped::Cancelled) => Err(Ended::Cancelled),
            Err(Stopped::TimedOut(limit)) => Err(Ended::Refused(format!(
                "agent-routing resolve did not answer within {}s",
                limit.as_secs()
            ))),
            Err(Stopped::Failed(error)) => Err(refused(error)),
        }
    }
}

/// A suffix unique across every front and process: the time in nanoseconds
/// and 128 random bits, so ids made from it never repeat between fronts.
fn unique_suffix() -> String {
    let mut random = [0u8; 16];
    let mut filled = 0;
    while filled < random.len() {
        // SAFETY: getrandom(2) writes at most the given length into the
        // buffer's remaining bytes.
        let read = unsafe {
            libc::getrandom(
                random[filled..].as_mut_ptr().cast(),
                random.len() - filled,
                0,
            )
        };
        if read <= 0 {
            break;
        }
        filled += read as usize;
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    let random: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{nanos:x}-{random}")
}

/// A label unique to one launch: the directive's own label, or `acp`, with a
/// random suffix.
pub(super) fn launch_label(named: Option<&str>) -> Result<String, String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let prefix = match named {
        Some(label) => crate::store::sanitize_label(label).map_err(|error| format!("{error:#}"))?,
        None => "acp".to_owned(),
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    let seed = format!(
        "{}:{nanos}:{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let suffix: String = Sha256::digest(seed.as_bytes())
        .iter()
        .take(6)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("{prefix}-{suffix}"))
}

fn initialize() -> Value {
    json!({
        "protocolVersion": 1,
        "agentCapabilities": {
            "loadSession": true,
            "promptCapabilities": {"image": false, "audio": false, "embeddedContext": false},
            "mcpCapabilities": {"http": false, "sse": false},
            "sessionCapabilities": {"list": {}},
        },
        "authMethods": [],
        "agentInfo": {"name": env!("CARGO_PKG_NAME"), "version": env!("AGENT_DELEGATE_VERSION")},
    })
}

/// The value of `name` in `flags`, given as `name value` or `name=value`.
fn flag_value(flags: &[String], name: &str) -> Option<String> {
    flags.iter().enumerate().find_map(|(index, flag)| {
        if flag == name {
            flags.get(index + 1).cloned()
        } else {
            flag.strip_prefix(name)
                .and_then(|rest| rest.strip_prefix('='))
                .map(str::to_owned)
        }
    })
}

/// A session title: the brief's first line that is neither blank nor T3's
/// preamble, at most 80 characters.
fn title(brief: &str) -> Option<String> {
    let line = brief
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !prompt::is_preamble(line))?;
    Some(line.chars().take(80).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn flag_values_read_both_spellings() {
        let flags: Vec<String> = ["--author", "m#e", "--label=x"].map(String::from).to_vec();
        assert_eq!(flag_value(&flags, "--author").as_deref(), Some("m#e"));
        assert_eq!(flag_value(&flags, "--label").as_deref(), Some("x"));
        assert_eq!(flag_value(&flags, "--repo"), None);
    }

    #[test]
    fn a_title_skips_the_preamble() {
        assert_eq!(
            title("Act as the test sub-agent for this task.\n\nFix the parser.").as_deref(),
            Some("Fix the parser.")
        );
        assert_eq!(title("  \n"), None);
    }

    #[test]
    fn launch_labels_are_unique_and_keep_a_named_prefix() {
        let first = launch_label(None).unwrap();
        let second = launch_label(None).unwrap();
        assert_ne!(first, second);
        assert!(first.starts_with("acp-"));
        assert!(launch_label(Some("my label"))
            .unwrap()
            .starts_with("my-label-"));
        assert!(launch_label(Some("///")).is_err());
    }

    #[test]
    fn an_oversized_line_is_skipped_and_the_next_is_read() {
        let mut input = Cursor::new(b"0123456789\nabc\nlast".to_vec());
        assert!(matches!(read_line(&mut input, 5), Ok(Line::Oversized)));
        assert!(matches!(read_line(&mut input, 5), Ok(Line::Message(line)) if line == b"abc"));
        assert!(matches!(read_line(&mut input, 5), Ok(Line::Message(line)) if line == b"last"));
        assert!(matches!(read_line(&mut input, 5), Ok(Line::End)));
    }
}
