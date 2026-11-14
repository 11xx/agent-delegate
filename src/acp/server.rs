//! The server loop and the session model.

use serde_json::{json, Value};
use std::collections::HashMap;
use std::ffi::OsString;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use chrono::Utc;

use super::catalog::{Catalog, CatalogSource, RouteId};
use super::prompt::{self, Directive};
use super::seam::{Cancel, LaunchPlan, Runs, Turn, Updates, Work};
use super::store::{SessionRecord, SessionStore};
use super::wire::{
    self, Incoming, Output, RpcError, StopReason, Update, INVALID_REQUEST, METHOD_NOT_FOUND,
};
use crate::events::Caller;
use crate::route::{resolve_route_from, RouteRequest};

/// Check a `run` argument list, from `run` on, with `run`'s own parser,
/// answering the parser's error.
pub type ValidateRun = fn(&[String]) -> Result<(), String>;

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
    /// The harness session this process runs in, if any.
    pub caller: Option<Caller>,
}

struct Session {
    cwd: PathBuf,
    selection: Option<String>,
    catalog: Catalog,
    record: Option<SessionRecord>,
    active: Option<Arc<Cancel>>,
}

/// How a prompt turn ends short of the seam.
enum Ended {
    /// Shown to the user as an agent message; the turn ends normally.
    Refused(String),
    /// Answered as a JSON-RPC error.
    Fault(RpcError),
}

fn fault(error: anyhow::Error) -> Ended {
    Ended::Fault(RpcError::internal(format!("{error:#}")))
}

struct Front {
    config: Config,
    output: Output,
    sessions: Mutex<HashMap<String, Session>>,
    next_id: AtomicU64,
}

/// Serve ACP over `input` and `output` until `input` ends. A prompt runs on
/// its own thread, so other requests are answered while it lasts.
pub fn serve(input: impl BufRead, output: Output, config: Config) {
    let front = Arc::new(Front {
        config,
        output,
        sessions: Mutex::new(HashMap::new()),
        next_id: AtomicU64::new(1),
    });
    for line in input.lines() {
        let line = match line {
            Ok(line) => line,
            Err(error) => {
                eprintln!("agent-delegate acp: read from client failed: {error}");
                break;
            }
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
                let front = Arc::clone(self);
                thread::spawn(move || {
                    let answer = front.prompt(&params);
                    front.answer(&id, answer);
                });
                return;
            }
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("method not found: {method}"),
            )),
        };
        self.answer(&id, answer);
    }

    fn notification(&self, method: &str, params: &Value) {
        if method != "session/cancel" {
            return;
        }
        let Some(id) = params.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        if let Some(active) = self.sessions().get(id).and_then(|s| s.active.as_ref()) {
            active.cancel();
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
            RpcError::internal(format!("the route catalog is unavailable: {error:#}"))
        })
    }

    fn new_session(&self, params: &Value) -> Result<Value, RpcError> {
        let cwd = string_param(params, "cwd")?;
        if !Path::new(cwd).is_absolute() {
            return Err(RpcError::invalid_params("cwd must be an absolute path"));
        }
        let catalog = self.catalog()?;
        let id = self.new_id();
        let options = catalog.config_options(None);
        self.sessions().insert(
            id.clone(),
            Session {
                cwd: PathBuf::from(cwd),
                selection: None,
                catalog,
                record: None,
                active: None,
            },
        );
        Ok(json!({"sessionId": id, "configOptions": options}))
    }

    fn set_config_option(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let option = string_param(params, "configId")?;
        let value = string_param(params, "value")?;
        let mut sessions = self.sessions();
        let session = sessions
            .get_mut(id)
            .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
        if option != "model" {
            return Err(RpcError::invalid_params(format!(
                "unknown config option {option}"
            )));
        }
        if !session.catalog.contains(value) {
            return Err(RpcError::invalid_params(format!(
                "{value} is not a route this session offers"
            )));
        }
        session.selection = Some(value.to_owned());
        Ok(json!({"configOptions": session.catalog.config_options(Some(value))}))
    }

    fn list(&self, params: &Value) -> Result<Value, RpcError> {
        let cwd = params.get("cwd").and_then(Value::as_str).map(Path::new);
        let records = self
            .store()?
            .list()
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        let sessions: Vec<Value> = records
            .iter()
            .filter(|record| cwd.is_none_or(|cwd| record.cwd == cwd))
            .map(|record| {
                json!({"sessionId": record.session, "cwd": record.cwd, "title": record.title,
                       "updatedAt": record.updated_at.to_rfc3339()})
            })
            .collect();
        Ok(json!({"sessions": sessions}))
    }

    fn load(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let record = self
            .store()?
            .read(id)
            .ok()
            .flatten()
            .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
        let catalog = self.catalog()?;
        let options = catalog.config_options(record.route.as_deref());
        self.sessions().insert(
            id.to_owned(),
            Session {
                cwd: record.cwd.clone(),
                selection: record.route.clone(),
                catalog,
                record: Some(record.clone()),
                active: None,
            },
        );
        self.config
            .runs
            .replay(&record, &Updates::new(self.output.clone(), id))
            .map_err(|error| RpcError::internal(format!("{error:#}")))?;
        Ok(json!({"configOptions": options}))
    }

    fn prompt(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "sessionId")?;
        let blocks = params
            .get("prompt")
            .and_then(Value::as_array)
            .ok_or_else(|| RpcError::invalid_params("prompt must be an array of content blocks"))?;
        let cancel = Arc::new(Cancel::default());
        let (cwd, selection, record) = {
            let mut sessions = self.sessions();
            let session = sessions
                .get_mut(id)
                .ok_or_else(|| RpcError::not_found(format!("unknown session {id}")))?;
            if session.active.is_some() {
                return Err(RpcError::new(
                    INVALID_REQUEST,
                    "a prompt is already running on this session",
                ));
            }
            session.active = Some(Arc::clone(&cancel));
            (
                session.cwd.clone(),
                session.selection.clone(),
                session.record.clone(),
            )
        };
        let ended = self.turn(id, &cwd, selection, record, blocks, &cancel);
        if let Some(session) = self.sessions().get_mut(id) {
            session.active = None;
        }
        let stop = match ended {
            Ok(stop) => stop,
            Err(Ended::Refused(text)) => {
                Updates::new(self.output.clone(), id).send(&Update::AgentMessage(text));
                StopReason::EndTurn
            }
            Err(Ended::Fault(error)) => return Err(error),
        };
        Ok(json!({"stopReason": stop.as_str()}))
    }

    fn turn(
        &self,
        id: &str,
        cwd: &Path,
        selection: Option<String>,
        record: Option<SessionRecord>,
        blocks: &[Value],
        cancel: &Cancel,
    ) -> Result<StopReason, Ended> {
        let task = prompt::task_text(blocks);
        let (record, work) = match record.filter(SessionRecord::has_run) {
            Some(record) => (record, Work::Input { text: task }),
            None => self.first_prompt(id, cwd, selection, &task)?,
        };
        if let Some(session) = self.sessions().get_mut(id) {
            session.record = Some(record.clone());
        }
        let turn = Turn::new(
            Updates::new(self.output.clone(), id),
            cancel,
            Box::new(move |handle| self.bind(id, handle)),
        );
        self.config
            .runs
            .turn(&record, work, &turn)
            .map_err(|error| Ended::Refused(format!("{error:#}")))
    }

    /// Accept a session's first prompt: record the session and answer the
    /// work it asks for, or the refusal it earns.
    fn first_prompt(
        &self,
        id: &str,
        cwd: &Path,
        selection: Option<String>,
        task: &str,
    ) -> Result<(SessionRecord, Work), Ended> {
        let store = self.store().map_err(Ended::Fault)?;
        let thread = self.config.t3_thread.clone();
        if let Some(prior) = match &thread {
            Some(thread) => store.by_thread(thread).map_err(fault)?,
            None => None,
        }
        .filter(|prior| prior.session != id && prior.has_run())
        {
            let mut record = SessionRecord::new(id, cwd, prior.route.clone().or(selection), thread);
            record.handles = prior.handles.clone();
            record.adopted_from = Some(prior.session.clone());
            record.title = prior.title.clone();
            store.write(&record).map_err(fault)?;
            return Ok((
                record,
                Work::Input {
                    text: task.to_owned(),
                },
            ));
        }
        let parsed = prompt::parse_task(task).map_err(Ended::Refused)?;
        match parsed.directive {
            Some(Directive::Swarm(swarm)) => Err(Ended::Refused(format!(
                "agent-delegate: swarm {swarm}: fronting a swarm is not available in this build"
            ))),
            Some(Directive::Handle(handle)) => {
                let root = self.config.state_root.as_ref().map_err(|error| {
                    Ended::Fault(RpcError::internal(format!("no run store: {error}")))
                })?;
                if !crate::RunStore::new(root).has_handle(&handle) {
                    return Err(Ended::Refused(format!("no run has the handle {handle}")));
                }
                let mut record = SessionRecord::new(id, cwd, selection, thread);
                record.handles.push(handle.clone());
                record.title = Some(format!("run {handle}"));
                store.write(&record).map_err(fault)?;
                Ok((record, Work::Attach { handle }))
            }
            Some(Directive::Run(flags)) => {
                self.plan_launch(&store, id, cwd, selection, &flags, parsed.brief)
            }
            None => self.plan_launch(&store, id, cwd, selection, &[], parsed.brief),
        }
    }

    fn plan_launch(
        &self,
        store: &SessionStore,
        id: &str,
        cwd: &Path,
        selection: Option<String>,
        flags: &[String],
        brief: String,
    ) -> Result<(SessionRecord, Work), Ended> {
        let Some(selected) = selection else {
            return Err(Ended::Refused(
                "No route is selected for this session: choose a model before sending the task."
                    .to_owned(),
            ));
        };
        if let Some(flag) = prompt::refused_flag(flags) {
            return Err(Ended::Refused(format!(
                "agent-delegate: run does not take {flag}: the route is chosen in the client's model selector, and the brief is the task text."
            )));
        }
        if brief.is_empty() {
            return Err(Ended::Refused("The task has no brief to run.".to_owned()));
        }
        let route = RouteId::parse(&selected).ok_or_else(|| {
            Ended::Fault(RpcError::internal(format!("unreadable route {selected}")))
        })?;
        let mut request = RouteRequest::new(&route.profile, &route.backend);
        request.variant = route.variant.clone();
        request.author = flag_value(flags, "--author");
        request.allow_experimental = flags.iter().any(|flag| flag == "--allow-experimental");
        request.allow_cross_pool = flags.iter().any(|flag| flag == "--allow-cross-pool");
        let resolved = resolve_route_from(&self.config.routing, &request)
            .map_err(|error| Ended::Refused(format!("{error:#}")))?;
        if let Err(error) = self.config.catalog.refresh_unless(&resolved.route_version) {
            eprintln!("agent-delegate acp: route catalog not refreshed: {error:#}");
        }
        let brief_path = store.brief_path(id).map_err(fault)?;
        let args = prompt::run_arguments(&route, flags, &brief_path);
        (self.config.validate)(&args).map_err(Ended::Refused)?;
        store.write_brief(id, &brief).map_err(fault)?;
        let mut record = SessionRecord::new(id, cwd, Some(selected), self.config.t3_thread.clone());
        record.title = title(&brief);
        store.write(&record).map_err(fault)?;
        let plan = LaunchPlan {
            args,
            brief,
            brief_path,
            cwd: cwd.to_owned(),
            caller: self.config.caller.clone(),
            t3_thread: self.config.t3_thread.clone(),
        };
        Ok((record, Work::Launch(plan)))
    }

    /// Record that session `id` fronts the run `handle`.
    fn bind(&self, id: &str, handle: &str) -> anyhow::Result<()> {
        let store = self
            .store()
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let mut sessions = self.sessions();
        let record = sessions
            .get_mut(id)
            .and_then(|session| session.record.as_mut())
            .ok_or_else(|| anyhow::anyhow!("session {id} has no record"))?;
        if !record.handles.iter().any(|known| known == handle) {
            record.handles.push(handle.to_owned());
            record.updated_at = Utc::now();
            store.write(record)?;
        }
        Ok(())
    }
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

/// A session title: the brief's first line that is neither blank nor the
/// client's `Act as ...` preamble, at most 80 characters.
fn title(brief: &str) -> Option<String> {
    let line = brief
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !prompt::is_act_as(line))?;
    Some(line.chars().take(80).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
