//! `agent-delegate acp`: an Agent Client Protocol front that lets an ACP
//! client, such as T3 Code, show agent-delegate runs as conversations.
//!
//! # Transport
//!
//! Newline-delimited JSON-RPC 2.0 on stdin and stdout. Stdout carries
//! protocol messages only; diagnostics go to stderr. A message line longer
//! than 32 MiB is answered with a parse error and skipped. Requests are
//! answered in any order, and a prompt runs on its own thread while other
//! requests are served. A request whose `id` is `null` is answered with a
//! `null` id. Closing stdin ends the process and leaves every run as it is.
//!
//! The front speaks ACP v1 whatever version the client offers, and answers
//! `initialize` without an `info` key, which a client reads as v1. An unknown
//! method is answered with method-not-found; an unknown notification is
//! ignored.
//!
//! # Methods
//!
//! - `initialize`: protocol version 1, `loadSession` and `session/list`; no
//!   authentication, filesystem, terminal or MCP transport capability.
//! - `session/new`: a new session id and the config options. It records
//!   nothing under the state directory and starts nothing, so a client may
//!   call `initialize` and `session/new` as a health probe. It answers from
//!   the route catalog's cache whenever one exists, however old, without
//!   waiting on routing; with no cache it waits for routing up to five
//!   seconds and fails with the cause after that ([`catalog`]).
//! - Config options: one select, `id: "model"`, `category: "model"`, whose
//!   values are the launchable routes routing allows. Its current value is
//!   `""` until the session selects a route.
//! - `session/set_config_option`: selects a route for the session, records
//!   it on the session's record when the session is recorded, and answers
//!   the full option list.
//! - `session/prompt`: reads the prompt ([`prompt`]) and hands its work to
//!   the [`seam::Runs`] behind the front. The prompt becomes the session's
//!   running turn as soon as it is read, and a session runs one turn at a
//!   time; a second prompt meanwhile is a JSON-RPC error. A turn that panics
//!   is answered with an internal error and frees its session.
//! - `session/cancel` (notification): cancels the session's running turn,
//!   which then answers `stopReason: "cancelled"`. A cancel reaches the turn
//!   at every stage: while its route resolves, which is abandoned, while it
//!   waits for another process's launch, and in the seam.
//! - `session/list`: the recorded sessions, filtered by `cwd` when given.
//! - `session/load`: restores a recorded session's route selection, replays
//!   its history through the seam, and answers the config options. A turn
//!   the session is running in this process keeps running.
//!
//! # A session's first prompt
//!
//! A first prompt is read as:
//!
//! - `agent-delegate: run <flags>`, or no directive: a launch plan. The
//!   `run` arguments are the session's route as `--profile`, `--backend` and
//!   `--variant`, then `--label` with a label unique to the launch (the
//!   directive's own `--label` with a random suffix, or `acp-` and one), then
//!   the directive's other flags, then `--brief` naming a file holding the
//!   brief, all checked by `run`'s own parser. The route is resolved through
//!   routing first, for at most thirty seconds, so a route routing refuses
//!   is refused here. A directive naming `--profile`, `--backend`,
//!   `--variant`, `--model`, `--effort`, `--provider`, `--reason`,
//!   `--operator-named` or `--brief` is refused: the route is chosen in the
//!   client.
//! - `agent-delegate: handle <HANDLE>`: fronts the existing run `HANDLE`.
//! - `agent-delegate: swarm <ID>`: refused; this build fronts no swarms.
//!
//! Several processes can serve one client thread at once, and T3 starts a
//! new one per message. Under the thread's update lock ([`store`]) a first
//! prompt finds one of three things:
//!
//! - The session, or the session the thread index names, already fronts a
//!   run. The prompt is input to that run; a new session adopting the
//!   indexed one is recorded with its runs and takes the index. A client
//!   that cannot load a session starts a new one and resends the
//!   conversation, and this keeps that from launching the run twice.
//! - That session has a launch reserved by a process still holding it. The
//!   prompt waits for the run to be bound, for up to a minute, and is then
//!   input to it, or refused.
//! - Neither. The prompt is prepared without the lock, then, with the lock
//!   held again and nothing changed, its launch is reserved: the brief is
//!   written and the session recorded with a launch intent naming the label,
//!   before the seam is entered. A reservation whose process ended before
//!   binding is settled by the run carrying its label, or else abandoned and
//!   reserved afresh.
//!
//! A prompt on a session that already fronts a run is input to that run.
//!
//! # Refusals and faults
//!
//! A refusal is anything the user can correct: a prompt over one MiB, a
//! malformed directive or one naming a route flag, an unknown handle, no
//! selected route, a route routing refuses or does not resolve in time, a
//! flag `run`'s parser rejects, a launch another process is still starting
//! after a minute, or a seam that cannot carry the work out. A refusal is sent
//! as an agent message, and the turn ends with `end_turn`. A protocol fault,
//! such as an unknown session, malformed parameters, an unwritable session
//! store or a turn that panicked, is a JSON-RPC error.
//!
//! # Credentials
//!
//! T3 gives the process its MCP credential and thread in the environment.
//! The front keeps them in its own process and starts every subprocess
//! without them ([`subprocess::child_command`]); it never reads the
//! `mcpServers` of `session/new` and `session/load`. Every line the front
//! writes, and every error built from a subprocess's output, passes
//! [`subprocess::redact`], which removes the credential's value.

pub mod catalog;
pub mod double;
pub mod prompt;
pub mod seam;
mod server;
pub mod store;
pub mod subprocess;
pub mod wire;

use std::sync::Arc;

pub use server::{serve, Config, ValidateRun};

/// Serve ACP on this process's stdin and stdout.
pub fn serve_stdio(validate: ValidateRun) {
    let runs: Arc<dyn seam::Runs> = match double::Double::from_env() {
        Some(double) => Arc::new(double),
        None => Arc::new(seam::Unlaunched),
    };
    let config = Config {
        runs,
        validate,
        catalog: catalog::CatalogSource::from_env(),
        state_root: crate::RunStore::from_env()
            .map(|store| store.root().to_owned())
            .map_err(|error| format!("{error:#}")),
        routing: "agent-routing".into(),
        t3_thread: crate::events::capture_t3_thread(),
        caller: crate::events::capture_caller(None, None).0,
    };
    serve(
        std::io::stdin().lock(),
        wire::Output::new(Box::new(std::io::stdout())),
        config,
    );
}
