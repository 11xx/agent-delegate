//! `agent-delegate acp`: an Agent Client Protocol front that lets an ACP
//! client, such as T3 Code, show agent-delegate runs as conversations.
//!
//! # Transport
//!
//! Newline-delimited JSON-RPC 2.0 on stdin and stdout. Stdout carries
//! protocol messages only; diagnostics go to stderr. Requests are answered in
//! any order, and a prompt runs on its own thread while other requests are
//! served. Closing stdin ends the process and leaves every run as it is.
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
//!   call `initialize` and `session/new` as a health probe; it reads the
//!   route catalog, from its cache when one is current ([`catalog`]). With
//!   no catalog to be had, it fails with the cause.
//! - Config options: one select, `id: "model"`, `category: "model"`, whose
//!   values are the launchable routes routing allows. Its current value is
//!   `""` until the session selects a route.
//! - `session/set_config_option`: selects a route for the session and
//!   answers the full option list.
//! - `session/prompt`: reads the prompt ([`prompt`]) and hands its work to
//!   the [`seam::Runs`] behind the front.
//! - `session/cancel` (notification): cancels the session's running turn,
//!   which then answers `stopReason: "cancelled"`.
//! - `session/list`: the recorded sessions, filtered by `cwd` when given.
//! - `session/load`: restores a recorded session's route selection, replays
//!   its history through the seam, and answers the config options.
//!
//! # A session's first prompt
//!
//! The first accepted prompt on a session records it ([`store`]) before any
//! work starts. A first prompt is read as:
//!
//! - `agent-delegate: run <flags>`, or no directive: a launch plan. The
//!   `run` arguments are the session's route as `--profile`, `--backend` and
//!   `--variant`, then the directive's flags, then `--brief` naming a file
//!   holding the brief, checked by `run`'s own parser. The route is resolved
//!   through routing first, so a route routing refuses is refused here. A
//!   directive naming `--profile`, `--backend`, `--variant`, `--model`,
//!   `--effort`, `--provider`, `--reason`, `--operator-named` or `--brief` is
//!   refused: the route is chosen in the client.
//! - `agent-delegate: handle <HANDLE>`: fronts the existing run `HANDLE`.
//! - `agent-delegate: swarm <ID>`: refused; this build fronts no swarms.
//!
//! When the process serves a client thread (`T3CODE_THREAD_ID`) whose
//! recorded session already fronts a run, a new session's first prompt
//! adopts that record instead: the session is recorded with the same runs
//! and the prompt is input to them. A client that cannot load a session
//! starts a new one and resends the conversation, and this keeps that from
//! launching the run twice.
//!
//! A prompt on a session that already fronts a run is input to that run.
//!
//! # Refusals and faults
//!
//! A refusal is anything the user can correct: a malformed directive or one
//! naming a route flag, an unknown handle, no selected route, a route routing
//! refuses, a flag `run`'s parser rejects, or a seam that cannot carry the
//! work out. A refusal is sent as an agent message, and the turn ends with
//! `end_turn`. A protocol fault, such as an unknown session, malformed
//! parameters or an unwritable session store, is a JSON-RPC error.
//!
//! # Credentials
//!
//! The front never reads `T3_ACP_MCP_AUTHORIZATION` or the `mcpServers` of
//! `session/new` and `session/load`, so no credential they carry reaches a
//! record, a log or an event.

pub mod catalog;
pub mod double;
pub mod prompt;
pub mod seam;
mod server;
pub mod store;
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
