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
//! `null` id.
//!
//! The front is not a supervisor: runs outlive it, and its ending stops
//! none of them except by carrying out the pending cancels it holds.
//! Closing stdin, or SIGTERM, SIGINT or SIGHUP, first carries those out,
//! whether or not their windows have ended, then ends the process; a cancel
//! that still fails is reported in its session and left pending for the
//! next front.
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
//!   call `initialize` and `session/new` as a health probe. It asks routing
//!   for the route list, and when routing fails or takes more than two
//!   seconds it answers from the route catalog's cache its own routing
//!   source wrote, however old; with no such cache it waits for routing up
//!   to ten seconds, five to identify the routing source and five for its
//!   list, and fails with the cause after that ([`catalog`]). A selected or
//!   recorded route the session's list lacks is looked up in routing's list
//!   before it is refused.
//! - Config options: a select `id: "model"`, `category: "model"`, whose
//!   values are the launchable routes routing allows, with current value
//!   `""` until the session selects a route; and a select `id: "tools"`,
//!   `category: "other"`, `off` or `on`, default `off`. With `tools` on the
//!   session shows reasoning, tool calls and tool results beside the prose,
//!   the items `exchange --tools` shows. Setting `tools` records it on the
//!   session's record and applies from the next turn or replay.
//! - `session/set_config_option`: `tools` as above; `model` selects a route
//!   for the session, records
//!   it on the session's record when the session is recorded, and answers
//!   the full option list. A selection that changes the route of the
//!   session's live run reroutes it through the seam
//!   ([`seam::Runs::reroute`]) before it is recorded, and an agent message
//!   says whether the backend took the route on the running session or the
//!   turn was interrupted and its session resumed as a new run, which the
//!   session then fronts. A route of another backend or profile, or a
//!   reroute the seam refuses, is refused with an agent message and leaves
//!   the selection and the run as they were. A selection re-sent unchanged,
//!   or made after the run ended, changes no run.
//! - `session/prompt`: reads the prompt ([`prompt`]) and hands its work to
//!   the [`seam::Runs`] behind the front. The prompt becomes the session's
//!   running turn as soon as it is read, and a session runs one turn at a
//!   time; a second prompt meanwhile is a JSON-RPC error. A turn that panics
//!   is answered with an internal error and frees its session.
//! - `session/cancel` (notification): stops the session's running turn,
//!   without stopping its run, records on the session's record a pending
//!   cancel of the conversation's current launch ([`store::PendingCancel`]):
//!   a reserved, unbound launch's run, else the latest run, with a window
//!   ending 1.5 seconds, or the whole milliseconds in
//!   `AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS`, later. Only then is the prompt
//!   answered `stopReason: "cancelled"`; the cancel claims the answer before
//!   it stops the turn, so the turn never answers it first. A cancel that
//!   cannot be recorded is carried out directly before the answer, writing
//!   no session record, or is reported in the thread when it fails. That
//!   direct cancel is all such a Stop guarantees: no other front serving the
//!   conversation is told, so text one holds for the run is still delivered
//!   when the run ended on its own before the cancel reached it. A
//!   cancel reaches a turn at every stage: while its route resolves, which
//!   is abandoned, while it waits for another process's launch, and in the
//!   seam. Every recorded Stop advances the conversation's stop generation
//!   once under the update lock, and a turn reserves a launch or resume,
//!   under that lock, only while the generation is the one it started under,
//!   so a launch is either not started or named by the cancel, whichever
//!   front took the Stop; a turn holding text drops it and says the
//!   conversation was stopped. Held text is also given only to a run that
//!   ended on its own, which needs no record: a run whose end is a
//!   cancellation drops it. A launch already started is bound before the
//!   turn stops. Under the
//!   thread's update lock, a prompt read inside the window,
//!   by this process or another on the thread, holds the cancel while it is
//!   delivered and withdraws it once the run takes it as live input, as text
//!   the turn holds for the run's end, or as a resume; a prompt that never
//!   reaches the run hands it back. A cancel still pending when its window
//!   ends is carried out through the seam ([`seam::Runs::cancel`]). The
//!   window's end, stdin closing and termination each re-read
//!   the record under the lock and cancel only what is still pending. The
//!   update lock is held to read and write the record, never across the
//!   cancel command: the front carrying a cancel out marks it held and
//!   takes the session's cancel lock, and a prompt meanwhile waits for that
//!   cancel, not for the update lock. A cancel naming a launch is carried
//!   out on the run the launch binds, once it exists. A
//!   cancel that fails or is rejected stays pending, recorded with the
//!   failure, and is retried with backoff while the process lives; any
//!   front taking a prompt on the thread carries out a cancel whose window
//!   ended, and watches one still open. A prompt read after the window ended
//!   waits for the cancel, then resumes the cancelled run.
//! - `session/list`: the recorded sessions, then the retained runs no
//!   session fronts, each as a session whose id is `run.` and its handle;
//!   filtered by `cwd` when given (a run by its repository or working
//!   directory), newest first.
//! - `session/load`: restores a recorded session's route selection and tool
//!   detail, replays its history through the seam, and answers the config
//!   options. A
//!   `run.<HANDLE>` id names a run no session fronts: loading it records a
//!   session fronting that run, on the client thread when there is one. A
//!   turn the session is running in this process keeps running.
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
//!   brief, `--repo` naming the session's cwd unless the directive names
//!   one, the consumer of record (`--consumer t3:THREAD` on a client
//!   thread, else `acp:` and the session id) and `--receipt` naming the
//!   launch receipt, all checked by `run`'s own parser. The run's caller is
//!   the directive's `--caller-harness` and `--caller-session` when it names
//!   them, and otherwise none: the front's subprocesses do not see the
//!   harness session the front may run inside. The route is resolved through
//!   routing first, for at most thirty seconds, so a route routing refuses
//!   is refused here. A directive naming `--profile`, `--backend`,
//!   `--variant`, `--model`, `--effort`, `--provider`, `--reason`,
//!   `--operator-named` or `--brief` is refused: the route is chosen in the
//!   client. One naming `--consumer` or `--receipt` is refused as well: the
//!   front sets them.
//! - `agent-delegate: handle <HANDLE>`: fronts the existing run `HANDLE`.
//! - `agent-delegate: swarm <ID>`: fronts the retained swarm's central feed,
//!   projects its lane runs, ends with `swarm report` once terminal, and
//!   maps Stop to `swarm cancel`. Further messages reattach to the swarm.
//!
//! Several processes can serve one client thread at once, and T3 starts a
//! new one per message. Under the thread's update lock ([`store`]) a first
//! prompt finds one of three things:
//!
//! - The session, or the session the thread index names, already fronts a
//!   run. A new session adopting the indexed one is recorded with its runs
//!   and position and takes the index. A client that cannot load a session
//!   starts a new one and resends the conversation as a first prompt in its
//!   own framing. Such a prompt is a resend only when its whole task, its
//!   directive line included and nothing stripped, equals the first task
//!   recorded on the chain: it follows the run without
//!   giving it the text, so a resend neither launches the run twice nor
//!   steers the task into it. T3 also frames a message sent to a finished
//!   child thread that way; any framed prompt with another task is input to
//!   the run like a plain one, preamble kept, except that a `handle`
//!   directive fronts that run and a `run` directive is refused, naming a
//!   new thread as the way to start another run.
//! - That session, or another on its adoption chain, has a launch reserved
//!   whose launch lock is still held. The prompt waits for the launch to
//!   settle, for up to a minute, and is then input to its run, or refused.
//! - Neither. The prompt is prepared without the lock, then, with the lock
//!   held again and nothing changed, its launch is reserved: the brief is
//!   written and the session recorded with a launch intent naming the label,
//!   before the seam is entered.
//!
//! The reserving front holds the launch lock until the run is bound, and
//! the `run` or `resume` subprocess inherits it and holds it until it exits,
//! by when the run, if it started, is recorded under the label. A
//! reservation whose lock is free is settled by the run carrying its label,
//! which is bound, or else cleared, so a front that dies mid-launch leaves
//! neither a second launch nor a lost run.
//!
//! A later prompt on a session that already fronts a run is input to that
//! run, read as above when it comes in the client's first-prompt framing.
//!
//! # Runs
//!
//! [`launcher::Launcher`] starts runs with this executable's own `run` and
//! `resume`, binds each the moment its launch receipt names it, and follows
//! it through a run subscription until it ends; [`launcher`] tables the
//! updates each exchange row becomes. A subprocess that ends without a
//! receipt is settled by its label before the launch is called failed.
//! Input to a live run is a steer. When the run cannot take live input or
//! refuses the steer, the turn holds the text, follows the run to its end and
//! then resumes it with the text, unless the run's end is a cancellation,
//! which drops the text with a message that the run was stopped; the text lives only in that turn, so a
//! cancel drops it and a front that dies loses it. Input to an ended run
//! resumes its backend session, under the same consumer of record as a
//! first launch: a resume inherits none. The resume runs under the
//! session's selected route when it differs from the run's, as
//! `--profile` and `--variant` of the run's own profile.
//! A followed run that a reroute interrupted forwards: the turn binds the
//! run that continues its work, says so in the thread and follows that run
//! to its end, by its recording or, when that cannot be read, by its
//! lifecycle, reporting and acknowledging that run's result; later input
//! goes to it. A Stop that reaches a run while a reroute carries it over is
//! a cancel of the work: [`seam::Runs::cancel`] records it on the reroute
//! before waiting for the reroute's handoff to settle, then cancels the
//! continuation. A handoff that has not settled within the wait
//! (`AGENT_DELEGATE_ACP_FORWARD_WAIT_MS`, 60 seconds by default) fails the
//! cancel, which stays pending and is tried again, while the reroute
//! carries the recorded cancel to the work. A followed run whose end was the
//! interrupt of a reroute that was then abandoned reports its own outcome,
//! then the abandonment with its reason and the command that resumes the
//! session ([`crate::reroute::abandoned_reroute`]), and the turn ends
//! `refusal`: the work stopped short of what was asked, which `end_turn`
//! would report as done and `cancelled` as a Stop the client did not send.
//! A reroute held by a continuation's memory scope that recovery could not
//! empty ends the turn the same way, saying the reroute is held, what failed
//! and how to empty the scope ([`crate::reroute::held_reroute`]).
//! A resume is reserved like a first launch: while another
//! launch on the thread is reserved the prompt waits, and when that launch
//! moved the conversation to a newer run, the prompt is input to that run.
//!
//! # Refusals and faults
//!
//! A refusal is anything the user can correct: a prompt over one MiB, a
//! malformed directive or one naming a route flag, an unknown handle, no
//! selected route, a route routing refuses or does not resolve in time, a
//! flag `run`'s parser rejects, a `run` directive on a conversation that has
//! a run, a launch, steer or cancel another process is still carrying out
//! after a minute, or a seam that cannot carry the work out. A refusal is sent
//! as an agent message, and the turn ends with `end_turn`. A protocol fault,
//! such as an unknown session, malformed parameters, an unwritable session
//! store or a turn that panicked, is a JSON-RPC error.
//!
//! # Nested threads
//!
//! A live run's descendants are runs whose recorded caller equals its
//! executor's harness and session. [`projection`] creates one T3 thread per
//! descendant using `delegate_task` in wait mode on the inherited provider
//! instance, with `agent-delegate: handle HANDLE`. A child follows its own
//! descendants identically. Per-run durable reservations prevent duplication
//! across concurrent fronts, load, replay and restart; an unanswered
//! reservation is retained because its remote task may exist. A known
//! failure retries on a later turn and says once why descendants are not
//! shown, without failing the run. An existing `t3_thread` is not projected.
//!
//! Views change neither caller nor completion consumer and acknowledge no
//! other consumer's completion. The parent turn ends with its run while
//! bridge wait calls remain in the front. T3 keeps that front open and holds
//! the parent task's completion until projected children end: a delegated
//! run's completion reaches the lead when the run and every run it started
//! through agent-delegate have ended. A late terminal notice for a task the
//! front projected repeats the parent's final assistant message verbatim,
//! without starting, resuming or steering work. Other notices are input.
//!
//! T3 Stop cascades through the visible thread tree, child first: each
//! front cancels its own run and interrupted threads remain visible. Direct
//! `cancel HANDLE` selects one run and its reroute continuation, leaving
//! independently supervised descendants running.
//!
//! # Credentials
//!
//! T3 gives the process its MCP credential and thread in the environment.
//! The front moves them from its environment into its own memory before it
//! serves, and starts subprocesses without them except its own T3 bridge
//! calls, which receive only the access those calls require
//! ([`subprocess::child_command`]); it never reads the
//! `mcpServers` of `session/new` and `session/load`. Every line the front
//! writes, and every error built from a subprocess's output, passes
//! [`subprocess::redact`], which removes the credential's value.

pub mod catalog;
pub mod double;
pub mod launcher;
pub mod projection;
pub mod prompt;
pub mod seam;
mod server;
pub mod store;
pub mod subprocess;
pub mod wire;

use std::sync::Arc;

pub use server::{serve, Config, ValidateRun};

/// The T3 Code provider-instance entry that starts this front as a local
/// ACP command: `executable acp`.
pub fn t3_provider_entry(executable: &std::path::Path) -> serde_json::Value {
    serde_json::json!({
        "driver": "acpRegistry",
        "config": {
            "source": "local",
            "commandPath": executable,
            "commandArgs": ["acp"],
        },
    })
}

/// Serve ACP on this process's stdin and stdout.
pub fn serve_stdio(validate: ValidateRun) {
    subprocess::withhold_t3_variables();
    let state_root = crate::RunStore::from_env()
        .map(|store| store.root().to_owned())
        .map_err(|error| format!("{error:#}"));
    let runs: Arc<dyn seam::Runs> = match double::Double::from_env() {
        Some(double) => Arc::new(double),
        None => Arc::new(launcher::Launcher::new(
            state_root.clone().unwrap_or_default(),
        )),
    };
    let config = Config {
        runs,
        validate,
        catalog: catalog::CatalogSource::from_env(),
        state_root,
        routing: "agent-routing".into(),
        t3_thread: subprocess::t3_variable(crate::events::T3_THREAD_VARIABLE)
            .filter(|thread| !thread.is_empty()),
        cancel_window: server::cancel_window_from_env(),
        signals: true,
    };
    serve(
        std::io::stdin().lock(),
        wire::Output::new(Box::new(std::io::stdout())),
        config,
    );
}
