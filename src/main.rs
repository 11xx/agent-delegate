#[macro_use]
mod cli_stdout;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use clap::{ArgGroup, Args, Parser, Subcommand, ValueEnum};
use serde::Serialize;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{self, Child, ChildStdin, Stdio};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_delegate::memory::{self, MemoryLimit};
use agent_delegate::{
    antigravity_is_read_only, arm_completion_watch, arm_completion_watch_for, backend_contracts,
    bind_identified_executor, build_antigravity_invocation_with_steering,
    build_claude_invocation_with_steering, build_codex_invocation,
    build_codex_steerable_invocation, build_opencode_invocation, build_pi_invocation_with_steering,
    close_computer_use_playground, completion_notification_message, computer_use_contract,
    deadline_from, default_first_output_timeout, hand_off_playground, host_cleanup_pending,
    inspect_completion_watch, inspect_status, is_process_alive, kill_child, observe_first_artifact,
    profile_is_write_shaped, reconcile_orphaned_computer_use_run, record_arc_end, record_dispatch,
    record_supervisor_failure, render_completion_watch, render_status, resolve_codex_caller,
    resolve_route, run_completion_watcher, run_queued_follow_up, run_supervisor,
    sandbox_for_profile, sanitize_label, settle_first_artifact, spawn_detached, spawn_queue_keeper,
    validate_selection, with_computer_use_context, AntigravityMode, ArcMeta, ArcOptions, Backend,
    ClaudeMode, CodexMode, CodexSandbox, CodexServiceTier, CodexSession, CompletionWatchEvidence,
    ComputerUseContext, ComputerUseFollowUp, ComputerUseLifecycle, ComputerUseQueueEntry,
    DirectedRequest, ExitRecord, FirstArtifactObservation, Invocation, NotificationTarget,
    OpenCodeMode, OptIn, PiContext, PiMode, PiOperation, PiOperationOptions, PlaygroundResource,
    PlaygroundRetention, PlaygroundState, Route, RouteRequest, Routing, RoutingSetting, RunMeta,
    RunMode, RunPaths, RunStore, StdinSource, UnroutedCause, WatchArmResult, WorkerLifecycleState,
    WorkerRoundState, WorkerTerminationReason, COMPUTER_USE_QUEUE_VERSION, OPENCODE_PROGRAM,
};
use cli_stdout::CliStdout;

/// `--version` prints the version the checkout derives (`src/build_version.rs`)
/// on its first line and the compiled build as `build: <commit> (clean|dirty)`,
/// or `build: unknown`, on a second; `-V` prints the version line alone.
#[derive(Debug, Parser)]
#[command(
    name = "agent-delegate",
    version = env!("AGENT_DELEGATE_VERSION"),
    long_version = concat!(env!("AGENT_DELEGATE_VERSION"), "\nbuild: ", env!("AGENT_DELEGATE_BUILD")),
    about = "Run bounded tasks through coding-agent CLI backends",
    after_help = "Harness adapters use attach to discover runs and follow to surface each run as a native background task."
)]
struct Cli {
    /// How a command that selects a route consults agent-routing: auto uses
    /// it when it is on PATH and runs unrouted when it is not, required
    /// refuses when it is not on PATH, off never asks it. Takes precedence
    /// over AGENT_DELEGATE_ROUTING and `routing` in config.json, and every
    /// agent-delegate process the command starts inherits it.
    #[arg(long, global = true, value_enum, value_name = "SETTING")]
    routing: Option<RoutingSetting>,
    #[command(subcommand)]
    command: Option<Command>,
}

const MEMORY_HELP: &str = "Admission: a launch that does not fit returns a retained queued handle; --no-wait requests immediate refusal. --priority N orders higher values first, then enqueue age; the first queued launch holds precedence. `admission` prints the host queue and caps as JSON; `admission caps backend pi 2` and `admission caps repository /path/to/repository 1` retune caps live. Caps do not choose routes, and --memory-overcommit overrides only memory guards. Memory: each backend runs in the strongest mechanism verified on the host: a user systemd scope, a delegated cgroup subtree, the enclosing cgroup's limit, or only the cooperative ledger. Under systemd or a subtree, the per-run limit defaults to 6G or the slice budget when smaller, with swap disabled. The shared agent-delegate.slice carries MemoryMax (memory_total, default 16 GiB) and MemoryHigh (memory_high, default 90% of the budget), which reclaims before the kernel kills; reclaim throttles, and guarantees neither freedom from OOM kills nor from desktop stalls. Admission charges the pool's working set (memory.current less inactive_file), each live run's hold (min(request, 1 GiB), beyond its own counter where the mechanism has one, whole where it has none, and the full request under the ledger) and the new run's --memory-max against the budget, which is the capacity less memory_reserve and, for an enclosing cgroup, never above its memory.high; it refuses past the budget, while the pool's memory.pressure full avg10 is at or above memory_pressure_full (default 1%), or while host MemAvailable is below memory_host_reserve (default 6 GiB, or 1 GiB for an enclosing cgroup), unless --memory-overcommit is given. Bare status names the mechanism that would bound a launch, the capacity and its source, the working set, the live holds, the pressure and whether a per-run mechanism is available. The scope helper is the supervisor's own executable, so a reinstall or another agent-delegate on PATH never rewrites the run record. Backend processes start with oom_score_adj=1000, so the kernel kills them before that helper, which lowers a positive score it inherits to 0. Configure XDG_CONFIG_HOME/agent-delegate/config.json. Without a verified per-run mechanism, the run records the mechanism it fell back to, the stronger mechanisms it rejected and its enclosing limit; launch or first collection warns once on stderr, naming that mechanism.";

const PROMPT_HELP: &str = "Prompts use stdin with no prompt argument at every size, including ordered follow-up batches and computer-use runtime context. Ordinary local Codex, Claude and Pi runs use live input by default; --no-steerable selects plain input. Codex --attach uses exec; OpenCode and computer-use rounds keep plain input. A run whose dispatch records a caller hands its backend a prompt whose first line is `tapes-parent: <harness>:<session-id>`, naming that caller, with the brief after it; a run with no caller the marker can name hands over the brief as written.";

const ACP_HELP: &str = "A first prompt `agent-delegate: swarm <ID>` follows the central swarm feed, projects each lane once and ends with swarm report; Stop is swarm cancel. Descendants whose caller matches a run's executor appear recursively as nested T3 threads without changing completion ownership. T3 Stop cancels the visible thread tree child first; cancel HANDLE acts on one run and its reroute continuation. A delegated run's completion reaches the lead when the run and every run it started through agent-delegate have ended. Late projected-task notices repeat the parent's final message verbatim and start no work. Projection uses wait calls on the inherited provider and durable per-run reservations; a failed view leaves the run alive and retries on a later turn. With no subcommand, serves ACP v1 as newline-delimited JSON-RPC on stdin and stdout until stdin closes. The client's model selector lists the launchable routes agent-routing offers, or, with no routing, each installed backend running its own default; a first prompt launches a run of the selected route, or names one with `agent-delegate: run <flags>` or `agent-delegate: handle <HANDLE>` on its first line. Later prompts go to the latest run: as live input while it runs and accepts it, or as a resume once it ended; text a live run cannot take is held by the turn and resumes the run when it ends, and is lost if a Stop comes first or the front exits. A cancel is recorded as pending before the prompt is answered, naming the conversation's current launch (the run a reserved, unbound launch produces, else the latest run), for AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS (default 1500): a prompt read inside that window, by any front on the thread, withdraws it once the run takes the prompt; otherwise the run is cancelled when the window ends. A cancel that cannot be recorded is carried out before the answer, and that direct cancel is all it guarantees: another front serving the conversation is not told, and text it holds for the run is still delivered if the run ended on its own before the cancel reached it. A recorded cancel that fails stays pending and is retried. The front is not a supervisor: ending it stops no run except by carrying out its pending cancels.";

#[derive(Debug, Args)]
struct AcpArgs {
    #[command(subcommand)]
    action: Option<AcpAction>,
}

#[derive(Debug, Subcommand)]
enum AcpAction {
    /// Print the T3 Code provider-instance entry that launches this front.
    /// It writes nothing.
    T3Provider,
}

fn launch_help() -> String {
    format!("{MEMORY_HELP}\n\n{PROMPT_HELP}")
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Manage a durable queue of delegated lanes with shared resource guards.
    Swarm(agent_delegate::swarm::SwarmArgs),
    /// Use Chat On Steroids sessions and workers through CoS's Local control API and optional cos-bridge CLI.
    Cos(agent_delegate::cos::CosArgs),
    /// Front runs for an Agent Client Protocol client, such as T3 Code,
    /// over stdin and stdout.
    #[command(after_help = ACP_HELP)]
    Acp(AcpArgs),
    /// Run a retained swarm controller.
    #[command(hide = true)]
    SwarmController {
        #[arg(long)]
        swarm_dir: PathBuf,
    },
    /// Start a bounded task.
    Run(RunArgs),
    /// Inspect or retune host-wide admission caps.
    Admission(AdmissionArgs),
    /// Continue a retained task.
    /// A queued computer-use round is supervised by this executable's own image.
    Resume(FollowArgs),
    /// Branch a retained task.
    /// A queued computer-use round is supervised by this executable's own image.
    Fork(FollowArgs),
    /// Reroute a retained task that never produced a first artifact.
    ///
    /// Waits up to five seconds for every first-artifact probe to answer and
    /// refuses a run whose probes have not all answered: an unanswered probe
    /// may hide a started run.
    Rerun(RerunArgs),
    /// Show delegated-task liveness.
    #[command(
        after_help = "Backend session files resolve exact IDs or unambiguous legacy prefixes using the native store. Ambiguous prefixes report unavailable."
    )]
    Status(StatusArgs),
    /// Settle an uncertain hosted run with one read-only provider query.
    ///
    /// Runs the recorded hosted adapter's `session find` for the run's
    /// request ID: found becomes dispatched, absent becomes not-created, and
    /// unavailable leaves the run uncertain. It never sends a create request.
    /// It refuses a run that is not hosted, not uncertain, or whose create is
    /// still in flight. Exit 0 when the answer settled the run, 3 when it
    /// stays uncertain.
    Reconcile(ReconcileArgs),
    /// Cancel a delegated run by its retained handle.
    Cancel(CancelArgs),
    /// Steer a live run that accepts input (Codex, Claude and Pi default to enabled).
    Steer(SteerArgs),
    /// Change the route of a live run: its effort, or its model within the
    /// run's backend and provider.
    #[command(after_help = REROUTE_HELP)]
    Reroute(RerouteArgs),
    /// Resume when a run ends, or resume a terminal run immediately.
    /// The keeper and its resume run this executable's own image. Status and
    /// completion notices report retained follow-up outcomes and rejection reasons.
    #[command(after_help = PROMPT_HELP)]
    FollowUp(FollowUpControlArgs),
    /// Close one retained computer-use playground by its owned identity.
    Close(CloseArgs),
    /// Wait for a delegated task.
    ///
    /// An ended run prints its last assistant message, complete, read from
    /// its recording, or says there is none, with the recording's state,
    /// the log path and a bounded log excerpt.
    ///
    /// The exit status is the child's own status for terminal kind exited
    /// (including legacy kindless records), or 126 for every other terminal
    /// kind, including cancelled, executor-lost and launch-failed. Retained
    /// status and JSON status remain the child's status. It returns 124
    /// when `--timeout` expires, 125 when no first artifact appears by the
    /// first-output deadline under `--on-stall report`, and 3 when a verified
    /// live completion watch for this Codex session refuses redundant waiting.
    /// Under `--on-stall kill`, the first-artifact deadline collects the killed
    /// run using the same terminal-kind mapping. A tool-call stall prints an
    /// advisory and does not end the wait. Once a first artifact exists, a run
    /// stalled for good can keep
    /// `wait` waiting indefinitely because coding runs have no supervisor
    /// round timeout; callers that need a bound pass `--timeout`. The refusal
    /// is typed by its final stderr JSON object, and a child may also exit 3.
    /// Terminal collection waits for queued automatic follow-up launch attempts
    /// and includes their outcomes and rejection reasons.
    /// The report outcome and `--timeout` leave the child running.
    ///
    /// A hosted run is waited for by reading its provider session every
    /// `--poll-seconds` with the adapter's `session observe`: turn-ended
    /// returns 0, turn-failed 1, and archived, refused and not-created 126.
    /// It returns 69 when the run cannot be observed, including an uncertain
    /// run, which `reconcile` settles first, and 124 when `--timeout`
    /// expires; both leave the run as it was.
    Wait(WaitArgs),
    /// Queue completion for a resolved native session (Codex delivery only).
    /// Dispatch arms it for a recorded Codex caller; this arms or rearms it
    /// by hand. Notices wait for queued automatic follow-up launch attempts and include
    /// their retained outcomes and rejection reasons.
    Watch(WatchArgs),
    /// List delegated tasks.
    List(ListArgs),
    /// Write the launches the run records hold as tapes lineage evidence.
    #[command(after_help = EVIDENCE_HELP)]
    Evidence(EvidenceArgs),
    /// Show a delegated-task log.
    Log(LogArgs),
    /// Watch delegated runs in a terminal dashboard.
    Dash(DashArgs),
    /// Read a run's conversation from its session file without consuming
    /// its completion: prose by default, everything with --tools.
    #[command(
        after_help = "Prints the newest page of the run's span: the operator's prompts and the assistant's messages, complete. --tools adds reasoning, tool calls and tool results. --before POSITION prints the page ending there and --after POSITION the page starting there; a page names its start and end positions. --follow prints the page and then what the run writes until it ends, exiting 0 when the run has ended and 1 on a read failure. --json emits agent-delegate-exchange/1 JSON lines and --page agent-delegate-timeline/1 page objects. A recording that is missing, replaced, changed under a recorded position or not yet written is said as that state. It never acknowledges a consumer or holds a follow claim."
    )]
    Exchange(ExchangeArgs),
    /// Surface one run as a native task with progress and assistant messages.
    #[command(
        after_help = "Harness adapters discover runs with attach and run follow as a native task. follow reads the newest 40 Timeline items and then the subscription's new items: operator prompts and assistant messages by default, complete and terminal-safe. --tools adds reasoning, tool calls and results, exactly as exchange --tools selects them. Lifecycle observations retain log order separately from recording order. Queued events include reason and position. Unchanged recordings are not read again. Failed recordings produce a typed availability notice while lifecycle completion remains authoritative. The final timeline drain precedes the summary, queued automatic follow-up outcomes and acknowledgement. --json emits agent-delegate-follow/2 lines with typed item data. It exits with the child's status for terminal kind exited (including legacy kindless records), or 126 for every other terminal kind, including cancelled, executor-lost and launch-failed. Summary and JSON status remain the child's status. Hosted runs use provider observations every --poll-seconds, returning 0 for turn-ended, 1 for turn-failed, 126 for archived/refused/not-created and 69 for unobservable."
    )]
    Follow(NativeFollowArgs),
    /// Discover runs needing native harness tasks, or their ended results.
    #[command(
        after_help = "Harness adapters discover runs with attach and register each follow argv as a native task. agent-delegate-attach/1 JSON lines select live runs and unacknowledged terminal runs assigned to the matching explicit consumer, regardless of completion time; runs without an explicit consumer must have completed since this adapter consumer's first attach. A held follower claim excludes the run for this consumer. Each handle appears once per invocation. A terminal result still pending 24 hours after its run ended is settled for the consumer as expired and named in one agent-delegate-attach-expired/1 line. --results emits agent-delegate-result/1 lines carrying each ended run's follow summary and acknowledges each result as it offers it, so a result is offered once; a result wait already took is settled as collected."
    )]
    Attach(AttachArgs),
    /// Print ordered run events as JSON lines.
    ///
    /// A hosted run named with --run prints its recorded events; under
    /// --follow its provider session is read every --poll-seconds until its
    /// terminal event, and the command exits 69 when it cannot be observed.
    Events(EventsArgs),
    /// Acknowledge finished runs for a named consumer.
    Ack(AckArgs),
    /// Record one delivery stage of a run's result, for an adapter outside
    /// agent-delegate.
    ///
    /// Appends a `notified` event and prints it as one JSON line. The stage
    /// and adapter must be known values; an unknown one refuses with status 2
    /// and records nothing. The caller defaults to the run's recorded caller.
    /// A run without an event log refuses with status 1.
    Notified(NotifiedArgs),
    /// Report recorded delivery stages and the lead provider requests that
    /// delegated delivery cost each caller.
    ///
    /// Read only. A Codex caller's requests are the distinct responses of
    /// the queue-triggered turns its runs' wakes opened, compactions
    /// included, read from the last 16 MiB of its rollouts; a caller whose
    /// turns cannot be correlated reads as not attributed. No stage says a
    /// model read or understood a result.
    Delivery(DeliveryArgs),
    /// Wait for whichever selected run finishes next and collect it.
    ///
    /// The exit status is the child's status for terminal kind exited
    /// (including legacy kindless records), or 126 for every other terminal
    /// kind, including cancelled, executor-lost and launch-failed. JSON status
    /// remains the child's status. It returns 124 when
    /// `--timeout` expires first.
    WaitAny(WaitAnyArgs),
    /// Pick up a session's work from its recordings when that session cannot
    /// itself be resumed.
    ///
    /// The third follow-up shape beside resume and fork. Name the session, or
    /// select it with --latest and tapes' selectors; one `tapes show --tail 1`
    /// read resolves it, and its bundle defaults to a per-session directory
    /// under the cache, so picking it up again resumes. tapes freezes the
    /// session into BUNDLE/workset.json and lane files (`tapes workset`, run
    /// only when the bundle holds no workset.json); pickup then writes one
    /// read-only scout brief per lane, BUNDLE/pickup/briefs/<lane>.md, and
    /// BUNDLE/pickup/plan.json (pickup-plan/1) naming each lane's brief, its
    /// output BUNDLE/pickup/facts/<lane>.jsonl and the explore route profile.
    /// --dry-run stops there and launches nothing.
    ///
    /// Otherwise every lane whose output is not covered runs as an explore
    /// run on --backend (read-only; on Codex workspace-write, an OS sandbox
    /// confining the scout to the bundle), at most --lanes at a time with
    /// --memory-max 1G each, collected as wait-any does; a lane memory
    /// admission cannot fit keeps its handle queued, and a lane that fails is run
    /// once more, fresh. The first
    /// usage-limit refusal stops launching. Each cited ref is checked with
    /// tapes locate, and results land in BUNDLE/pickup/ (facts.verified.jsonl,
    /// facts.unresolved.jsonl, contradictions.jsonl, coverage.json as
    /// pickup-run/1). Exit 0 when every lane is covered and every source is
    /// intact, 2 on a partial result. A rerun collects scouts an interrupted
    /// pickup left running (BUNDLE/pickup/run-state.json) instead of
    /// launching them again, and classifies retained terminal outcomes before
    /// new launches. Unreadable retained state refuses recovery. One pickup
    /// at a time holds a bundle, and a
    /// bundle frozen for another session is refused. Progress goes to stderr
    /// as lanes launch and finish. --backend opencode is refused: run refuses
    /// --sandbox for it. A next block then names the verified
    /// facts, the tapes locate command that rereads the kinds the lead must
    /// check, and arc catchup. The tapes executable is AGENT_DELEGATE_TAPES
    /// when set, else tapes on PATH.
    Pickup(PickupArgs),
    /// Harness hook entry points; they always exit 0.
    #[command(subcommand)]
    Hook(HookCommand),
    /// Print the guide's topic index, or one topic. Bare `agent-delegate`
    /// prints the map that names the topics. Reads no run and no store.
    Guide {
        /// The topic to print. Without one, the index of topics.
        #[arg(value_parser = clap::builder::PossibleValuesParser::new(agent_delegate::guide::topic_names()), conflicts_with_all = ["all", "search"])]
        topic: Option<String>,
        /// Print every topic at once. The result is long: ask for it only
        /// when one topic at a time will not do.
        #[arg(long, conflicts_with = "search")]
        all: bool,
        /// List the topics and command helps that mention TEXT, each with
        /// its first matching lines. The match is literal and ignores case,
        /// and TEXT may look like a flag.
        #[arg(long, value_name = "TEXT", allow_hyphen_values = true)]
        search: Option<String>,
    },
    /// Show the invocation contract for every backend.
    Backends,
    /// Explain experimental desktop worker setup, context and follow-ups.
    ComputerUse,
    /// Internal Rust supervisor for a detached backend child.
    #[command(name = "__supervise", hide = true)]
    Supervise(SuperviseArgs),
    /// Internal entry point for a scoped backend process.
    #[command(name = "__scope_exec", hide = true)]
    ScopeExec(SuperviseArgs),
    /// Internal keeper for an ordered computer-use follow-up.
    #[command(name = "__queue", hide = true)]
    Queue(QueueArgs),
    /// Internal process that carries a reserved reroute over to its
    /// continuation.
    #[command(name = "__reroute", hide = true)]
    RerouteHandoff(RerouteHandoffArgs),
    /// Internal keeper for a queued native follow-up.
    #[command(name = "__follow_up_keeper", hide = true)]
    FollowUpKeeper(QueueArgs),
    /// Internal detached completion watcher.
    #[command(name = "__watch", hide = true)]
    WatchInternal(WatchInternalArgs),
    /// Internal guardian for a waiter's lifetime.
    #[command(name = "__wait_guardian", hide = true)]
    WaitGuardian(WaitGuardianArgs),
    /// Internal detached writer of an adapter's delivery stages.
    #[command(name = "__record-stages", hide = true)]
    RecordStages(RecordStagesArgs),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum SandboxArg {
    #[value(name = "approve-for-me")]
    AutoReview,
    #[value(name = "read-only")]
    ReadOnly,
    #[value(name = "workspace-write")]
    WorkspaceWrite,
    #[value(name = "danger-full-access")]
    DangerFullAccess,
}

impl SandboxArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::AutoReview => "approve-for-me",
            Self::ReadOnly => "read-only",
            Self::WorkspaceWrite => "workspace-write",
            Self::DangerFullAccess => "danger-full-access",
        }
    }

    fn into_codex_sandbox(self) -> CodexSandbox {
        match self {
            Self::AutoReview => CodexSandbox::AutoReview,
            Self::ReadOnly => CodexSandbox::ReadOnly,
            Self::WorkspaceWrite => CodexSandbox::WorkspaceWrite,
            Self::DangerFullAccess => CodexSandbox::DangerFullAccess,
        }
    }
}

#[derive(Debug, Args)]
#[command(after_help = launch_help())]
struct RunArgs {
    #[arg(long)]
    profile: String,
    #[arg(long)]
    backend: Backend,
    #[arg(long, value_name = "FILE")]
    brief: PathBuf,
    #[command(flatten)]
    directed: DirectedArgs,
    #[command(flatten)]
    options: LaunchOptions,
    #[command(flatten)]
    hosted: HostedArgs,
}

/// A hosted launch: the task runs in a provider session created by the
/// hosted adapter, not in a local backend process.
#[derive(Debug, Args, Clone, Default)]
struct HostedArgs {
    /// Create a provider-supervised cloud session through the hosted adapter
    /// instead of starting a local backend. Requires --backend claude and
    /// --dispatch; the brief is the session's opening message.
    #[arg(long, requires = "dispatch")]
    hosted: bool,
    /// The agent-remote-hosted-dispatch/1 record the session runs. Its
    /// requested model and effort must equal the resolved route's, and its
    /// opening message digest the brief's.
    #[arg(long, value_name = "FILE", requires = "hosted")]
    dispatch: Option<PathBuf>,
    /// Absolute path of the hosted adapter, overriding hosted_adapter in
    /// config.json.
    #[arg(long, value_name = "PATH", requires = "hosted")]
    hosted_adapter: Option<PathBuf>,
    /// Bound each adapter invocation, killing its process group after this
    /// many seconds (default 600).
    #[arg(long, value_name = "SECS", requires = "hosted")]
    hosted_timeout: Option<u64>,
}

/// A model tuple named directly instead of resolved from the profile.
///
/// Routed, the four values are one all-or-none group: a caller that names a
/// model states the whole route, and delegate fills in no part of it from
/// policy. Unrouted, any of them go to the backend as given.
#[derive(Debug, Args, Clone, Default)]
struct DirectedArgs {
    /// Name the model instead of resolving one from the profile.
    #[arg(long, value_name = "MODEL")]
    model: Option<String>,
    /// Effort the named model runs at.
    #[arg(long, value_name = "EFFORT")]
    effort: Option<String>,
    /// The provider whose allowance pays for this model.
    #[arg(long, value_name = "PROVIDER")]
    provider: Option<String>,
    /// The claimed instruction that named this tuple. It is recorded as
    /// provenance, not as proof that a human issued it.
    #[arg(long, value_name = "TEXT")]
    reason: Option<String>,
}

#[derive(Debug, Args)]
#[command(after_help = launch_help())]
struct FollowArgs {
    #[arg(value_name = "HANDLE|SESSION-ID")]
    target: String,
    #[arg(long, value_name = "FILE")]
    brief: PathBuf,
    #[command(flatten)]
    options: FollowOptions,
}

#[derive(Debug, Args, Clone)]
struct LaunchOptions {
    /// Attach an image to this Codex exec prompt; repeat for multiple images.
    #[arg(long = "attach", value_name = "FILE", conflicts_with = "steerable")]
    attachments: Vec<PathBuf>,
    /// Run a fresh Codex thread on the existing shared daemon. Cancellation is logical.
    #[arg(long, conflicts_with = "no_steerable")]
    codex_daemon: bool,
    /// Codex service tier for this run. Omit to use the backend's default.
    #[arg(long, value_enum)]
    service_tier: Option<CodexServiceTier>,
    /// Diff author model#effort for review profiles and variants. Without it,
    /// review independence is unverified. Cannot accompany a directed tuple.
    #[arg(long, value_name = "MODEL#EFFORT")]
    author: Option<String>,

    /// Limit this run's memory (bytes, K, M, or G; default the parent's
    /// requested limit).
    #[arg(long, value_name = "SIZE")]
    memory_max: Option<String>,
    /// Start the run even when memory admission, by slice budget or host
    /// headroom, would refuse it; the slice's MemoryMax still binds.
    #[arg(long)]
    memory_overcommit: bool,
    /// Refuse immediately when admission has no room.
    #[arg(long)]
    no_wait: bool,
    /// Higher priorities enter before lower priorities; equal priorities use enqueue order.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i32,
    /// Enable live input: Codex app-server, Claude stream-json, or Pi RPC.
    /// Ordinary local Codex, Claude and Pi runs enable it by default.
    #[arg(long, conflicts_with = "no_steerable")]
    steerable: bool,
    /// Disable live input and use the backend's plain prompt transport.
    #[arg(long)]
    no_steerable: bool,
    /// Harness of the session dispatching this run, overriding the harness
    /// session variables.
    #[arg(long, requires = "caller_session")]
    caller_harness: Option<String>,
    /// Native id of the session dispatching this run; the prompt's first line
    /// names it as tapes' launch parent.
    #[arg(long, requires = "caller_harness")]
    caller_session: Option<String>,
    /// Arm no completion watch for a Codex caller. For a caller that will
    /// collect the result synchronously with wait.
    #[arg(long)]
    no_watch: bool,
    #[arg(long)]
    repo: Option<PathBuf>,
    /// Override the profile's access. Codex runs inside this OS sandbox; on
    /// Claude and Pi, read-only adds the read-only instruction and
    /// workspace-write omits it.
    #[arg(long)]
    sandbox: Option<SandboxArg>,
    #[arg(long)]
    label: Option<String>,
    #[arg(long)]
    variant: Option<String>,
    #[arg(long)]
    allow_experimental: bool,
    /// The operator named this exact directed tuple: routing accepts a tier
    /// it does not seat, and the run records it as operator-named rather
    /// than experimental. Bans and pool support still refuse.
    #[arg(long, conflicts_with = "allow_experimental")]
    operator_named: bool,
    /// Spend this pool's allowance on a model another subscription pays for.
    /// The policy lives in agent-routing; this only passes the opt-in through.
    #[arg(long)]
    allow_cross_pool: bool,
    #[arg(long)]
    clean_room: bool,
    #[arg(long, value_name = "SECS")]
    first_output_timeout: Option<u64>,
    #[arg(long, value_name = "SECS")]
    stall_after: Option<u64>,
    /// Bound one computer-use backend round from its dispatch instant.
    #[arg(long, value_name = "SECS")]
    round_timeout: Option<u64>,
    /// Read a versioned computer-use context envelope from this JSON file.
    #[arg(long, value_name = "FILE")]
    context: Option<PathBuf>,
    /// Ask the supervisor to launch or reuse its foreground cu playground.
    #[arg(long)]
    playground: bool,
    /// Keep the playground for an explicitly requested warm follow-up.
    #[arg(long)]
    retain_playground: bool,
    /// Record Arc dispatch before backend startup, bind it at executor
    /// identification after metadata and cancellation locks release, and record
    /// the run's end when it exits. A failed bind or end is attempted again by
    /// the next observer. An ID known in advance binds after startup. Forks pass --forked-from with the
    /// recorded origin session when known. Failures use fixed reason categories
    /// without raw errors or recording locators.
    #[arg(long)]
    arc: bool,
    #[arg(long, requires = "arc")]
    change: Option<String>,
    /// Name a journal artifact as the run's Arc subject instead of a change:
    /// a filename in this project's journal, or `<journal-dir>::<file>`.
    #[arg(long, value_name = "FILE", requires = "arc", conflicts_with = "change")]
    journal: Option<String>,
    #[arg(long = "on-behalf-of", requires = "arc")]
    on_behalf_of: Option<String>,
    /// Write the launch receipt, one agent-delegate-launch-receipt/1 JSON
    /// object naming the run or why none started, to this file.
    #[arg(long, value_name = "FILE", conflicts_with = "hosted")]
    receipt: Option<PathBuf>,
    /// Who is told when the run ends, as KIND:ID, recorded apart from the
    /// caller: every completion adapter but that consumer's skips the run.
    /// It belongs to this launch only; a continuation names its own.
    #[arg(long, value_name = "KIND:ID", value_parser = agent_delegate::events::Consumer::parse, conflicts_with = "hosted")]
    consumer: Option<agent_delegate::events::Consumer>,
}

#[derive(Debug, Args, Clone)]
struct FollowOptions {
    /// Override the Codex service tier. A retained handle carries its prior override.
    #[arg(long, value_enum)]
    service_tier: Option<CodexServiceTier>,
    /// Attach an image to this Codex exec prompt; repeat for multiple images.
    #[arg(long = "attach", value_name = "FILE", conflicts_with = "steerable")]
    attachments: Vec<PathBuf>,
    /// Diff author model#effort for review profiles and variants. Raw sessions
    /// without it have unverified independence; retained handles reuse their
    /// recorded result. Cannot accompany a directed tuple.
    #[arg(long, value_name = "MODEL#EFFORT")]
    author: Option<String>,

    /// Limit this run's memory (bytes, K, M, or G; default 6G).
    #[arg(long, value_name = "SIZE")]
    memory_max: Option<String>,
    /// Start the run even when memory admission, by slice budget or host
    /// headroom, would refuse it; the slice's MemoryMax still binds.
    #[arg(long)]
    memory_overcommit: bool,
    /// Refuse immediately when admission has no room.
    #[arg(long)]
    no_wait: bool,
    /// Higher priorities enter before lower priorities; equal priorities use enqueue order.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i32,
    /// Enable live input: Codex app-server, Claude stream-json, or Pi RPC.
    /// Ordinary local Codex, Claude and Pi runs enable it by default.
    #[arg(long, conflicts_with = "no_steerable")]
    steerable: bool,
    /// Disable live input and use the backend's plain prompt transport.
    #[arg(long)]
    no_steerable: bool,
    /// Harness of the session dispatching this run, overriding the harness
    /// session variables.
    #[arg(long, requires = "caller_session")]
    caller_harness: Option<String>,
    /// Native id of the session dispatching this run; the prompt's first line
    /// names it as tapes' launch parent.
    #[arg(long, requires = "caller_harness")]
    caller_session: Option<String>,
    /// Arm no completion watch for a Codex caller. For a caller that will
    /// collect the result synchronously with wait.
    #[arg(long)]
    no_watch: bool,
    #[command(flatten)]
    directed: DirectedArgs,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long)]
    backend: Option<Backend>,
    #[arg(long)]
    repo: Option<PathBuf>,
    /// Override the profile's access. Codex runs inside this OS sandbox; on
    /// Claude and Pi, read-only adds the read-only instruction and
    /// workspace-write omits it.
    #[arg(long)]
    sandbox: Option<SandboxArg>,
    #[arg(long)]
    label: Option<String>,
    #[arg(long)]
    variant: Option<String>,
    #[arg(long)]
    allow_experimental: bool,
    /// The operator named this exact directed tuple, given here or recorded
    /// on a directed handle: routing accepts a tier it does not seat, and the
    /// run records it as operator-named rather than experimental. Bans and
    /// pool support still refuse.
    #[arg(long, conflicts_with = "allow_experimental")]
    operator_named: bool,
    /// Spend this pool's allowance on a model another subscription pays for.
    /// The policy lives in agent-routing; this only passes the opt-in through.
    #[arg(long)]
    allow_cross_pool: bool,
    #[arg(long)]
    clean_room: bool,
    #[arg(long, value_name = "SECS")]
    first_output_timeout: Option<u64>,
    /// Bound one computer-use backend round from its dispatch instant.
    #[arg(long, value_name = "SECS")]
    round_timeout: Option<u64>,
    /// Read a versioned computer-use context envelope from this JSON file.
    #[arg(long, value_name = "FILE")]
    context: Option<PathBuf>,
    /// Explicitly supersede an earlier queued follow-up under the same parent.
    #[arg(long, value_name = "HANDLE")]
    supersedes: Option<String>,
    /// Ask the supervisor to launch or reuse its foreground cu playground.
    #[arg(long)]
    playground: bool,
    /// Keep the playground for an explicitly requested warm follow-up.
    #[arg(long)]
    retain_playground: bool,
    /// Record Arc dispatch before backend startup, bind it at executor
    /// identification after metadata and cancellation locks release, and record
    /// the run's end when it exits. A failed bind or end is attempted again by
    /// the next observer. An ID known in advance binds after startup. Forks pass --forked-from with the
    /// recorded origin session when known. Failures use fixed reason categories
    /// without raw errors or recording locators.
    #[arg(long)]
    arc: bool,
    #[arg(long, requires = "arc")]
    change: Option<String>,
    /// Name a journal artifact as the run's Arc subject instead of a change:
    /// a filename in this project's journal, or `<journal-dir>::<file>`.
    #[arg(long, value_name = "FILE", requires = "arc", conflicts_with = "change")]
    journal: Option<String>,
    #[arg(long = "on-behalf-of", requires = "arc")]
    on_behalf_of: Option<String>,
    /// Write the launch receipt, one agent-delegate-launch-receipt/1 JSON
    /// object naming the run or why none started, to this file.
    #[arg(long, value_name = "FILE")]
    receipt: Option<PathBuf>,
    /// Who is told when this run ends, as KIND:ID; the parent's consumer is
    /// not inherited.
    #[arg(long, value_name = "KIND:ID", value_parser = agent_delegate::events::Consumer::parse)]
    consumer: Option<agent_delegate::events::Consumer>,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[arg(value_name = "HANDLE")]
    handle: Option<String>,
    /// Print retained follow-up outcomes, including rejection reasons, and the
    /// run's signals, its structured backend session file, its
    /// folded event state and, once it has finished, the usage its backend
    /// session recorded as one agent-delegate-status/6 JSON object.
    /// usage.measurement is the session's figure; a run sharing its session
    /// with other runs also carries run_span, its own requests from its start
    /// to its terminal record, and split, every run's span and the remainder
    /// no span holds, which together conserve split.session within one
    /// accounting basis. A run whose span is unestablished keeps only the
    /// session figure, with run_span_reason.
    /// Unreadable peers qualify membership and lifecycle while preserving the
    /// named session's measurement; known unrelated peers do not qualify it.
    /// A written zero without usage evidence is unmeasured; beside positive
    /// usage it is unpriced. Both withhold the money amount, and money carries
    /// tapes' kind and cost_coverage; a priced total beside an unpriced
    /// component is a known subtotal.
    #[arg(long, requires = "handle")]
    json: bool,
    /// Price usage figures with this tapes-price-table/1 or /2 file: each figure
    /// gains a list_price_estimate beside any harness money, never in its
    /// place. Without the flag the table is the file TAPES_PRICES names, then
    /// tapes' default ($XDG_CONFIG_HOME/tapes/prices.toml). A named or
    /// TAPES_PRICES table that is missing or invalid refuses; an invalid
    /// default is reported on stderr and leaves estimates absent.
    #[arg(long, value_name = "FILE")]
    prices: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct ReconcileArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
    /// Print the resulting agent-delegate-hosted-status/1 object.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct CancelArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
    #[arg(long)]
    command_id: Option<String>,
    #[arg(long)]
    reason: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct CloseArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
}

#[derive(Debug, Args)]
struct WaitArgs {
    handle: String,
    /// Cancel the run if this waiting process dies before the run finishes.
    #[arg(long)]
    cancel_on_hangup: bool,
    /// Stream the run log while waiting: the log, then only its appended
    /// bytes. A log that is truncated or replaced is printed again from its
    /// start after a notice on stderr.
    #[arg(long)]
    follow: bool,
    /// Stop waiting for the parent exit after this many seconds and exit 124
    /// without killing the child. Follow-up launch collection can take longer.
    /// An expired hosted wait starts no new observation; an already-final
    /// hosted result remains collectable.
    #[arg(long, value_name = "SECS")]
    timeout: Option<u64>,
    #[arg(long, value_name = "SECS")]
    first_output_timeout: Option<u64>,
    /// Report or kill a run with no first artifact by its deadline. Neither
    /// acts while a first-artifact probe is unanswered; `wait` keeps waiting.
    #[arg(long, value_enum, default_value_t = StallAction::Report)]
    on_stall: StallAction,
    /// Deliberately block even when a live completion watch targets this
    /// caller. The reason is diagnostic context, not authorization.
    #[arg(long, requires = "reason")]
    allow_watched_wait: bool,
    /// Explain why synchronous blocking is deliberate.
    #[arg(long, value_name = "TEXT", requires = "allow_watched_wait")]
    reason: Option<String>,
    /// Print the result as one JSON object instead of the report.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    hosted: HostedWatchArgs,
}

/// How a hosted run is watched: its provider session is read with the
/// adapter's `session observe`.
#[derive(Debug, Args, Clone, Copy)]
struct HostedWatchArgs {
    /// Read a hosted run's provider session every SECS seconds (default 20).
    #[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(1..=agent_delegate::hosted_watch::MAX_POLL_SECS))]
    poll_seconds: Option<u64>,
    /// Bound each `session observe` call to SECS seconds (default 60); a
    /// call that passes it counts as unavailable.
    #[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(1..=agent_delegate::hosted_watch::MAX_OBSERVE_TIMEOUT_SECS))]
    observe_timeout: Option<u64>,
}

impl HostedWatchArgs {
    fn given(&self) -> Option<&'static str> {
        if self.poll_seconds.is_some() {
            Some("--poll-seconds")
        } else if self.observe_timeout.is_some() {
            Some("--observe-timeout")
        } else {
            None
        }
    }

    fn options(&self) -> agent_delegate::hosted_watch::WatchOptions {
        use agent_delegate::hosted_watch::{
            WatchOptions, DEFAULT_OBSERVE_TIMEOUT_SECS, DEFAULT_POLL_SECS,
        };
        WatchOptions {
            poll: Duration::from_secs(self.poll_seconds.unwrap_or(DEFAULT_POLL_SECS)),
            observe_timeout: Duration::from_secs(
                self.observe_timeout.unwrap_or(DEFAULT_OBSERVE_TIMEOUT_SECS),
            ),
        }
    }
}

/// Refuse hosted-only watching options on a run that is not hosted.
fn refuse_hosted_options(handle: &str, options: &HostedWatchArgs) -> Result<()> {
    match options.given() {
        Some(flag) => bail!("{flag} applies to hosted runs only; {handle} is not hosted"),
        None => Ok(()),
    }
}

#[derive(Debug, Args)]
struct WatchArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
    /// Native session ID or unambiguous prefix; delivery supports Codex only.
    #[arg(long, value_name = "SESSION-ID")]
    notify: String,
    /// Re-arm a failed or uncertain watch after checking its persisted state.
    #[arg(long)]
    rearm: bool,
    /// Print the arm result as one JSON object.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum StallAction {
    Report,
    Kill,
}

#[derive(Debug, Args)]
#[command(after_help = launch_help())]
struct RerunArgs {
    /// Enable live input; ordinary local Codex, Claude and Pi runs enable it by default.
    #[arg(long, conflicts_with = "no_steerable")]
    steerable: bool,
    /// Disable live input and use the backend's plain prompt transport.
    #[arg(long)]
    no_steerable: bool,
    /// Limit this run's memory (bytes, K, M, or G; default 6G).
    #[arg(long, value_name = "SIZE")]
    memory_max: Option<String>,
    /// Start the run even when memory admission, by slice budget or host
    /// headroom, would refuse it; the slice's MemoryMax still binds.
    #[arg(long)]
    memory_overcommit: bool,
    /// Refuse immediately when admission has no room.
    #[arg(long)]
    no_wait: bool,
    /// Higher priorities enter before lower priorities; equal priorities use enqueue order.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i32,
    /// Harness of the session dispatching this run, overriding the harness
    /// session variables.
    #[arg(long, requires = "caller_session")]
    caller_harness: Option<String>,
    /// Native id of the session dispatching this run; the prompt's first line
    /// names it as tapes' launch parent.
    #[arg(long, requires = "caller_harness")]
    caller_session: Option<String>,
    /// Arm no completion watch for a Codex caller. For a caller that will
    /// collect the result synchronously with wait.
    #[arg(long)]
    no_watch: bool,
    /// Who is told when the replacement ends, as KIND:ID; the original's
    /// consumer is not inherited.
    #[arg(long, value_name = "KIND:ID", value_parser = agent_delegate::events::Consumer::parse)]
    consumer: Option<agent_delegate::events::Consumer>,
    #[arg(value_name = "HANDLE")]
    handle: String,
    #[arg(long)]
    backend: Option<Backend>,
    #[arg(long)]
    profile: Option<String>,
    /// Override the profile's access. Codex runs inside this OS sandbox; on
    /// Claude and Pi, read-only adds the read-only instruction and
    /// workspace-write omits it.
    #[arg(long)]
    sandbox: Option<SandboxArg>,
    /// The operator named this directed run's recorded tuple: its
    /// revalidation accepts a tier routing does not seat, and the new run
    /// records it as operator-named. A reroute resolves a profile and has
    /// no tuple to name.
    #[arg(long, conflicts_with_all = ["backend", "profile"])]
    operator_named: bool,
}

/// The run selection `list` and `evidence` share.
#[derive(Debug, Args)]
struct Selectors {
    /// Select every retained run, whatever its age.
    #[arg(long)]
    all: bool,
    /// Retain finished runs in the selection for this long after they ended,
    /// written as a duration such as `30s`, `90m`, `24h`, or `7d`.
    #[arg(long, value_name = "DURATION", default_value = DEFAULT_LIST_WINDOW)]
    since: String,
    /// Keep only runs dispatched by this caller session.
    #[arg(long, value_name = "SESSION")]
    caller_session: Option<String>,
    /// Keep only runs with this label.
    #[arg(long, value_name = "LABEL")]
    label: Option<String>,
    /// Keep only runs whose Arc subject is this change.
    #[arg(long, value_name = "CHANGE", conflicts_with = "journal")]
    change: Option<String>,
    /// Keep only runs whose Arc subject is this journal artifact.
    #[arg(long, value_name = "FILE")]
    journal: Option<String>,
}

const EVIDENCE_HELP: &str = "Writes a tapes-attribution-evidence/1 file (UTF-8 JSON Lines) to stdout: a header, then one lineage record per distinct (caller session, executor session) pair among the selected runs whose record names both, at tier bound. The parent is the caller's harness and session; the child is the run's backend and session. A resumed run keeps its executor session and repeats no pair. Each record's time (the run's start, to the nanosecond), label and subject (the Arc change, else the journal artifact) come from the pair's earliest selected run. Records are sorted by time, parent, then child, so two exports of an unchanged store differ only in written_at. A run with no caller, no executor session, an executor that is its caller, a caller harness tapes does not name, or an unreadable record writes nothing. When different parents claim one child session, every record is written and the conflict is reported. The summary (runs selected, records written, runs skipped by reason, conflicts) goes to stderr. Selection is list's; unlike list, it reads run records and never reconciles, repairs or acknowledges them. Read the file with `tapes usage SESSION --family --evidence FILE`, or price a change with `tapes usage --range A..B --evidence FILE`.";

#[derive(Debug, Args)]
struct EvidenceArgs {
    #[command(flatten)]
    select: Selectors,
}

#[derive(Debug, Args)]
struct ListArgs {
    #[command(flatten)]
    select: Selectors,
    /// Print one JSON object per run as a single array.
    #[arg(long)]
    json: bool,
    /// Count running, ready and stalled runs instead of listing them.
    #[arg(long)]
    summary: bool,
    /// Consumer whose unacknowledged finished runs count as ready.
    #[arg(long, value_name = "NAME", requires = "summary", default_value = agent_delegate::events::COLLECT_CONSUMER)]
    consumer: String,
    /// Read each selected backend session once and count it once: an
    /// unshared session whole, including its history outside --since, and a
    /// session other runs share by its selected runs' own spans, reporting
    /// the remainder they leave. Partition by harness and accounting basis; sum
    /// sessions no recording relates, and report per-counter coverage and
    /// bounds for overlap groups: sessions tapes relates by fork lineage or a
    /// shared request id or message uuid.
    /// Source gaps, including unrecognized usage, withhold completeness; a
    /// counter is complete only when tapes records no reason against it.
    /// Raw input is never summed across harnesses; token_totals adds tokens
    /// across them through disjoint categories, one total per accounting
    /// basis, with each harness's convention and per-category coverage. A
    /// selected run no measurement reached qualifies the totals holding its
    /// harness and every total whose basis tapes says that harness can
    /// produce.
    /// Unreadable run records remain unmeasured; selection may be incomplete
    /// and totals are qualified. Only an unlistable store refuses the fleet read.
    /// Readable metadata confines failures to matching selections, harnesses
    /// and groups, preserving independent healthy figures.
    /// Money remains unmeasured for a zero without usage evidence and unpriced
    /// for a zero beside positive usage; neither contributes a zero estimate.
    /// Money totals are per kind and currency with the sessions' cost coverage.
    #[arg(long, conflicts_with = "summary")]
    usage: bool,
    /// Also total the selected runs grouped by label or Arc change.
    #[arg(long, value_enum, value_name = "DIMENSION", requires = "usage")]
    by: Option<UsageGroupArg>,
    /// Price usage figures with this tapes-price-table/1 or /2 file: each figure
    /// gains a list_price_estimate beside any harness money, never in its
    /// place. Without the flag the table is the file TAPES_PRICES names, then
    /// tapes' default ($XDG_CONFIG_HOME/tapes/prices.toml). A named or
    /// TAPES_PRICES table that is missing or invalid refuses; an invalid
    /// default is reported on stderr and leaves estimates absent.
    #[arg(long, value_name = "FILE", requires = "usage")]
    prices: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum UsageGroupArg {
    Label,
    Change,
}

impl UsageGroupArg {
    fn into_group(self) -> agent_delegate::usage::GroupBy {
        match self {
            Self::Label => agent_delegate::usage::GroupBy::Label,
            Self::Change => agent_delegate::usage::GroupBy::Change,
        }
    }
}

#[derive(Debug, Args)]
struct DashArgs {
    /// Show only runs dispatched by this caller session.
    #[arg(long, value_name = "SESSION", conflicts_with = "all")]
    caller_session: Option<String>,
    /// Show every caller's runs.
    #[arg(long)]
    all: bool,
    /// Print one plain-text snapshot and exit.
    #[arg(long)]
    once: bool,
}

#[derive(Debug, Args)]
struct NativeFollowArgs {
    /// The retained run handle surfaced by the harness adapter.
    handle: String,
    /// Native task consumer; terminal results are acknowledged for this name.
    #[arg(long, default_value = "collect")]
    consumer: String,
    /// Emit agent-delegate-follow/2 JSON lines instead of compact text.
    #[arg(long)]
    json: bool,
    /// Include reasoning, tool calls and tool results.
    #[arg(long)]
    tools: bool,
    #[command(flatten)]
    hosted: HostedWatchArgs,
}

#[derive(Debug, Args)]
struct ExchangeArgs {
    handle: String,
    /// Show reasoning, tool calls and tool results beside the prose.
    #[arg(long)]
    tools: bool,
    /// Items per page.
    #[arg(long, visible_alias = "tail", value_name = "N", default_value_t = agent_delegate::timeline::PAGE_ITEMS as u32, value_parser = clap::value_parser!(u32).range(1..=10000))]
    items: u32,
    /// Show the page that ends at this position (a page's `start`).
    #[arg(long, value_name = "POSITION", conflicts_with = "after")]
    before: Option<String>,
    /// Show the page that starts at this position (a page's `end`).
    #[arg(long, value_name = "POSITION")]
    after: Option<String>,
    /// After the page, print what the run writes until it ends.
    #[arg(long, conflicts_with = "before")]
    follow: bool,
    /// Emit agent-delegate-exchange/1 JSON lines.
    #[arg(long, conflicts_with = "page")]
    json: bool,
    /// Emit each page as one agent-delegate-timeline/1 JSON object.
    #[arg(long)]
    page: bool,
    /// Accepted for adapters written against the row rendering; text is
    /// never clipped.
    #[arg(long, value_name = "N", hide = true)]
    message_chars: Option<u32>,
    /// Accepted for adapters written against the row rendering; text is
    /// never clipped.
    #[arg(long, hide = true)]
    message_tail: bool,
}

#[derive(Debug, Args)]
struct AttachArgs {
    /// Discover eligible runs dispatched by this caller session.
    #[arg(long, value_name = "SESSION")]
    caller_session: String,
    /// The harness of the caller session: only runs it dispatched are
    /// discovered, and a consumer of record must be this harness's session.
    /// Without it, the harness this process's environment names is used for
    /// the consumer, and a run with a consumer of record is skipped when the
    /// environment names none or several.
    #[arg(long, value_name = "HARNESS")]
    caller_harness: Option<String>,
    /// Native task consumer whose live follower claims suppress rows.
    #[arg(long, value_name = "NAME")]
    consumer: String,
    /// Keep emitting until stopped, once per handle.
    #[arg(long)]
    follow: bool,
    /// Offer each ended run's terminal summary as an agent-delegate-result/1
    /// line instead of a row, acknowledging it for the consumer: a live run
    /// is offered when it ends, and a hosted run never.
    #[arg(long)]
    results: bool,
}

#[derive(Debug, Args)]
struct LogArgs {
    handle: String,
    /// Print the log, then stream its appended bytes until the run exits. A
    /// log that is truncated or replaced is printed again from its start
    /// after a notice on stderr.
    #[arg(long)]
    follow: bool,
    #[arg(long, value_name = "LINES")]
    tail: Option<usize>,
}

#[derive(Debug, Args)]
struct EventsArgs {
    #[arg(long = "run", value_name = "HANDLE", conflicts_with = "caller_session")]
    runs: Vec<String>,
    #[arg(long, value_name = "SESSION", conflicts_with = "runs")]
    caller_session: Option<String>,
    /// The harness of `--caller-session`, as for `attach`.
    #[arg(long, value_name = "HARNESS", requires = "caller_session")]
    caller_harness: Option<String>,
    #[arg(long, value_name = "HANDLE#SEQ")]
    after: Option<String>,
    #[arg(long, value_name = "FILE")]
    cursor: Option<PathBuf>,
    #[arg(long)]
    follow: bool,
    #[arg(long, requires = "follow")]
    until_terminal: bool,
    /// Print the terminal event of each run not yet acknowledged by `--consumer`.
    #[arg(long, requires = "consumer", conflicts_with_all = ["follow", "after", "cursor"])]
    pending: bool,
    #[arg(long, value_name = "NAME", requires = "pending")]
    consumer: Option<String>,
    /// Acknowledge each pending run after printing its terminal event.
    #[arg(long, requires = "pending")]
    ack: bool,
    /// With --pending --run, print one agent-delegate-pending/1 answer per
    /// named run instead of the pending terminal events.
    #[arg(long, requires_all = ["pending", "runs"])]
    json: bool,
    /// With --follow, how a named hosted run's provider session is read.
    #[command(flatten)]
    hosted: HostedWatchArgs,
}

#[derive(Debug, Subcommand)]
enum HookCommand {
    /// Codex `UserPromptSubmit` and `PostToolUse` hook: emit finished,
    /// unreported runs of the payload's `session_id` thread as JSON
    /// additionalContext for the payload's event, with retained automatic
    /// follow-up outcomes and rejection reasons, and mark them reported with a
    /// context-emitted stage. A prompt that is exactly the thread's completion
    /// wake line is rejected with decision block, and a suppressed stage,
    /// while a complete scan shows no result owed; a tool call never is.
    Codex,
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("selection").required(true).args(["runs", "caller_session"])))]
struct AckArgs {
    #[arg(long, value_name = "NAME")]
    consumer: String,
    #[arg(long = "run", value_name = "HANDLE")]
    runs: Vec<String>,
    #[arg(long, value_name = "SESSION")]
    caller_session: Option<String>,
    /// The harness of `--caller-session`, as for `attach`.
    #[arg(long, value_name = "HARNESS", requires = "caller_session")]
    caller_harness: Option<String>,
    /// Print the acknowledged handles as a JSON array.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct NotifiedArgs {
    /// The run whose result the stage concerns.
    #[arg(long = "run", value_name = "HANDLE")]
    run: String,
    /// The consumer whose delivery the stage belongs to.
    #[arg(long, value_name = "NAME")]
    consumer: String,
    #[arg(long, value_enum)]
    stage: agent_delegate::delivery::Stage,
    #[arg(long, value_enum)]
    adapter: agent_delegate::delivery::Adapter,
    /// The harness of the session the stage concerns.
    #[arg(long, value_name = "HARNESS", requires = "caller_session")]
    caller_harness: Option<String>,
    /// The session the stage concerns.
    #[arg(long, value_name = "SESSION", requires = "caller_harness")]
    caller_session: Option<String>,
    /// A short reason, such as why a wake was suppressed; at most 200
    /// characters are kept.
    #[arg(long, value_name = "TEXT")]
    detail: Option<String>,
}

#[derive(Debug, Args)]
struct DeliveryArgs {
    /// Only stages concerning this caller session.
    #[arg(long, value_name = "SESSION")]
    caller_session: Option<String>,
    /// Only stages recorded within this duration (s, m, h or d).
    #[arg(long, value_name = "DURATION")]
    since: Option<String>,
    /// Print one agent-delegate-delivery/1 document. Logs that cannot be read
    /// or whose presence cannot be established are listed in unreadable.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("selection").required(true).args(["runs", "caller_session"])))]
struct WaitAnyArgs {
    #[arg(long = "run", value_name = "HANDLE")]
    runs: Vec<String>,
    #[arg(long, value_name = "SESSION")]
    caller_session: Option<String>,
    #[arg(long, value_name = "NAME", default_value = agent_delegate::events::COLLECT_CONSUMER)]
    consumer: String,
    /// Stop waiting for a parent exit after this many seconds and exit 124.
    /// Follow-up launch collection can take longer.
    #[arg(long, value_name = "SECS")]
    timeout: Option<u64>,
    /// Terminal collection waits for queued automatic follow-up launch attempts.
    /// Print the collected run and follow-up outcomes as `wait --json` does.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct PickupArgs {
    /// Session to pick up: an id, a unique prefix or `self`, as tapes
    /// resolves it. Omit it to select with --latest.
    #[arg(required_unless_present = "latest", conflicts_with = "latest")]
    session: Option<String>,
    /// Take the most recent session in scope, as `tapes show --latest`.
    #[arg(long)]
    latest: bool,
    /// Pass over this session when taking the latest; `self` is the caller's
    /// own session. Repeatable.
    #[arg(long, value_name = "SESSION")]
    exclude: Vec<String>,
    /// Restrict the selection to one harness.
    #[arg(long, value_name = "HARNESS")]
    harness: Option<String>,
    /// Restrict the selection to the project holding the current directory.
    #[arg(long)]
    here: bool,
    /// Restrict the selection to the project holding this path.
    #[arg(long, value_name = "PATH")]
    project: Option<PathBuf>,
    /// Select from every session on the machine.
    #[arg(long)]
    global: bool,
    /// Bundle directory; its workset.json is reused when present. Defaults to
    /// ${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/pickup/<harness>-<session>,
    /// so a rerun on the same session resumes its pickup.
    #[arg(long, value_name = "DIR")]
    bundle: Option<PathBuf>,
    /// Write the briefs and plan and launch nothing. Unreadable verified facts
    /// preserve the prior generated reread references.
    #[arg(long)]
    dry_run: bool,
    /// Backend every lane runs on.
    #[arg(long, required_unless_present = "dry_run")]
    backend: Option<Backend>,
    /// Most lanes running at once (default 16); a pickup with fewer lanes runs
    /// them all at once.
    #[arg(long, value_name = "N", default_value_t = agent_delegate::pickup_run::DEFAULT_LANES)]
    lanes: usize,
    /// Passed to `tapes workset --lane-bytes` when the workset is frozen.
    #[arg(long, value_name = "N")]
    lane_bytes: Option<String>,
    /// Collect machine facts (Arc changes, owed debt, journal artifacts, Git
    /// commits) around the session into BUNDLE/pickup/machine-facts.jsonl
    /// before any lane launches, dry run included, then, after the scouts,
    /// run one reconciliation lane that joins the verified facts to them.
    /// Off by default.
    #[arg(long)]
    reconcile: bool,
    /// Most commits listed per repository by --reconcile; reaching it is
    /// recorded.
    #[arg(long, value_name = "N", default_value_t = agent_delegate::pickup_machine::DEFAULT_MAX_COMMITS, requires = "reconcile")]
    max_commits: usize,
    /// Record each lane's run in Arc; the bundle must be inside a repository.
    #[arg(long)]
    arc: bool,
    #[arg(long, requires = "arc", conflicts_with = "journal")]
    change: Option<String>,
    #[arg(long, value_name = "FILE", requires = "arc")]
    journal: Option<String>,
}

#[derive(Debug, Args)]
struct SuperviseArgs {
    #[arg(long)]
    run_dir: PathBuf,
}

#[derive(Debug, Args)]
struct QueueArgs {
    #[arg(long)]
    run_dir: PathBuf,
}

#[derive(Debug, Args)]
struct RerouteHandoffArgs {
    #[arg(long)]
    run_dir: PathBuf,
    #[arg(long)]
    command_id: String,
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("content").required(true).args(["message", "brief"])))]
struct SteerArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
    #[arg(long, conflicts_with = "brief")]
    message: Option<String>,
    #[arg(long, value_name = "FILE", conflicts_with = "message")]
    brief: Option<PathBuf>,
    #[arg(long)]
    command_id: Option<String>,
    #[arg(long)]
    json: bool,
}

const REROUTE_HELP: &str = "The route is named as run names it: --variant of the run's profile, a directed tuple (--model, --effort, --provider, --reason), or neither for the profile's default route. It is resolved or validated through agent-routing as a dispatch's is (unrouted, a named model or effort replaces the run's own as given and a variant is refused), and a prohibited tier, an effort the backend cannot run, another backend or another provider is refused with the run untouched. Route changes of one run happen one at a time. A Claude stream-json or Pi RPC run is asked to switch on its live session and keeps its process and handle when the state it reads back is the whole route asked for (applied: live). Any other run, and one whose switch is refused or not confirmed, has its turn interrupted and its backend session resumed under the route as a new run, inheriting repository, memory cap, sandbox, Arc subject, caller, consumer and completion watch, with a brief saying to continue (applied: resumed, with the reason); the handle forwards to that run. Everything that fallback needs, the session, sandbox, effort and memory admission, is checked before the first live command, and a reroute missing one is refused with the run untouched. The handoff is reserved on the run first and carried out by one detached process, so it completes if this command ends; once that process is gone, the next wait, follow, cancel or reroute of the run concludes it, forwarding to a continuation whose launch completed or abandoning it, and never launches again. status shows a standing reservation and whether its handoff is alive; while the run has not ended after the interrupt, cancel stops the work and repeating this command with the same --command-id withdraws the reroute. A cancel of the run during a reroute cancels the work. --message or --brief is delivered with the change. An ended run is refused: resume it with a route. So are hosted runs, computer-use rounds, runs with a queued follow-up and shared-daemon Codex turns.";

#[derive(Debug, Args)]
struct RerouteArgs {
    #[arg(value_name = "HANDLE")]
    handle: String,
    /// A variant of the run's profile to resolve.
    #[arg(long)]
    variant: Option<String>,
    #[command(flatten)]
    directed: DirectedArgs,
    /// The backend the route runs on; a route change keeps the run's.
    #[arg(long)]
    backend: Option<Backend>,
    #[arg(long)]
    allow_experimental: bool,
    /// The operator named this exact directed tuple: routing accepts a tier
    /// it does not seat. Bans and pool support still refuse.
    #[arg(long, conflicts_with = "allow_experimental")]
    operator_named: bool,
    /// Spend this pool's allowance on a model another subscription pays for.
    #[arg(long)]
    allow_cross_pool: bool,
    /// Text delivered to the run with the change.
    #[arg(long, conflicts_with = "brief")]
    message: Option<String>,
    /// A file whose text is delivered to the run with the change.
    #[arg(long, value_name = "FILE", conflicts_with = "message")]
    brief: Option<PathBuf>,
    /// The Arc coordinate commits carry after the change, for an Arc-bound
    /// run whose --on-behalf-of subject does not name its route's model and
    /// effort.
    #[arg(long = "on-behalf-of")]
    on_behalf_of: Option<String>,
    /// Harness of the session asking for the change, overriding the harness
    /// session variables.
    #[arg(long, requires = "caller_session")]
    caller_harness: Option<String>,
    /// Native id of the session asking for the change.
    #[arg(long, requires = "caller_harness")]
    caller_session: Option<String>,
    #[arg(long)]
    command_id: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct FollowUpControlArgs {
    /// Attach an image to the queued Codex exec prompt; repeatable.
    #[arg(long = "attach", value_name = "FILE")]
    attachments: Vec<PathBuf>,
    /// Diff author model#effort for a retained review profile or variant.
    /// Without it, reuse the recorded result (unverified when no author was
    /// checked). Cannot accompany a directed tuple.
    #[arg(long, value_name = "MODEL#EFFORT")]
    author: Option<String>,

    #[arg(value_name = "HANDLE")]
    handle: String,
    #[arg(long, value_name = "FILE")]
    brief: PathBuf,
    #[arg(long)]
    command_id: Option<String>,
    /// Explicitly replace one queued command under this parent.
    #[arg(long, value_name = "COMMAND-ID")]
    supersedes: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct WatchInternalArgs {
    #[arg(long)]
    run_dir: PathBuf,
    #[arg(long)]
    attempt: u32,
}

#[derive(Debug, Args)]
struct RecordStagesArgs {
    #[arg(long)]
    run_dir: PathBuf,
    /// The stages' `notified` data, as one JSON array.
    #[arg(long)]
    stages: String,
}

#[derive(Debug, Args)]
struct WaitGuardianArgs {
    #[arg(long)]
    run_dir: PathBuf,
}

#[derive(Debug, Args)]
struct AdmissionArgs {
    #[command(subcommand)]
    command: Option<AdmissionCommand>,
}
#[derive(Debug, Subcommand)]
enum AdmissionCommand {
    /// Set a cap; zero pauses this key, and unlimited removes its cap.
    Caps {
        kind: String,
        key: String,
        limit: String,
    },
}

#[derive(Debug, Clone)]
struct LaunchPlan {
    attachments: Vec<PathBuf>,
    codex_daemon: bool,
    service_tier: Option<CodexServiceTier>,
    memory: MemoryLimit,
    /// The configured budget `memory` was resolved from, so admission reads
    /// the configuration once per launch.
    budget: memory::Budget,
    /// Start even when memory admission would refuse the run.
    memory_overcommit: bool,
    no_wait: bool,
    priority: i32,
    caller: Option<agent_delegate::events::Caller>,
    caller_candidates: Vec<agent_delegate::events::Caller>,
    consumer: Option<agent_delegate::events::Consumer>,
    route: Route,
    backend: Backend,
    repo: PathBuf,
    sandbox: Option<CodexSandbox>,
    pi_options: PiOperationOptions,
    operation: OperationPlan,
    mode: RunMode,
    label: String,
    parent_handle: Option<String>,
    rerouted_from: Option<String>,
    first_output_timeout_secs: u64,
    stall_after_secs: u64,
    round_timeout_secs: Option<u64>,
    playground: Option<PlaygroundPlan>,
    arc: Option<ArcOptions>,
    context: Option<ComputerUseContext>,
    queue_parent: Option<String>,
    supersedes: Option<String>,
    steerable: bool,
    no_steerable: bool,
    /// Arm a completion watch for a Codex caller once the run is launched.
    arm_watch: bool,
}

#[derive(Debug, Clone)]
enum OperationPlan {
    Fresh,
    Resume { session_id: String },
    Fork { session_id: String },
}

#[derive(Debug, Clone)]
enum PlaygroundPlan {
    Start {
        retain: bool,
    },
    Reuse {
        resource: Box<PlaygroundResource>,
        retain: bool,
    },
}

fn main() {
    // Started through /proc/<pid>/exe, the process is otherwise named "exe".
    unsafe { libc::prctl(libc::PR_SET_NAME, c"agent-delegate".as_ptr()) };
    agent_delegate::acp::store::keep_inherited_launch_lock();
    match run_cli() {
        Ok(Some(status)) => process::exit(status),
        Ok(None) => {}
        Err(error) => {
            eprintln!("error: {error:#}");
            process::exit(1);
        }
    }
}

/// Check a `run` argument list, from `run` on, with the parser `run` uses.
fn validate_run_arguments(arguments: &[String]) -> std::result::Result<(), String> {
    let argv = std::iter::once("agent-delegate").chain(arguments.iter().map(String::as_str));
    match Cli::try_parse_from(argv) {
        Ok(Cli {
            command: Some(Command::Run(_)),
            ..
        }) => Ok(()),
        Ok(_) => Err("not a run invocation".to_owned()),
        Err(error) => Err(error.to_string().trim_end().to_owned()),
    }
}

/// Where this process writes its launch receipt, from `--receipt`.
static RECEIPT: OnceLock<PathBuf> = OnceLock::new();
/// Whether this process has started a run, after which it never writes a
/// refusal.
static RUN_STARTED: AtomicBool = AtomicBool::new(false);

/// Run `launch` with its receipt written to `path`: the launch receipt by
/// [`start_plan`], or, when `launch` fails before starting a run, the
/// refusal.
fn with_receipt<T>(path: Option<PathBuf>, launch: impl FnOnce() -> Result<T>) -> Result<T> {
    let Some(path) = path else {
        return launch();
    };
    let _ = RECEIPT.set(path.clone());
    let result = launch();
    if let Err(error) = &result {
        if !RUN_STARTED.load(AtomicOrdering::SeqCst) {
            if let Err(write) = agent_delegate::receipt::Receipt::refused(error).write(&path) {
                eprintln!("warning: launch-receipt-unwritten: {write:#}");
            }
        }
    }
    result
}

/// Write the launch receipt of the started run at `paths`, when one was
/// asked for, with what failed after it started.
fn write_launch_receipt(paths: &RunPaths, meta: &RunMeta, warnings: Vec<String>) -> Result<()> {
    let Some(path) = RECEIPT.get() else {
        return Ok(());
    };
    let event = meta
        .arc
        .as_ref()
        .and_then(|arc| arc.dispatch_event_id.as_deref());
    agent_delegate::receipt::Receipt::launched(&paths.handle, &meta.route, event, warnings)
        .write(path)
        .with_context(|| {
            format!(
                "run {} was started, but its launch receipt {} could not be written",
                paths.handle,
                path.display()
            )
        })
}

/// Parse the command line. A launch whose arguments do not parse still
/// writes its receipt when the line names one.
fn parse_cli() -> Cli {
    match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let arguments: Vec<OsString> = std::env::args_os().collect();
            let launches = arguments
                .get(1)
                .and_then(|word| word.to_str())
                .is_some_and(|word| matches!(word, "run" | "resume" | "fork"));
            if launches && error.use_stderr() {
                if let Some(path) = agent_delegate::receipt::named_in(&arguments[1..]) {
                    let message = error.to_string();
                    let _ = agent_delegate::receipt::Receipt::invalid_arguments(message.trim_end())
                        .write(&path);
                }
            }
            error.exit()
        }
    }
}

fn run_cli() -> Result<Option<i32>> {
    let cli = parse_cli();
    if let Some(setting) = cli.routing {
        // The variable carries the setting to every agent-delegate process
        // this one starts; no other thread runs yet.
        std::env::set_var(agent_delegate::ROUTING_VARIABLE, setting.as_str());
    }
    let Some(command) = cli.command else {
        out!("{}", agent_delegate::guide::MAP);
        return Ok(None);
    };
    match command {
        Command::Cos(args) => {
            if matches!(
                &args.command,
                agent_delegate::cos::CosCommand::Acp(acp_args) if acp_args.action.is_none()
            ) {
                agent_delegate::cos::acp::serve_stdio(args.data_dir.as_deref());
                return Ok(None);
            }
            let mut stdout = cli_stdout::CliStdout::lock();
            agent_delegate::cos::run(&args, &mut stdout).map(Some)
        }
        Command::Acp(args) => {
            match args.action {
                None => agent_delegate::acp::serve_stdio(validate_run_arguments),
                Some(AcpAction::T3Provider) => {
                    let executable =
                        std::env::current_exe().context("resolve this executable's path")?;
                    outln!(
                        "{}",
                        serde_json::to_string_pretty(&agent_delegate::acp::t3_provider_entry(
                            &executable
                        ))?
                    );
                }
            }
            Ok(None)
        }
        Command::ComputerUse => {
            out!("{}", computer_use_contract());
            Ok(None)
        }
        Command::Backends => {
            out!("{}", backend_contracts());
            Ok(None)
        }
        Command::Guide { topic, all, search } => {
            let root = <Cli as clap::CommandFactory>::command();
            out!(
                "{}",
                agent_delegate::guide::answer(&root, topic.as_deref(), all, search.as_deref())?
            );
            Ok(None)
        }
        Command::Swarm(args) => {
            agent_delegate::swarm::command_with_output(args, &mut CliStdout::lock()).map(|_| None)
        }
        Command::SwarmController { swarm_dir } => {
            agent_delegate::swarm::run_controller(&swarm_dir).map(|_| None)
        }
        Command::Admission(args) => {
            let ledger = match args.command {
                None => agent_delegate::admission::view()?,
                Some(AdmissionCommand::Caps { kind, key, limit }) => {
                    agent_delegate::admission::retune(
                        &kind,
                        &key,
                        if limit == "unlimited" {
                            None
                        } else {
                            Some(
                                limit
                                    .parse()
                                    .context("cap must be an integer or unlimited")?,
                            )
                        },
                    )?
                }
            };
            outln!("{}", serde_json::to_string(&ledger)?);
            Ok(None)
        }
        Command::Run(args) => with_receipt(args.options.receipt.clone(), || command_run(args)),
        Command::Resume(args) => {
            with_receipt(args.options.receipt.clone(), || {
                command_follow(args, RunMode::Resume)
            })?;
            Ok(None)
        }
        Command::Fork(args) => {
            with_receipt(args.options.receipt.clone(), || {
                command_follow(args, RunMode::Fork)
            })?;
            Ok(None)
        }
        Command::Rerun(args) => {
            command_rerun(args)?;
            Ok(None)
        }
        Command::Status(args) => {
            command_status(args)?;
            Ok(None)
        }
        Command::Reconcile(args) => command_reconcile(args),
        Command::Cancel(args) => {
            command_cancel(args)?;
            Ok(None)
        }
        Command::Steer(args) => {
            command_steer(args)?;
            Ok(None)
        }
        Command::Reroute(args) => {
            command_reroute(args)?;
            Ok(None)
        }
        Command::FollowUp(args) => {
            command_follow_up_control(args)?;
            Ok(None)
        }
        Command::WaitGuardian(args) => {
            run_wait_guardian(&args.run_dir)?;
            Ok(None)
        }
        Command::Close(args) => {
            command_close(args)?;
            Ok(None)
        }
        Command::Wait(args) => command_wait(args),
        Command::Watch(args) => {
            command_watch(args)?;
            Ok(None)
        }
        Command::List(args) => {
            command_list(args)?;
            Ok(None)
        }
        Command::Evidence(args) => {
            command_evidence(args)?;
            Ok(None)
        }
        Command::Log(args) => {
            command_log(args)?;
            Ok(None)
        }
        Command::Dash(args) => {
            command_dash(args)?;
            Ok(None)
        }
        Command::Exchange(args) => {
            let store = RunStore::from_env()?;
            let paths = forwarded_paths(&store, &args.handle, "exchange")?;
            use agent_delegate::exchange_cli::{Format, From, Options};
            use agent_delegate::timeline::{Mark, View};
            let _ = (args.message_chars, args.message_tail);
            let mark = |text: &str| {
                Mark::parse(text).with_context(|| format!("{text} is not an exchange position"))
            };
            let from = match (&args.before, &args.after) {
                (Some(before), _) => From::Before(mark(before)?),
                (_, Some(after)) => From::After(mark(after)?),
                _ => From::Newest,
            };
            agent_delegate::exchange_cli::run(
                &store,
                &paths.handle,
                Options {
                    format: if args.page {
                        Format::Page
                    } else if args.json {
                        Format::Rows
                    } else {
                        Format::Text
                    },
                    view: View::tools(args.tools),
                    items: args.items as usize,
                    from,
                    follow: args.follow,
                },
                &mut CliStdout::lock(),
            )
            .map(Some)
        }
        Command::Follow(args) => {
            let store = RunStore::from_env()?;
            let paths = forwarded_paths(&store, &args.handle, "follow")?;
            if hosted_meta(&paths).is_none() {
                refuse_hosted_options(&paths.handle, &args.hosted)?;
            }
            agent_delegate::follow::follow_in_view(
                &store,
                &paths.handle,
                &args.consumer,
                args.json,
                &mut CliStdout::lock(),
                args.hosted.options(),
                agent_delegate::timeline::View::tools(args.tools),
            )
            .map(Some)
        }
        Command::Attach(args) => {
            let store = RunStore::from_env()?;
            agent_delegate::follow::attach(
                &store,
                args.caller_harness.as_deref(),
                &args.caller_session,
                &args.consumer,
                if args.results {
                    agent_delegate::follow::Offer::Results
                } else {
                    agent_delegate::follow::Offer::Rows
                },
                args.follow,
                &mut CliStdout::lock(),
            )?;
            Ok(None)
        }
        Command::Events(args) => command_events(args),
        Command::Ack(args) => {
            command_ack(args)?;
            Ok(None)
        }
        Command::Notified(args) => {
            command_notified(args)?;
            Ok(None)
        }
        Command::Delivery(args) => {
            command_delivery(args)?;
            Ok(None)
        }
        Command::WaitAny(args) => command_wait_any(args),
        Command::Pickup(args) => command_pickup(args),
        Command::Hook(HookCommand::Codex) => {
            if let Err(error) = command_hook_codex() {
                eprintln!("agent-delegate hook codex: {error:#}");
            }
            Ok(None)
        }
        Command::Supervise(args) => match run_supervisor(&args.run_dir) {
            Ok(()) => Ok(None),
            Err(error) => {
                if error
                    .downcast_ref::<agent_delegate::admission::OwnershipConflict>()
                    .is_none()
                {
                    let _ = record_supervisor_failure(&args.run_dir, &error);
                }
                let _ = writeln!(io::stdout(), "supervisor-error:{error:#}");
                Err(error)
            }
        },
        Command::ScopeExec(args) => agent_delegate::run_scope_exec(&args.run_dir).map(Some),
        Command::RerouteHandoff(args) => {
            reroute_handoff(&args.run_dir, &args.command_id)?;
            Ok(None)
        }
        Command::Queue(args) => match run_queued_follow_up(&args.run_dir) {
            Ok(()) => Ok(None),
            Err(error) => {
                let _ = record_supervisor_failure(&args.run_dir, &error);
                Err(error)
            }
        },
        Command::FollowUpKeeper(args) => {
            agent_delegate::control::run_follow_up_keeper(&args.run_dir).map(|_| None)
        }
        Command::WatchInternal(args) => {
            run_completion_watcher(&args.run_dir, args.attempt).map(|_| None)
        }
        Command::RecordStages(args) => {
            agent_delegate::delivery::write_deferred(&args.run_dir, &args.stages).map(|_| None)
        }
    }
}

fn command_pickup(args: PickupArgs) -> Result<Option<i32>> {
    if let Some(backend) = args.backend {
        agent_delegate::pickup_run::check_backend(backend.as_str())?;
    }
    if args.lanes == 0 {
        bail!("--lanes must be at least 1");
    }
    let selection = agent_delegate::pickup_select::Selection {
        session: args.session.clone(),
        latest: args.latest,
        exclude: args.exclude,
        harness: args.harness.clone(),
        here: args.here,
        project: args.project,
        global: args.global,
    };
    // A named session with an explicit bundle needs no resolution when the
    // bundle holds no workset yet, for tapes workset resolves it, or when it
    // names the frozen session exactly.
    let frozen = args
        .bundle
        .as_deref()
        .and_then(agent_delegate::pickup_select::frozen_session);
    let resolved = match (&args.session, &frozen) {
        (Some(session), Some((root, _))) if session == root => None,
        (Some(_), None) if args.bundle.is_some() => None,
        _ => Some(agent_delegate::pickup_select::resolve(&selection)?),
    };
    let bundle = match (args.bundle, &resolved) {
        (Some(bundle), _) => bundle,
        (None, Some(resolved)) => agent_delegate::pickup_select::default_bundle(resolved)?,
        (None, None) => unreachable!("a pickup without --bundle resolves its session"),
    };
    eprintln!("pickup: bundle {}", bundle.display());
    if let Some(resolved) = &resolved {
        agent_delegate::pickup_select::check_frozen_session(&bundle, resolved)?;
    }
    let _lock = agent_delegate::pickup_select::lock_bundle(&bundle)?;
    let plan = agent_delegate::pickup::prepare(&agent_delegate::pickup::PickupRequest {
        session: resolved
            .as_ref()
            .map(|resolved| resolved.id.clone())
            .or(args.session)
            .expect("a session is named or resolved"),
        harness: resolved
            .as_ref()
            .map(|resolved| resolved.harness.clone())
            .or(args.harness),
        bundle,
        lane_bytes: args.lane_bytes,
    })?;
    if args.reconcile {
        let facts = agent_delegate::pickup_machine::collect(
            &plan,
            &agent_delegate::pickup_machine::CollectOptions {
                max_commits: args.max_commits,
            },
        )?;
        outln!(
            "pickup reconcile: {} machine facts, {}",
            facts.len(),
            plan.bundle.join("pickup/machine-facts.jsonl").display()
        );
        agent_delegate::pickup_reconcile::write_brief(&plan)?;
    }
    let Some(backend) = args.backend.filter(|_| !args.dry_run) else {
        outln!(
            "pickup dry run: {} lanes, plan {}",
            plan.lanes.len(),
            plan.bundle.join("pickup/plan.json").display()
        );
        agent_delegate::pickup_run::withdraw_unpinned_joins(&plan.bundle)?;
        out!(
            "{}",
            agent_delegate::pickup_select::next_block(&plan.bundle, true)?
        );
        return Ok(None);
    };
    let summary = agent_delegate::pickup_run::launch(
        &plan,
        &agent_delegate::pickup_run::LaunchOptions {
            backend: backend.as_str().to_owned(),
            lanes: args.lanes,
            arc: args.arc,
            change: args.change,
            journal: args.journal,
            reconcile: args.reconcile,
        },
    )?;
    outln!("{}", summary.line);
    agent_delegate::pickup_run::withdraw_unpinned_joins(&plan.bundle)?;
    out!(
        "{}",
        agent_delegate::pickup_select::next_block(&plan.bundle, false)?
    );
    Ok(Some(summary.exit_code))
}

fn command_run(args: RunArgs) -> Result<Option<i32>> {
    if args.hosted.hosted {
        return command_run_hosted(args);
    }
    let store = RunStore::from_env()?;
    let repo_supplied = args.options.repo.is_some();
    let repo = resolve_repo(args.options.repo.as_deref())?;
    let sandbox = sandbox_for_backend(args.backend, &args.profile, args.options.sandbox)?;
    warn_sandbox_profile_mismatch(args.backend, &args.profile, args.options.sandbox, sandbox);
    check_preconditions(
        args.backend,
        sandbox,
        &repo,
        repo_supplied,
        args.options.clean_room,
    )?;
    if args.options.codex_daemon
        && (args.backend != Backend::Codex
            || split_profile(&args.profile).0 == "computer-use"
            || args.options.memory_max.is_some()
            || args.options.memory_overcommit
            || !args.options.attachments.is_empty())
    {
        bail!("--codex-daemon requires a fresh Codex run without computer-use, --memory-max, --memory-overcommit or --attach; the shared executor has no per-run memory scope and its turns carry text only");
    }
    let route = requested_route(&args)?;
    let round_timeout_secs = selected_round_timeout(&route, args.options.round_timeout, None)?;
    let playground = selected_playground_plan(
        &route,
        args.options.playground,
        args.options.retain_playground,
    )?;
    let brief = read_brief(&args.brief)?;
    let context = context_for_route(&route, args.options.context.as_deref(), &brief)?;
    let label = effective_label(args.options.label.as_deref(), args.backend)?;
    let arc = selected_arc_options(
        args.options.arc,
        args.options.change.clone(),
        args.options.journal.clone(),
        args.options.on_behalf_of.clone(),
    );
    let (caller, caller_candidates) = agent_delegate::events::capture_caller(
        args.options.caller_harness.as_deref(),
        args.options.caller_session.as_deref(),
    );
    let (memory, budget) = memory::selected(args.options.memory_max.as_deref())?;
    let plan = LaunchPlan {
        attachments: args.options.attachments.clone(),
        codex_daemon: args.options.codex_daemon,
        service_tier: args.options.service_tier,
        memory,
        budget,
        memory_overcommit: args.options.memory_overcommit,
        no_wait: args.options.no_wait,
        priority: args.options.priority,
        caller,
        caller_candidates,
        consumer: args.options.consumer.clone(),
        route,
        backend: args.backend,
        repo,
        sandbox,
        pi_options: pi_options(
            args.backend,
            &args.profile,
            sandbox,
            args.options.clean_room,
        ),
        operation: OperationPlan::Fresh,
        mode: RunMode::Run,
        label,
        parent_handle: None,
        first_output_timeout_secs: args
            .options
            .first_output_timeout
            .unwrap_or_else(|| default_first_output_timeout(args.backend.as_str())),
        rerouted_from: None,
        stall_after_secs: args
            .options
            .stall_after
            .unwrap_or(agent_delegate::activity::DEFAULT_STALL_AFTER),
        arc,
        round_timeout_secs,
        playground,
        context,
        queue_parent: None,
        supersedes: None,
        steerable: args.options.steerable || args.options.codex_daemon,
        no_steerable: args.options.no_steerable,
        arm_watch: !args.options.no_watch,
    };
    start_plan(
        &store,
        plan,
        brief,
        args.brief.to_string_lossy().into_owned(),
    )?;
    Ok(None)
}

/// The launch options that shape a local backend process. A hosted run has
/// no local process, so each refuses rather than being silently ignored.
fn refuse_local_options(options: &LaunchOptions) -> Result<()> {
    let local = [
        ("--attach", !options.attachments.is_empty()),
        ("--codex-daemon", options.codex_daemon),
        ("--service-tier", options.service_tier.is_some()),
        ("--memory-max", options.memory_max.is_some()),
        ("--memory-overcommit", options.memory_overcommit),
        ("--no-wait", options.no_wait),
        ("--priority", options.priority != 0),
        ("--steerable", options.steerable),
        ("--no-steerable", options.no_steerable),
        ("--sandbox", options.sandbox.is_some()),
        ("--clean-room", options.clean_room),
        (
            "--first-output-timeout",
            options.first_output_timeout.is_some(),
        ),
        ("--stall-after", options.stall_after.is_some()),
        ("--round-timeout", options.round_timeout.is_some()),
        ("--context", options.context.is_some()),
        ("--playground", options.playground),
        ("--retain-playground", options.retain_playground),
    ];
    if let Some((flag, _)) = local.iter().find(|(_, given)| *given) {
        bail!("--hosted refuses {flag}: a hosted run has no local backend process for it to shape");
    }
    if options.arc {
        bail!("--hosted refuses --arc: an Arc run dispatch binds a native executor session and ends at a terminal outcome, and a hosted run has neither; its provider session is not a native recording, and dispatched is not an end. Hosted work reaches Arc through collection");
    }
    Ok(())
}

/// Launch a hosted run: validate, reserve durably, create once, and report
/// the state the adapter's answer produced. Exit 0 when dispatched, 2 when
/// refused or not created, and 3 when uncertain.
fn command_run_hosted(args: RunArgs) -> Result<Option<i32>> {
    use agent_delegate::hosted::{self, HostedState};
    refuse_local_options(&args.options)?;
    if args.backend != Backend::Claude {
        bail!(
            "--hosted requires --backend claude; {} has no hosted adapter",
            args.backend
        );
    }
    if is_computer_use_route_profile(&args.profile) {
        bail!("--hosted refuses the computer-use profile");
    }
    let dispatch = args
        .hosted
        .dispatch
        .clone()
        .context("--hosted requires --dispatch FILE")?;
    let adapter = hosted::resolve_adapter(args.hosted.hosted_adapter.as_deref())?;
    let checkout = resolve_repo(args.options.repo.as_deref())?;
    let route = requested_route(&args)?;
    let label = match args.options.label.as_deref() {
        Some(label) => sanitize_label(label)?,
        None => hosted::DEFAULT_LABEL.to_owned(),
    };
    let (caller, caller_candidates) = agent_delegate::events::capture_caller(
        args.options.caller_harness.as_deref(),
        args.options.caller_session.as_deref(),
    );
    let store = RunStore::from_env()?;
    let launched = hosted::launch(
        &store,
        hosted::LaunchRequest {
            route,
            brief: args.brief.clone(),
            dispatch,
            adapter,
            checkout,
            label,
            caller,
            caller_candidates,
            adapter_timeout_secs: args
                .hosted
                .hosted_timeout
                .unwrap_or(hosted::DEFAULT_ADAPTER_TIMEOUT_SECS),
        },
    )?;
    out!(
        "{}",
        hosted::render_status(&launched.paths.handle, &launched.meta)
    );
    outln!();
    outln!("check:   agent-delegate status {}", launched.paths.handle);
    let state = launched
        .meta
        .hosted
        .as_ref()
        .map(|record| record.effective().state);
    Ok(match state {
        Some(HostedState::Dispatched) => None,
        Some(HostedState::Refused | HostedState::NotCreated) => Some(2),
        _ => Some(3),
    })
}

fn is_computer_use_route_profile(profile: &str) -> bool {
    split_profile(profile).0 == "computer-use"
}

fn command_reconcile(args: ReconcileArgs) -> Result<Option<i32>> {
    use agent_delegate::hosted::{self, HostedState};
    let store = RunStore::from_env()?;
    let meta = hosted::reconcile(&store, &args.handle)?;
    if args.json {
        outln!(
            "{}",
            serde_json::to_string(&hosted::status_json(&args.handle, &meta))?
        );
    } else {
        out!("{}", hosted::render_status(&args.handle, &meta));
    }
    let uncertain = meta
        .hosted
        .as_ref()
        .is_some_and(|record| record.effective().state == HostedState::Uncertain);
    Ok(uncertain.then_some(3))
}

fn command_follow(args: FollowArgs, mode: RunMode) -> Result<()> {
    let store = RunStore::from_env()?;
    if store.has_handle(&args.target) {
        start_from_handle(&store, &args, mode)
    } else {
        start_from_raw_session(&store, &args, mode)
    }
}

fn command_rerun(args: RerunArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let original_paths = store.paths(&args.handle)?;
    let original_meta = original_paths.read_meta()?;
    if agent_delegate::hosted::is_hosted(&original_meta) {
        bail!(
            "rerun is refused for hosted run {}: its create request was sent once and never again; a new attempt is a new explicit run --hosted",
            args.handle
        );
    }
    if original_meta.codex_daemon.is_some() && original_paths.read_exit()?.is_none() {
        bail!("a shared-daemon turn must reach a terminal notification before rerun; killing its proxy cannot stop its tools");
    }
    let first_artifact = settle_first_artifact(&store, &args.handle, RERUN_LOOKUP_PATIENCE)?;
    ensure_rerun_eligible(&args.handle, &original_meta, &first_artifact)?;

    let original_backend = parse_backend(&original_meta.backend)?;
    let backend = args.backend.unwrap_or(original_backend);
    let same_backend = backend == original_backend;
    // A resolved route records the variant it settled on, and a
    // variant-qualified id is not a profile the resolver accepts back. A
    // retry on the same backend keeps that variant: it names the pool the
    // operator chose, and `rerun` has no flag to say it again. A reroute to
    // another backend drops it, because an opt-in taken for one backend is
    // not a property of the work.
    let (recorded_profile, recorded_variant) = split_profile(original_meta.route.profile.as_str());
    let profile = args.profile.as_deref().unwrap_or(recorded_profile);
    let variant = match (&args.profile, same_backend) {
        (None, true) => recorded_variant.map(str::to_owned),
        _ => None,
    };
    let repo = if original_meta.repo.as_os_str().is_empty() {
        original_meta.cwd.clone()
    } else {
        original_meta.repo.clone()
    };
    let sandbox = rerun_sandbox(args.sandbox, backend, profile, &original_meta)?;
    warn_sandbox_profile_mismatch(backend, profile, args.sandbox, sandbox);
    let clean_room = same_backend && recorded_clean_room(&original_meta);
    check_preconditions(backend, sandbox, &repo, true, clean_room)?;
    // A reroute re-resolves under the standing policy rather than inheriting
    // an opt-in the original run was given: an override is a decision about
    // one dispatch, not a property the handle carries forward. A directed
    // selection is not a profile to resolve, so a rerun that names no new
    // profile or backend keeps its tuple and revalidates it; either override
    // is the explicit reroute that returns to resolution.
    let route = if let Routing::Unrouted(cause) = agent_delegate::routing()? {
        // Unrouted, a rerun on the same backend keeps the run's own values;
        // on another backend they name nothing it runs, and its defaults do.
        let kept = same_backend.then_some(&original_meta.route);
        unrouted_requested_route(
            profile,
            backend,
            &DirectedArgs::default(),
            None,
            (profile == "review")
                .then_some(original_meta.route.author.as_deref())
                .flatten(),
            kept,
            cause,
        )?
    } else if original_meta.route.selection_kind.is_directed()
        && args.profile.is_none()
        && args.backend.is_none()
    {
        follow_up_route(&original_meta.route, args.operator_named)?
    } else {
        if args.operator_named {
            bail!("refused: --operator-named names a directed run's recorded tuple, and this rerun resolves a profile");
        }
        resolve_requested_route(
            profile,
            backend,
            variant,
            false,
            false,
            (profile == "review")
                .then_some(original_meta.route.author.as_deref())
                .flatten(),
        )?
    };
    let brief = agent_delegate::launch_parent::without_marker(
        &original_paths.read_brief()?,
        original_meta.caller.as_ref(),
    );

    // Route resolution can take long enough for the original child to emit an
    // artifact. Recheck immediately before the destructive action.
    let latest_artifact = settle_first_artifact(&store, &args.handle, RERUN_LOOKUP_PATIENCE)?;
    let original_meta = original_paths.read_meta()?;
    ensure_rerun_eligible(&args.handle, &original_meta, &latest_artifact)?;

    let label = effective_label(Some(original_meta.label.as_str()), backend)?;
    let pi_options = if same_backend && args.sandbox.is_none() {
        recorded_pi_options(&original_meta)
    } else {
        pi_options(backend, profile, sandbox, clean_room)
    };
    let first_output_timeout_secs = if same_backend && original_meta.first_output_timeout_secs > 0 {
        original_meta.first_output_timeout_secs
    } else {
        default_first_output_timeout(backend.as_str())
    };
    let round_timeout_secs = selected_round_timeout(
        &route,
        None,
        original_meta
            .lifecycle
            .as_ref()
            .map(|lifecycle| lifecycle.round_timeout_secs),
    )?;
    let arc = original_meta.arc.as_ref().map(|arc| ArcOptions {
        change: arc.change.clone(),
        journal: arc.journal.clone(),
        on_behalf_of: arc.on_behalf_of.clone(),
    });
    let (caller, caller_candidates) = agent_delegate::events::capture_caller(
        args.caller_harness.as_deref(),
        args.caller_session.as_deref(),
    );
    let attachments = agent_delegate::resolve_codex_images(
        backend,
        false,
        &agent_delegate::codex_images(&original_meta.argv),
    )?;
    let (memory, budget) = memory::selected(args.memory_max.as_deref())?;
    let plan = LaunchPlan {
        attachments,
        codex_daemon: false,
        service_tier: (backend == Backend::Codex && same_backend)
            .then(|| CodexServiceTier::recorded(&original_meta.argv))
            .flatten(),
        memory,
        budget,
        memory_overcommit: args.memory_overcommit,
        no_wait: args.no_wait,
        priority: args.priority,
        caller,
        caller_candidates,
        consumer: args.consumer.clone(),
        route,
        backend,
        repo,
        sandbox,
        pi_options,
        operation: OperationPlan::Fresh,
        mode: RunMode::Run,
        label,
        parent_handle: None,
        rerouted_from: Some(args.handle.clone()),
        first_output_timeout_secs,
        stall_after_secs: original_meta.stall_after_secs,
        round_timeout_secs,
        playground: None,
        arc,
        context: original_paths.read_context()?,
        queue_parent: None,
        supersedes: None,
        steerable: args.steerable,
        no_steerable: args.no_steerable,
        arm_watch: !args.no_watch,
    };

    let stalled_exit = kill_stalled_run(&original_paths, &original_meta)?;
    record_arc_end(&original_paths, &stalled_exit);
    let new_paths = start_plan(&store, plan, brief, original_meta.brief_source.clone())?;
    RunPaths::link_rerouted_runs(&original_paths, &new_paths)?;
    outln!("rerouted_from: {}", original_paths.handle);
    outln!("rerouted_to: {}", new_paths.handle);
    Ok(())
}

/// How long a rerun waits for the first-artifact probes to answer before it
/// refuses, since it makes one decision and cannot retry on a later poll.
const RERUN_LOOKUP_PATIENCE: Duration = Duration::from_secs(5);

/// A run is rerouted only once every first-artifact probe has answered that
/// it has not started; an unanswered probe is not evidence of absence.
fn ensure_rerun_eligible(
    handle: &str,
    meta: &RunMeta,
    first_artifact: &FirstArtifactObservation,
) -> Result<()> {
    if let FirstArtifactObservation::Found(artifact) = first_artifact {
        bail!(
            "refused: run {handle} already started; its first artifact was {} at {}",
            artifact.kind,
            artifact.appeared_at.to_rfc3339()
        );
    }
    if Utc::now() < meta.first_output_deadline {
        bail!(
            "refused: run {handle} has not reached its first-artifact deadline {}",
            meta.first_output_deadline.to_rfc3339()
        );
    }
    if let FirstArtifactObservation::Undetermined { reason } = first_artifact {
        bail!(
            "refused: run {handle} may already have started; its first artifact could not be ruled out: {reason}"
        );
    }
    Ok(())
}

fn kill_stalled_run(paths: &RunPaths, meta: &RunMeta) -> Result<ExitRecord> {
    let reason = format!(
        "stalled: no first artifact by {}",
        meta.first_output_deadline.to_rfc3339()
    );
    paths.modify_meta(|stored| stored.stall_reason = Some(reason.clone()))?;

    let live_child = meta
        .child_pid
        .filter(|pid| *pid != 0 && *pid != process::id() && is_process_alive(*pid));
    if paths.read_exit()?.is_none() {
        if let Some(pid) = live_child {
            kill_child(pid)?;
        }
    }

    if live_child.is_some() {
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while paths.read_exit()?.is_none() && Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(25));
        }
    }

    let mut exit = paths.read_exit()?.unwrap_or(ExitRecord {
        kind: None,
        signal: None,
        status: 137,
        end_timestamp: Utc::now(),
        reason: None,
    });
    exit.reason = Some(reason);
    paths.write_exit(&exit)?;
    if meta.lifecycle.is_some() {
        close_computer_use_playground(paths)?;
    }
    Ok(exit)
}

fn start_from_handle(store: &RunStore, args: &FollowArgs, mode: RunMode) -> Result<()> {
    let direct_selection =
        names_selection(&args.options.directed, args.options.variant.as_deref())?;
    reject_recorded_route_overrides(
        &args.options,
        direct_selection || args.options.variant.is_some() || args.options.profile.is_some(),
    )?;
    let parent_paths = store.paths(&args.target)?;
    let parent = parent_paths.read_meta()?;
    if agent_delegate::hosted::is_hosted(&parent) {
        return Err(agent_delegate::hosted::unwatched(
            &parent_paths.handle,
            run_mode_name(mode),
        ));
    }
    let backend = parse_backend(&parent.backend)?;
    let session_id = parent
        .session_id
        .clone()
        .context("recorded run has no backend session id yet")?;
    let sandbox = recorded_sandbox(backend, &parent)?;
    check_preconditions(
        backend,
        sandbox,
        &parent.repo,
        true,
        recorded_clean_room(&parent),
    )?;
    if direct_selection && args.options.author.is_some() {
        bail!("refused: --author cannot accompany a directed tuple");
    }
    let reresolved = reresolved_profile(&args.options, &parent, backend)?;
    let route = if let Some((base, variant)) = reresolved.filter(|_| !direct_selection) {
        if args.options.operator_named {
            bail!("refused: --operator-named names a directed tuple, and --profile and --variant resolve one");
        }
        let author = args.options.author.as_deref().or((base == "review")
            .then_some(parent.route.author.as_deref())
            .flatten());
        resolve_requested_route(
            &base,
            backend,
            variant,
            args.options.allow_experimental,
            args.options.allow_cross_pool,
            author,
        )?
    } else if direct_selection {
        let profile = parent
            .route
            .base_profile
            .as_deref()
            .unwrap_or_else(|| split_profile(&parent.route.profile).0);
        requested_follow_route(
            profile,
            backend,
            &args.options.directed,
            args.options.variant.as_deref(),
            SelectionOptIns::from(&args.options),
            args.options.author.as_deref(),
            Some(&parent.route),
        )?
    } else if let Some(author) = args.options.author.as_deref() {
        if args.options.operator_named {
            bail!("refused: --operator-named names a directed tuple, and --author belongs to a resolved review route");
        }
        parent.route.resolve_review_author(author)?
    } else {
        follow_up_route(&parent.route, args.options.operator_named)?
    };
    let operation = match mode {
        RunMode::Resume => OperationPlan::Resume { session_id },
        RunMode::Fork => OperationPlan::Fork { session_id },
        RunMode::Run => bail!("a follow-up must be resume or fork"),
    };
    let round_timeout_secs = selected_round_timeout(
        &route,
        args.options.round_timeout,
        parent
            .lifecycle
            .as_ref()
            .map(|lifecycle| lifecycle.round_timeout_secs),
    )?;
    // A computer-use follow-up waits behind an active parent and behind any
    // earlier follow-up of the same parent that has not finished.
    let parent_active = parent_paths.read_exit()?.is_none()
        && parent
            .lifecycle
            .as_ref()
            .is_some_and(|lifecycle| !lifecycle.state.is_terminal());
    let queue_parent = (parent.lifecycle.is_some()
        && (parent_active || follow_up_in_flight(store, &parent_paths)?))
    .then(|| args.target.clone());
    if queue_parent.is_none() && args.options.supersedes.is_some() {
        bail!("--supersedes requires a follow-up that queues behind an unfinished round");
    }
    let playground = follow_playground_plan(
        &parent_paths,
        &parent,
        mode,
        queue_parent.is_some(),
        args.options.playground,
        args.options.retain_playground,
        round_timeout_secs,
    )?;
    let brief = read_brief(&args.brief)?;
    let requested_context = context_for_route(&route, args.options.context.as_deref(), &brief)?;
    let context = requested_context
        .map(|requested| follow_up_context(&parent_paths, &parent, requested))
        .transpose()?;
    let label = effective_label(
        args.options
            .label
            .as_deref()
            .or(Some(parent.label.as_str())),
        backend,
    )?;
    let arc = follow_up_arc_options(
        parent.arc.as_ref(),
        args.options.arc,
        args.options.change.clone(),
        args.options.journal.clone(),
        args.options.on_behalf_of.clone(),
    );
    let (caller, caller_candidates) = agent_delegate::events::capture_caller(
        args.options.caller_harness.as_deref(),
        args.options.caller_session.as_deref(),
    );
    let (memory, budget) =
        memory::selected_continuing(args.options.memory_max.as_deref(), parent.memory.as_ref())?;
    let plan = LaunchPlan {
        attachments: args.options.attachments.clone(),
        codex_daemon: false,
        service_tier: args
            .options
            .service_tier
            .or_else(|| CodexServiceTier::recorded(&parent.argv)),
        memory,
        budget,
        memory_overcommit: args.options.memory_overcommit,
        no_wait: args.options.no_wait,
        priority: args.options.priority,
        caller,
        caller_candidates,
        consumer: args.options.consumer.clone(),
        route,
        backend,
        repo: parent.repo.clone(),
        sandbox,
        pi_options: recorded_pi_options(&parent),
        operation,
        mode,
        label,
        parent_handle: Some(args.target.clone()),
        first_output_timeout_secs: args.options.first_output_timeout.unwrap_or_else(|| {
            if parent.first_output_timeout_secs == 0 {
                default_first_output_timeout(backend.as_str())
            } else {
                parent.first_output_timeout_secs
            }
        }),
        rerouted_from: None,
        stall_after_secs: parent.stall_after_secs,
        round_timeout_secs,
        playground,
        arc,
        context,
        queue_parent,
        supersedes: args.options.supersedes.clone(),
        steerable: args.options.steerable,
        no_steerable: args.options.no_steerable,
        arm_watch: !args.options.no_watch,
    };
    start_plan(
        store,
        plan,
        brief,
        args.brief.to_string_lossy().into_owned(),
    )?;
    Ok(())
}

fn start_from_raw_session(store: &RunStore, args: &FollowArgs, mode: RunMode) -> Result<()> {
    if args.options.supersedes.is_some() {
        bail!("--supersedes requires a stored active computer-use parent handle");
    }
    let backend = args
        .options
        .backend
        .context("a raw session id requires --backend")?;
    let profile = args
        .options
        .profile
        .as_deref()
        .context("a raw session id requires --profile")?;
    let repo_supplied = args.options.repo.is_some();
    let repo = resolve_repo(args.options.repo.as_deref())?;
    let sandbox = sandbox_for_backend(backend, profile, args.options.sandbox)?;
    warn_sandbox_profile_mismatch(backend, profile, args.options.sandbox, sandbox);
    check_preconditions(
        backend,
        sandbox,
        &repo,
        repo_supplied,
        args.options.clean_room,
    )?;
    let route = requested_follow_route(
        profile,
        backend,
        &args.options.directed,
        args.options.variant.as_deref(),
        SelectionOptIns::from(&args.options),
        args.options.author.as_deref(),
        None,
    )?;
    let round_timeout_secs = selected_round_timeout(&route, args.options.round_timeout, None)?;
    let playground = selected_playground_plan(
        &route,
        args.options.playground,
        args.options.retain_playground,
    )?;
    let operation = match mode {
        RunMode::Resume => OperationPlan::Resume {
            session_id: args.target.clone(),
        },
        RunMode::Fork => OperationPlan::Fork {
            session_id: args.target.clone(),
        },
        RunMode::Run => bail!("a follow-up must be resume or fork"),
    };
    let brief = read_brief(&args.brief)?;
    let context = context_for_route(&route, args.options.context.as_deref(), &brief)?;
    let label = effective_label(args.options.label.as_deref(), backend)?;
    let arc = selected_arc_options(
        args.options.arc,
        args.options.change.clone(),
        args.options.journal.clone(),
        args.options.on_behalf_of.clone(),
    );
    let (caller, caller_candidates) = agent_delegate::events::capture_caller(
        args.options.caller_harness.as_deref(),
        args.options.caller_session.as_deref(),
    );
    let (memory, budget) = memory::selected(args.options.memory_max.as_deref())?;
    let plan = LaunchPlan {
        attachments: args.options.attachments.clone(),
        codex_daemon: false,
        service_tier: args.options.service_tier,
        memory,
        budget,
        memory_overcommit: args.options.memory_overcommit,
        no_wait: args.options.no_wait,
        priority: args.options.priority,
        caller,
        caller_candidates,
        consumer: args.options.consumer.clone(),
        route,
        backend,
        repo,
        sandbox,
        pi_options: pi_options(backend, profile, sandbox, args.options.clean_room),
        operation,
        mode,
        label,
        parent_handle: None,
        first_output_timeout_secs: args
            .options
            .first_output_timeout
            .unwrap_or_else(|| default_first_output_timeout(backend.as_str())),
        rerouted_from: None,
        stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
        round_timeout_secs,
        playground,
        arc,
        context,
        queue_parent: None,
        supersedes: None,
        steerable: args.options.steerable,
        no_steerable: args.options.no_steerable,
        arm_watch: !args.options.no_watch,
    };
    start_plan(
        store,
        plan,
        brief,
        args.brief.to_string_lossy().into_owned(),
    )?;
    Ok(())
}

fn start_plan(
    store: &RunStore,
    mut plan: LaunchPlan,
    brief: String,
    brief_source: String,
) -> Result<RunPaths> {
    if plan.service_tier.is_some() && plan.backend != Backend::Codex {
        bail!("--service-tier requires the Codex backend");
    }
    if plan.backend == Backend::Antigravity && matches!(plan.operation, OperationPlan::Fork { .. })
    {
        bail!("antigravity headless CLI does not support forking a conversation");
    }
    if plan.steerable
        && (!matches!(
            plan.backend,
            Backend::Claude | Backend::Pi | Backend::Codex | Backend::Antigravity
        ) || plan.round_timeout_secs.is_some())
    {
        bail!("live steering is unsupported for this backend or computer-use round");
    }
    plan.steerable |= !plan.no_steerable
        && matches!(
            plan.backend,
            Backend::Claude | Backend::Codex | Backend::Pi | Backend::Antigravity
        )
        && plan.round_timeout_secs.is_none()
        && plan.attachments.is_empty();
    plan.attachments =
        agent_delegate::resolve_codex_images(plan.backend, plan.steerable, &plan.attachments)?;
    if plan.no_wait || plan.memory_overcommit {
        if let Some(warning) = agent_delegate::admission::preflight(
            store,
            plan.backend.as_str(),
            &plan.repo,
            (!plan.codex_daemon).then_some(&plan.memory),
            &agent_delegate::admission::Request {
                priority: plan.priority,
                no_wait: plan.no_wait,
                memory_overcommit: plan.memory_overcommit,
                budget: plan.budget.clone(),
            },
        )? {
            eprintln!("agent-delegate: {warning}");
        }
    }
    let paths = store.create_run(Some(&plan.label), plan.backend.as_str())?;
    let brief = match plan.context.as_ref() {
        Some(context) => with_computer_use_context(&brief, context)?,
        None => brief,
    };
    let brief = agent_delegate::launch_parent::with_marker(&brief, plan.caller.as_ref());
    let fresh_session_id = (plan.backend == Backend::Pi
        && matches!(plan.operation, OperationPlan::Fresh))
    .then(|| paths.handle.clone());
    let mut invocation = build_invocation(&plan, &brief, fresh_session_id.as_deref())?;
    if !plan.attachments.is_empty() {
        agent_delegate::attach_codex_images(&mut invocation, &plan.attachments);
    }
    let cwd = effective_cwd(&invocation)?;
    let start_timestamp = Utc::now();
    let session_id = match (&plan.backend, &plan.operation) {
        (Backend::Pi, OperationPlan::Fresh) => fresh_session_id,
        (Backend::Codex, _) if plan.steerable => None,
        (_, OperationPlan::Fork { .. }) => None,
        (_, OperationPlan::Resume { session_id }) => Some(session_id.clone()),
        _ => None,
    };
    let round_deadline = plan
        .round_timeout_secs
        .map(|round_timeout_secs| deadline_from(start_timestamp, round_timeout_secs));
    let mut lifecycle = plan.round_timeout_secs.map(|round_timeout_secs| {
        ComputerUseLifecycle::new(
            round_timeout_secs,
            round_deadline.expect("round timeout produces a deadline"),
            paths.handle.clone(),
        )
    });
    if plan.queue_parent.is_some() {
        let lifecycle = lifecycle
            .as_mut()
            .context("queued follow-ups require a computer-use lifecycle")?;
        lifecycle.state = WorkerLifecycleState::AwaitingContext;
        lifecycle.round = WorkerRoundState::AwaitingContext;
    }
    if let Some(playground_plan) = &plan.playground {
        let lifecycle = lifecycle
            .as_mut()
            .context("playground resources require a computer-use lifecycle")?;
        lifecycle.playground = Some(match playground_plan {
            PlaygroundPlan::Start { retain } => PlaygroundResource::requested(
                &paths.handle,
                lifecycle.round_deadline,
                if *retain {
                    PlaygroundRetention::Job
                } else {
                    PlaygroundRetention::Round
                },
            ),
            PlaygroundPlan::Reuse { resource, retain } => {
                let parent = plan
                    .parent_handle
                    .as_deref()
                    .context("a reused playground requires a parent run")?;
                hand_off_playground(&store.paths(parent)?, resource, &paths.handle)?;
                let mut resource = (**resource).clone();
                resource.retention = if *retain {
                    PlaygroundRetention::Job
                } else {
                    PlaygroundRetention::Round
                };
                resource.lifetime_deadline = lifecycle.round_deadline;
                resource.state = PlaygroundState::Retained;
                resource
            }
        });
    }
    let claude_bash_timeouts =
        (plan.backend == Backend::Claude).then(agent_delegate::ClaudeBashTimeouts::default);
    let read_only = (plan.backend == Backend::Antigravity)
        .then_some(plan.sandbox == Some(CodexSandbox::ReadOnly));
    let meta = RunMeta {
        claude_bash_timeouts,
        read_only,
        codex_daemon: plan.codex_daemon.then(Default::default),
        memory: Some(plan.memory.clone()),
        route: plan.route.clone(),
        backend: plan.backend.as_str().to_owned(),
        mode: plan.mode,
        program: invocation.program.clone(),
        argv: invocation.args.clone(),
        cwd,
        repo: plan.repo.clone(),
        brief_path: paths.brief.clone(),
        brief_source,
        label: plan.label.clone(),
        caller: plan.caller.clone(),
        caller_candidates: plan.caller_candidates.clone(),
        consumer: plan.consumer.clone(),
        t3_thread: agent_delegate::events::t3_thread_of(plan.consumer.as_ref()),
        session_id,
        child_pid: None,
        child_start_time_ticks: None,
        supervisor_pid: None,
        supervisor_start_time_ticks: None,
        supervisor_unit: None,
        shared_helpers: Vec::new(),
        cancel_commands: Vec::new(),
        cancel_signal_command_id: None,
        cancel_signal_sent: None,
        start_timestamp,
        first_output_deadline: deadline_from(start_timestamp, plan.first_output_timeout_secs),
        first_output_timeout_secs: plan.first_output_timeout_secs,
        stall_after_secs: claude_bash_timeouts.map_or(plan.stall_after_secs, |timeouts| {
            plan.stall_after_secs.max(timeouts.max_ms / 1000)
        }),
        first_artifact: None,
        parent_handle: plan.parent_handle.clone(),
        rerouted_from: plan.rerouted_from,
        rerouted_to: None,
        stall_reason: None,
        prompt_on_stdin: matches!(
            invocation.stdin,
            StdinSource::Prompt(_) | StdinSource::StreamPrompt(_)
        ),
        arc: plan.arc.as_ref().map(|options| ArcMeta {
            change: options.change.clone(),
            journal: options.journal.clone(),
            on_behalf_of: options.on_behalf_of.clone(),
            forked_from: match &plan.operation {
                OperationPlan::Fork { session_id } => Some(session_id.clone()),
                _ => None,
            },
            main_checkout: agent_delegate::main_checkout(&plan.repo),
            ..ArcMeta::default()
        }),
        lifecycle,
        hosted: None,
    };
    paths.write_brief(&brief)?;
    if let Some(context) = &plan.context {
        paths.write_context(context)?;
    }
    if plan.backend == Backend::Codex && plan.steerable {
        if let OperationPlan::Resume { session_id } | OperationPlan::Fork { session_id } =
            &plan.operation
        {
            paths.write_codex_thread_request(session_id)?;
        }
    }
    paths.write_meta(&meta)?;
    agent_delegate::admission::prepare(
        &paths,
        &agent_delegate::admission::Request {
            priority: plan.priority,
            no_wait: plan.no_wait,
            memory_overcommit: plan.memory_overcommit,
            budget: plan.budget.clone(),
        },
    )?;
    if let Some(caller) = &meta.caller {
        if let Err(error) = store.index_caller_run(&caller.session, &paths.handle) {
            eprintln!(
                "warning: caller-index-unrecorded: run {}: {error:#}",
                paths.handle
            );
        }
    }
    agent_delegate::events::dispatch(&paths, &meta)?;
    if let Some(session_id) = &meta.session_id {
        agent_delegate::events::emit_best_effort(
            &paths,
            "executor-identified",
            serde_json::json!({"session_id": session_id}),
        );
    }
    paths.ensure_log()?;
    if let Some(options) = plan.arc.as_ref() {
        if let Some(event_id) = record_dispatch(&plan.route, &plan.repo, options, &paths.handle) {
            if paths
                .modify_meta(|meta| {
                    if let Some(arc) = meta.arc.as_mut() {
                        arc.dispatch_event_id = Some(event_id.clone());
                    }
                })
                .is_err()
            {
                eprintln!(
                    "warning: arc-dispatch-result-unrecorded: run {}",
                    paths.handle
                );
            }
        }
    }
    let mut warnings = Vec::new();
    let printed_child_pid = if let Some(parent_handle) = &plan.queue_parent {
        if let Err(error) =
            enqueue_follow_up(store, parent_handle, &paths, plan.supersedes.as_deref())
                .and_then(|_| spawn_queue_keeper(&paths).map(|_| ()))
        {
            let _ = record_supervisor_failure(&paths.dir, &error);
            return Err(error);
        }
        None
    } else {
        if let Some(parent_handle) = plan.parent_handle.as_deref() {
            if plan.round_timeout_secs.is_some() {
                if let Err(error) = record_dispatched_follow_up(store, parent_handle, &paths) {
                    let _ = record_supervisor_failure(&paths.dir, &error);
                    return Err(error);
                }
            }
        }
        let child_pid = match spawn_detached(&paths) {
            Ok(child_pid) => child_pid,
            Err(error) => {
                let _ = record_supervisor_failure(&paths.dir, &error);
                return Err(error);
            }
        };
        RUN_STARTED.store(true, AtomicOrdering::SeqCst);
        if let Err(error) = paths.modify_meta(|meta| {
            if child_pid != 0 && meta.codex_daemon.is_none() && meta.child_pid.is_none() {
                meta.child_pid = Some(child_pid);
            }
        }) {
            warnings.push(format!("child-pid-unrecorded: {error:#}"));
        }
        (child_pid != 0).then_some(child_pid)
    };
    RUN_STARTED.store(true, AtomicOrdering::SeqCst);
    if let Ok(warning) = fs::read_to_string(paths.dir.join("admission-warning")) {
        warnings.push(warning);
    }
    let mut recorded_meta = match paths.read_meta() {
        Ok(recorded) => recorded,
        Err(error) => {
            warnings.push(format!("meta-unread: {error:#}"));
            meta.clone()
        }
    };
    if let Some(reason) = recorded_meta
        .supervisor_unit
        .as_ref()
        .and_then(|placement| placement.shared_reason.as_deref())
    {
        eprintln!("agent-delegate: run shares the caller's cgroup and ends with the caller's unit: {reason}");
    }
    warn_unverified_memory_once(&paths);
    if plan.arc.is_some() {
        // Known session IDs bind after startup; fresh IDs bind when observed.
        bind_identified_executor(&paths);
        if let Ok(meta) = paths.read_meta() {
            recorded_meta = meta;
        }
    }
    for warning in &warnings {
        eprintln!("warning: {warning}: run {}", paths.handle);
    }
    write_launch_receipt(&paths, &recorded_meta, warnings)?;
    let watch = arm_dispatch_watch(
        &paths,
        plan.arm_watch,
        plan.caller.as_ref(),
        &plan.caller_candidates,
        plan.consumer.as_ref(),
    );
    print_started(
        &paths,
        &recorded_meta,
        &invocation,
        printed_child_pid,
        &watch,
    )?;
    Ok(paths)
}

/// What a launched run's dispatch did about its caller's completion
/// notification.
enum DispatchWatch {
    /// `--no-watch`, or a caller whose harness collects results through its
    /// own adapter rather than a queued wake.
    Quiet,
    Armed {
        thread: String,
    },
    NoCaller {
        ambiguous: bool,
    },
    /// The run's consumer of record is not its caller: completion goes to
    /// that consumer.
    Consumed {
        consumer: String,
    },
    Unresolved {
        thread: String,
        error: String,
    },
    Failed {
        thread: String,
        error: String,
    },
}

/// Arm the completion watch of a Codex caller. The run is already launched,
/// so every failure is an outcome to report beside it, never a reason to
/// fail or cancel the dispatch.
fn arm_dispatch_watch(
    paths: &RunPaths,
    arm_watch: bool,
    caller: Option<&agent_delegate::events::Caller>,
    caller_candidates: &[agent_delegate::events::Caller],
    consumer: Option<&agent_delegate::events::Consumer>,
) -> DispatchWatch {
    if !arm_watch {
        return DispatchWatch::Quiet;
    }
    let Some(caller) = caller else {
        return match consumer {
            Some(consumer) => DispatchWatch::Consumed {
                consumer: consumer.to_string(),
            },
            None => DispatchWatch::NoCaller {
                ambiguous: !caller_candidates.is_empty(),
            },
        };
    };
    if let Some(consumer) = consumer.filter(|consumer| {
        !agent_delegate::events::delivers_to(Some(consumer), &caller.harness, &caller.session)
    }) {
        return DispatchWatch::Consumed {
            consumer: consumer.to_string(),
        };
    }
    if caller.harness != "codex" {
        return DispatchWatch::Quiet;
    }
    let thread = caller.session.clone();
    let target = match resolve_codex_caller(&thread) {
        Ok(target) => target,
        Err(error) => {
            return DispatchWatch::Unresolved {
                thread,
                error: format!("{error:#}"),
            }
        }
    };
    match arm_completion_watch_for(paths, target, false) {
        Ok(_) => DispatchWatch::Armed { thread },
        Err(error) => DispatchWatch::Failed {
            thread,
            error: format!("{error:#}"),
        },
    }
}

fn build_invocation(
    plan: &LaunchPlan,
    brief: &str,
    fresh_session_id: Option<&str>,
) -> Result<Invocation> {
    match plan.backend {
        Backend::Codex => {
            let sandbox = plan
                .sandbox
                .context("codex invocation requires a sandbox mode")?;
            let mode = match &plan.operation {
                OperationPlan::Fresh => CodexMode::Fresh,
                OperationPlan::Resume { session_id } => CodexMode::Resume {
                    session: CodexSession::Id(session_id.clone()),
                },
                OperationPlan::Fork { session_id } => CodexMode::Fork {
                    session_id: session_id.clone(),
                },
            };
            let mut invocation = if plan.steerable || plan.codex_daemon {
                build_codex_steerable_invocation(&plan.route, &plan.repo, sandbox, mode, brief)
            } else {
                build_codex_invocation(&plan.route, &plan.repo, sandbox, mode, brief)
            }?;
            if let Some(tier) = plan.service_tier {
                invocation.args.splice(
                    1..1,
                    ["-c".into(), format!("service_tier=\"{}\"", tier.as_str())],
                );
            }
            if plan.codex_daemon {
                invocation.args.insert(1, "proxy".into());
            }
            Ok(invocation)
        }
        Backend::Claude => {
            let sandbox = plan
                .sandbox
                .context("claude invocation requires an access mode")?;
            let mode = match &plan.operation {
                OperationPlan::Fresh => ClaudeMode::Fresh,
                OperationPlan::Resume { session_id } => ClaudeMode::Resume {
                    session_id: session_id.clone(),
                },
                OperationPlan::Fork { session_id } => ClaudeMode::Fork {
                    session_id: session_id.clone(),
                },
            };
            build_claude_invocation_with_steering(
                &plan.route,
                &plan.repo,
                sandbox,
                mode,
                brief,
                plan.steerable,
            )
        }
        Backend::Pi => {
            let session_id = match &plan.operation {
                OperationPlan::Fresh => fresh_session_id
                    .context("fresh pi invocation has no caller-minted session id")?,
                OperationPlan::Resume { session_id } | OperationPlan::Fork { session_id } => {
                    session_id.as_str()
                }
            };
            let operation = match &plan.operation {
                OperationPlan::Fresh => PiOperation::Fresh {
                    session_id: session_id.to_owned(),
                },
                OperationPlan::Resume { .. } => PiOperation::Resume {
                    session_id: session_id.to_owned(),
                },
                OperationPlan::Fork { .. } => PiOperation::Fork {
                    session_id: session_id.to_owned(),
                },
            };
            build_pi_invocation_with_steering(
                &plan.route,
                &plan.repo,
                plan.pi_options,
                operation,
                brief,
                plan.steerable,
            )
        }
        Backend::OpenCode => {
            let mode = match &plan.operation {
                OperationPlan::Fresh => OpenCodeMode::Fresh,
                OperationPlan::Resume { session_id } => OpenCodeMode::Resume {
                    session_id: session_id.clone(),
                },
                OperationPlan::Fork { session_id } => OpenCodeMode::Fork {
                    session_id: session_id.clone(),
                },
            };
            build_opencode_invocation(&plan.route, &plan.repo, mode, brief)
        }
        Backend::Antigravity => {
            let sandbox = plan
                .sandbox
                .context("antigravity invocation requires an access mode")?;
            let mode = match &plan.operation {
                OperationPlan::Fresh => AntigravityMode::Fresh,
                OperationPlan::Resume { session_id } => AntigravityMode::Resume {
                    session_id: session_id.clone(),
                },
                OperationPlan::Fork { session_id } => AntigravityMode::Fork {
                    session_id: session_id.clone(),
                },
            };
            build_antigravity_invocation_with_steering(
                &plan.route,
                &plan.repo,
                sandbox,
                mode,
                brief,
                plan.steerable,
            )
        }
    }
}

/// Whether the recorded invocation is a Codex run fenced to the workspace.
///
/// Codex keeps the Git metadata of every writable root read-only under that
/// fence, so the executor has no path to stage or commit.
fn codex_workspace_write(meta: &RunMeta) -> bool {
    meta.backend == Backend::Codex.as_str()
        && agent_delegate::codex_sandbox(&meta.argv) == Some(CodexSandbox::WorkspaceWrite)
}

/// `text` with each control character escaped, so a value printed in one
/// `key: value` line of the dispatch output can never start another.
fn one_line(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.chars().any(char::is_control) {
        return text.into();
    }
    text.chars()
        .map(|character| {
            if character.is_control() {
                character.escape_default().to_string()
            } else {
                character.to_string()
            }
        })
        .collect::<String>()
        .into()
}

fn print_started(
    paths: &RunPaths,
    meta: &RunMeta,
    invocation: &Invocation,
    child_pid: Option<u32>,
    watch: &DispatchWatch,
) -> Result<()> {
    if QUIET_LAUNCH.load(AtomicOrdering::SeqCst) {
        return Ok(());
    }
    outln!("handle: {}", one_line(&paths.handle));
    if let Some(entry) = agent_delegate::admission::local(paths)?
        .filter(|e| e.phase == agent_delegate::admission::Phase::Queued)
    {
        outln!(
            "queued: {} (position {})",
            one_line(&entry.reason),
            entry.position.unwrap_or(0)
        );
    }
    match meta.route.describe_unrouted() {
        Some(unrouted) => outln!("route: {}", one_line(&unrouted)),
        None => outln!(
            "route: model={} effort={} provider={} stability={} route_version={} backend={}",
            one_line(&meta.route.model),
            one_line(&meta.route.effort),
            one_line(&meta.route.provider),
            one_line(&meta.route.stability),
            one_line(&meta.route.route_version),
            one_line(&meta.backend)
        ),
    }
    outln!(
        "steering: {}",
        agent_delegate::control::steering_status(paths, meta).render()
    );
    outln!("log: {}", one_line(&paths.log.display().to_string()));
    outln!("brief: {}", one_line(&paths.brief.display().to_string()));
    if let Some(tier) = CodexServiceTier::recorded(&meta.argv) {
        outln!("requested service tier: {}", tier.as_str());
    }
    // A directed run's route line names the backend model; the roster identity
    // and the claimed instruction are the rest of what the caller selected.
    if meta.route.selection_kind.is_directed() {
        outln!(
            "selection: {} canonical_model={} base_profile={} reason={:?}",
            meta.route.selection_kind.as_str(),
            one_line(
                meta.route
                    .canonical_model
                    .as_deref()
                    .unwrap_or(&meta.route.model)
            ),
            one_line(
                meta.route
                    .base_profile
                    .as_deref()
                    .unwrap_or(&meta.route.profile)
            ),
            meta.route.reason.as_deref().unwrap_or("")
        );
        if meta.route.operator_named {
            outln!("operator_named: true");
        }
    }
    if let Some(child_pid) = child_pid {
        outln!(
            "{} pid: {child_pid}",
            if meta.codex_daemon.is_some() {
                "proxy"
            } else {
                "child"
            }
        );
    } else {
        let follow_up = paths.read_follow_up()?;
        outln!(
            "queued: parent={} order={}",
            follow_up
                .as_ref()
                .map(|follow_up| one_line(&follow_up.parent_handle))
                .unwrap_or("unknown".into()),
            follow_up
                .as_ref()
                .map(|follow_up| follow_up.order)
                .unwrap_or(0)
        );
    }
    outln!("program: {}", one_line(&invocation.program));
    outln!(
        "argv: {}",
        serde_json::to_string(&invocation.args).context("format exact argv")?
    );
    if let Some(arc) = &meta.arc {
        outln!("arc: enabled");
        if let Some(event_id) = &arc.dispatch_event_id {
            outln!("arc dispatch event: {}", one_line(event_id));
        }
    }
    // A dispatch that names no way to follow it invites a hand-rolled poll
    // loop, which is what callers write when the affordance is not in front
    // of them: a fixed sleep, no stall deadline, and no idea what a healthy
    // first artifact looks like. `wait` already carries all three. An armed
    // watch replaces it: the notification collects the result, and the wait
    // guard refuses an ordinary wait from the watched thread.
    outln!();
    outln!(
        "follow:  agent-delegate log {} --follow",
        one_line(&paths.handle)
    );
    match watch {
        DispatchWatch::Armed { thread } => {
            outln!("watch:   armed for codex:{}", one_line(thread))
        }
        _ => outln!("wait:    agent-delegate wait {}", one_line(&paths.handle)),
    }
    match watch {
        DispatchWatch::Quiet | DispatchWatch::Armed { .. } => {}
        DispatchWatch::NoCaller { ambiguous: false } => {
            outln!("watch:   no completion notification is armed: no caller session is recorded")
        }
        DispatchWatch::Consumed { consumer } => outln!(
            "watch:   no completion notification is armed: completion goes to consumer {}",
            one_line(consumer)
        ),
        DispatchWatch::NoCaller { ambiguous: true } => outln!(
            "watch:   no completion notification is armed: the session variables name more than one caller"
        ),
        DispatchWatch::Unresolved { thread, error } => outln!(
            "watch:   no completion notification is armed: codex session {} does not resolve: {}",
            one_line(thread),
            one_line(error)
        ),
        DispatchWatch::Failed { thread, error } => {
            outln!(
                "watch:   no completion notification is armed: arming for codex:{} failed: {}",
                one_line(thread),
                one_line(error)
            );
            outln!(
                "rearm:   agent-delegate watch {} --notify {} --rearm",
                one_line(&paths.handle),
                one_line(thread)
            );
        }
    }
    outln!("check:   agent-delegate status {}", one_line(&paths.handle));
    outln!("cancel:  agent-delegate cancel {}", one_line(&paths.handle));
    if codex_workspace_write(meta) {
        outln!(
            "note:    Codex keeps git metadata read-only; the executor cannot stage or commit, so commit its changes yourself."
        );
    }
    if let Some(lifecycle) = &meta.lifecycle {
        outln!("round:   {}s from dispatch", lifecycle.round_timeout_secs);
        if let Some(playground) = &lifecycle.playground {
            outln!(
                "playground: {} id={} retention={}{}",
                playground.state.as_str(),
                one_line(&playground.id),
                playground.retention.as_str(),
                playground
                    .url
                    .as_deref()
                    .map(|url| format!(" url={}", one_line(url)))
                    .unwrap_or_default()
            );
            if playground.state == PlaygroundState::Retained {
                outln!("close:    agent-delegate close {}", one_line(&paths.handle));
            }
        }
    }
    Ok(())
}

fn warn_unverified_memory_once(paths: &RunPaths) {
    let memory = paths.read_meta().ok().and_then(|meta| meta.memory);
    let Some(memory) = memory else { return };
    let Some(reason) = memory.unavailable_reason.as_deref() else {
        return;
    };
    let warning = memory.unenforced_warning(reason);
    let marker = paths.dir.join(".memory-warning-reported");
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(marker)
    {
        Ok(_) => eprintln!("agent-delegate: {warning}"),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(_) => eprintln!("agent-delegate: {warning}"),
    }
}

fn command_status(args: StatusArgs) -> Result<()> {
    let _queue = agent_delegate::admission::view()?;
    agent_delegate::usage::load_prices(args.prices.as_deref())?;
    let store = RunStore::from_env()?;
    if args.json {
        let handle = args.handle.context("status --json requires a handle")?;
        let paths = forwarded_paths(&store, &handle, "status")?;
        if let Some(meta) = hosted_meta(&paths) {
            let mut object = agent_delegate::hosted::status_json(&paths.handle, &meta);
            if meta
                .hosted
                .as_ref()
                .is_some_and(|hosted| hosted.effective().state.is_final())
            {
                let result = agent_delegate::timeline::RunResult::read(
                    &agent_delegate::exchange::Stores::from_env(),
                    &paths,
                );
                object["message"] = serde_json::json!(result.message);
                object["message_unreadable"] = serde_json::json!(result.message_unreadable);
            }
            outln!("{}", serde_json::to_string(&object)?);
            return Ok(());
        }
        let signals = inspect_status(&store, &paths.handle)?;
        let state = agent_delegate::events::RunState::fold(
            &paths.handle,
            &agent_delegate::events::read_recorded(&paths)?,
        )?;
        let usage = agent_delegate::usage::run_usage(&paths);
        let budget = memory::budget()?;
        let capacity = agent_delegate::capacity::discover(&budget.slice);
        let pool = memory::pool(&capacity, &budget)?;
        let admission = memory::usage_status(&store, &pool)?;
        let host = memory::host(
            budget
                .host_reserve_bytes
                .unwrap_or_else(|| pool.default_host_reserve_bytes()),
        );
        let enforcement = enforcement_status(&capacity, &signals);
        let admission = serde_json::json!({
            "pool": pool,
            "runs": admission.runs,
            "held_bytes": admission.held_bytes,
            "working_set_bytes": admission.working_set_bytes,
            "unreadable": admission.unreadable,
            "host": host,
        });
        let meta = paths.read_meta()?;
        let mut object = serde_json::json!({
            "schema": "agent-delegate-status/6",
            "capacity": capacity,
            "admission": admission,
            "queue": agent_delegate::admission::local(&paths)?,
            "enforcement": enforcement,
            "signals": signals,
            "backend_session_file": signals.backend_session,
            "state": state,
            "usage": usage,
            "route": route_status(&paths, &meta),
        });
        if let Some(tier) = CodexServiceTier::recorded(&meta.argv) {
            object["service_tier_requested"] = serde_json::json!(tier.as_str());
        }
        if paths.read_exit_stored()?.is_some() {
            let result = agent_delegate::timeline::RunResult::read(
                &agent_delegate::exchange::Stores::from_env(),
                &paths,
            );
            object["message"] = serde_json::json!(result.message);
            object["message_unreadable"] = serde_json::json!(result.message_unreadable);
        }
        outln!("{}", serde_json::to_string(&object)?);
        return Ok(());
    }
    let paths = if let Some(handle) = args.handle {
        vec![forwarded_paths(&store, &handle, "status")?]
    } else {
        outln!("{}", render_memory_budget(&store));
        outln!(
            "admission: {}",
            serde_json::to_string(&agent_delegate::admission::view()?)?
        );
        store
            .list_paths()?
            .into_iter()
            .filter(|paths| match hosted_meta(paths) {
                Some(meta) => meta
                    .hosted
                    .is_some_and(|record| !record.effective().state.is_final()),
                None => matches!(paths.read_exit_stored(), Ok(None)),
            })
            .collect()
    };
    if paths.is_empty() {
        outln!("no open runs");
        return Ok(());
    }
    for paths in paths {
        if let Some(meta) = hosted_meta(&paths) {
            out!(
                "{}",
                agent_delegate::hosted::render_status(&paths.handle, &meta)
            );
            continue;
        }
        let inspection = inspect_status(&store, &paths.handle);
        match inspection {
            Ok(signals) => out!("{}", render_status(&signals)),
            Err(error) => outln!("handle: {}\nstatus: unavailable ({error:#})", paths.handle),
        }
        if let Ok(meta) = paths.read_meta() {
            if let Some(route) = render_route_status(&paths, &meta) {
                outln!("{route}");
            }
            if let Some(tier) = CodexServiceTier::recorded(&meta.argv) {
                outln!("requested service tier: {}", tier.as_str());
            }
        }
        if let Some(usage) = agent_delegate::usage::run_usage(&paths) {
            outln!("{}", agent_delegate::usage::render_run_usage(&usage));
        }
        if let Ok(state) = agent_delegate::events::read_recorded(&paths)
            .and_then(|events| agent_delegate::events::RunState::fold(&paths.handle, &events))
        {
            if let Some(exit) = state.exit {
                if exit["warnings"]
                    .as_array()
                    .is_some_and(|warnings| !warnings.is_empty())
                {
                    outln!(
                        "warnings: {}\npending background work: {}",
                        exit["warnings"],
                        exit["pending_background_work"]
                    );
                }
            }
        }
    }
    Ok(())
}

/// What this run's own record verifies about per-run enforcement, kept apart
/// from what discovery says the pool can enforce. A record that established
/// neither reads as unrecorded.
fn enforcement_status(
    capacity: &agent_delegate::capacity::Capacity,
    signals: &agent_delegate::StatusSignals,
) -> serde_json::Value {
    let memory = signals.memory.as_ref();
    let applied = memory.and_then(|memory| memory.applied);
    let state = match applied {
        Some(true) => "enforced",
        Some(false) => "unenforced",
        None => "unrecorded",
    };
    serde_json::json!({
        "state": state,
        "mechanism": memory.and_then(|memory| memory.mechanism),
        "applied": applied,
        "per_run_limits": applied,
        "pool": {
            "mechanism": capacity.mechanism,
            "per_run_limits": capacity.mechanism.enforces_per_run_limits(),
        },
        "run": memory.map(|memory| serde_json::json!({
            "mechanism": memory.mechanism,
            "applied": memory.applied,
            "effective_bytes": memory.effective_bytes,
            "enclosing_bytes": memory.enclosing_bytes,
        })),
    })
}

/// The mechanism that would bound the next launch, its capacity and
/// enforcement, what the live runs hold, and the host headroom.
fn render_memory_budget(store: &RunStore) -> String {
    let rendered = (|| -> Result<String> {
        let budget = memory::budget()?;
        let capacity = agent_delegate::capacity::discover(&budget.slice);
        let pool = memory::pool(&capacity, &budget)?;
        let usage = memory::usage_status(store, &pool)?;
        let host = memory::host(
            budget
                .host_reserve_bytes
                .unwrap_or_else(|| pool.default_host_reserve_bytes()),
        );
        Ok(format!(
            "{}; {}\n{}",
            capacity.render_memory(usage.runs, usage.held_bytes, Some(pool.budget_bytes)),
            host.render(),
            capacity.render_cpu()
        ))
    })();
    rendered.unwrap_or_else(|error| format!("memory: unavailable ({error:#})"))
}

/// The run record of a hosted run, or none for any other run.
fn hosted_meta(paths: &RunPaths) -> Option<RunMeta> {
    paths
        .read_meta()
        .ok()
        .filter(agent_delegate::hosted::is_hosted)
}

fn command_dash(args: DashArgs) -> Result<()> {
    use agent_delegate::dash;
    let store = RunStore::from_env()?;
    let session = match (args.all, args.caller_session) {
        (true, _) => None,
        (false, Some(session)) => Some(session),
        (false, None) => agent_delegate::events::capture_caller(None, None)
            .0
            .map(|caller| caller.session),
    };
    let scope = session.map_or(dash::Scope::All, dash::Scope::Caller);
    if args.once {
        out!("{}", dash::snapshot(&dash::rows(&store, &scope)));
        return Ok(());
    }
    dash::run_interactive(&store, &scope)
}

fn command_cancel(args: CancelArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = forwarded_paths(&store, &args.handle, "cancel")?;
    if !paths.meta.is_file() {
        bail!("unknown run handle {}", args.handle);
    }
    let command_id = args.command_id.unwrap_or_else(|| {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("cancel-{}-{nonce}", process::id())
    });
    let mut paths = paths;
    let mut outcome = cancel_through_reroutes(&paths, &command_id, args.reason.as_deref())?;
    // A run a reroute is carrying over ends into the run that continues its
    // work, which the cancel then reaches, through every reroute in progress.
    for _ in 0..agent_delegate::reroute::MAX_HOPS {
        if paths.read_exit()?.is_none() {
            break;
        }
        let deadline = Instant::now() + CANCEL_FORWARD_WAIT;
        match agent_delegate::reroute::settle(&store, &paths, Some(deadline))? {
            agent_delegate::reroute::Settled::To(next) if next.handle != paths.handle => {
                eprintln!(
                    "agent-delegate: {} was rerouted; the cancel acts on {}",
                    paths.handle, next.handle
                );
                paths = *next;
                outcome = cancel_through_reroutes(&paths, &command_id, args.reason.as_deref())?;
            }
            agent_delegate::reroute::Settled::Pending => {
                match agent_delegate::reroute::held_reroute(&paths) {
                    Some(notice) => eprintln!(
                        "agent-delegate: the cancel is recorded on the reroute, which carries it to the work. {}",
                        notice.text
                    ),
                    None => eprintln!(
                        "agent-delegate: {} is being rerouted and its handoff has not settled; the cancel is recorded on the reroute, which carries it to the work",
                        paths.handle
                    ),
                }
                break;
            }
            _ => break,
        }
    }
    if args.json {
        outln!("{}", serde_json::to_string(&outcome)?);
    } else {
        outln!(
            "handle: {}\ncommand id: {}\noutcome: {}",
            outcome.handle,
            outcome.command_id,
            outcome.outcome
        );
        if let Some(reason) = outcome.reason {
            outln!("reason: {reason}");
        }
    }
    Ok(())
}

/// How long a cancel waits for a reroute in progress to settle into the run
/// that continues the work.
const CANCEL_FORWARD_WAIT: Duration = Duration::from_secs(60);

/// Cancel the run at `paths`; a reroute carrying its work over records the
/// cancel as one of the work ([`agent_delegate::cancel_run`]).
fn cancel_through_reroutes(
    paths: &RunPaths,
    command_id: &str,
    reason: Option<&str>,
) -> Result<agent_delegate::CancelOutcome> {
    let outcome = agent_delegate::cancel_run(paths, command_id, reason)?;
    if let Some(exit) = paths.read_exit()? {
        record_arc_end(paths, &exit);
    }
    Ok(outcome)
}

/// The run `handle` names, through its forwards: the run doing its work now.
/// A handle that forwards is said so once, naming `command`.
fn forwarded_paths(store: &RunStore, handle: &str, command: &str) -> Result<RunPaths> {
    let resolved = agent_delegate::reroute::resolve(store, handle)?;
    resolved.note(command);
    Ok(resolved.paths)
}

/// The route in force and the run's route changes, for `status`, with a
/// reservation standing on the run and whether its handoff process is alive.
fn route_status(paths: &RunPaths, meta: &RunMeta) -> serde_json::Value {
    let record = agent_delegate::reroute::read(paths).unwrap_or_default();
    let reservation = record.reservation.as_ref().map(|reservation| {
        let mut value = serde_json::to_value(reservation).unwrap_or_default();
        value["handoff"] = serde_json::json!(handoff_state(paths));
        value["stage"] =
            serde_json::json!(agent_delegate::reroute::interruption_stage(paths, reservation).ok());
        value
    });
    serde_json::json!({
        "in_force": agent_delegate::reroute::RouteCoordinate::from(&meta.route),
        "changes": record.changes,
        "forwarded_from": record.forwarded_from,
        "forwarded_to": record.forwarded_to,
        "reservation": reservation,
        "abandoned": record.abandoned,
        "abandoned_reroute": agent_delegate::reroute::abandoned_reroute(paths).map(|notice| notice.json()),
        "held_reroute": agent_delegate::reroute::held_reroute(paths).map(|notice| notice.json()),
    })
}

/// `running` while a handoff process holds the run's route lock, else
/// `gone`.
fn handoff_state(paths: &RunPaths) -> &'static str {
    match agent_delegate::reroute::handoff_alive(paths) {
        Ok(false) => "gone",
        _ => "running",
    }
}

/// The human lines of [`route_status`], when the run's route ever changed.
fn render_route_status(paths: &RunPaths, meta: &RunMeta) -> Option<String> {
    let record = agent_delegate::reroute::read(paths).ok()?;
    let unrouted = meta
        .route
        .describe_unrouted()
        .map(|unrouted| format!("route: {unrouted}"));
    if record.changes.is_empty()
        && record.forwarded_from.is_none()
        && record.reservation.is_none()
        && record.abandoned.is_empty()
    {
        return unrouted;
    }
    let mut lines = vec![format!(
        "route in force: {}",
        agent_delegate::reroute::RouteCoordinate::from(&meta.route)
    )];
    if let Some(handle) = &record.forwarded_from {
        lines.push(format!("continues: {handle}"));
    }
    for change in &record.changes {
        let by = change
            .requester
            .as_ref()
            .map(|caller| format!(" by {}:{}", caller.harness, caller.session))
            .unwrap_or_default();
        let continued = change
            .continued_by
            .as_deref()
            .map(|handle| format!(" as {handle}"))
            .unwrap_or_default();
        lines.push(format!(
            "route change: {} {} -> {} on {}, {}{continued}{by}",
            change.at.to_rfc3339(),
            change.from,
            change.to,
            change.run,
            change.applied.as_str()
        ));
    }
    for abandoned in &record.abandoned {
        lines.push(format!(
            "reroute abandoned: {} by command {}: {}",
            abandoned.at.to_rfc3339(),
            abandoned.command_id,
            abandoned.reason
        ));
    }
    if let Some(notice) = agent_delegate::reroute::abandoned_reroute(paths) {
        lines.push(notice.text);
    }
    if let Some(reservation) = &record.reservation {
        let state = handoff_state(paths);
        let stage = agent_delegate::reroute::interruption_stage(paths, reservation).ok();
        lines.push(format!(
            "reroute reserved: {} by command {}, continuing as {}; run {}, handoff {state}",
            reservation.since.to_rfc3339(),
            reservation.command_id,
            reservation.label,
            stage.unwrap_or("unknown")
        ));
        if let Some(notice) = agent_delegate::reroute::held_reroute(paths) {
            lines.push(format!("  {}", notice.text));
        } else if state == "gone" && stage == Some("interrupting") {
            lines.push(format!(
                "  the run has not ended since the reroute interrupted it; `agent-delegate cancel {handle}` stops the work, and `agent-delegate reroute {handle} --command-id {}` withdraws the reroute",
                reservation.command_id,
                handle = paths.handle
            ));
        }
    }
    Some(lines.join("\n"))
}

fn control_command_id(prefix: &str) -> String {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{prefix}-{}-{nonce}", process::id())
}

fn print_control_outcome(
    outcome: &agent_delegate::control::ControlOutcome,
    json: bool,
) -> Result<()> {
    if json {
        outln!("{}", serde_json::to_string(outcome)?);
    } else {
        outln!(
            "handle: {}\ncommand id: {}\noutcome: {}",
            outcome.handle,
            outcome.command_id,
            outcome.outcome
        );
        if let Some(detail) = &outcome.detail {
            outln!("detail: {detail}");
        }
        if let Some(handle) = &outcome.new_handle {
            outln!("new handle: {handle}");
        }
        if let Some(notification) = &outcome.notification {
            outln!("watch: {notification}");
        }
        if let Some(rearm) = &outcome.rearm {
            outln!("rearm: {rearm}");
        }
        if !outcome.command_ids.is_empty() {
            outln!(
                "command ids: {}",
                serde_json::to_string(&outcome.command_ids)?
            );
        }
        if let Some(id) = &outcome.superseded_by {
            outln!("superseded by: {id}");
        }
    }
    Ok(())
}

fn command_steer(args: SteerArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = forwarded_paths(&store, &args.handle, "steer")?;
    if !paths.meta.is_file() {
        bail!("unknown run handle {}", args.handle);
    }
    let text = match (args.message, args.brief) {
        (Some(message), None) => message,
        (None, Some(path)) => read_brief(&path)?,
        _ => bail!("supply --message or --brief"),
    };
    let id = args
        .command_id
        .unwrap_or_else(|| control_command_id("steer"));
    print_control_outcome(
        &agent_delegate::control::request_steer(&paths, &id, &text)?,
        args.json,
    )
}

/// Set while a command prints its own account of a launch it makes, so the
/// launch's own lines are left out.
static QUIET_LAUNCH: AtomicBool = AtomicBool::new(false);

/// What `reroute` did, as its `--json` answer.
#[derive(Debug, Serialize)]
struct RerouteAnswer {
    handle: String,
    command_id: String,
    applied: agent_delegate::reroute::Applied,
    from: agent_delegate::reroute::RouteCoordinate,
    to: agent_delegate::reroute::RouteCoordinate,
    /// The route asked for, when the continuation could not start under it
    /// and runs the route it had.
    #[serde(skip_serializing_if = "Option::is_none")]
    requested: Option<agent_delegate::reroute::RouteCoordinate>,
    /// The run doing the work after the change.
    run: String,
    /// Why the change could not be applied on the live session.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    on_behalf_of: Option<String>,
    /// The outcome of the text delivered with a live change.
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

/// How long a reroute waits for another route change of the same run.
const ROUTE_LOCK_WAIT: Duration = Duration::from_secs(180);
/// How long a reroute waits for its continuation to be bound once its
/// handoff process ended without binding it.
const HANDOFF_SETTLE_WAIT: Duration = Duration::from_secs(120);

impl RerouteAnswer {
    /// The answer a recorded change gives, for the run named `handle`.
    fn of(change: &agent_delegate::reroute::RouteChange, handle: &str) -> Self {
        Self {
            handle: change.run.clone(),
            command_id: change.command_id.clone(),
            applied: change.applied,
            from: change.from.clone(),
            to: change.to.clone(),
            requested: change.requested.clone(),
            run: change
                .continued_by
                .clone()
                .unwrap_or_else(|| handle.to_owned()),
            reason: change.reason.clone(),
            on_behalf_of: change.on_behalf_of.clone(),
            message: None,
        }
    }
}

fn command_reroute(args: RerouteArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let resolved = agent_delegate::reroute::resolve(&store, &args.handle)?;
    resolved.note("reroute");
    let paths = resolved.paths;
    if !paths.meta.is_file() {
        bail!("unknown run handle {}", args.handle);
    }
    let command_id = args
        .command_id
        .clone()
        .unwrap_or_else(|| control_command_id("reroute"));
    let answer = match recorded_reroute(&store, &args.handle, &command_id)? {
        Some(answer) => answer,
        None => reroute_once(&store, &args, &paths, &command_id)?,
    };
    if args.json {
        outln!("{}", serde_json::to_string(&answer)?);
    } else {
        outln!("handle: {}", answer.handle);
        outln!("command id: {}", answer.command_id);
        outln!("applied: {}", answer.applied.as_str());
        outln!("route: {} -> {}", answer.from, answer.to);
        if let Some(requested) = &answer.requested {
            outln!("requested: {requested}");
        }
        if let Some(reason) = &answer.reason {
            outln!("not live: {reason}");
        }
        if answer.run != answer.handle {
            outln!("forwarded to: {}", answer.run);
            let new_paths = store.paths(&answer.run)?;
            outln!("log: {}", one_line(&new_paths.log.display().to_string()));
        }
        if let Some(subject) = &answer.on_behalf_of {
            outln!("on behalf of: {subject}");
        }
        if let Some(message) = &answer.message {
            outln!("message: {message}");
        }
    }
    Ok(())
}

/// What command `command_id` did to the run `handle` names, when it already
/// ran: a repeated reroute answers its recorded change.
fn recorded_reroute(
    store: &RunStore,
    handle: &str,
    command_id: &str,
) -> Result<Option<RerouteAnswer>> {
    let resolved = agent_delegate::reroute::resolve(store, handle)?;
    let record = agent_delegate::reroute::read(&resolved.paths)?;
    Ok(record
        .changes
        .iter()
        .rev()
        .find(|change| {
            change.command_id == command_id
                && change.applied != agent_delegate::reroute::Applied::Partial
        })
        .map(|change| RerouteAnswer::of(change, &resolved.paths.handle)))
}

/// Carry out one reroute of the run at `paths`, holding its route lock
/// throughout, so route changes of one run happen one at a time.
fn reroute_once(
    store: &RunStore,
    args: &RerouteArgs,
    paths: &RunPaths,
    command_id: &str,
) -> Result<RerouteAnswer> {
    let lock =
        agent_delegate::reroute::RouteLock::acquire(paths, Instant::now() + ROUTE_LOCK_WAIT)?;
    if let Some(reservation) = agent_delegate::reroute::read(paths)?.reservation {
        if reservation.command_id == command_id {
            // The same command, repeated once its handoff is gone: conclude
            // its reservation, withdrawing one whose run never ended.
            return match agent_delegate::reroute::conclude(paths, &lock, true)? {
                agent_delegate::reroute::Forward::To(_) => {
                    settled_reroute(store, paths, command_id)
                }
                _ => match agent_delegate::reroute::abandoned_reroute(paths) {
                    Some(notice) => bail!("{}", notice.text),
                    None => bail!(
                        "run {} was not rerouted: {}",
                        paths.handle,
                        abandoned_reason(paths, command_id)
                            .unwrap_or_else(|| "its reservation was withdrawn".to_owned())
                    ),
                },
            };
        }
        match agent_delegate::reroute::recover(paths, &lock)? {
            agent_delegate::reroute::Forward::None => {}
            agent_delegate::reroute::Forward::To(next) => bail!(
                "refused: run {} was rerouted by command {} and forwards to {next}; reroute {next} instead",
                paths.handle,
                reservation.command_id
            ),
            agent_delegate::reroute::Forward::Pending => bail!(
                "refused: run {} is being rerouted by command {}; reroute the run it forwards to once it does",
                paths.handle,
                reservation.command_id
            ),
        }
    }
    let meta = paths.read_meta()?;
    let backend = parse_backend(&meta.backend)?;
    let route = reroute_route(args, paths, &meta, backend)?;
    let coordinate = reroute_coordinate(args, &meta, &route)?;
    let message = match (&args.message, &args.brief) {
        (Some(message), _) => Some(message.clone()),
        (None, Some(path)) => Some(read_brief(path)?),
        (None, None) => None,
    };
    let (requester, _) = agent_delegate::events::capture_caller(
        args.caller_harness.as_deref(),
        args.caller_session.as_deref(),
    );
    let trailer = coordinate.as_ref().and_then(|new| {
        meta.arc
            .as_ref()
            .and_then(|arc| arc.on_behalf_of.as_deref())
            .filter(|old| *old != new)
            .map(|old| (old.to_owned(), new.clone()))
    });
    let mut reservation = agent_delegate::reroute::Reservation {
        command_id: command_id.to_owned(),
        since: Utc::now(),
        label: agent_delegate::reroute::continuation_label(&meta.label, &paths.handle, command_id),
        interrupt: format!("{command_id}-interrupt"),
        route: serde_json::to_value(&route)?,
        selection: reroute_selection(args),
        requester: requester.clone(),
        reason: String::new(),
        on_behalf_of: coordinate.clone(),
        trailer: trailer.clone(),
        message: message.clone(),
        cancel: None,
        held: None,
    };
    // Everything an interrupt-and-resume continuation needs is established
    // before the first command that can change the backend, so a live
    // switch the backend does not take always has it to fall back on: its
    // session, its sandbox, an effort or model the backend cannot run, and
    // the memory pool's admission, which the continuation takes over from
    // the run it replaces.
    let session_id = continuation_session(paths, &meta)?;
    let (plan, brief) = continuation_plan(paths, &meta, &reservation, &route, &session_id)?;
    build_invocation(&plan, &brief, None)?;
    check_continuation_admission(store, &plan)?;
    reservation.reason = match agent_delegate::control::live_reroute_unavailable(paths)? {
        None => match reroute_live(
            paths,
            &meta,
            &route,
            command_id,
            requester,
            coordinate,
            trailer,
            message.as_deref(),
        )? {
            Ok(answer) => return Ok(answer),
            Err(reason) => reason,
        },
        Some(reason) => reason,
    };
    agent_delegate::reroute::reserve(paths, reservation)?;
    hand_off(store, paths, command_id, lock)
}

/// The route-selection arguments of `args`, as `resume` takes them.
fn reroute_selection(args: &RerouteArgs) -> Vec<String> {
    let mut words = Vec::new();
    if let Some(variant) = &args.variant {
        words.extend(["--variant".to_owned(), variant.clone()]);
    }
    let directed = &args.directed;
    for (flag, value) in [
        ("--model", &directed.model),
        ("--effort", &directed.effort),
        ("--provider", &directed.provider),
        ("--reason", &directed.reason),
    ] {
        if let Some(value) = value {
            words.extend([flag.to_owned(), value.clone()]);
        }
    }
    for (flag, set) in [
        ("--allow-experimental", args.allow_experimental),
        ("--operator-named", args.operator_named),
        ("--allow-cross-pool", args.allow_cross_pool),
    ] {
        if set {
            words.push(flag.to_owned());
        }
    }
    words
}

/// Start the handoff of `command_id`'s reservation of `paths` and answer how
/// it settled: forwarded to its continuation, or withdrawn with its reason.
fn hand_off(
    store: &RunStore,
    paths: &RunPaths,
    command_id: &str,
    lock: agent_delegate::reroute::RouteLock,
) -> Result<RerouteAnswer> {
    let mut child = agent_delegate::reroute::spawn_handoff(paths, command_id, &lock)?;
    let status = child.wait().context("wait for the reroute handoff")?;
    drop(lock);
    let deadline = Instant::now() + HANDOFF_SETTLE_WAIT;
    loop {
        match agent_delegate::reroute::forward(paths)? {
            agent_delegate::reroute::Forward::To(_) => {
                return settled_reroute(store, paths, command_id);
            }
            agent_delegate::reroute::Forward::None => {
                if let Some(notice) = agent_delegate::reroute::abandoned_reroute(paths) {
                    bail!("{}", notice.text);
                }
                let why = abandoned_reason(paths, command_id)
                    .unwrap_or_else(|| format!("its handoff process ended with {status}"));
                bail!("run {} was not rerouted: {why}", paths.handle);
            }
            agent_delegate::reroute::Forward::Pending if Instant::now() >= deadline => {
                if let Some(notice) = agent_delegate::reroute::held_reroute(paths) {
                    bail!("{}", notice.text);
                }
                bail!(
                "run {handle}'s reroute has not settled: the run has not ended since the reroute interrupted it, and its reservation stands until it does. `agent-delegate cancel {handle}` stops the work; repeating `agent-delegate reroute {handle} --command-id {command_id}` withdraws the reroute and leaves the run its route",
                handle = paths.handle,
            )
            }
            agent_delegate::reroute::Forward::Pending => thread::sleep(Duration::from_millis(50)),
        }
    }
}

/// The answer of `command_id`'s reroute of `paths`, which forwards.
fn settled_reroute(store: &RunStore, paths: &RunPaths, command_id: &str) -> Result<RerouteAnswer> {
    recorded_reroute(store, &paths.handle, command_id)?.with_context(|| {
        format!(
            "run {} forwards, but not by command {command_id}",
            paths.handle
        )
    })
}

/// The reason recorded when `command_id`'s reservation of `paths` was
/// withdrawn.
fn abandoned_reason(paths: &RunPaths, command_id: &str) -> Option<String> {
    agent_delegate::events::read(paths)
        .ok()?
        .into_iter()
        .rev()
        .find(|event| event.kind == "forward-abandoned" && event.data["command_id"] == command_id)
        .and_then(|event| event.data["reason"].as_str().map(str::to_owned))
}

/// The route `args` names for the run, resolved or validated through
/// routing, after the refusals that leave the run untouched.
fn reroute_route(
    args: &RerouteArgs,
    paths: &RunPaths,
    meta: &RunMeta,
    backend: Backend,
) -> Result<Route> {
    let handle = &paths.handle;
    if agent_delegate::hosted::is_hosted(meta) {
        bail!("refused: run {handle} is hosted; its provider session's route was fixed when it was created, and a new route is a new run --hosted");
    }
    if paths.read_exit()?.is_some() {
        bail!("refused: run {handle} has ended; resume its session under the new route instead: agent-delegate resume {handle} --variant VARIANT --brief FILE");
    }
    if meta.lifecycle.as_ref().is_some_and(|lifecycle| {
        lifecycle.state == agent_delegate::WorkerLifecycleState::AwaitingContext
    }) {
        bail!("refused: run {handle} is a queued computer-use follow-up that has not started; cancel it and queue it again under the new route");
    }
    if meta.lifecycle.is_some() {
        bail!("refused: run {handle} is a computer-use round in flight, whose route holds for the round; let it end, then resume it under the new route");
    }
    if meta.codex_daemon.is_some() {
        bail!("refused: run {handle} is a shared-daemon Codex turn, which cannot be resumed and whose interrupt can leave tools running; cancel it and start a new run under the new route");
    }
    if agent_delegate::admission::queued(paths) {
        bail!(
            "refused: run {handle} is queued for admission; cancel it and launch the desired route"
        );
    }
    if let Some(command) = agent_delegate::control::queued_follow_up(paths)? {
        bail!("refused: run {handle} has a follow-up queued ({command}) that resumes its session when it ends; let the follow-up run, then reroute the run it starts, or cancel the run and resume it under the new route");
    }
    if let Some(requested) = args.backend {
        if requested != backend {
            bail!("refused: run {handle} runs on {backend}, and a route change keeps the backend: another backend cannot continue its session; start a new run there instead");
        }
    }
    let base = meta
        .route
        .base_profile
        .clone()
        .unwrap_or_else(|| split_profile(&meta.route.profile).0.to_owned());
    let directed = names_selection(&args.directed, args.variant.as_deref())?;
    let author = (!directed && base == "review")
        .then_some(meta.route.author.as_deref())
        .flatten();
    let route = requested_follow_route(
        &base,
        backend,
        &args.directed,
        args.variant.as_deref(),
        SelectionOptIns {
            allow_experimental: args.allow_experimental,
            operator_named: args.operator_named,
            allow_cross_pool: args.allow_cross_pool,
        },
        author,
        Some(&meta.route),
    )?;
    if route.provider != meta.route.provider {
        bail!(
            "refused: {}#{} is paid by {}, and run {handle} runs under {}; a route change keeps the provider",
            route.model,
            route.effort,
            route.provider,
            meta.route.provider
        );
    }
    if route.model == meta.route.model && route.effort == meta.route.effort {
        bail!(
            "refused: run {handle} already runs {}#{}",
            route.model,
            route.effort
        );
    }
    Ok(route)
}

/// The Arc coordinate an Arc-bound run's later commits carry: the one given,
/// else its subject rewritten to the new route.
fn reroute_coordinate(args: &RerouteArgs, meta: &RunMeta, route: &Route) -> Result<Option<String>> {
    let Some(arc) = meta.arc.as_ref() else {
        if args.on_behalf_of.is_some() {
            bail!("refused: --on-behalf-of names the Arc coordinate of an Arc-bound run, and this run has no Arc subject");
        }
        return Ok(None);
    };
    if let Some(given) = &args.on_behalf_of {
        return Ok(Some(given.clone()));
    }
    let Some(subject) = arc.on_behalf_of.as_deref() else {
        return Ok(None);
    };
    agent_delegate::reroute::rewrite_coordinate(subject, &meta.route, route)
        .map(Some)
        .with_context(|| {
            format!(
                "refused: the run's Arc subject {subject} does not name its route {}#{}; pass --on-behalf-of with the coordinate its commits carry after the change",
                meta.route.model, meta.route.effort
            )
        })
}

/// Apply `route` on the run's live session, roll its Arc dispatch over to
/// the new coordinate, and deliver the notice and message.
#[allow(clippy::too_many_arguments)]
fn reroute_live(
    paths: &RunPaths,
    meta: &RunMeta,
    route: &Route,
    command_id: &str,
    requester: Option<agent_delegate::events::Caller>,
    coordinate: Option<String>,
    trailer: Option<(String, String)>,
    message: Option<&str>,
) -> Result<std::result::Result<RerouteAnswer, String>> {
    let outcome = agent_delegate::control::request_live_reroute(
        paths,
        command_id,
        route,
        requester,
        coordinate.clone(),
    )?;
    if outcome.outcome != "applied" {
        return Ok(Err(format!(
            "the live switch was {}: {}",
            outcome.outcome,
            outcome.detail.unwrap_or_default()
        )));
    }
    roll_arc_dispatch(paths, route, coordinate.as_deref());
    let notice = (trailer.is_some() || message.is_some()).then(|| {
        agent_delegate::reroute::continuation_brief(
            &meta.route,
            route,
            false,
            trailer
                .as_ref()
                .map(|(old, new)| (old.as_str(), new.as_str())),
            message,
        )
    });
    let delivered = notice.map(|text| {
        match agent_delegate::control::request_steer(paths, &format!("{command_id}-notice"), &text)
        {
            Ok(steer) => match steer.detail {
                Some(detail) => format!("{}: {detail}", steer.outcome),
                None => steer.outcome,
            },
            Err(error) => format!("not delivered: {error:#}"),
        }
    });
    Ok(Ok(RerouteAnswer {
        handle: paths.handle.clone(),
        command_id: command_id.to_owned(),
        applied: agent_delegate::reroute::Applied::Live,
        from: (&meta.route).into(),
        to: route.into(),
        requested: None,
        run: paths.handle.clone(),
        reason: None,
        on_behalf_of: coordinate,
        message: delivered,
    }))
}

/// End the run's Arc dispatch at a live route change and dispatch and bind
/// a new one under `coordinate`, so each commit's covering dispatch names
/// the route that wrote it. Best effort, as every Arc ceremony.
fn roll_arc_dispatch(paths: &RunPaths, route: &Route, coordinate: Option<&str>) {
    let Ok(meta) = paths.read_meta() else {
        return;
    };
    let Some(arc) = meta.arc.clone() else {
        return;
    };
    if arc.end_recorded || !matches!(paths.claim_arc_end(), Ok(true)) {
        return;
    }
    let repo = if meta.repo.as_os_str().is_empty() {
        meta.cwd.clone()
    } else {
        meta.repo.clone()
    };
    if let Some(dispatch) = arc.dispatch_event_id.as_deref() {
        agent_delegate::record_end(
            &repo,
            arc.main_checkout.as_deref(),
            dispatch,
            agent_delegate::ArcOutcome::Stopped,
            Some("route-changed"),
            arc.on_behalf_of.as_deref(),
        );
    }
    let options = ArcOptions {
        change: arc.change.clone(),
        journal: arc.journal.clone(),
        on_behalf_of: coordinate.map(str::to_owned).or(arc.on_behalf_of.clone()),
    };
    let dispatch = record_dispatch(route, &repo, &options, &paths.handle);
    let recorded = paths.modify_meta(|meta| {
        if let Some(arc) = meta.arc.as_mut() {
            arc.dispatch_event_id = dispatch.clone();
            arc.on_behalf_of = options.on_behalf_of.clone();
            arc.bind_event_id = None;
            arc.bound_session = None;
            arc.bind_failure = None;
            arc.end_recorded = false;
        }
    });
    paths.release_arc_end();
    paths.release_arc_bind();
    if recorded.is_err() {
        eprintln!(
            "warning: arc-dispatch-result-unrecorded: run {}",
            paths.handle
        );
        return;
    }
    bind_identified_executor(paths);
}

/// The backend session a continuation of the run resumes, recorded on the
/// run once read from its log.
fn continuation_session(paths: &RunPaths, meta: &RunMeta) -> Result<String> {
    if let Some(session_id) = meta.session_id.clone() {
        return Ok(session_id);
    }
    let session_id = agent_delegate::logged_session_id(paths).with_context(|| {
        format!(
            "refused: run {} has no backend session yet to resume; reroute it once its session is identified",
            paths.handle
        )
    })?;
    paths.modify_meta(|meta| {
        meta.session_id.get_or_insert_with(|| session_id.clone());
    })?;
    Ok(session_id)
}

/// The launch that continues the run at `paths` under `route`: its backend
/// session resumed, inheriting repository, sandbox, memory cap, Arc subject,
/// caller and consumer, with the reservation's brief. The completion watch
/// is handed over when the continuation is bound.
fn continuation_plan(
    paths: &RunPaths,
    meta: &RunMeta,
    reservation: &agent_delegate::reroute::Reservation,
    route: &Route,
    session_id: &str,
) -> Result<(LaunchPlan, String)> {
    let backend = parse_backend(&meta.backend)?;
    let sandbox = recorded_sandbox(backend, meta)?;
    check_preconditions(
        backend,
        sandbox,
        &meta.repo,
        true,
        recorded_clean_room(meta),
    )?;
    let (memory, budget) = memory::selected_continuing(None, meta.memory.as_ref())?;
    let requested = reservation.route()?;
    let taken = route.model == requested.model && route.effort == requested.effort;
    let brief = if taken {
        agent_delegate::reroute::continuation_brief(
            &meta.route,
            route,
            true,
            reservation
                .trailer
                .as_ref()
                .map(|(old, new)| (old.as_str(), new.as_str())),
            reservation.message.as_deref(),
        )
    } else {
        agent_delegate::reroute::kept_route_brief(&requested, reservation.message.as_deref())
    };
    let arc = meta.arc.as_ref().map(|arc| ArcOptions {
        change: arc.change.clone(),
        journal: arc.journal.clone(),
        on_behalf_of: if taken {
            reservation
                .on_behalf_of
                .clone()
                .or(arc.on_behalf_of.clone())
        } else {
            arc.on_behalf_of.clone()
        },
    });
    let plan = LaunchPlan {
        attachments: Vec::new(),
        codex_daemon: false,
        service_tier: CodexServiceTier::recorded(&meta.argv),
        memory,
        budget,
        // Admission was checked before the run was interrupted; the
        // continuation takes over what the run it replaces held.
        memory_overcommit: true,
        no_wait: false,
        priority: 0,
        caller: meta.caller.clone(),
        caller_candidates: meta.caller_candidates.clone(),
        consumer: meta.consumer.clone(),
        route: route.clone(),
        backend,
        repo: meta.repo.clone(),
        sandbox,
        pi_options: recorded_pi_options(meta),
        operation: OperationPlan::Resume {
            session_id: session_id.to_owned(),
        },
        mode: RunMode::Resume,
        label: reservation.label.clone(),
        parent_handle: Some(paths.handle.clone()),
        rerouted_from: None,
        first_output_timeout_secs: if meta.first_output_timeout_secs == 0 {
            default_first_output_timeout(backend.as_str())
        } else {
            meta.first_output_timeout_secs
        },
        stall_after_secs: meta.stall_after_secs,
        round_timeout_secs: None,
        playground: None,
        arc,
        context: None,
        queue_parent: None,
        supersedes: None,
        steerable: false,
        no_steerable: agent_delegate::control::steer_support(meta).is_none(),
        arm_watch: false,
    };
    Ok((plan, brief))
}

/// Refuse a continuation the memory pool would not admit now for reasons the
/// interrupted run's own charge does not explain: unreadable counters,
/// pressure, host headroom, or a pool already over budget without it.
fn check_continuation_admission(store: &RunStore, plan: &LaunchPlan) -> Result<()> {
    let capacity = agent_delegate::capacity::discover(plan.memory.slice());
    let pool = memory::pool(&capacity, &plan.budget)?;
    let usage = memory::usage_status(store, &pool)?;
    let host = memory::host(
        plan.memory
            .host_reserve_bytes
            .unwrap_or_else(|| pool.default_host_reserve_bytes()),
    );
    memory::admit(&pool, &usage, &host, 0, false)
        .map(|_| ())
        .context(
        "refused: a continuation of the run would not be admitted, so its route was not changed",
    )
}

/// Exit at `step` when the build asks for it, or hold there while a file
/// exists, so tests can end or pause a handoff at each of its steps:
/// `AGENT_DELEGATE_REROUTE_FAULT=STEP` exits, and
/// `AGENT_DELEGATE_REROUTE_HOLD=STEP:FILE` waits while `FILE` exists.
#[cfg(debug_assertions)]
fn handoff_fault(step: &str) {
    if std::env::var("AGENT_DELEGATE_REROUTE_FAULT").as_deref() == Ok(step) {
        std::process::exit(70);
    }
    if let Some(file) = std::env::var("AGENT_DELEGATE_REROUTE_HOLD")
        .ok()
        .and_then(|hold| hold.strip_prefix(&format!("{step}:")).map(PathBuf::from))
    {
        while file.exists() {
            thread::sleep(Duration::from_millis(20));
        }
    }
}

#[cfg(not(debug_assertions))]
fn handoff_fault(_step: &str) {}

/// Carry a reserved reroute of the run in `run_dir` over to its
/// continuation: interrupt the run, launch the continuation under the
/// reserved route, or under the run's own route when that launch fails, and
/// bind it. The route lock is inherited from the process that started this
/// one and held to the end, so no reader concludes the reservation while a
/// launch of it is in progress. A cancel that reached the reservation, or a
/// run that ended otherwise, withdraws it.
fn reroute_handoff(run_dir: &Path, command_id: &str) -> Result<()> {
    let lock = agent_delegate::reroute::RouteLock::inherited()?
        .context("a reroute handoff runs only under the route lock it inherits")?;
    let (store, paths) = agent_delegate::reroute::handoff_run(run_dir)?;
    let Some(reservation) = agent_delegate::reroute::reservation(&paths, command_id)? else {
        return Ok(());
    };
    handoff_fault("reserved");
    if let Some(intent) = &reservation.cancel {
        agent_delegate::reroute::abandon(
            &paths,
            command_id,
            &format!(
                "cancel {} stopped the work while it was rerouted",
                intent.command_id
            ),
        );
        return Ok(());
    }
    if paths.read_exit()?.is_none() {
        if let Err(error) =
            agent_delegate::cancel_run(&paths, &reservation.interrupt, Some("reroute"))
        {
            eprintln!("agent-delegate: interrupt run {}: {error:#}", paths.handle);
        }
    }
    let Some(exit) = paths.read_exit()? else {
        agent_delegate::reroute::abandon(
            &paths,
            command_id,
            "the run did not end when the reroute interrupted it, and keeps its route",
        );
        return Ok(());
    };
    if !agent_delegate::reroute::interrupted_by_reroute(&paths, &reservation)? {
        if agent_delegate::reroute::recover(&paths, &lock)?
            == agent_delegate::reroute::Forward::None
        {
            if let Some(why) = abandoned_reason(&paths, command_id) {
                eprintln!("agent-delegate: {why}");
            }
        }
        return Ok(());
    }
    record_arc_end(&paths, &exit);
    handoff_fault("interrupted");
    let Some(reservation) = agent_delegate::reroute::reservation(&paths, command_id)? else {
        return Ok(());
    };
    if let Some(intent) = &reservation.cancel {
        agent_delegate::reroute::abandon(
            &paths,
            command_id,
            &format!(
                "cancel {} stopped the work while it was rerouted",
                intent.command_id
            ),
        );
        return Ok(());
    }
    let meta = paths.read_meta()?;
    let session_id = continuation_session(&paths, &meta)?;
    let requested = reservation.route()?;
    // A failed launch whose memory scope could not be shown empty holds the
    // reservation: nothing else is launched beside it and it is not
    // abandoned.
    let held = std::cell::RefCell::new(None);
    let launch = |route: &Route| {
        QUIET_LAUNCH.store(true, AtomicOrdering::SeqCst);
        let started = continuation_plan(&paths, &meta, &reservation, route, &session_id).and_then(
            |(plan, brief)| start_plan(&store, plan, brief, format!("reroute {command_id}")),
        );
        QUIET_LAUNCH.store(false, AtomicOrdering::SeqCst);
        // A launch that failed partway may have left a run under the
        // reservation's label: one whose launch completed is the
        // continuation, and one that did not is ended, so nothing waits on
        // it and no second launch starts beside a live one.
        started.or_else(|error| {
            let reason = format!("the continuation's launch failed: {error:#}");
            let deadline = Instant::now() + HANDOFF_SETTLE_WAIT;
            loop {
                let candidates =
                    agent_delegate::reroute::labelled_continuations(&paths, &reservation.label)?;
                match agent_delegate::reroute::settle_launches(
                    &paths,
                    candidates,
                    &reservation,
                    &reason,
                )? {
                    agent_delegate::reroute::Launches::Continuation(next) => return Ok(*next),
                    agent_delegate::reroute::Launches::None => return Err(error),
                    agent_delegate::reroute::Launches::InProgress
                        if Instant::now() >= deadline =>
                    {
                        return Err(error.context(
                            "a supervisor of the failed launch did not settle; the reservation stands",
                        ))
                    }
                    agent_delegate::reroute::Launches::InProgress => {
                        thread::sleep(Duration::from_millis(50))
                    }
                    agent_delegate::reroute::Launches::ScopeHeld(scope) => {
                        *held.borrow_mut() = Some(scope);
                        return Err(error);
                    }
                }
            }
        })
    };
    let started = launch(&requested).or_else(|error| {
        if held.borrow().is_some() {
            return Err((error, anyhow::anyhow!("not attempted")));
        }
        eprintln!(
            "agent-delegate: the continuation of run {} could not start under {}#{}: {error:#}; resuming it under its own route",
            paths.handle, requested.model, requested.effort
        );
        launch(&meta.route).map_err(|fallback| (error, fallback))
    });
    let next = match started {
        Ok(next) => next,
        Err(_) if held.borrow().is_some() => {
            if let Some(scope) = held.take() {
                agent_delegate::reroute::hold(&paths, command_id, scope)?;
            }
            if let Some(notice) = agent_delegate::reroute::held_reroute(&paths) {
                eprintln!("agent-delegate: {}", notice.text);
            }
            return Ok(());
        }
        Err((error, fallback)) => {
            agent_delegate::reroute::abandon(
                &paths,
                command_id,
                &format!(
                    "the run was interrupted, and its session could not be resumed under {}#{} ({error:#}) nor under its own route ({fallback:#})",
                    requested.model, requested.effort
                ),
            );
            return Ok(());
        }
    };
    handoff_fault("launched");
    agent_delegate::reroute::complete(&paths, &next, &reservation)?;
    drop(lock);
    Ok(())
}

fn command_follow_up_control(args: FollowUpControlArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = store.paths(&args.handle)?;
    if !paths.meta.is_file() {
        bail!("unknown run handle {}", args.handle);
    }
    let brief = read_brief(&args.brief)?;
    let id = args
        .command_id
        .unwrap_or_else(|| control_command_id("follow-up"));
    print_control_outcome(
        &agent_delegate::control::request_follow_up_with_images(
            &paths,
            &id,
            &brief,
            args.supersedes.as_deref(),
            args.author.as_deref(),
            &args.attachments,
        )?,
        args.json,
    )
}

fn command_close(args: CloseArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = store.paths(&args.handle)?;
    close_computer_use_playground(&paths)?;
    let resource = paths
        .read_meta()?
        .lifecycle
        .and_then(|lifecycle| lifecycle.playground);
    match resource {
        Some(resource) => {
            outln!("playground: {}", resource.state.as_str());
            outln!("playground id: {}", resource.id);
        }
        None => outln!("no playground resource for {}", paths.handle),
    }
    Ok(())
}

fn command_watch(args: WatchArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = store.paths(&args.handle)?;
    if !paths.dir.is_dir() || !paths.meta.is_file() {
        bail!("unknown run handle {}", args.handle);
    }
    agent_delegate::hosted::refuse_unwatched(&paths, "watch")?;
    let meta = paths.read_meta()?;
    if let Some(consumer) = meta.consumer.as_ref().filter(|consumer| {
        !agent_delegate::events::delivers_to(Some(consumer), "codex", &args.notify)
    }) {
        bail!(
            "run {} reports its completion to consumer {consumer}, not to codex:{}",
            paths.handle,
            args.notify
        );
    }
    let result = arm_completion_watch(&paths, &args.notify, args.rearm)?;
    if args.json {
        let (outcome, watch) = match &result {
            WatchArmResult::Armed(watch) => ("armed", watch),
            WatchArmResult::Existing(watch) => ("existing", watch),
        };
        let object = serde_json::json!({
            "schema": "agent-delegate-watch/1",
            "handle": paths.handle,
            "outcome": outcome,
            "watch_state": render_completion_watch(watch),
            "watch_record": paths.completion_watch,
            "collect": format!("agent-delegate wait {}", paths.handle),
        });
        outln!("{}", serde_json::to_string(&object)?);
        return Ok(());
    }
    match result {
        WatchArmResult::Armed(watch) => {
            outln!("watch armed: {}", paths.handle);
            outln!("watch state: {}", render_completion_watch(&watch));
            outln!("watch record: {}", paths.completion_watch.display());
            outln!("collect: agent-delegate wait {}", paths.handle);
        }
        WatchArmResult::Existing(watch) => {
            outln!("watch already recorded: {}", paths.handle);
            outln!("watch state: {}", render_completion_watch(&watch));
            outln!("collect: agent-delegate wait {}", paths.handle);
        }
    }
    Ok(())
}

struct WaitGuardian {
    child: Child,
    stdin: Option<ChildStdin>,
}

impl WaitGuardian {
    /// The guardian runs in its own user unit, so a waiter killed together
    /// with its unit still has its hangup observed and the run cancelled.
    fn spawn(paths: &RunPaths) -> Result<Self> {
        use std::os::unix::process::CommandExt;
        let mut child = agent_delegate::spawn_helper(
            paths,
            "wait guardian",
            &format!("agent-delegate-wait-{}-{}", paths.handle, process::id()),
            &std::env::current_exe()?,
            |command| {
                command
                    .args(["__wait_guardian", "--run-dir"])
                    .arg(&paths.dir)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::from(
                        fs::OpenOptions::new().append(true).open(&paths.log)?,
                    ));
                unsafe {
                    command.pre_exec(|| {
                        if libc::setsid() < 0 {
                            Err(io::Error::last_os_error())
                        } else {
                            Ok(())
                        }
                    });
                }
                Ok(())
            },
        )
        .context("spawn wait guardian")?;
        let stdin = child.stdin.take().context("open wait guardian pipe")?;
        Ok(Self {
            child,
            stdin: Some(stdin),
        })
    }
}

impl Drop for WaitGuardian {
    fn drop(&mut self) {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"done");
        }
        let _ = self.child.wait();
    }
}

fn run_wait_guardian(run_dir: &Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    let handle = run_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid guardian run directory")?;
    let paths = RunStore::from_env()?.paths(handle)?;
    if paths.dir != run_dir {
        bail!("guardian run directory does not match the run store");
    }
    let monitor = agent_delegate::events::EventMonitor::new(
        run_dir.parent().context("run directory has no parent")?,
    )?;
    monitor.watch(run_dir)?;
    let stdin = io::stdin();
    loop {
        if paths.read_exit()?.is_some() {
            return Ok(());
        }
        let mut fds = [
            libc::pollfd {
                fd: stdin.as_raw_fd(),
                events: libc::POLLIN | libc::POLLHUP,
                revents: 0,
            },
            libc::pollfd {
                fd: monitor.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error).context("watch wait guardian inputs");
        }
        if paths.read_exit()?.is_some() {
            return Ok(());
        }
        if fds[0].revents != 0 {
            let mut byte = [0u8; 1];
            if stdin.lock().read(&mut byte)? == 0 && paths.read_exit()?.is_none() {
                let id = format!("hangup-{}-{}", process::id(), Utc::now().timestamp_micros());
                let _ = agent_delegate::cancel_run(
                    &paths,
                    &id,
                    Some("waiter ended before terminal result"),
                );
            }
            return Ok(());
        }
        if fds[1].revents != 0 {
            let _ = monitor.wait_until(Some(Instant::now()))?;
        }
    }
}

/// An expired `--timeout`, distinct from any status a child can report and
/// matching the convention of the `timeout(1)` utility.
const WAIT_TIMEOUT_EXIT: i32 = 124;

/// A first-artifact stall reported without killing the child. It is separate
/// from an expired `--timeout` because the two say different things: a stall
/// means the run never started and may be rerouted, while a timeout means the
/// caller stopped watching a run that is still going.
const WAIT_STALL_EXIT: i32 = 125;

/// A watched wait refusal is a tool outcome, not a child outcome. Children
/// remain free to exit with status 3, so callers use the typed stderr object to
/// distinguish the two results.
const WAIT_WATCH_REFUSAL_EXIT: i32 = 3;

#[derive(Debug, Serialize)]
struct WaitRefusal {
    schema: &'static str,
    kind: &'static str,
    handle: String,
    notify_target: NotificationTarget,
    attempt: u32,
    child_status: Option<i32>,
    #[serde(rename = "override")]
    override_flag: &'static str,
}

fn current_codex_thread() -> Option<String> {
    std::env::var("CODEX_THREAD_ID")
        .ok()
        .filter(|thread| !thread.is_empty())
}

fn report_watch_uncertainty(handle: &str, detail: String, last_diagnostic: &mut Option<String>) {
    if last_diagnostic.as_deref() == Some(detail.as_str()) {
        return;
    }
    eprintln!("completion watch uncertain for {handle}: {detail}");
    *last_diagnostic = Some(detail);
}

fn wait_watch_candidate(
    paths: &RunPaths,
    caller_thread: Option<&str>,
    startup_satisfied: bool,
    diagnostics: &mut Option<String>,
) -> Result<Option<agent_delegate::CompletionWatch>> {
    let Some(caller_thread) = caller_thread else {
        return Ok(None);
    };
    if !startup_satisfied {
        return Ok(None);
    }
    match inspect_completion_watch(paths)? {
        CompletionWatchEvidence::Missing => Ok(None),
        CompletionWatchEvidence::Live(watch) => {
            if watch.notify_target.harness == "codex"
                && watch.notify_target.session_id == caller_thread
            {
                Ok(Some(watch))
            } else {
                Ok(None)
            }
        }
        CompletionWatchEvidence::Uncertain(detail) => {
            report_watch_uncertainty(&paths.handle, detail, diagnostics);
            Ok(None)
        }
    }
}

fn emit_wait_refusal(
    paths: &RunPaths,
    watch: &agent_delegate::CompletionWatch,
    thread: &str,
) -> Result<()> {
    eprintln!(
        "wait refused [completion-watch-active]: run {} is unfinished; watch attempt {} is live and targets this Codex session {}.",
        paths.handle, watch.attempt, thread
    );
    eprintln!(
        "End this turn and await the completion notification. Do not poll wait or status for this run. Notification delivery is unverified."
    );
    eprintln!(
        "For deliberate blocking or recovery, use: agent-delegate wait {} --allow-watched-wait --reason '<reason>'",
        paths.handle
    );
    eprintln!("This refusal does not stop the child or disarm the completion watch.");
    let refusal = WaitRefusal {
        schema: "agent-delegate-wait-refusal/2",
        kind: "completion-watch-active",
        handle: paths.handle.clone(),
        notify_target: watch.notify_target.clone(),
        attempt: watch.attempt,
        child_status: None,
        override_flag: "--allow-watched-wait",
    };
    eprintln!(
        "{}",
        serde_json::to_string(&refusal).context("encode wait refusal")?
    );
    Ok(())
}

fn command_wait(args: WaitArgs) -> Result<Option<i32>> {
    let store = RunStore::from_env()?;
    let mut paths = forwarded_paths(&store, &args.handle, "wait")?;
    let mut meta = paths.read_meta()?;
    if agent_delegate::hosted::is_hosted(&meta) {
        return command_wait_hosted(&paths, &args);
    }
    refuse_hosted_options(&paths.handle, &args.hosted)?;
    let _guardian = if args.cancel_on_hangup && paths.read_exit()?.is_none() {
        Some(WaitGuardian::spawn(&paths)?)
    } else {
        None
    };
    if args.allow_watched_wait {
        let reason = args
            .reason
            .as_deref()
            .filter(|reason| !reason.trim().is_empty())
            .context("--allow-watched-wait requires a nonblank --reason")?;
        eprintln!("wait override [allow-watched-wait]: {reason}");
    }
    let computer_use = meta.lifecycle.is_some();
    let started_waiting = Instant::now();
    let overall_timeout = args.timeout.map(Duration::from_secs);
    let mut followed_log = FollowedLog::default();
    let mut first_output_deadline = args
        .first_output_timeout
        .map(|seconds| deadline_from(meta.start_timestamp, seconds))
        .unwrap_or(meta.first_output_deadline);
    let caller_thread = current_codex_thread();
    let mut last_watch_diagnostic = None;
    let mut reported_stall_episodes = std::collections::BTreeSet::new();
    let mut last_undetermined = None;

    loop {
        if computer_use {
            let _ = reconcile_orphaned_computer_use_run(&paths);
        } else {
            let _ = agent_delegate::reconcile_lost_executor(&paths);
        }
        if let Some(exit) = paths.read_exit()? {
            // A rerouted run's end is not the work's: the wait follows the
            // run that continues it, and waits while that run is starting.
            match agent_delegate::reroute::forward(&paths)? {
                agent_delegate::reroute::Forward::To(handle) => {
                    let next = agent_delegate::reroute::resolve(&store, &handle)?.paths;
                    eprintln!(
                        "agent-delegate: {} was rerouted; wait continues on {}",
                        paths.handle, next.handle
                    );
                    paths = next;
                    meta = paths.read_meta()?;
                    first_output_deadline = args
                        .first_output_timeout
                        .map(|seconds| deadline_from(meta.start_timestamp, seconds))
                        .unwrap_or(meta.first_output_deadline);
                    continue;
                }
                agent_delegate::reroute::Forward::Pending => {
                    if overall_timeout.is_some_and(|timeout| started_waiting.elapsed() >= timeout) {
                        match agent_delegate::reroute::held_reroute(&paths) {
                            Some(notice) => {
                                eprintln!("wait timeout for {}; {}", paths.handle, notice.text)
                            }
                            None => {
                                eprintln!("wait timeout for {}; it is being rerouted", paths.handle)
                            }
                        }
                        print_wait_outcome(&paths, args.json, "timeout", None)?;
                        return Ok(Some(WAIT_TIMEOUT_EXIT));
                    }
                    thread::sleep(Duration::from_millis(50));
                    continue;
                }
                agent_delegate::reroute::Forward::None => {
                    if let Some(notice) = agent_delegate::reroute::abandoned_reroute(&paths) {
                        eprintln!("agent-delegate: {}", notice.text);
                    }
                }
            }
            warn_unverified_memory_once(&paths);
            let cleanup_pending = computer_use
                && paths
                    .read_meta()?
                    .lifecycle
                    .as_ref()
                    .is_some_and(host_cleanup_pending);
            if cleanup_pending {
                if overall_timeout.is_some_and(|timeout| started_waiting.elapsed() >= timeout) {
                    eprintln!(
                        "wait timeout for {}; the run exited with status {} but its host cleanup is still pending",
                        paths.handle, exit.status
                    );
                    print_wait_outcome(&paths, args.json, "timeout", None)?;
                    return Ok(Some(WAIT_TIMEOUT_EXIT));
                }
                thread::sleep(Duration::from_millis(20));
                continue;
            }
            if args.follow {
                stream_log_delta(&paths, &mut followed_log)?;
            }
            record_arc_end(&paths, &exit);
            collect_wait_result(&paths, &exit, args.follow, args.json)?;
            return Ok(Some(exit.caller_status()));
        }
        let admission_queued = agent_delegate::admission::queued(&paths);
        if !admission_queued {
            if let Ok(current) = paths.read_meta() {
                first_output_deadline = args
                    .first_output_timeout
                    .map(|seconds| deadline_from(current.start_timestamp, seconds))
                    .unwrap_or(current.first_output_deadline);
            }
        }
        let observation = if computer_use || admission_queued {
            None
        } else {
            Some(observe_first_artifact(&store, &paths.handle)?)
        };
        let first_artifact_observed = observation
            .as_ref()
            .is_none_or(|observation| observation.found().is_some());
        if let Some(FirstArtifactObservation::Undetermined { reason }) = &observation {
            if Utc::now() >= first_output_deadline
                && last_undetermined.as_deref() != Some(reason.as_str())
            {
                eprintln!(
                    "first-artifact discovery for {} is undetermined: {reason}; no stall is declared and the child is not killed until its absence is established",
                    paths.handle
                );
                last_undetermined = Some(reason.clone());
            }
        }
        if observation
            .as_ref()
            .is_some_and(FirstArtifactObservation::is_absent)
            && Utc::now() >= first_output_deadline
        {
            if paths.read_exit()?.is_some() {
                continue;
            }
            match args.on_stall {
                StallAction::Report => {
                    let evidence = format!(
                        "no first artifact by {}",
                        first_output_deadline.to_rfc3339()
                    );
                    agent_delegate::events::emit_best_effort(
                        &paths,
                        "stalled",
                        serde_json::json!({"evidence": evidence}),
                    );
                    print_wait_outcome(&paths, args.json, "stall", Some(&evidence))?;
                    eprintln!(
                        "first-artifact stall for {}; no artifact appeared by {}; the child was not killed",
                        paths.handle,
                        first_output_deadline.to_rfc3339()
                    );
                    return Ok(Some(WAIT_STALL_EXIT));
                }
                StallAction::Kill => {
                    let exit = kill_stalled_run(&paths, &meta)?;
                    record_arc_end(&paths, &exit);
                    collect_wait_result(&paths, &exit, args.follow, args.json)?;
                    return Ok(Some(exit.caller_status()));
                }
            }
        }
        if !computer_use {
            if let Some((tool, age, since)) =
                agent_delegate::activity::active_stall_with_identity(&paths)
            {
                if paths.read_exit()?.is_some() {
                    continue;
                }
                if reported_stall_episodes.insert(since) {
                    eprintln!(
                        "tool-call stall for {}; unanswered `{tool}` call, {age}s ago; still waiting",
                        paths.handle
                    );
                }
            }
        }
        if overall_timeout.is_some_and(|timeout| started_waiting.elapsed() >= timeout) {
            if paths.read_exit()?.is_some() {
                continue;
            }
            eprintln!(
                "wait timeout for {}; the child was not killed",
                paths.handle
            );
            print_wait_outcome(&paths, args.json, "timeout", None)?;
            return Ok(Some(WAIT_TIMEOUT_EXIT));
        }

        if !args.allow_watched_wait {
            let startup_satisfied = computer_use || first_artifact_observed;
            let preliminary = wait_watch_candidate(
                &paths,
                caller_thread.as_deref(),
                startup_satisfied,
                &mut last_watch_diagnostic,
            )?;
            if preliminary.is_some() {
                // The watch and exit record are deliberately read again at
                // the return boundary. A terminal record wins if it appeared
                // during the preliminary inspection.
                if paths.read_exit()?.is_some()
                    || overall_timeout.is_some_and(|timeout| started_waiting.elapsed() >= timeout)
                {
                    continue;
                }
                let final_startup_satisfied = computer_use
                    || observe_first_artifact(&store, &paths.handle)?
                        .found()
                        .is_some();
                if !final_startup_satisfied {
                    continue;
                }
                if let Some(watch) = wait_watch_candidate(
                    &paths,
                    caller_thread.as_deref(),
                    final_startup_satisfied,
                    &mut last_watch_diagnostic,
                )? {
                    if paths.read_exit()?.is_some()
                        || overall_timeout
                            .is_some_and(|timeout| started_waiting.elapsed() >= timeout)
                    {
                        continue;
                    }
                    if let Some(thread) = caller_thread.as_deref() {
                        emit_wait_refusal(&paths, &watch, thread)?;
                        return Ok(Some(WAIT_WATCH_REFUSAL_EXIT));
                    }
                }
            }
        }
        if args.follow {
            stream_log_delta(&paths, &mut followed_log)?;
        }
        thread::sleep(Duration::from_millis(200));
    }
}

/// Wait for a hosted run's final state by reading its provider session.
/// The exit status follows the retained-terminal rule; a run that cannot be
/// observed exits [`agent_delegate::hosted_watch::UNOBSERVABLE_EXIT`] and an
/// expired `--timeout` 124, each leaving the run dispatched.
fn command_wait_hosted(paths: &RunPaths, args: &WaitArgs) -> Result<Option<i32>> {
    use agent_delegate::hosted_watch::{self, Entry, Refusal, WatchEnd, UNOBSERVABLE_EXIT};
    for (given, flag, reason) in [
        (
            args.cancel_on_hangup,
            "--cancel-on-hangup",
            "cancelling a hosted session is not built",
        ),
        (
            args.follow,
            "--follow",
            "it has no local log; `agent-delegate follow HANDLE` prints each observation",
        ),
        (
            args.first_output_timeout.is_some(),
            "--first-output-timeout",
            "it has no first-output clock",
        ),
        (
            matches!(args.on_stall, StallAction::Kill),
            "--on-stall kill",
            "it has no stall clock and cannot be cancelled",
        ),
    ] {
        if given {
            bail!(
                "wait {flag} is refused for hosted run {}: {reason}",
                paths.handle
            );
        }
    }
    let state = match hosted_watch::enter(paths, "wait") {
        Ok(Entry::Final(state)) => state,
        Ok(Entry::Watch) => {
            let deadline = args
                .timeout
                .map(|seconds| Instant::now() + Duration::from_secs(seconds));
            match hosted_watch::watch(paths, args.hosted.options(), deadline, &mut |_| Ok(()))? {
                WatchEnd::Final(state) => state,
                WatchEnd::TimedOut => {
                    eprintln!(
                        "wait timeout for {}; the hosted run stays dispatched",
                        paths.handle
                    );
                    print_wait_outcome(paths, args.json, "timeout", None)?;
                    return Ok(Some(WAIT_TIMEOUT_EXIT));
                }
                WatchEnd::Unobservable(reason) => {
                    eprintln!(
                        "hosted run {} cannot be observed: {reason}; it stays dispatched",
                        paths.handle
                    );
                    print_wait_outcome(paths, args.json, "unobservable", Some(&reason))?;
                    return Ok(Some(UNOBSERVABLE_EXIT));
                }
            }
        }
        Err(Refusal::Unwatchable(message)) => {
            eprintln!("{message}");
            print_wait_outcome(paths, args.json, "unwatchable", Some(&message))?;
            return Ok(Some(UNOBSERVABLE_EXIT));
        }
        Err(Refusal::Error(error)) => return Err(error),
    };
    let meta = paths.read_meta()?;
    if args.json {
        let terminal = hosted_watch::terminal_event(paths)?;
        outln!(
            "{}",
            serde_json::to_string(&serde_json::json!({
                "schema": WAIT_SCHEMA,
                "handle": paths.handle,
                "terminal": terminal.as_ref().map(|event| event.kind.clone()),
                "status": terminal.as_ref().map(|event| event.data["status"].clone()),
                "reason": terminal.as_ref().map(|event| event.data["reason"].clone()),
                "execution": "hosted",
                "hosted": agent_delegate::hosted::status_json(&paths.handle, &meta),
            }))?
        );
    } else {
        out!(
            "{}",
            agent_delegate::hosted::render_status(&paths.handle, &meta)
        );
    }
    agent_delegate::delivery::take_best_effort(
        paths,
        agent_delegate::events::COLLECT_CONSUMER,
        "wait",
    );
    Ok(state.caller_status())
}

fn stream_log_delta(paths: &RunPaths, followed: &mut FollowedLog) -> Result<()> {
    let appended = followed.read_appended(&paths.log)?;
    if !appended.is_empty() {
        let mut stdout = CliStdout::lock();
        stdout.write_all(&appended).context("write followed log")?;
        stdout.flush().context("flush followed log")?;
    }
    Ok(())
}

/// A log read incrementally: each read returns only the bytes appended since
/// the previous one. A log that shrinks, or whose path now names another file,
/// is read again from its start after a notice on stderr. A log that has gone
/// missing after its first read yields nothing until its path exists again.
#[derive(Default)]
struct FollowedLog {
    offset: u64,
    identity: Option<(u64, u64)>,
}

impl FollowedLog {
    fn read_appended(&mut self, path: &Path) -> Result<Vec<u8>> {
        use std::io::{Seek, SeekFrom};
        use std::os::unix::fs::MetadataExt;

        let mut file = match fs::File::open(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound && self.identity.is_some() => {
                return Ok(Vec::new())
            }
            opened => opened.with_context(|| format!("open followed log {}", path.display()))?,
        };
        let metadata = file
            .metadata()
            .with_context(|| format!("inspect followed log {}", path.display()))?;
        let identity = (metadata.dev(), metadata.ino());
        if self.identity.is_some_and(|known| known != identity) || metadata.len() < self.offset {
            eprintln!(
                "followed log {} was truncated or replaced; following it from its start",
                path.display()
            );
            self.offset = 0;
        }
        self.identity = Some(identity);
        let mut appended = Vec::new();
        if metadata.len() > self.offset {
            file.seek(SeekFrom::Start(self.offset))
                .and_then(|_| {
                    file.take(metadata.len() - self.offset)
                        .read_to_end(&mut appended)
                })
                .with_context(|| format!("read followed log {}", path.display()))?;
            self.offset += appended.len() as u64;
        }
        Ok(appended)
    }
}

/// The stub-resolver fixture the integration tests share.
#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

/// Print a finished run's result and record that `wait` collected it.
fn collect_wait_result(
    paths: &RunPaths,
    exit: &ExitRecord,
    log_followed: bool,
    json: bool,
) -> Result<()> {
    agent_delegate::control::wait_for_follow_up_outcomes(paths, || Ok(true))?;
    if json {
        outln!("{}", serde_json::to_string(&wait_json(paths, exit)?)?);
    } else {
        print_final_output(paths, exit, log_followed)?;
    }
    agent_delegate::delivery::take_best_effort(
        paths,
        agent_delegate::events::COLLECT_CONSUMER,
        "wait",
    );
    Ok(())
}

fn terminal_kind(paths: &RunPaths) -> String {
    agent_delegate::events::read(paths)
        .ok()
        .and_then(|events| {
            events
                .into_iter()
                .find(|event| agent_delegate::events::is_terminal(&event.kind))
        })
        .map_or_else(|| "exited".to_owned(), |event| event.kind)
}

fn wait_json(paths: &RunPaths, exit: &ExitRecord) -> Result<serde_json::Value> {
    let terminal = terminal_kind(paths);
    let message = run_message(paths);
    let (text, unreadable) = match &message {
        Ok(message) => (message.as_ref().map(|message| message.text.as_str()), None),
        Err(state) => (
            None,
            Some(serde_json::json!({"state": state.state(), "reason": state.reason()})),
        ),
    };
    Ok(serde_json::json!({
        "schema": WAIT_SCHEMA,
        "follow_up": agent_delegate::control::follow_up_outcomes(paths)?,
        "handle": paths.handle,
        "terminal": terminal,
        "status": exit.status,
        "reason": exit.reason,
        "message": text,
        "message_unreadable": unreadable,
        "log_path": paths.log,
        "log_excerpt": if text.is_none() { agent_delegate::log_excerpt(&paths.log).unwrap_or_default() } else { String::new() },
        "usage": agent_delegate::usage::run_usage(paths),
        "abandoned_reroute": agent_delegate::reroute::abandoned_reroute(paths).map(|notice| notice.json()),
    }))
}

/// The schema of every `wait` and `wait-any` JSON object.
const WAIT_SCHEMA: &str = "agent-delegate-wait/3";

/// The run's last assistant message, read from its recording.
fn run_message(
    paths: &RunPaths,
) -> std::result::Result<
    Option<agent_delegate::timeline::Message>,
    agent_delegate::timeline::Unreadable,
> {
    agent_delegate::timeline::Timeline::run_message(
        &agent_delegate::exchange::Stores::from_env(),
        paths,
    )
}

fn print_wait_outcome(
    paths: &RunPaths,
    json: bool,
    outcome: &str,
    evidence: Option<&str>,
) -> Result<()> {
    if json {
        let mut object = serde_json::json!({
            "schema": WAIT_SCHEMA,
            "handle": paths.handle,
            "outcome": outcome,
        });
        if let Some(evidence) = evidence {
            object["evidence"] = evidence.into();
        }
        if let Some(notice) = agent_delegate::reroute::held_reroute(paths) {
            object["held_reroute"] = notice.json();
        }
        outln!("{}", serde_json::to_string(&object)?);
    }
    Ok(())
}

/// The selector of the Codex thread `thread`, as the Codex hook reads it.
fn codex_thread(thread: &str) -> CallerSelector<'_> {
    CallerSelector {
        harness: Some("codex"),
        session: thread,
    }
}

/// Resolve `--run` handles, or every run a caller session dispatched.
fn select_runs(
    store: &RunStore,
    runs: &[String],
    selector: Option<CallerSelector>,
    command: &str,
) -> Result<Vec<RunPaths>> {
    if runs.is_empty() {
        return matching_event_runs(store, selector);
    }
    named_event_runs(store, runs, command)
}

/// The named runs, each of which must exist and carry an event stream.
fn named_event_runs(store: &RunStore, runs: &[String], command: &str) -> Result<Vec<RunPaths>> {
    named_runs(store, runs, Some(command))
}

/// The named runs, each of which must exist. With `refuse_hosted`, a hosted
/// run refuses under that command's name.
fn named_runs(
    store: &RunStore,
    runs: &[String],
    refuse_hosted: Option<&str>,
) -> Result<Vec<RunPaths>> {
    runs.iter()
        .map(|handle| {
            if !store.paths(handle)?.dir.is_dir() {
                bail!("run {handle} does not exist");
            }
            let paths = forwarded_paths(store, handle, refuse_hosted.unwrap_or("events"))?;
            if let Some(command) = refuse_hosted {
                agent_delegate::hosted::refuse_unwatched(&paths, command)?;
            }
            Ok(paths)
        })
        .collect()
}

fn command_ack(args: AckArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let mut acknowledged = Vec::new();
    let selector = CallerSelector::of(
        args.caller_harness.as_deref(),
        args.caller_session.as_deref(),
    );
    for paths in select_runs(&store, &args.runs, selector, "ack")? {
        if agent_delegate::events::acknowledge(&paths, &args.consumer)?.is_some() {
            acknowledged.push(paths.handle);
        }
    }
    if args.json {
        outln!("{}", serde_json::to_string(&acknowledged)?);
    } else {
        for handle in acknowledged {
            outln!("acknowledged: {handle}");
        }
    }
    Ok(())
}

fn command_notified(args: NotifiedArgs) -> Result<()> {
    use agent_delegate::delivery::{self, StageRecord, Target};
    let store = RunStore::from_env()?;
    let paths = named_runs(&store, std::slice::from_ref(&args.run), None)?.remove(0);
    let caller = match (args.caller_harness, args.caller_session) {
        (Some(harness), Some(session)) => Some(Target { harness, session }),
        _ => paths
            .read_meta()
            .ok()
            .and_then(|meta| meta.caller)
            .map(|caller| Target {
                harness: caller.harness,
                session: caller.session,
            }),
    };
    let event = delivery::record(
        &paths,
        &StageRecord::new(
            &args.consumer,
            args.stage,
            args.adapter,
            caller,
            args.detail.as_deref(),
        ),
    )?;
    outln!("{}", serde_json::to_string(&event)?);
    Ok(())
}

fn command_delivery(args: DeliveryArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let since = args
        .since
        .as_deref()
        .map(parse_window)
        .transpose()?
        .map(|window| Utc::now() - window);
    let report = agent_delegate::delivery::report(&store, args.caller_session.as_deref(), since)?;
    if args.json {
        outln!("{}", serde_json::to_string(&report)?);
    } else {
        out!("{}", agent_delegate::delivery::render_report(&report));
    }
    Ok(())
}

use agent_delegate::delivery::CODEX_HOOK_CONSUMER;
const CODEX_HOOK_OUTPUT_LIMIT: usize = 8000;
const CODEX_HOOK_BLOCK_OUTPUT_LIMIT: usize = 6000;
const CODEX_HOOK_STALE_WAKE_REASON: &str =
    "[agent-delegate] no delegated result is owed to this thread";
/// How long the hook's scan waits, in all, on run locks another process
/// holds, reconciling the runs' follow-up launches included. A run still
/// locked then reads as unreadable for this invocation.
const CODEX_HOOK_SCAN_WAIT: Duration = Duration::from_millis(1500);
/// How long the hook's acknowledgements wait, in all, on the same locks.
/// Together with the scan they stay well inside Codex's five-second timeout.
const CODEX_HOOK_ACK_WAIT: Duration = Duration::from_millis(1000);

fn command_hook_codex() -> Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let payload: serde_json::Value = serde_json::from_str(&input).context("parse hook payload")?;
    let thread = payload
        .get("session_id")
        .and_then(serde_json::Value::as_str)
        .context("hook payload has no session_id")?;
    let event = codex_hook_event(&payload);
    let store = RunStore::from_env()?;
    // A tool call is never a wake, so it reads no unattributed run.
    let (runs, unattributed) = match event {
        "PostToolUse" => (indexed_thread_event_runs(&store, thread)?, Vec::new()),
        _ => thread_event_runs(&store, thread)?,
    };
    // A bare wake is rejected only while every run in the store reads as
    // owing this thread nothing. A run without metadata cannot be attributed,
    // so it reads that way only while it holds no result at all. A watcher on
    // one of the thread's runs queued the wake, so a store holding none of
    // them is not the history the wake came from.
    let mut stale_wake = is_bare_completion_wake(&payload, thread)
        && !runs.is_empty()
        && unattributed
            .iter()
            .all(|paths| !paths.events.exists() && holds_no_result(paths));
    let mut finished = Vec::new();
    let mut taken = Vec::new();
    let scan_deadline = Instant::now() + CODEX_HOOK_SCAN_WAIT;
    for paths in runs {
        match codex_hook_run(&paths, scan_deadline) {
            CodexHookRun::Finished(terminal, outcomes) => {
                stale_wake = false;
                finished.push((paths, *terminal, outcomes));
            }
            CodexHookRun::Taken(finished_at) => {
                stale_wake = stale_wake
                    && agent_delegate::control::follow_up_outcomes_until(&paths, scan_deadline)
                        .is_ok_and(|outcomes| launches_settled(&outcomes));
                taken.push((paths, finished_at));
            }
            CodexHookRun::Unfinished => stale_wake = stale_wake && holds_no_result(&paths),
            CodexHookRun::Unsettled => stale_wake = false,
        }
    }
    let stage = |stage, detail| {
        agent_delegate::delivery::StageRecord::new(
            CODEX_HOOK_CONSUMER,
            stage,
            agent_delegate::delivery::Adapter::CodexHook,
            Some(agent_delegate::delivery::Target {
                harness: "codex".to_owned(),
                session: thread.to_owned(),
            }),
            detail,
        )
    };
    if stale_wake {
        let rejected = stage(
            agent_delegate::delivery::Stage::Suppressed,
            Some("stale-wake"),
        );
        write_codex_hook_output(&serde_json::json!({
            "decision": "block",
            "reason": CODEX_HOOK_STALE_WAKE_REASON,
        }))?;
        if let Some(source) = stale_wake_source(&taken, thread) {
            agent_delegate::delivery::defer(source, &[rejected]);
        }
        return Ok(());
    }
    finished.sort_by_key(|(_, terminal, _)| terminal.ts);

    let mut output = String::new();
    let mut delivered = Vec::new();
    for (paths, terminal, outcomes) in &finished {
        let block = codex_hook_block(paths, terminal, outcomes);
        if output.len() + block.len() > CODEX_HOOK_OUTPUT_LIMIT {
            break;
        }
        output.push_str(&block);
        delivered.push((paths, terminal.seq));
    }
    let remaining = finished.len() - delivered.len();
    if remaining > 0 {
        output.push_str(&format!(
            "[agent-delegate] {remaining} more finished runs: agent-delegate events --pending --consumer {CODEX_HOOK_CONSUMER} --caller-session {thread}\n"
        ));
    }
    if !output.is_empty() {
        write_codex_hook_output(&serde_json::json!({
            "hookSpecificOutput": {
                "hookEventName": event,
                "additionalContext": output,
            }
        }))?;
    }
    let emitted = stage(agent_delegate::delivery::Stage::ContextEmitted, None);
    let ack_deadline = Instant::now() + CODEX_HOOK_ACK_WAIT;
    for (paths, seq) in &delivered {
        agent_delegate::events::emit_best_effort_until(
            paths,
            "acknowledged",
            serde_json::json!({"consumer": CODEX_HOOK_CONSUMER, "through_seq": seq}),
            ack_deadline,
        );
    }
    for (paths, _) in delivered {
        agent_delegate::delivery::defer(paths, std::slice::from_ref(&emitted));
    }
    Ok(())
}

/// The run a rejected wake most plausibly came from: among the runs already
/// taken, the one whose watch queued to the thread last, else the one that
/// finished last. Only it records the suppression, so one rejected wake is
/// one stage however many runs the thread holds. A scan that found no taken
/// run holds no run that could have queued the wake, and records nothing.
fn stale_wake_source<'a>(
    taken: &'a [(RunPaths, chrono::DateTime<Utc>)],
    thread: &str,
) -> Option<&'a RunPaths> {
    let queued = |paths: &RunPaths| {
        paths
            .read_completion_watch()
            .ok()
            .flatten()
            .filter(|watch| watch.notify_target.session_id == thread)
            .and_then(|watch| watch.queued_at)
    };
    taken
        .iter()
        .max_by_key(|(paths, finished_at)| (queued(paths), *finished_at))
        .map(|(paths, _)| paths)
}

fn write_codex_hook_output(payload: &serde_json::Value) -> Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, payload)?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}

/// The event the hook's context is attached for: `PostToolUse` carries
/// results into the turn after a tool call, and every other payload, a
/// `UserPromptSubmit` or one naming another event or none, is answered as a
/// `UserPromptSubmit`.
fn codex_hook_event(payload: &serde_json::Value) -> &'static str {
    match payload
        .get("hook_event_name")
        .and_then(serde_json::Value::as_str)
    {
        Some("PostToolUse") => "PostToolUse",
        _ => "UserPromptSubmit",
    }
}

/// Whether the payload is a `UserPromptSubmit` whose entire prompt is the
/// thread's completion wake line.
fn is_bare_completion_wake(payload: &serde_json::Value, thread: &str) -> bool {
    let field = |name| payload.get(name).and_then(serde_json::Value::as_str);
    field("hook_event_name") == Some("UserPromptSubmit")
        && field("prompt") == Some(completion_notification_message(thread).as_str())
}

/// One of the thread's runs, as one read of its event log shows it.
enum CodexHookRun {
    /// Pending for both `codex-hook` and `collect`, with settled launches.
    Finished(
        Box<agent_delegate::events::RunEvent>,
        Vec<agent_delegate::control::ControlOutcome>,
    ),
    /// Its terminal result, recorded at this time, was reported by the hook
    /// or collected.
    Taken(chrono::DateTime<Utc>),
    /// No terminal event is visible: the run has none, or no event log.
    Unfinished,
    /// An unreadable log, one still locked when the scan's wait ran out, or
    /// a finished run deferred on its launch outcomes.
    Unsettled,
}

/// Read one of the thread's runs, and reconcile its follow-up launches,
/// waiting for its locks no later than `deadline`.
fn codex_hook_run(paths: &RunPaths, deadline: Instant) -> CodexHookRun {
    if !paths.events.exists() {
        return CodexHookRun::Unfinished;
    }
    let events = match agent_delegate::events::read_until(paths, deadline) {
        Ok(events) => events,
        Err(error) => {
            eprintln!(
                "agent-delegate hook codex: skip {}: {error:#}",
                paths.handle
            );
            return CodexHookRun::Unsettled;
        }
    };
    let pending = |consumer| agent_delegate::events::pending_in(&events, consumer);
    match (
        pending(CODEX_HOOK_CONSUMER),
        pending(agent_delegate::events::COLLECT_CONSUMER),
    ) {
        (Some(terminal), Some(_)) => {
            match agent_delegate::control::follow_up_outcomes_until(paths, deadline) {
                Ok(outcomes) if launches_settled(&outcomes) => {
                    CodexHookRun::Finished(Box::new(terminal), outcomes)
                }
                Ok(_) => CodexHookRun::Unsettled,
                Err(error) => {
                    eprintln!(
                        "agent-delegate hook codex: defer {}: {error:#}",
                        paths.handle
                    );
                    CodexHookRun::Unsettled
                }
            }
        }
        _ => match events
            .iter()
            .find(|event| agent_delegate::events::is_terminal(&event.kind))
        {
            Some(terminal) => CodexHookRun::Taken(terminal.ts),
            None => CodexHookRun::Unfinished,
        },
    }
}

/// Whether no automatic follow-up launch is still dispatching or in flight.
fn launches_settled(outcomes: &[agent_delegate::control::ControlOutcome]) -> bool {
    !outcomes.iter().any(|command| command.outcome == "accepted")
}

/// Whether a run without a visible terminal event has no exit record either.
/// Such a run holds no result yet, and a watcher on it wakes only after its
/// exit record appears.
fn holds_no_result(paths: &RunPaths) -> bool {
    matches!(paths.read_exit_stored(), Ok(None))
}

fn codex_hook_block(
    paths: &RunPaths,
    terminal: &agent_delegate::events::RunEvent,
    outcomes: &[agent_delegate::control::ControlOutcome],
) -> String {
    let status = terminal
        .data
        .get("status")
        .map_or_else(|| "unknown".to_owned(), |status| status.to_string());
    let reason = terminal
        .data
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .map_or_else(
            || "none".to_owned(),
            |reason| reason.chars().take(300).collect(),
        );
    let mut block = format!(
        "[agent-delegate] run {} {} status {status}\nreason: {reason}\n",
        paths.handle, terminal.kind
    );
    block.push_str(&agent_delegate::control::render_follow_up_notice(
        paths, outcomes,
    ));
    block.push_str(
        &agent_delegate::timeline::RunResult::read(
            &agent_delegate::exchange::Stores::from_env(),
            paths,
        )
        .render(),
    );
    block.push('\n');
    let collection = format!(
        "collect the full result with: agent-delegate wait {}\n",
        paths.handle
    );
    if block.len() + collection.len() > CODEX_HOOK_BLOCK_OUTPUT_LIMIT {
        let marker = "… [context elided]\n";
        let mut end = CODEX_HOOK_BLOCK_OUTPUT_LIMIT.saturating_sub(collection.len() + marker.len());
        while !block.is_char_boundary(end) {
            end -= 1;
        }
        block.truncate(end);
        block.push_str(marker);
    }
    block.push_str(&collection);
    block
}

fn command_wait_any(args: WaitAnyArgs) -> Result<Option<i32>> {
    let store = RunStore::from_env()?;
    let deadline = args
        .timeout
        .map(|seconds| Instant::now() + Duration::from_secs(seconds));
    fs::create_dir_all(store.runs_dir())?;
    let monitor = agent_delegate::events::EventMonitor::new(&store.runs_dir())?;
    loop {
        let selected = select_runs(
            &store,
            &args.runs,
            CallerSelector::of(None, args.caller_session.as_deref()),
            "wait-any",
        )?;
        for paths in &selected {
            monitor.watch(&paths.dir)?;
        }
        let mut earliest: Option<(RunPaths, agent_delegate::events::RunEvent)> = None;
        for paths in selected {
            let _ = agent_delegate::reconcile_lost_executor(&paths);
            if let Some(terminal) = agent_delegate::events::pending(&paths, &args.consumer)? {
                if earliest
                    .as_ref()
                    .is_none_or(|(_, current)| terminal.ts < current.ts)
                {
                    earliest = Some((paths, terminal));
                }
            }
        }
        if let Some((paths, terminal)) = earliest {
            warn_unverified_memory_once(&paths);
            let exit = paths.read_exit()?.with_context(|| {
                format!("run {} has a terminal event but no exit", paths.handle)
            })?;
            let follow_up =
                agent_delegate::control::wait_for_follow_up_outcomes(&paths, || Ok(true))?
                    .unwrap_or_default();
            agent_delegate::delivery::take(&paths, &args.consumer, "wait-any")?;
            if args.json {
                outln!("{}", serde_json::to_string(&wait_json(&paths, &exit)?)?);
            } else {
                outln!("{}", terminal.handle);
                out!(
                    "{}",
                    agent_delegate::control::render_follow_up_outcomes(&follow_up)
                );
            }
            return Ok(Some(exit.caller_status()));
        }
        if monitor.wait_until(deadline)?.is_none() {
            if args.json {
                outln!("{}", serde_json::json!({"outcome": "timeout"}));
            }
            return Ok(Some(WAIT_TIMEOUT_EXIT));
        }
    }
}

fn print_final_output(paths: &RunPaths, exit: &ExitRecord, log_followed: bool) -> Result<()> {
    out!(
        "{}",
        agent_delegate::control::render_follow_up_outcomes(
            &agent_delegate::control::follow_up_outcomes(paths)?
        )
    );
    if let Some(reason) = &exit.reason {
        eprintln!("terminal error: {reason}");
    }
    match run_message(paths) {
        Ok(Some(message)) => {
            let mut stdout = CliStdout::lock();
            stdout
                .write_all(message.text.as_bytes())
                .context("write the run's last message")?;
            if !message.text.ends_with('\n') {
                stdout
                    .write_all(b"\n")
                    .context("write the run's last message")?;
            }
        }
        read => {
            outln!(
                "run {}: {} status {}",
                paths.handle,
                terminal_kind(paths),
                exit.status
            );
            match read {
                Err(state) => outln!("no assistant message: {state}"),
                _ => outln!("no assistant message: the run's recording has none"),
            }
            outln!("full log: {}", paths.log.display());
            if !log_followed {
                let excerpt = agent_delegate::log_excerpt(&paths.log).unwrap_or_default();
                if !excerpt.is_empty() {
                    outln!("log excerpt (at most 4096 bytes):\n{excerpt}");
                }
            }
        }
    }
    Ok(())
}

/// How long a finished run stays in the default listing. A caller polling
/// `list` distinguishes "every run finished" from "no such run" only while the
/// finished runs are still visible.
const DEFAULT_LIST_WINDOW: &str = "24h";

/// One retained run as the listing sees it.
struct ListedRun {
    paths: RunPaths,
    meta: Option<RunMeta>,
    exit: Option<ExitRecord>,
}

fn command_events(args: EventsArgs) -> Result<Option<i32>> {
    agent_delegate::admission::view()?;
    use agent_delegate::hosted_watch::{self, Entry, Refusal, Step, UNOBSERVABLE_EXIT};
    let store = RunStore::from_env()?;
    let selector = CallerSelector::of(
        args.caller_harness.as_deref(),
        args.caller_session.as_deref(),
    );
    if args.pending {
        let consumer = args.consumer.as_deref().expect("pending requires consumer");
        // A named hosted run is read from its recorded log, never its provider.
        let selected = if args.runs.is_empty() {
            matching_event_runs(&store, selector)?
        } else {
            named_runs(&store, &args.runs, None)?
        };
        for paths in selected {
            let _ = agent_delegate::reconcile_lost_executor(&paths);
            if args.json {
                use agent_delegate::events::{self, Delivery};
                let mut delivery = events::delivery(&paths, consumer)?;
                if args.ack && matches!(delivery, Delivery::Pending(_)) {
                    agent_delegate::delivery::take(&paths, consumer, "events --pending --ack")?;
                    delivery = events::delivery(&paths, consumer)?;
                }
                outln!("{}", delivery.to_json(&paths.handle, consumer));
                CliStdout::lock().flush()?;
                continue;
            }
            if let Some(terminal) = agent_delegate::events::pending(&paths, consumer)? {
                outln!("{}", serde_json::to_string(&terminal)?);
                CliStdout::lock().flush()?;
                if args.ack {
                    agent_delegate::delivery::take(&paths, consumer, "events --pending --ack")?;
                }
            }
        }
        return Ok(None);
    }
    if let Some(flag) = args.hosted.given() {
        if !args.follow {
            bail!("{flag} requires --follow");
        }
    }
    let mut cursor: BTreeMap<String, u64> = match &args.cursor {
        Some(path) if path.exists() => serde_json::from_slice(&fs::read(path)?)
            .with_context(|| format!("parse cursor {}", path.display()))?,
        _ => BTreeMap::new(),
    };
    if let Some(after) = &args.after {
        let (handle, sequence) = after
            .rsplit_once('#')
            .context("--after expects HANDLE#SEQ")?;
        store.paths(handle)?;
        let sequence: u64 = sequence
            .parse()
            .context("--after has an invalid sequence")?;
        cursor
            .entry(handle.to_owned())
            .and_modify(|value| *value = (*value).max(sequence))
            .or_insert(sequence);
    }
    if args.follow {
        fs::create_dir_all(store.runs_dir())?;
    }
    let monitor = args
        .follow
        .then(|| agent_delegate::events::EventMonitor::new(&store.runs_dir()))
        .transpose()?;
    let fixed: Option<Vec<RunPaths>> = if !args.runs.is_empty() {
        Some(named_runs(&store, &args.runs, None)?)
    } else if args.until_terminal {
        Some(matching_event_runs(&store, selector)?)
    } else {
        None
    };
    if let Some(monitor) = &monitor {
        for path in store.list_paths()? {
            monitor.watch(&path.dir)?;
        }
    }
    // A named hosted run gets its event log; under --follow a dispatched one
    // is read every poll interval, starting now.
    let mut watchers: BTreeMap<String, (hosted_watch::Watcher, Instant)> = BTreeMap::new();
    for path in fixed.iter().flatten() {
        if hosted_meta(path).is_none() {
            continue;
        }
        match hosted_watch::enter(path, "events --follow") {
            Ok(Entry::Watch) if args.follow => {
                watchers.insert(
                    path.handle.clone(),
                    (
                        hosted_watch::Watcher::new(path, args.hosted.options()),
                        Instant::now(),
                    ),
                );
            }
            Ok(_) => {}
            Err(Refusal::Unwatchable(message)) if args.follow => {
                eprintln!("{message}");
                return Ok(Some(UNOBSERVABLE_EXIT));
            }
            Err(Refusal::Unwatchable(_)) => {}
            Err(Refusal::Error(error)) => return Err(error),
        }
    }
    if let Some(flag) = args.hosted.given() {
        if !fixed
            .iter()
            .flatten()
            .any(|path| hosted_meta(path).is_some())
        {
            bail!("{flag} applies to hosted runs only; no named run is hosted");
        }
    }
    let mut fixed = fixed;
    let mut pending = match &fixed {
        Some(paths) => paths.clone(),
        None => matching_event_runs(&store, selector)?,
    };
    let mut terminal_runs = std::collections::BTreeSet::new();
    let mut subscriptions = BTreeMap::new();
    loop {
        let mut forwarded = Vec::new();
        for path in &pending {
            if !args.follow || path.read_exit_stored()?.is_none() {
                let _ = agent_delegate::reconcile_lost_executor(path);
            }
            let (events, terminal) = if args.follow {
                use agent_delegate::subscription::{Options, Subscription};
                if !subscriptions.contains_key(&path.handle) {
                    subscriptions.insert(
                        path.handle.clone(),
                        Subscription::open(
                            path.clone(),
                            agent_delegate::exchange::Stores::from_env(),
                            Options::event_log(cursor.get(&path.handle).copied().unwrap_or(0)),
                            None,
                        )?,
                    );
                }
                let subscription = subscriptions.get_mut(&path.handle).unwrap();
                let events = subscription.read_events()?;
                (events, subscription.has_terminal_event())
            } else {
                let events = agent_delegate::events::read(path)?;
                let terminal = events
                    .iter()
                    .any(|event| agent_delegate::events::is_terminal(&event.kind));
                (events, terminal)
            };
            let named = fixed
                .as_ref()
                .and_then(|paths| paths.iter().position(|fixed| fixed.handle == path.handle));
            match (terminal, named) {
                (false, _) => {}
                // A named run a reroute interrupted ends into the run that
                // continues its work, which the follow takes its place with.
                (true, Some(index)) if args.follow => {
                    match agent_delegate::reroute::forward(path)? {
                        agent_delegate::reroute::Forward::None => {
                            terminal_runs.insert(path.handle.clone());
                        }
                        agent_delegate::reroute::Forward::Pending => {}
                        agent_delegate::reroute::Forward::To(next) => {
                            let next = agent_delegate::reroute::resolve(&store, &next)?.paths;
                            eprintln!(
                                "agent-delegate: {} was rerouted; following {}",
                                path.handle, next.handle
                            );
                            if let Some(monitor) = &monitor {
                                monitor.watch(&next.dir)?;
                            }
                            if let Some(paths) = fixed.as_mut() {
                                paths[index] = next.clone();
                            }
                            forwarded.push(next);
                        }
                    }
                }
                (true, _) => {
                    terminal_runs.insert(path.handle.clone());
                }
            }
            for event in events {
                if event.seq <= cursor.get(&event.handle).copied().unwrap_or(0) {
                    continue;
                }
                outln!("{}", serde_json::to_string(&event)?);
                CliStdout::lock().flush()?;
                cursor.insert(event.handle.clone(), event.seq);
                if let Some(path) = &args.cursor {
                    agent_delegate::events::write_cursor(path, &cursor)?;
                }
            }
        }
        if !forwarded.is_empty() {
            pending = forwarded;
            continue;
        }
        if !args.follow
            || fixed.as_ref().is_some_and(|paths| {
                paths
                    .iter()
                    .all(|path| terminal_runs.contains(&path.handle))
            })
        {
            return Ok(None);
        }
        watchers.retain(|handle, _| !terminal_runs.contains(handle));
        let mut polled = Vec::new();
        for (handle, (watcher, due)) in watchers.iter_mut() {
            if Instant::now() < *due {
                continue;
            }
            if let Step::Unobservable(reason) = watcher.poll(&mut |_| Ok(()))? {
                eprintln!("hosted run {handle} cannot be observed: {reason}; it stays dispatched");
                return Ok(Some(UNOBSERVABLE_EXIT));
            }
            *due = Instant::now() + watcher.poll_interval();
            polled.push(store.paths(handle)?);
        }
        if !polled.is_empty() {
            pending = polled;
            continue;
        }
        let monitor = monitor.as_ref().expect("follow has monitor");
        let next_poll = watchers.values().map(|(_, due)| *due).min();
        let changes = match next_poll {
            Some(due) => match monitor.wait_until(Some(due))? {
                Some(changes) => changes,
                None => {
                    pending = Vec::new();
                    continue;
                }
            },
            None => monitor.wait()?,
        };
        let mut candidates = BTreeMap::new();
        if changes.rescan {
            monitor.watch(&store.runs_dir())?;
            for path in store.list_paths()? {
                monitor.watch(&path.dir)?;
                candidates.insert(path.handle.clone(), path);
            }
        } else {
            for handle in changes.new_runs {
                if let Ok(path) = store.paths(&handle) {
                    if path.dir.is_dir() {
                        monitor.watch(&path.dir)?;
                        candidates.insert(handle, path);
                    }
                }
            }
            for directory in changes.directories {
                if let Some(handle) = directory.file_name().and_then(|name| name.to_str()) {
                    if let Ok(path) = store.paths(handle) {
                        candidates.insert(handle.to_owned(), path);
                    }
                }
            }
        }
        pending = candidates
            .into_values()
            .filter_map(|path| {
                let selected = match &fixed {
                    Some(paths) => paths.iter().any(|fixed| fixed.handle == path.handle),
                    None => match event_run_matches(&path, selector) {
                        Ok(matches) => matches,
                        Err(error) => return Some(Err(error)),
                    },
                };
                selected.then_some(Ok(path))
            })
            .collect::<Result<Vec<_>>>()?;
    }
}

fn matching_event_runs(
    store: &RunStore,
    selector: Option<CallerSelector>,
) -> Result<Vec<RunPaths>> {
    let paths = store.list_paths()?;
    paths
        .into_iter()
        .filter_map(|path| match event_run_matches(&path, selector) {
            Ok(true) => Some(Ok(path)),
            Ok(false) => None,
            Err(error) => Some(Err(error)),
        })
        .collect()
}

/// The event runs `thread` dispatched, and the runs without metadata to
/// attribute them by, from a scan of the whole store. Each run found is
/// listed in the thread's caller index, so once the thread has been
/// scanned the index holds every run of it, those whose dispatch wrote no
/// entry included.
fn thread_event_runs(store: &RunStore, thread: &str) -> Result<(Vec<RunPaths>, Vec<RunPaths>)> {
    let mut runs = Vec::new();
    let mut unattributed = Vec::new();
    for path in store.list_paths()? {
        match event_run_attribution(&path, Some(codex_thread(thread)))? {
            Some(true) => {
                let _ = store.index_caller_run(thread, &path.handle);
                runs.push(path);
            }
            Some(false) => {}
            None => unattributed.push(path),
        }
    }
    Ok((runs, unattributed))
}

/// Whether a run carries an event stream and, when a session is named, was
/// dispatched by it with no consumer of record other than it. A hosted run
/// has no event stream.
fn event_run_matches(path: &RunPaths, selector: Option<CallerSelector>) -> Result<bool> {
    Ok(event_run_attribution(path, selector)?.unwrap_or(false))
}

/// The event runs the caller index lists for `thread` whose recorded caller
/// is that thread. Reading only these keeps the scan's cost proportional to
/// the thread's runs rather than the store's.
fn indexed_thread_event_runs(store: &RunStore, thread: &str) -> Result<Vec<RunPaths>> {
    let mut runs = Vec::new();
    for path in store.indexed_caller_paths(thread)? {
        if event_run_attribution(&path, Some(codex_thread(thread)))? == Some(true) {
            runs.push(path);
        }
    }
    Ok(runs)
}

/// A session selecting the runs it dispatched, by its id and, when the
/// selecting adapter names it, its harness.
#[derive(Debug, Clone, Copy)]
struct CallerSelector<'a> {
    harness: Option<&'a str>,
    session: &'a str,
}

impl<'a> CallerSelector<'a> {
    /// The selector `--caller-harness` and `--caller-session` give, if any.
    fn of(harness: Option<&'a str>, session: Option<&'a str>) -> Option<Self> {
        session.map(|session| Self { harness, session })
    }

    /// Whether `meta`'s run was dispatched by this session and may be
    /// delivered to it: its consumer of record, if any, is this session in
    /// the adapter's harness, named or else detected from this process's
    /// environment. With neither, a run with a consumer is not selected.
    fn selects(&self, meta: &RunMeta) -> bool {
        meta.caller.as_ref().is_some_and(|caller| {
            caller.session == self.session
                && self.harness.is_none_or(|harness| caller.harness == harness)
                && agent_delegate::events::delivers_as(
                    meta.consumer.as_ref(),
                    self.harness.or(agent_delegate::events::invoking_harness()),
                    self.session,
                )
        })
    }
}

/// [`event_run_matches`], or `None` for a run without metadata.
fn event_run_attribution(
    path: &RunPaths,
    selector: Option<CallerSelector>,
) -> Result<Option<bool>> {
    match path.read_meta() {
        Ok(meta) if agent_delegate::hosted::is_hosted(&meta) => Ok(Some(false)),
        Ok(meta) => Ok(Some(
            selector.is_none_or(|selector| selector.selects(&meta)),
        )),
        Err(error)
            if error
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .is_some_and(|cause| cause.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

impl Selectors {
    /// Whether a finished run ended before the retention window opens.
    fn ended_before(&self, exit: &ExitRecord, cutoff: chrono::DateTime<Utc>) -> bool {
        !self.all && exit.end_timestamp < cutoff
    }

    /// Whether a run's record carries the caller, label and Arc subject
    /// selected. Without a readable record, only an unconstrained selection
    /// keeps the run.
    fn matches(&self, meta: Option<&RunMeta>) -> bool {
        if let Some(session) = &self.caller_session {
            let caller = meta.and_then(|meta| meta.caller.as_ref());
            if caller.is_none_or(|caller| &caller.session != session) {
                return false;
            }
        }
        if self.label.is_none() && self.change.is_none() && self.journal.is_none() {
            return true;
        }
        let Some(meta) = meta else {
            return false;
        };
        let arc = meta.arc.as_ref();
        self.label.as_ref().is_none_or(|label| &meta.label == label)
            && self
                .change
                .as_ref()
                .is_none_or(|change| arc.and_then(|arc| arc.change.as_ref()) == Some(change))
            && self
                .journal
                .as_ref()
                .is_none_or(|journal| arc.and_then(|arc| arc.journal.as_ref()) == Some(journal))
    }
}

fn command_evidence(args: EvidenceArgs) -> Result<()> {
    use agent_delegate::evidence::{export, SelectedRun};
    let window = parse_window(&args.select.since)?;
    let store = RunStore::from_env()?;
    let cutoff = Utc::now() - window;
    let mut runs = Vec::new();
    for paths in store.list_paths()? {
        if let Some(exit) = paths.read_exit_stored()? {
            if args.select.ended_before(&exit, cutoff) {
                continue;
            }
        }
        let meta = paths.read_meta().ok();
        if !args.select.matches(meta.as_ref()) {
            continue;
        }
        runs.push(SelectedRun {
            handle: paths.handle,
            meta,
        });
    }
    let export = export(runs);
    out!("{}", export.render(Utc::now()));
    eprint!("{}", export.summary.render());
    Ok(())
}

fn command_list(args: ListArgs) -> Result<()> {
    agent_delegate::admission::view()?;
    let window = parse_window(&args.select.since)?;
    if args.usage {
        agent_delegate::usage::load_prices(args.prices.as_deref())?;
    }
    let store = RunStore::from_env().map_err(|error| {
        if args.usage {
            anyhow::anyhow!("run-store-unreadable")
        } else {
            error
        }
    })?;
    let cutoff = Utc::now() - window;

    let mut shown = Vec::new();
    let mut unreadable = Vec::new();
    let mut hidden = 0usize;
    let paths = store.list_paths().map_err(|error| {
        if args.usage {
            anyhow::anyhow!("run-store-unreadable")
        } else {
            error
        }
    })?;
    for paths in paths {
        let _ = reconcile_orphaned_computer_use_run(&paths);
        let _ = agent_delegate::reconcile_lost_executor(&paths);
        let exit = match paths.read_exit() {
            Ok(exit) => exit,
            Err(_) if args.usage => {
                unreadable.push(agent_delegate::usage::Unmeasured {
                    handle: paths.handle.clone(),
                    harness: paths.read_meta().ok().map(|meta| meta.backend),
                    reason: "exit-unreadable".to_owned(),
                });
                continue;
            }
            Err(error) => return Err(error),
        };
        if let Some(exit) = &exit {
            if args.select.ended_before(exit, cutoff) {
                hidden += 1;
                continue;
            }
        }
        let meta = if args.usage {
            match paths.read_meta() {
                Ok(meta) => Some(meta),
                Err(_) => {
                    unreadable.push(agent_delegate::usage::Unmeasured {
                        handle: paths.handle.clone(),
                        harness: None,
                        reason: "metadata-unreadable".to_owned(),
                    });
                    continue;
                }
            }
        } else {
            paths.read_meta().ok()
        };
        if !args.select.matches(meta.as_ref()) {
            continue;
        }
        shown.push(ListedRun { paths, meta, exit });
    }

    if args.summary {
        return print_summary(&shown, &args.consumer, args.json);
    }
    if args.usage {
        return print_usage(
            &store,
            &shown,
            &args,
            (!args.select.all).then_some(cutoff),
            unreadable,
        );
    }

    if args.json {
        let runs: Vec<_> = shown.iter().map(list_json).collect();
        outln!(
            "{}",
            serde_json::to_string_pretty(&runs).context("format run listing as JSON")?
        );
        return Ok(());
    }

    for run in &shown {
        outln!("{}", list_line(run));
    }
    if hidden > 0 {
        outln!("{hidden} finished runs ended more than {} ago; use --all to list them, or --since <duration> to widen the window", args.select.since);
    }
    Ok(())
}

fn print_usage(
    store: &RunStore,
    runs: &[ListedRun],
    args: &ListArgs,
    since: Option<chrono::DateTime<Utc>>,
    unreadable: Vec<agent_delegate::usage::Unmeasured>,
) -> Result<()> {
    let fleet = usage_view(store, runs, args, since, unreadable)?;
    if args.json {
        outln!("{}", serde_json::to_string(&fleet)?);
    } else {
        out!("{}", agent_delegate::usage::render_fleet_usage(&fleet));
    }
    Ok(())
}

fn usage_view(
    store: &RunStore,
    runs: &[ListedRun],
    args: &ListArgs,
    since: Option<chrono::DateTime<Utc>>,
    unreadable: Vec<agent_delegate::usage::Unmeasured>,
) -> Result<agent_delegate::usage::FleetUsage> {
    use agent_delegate::usage;
    let retained = usage::retained_runs(store)?;
    let mut unreadable: BTreeMap<_, _> = unreadable
        .into_iter()
        .chain(retained.unmeasured)
        .map(|run| (run.handle.clone(), run))
        .collect();
    unreadable.retain(|handle, _| {
        retained
            .runs
            .iter()
            .find(|run| &run.handle == handle)
            .is_none_or(|run| {
                args.select.matches(Some(&run.meta))
                    && since.is_none_or(|since| {
                        run.exit
                            .as_ref()
                            .is_none_or(|exit| exit.end_timestamp >= since)
                    })
            })
    });
    let possibly_incomplete = !unreadable.is_empty();
    let mut selected: Vec<_> = runs
        .iter()
        .filter_map(|run| {
            let kept = retained
                .runs
                .iter()
                .find(|kept| kept.handle == run.paths.handle);
            if kept.is_none() {
                unreadable
                    .entry(run.paths.handle.clone())
                    .or_insert_with(|| usage::Unmeasured {
                        handle: run.paths.handle.clone(),
                        harness: run.meta.as_ref().map(|meta| meta.backend.clone()),
                        reason: "selected-run-unreadable".to_owned(),
                    });
            }
            kept
        })
        .collect();
    for run in &retained.runs {
        if run.read_error.is_some()
            && unreadable.contains_key(&run.handle)
            && !selected
                .iter()
                .any(|selected| selected.handle == run.handle)
        {
            selected.push(run);
        }
    }
    for run in &selected {
        if run.read_error.is_some() {
            unreadable.remove(&run.handle);
        }
    }
    let selection = usage::FleetSelection {
        label: args.select.label.clone(),
        change: args.select.change.clone(),
        journal: args.select.journal.clone(),
        caller_session: args.select.caller_session.clone(),
        window: since.map(|since| usage::Window {
            since,
            until: Utc::now(),
        }),
        possibly_incomplete,
    };
    let mut fleet = usage::fleet_usage(
        &retained.runs,
        &selected,
        selection,
        args.by.map(UsageGroupArg::into_group),
    );
    fleet.include_unmeasured_records(unreadable.into_values().collect());
    Ok(fleet)
}

fn print_summary(runs: &[ListedRun], consumer: &str, json: bool) -> Result<()> {
    let (mut running, mut ready, mut stalled, mut hosted) = (0usize, 0usize, 0usize, 0usize);
    for run in runs {
        // A hosted run is neither running locally nor ever ready to collect
        // here; it counts apart until its state is final.
        if let Some(record) = run.meta.as_ref().and_then(|meta| meta.hosted.as_ref()) {
            if !record.effective().state.is_final() {
                hosted += 1;
            }
            continue;
        }
        // An unreadable log leaves only the exit record to classify the run.
        let Ok(events) = agent_delegate::events::read(&run.paths) else {
            if run.exit.is_none() {
                running += 1;
            }
            continue;
        };
        if !events
            .iter()
            .any(|event| agent_delegate::events::is_terminal(&event.kind))
        {
            running += 1;
            let latest_stall = events
                .iter()
                .rev()
                .find(|event| matches!(event.kind.as_str(), "stalled" | "stall-cleared"));
            if latest_stall.is_some_and(|event| event.kind == "stalled") {
                stalled += 1;
            }
        }
        if run.paths.events.exists()
            && agent_delegate::events::pending_in(&events, consumer).is_some()
        {
            ready += 1;
        }
    }
    if json {
        let object = serde_json::json!({
            "schema": "agent-delegate-summary/1",
            "running": running,
            "ready": ready,
            "stalled": stalled,
            "hosted": hosted,
            "total": runs.len(),
        });
        outln!("{}", serde_json::to_string(&object)?);
    } else if hosted > 0 {
        outln!("{running} running · {ready} ready · {stalled} stalled · {hosted} hosted");
    } else {
        outln!("{running} running · {ready} ready · {stalled} stalled");
    }
    Ok(())
}

fn list_line(run: &ListedRun) -> String {
    let Some(meta) = &run.meta else {
        return format!(
            "{} unknown unknown unknown age=unknown state=unknown",
            run.paths.handle
        );
    };
    // An unrouted run's model column says so, and names no model the caller
    // did not.
    let model = if meta.route.is_unrouted() {
        format!(
            "unrouted:{}",
            meta.route.named_model().unwrap_or("backend-default")
        )
    } else {
        meta.route.model.clone()
    };
    let mut line = format!(
        "{} {} {} {} age={} state={}",
        run.paths.handle,
        meta.backend,
        model,
        run_mode_name(meta.mode),
        age_since(meta.start_timestamp),
        list_state(run, meta)
    );
    if let Some(exit) = &run.exit {
        line.push_str(&format!(" ended={}", exit.end_timestamp.to_rfc3339()));
    }
    if let Some(observed) = meta
        .hosted
        .as_ref()
        .and_then(|hosted| hosted.last_observed_at())
    {
        line.push_str(&format!(
            " observed={} observed_age={}",
            observed.to_rfc3339(),
            agent_delegate::hosted::age(observed)
        ));
    }
    line
}

fn list_state(run: &ListedRun, meta: &RunMeta) -> String {
    if run.exit.is_none() && agent_delegate::admission::queued(&run.paths) {
        return "queued".into();
    }
    if let Some(hosted) = &meta.hosted {
        return format!("hosted:{}", hosted.effective().state.as_str());
    }
    match &run.exit {
        Some(exit) => {
            if let Some(lifecycle) = &meta.lifecycle {
                format!("{} with status {}", lifecycle.state.as_str(), exit.status)
            } else {
                format!("exited with status {}", exit.status)
            }
        }
        None if meta.lifecycle.is_some() => meta
            .lifecycle
            .as_ref()
            .map(|lifecycle| lifecycle.state.as_str().to_owned())
            .unwrap_or_else(|| "unknown".to_owned()),
        None if meta
            .codex_daemon
            .as_ref()
            .and_then(|daemon| daemon.proxy_pid)
            .is_some_and(is_process_alive) =>
        {
            "running".to_owned()
        }
        None if meta.child_pid.is_some_and(is_process_alive) => "running".to_owned(),
        None => "unknown".to_owned(),
    }
}

/// The listing as a monitor reads it. Field names match the `meta.json` and
/// `exit` records so a caller can diff one against the other.
fn list_json(run: &ListedRun) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    object.insert("handle".to_owned(), run.paths.handle.clone().into());
    object.insert(
        "admission".into(),
        serde_json::to_value(agent_delegate::admission::local(&run.paths).ok().flatten())
            .unwrap_or_default(),
    );
    if let Some(meta) = &run.meta {
        object.insert("backend".to_owned(), meta.backend.clone().into());
        if let Some(model) = meta.route.named_model() {
            object.insert("model".to_owned(), model.into());
        }
        object.insert(
            "selection_kind".to_owned(),
            meta.route.selection_kind.as_str().into(),
        );
        if let Some(unrouted) = &meta.route.unrouted {
            object.insert("unrouted".to_owned(), serde_json::json!(unrouted));
        }
        if let Some(direction) = &meta.route.direction {
            object.insert("direction".to_owned(), direction.clone().into());
        }
        if let Some(baseline) = &meta.route.baseline {
            object.insert("baseline".to_owned(), baseline.clone().into());
        }
        object.insert("mode".to_owned(), run_mode_name(meta.mode).into());
        object.insert(
            "start_timestamp".to_owned(),
            meta.start_timestamp.to_rfc3339().into(),
        );
    }
    let hosted_state = run
        .meta
        .as_ref()
        .and_then(|meta| meta.hosted.as_ref())
        .map(|hosted| format!("hosted:{}", hosted.effective().state.as_str()));
    let state = match (&run.exit, &run.meta) {
        (None, _) if agent_delegate::admission::queued(&run.paths) => "queued",
        _ if hosted_state.is_some() => hosted_state.as_deref().unwrap_or_default(),
        (Some(_), Some(meta)) if meta.lifecycle.is_some() => meta
            .lifecycle
            .as_ref()
            .map(|lifecycle| lifecycle.state.as_str())
            .unwrap_or("exited"),
        (Some(_), _) => "exited",
        (None, Some(meta)) if meta.lifecycle.is_some() => meta
            .lifecycle
            .as_ref()
            .map(|lifecycle| lifecycle.state.as_str())
            .unwrap_or("unknown"),
        (None, Some(meta))
            if meta
                .codex_daemon
                .as_ref()
                .and_then(|daemon| daemon.proxy_pid)
                .is_some_and(is_process_alive) =>
        {
            "running"
        }
        (None, Some(meta)) if meta.child_pid.is_some_and(is_process_alive) => "running",
        (None, _) => "unknown",
    };
    object.insert("state".to_owned(), state.into());
    if let Some(exit) = &run.exit {
        object.insert("status".to_owned(), exit.status.into());
        object.insert(
            "end_timestamp".to_owned(),
            exit.end_timestamp.to_rfc3339().into(),
        );
        if let Some(reason) = &exit.reason {
            object.insert("reason".to_owned(), reason.clone().into());
        }
    }
    if let Some(hosted) = run.meta.as_ref().and_then(|meta| meta.hosted.as_ref()) {
        let effective = hosted.effective();
        object.insert("execution".to_owned(), "hosted".into());
        object.insert("hosted_state".to_owned(), effective.state.as_str().into());
        if let Some(reason) = effective.reason {
            object.insert("hosted_state_reason".to_owned(), reason.into());
        }
        object.insert("request_id".to_owned(), hosted.request_id.clone().into());
        object.insert(
            "dispatch_digest".to_owned(),
            hosted.dispatch_digest.clone().into(),
        );
        if let Some(session_id) = &hosted.session_id {
            object.insert("provider_session_id".to_owned(), session_id.clone().into());
        }
        object.insert(
            "adapter".to_owned(),
            hosted.adapter.to_string_lossy().into_owned().into(),
        );
        if let Some(observed) = hosted.last_observed_at() {
            object.insert("last_observed_at".to_owned(), observed.to_rfc3339().into());
            object.insert(
                "last_observed_age_secs".to_owned(),
                (Utc::now() - observed).num_seconds().max(0).into(),
            );
        }
        if let Some(watch) = &hosted.watch {
            if let Some(status) = &watch.session_status {
                object.insert("session_status".to_owned(), status.clone().into());
            }
            object.insert("needs_input".to_owned(), watch.needs_input.into());
        }
    }
    if let Some(meta) = &run.meta {
        if let Some(lifecycle) = &meta.lifecycle {
            object.insert(
                "lifecycle_state".to_owned(),
                lifecycle.state.as_str().into(),
            );
            object.insert("round_state".to_owned(), lifecycle.round.as_str().into());
            object.insert(
                "round_deadline".to_owned(),
                lifecycle.round_deadline.to_rfc3339().into(),
            );
            object.insert("cleanup".to_owned(), lifecycle.cleanup.as_str().into());
            object.insert(
                "cu_reservation_cleanup".to_owned(),
                lifecycle
                    .cu_reservation_cleanup
                    .map(|cleanup| cleanup.as_str())
                    .unwrap_or("not-acquired")
                    .into(),
            );
            if let Some(session_id) = &lifecycle.cu_session_id {
                object.insert("cu_session_id".to_owned(), session_id.clone().into());
            }
            if let Some(error) = &lifecycle.cu_reservation_error {
                object.insert("cu_reservation_error".to_owned(), error.clone().into());
            }
            if let Some(playground) = &lifecycle.playground {
                object.insert(
                    "playground_state".to_owned(),
                    playground.state.as_str().into(),
                );
                object.insert("playground_id".to_owned(), playground.id.clone().into());
                object.insert(
                    "playground_retention".to_owned(),
                    playground.retention.as_str().into(),
                );
                object.insert(
                    "playground_cleanup".to_owned(),
                    playground.cleanup.as_str().into(),
                );
                object.insert(
                    "playground_lifetime_deadline".to_owned(),
                    playground.lifetime_deadline.to_rfc3339().into(),
                );
                if let Some(url) = &playground.url {
                    object.insert("playground_url".to_owned(), url.clone().into());
                }
                if let Some(pid) = playground.pid {
                    object.insert("playground_pid".to_owned(), pid.into());
                }
                if let Some(ready_at) = playground.ready_at {
                    object.insert(
                        "playground_ready_at".to_owned(),
                        ready_at.to_rfc3339().into(),
                    );
                }
                if let Some(closed_at) = playground.closed_at {
                    object.insert(
                        "playground_closed_at".to_owned(),
                        closed_at.to_rfc3339().into(),
                    );
                }
                if let Some(error) = &playground.error {
                    object.insert("playground_error".to_owned(), error.clone().into());
                }
                if let Some(owner) = &playground.handed_off_to {
                    object.insert("playground_handed_off_to".to_owned(), owner.clone().into());
                }
            }
            if let Some(reason) = lifecycle.termination_reason {
                object.insert("termination_reason".to_owned(), reason.as_str().into());
            }
            if let Some(outcome) = lifecycle.outcome {
                object.insert("outcome".to_owned(), outcome.as_str().into());
            }
        }
    }
    serde_json::Value::Object(object)
}

/// Parse a retention window written as a count with a unit suffix: `s`, `m`,
/// `h`, or `d`. A bare count is seconds.
fn parse_window(value: &str) -> Result<chrono::Duration> {
    let value = value.trim();
    let (count, unit_seconds) = match value.chars().last() {
        Some('s') => (&value[..value.len() - 1], 1),
        Some('m') => (&value[..value.len() - 1], 60),
        Some('h') => (&value[..value.len() - 1], 3600),
        Some('d') => (&value[..value.len() - 1], 86_400),
        _ => (value, 1),
    };
    let count: i64 = count
        .parse()
        .with_context(|| format!("parse duration {value}"))?;
    if count < 0 {
        bail!("duration {value} is negative");
    }
    count
        .checked_mul(unit_seconds)
        .map(chrono::Duration::seconds)
        .with_context(|| format!("duration {value} is too large"))
}

#[cfg(test)]
mod list_window_tests {
    use super::parse_window;

    #[test]
    fn window_units_scale_and_a_bare_count_is_seconds() {
        assert_eq!(parse_window("45").unwrap().num_seconds(), 45);
        assert_eq!(parse_window("45s").unwrap().num_seconds(), 45);
        assert_eq!(parse_window("90m").unwrap().num_seconds(), 5_400);
        assert_eq!(parse_window("24h").unwrap().num_seconds(), 86_400);
        assert_eq!(parse_window("7d").unwrap().num_seconds(), 604_800);
        assert!(parse_window("").is_err());
        assert!(parse_window("-1h").is_err());
        assert!(parse_window("soon").is_err());
    }
}

fn command_log(args: LogArgs) -> Result<()> {
    let store = RunStore::from_env()?;
    let paths = forwarded_paths(&store, &args.handle, "log")?;
    if !args.follow {
        let log =
            fs::read(&paths.log).with_context(|| format!("read log {}", paths.log.display()))?;
        let output = args
            .tail
            .map(|lines| tail_bytes(&log, lines))
            .unwrap_or(log);
        CliStdout::lock().write_all(&output).context("write log")?;
        return Ok(());
    }

    follow_log(&store, &paths, args.tail)
}

/// Print the run's log as it grows until the run ends; a run a reroute
/// interrupted is followed into the run that continues its work, which is
/// said once on stderr.
fn follow_log(store: &RunStore, paths: &RunPaths, tail: Option<usize>) -> Result<()> {
    let mut paths = paths.clone();
    let mut followed = FollowedLog::default();
    let initial = followed.read_appended(&paths.log)?;
    let initial = match tail {
        Some(lines) => tail_bytes(&initial, lines),
        None => initial,
    };
    let mut stdout = CliStdout::lock();
    stdout.write_all(&initial).context("write initial log")?;
    stdout.flush().context("flush followed log")?;
    drop(stdout);

    loop {
        stream_log_delta(&paths, &mut followed)?;
        if paths.read_exit()?.is_some() {
            match agent_delegate::reroute::forward(&paths)? {
                agent_delegate::reroute::Forward::None => break,
                agent_delegate::reroute::Forward::Pending => {}
                agent_delegate::reroute::Forward::To(next) => {
                    let next = agent_delegate::reroute::resolve(store, &next)?.paths;
                    eprintln!(
                        "agent-delegate: {} was rerouted; the log continues with {}",
                        paths.handle, next.handle
                    );
                    paths = next;
                    followed = FollowedLog::default();
                    continue;
                }
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    Ok(())
}

fn read_brief(path: &Path) -> Result<String> {
    if path == Path::new("-") {
        let mut brief = String::new();
        io::stdin()
            .read_to_string(&mut brief)
            .context("read brief from stdin")?;
        return Ok(brief);
    }
    fs::read_to_string(path).with_context(|| format!("read brief {}", path.display()))
}

fn read_context_file(path: &Path) -> Result<ComputerUseContext> {
    let bytes =
        fs::read(path).with_context(|| format!("read computer-use context {}", path.display()))?;
    let context: ComputerUseContext =
        serde_json::from_slice(&bytes).context("parse computer-use context JSON")?;
    context.validate()?;
    Ok(context)
}

fn context_for_route(
    route: &Route,
    path: Option<&Path>,
    brief: &str,
) -> Result<Option<ComputerUseContext>> {
    if !is_computer_use_route(route) {
        if path.is_some() {
            bail!("--context is only supported for computer-use workers");
        }
        return Ok(None);
    }
    path.map(read_context_file)
        .transpose()
        .map(|context| Some(context.unwrap_or_else(|| ComputerUseContext::from_brief(brief))))
}

fn follow_up_context(
    parent_paths: &RunPaths,
    parent: &RunMeta,
    requested: ComputerUseContext,
) -> Result<ComputerUseContext> {
    let base = parent_paths
        .read_context()?
        .unwrap_or_else(|| ComputerUseContext::from_brief(&requested.operator_intent));
    let uncertain_in_flight = parent.lifecycle.as_ref().is_some_and(|lifecycle| {
        matches!(
            lifecycle.termination_reason,
            Some(
                WorkerTerminationReason::UserCancellation
                    | WorkerTerminationReason::TaskTimeout
                    | WorkerTerminationReason::SupervisorCrash
                    | WorkerTerminationReason::OwnershipMismatch
            )
        ) || lifecycle.outcome == Some(agent_delegate::WorkerOutcome::Uncertain)
    });
    let next = base.for_follow_up(&requested, uncertain_in_flight);
    next.validate()?;
    Ok(next)
}

/// Whether an earlier follow-up of this computer-use parent, queued or
/// dispatched directly, has not finished.
fn follow_up_in_flight(store: &RunStore, parent_paths: &RunPaths) -> Result<bool> {
    let Some(queue) = parent_paths.read_queue()? else {
        return Ok(false);
    };
    for entry in queue
        .entries
        .iter()
        .filter(|entry| entry.superseded_by.is_none())
    {
        if store.paths(&entry.handle)?.read_exit()?.is_none() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Record a follow-up that dispatches without waiting in its parent's queue,
/// so a later follow-up queues behind it.
fn record_dispatched_follow_up(
    store: &RunStore,
    parent_handle: &str,
    child_paths: &RunPaths,
) -> Result<()> {
    store.paths(parent_handle)?.modify_queue(|queue| {
        if queue.version != COMPUTER_USE_QUEUE_VERSION {
            bail!(
                "unsupported computer-use queue version {}; expected {}",
                queue.version,
                COMPUTER_USE_QUEUE_VERSION
            );
        }
        let order = queue.next_order.max(1);
        queue.next_order = order.saturating_add(1);
        queue.entries.push(ComputerUseQueueEntry {
            handle: child_paths.handle.clone(),
            order,
            superseded_by: None,
        });
        Ok(())
    })?;
    Ok(())
}

fn enqueue_follow_up(
    store: &RunStore,
    parent_handle: &str,
    child_paths: &RunPaths,
    supersedes: Option<&str>,
) -> Result<ComputerUseFollowUp> {
    let parent_paths = store.paths(parent_handle)?;
    let superseded_paths = supersedes.map(|handle| store.paths(handle)).transpose()?;

    let mut follow_up = None;
    // The keeper dispatches a queued round under this lock, so the superseded
    // round's state is checked and replaced without a window in which it can
    // start.
    parent_paths.modify_queue(|queue| {
        if queue.version != COMPUTER_USE_QUEUE_VERSION {
            bail!(
                "unsupported computer-use queue version {}; expected {}",
                queue.version,
                COMPUTER_USE_QUEUE_VERSION
            );
        }
        if let Some(paths) = &superseded_paths {
            let old_follow_up = paths
                .read_follow_up()?
                .context("superseded handle is not a queued computer-use follow-up")?;
            if old_follow_up.parent_handle != parent_handle {
                bail!("--supersedes must name a follow-up under the same parent");
            }
            if old_follow_up.superseded_by.is_some() || paths.read_exit()?.is_some() {
                bail!("--supersedes names a follow-up that is already terminal or superseded");
            }
            let meta = paths.read_meta()?;
            if meta.lifecycle.as_ref().map(|lifecycle| lifecycle.state)
                != Some(WorkerLifecycleState::AwaitingContext)
            {
                bail!("--supersedes may name only a queued follow-up");
            }
            if !queue
                .entries
                .iter()
                .any(|entry| entry.handle == paths.handle)
            {
                bail!("superseded follow-up is missing from its parent queue");
            }
        }

        let next_order = queue.next_order.max(1);
        queue.next_order = next_order.saturating_add(1);
        queue.entries.push(ComputerUseQueueEntry {
            handle: child_paths.handle.clone(),
            order: next_order,
            superseded_by: None,
        });
        let queued = ComputerUseFollowUp {
            version: COMPUTER_USE_QUEUE_VERSION,
            parent_handle: parent_handle.to_owned(),
            order: next_order,
            supersedes: supersedes.map(str::to_owned),
            superseded_by: None,
        };
        child_paths.write_follow_up(&queued)?;
        follow_up = Some(queued);

        if let Some(paths) = &superseded_paths {
            let mut old_follow_up = paths
                .read_follow_up()?
                .context("superseded follow-up disappeared")?;
            old_follow_up.superseded_by = Some(child_paths.handle.clone());
            paths.write_follow_up(&old_follow_up)?;
            if let Some(entry) = queue
                .entries
                .iter_mut()
                .find(|entry| entry.handle == paths.handle)
            {
                entry.superseded_by = Some(child_paths.handle.clone());
            }
        }
        Ok(())
    })?;
    follow_up.context("queue did not allocate an order")
}

fn resolve_repo(repo: Option<&Path>) -> Result<PathBuf> {
    let path = repo
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let metadata = fs::metadata(&path)
        .with_context(|| format!("inspect repository directory {}", path.display()))?;
    if !metadata.is_dir() {
        bail!("repository path is not a directory: {}", path.display());
    }
    fs::canonicalize(&path).with_context(|| format!("resolve repository {}", path.display()))
}

fn resolve_requested_route(
    profile: &str,
    backend: Backend,
    variant: Option<String>,
    allow_experimental: bool,
    allow_cross_pool: bool,
    author: Option<&str>,
) -> Result<Route> {
    if let Routing::Unrouted(cause) = agent_delegate::routing()? {
        return unrouted_requested_route(
            profile,
            backend,
            &DirectedArgs::default(),
            variant.as_deref(),
            author,
            None,
            cause,
        );
    }
    let (profile, qualified_variant) = split_profile(profile);
    let mut request = RouteRequest::new(profile, backend.as_str());
    request.author = author.map(str::to_owned);
    let variant = variant.or_else(|| qualified_variant.map(str::to_owned));
    request.variant = variant;
    request.allow_experimental = allow_experimental;
    request.allow_cross_pool = allow_cross_pool;
    let route = resolve_route(&request)?;
    if route.backend != backend.as_str() {
        bail!(
            "agent-routing returned backend {:?} for requested {}",
            route.backend,
            backend
        );
    }
    Ok(route)
}

/// The selection a `run` was asked for: an explicit tuple when the caller
/// named one, and a resolved profile otherwise.
fn requested_route(args: &RunArgs) -> Result<Route> {
    requested_follow_route(
        &args.profile,
        args.backend,
        &args.directed,
        args.options.variant.as_deref(),
        SelectionOptIns::from(&args.options),
        args.options.author.as_deref(),
        None,
    )
}

/// The route of a launch no routing is asked about: the values the caller
/// named, over `kept`, the route of the run a follow-up continues. The
/// routing opt-ins have no policy to opt into and change nothing.
fn unrouted_requested_route(
    profile: &str,
    backend: Backend,
    directed: &DirectedArgs,
    variant: Option<&str>,
    author: Option<&str>,
    kept: Option<&Route>,
    cause: UnroutedCause,
) -> Result<Route> {
    if variant.is_some() {
        bail!(
            "refused: --variant names a route agent-routing resolves, and this run is unrouted ({}); name --model and --effort instead",
            cause.describe()
        );
    }
    let mut request = kept.map(Route::unrouted_request).unwrap_or_default();
    request.profile = profile.to_owned();
    request.backend = backend.as_str().to_owned();
    if names_directed(directed) {
        request.reason = directed.reason.clone();
    }
    for (slot, value) in [
        (&mut request.model, &directed.model),
        (&mut request.effort, &directed.effort),
        (&mut request.provider, &directed.provider),
    ] {
        if value.is_some() {
            slot.clone_from(value);
        }
    }
    if author.is_some() {
        request.author = author.map(str::to_owned);
    }
    agent_delegate::unrouted_route(request, cause)
}

/// Whether the command line names any part of a model tuple.
fn names_directed(directed: &DirectedArgs) -> bool {
    directed.model.is_some()
        || directed.effort.is_some()
        || directed.provider.is_some()
        || directed.reason.is_some()
}

/// Whether the command line names a model tuple: under routing, the whole
/// tuple, which [`directed_values`] refuses in part; unrouted, any part of it.
fn names_selection(directed: &DirectedArgs, variant: Option<&str>) -> Result<bool> {
    match agent_delegate::routing()? {
        Routing::Unrouted(_) => Ok(names_directed(directed)),
        Routing::Routed => Ok(directed_values(directed, variant)?.is_some()),
    }
}

/// The routing opt-ins a launch command passes through to policy.
#[derive(Debug, Clone, Copy)]
struct SelectionOptIns {
    allow_experimental: bool,
    operator_named: bool,
    allow_cross_pool: bool,
}

impl From<&LaunchOptions> for SelectionOptIns {
    fn from(options: &LaunchOptions) -> Self {
        Self {
            allow_experimental: options.allow_experimental,
            operator_named: options.operator_named,
            allow_cross_pool: options.allow_cross_pool,
        }
    }
}

impl From<&FollowOptions> for SelectionOptIns {
    fn from(options: &FollowOptions) -> Self {
        Self {
            allow_experimental: options.allow_experimental,
            operator_named: options.operator_named,
            allow_cross_pool: options.allow_cross_pool,
        }
    }
}

/// Resolve or validate one explicit selection while retaining its execution
/// shape. Runs and follow-ups that name a tuple share this validation path.
fn requested_follow_route(
    profile: &str,
    backend: Backend,
    directed: &DirectedArgs,
    variant: Option<&str>,
    opt_ins: SelectionOptIns,
    author: Option<&str>,
    kept: Option<&Route>,
) -> Result<Route> {
    if let Routing::Unrouted(cause) = agent_delegate::routing()? {
        return unrouted_requested_route(profile, backend, directed, variant, author, kept, cause);
    }
    let SelectionOptIns {
        allow_experimental,
        operator_named,
        allow_cross_pool,
    } = opt_ins;
    let Some(mut request) = directed_request(profile, backend, directed, variant)? else {
        if operator_named {
            bail!("refused: --operator-named names a directed tuple; pass it with --model, --effort, --provider and --reason");
        }
        return resolve_requested_route(
            profile,
            backend,
            variant.map(str::to_owned),
            allow_experimental,
            allow_cross_pool,
            author,
        );
    };
    if author.is_some() {
        bail!("refused: --author requires a resolved review profile, not a directed tuple");
    }
    request.allow_experimental = allow_experimental;
    request.operator_named = operator_named;
    request.allow_cross_pool = allow_cross_pool;
    validate_directed_route(&request, backend)
}

/// Read a directed selection off the command line, if the caller named one.
///
/// All-or-none and exclusive by construction: a partial tuple, a `--variant`,
/// and a variant-qualified `--profile` each name the model a second way, and
/// none of the three reaches the routing CLI. Whether the values themselves
/// are valid stays with `agent-routing`, which owns the policy.
fn directed_request(
    profile: &str,
    backend: Backend,
    directed: &DirectedArgs,
    variant: Option<&str>,
) -> Result<Option<DirectedRequest>> {
    let Some((model, effort, provider, reason)) = directed_values(directed, variant)? else {
        return Ok(None);
    };
    if profile.contains(':') {
        bail!(
            "refused: a directed selection takes a base --profile, and {profile:?} names a variant"
        );
    }
    Ok(Some(DirectedRequest::new(
        profile,
        backend.as_str(),
        model,
        effort,
        provider,
        reason,
    )))
}

/// Return the named tuple only when all four values are present and exclusive.
fn directed_values<'a>(
    directed: &'a DirectedArgs,
    variant: Option<&str>,
) -> Result<Option<(&'a str, &'a str, &'a str, &'a str)>> {
    let named = [
        ("--model", directed.model.as_deref()),
        ("--effort", directed.effort.as_deref()),
        ("--provider", directed.provider.as_deref()),
        ("--reason", directed.reason.as_deref()),
    ];
    let (Some(model), Some(effort), Some(provider), Some(reason)) =
        (named[0].1, named[1].1, named[2].1, named[3].1)
    else {
        let missing = named
            .iter()
            .filter(|(_, value)| value.is_none())
            .map(|(flag, _)| *flag)
            .collect::<Vec<_>>();
        if missing.len() == named.len() {
            return Ok(None);
        }
        bail!(
            "refused: a directed selection names --model, --effort, --provider and --reason together; missing {}",
            missing.join(", ")
        );
    };
    // Every value was present; the partial case returned above.
    if variant.is_some() {
        bail!(
            "refused: --variant resolves a model from the profile and --model names one; pass one, not both"
        );
    }
    Ok(Some((model, effort, provider, reason)))
}

fn validate_directed_route(request: &DirectedRequest, backend: Backend) -> Result<Route> {
    let route = validate_selection(request, &OptIn::ALL)?;
    if route.backend != backend.as_str() {
        bail!(
            "agent-routing validated backend {:?} for requested {}",
            route.backend,
            backend
        );
    }
    Ok(route)
}

/// The route a follow-up launches with.
///
/// A resolved route is reused as recorded. A directed selection keeps its
/// tuple and is validated again, so a fence that moved since the original
/// launch refuses the follow-up instead of inheriting an old approval, and a
/// tuple the current policy spells differently refuses instead of switching
/// models under the same handle. `operator_named` says the operator named the
/// recorded tuple, which is the one opt-in a recorded selection can take
/// without naming its tuple again.
///
/// Unrouted, a follow-up keeps the run's own values without asking routing.
/// A run launched unrouted is refused once routing is on `PATH`: its values
/// were never validated, and keeping them would run them unvalidated under
/// routing.
fn follow_up_route(recorded: &Route, operator_named: bool) -> Result<Route> {
    match agent_delegate::routing()? {
        Routing::Unrouted(cause) => {
            return agent_delegate::unrouted_route(recorded.unrouted_request(), cause)
        }
        Routing::Routed if recorded.is_unrouted() => bail!(
            "refused: this run was launched unrouted and agent-routing is on PATH; a follow-up does not run its unvalidated values under routing: name a route with --profile, --variant or a directed tuple"
        ),
        Routing::Routed => {}
    }
    if !recorded.selection_kind.is_directed() {
        if operator_named {
            bail!("refused: --operator-named names a directed tuple, and this run's route was resolved from its profile");
        }
        return Ok(recorded.clone());
    }
    let mut request = recorded.directed_request()?;
    if operator_named {
        request.operator_named = true;
        request.allow_experimental = false;
    }
    let revalidated = validate_selection(&request, &[OptIn::OperatorNamed])?;
    if revalidated.directed_request()? != request {
        bail!(
            "refused: routing policy now validates this run's directed selection as {} instead of {}; a follow-up keeps its recorded tuple rather than switching models",
            revalidated.directed_tuple(),
            recorded.directed_tuple()
        );
    }
    Ok(revalidated)
}

fn is_computer_use_route(route: &Route) -> bool {
    split_profile(&route.profile).0 == "computer-use"
}

fn selected_round_timeout(
    route: &Route,
    requested: Option<u64>,
    inherited: Option<u64>,
) -> Result<Option<u64>> {
    if is_computer_use_route(route) {
        let timeout = requested
            .or(inherited)
            .context("computer-use requires an explicit --round-timeout on its first dispatch")?;
        if timeout == 0 {
            bail!("computer-use --round-timeout must be greater than zero");
        }
        return Ok(Some(timeout));
    }
    if requested.is_some() {
        bail!("--round-timeout is only supported for computer-use workers");
    }
    Ok(None)
}

fn selected_playground_plan(
    route: &Route,
    playground: bool,
    retain: bool,
) -> Result<Option<PlaygroundPlan>> {
    if !is_computer_use_route(route) {
        if playground || retain {
            bail!("--playground is only supported for computer-use workers");
        }
        return Ok(None);
    }
    if playground || retain {
        Ok(Some(PlaygroundPlan::Start { retain }))
    } else {
        Ok(None)
    }
}

fn follow_playground_plan(
    parent_paths: &RunPaths,
    parent: &RunMeta,
    mode: RunMode,
    queued: bool,
    playground: bool,
    retain: bool,
    round_timeout_secs: Option<u64>,
) -> Result<Option<PlaygroundPlan>> {
    let requested = playground || retain;
    let Some(parent_resource) = parent
        .lifecycle
        .as_ref()
        .and_then(|lifecycle| lifecycle.playground.as_ref())
    else {
        return selected_playground_plan(&parent.route, playground, retain);
    };

    if queued || parent_paths.read_exit()?.is_none() {
        // An active parent cannot lend its playground identity, and a queued
        // round is not the next to use it. An explicitly requested queued
        // round starts its own resource when it dispatches; only a warm
        // resume that dispatches now reuses a retained resource.
        return selected_playground_plan(&parent.route, playground, retain);
    }

    if mode == RunMode::Fork {
        return selected_playground_plan(&parent.route, playground, retain);
    }

    if requested && parent_resource.state == PlaygroundState::Retained {
        if Utc::now() >= parent_resource.lifetime_deadline {
            close_computer_use_playground(parent_paths)?;
            return selected_playground_plan(&parent.route, playground, retain);
        }
        let mut resource = parent_resource.clone();
        if let Some(round_timeout_secs) = round_timeout_secs {
            let now = Utc::now();
            resource.lifetime_deadline = deadline_from(now, round_timeout_secs);
        }
        resource.retention = if retain {
            PlaygroundRetention::Job
        } else {
            PlaygroundRetention::Round
        };
        return Ok(Some(PlaygroundPlan::Reuse {
            resource: Box::new(resource),
            retain,
        }));
    }

    if !requested && parent_resource.state == PlaygroundState::Retained {
        close_computer_use_playground(parent_paths)?;
    }
    selected_playground_plan(&parent.route, playground, retain)
}

/// Split a resolved route's profile into its id and the variant it settled on.
fn split_profile(profile: &str) -> (&str, Option<&str>) {
    match profile.split_once(':') {
        Some((id, variant)) => (id, Some(variant)),
        None => (profile, None),
    }
}

/// Select a rerun's access mode. An explicit flag wins; a same-backend retry
/// keeps what the original recorded.
fn rerun_sandbox(
    explicit: Option<SandboxArg>,
    backend: Backend,
    profile: &str,
    original: &RunMeta,
) -> Result<Option<CodexSandbox>> {
    let original_backend = parse_backend(&original.backend)?;
    match explicit {
        Some(sandbox) => sandbox_for_backend(backend, profile, Some(sandbox)),
        None if backend == original_backend => recorded_sandbox(backend, original),
        None if original_backend == Backend::Codex
            && agent_delegate::codex_sandbox(&original.argv) == Some(CodexSandbox::AutoReview) =>
        {
            bail!("approve-for-me cannot be preserved on another backend; choose --sandbox explicitly")
        }
        // Only an explicit flag chooses a Codex sandbox. Another backend's
        // read-only was an instruction, and its write mode unfenced access.
        None if backend == Backend::Codex => sandbox_for_backend(backend, profile, None),
        // A reroute to another backend derives access the way a fresh run
        // would, because carrying nothing across leaves a backend that
        // requires an access mode without one — discovered after the original
        // has already been killed. It may not widen on the way, though: a run
        // an operator pinned read-only stays read-only on the new backend.
        None => Ok(narrower(
            sandbox_for_backend(backend, profile, None)?,
            recorded_sandbox(original_backend, original)?,
        )),
    }
}

/// Return the more restrictive of two access modes, treating absence as no
/// opinion. Read-only wins over workspace-write, because a reroute may narrow
/// what the operator asked for but must never widen it.
fn narrower(derived: Option<CodexSandbox>, recorded: Option<CodexSandbox>) -> Option<CodexSandbox> {
    match (derived, recorded) {
        (Some(CodexSandbox::ReadOnly), _) | (_, Some(CodexSandbox::ReadOnly)) => {
            Some(CodexSandbox::ReadOnly)
        }
        (Some(CodexSandbox::WorkspaceWrite), Some(CodexSandbox::DangerFullAccess))
        | (Some(CodexSandbox::DangerFullAccess), Some(CodexSandbox::WorkspaceWrite)) => {
            Some(CodexSandbox::WorkspaceWrite)
        }
        (derived, _) => derived,
    }
}

fn sandbox_for_backend(
    backend: Backend,
    profile: &str,
    sandbox: Option<SandboxArg>,
) -> Result<Option<CodexSandbox>> {
    let explicit = sandbox.map(SandboxArg::into_codex_sandbox);
    let desktop = split_profile(profile).0 == "computer-use";
    if explicit == Some(CodexSandbox::DangerFullAccess) && backend != Backend::Codex {
        bail!("--sandbox danger-full-access is only supported for codex");
    }
    if explicit == Some(CodexSandbox::AutoReview) && backend != Backend::Codex {
        bail!("--sandbox approve-for-me is only supported for codex");
    }
    if backend == Backend::Codex
        && desktop
        && explicit.is_some_and(|s| s != CodexSandbox::DangerFullAccess)
    {
        bail!("Codex computer-use requires full access; omit --sandbox or pass danger-full-access");
    }
    match backend {
        Backend::Claude | Backend::Pi | Backend::Antigravity => {
            Ok(Some(sandbox_for_profile(profile, explicit)))
        }
        // Codex runs with the same unfenced user access every Claude and Pi
        // run has; only an explicit read-only or workspace-write narrows it.
        Backend::Codex => Ok(Some(explicit.unwrap_or(CodexSandbox::DangerFullAccess))),
        Backend::OpenCode => Ok(explicit),
    }
}

fn warn_sandbox_profile_mismatch(
    backend: Backend,
    profile: &str,
    explicit_sandbox: Option<SandboxArg>,
    sandbox: Option<CodexSandbox>,
) {
    if let Some(warning) = sandbox_profile_mismatch(backend, profile, explicit_sandbox, sandbox) {
        eprintln!("warning: {warning}");
    }
}

fn sandbox_profile_mismatch(
    backend: Backend,
    profile: &str,
    explicit_sandbox: Option<SandboxArg>,
    sandbox: Option<CodexSandbox>,
) -> Option<String> {
    let explicit_sandbox = explicit_sandbox?;
    let sandbox = sandbox?;
    // Codex access does not follow the profile's shape, so no flag can
    // contradict it; OpenCode takes no flag at all.
    if matches!(backend, Backend::Codex | Backend::OpenCode) {
        return None;
    }

    let expected = sandbox_for_profile(profile, None);
    if sandbox == expected {
        return None;
    }

    // Keep both mismatch directions loud: on Claude and Pi the flag decides
    // whether the run is told to stay read-only, and a silent change in either
    // direction is the failure this launcher exists to remove.
    let shape = if profile_is_write_shaped(profile) {
        "write-shaped"
    } else {
        "read-shaped"
    };
    let access = match sandbox {
        CodexSandbox::ReadOnly => "read-only",
        CodexSandbox::WorkspaceWrite => "write-capable",
        CodexSandbox::DangerFullAccess => "full access",
        CodexSandbox::AutoReview => "workspace access with automatic approval review",
    };
    Some(format!(
        "{shape} profile {profile:?} is dispatched {access} via --sandbox {}; the explicit flag overrides the profile default",
        explicit_sandbox.as_str()
    ))
}

fn check_preconditions(
    backend: Backend,
    sandbox: Option<CodexSandbox>,
    _repo: &Path,
    repo_supplied: bool,
    clean_room: bool,
) -> Result<()> {
    match backend {
        Backend::Codex => {
            if sandbox == Some(CodexSandbox::DangerFullAccess) && !repo_supplied {
                bail!(
                    "refused: a full-access codex run requires --repo; pass --sandbox read-only or workspace-write to narrow it instead"
                )
            }
            if clean_room {
                bail!("refused: --clean-room is only supported for pi")
            }
        }
        Backend::Claude => {
            if sandbox == Some(CodexSandbox::WorkspaceWrite) && !repo_supplied {
                bail!(
                    "refused: a write-capable claude run requires --repo because claude has no OS sandbox"
                )
            }
            if clean_room {
                bail!("refused: --clean-room is only supported for pi")
            }
        }
        Backend::Pi => {
            if sandbox == Some(CodexSandbox::WorkspaceWrite) && !repo_supplied {
                bail!(
                    "refused: a write-capable pi run requires --repo because pi has no OS sandbox"
                )
            }
        }
        Backend::OpenCode => {
            if sandbox.is_some() {
                bail!("refused: opencode has no OS sandbox; omit --sandbox")
            }
            if clean_room {
                bail!("refused: --clean-room is only supported for pi")
            }
            check_opencode_auth()?;
        }
        Backend::Antigravity => {
            if sandbox == Some(CodexSandbox::WorkspaceWrite) && !repo_supplied {
                bail!(
                    "refused: a write-capable antigravity run requires --repo because antigravity has no OS sandbox"
                )
            }
            if clean_room {
                bail!("refused: --clean-room is only supported for pi")
            }
        }
    }
    Ok(())
}

fn check_opencode_auth() -> Result<()> {
    let output = process::Command::new(OPENCODE_PROGRAM)
        .args(["auth", "list"])
        .stdin(Stdio::null())
        .output()
        .context("refused: run opencode2 auth list")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let auth_output = format!("{stdout}\n{stderr}");
    if !output.status.success() || !auth_output.contains("OpenCode Go") {
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else if !stdout.trim().is_empty() {
            stdout.trim()
        } else {
            "OpenCode Go is not listed"
        };
        bail!("refused: opencode2 auth list does not contain OpenCode Go: {detail}")
    }
    Ok(())
}

fn effective_label(label: Option<&str>, backend: Backend) -> Result<String> {
    sanitize_label(label.unwrap_or(backend.as_str()))
}

fn selected_arc_options(
    arc: bool,
    change: Option<String>,
    journal: Option<String>,
    on_behalf_of: Option<String>,
) -> Option<ArcOptions> {
    arc.then_some(ArcOptions {
        change,
        journal,
        on_behalf_of,
    })
}

/// A follow-up of an Arc-enabled run is its own Arc dispatch. It inherits the
/// parent's subject and principal unless it names its own.
fn follow_up_arc_options(
    parent: Option<&ArcMeta>,
    arc: bool,
    change: Option<String>,
    journal: Option<String>,
    on_behalf_of: Option<String>,
) -> Option<ArcOptions> {
    let Some(parent) = parent else {
        return selected_arc_options(arc, change, journal, on_behalf_of);
    };
    let (change, journal) = if change.is_some() || journal.is_some() {
        (change, journal)
    } else {
        (parent.change.clone(), parent.journal.clone())
    };
    Some(ArcOptions {
        change,
        journal,
        on_behalf_of: on_behalf_of.or_else(|| parent.on_behalf_of.clone()),
    })
}

fn pi_options(
    backend: Backend,
    profile: &str,
    sandbox: Option<CodexSandbox>,
    clean_room: bool,
) -> PiOperationOptions {
    if backend == Backend::Pi {
        PiOperationOptions::for_profile(profile, sandbox, clean_room)
    } else {
        let context = if clean_room {
            PiContext::CleanRoom
        } else {
            PiContext::Default
        };
        PiOperationOptions {
            mode: PiMode::ReadOnly,
            context,
        }
    }
}

/// Read the access a recorded run was launched with. A Claude run is
/// read-only when it carries the read-only instruction or Claude's `plan`
/// permission mode, which earlier records carry. Pi's write mode and Claude's
/// other runs map to workspace-write; OpenCode records none.
fn recorded_sandbox(backend: Backend, meta: &RunMeta) -> Result<Option<CodexSandbox>> {
    match backend {
        Backend::Codex => agent_delegate::codex_sandbox(&meta.argv)
            .context("recorded codex run has no valid access mode")
            .map(Some),
        Backend::Claude => {
            let permission_mode = meta
                .argv
                .windows(2)
                .find(|pair| pair[0] == "--permission-mode")
                .map(|pair| pair[1].as_str());
            match permission_mode {
                Some("plan") => Ok(Some(CodexSandbox::ReadOnly)),
                Some("bypassPermissions") if agent_delegate::instructs_read_only(&meta.argv) => {
                    Ok(Some(CodexSandbox::ReadOnly))
                }
                Some("bypassPermissions") => Ok(Some(CodexSandbox::WorkspaceWrite)),
                _ => bail!("recorded claude run has no valid access mode"),
            }
        }
        Backend::Pi => Ok(Some(match recorded_pi_options(meta).mode {
            PiMode::ReadOnly => CodexSandbox::ReadOnly,
            PiMode::Write => CodexSandbox::WorkspaceWrite,
        })),
        Backend::OpenCode => Ok(None),
        Backend::Antigravity => {
            if meta.read_only == Some(true) || antigravity_is_read_only(&meta.argv) {
                Ok(Some(CodexSandbox::ReadOnly))
            } else if meta.read_only == Some(false)
                || meta
                    .argv
                    .iter()
                    .any(|arg| arg == "--dangerously-skip-permissions")
            {
                Ok(Some(CodexSandbox::WorkspaceWrite))
            } else {
                bail!("recorded antigravity run has no valid access mode")
            }
        }
    }
}

/// Read a recorded Pi run's options. A run is read-only when it carries the
/// read-only instruction or, as earlier records do, a tool allowlist drawn
/// only from the read-only tools.
fn recorded_pi_options(meta: &RunMeta) -> PiOperationOptions {
    let read_only_allowlist = meta.argv.windows(2).any(|pair| {
        pair[0] == "--tools"
            && pair[1]
                .split(',')
                .all(|tool| ["read", "grep", "find", "ls"].contains(&tool))
    });
    let mode = if read_only_allowlist || agent_delegate::instructs_read_only(&meta.argv) {
        PiMode::ReadOnly
    } else {
        PiMode::Write
    };
    let context = if ["--no-extensions", "--no-skills", "--no-context-files"]
        .iter()
        .all(|flag| meta.argv.iter().any(|argument| argument == flag))
    {
        PiContext::CleanRoom
    } else {
        PiContext::Default
    };
    PiOperationOptions { mode, context }
}

fn recorded_clean_room(meta: &RunMeta) -> bool {
    ["--no-extensions", "--no-skills", "--no-context-files"]
        .iter()
        .all(|flag| meta.argv.iter().any(|argument| argument == flag))
}

fn reject_recorded_route_overrides(options: &FollowOptions, selection: bool) -> Result<()> {
    if options.repo.is_some()
        || options.sandbox.is_some()
        || ((options.allow_experimental || options.allow_cross_pool) && !selection)
        || options.clean_room
    {
        bail!("refused: a stored handle supplies its original route, cwd, and isolation")
    }
    Ok(())
}

/// The profile a stored handle's route is re-resolved in, when the
/// continuation names `--profile` or `--variant`: the run's own base
/// profile, on its own backend.
fn reresolved_profile(
    options: &FollowOptions,
    parent: &RunMeta,
    backend: Backend,
) -> Result<Option<(String, Option<String>)>> {
    if let Some(requested) = options.backend {
        if requested != backend {
            bail!("refused: a stored handle keeps its backend ({backend}); another backend cannot continue its session");
        }
    }
    if options.profile.is_none() && options.variant.is_none() {
        return Ok(None);
    }
    let base = parent
        .route
        .base_profile
        .clone()
        .unwrap_or_else(|| split_profile(&parent.route.profile).0.to_owned());
    let (named, qualified) = match options.profile.as_deref() {
        Some(profile) => {
            let (named, variant) = split_profile(profile);
            (named.to_owned(), variant.map(str::to_owned))
        }
        None => (base.clone(), None),
    };
    if named != base {
        bail!("refused: a stored handle keeps its profile ({base}); --profile and --variant choose a route of it");
    }
    Ok(Some((base, options.variant.clone().or(qualified))))
}

fn parse_backend(value: &str) -> Result<Backend> {
    value
        .parse()
        .map_err(|error: String| anyhow::anyhow!(error))
}

fn effective_cwd(invocation: &Invocation) -> Result<PathBuf> {
    let cwd = invocation.cwd.clone().unwrap_or_else(|| PathBuf::from("."));
    fs::canonicalize(&cwd).with_context(|| format!("resolve child cwd {}", cwd.display()))
}

fn age_since(start: chrono::DateTime<Utc>) -> String {
    let seconds = (Utc::now() - start).num_seconds().max(0) as u64;
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m{}s", seconds / 60, seconds % 60)
    } else {
        format!("{}h{}m", seconds / 3600, (seconds % 3600) / 60)
    }
}

fn run_mode_name(mode: RunMode) -> &'static str {
    match mode {
        RunMode::Run => "run",
        RunMode::Resume => "resume",
        RunMode::Fork => "fork",
    }
}

fn tail_bytes(bytes: &[u8], lines: usize) -> Vec<u8> {
    if lines == 0 || bytes.is_empty() {
        return Vec::new();
    }
    let mut starts = vec![0usize];
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'\n' && index + 1 < bytes.len() {
            starts.push(index + 1);
        }
    }
    let start = starts
        .get(starts.len().saturating_sub(lines))
        .copied()
        .unwrap_or(0);
    bytes[start..].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_delegate::{detect_first_artifact, HarnessObservation, SessionFileObservation};

    #[test]
    fn usage_keeps_a_run_that_disappeared_after_listing() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/usage-disappeared-{}", std::process::id()));
        let store = RunStore::new(&root);
        let listed = ListedRun {
            paths: store.paths("vanished").unwrap(),
            meta: None,
            exit: None,
        };
        let Some(Command::List(args)) =
            Cli::try_parse_from(["agent-delegate", "list", "--usage", "--all", "--json"])
                .unwrap()
                .command
        else {
            panic!("list args")
        };
        let fleet = usage_view(&store, &[listed], &args, None, Vec::new()).unwrap();
        assert!(fleet.selection.possibly_incomplete);
        assert_eq!(fleet.unmeasured[0].handle, "vanished");
        assert_eq!(fleet.unmeasured[0].reason, "selected-run-unreadable");
    }

    fn parse_follow_options(extra: &[&str]) -> FollowOptions {
        let argv = ["agent-delegate", "resume", "handle", "--brief", "brief.md"]
            .into_iter()
            .chain(extra.iter().copied());
        match Cli::try_parse_from(argv).unwrap().command {
            Some(Command::Resume(args)) => args.options,
            other => panic!("expected resume, got {other:?}"),
        }
    }

    #[test]
    fn stored_handle_refuses_cross_pool_opt_in_it_cannot_honor() {
        let options = parse_follow_options(&["--allow-cross-pool"]);
        assert!(reject_recorded_route_overrides(&options, false).is_err());
        assert!(reject_recorded_route_overrides(&options, true).is_ok());
    }

    #[test]
    fn codex_defaults_to_full_access_and_narrows_on_request() {
        for profile in ["plan", "review", "implement", "computer-use"] {
            assert_eq!(
                sandbox_for_backend(Backend::Codex, profile, None).unwrap(),
                Some(CodexSandbox::DangerFullAccess)
            );
            assert_eq!(
                sandbox_for_backend(Backend::Codex, profile, Some(SandboxArg::DangerFullAccess))
                    .unwrap(),
                Some(CodexSandbox::DangerFullAccess)
            );
        }
        assert_eq!(
            sandbox_for_backend(Backend::Codex, "execute", Some(SandboxArg::ReadOnly)).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        assert!(sandbox_for_backend(
            Backend::Codex,
            "computer-use",
            Some(SandboxArg::WorkspaceWrite)
        )
        .is_err());
        for backend in [
            Backend::Pi,
            Backend::Claude,
            Backend::OpenCode,
            Backend::Antigravity,
        ] {
            assert!(
                sandbox_for_backend(backend, "implement", Some(SandboxArg::DangerFullAccess))
                    .is_err()
            );
        }

        assert!(check_preconditions(
            Backend::Codex,
            Some(CodexSandbox::DangerFullAccess),
            Path::new("/repo"),
            false,
            false
        )
        .is_err());
        assert!(check_preconditions(
            Backend::Codex,
            Some(CodexSandbox::DangerFullAccess),
            Path::new("/repo"),
            true,
            false
        )
        .is_ok());
        assert!(check_preconditions(
            Backend::Codex,
            Some(CodexSandbox::ReadOnly),
            Path::new("/repo"),
            false,
            false
        )
        .is_ok());
        assert!(sandbox_profile_mismatch(
            Backend::Codex,
            "review",
            Some(SandboxArg::DangerFullAccess),
            Some(CodexSandbox::DangerFullAccess)
        )
        .is_none());
        assert_eq!(
            narrower(
                Some(CodexSandbox::DangerFullAccess),
                Some(CodexSandbox::WorkspaceWrite)
            ),
            Some(CodexSandbox::WorkspaceWrite)
        );
    }

    #[test]
    fn computer_use_round_timeout_is_required_without_changing_coding_defaults() {
        let mut computer_use = resolved_test_route(
            "computer-use",
            "pi",
            r#"{"backend":"pi","effort":"low","model":"model","profile":"computer-use","provider":"provider","route_version":"version","stability":"stable"}"#,
        );
        assert_eq!(computer_use.profile, "computer-use");
        assert!(selected_round_timeout(&computer_use, None, None).is_err());
        assert_eq!(
            selected_round_timeout(&computer_use, Some(4), None).unwrap(),
            Some(4)
        );
        computer_use.profile = "implement".to_owned();
        assert_eq!(
            selected_round_timeout(&computer_use, None, None).unwrap(),
            None
        );
        assert!(selected_round_timeout(&computer_use, Some(4), None).is_err());
    }

    #[test]
    fn playground_requests_are_explicit_and_coding_runs_reject_them() {
        let computer_use = resolved_test_route(
            "computer-use",
            "pi",
            r#"{"backend":"pi","effort":"low","model":"model","profile":"computer-use","provider":"provider","route_version":"version","stability":"stable"}"#,
        );
        assert!(matches!(
            selected_playground_plan(&computer_use, true, false).unwrap(),
            Some(PlaygroundPlan::Start { retain: false })
        ));
        assert!(matches!(
            selected_playground_plan(&computer_use, false, true).unwrap(),
            Some(PlaygroundPlan::Start { retain: true })
        ));

        let coding = resolved_test_route(
            "implement",
            "pi",
            r#"{"backend":"pi","effort":"low","model":"model","profile":"implement","provider":"provider","route_version":"version","stability":"stable"}"#,
        );
        assert!(selected_playground_plan(&coding, true, false).is_err());
        assert!(selected_playground_plan(&coding, false, false)
            .unwrap()
            .is_none());
    }

    use crate::common;

    #[test]
    fn a_reroute_keeps_the_profile_resolvable_and_never_widens_access() {
        // A resolved claude route records `review:opus`, which the resolver
        // refuses as a profile id, and a reroute that carries no access mode
        // reaches the launch with nothing to fence the child by.
        assert_eq!(split_profile("review:opus"), ("review", Some("opus")));
        assert_eq!(split_profile("review"), ("review", None));

        // A reroute derives access from the profile but may not widen: a run
        // an operator pinned read-only stays read-only on the new backend.
        assert_eq!(
            narrower(
                Some(CodexSandbox::WorkspaceWrite),
                Some(CodexSandbox::ReadOnly)
            ),
            Some(CodexSandbox::ReadOnly)
        );
        assert_eq!(
            narrower(
                Some(CodexSandbox::ReadOnly),
                Some(CodexSandbox::WorkspaceWrite)
            ),
            Some(CodexSandbox::ReadOnly)
        );
        assert_eq!(
            narrower(Some(CodexSandbox::WorkspaceWrite), None),
            Some(CodexSandbox::WorkspaceWrite)
        );
        assert_eq!(narrower(None, Some(CodexSandbox::WorkspaceWrite)), None);

        for (backend, expected) in [
            (Backend::Claude, Some(CodexSandbox::ReadOnly)),
            (Backend::Pi, Some(CodexSandbox::ReadOnly)),
            (Backend::Codex, Some(CodexSandbox::DangerFullAccess)),
        ] {
            assert_eq!(
                sandbox_for_backend(backend, "review", None).unwrap(),
                expected
            );
        }
        assert_eq!(
            sandbox_for_backend(Backend::Claude, "implement", None).unwrap(),
            Some(CodexSandbox::WorkspaceWrite)
        );
    }

    fn resolved_test_route(profile: &str, backend: &str, json: &str) -> Route {
        common::resolved_route(profile, backend, json)
    }

    fn pi_meta(profile: &str, argv: &[&str]) -> RunMeta {
        recorded_meta(Backend::Pi, profile, argv)
    }

    fn recorded_meta(backend: Backend, profile: &str, argv: &[&str]) -> RunMeta {
        let start_timestamp = Utc::now();
        RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
            route: resolved_test_route(
                profile,
                backend.as_str(),
                &format!(
                    r#"{{"backend":"{backend}","effort":"low","model":"model","profile":"{profile}",
                        "provider":"provider","route_version":"v","stability":"stable"}}"#
                ),
            ),
            backend: backend.as_str().to_owned(),
            mode: RunMode::Run,
            program: backend.as_str().to_owned(),
            argv: argv.iter().map(|argument| (*argument).to_owned()).collect(),
            cwd: PathBuf::from("/repo"),
            repo: PathBuf::from("/repo"),
            brief_path: PathBuf::from("/run/brief"),
            brief_source: "brief.md".to_owned(),
            label: "run".to_owned(),
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: None,
            child_pid: None,
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp,
            first_output_deadline: deadline_from(start_timestamp, 90),
            first_output_timeout_secs: 90,
            stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            arc: None,
            lifecycle: None,
            hosted: None,
        }
    }

    #[test]
    fn recorded_claude_access_reads_the_instruction_and_old_plan_records() {
        let read_only = format!(
            "{} {}",
            agent_delegate::CLAUDE_HEADLESS_INSTRUCTION,
            agent_delegate::READ_ONLY_INSTRUCTION
        );
        for (argv, expected) in [
            (
                vec!["-p", "--permission-mode", "plan", "--", "brief"],
                CodexSandbox::ReadOnly,
            ),
            (
                vec![
                    "-p",
                    "--permission-mode",
                    "plan",
                    "--tools=Read,Grep",
                    "--",
                    "brief",
                ],
                CodexSandbox::ReadOnly,
            ),
            (
                vec![
                    "-p",
                    "--permission-mode",
                    "bypassPermissions",
                    "--append-system-prompt",
                    &read_only,
                    "--",
                    "brief",
                ],
                CodexSandbox::ReadOnly,
            ),
            (
                vec![
                    "-p",
                    "--permission-mode",
                    "bypassPermissions",
                    "--append-system-prompt",
                    agent_delegate::CLAUDE_HEADLESS_INSTRUCTION,
                    "--",
                    "brief",
                ],
                CodexSandbox::WorkspaceWrite,
            ),
            (
                vec![
                    "-p",
                    "--permission-mode",
                    "bypassPermissions",
                    "--",
                    "brief",
                ],
                CodexSandbox::WorkspaceWrite,
            ),
        ] {
            let meta = recorded_meta(Backend::Claude, "review", &argv);
            assert_eq!(
                recorded_sandbox(Backend::Claude, &meta).unwrap(),
                Some(expected),
                "{argv:?}"
            );
        }
        let unknown = recorded_meta(Backend::Claude, "review", &["-p", "--", "brief"]);
        assert!(recorded_sandbox(Backend::Claude, &unknown).is_err());
    }

    #[test]
    fn recorded_antigravity_access_reads_plan_mode_and_skip_permissions() {
        assert_eq!(
            sandbox_for_backend(Backend::Antigravity, "implement", None).unwrap(),
            Some(CodexSandbox::WorkspaceWrite)
        );
        assert_eq!(
            sandbox_for_backend(Backend::Antigravity, "review", None).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        assert!(check_preconditions(
            Backend::Antigravity,
            Some(CodexSandbox::WorkspaceWrite),
            Path::new("/repo"),
            false,
            false
        )
        .is_err());
        assert!(check_preconditions(
            Backend::Antigravity,
            Some(CodexSandbox::ReadOnly),
            Path::new("/repo"),
            false,
            false
        )
        .is_ok());
        assert!(check_preconditions(
            Backend::Antigravity,
            Some(CodexSandbox::ReadOnly),
            Path::new("/repo"),
            true,
            true
        )
        .is_err());

        let mut ro = recorded_meta(
            Backend::Antigravity,
            "review",
            &[
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--dangerously-skip-permissions",
            ],
        );
        ro.read_only = Some(true);
        assert_eq!(
            recorded_sandbox(Backend::Antigravity, &ro).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        let ro_one_shot = recorded_meta(
            Backend::Antigravity,
            "review",
            &[
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--dangerously-skip-permissions",
                "-p",
                agent_delegate::READ_ONLY_INSTRUCTION,
            ],
        );
        assert_eq!(
            recorded_sandbox(Backend::Antigravity, &ro_one_shot).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        let mut rw = recorded_meta(
            Backend::Antigravity,
            "implement",
            &[
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--dangerously-skip-permissions",
            ],
        );
        rw.read_only = Some(false);
        assert_eq!(
            recorded_sandbox(Backend::Antigravity, &rw).unwrap(),
            Some(CodexSandbox::WorkspaceWrite)
        );
        let unknown = recorded_meta(
            Backend::Antigravity,
            "review",
            &["--output-format", "stream-json", "-p", "brief"],
        );
        assert!(recorded_sandbox(Backend::Antigravity, &unknown).is_err());
    }

    #[test]
    fn recorded_pi_access_reads_the_instruction_and_old_read_only_allowlists() {
        for (argv, expected) in [
            (
                vec![
                    "-p",
                    "--append-system-prompt",
                    agent_delegate::READ_ONLY_INSTRUCTION,
                    "--",
                    "brief",
                ],
                PiMode::ReadOnly,
            ),
            (
                vec!["-p", "--tools", "read,grep,find,ls", "--", "brief"],
                PiMode::ReadOnly,
            ),
            (
                vec!["-p", "--tools", "read,ls", "--", "brief"],
                PiMode::ReadOnly,
            ),
            (
                vec!["-p", "--tools", "read,bash", "--", "brief"],
                PiMode::Write,
            ),
            (vec!["-p", "--", "brief"], PiMode::Write),
        ] {
            let meta = pi_meta("review", &argv);
            assert_eq!(recorded_pi_options(&meta).mode, expected, "{argv:?}");
            let sandbox = match expected {
                PiMode::ReadOnly => CodexSandbox::ReadOnly,
                PiMode::Write => CodexSandbox::WorkspaceWrite,
            };
            assert_eq!(
                recorded_sandbox(Backend::Pi, &meta).unwrap(),
                Some(sandbox),
                "{argv:?}"
            );
        }
    }

    #[test]
    fn a_reroute_carries_read_only_as_an_instruction_and_never_as_a_fence() {
        let instruction = [
            "--append-system-prompt",
            agent_delegate::READ_ONLY_INSTRUCTION,
        ];
        let pinned = pi_meta(
            "implement",
            &["-p", instruction[0], instruction[1], "brief"],
        );
        let review = pi_meta("review", &["-p", instruction[0], instruction[1], "brief"]);
        let old_review = pi_meta("review", &["-p", "--tools", "read,grep,find,ls", "brief"]);
        let write = pi_meta("implement", &["-p", "brief"]);
        let claude_review = recorded_meta(
            Backend::Claude,
            "review",
            &["-p", "--permission-mode", "plan", "--", "brief"],
        );
        let claude_write = recorded_meta(
            Backend::Claude,
            "implement",
            &[
                "-p",
                "--permission-mode",
                "bypassPermissions",
                "--",
                "brief",
            ],
        );
        let codex_read_only = recorded_meta(
            Backend::Codex,
            "implement",
            &["exec", "-s", "read-only", "-C", "/repo", "-"],
        );

        // An implement run pinned read-only keeps the instruction on Claude,
        // and a Codex run an operator narrowed keeps it on Pi.
        assert_eq!(
            rerun_sandbox(None, Backend::Claude, "implement", &pinned).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        assert_eq!(
            rerun_sandbox(None, Backend::Pi, "implement", &codex_read_only).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
        // Another backend's record never selects a Codex sandbox: read-only
        // there was an instruction, and write mode is unfenced access.
        for original in [&review, &old_review, &write, &claude_review, &claude_write] {
            assert_eq!(
                rerun_sandbox(None, Backend::Codex, "review", original).unwrap(),
                Some(CodexSandbox::DangerFullAccess)
            );
        }
        // An explicit flag remains the operator's decision.
        assert_eq!(
            rerun_sandbox(
                Some(SandboxArg::WorkspaceWrite),
                Backend::Claude,
                "implement",
                &pinned
            )
            .unwrap(),
            Some(CodexSandbox::WorkspaceWrite)
        );
        assert_eq!(
            rerun_sandbox(Some(SandboxArg::ReadOnly), Backend::Codex, "review", &write).unwrap(),
            Some(CodexSandbox::ReadOnly)
        );
    }

    #[test]
    fn sandbox_mismatch_warning_names_profile_and_explicit_flag() {
        let write_warning = sandbox_profile_mismatch(
            Backend::Pi,
            "implement",
            Some(SandboxArg::ReadOnly),
            Some(CodexSandbox::ReadOnly),
        )
        .unwrap();
        assert!(write_warning.contains("write-shaped profile \"implement\""));
        assert!(write_warning.contains("read-only"));
        assert!(write_warning.contains("--sandbox read-only"));

        let read_warning = sandbox_profile_mismatch(
            Backend::Pi,
            "extract",
            Some(SandboxArg::WorkspaceWrite),
            Some(CodexSandbox::WorkspaceWrite),
        )
        .unwrap();
        assert!(read_warning.contains("read-shaped profile \"extract\""));
        assert!(read_warning.contains("write-capable"));
        assert!(read_warning.contains("--sandbox workspace-write"));

        assert!(sandbox_profile_mismatch(
            Backend::Pi,
            "implement",
            None,
            Some(CodexSandbox::WorkspaceWrite),
        )
        .is_none());
    }

    #[test]
    fn rerun_refuses_after_a_first_artifact() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("target/rerun-tests-{}", process::id()));
        fs::create_dir_all(&root).unwrap();
        let store = RunStore::new(&root);
        let paths = store.create_run(Some("run"), "pi").unwrap();
        let start_timestamp = Utc::now() - Duration::from_secs(120);
        let meta = RunMeta {
            claude_bash_timeouts: None,
            read_only: None,
            codex_daemon: None,
            memory: None,
            route: resolved_test_route(
                "extract",
                "pi",
                r#"{"backend":"pi","effort":"low","model":"model","profile":"extract",
                    "provider":"provider","route_version":"v","stability":"stable"}"#,
            ),
            backend: "pi".to_owned(),
            mode: RunMode::Run,
            program: "pi".to_owned(),
            argv: vec!["-p".to_owned()],
            cwd: PathBuf::from("/repo"),
            repo: PathBuf::from("/repo"),
            brief_path: PathBuf::from("/run/brief"),
            brief_source: "brief.md".to_owned(),
            label: "run".to_owned(),
            caller: None,
            caller_candidates: Vec::new(),
            consumer: None,
            t3_thread: None,
            session_id: None,
            child_pid: None,
            child_start_time_ticks: None,
            supervisor_pid: None,
            supervisor_start_time_ticks: None,
            supervisor_unit: None,
            shared_helpers: Vec::new(),
            cancel_commands: Vec::new(),
            cancel_signal_command_id: None,
            cancel_signal_sent: None,
            start_timestamp,
            first_output_deadline: deadline_from(start_timestamp, 90),
            first_output_timeout_secs: 90,
            stall_after_secs: agent_delegate::activity::DEFAULT_STALL_AFTER,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            arc: None,
            lifecycle: None,
            hosted: None,
        };
        paths.write_meta(&meta).unwrap();
        fs::write(&paths.log, "started\n").unwrap();
        let detected = detect_first_artifact(
            &paths,
            &HarnessObservation::NotRegistered,
            &SessionFileObservation::Missing {
                expected: paths.dir.join("missing-session.jsonl"),
            },
        );
        let FirstArtifactObservation::Found(artifact) = detected else {
            panic!("log bytes must be a first artifact");
        };

        let error = ensure_rerun_eligible(
            &paths.handle,
            &meta,
            &FirstArtifactObservation::Found(artifact),
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("already started; its first artifact was log bytes"));

        let undetermined = FirstArtifactObservation::Undetermined {
            reason: "backend session lookup (native lookup pending)".into(),
        };
        let error = ensure_rerun_eligible(&paths.handle, &meta, &undetermined).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("could not be ruled out: backend session lookup (native lookup pending)"),
            "{error}"
        );
        ensure_rerun_eligible(&paths.handle, &meta, &FirstArtifactObservation::Absent).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    fn directed(model: &str, effort: &str, provider: &str, reason: &str) -> DirectedArgs {
        DirectedArgs {
            model: Some(model.to_owned()),
            effort: Some(effort.to_owned()),
            provider: Some(provider.to_owned()),
            reason: Some(reason.to_owned()),
        }
    }

    #[test]
    fn a_complete_directed_group_becomes_one_request() {
        let request = directed_request(
            "implement",
            Backend::Codex,
            &directed(
                "fixture-model",
                "medium",
                "openai-codex",
                "operator directed",
            ),
            None,
        )
        .unwrap()
        .expect("a named tuple");
        assert_eq!(request.profile, "implement");
        assert_eq!(request.backend, "codex");
        assert_eq!(request.model, "fixture-model");
        assert_eq!(request.effort, "medium");
        assert_eq!(request.provider, "openai-codex");
        assert_eq!(request.reason, "operator directed");
        assert!(!request.allow_experimental);
        assert!(!request.allow_cross_pool);
    }

    #[test]
    fn an_absent_directed_group_leaves_resolution_alone() {
        let absent =
            directed_request("implement", Backend::Codex, &DirectedArgs::default(), None).unwrap();
        assert!(absent.is_none());
    }

    #[test]
    fn a_partial_directed_group_names_what_is_missing() {
        let mut args = directed(
            "fixture-model",
            "medium",
            "openai-codex",
            "operator directed",
        );
        args.provider = None;
        args.reason = None;
        let error = directed_request("implement", Backend::Codex, &args, None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("--provider"), "{error}");
        assert!(error.contains("--reason"), "{error}");
        assert!(error.contains("missing --provider, --reason"), "{error}");
    }

    #[test]
    fn a_named_model_excludes_the_other_ways_to_name_one() {
        let args = directed(
            "fixture-model",
            "medium",
            "openai-codex",
            "operator directed",
        );
        let variant = directed_request("implement", Backend::Codex, &args, Some("fixture-variant"))
            .unwrap_err()
            .to_string();
        assert!(variant.contains("--variant"), "{variant}");
        let qualified = directed_request("implement:fixture-variant", Backend::Codex, &args, None)
            .unwrap_err()
            .to_string();
        assert!(qualified.contains("base --profile"), "{qualified}");
    }
}
