pub mod acp;
pub mod activity;
pub mod admission;
mod arc;
mod background;
#[cfg(test)]
mod build_version;
pub mod capacity;
mod codex;
mod config;
mod contracts;
pub mod control;
pub mod cos;
mod cu;
pub mod daemon;
pub mod dash;
pub mod delivery;
pub mod events;
pub mod evidence;
pub mod exchange;
pub mod exchange_cli;
pub mod follow;
pub mod guide;
pub mod hosted;
pub mod hosted_watch;
mod invocation;
pub mod launch_parent;
pub mod memory;
mod native_lookup;
pub mod pickup;
pub mod pickup_facts;
pub mod pickup_io;
pub mod pickup_machine;
pub mod pickup_reconcile;
pub mod pickup_run;
pub mod pickup_select;
mod process;
pub mod receipt;
pub mod reroute;
mod route;
mod state_file;
mod status;
mod store;
pub mod subscription;
pub mod swarm;
mod terminal;
pub mod timeline;
pub mod usage;
pub mod user_unit;
mod watch;

pub use arc::{
    arc_outcome, bind_identified_executor, build_arc_bind_args, build_arc_dispatch_args,
    build_arc_end_args, main_checkout, parse_dispatch_event_id, record_arc_end, record_bind,
    record_dispatch, record_end, report_bind_failure, ArcOptions, ArcOutcome,
};
pub use contracts::{backend_contracts, computer_use_brief_template, computer_use_contract};
pub use invocation::{
    antigravity_is_read_only, antigravity_prompt_for_sandbox, attach_codex_images,
    build_antigravity_invocation, build_antigravity_invocation_with_steering,
    build_claude_invocation, build_claude_invocation_with_steering, build_codex_invocation,
    build_codex_steerable_invocation, build_opencode_invocation, build_pi_invocation,
    build_pi_invocation_with_steering, codex_images, codex_sandbox, extract_antigravity_session_id,
    extract_claude_session_id, extract_codex_session_id, instructs_read_only,
    profile_is_write_shaped, resolve_codex_images, sandbox_for_profile, AntigravityMode, Backend,
    ClaudeBashTimeouts, ClaudeMode, CodexMode, CodexSandbox, CodexServiceTier, CodexSession,
    Invocation, OpenCodeMode, PiContext, PiMode, PiOperation, PiOperationOptions, StdinSource,
    ANTIGRAVITY_PROGRAM, CLAUDE_HEADLESS_INSTRUCTION, OPENCODE_PROGRAM, READ_ONLY_INSTRUCTION,
};
pub use process::{
    cancel_computer_use_run, cancel_run, close_computer_use_playground, hand_off_playground,
    host_cleanup_pending, kill_child, logged_session_id, own_image, reconcile_lost_executor,
    reconcile_orphaned_computer_use_run, record_supervisor_failure, run_queued_follow_up,
    run_scope_exec, run_supervisor, spawn_completion_watcher, spawn_detached,
    spawn_detached_with_supervisor, spawn_helper, spawn_queue_keeper, CancelOutcome,
};
pub use route::{
    program_present, resolve_route, resolve_route_from, route_command_args, routing, routing_for,
    routing_setting, unrouted_route, validate_command_args, validate_selection, DirectedRequest,
    OptIn, Route, RouteRequest, Routing, RoutingSetting, SelectionKind, Unrouted, UnroutedCause,
    UnroutedRequest, ROUTING_VARIABLE,
};
pub use status::{
    detect_first_artifact, inspect_status, inspect_status_with_observations, is_process_alive,
    observe_first_artifact, parse_harness_status, registry_expectation, render_status,
    settle_first_artifact, FirstArtifactObservation, HarnessObservation, RegistryExpectation,
    SessionFileObservation, StatusSignals,
};
pub use store::{
    deadline_from, default_first_output_timeout, format_handle, sanitize_label,
    with_computer_use_context, without_computer_use_context, ArcMeta, CancelCommand, CancelSignal,
    CompletionWatch, CompletionWatchState, ComputerUseContext, ComputerUseFollowUp,
    ComputerUseLifecycle, ComputerUseQueue, ComputerUseQueueEntry, ComputerUseResourceReference,
    ComputerUseRuntimeBindings, ComputerUseScope, ExitRecord, FirstArtifact, FirstArtifactKind,
    NotificationTarget, PendingException, PlaygroundResource, PlaygroundRetention, PlaygroundState,
    RunMeta, RunMode, RunPaths, RunStore, VerifiedCompletedEffect, WorkerCleanupState,
    WorkerLifecycleState, WorkerOutcome, WorkerRoundState, WorkerTerminationReason,
    ANTIGRAVITY_FIRST_OUTPUT_TIMEOUT, CODEX_FIRST_OUTPUT_TIMEOUT, COMPLETION_WATCH_VERSION,
    COMPUTER_USE_CONTEXT_VERSION, COMPUTER_USE_QUEUE_VERSION, DEFAULT_FIRST_OUTPUT_TIMEOUT,
    OPENCODE_FIRST_OUTPUT_TIMEOUT, PI_FIRST_OUTPUT_TIMEOUT,
};
pub use terminal::{
    detect_backend_terminal_error, detect_terminal_error, log_excerpt, TerminalError,
};
pub use watch::{
    arm_completion_watch, arm_completion_watch_for, classify_watcher_identity,
    completion_notification_message, inspect_completion_watch, render_completion_watch,
    resolve_codex_caller, revoke_completion_watch_attempt, run_completion_watcher,
    CompletionWatchEvidence, WatchArmResult, WatcherLiveness,
};
