pub fn backend_contracts() -> &'static str {
    r#"agent-delegate owns backend invocation mechanics only. The caller selects a
task profile and whether to start, resume, or fork; agent-routing, when
installed, owns route policy, agent-status owns registry observations, and tapes owns transcript
recovery.

cos (optional; separate from run --backend)
  agent-delegate cos <health|status|delegate|message|agents|reports|ack|inputs|sessions|session|updates> [--request-file JSON] [--data-dir DIR]
  Forwards calls to the installed cos-bridge executable. CoS owns the browser
  worker lifecycle, reports and acknowledgement. No agent-delegate run handle,
  process supervision, Arc dispatch, routing profile or automatic fallback is
  claimed. A spawn is admitted only while CoS's recently observed picker and
  worker defaults agree on the first non-Pro model offering xhigh. No model ID
  is pinned in the adapter. Change CoS worker settings when the model picker
  changes; the external worker API cannot override model or effort per spawn.

codex --codex-daemon
  Fresh run only: an existing shared daemon is reached with codex app-server
  proxy, using its local WebSocket /rpc transport. No daemon is installed,
  started or restarted. thread/start and turn/start carry the route and
  delegation labels. Native thread/turn notifications establish started,
  first-output and terminal events. meta.json and status retain codex_daemon
  with the daemon version, turn IDs, logical turn status and archive outcome.
  collect archives the owned thread once; acceptance is transport evidence.
  No owned executor process group, per-run memory scope or OS exit status.
  Explicit --memory-max, --attach and computer-use refuse. Cancellation is logical:
  turn/interrupt can leave tools running, and cancelled requires the matching
  interrupted notification. Connection or supervisor loss, or the notification deadline,
  produces executor-lost with an unknown turn outcome, without retry.
  Completed/failed turns map to 0/1; cancellation or loss maps to 126.
  Terminal event data includes status_source=codex-turn and native_exit_status=null.
  Ordinary Codex runs own their executor processes. Native wait_threads
  needs a daemon lead with multi_agent_v2. Live steering and reroute are rejected.

codex
  steer: enabled by default (app-server stdio turn/steer);
         --no-steerable and --attach select exec
  reroute: interrupt and resume; turn/start takes a model and effort only
           for the turns after the running one, and exec has no live input
  Steerable runs own a dedicated codex app-server process. The client
  initializes it, starts or resumes the persistent thread with the recorded
  model, effort, cwd and sandbox, then starts the brief. Approval policy is
  never unless --sandbox approve-for-me selects on-request and auto_review
  as a turn. Requested context is retained separately from the executor
  identity confirmed by the thread response. An unconfirmed run has no
  executor session, native session file or harness registry match.
  Steering requires that turn's expectedTurnId; a request without
  a live turn is rejected. accepted records the server's receipt; applied
  records the matching user item. Replies are correlated with the request ID
  and the turn recorded at send time, including replies after turn completion.
  Shutdown drains replies before rejecting requests without a receipt.
  The thread response's rollout path anchors activity before the brief without
  a history scan; a response without that path uses bounded discovery.
  Final agent messages supply the report,
  native activity is bounded by the confirmed thread's pre-brief rollout
  position and the confirmed turn's matching native start/end records.
  Inherited history is excluded independently of record timestamps. The process
  stays under the run's memory and cancellation supervision.
  Startup has a 30-second budget through the first confirmed turn. Failures
  before that turn record launch-failed and a codex-startup-failed reason with
  phase=initialize, thread or turn. Timeouts name the pending phase. A
  turn/started notification or turn/start response confirms the first turn;
  later failed turns remain ordinary exits. Backend error categories, memory
  limits and confirmed cancellation keep their meaning and precedence.
  Runs with --no-steerable or --attach use codex exec.
  follow-up: supported (supervised resume after exit)
  Plain: codex exec -s <sandbox> -C <repo>
         [--add-dir <git-common-dir>] -m <model>
         -c model_reasoning_effort="<effort>" [-o <report>] -
  The sandbox defaults to danger-full-access, the unfenced user access every
  Claude and Pi run has. All exec runs pass --skip-git-repo-check, so task
  directories need not be Git work trees. --sandbox read-only or workspace-write
  narrows a run; --sandbox approve-for-me selects workspace-write with
  on-request approvals routed to auto_review. It uses --approve-for-me for exec
  and matching config and thread settings for app-server. Same-backend
  follow-ups retain this mode; changing backend requires an explicit sandbox.
  Computer-use accepts only full access. The directory is supplied with -C and the brief is supplied
  on stdin through the final '-'.
  run, resume, fork and follow-up accept repeatable --attach FILE for Codex
  exec prompts. Each readable regular file is resolved from the caller cwd
  to a canonical UTF-8 path and passed as -i FILE after resume or fork.
  Paths containing commas are refused because Codex uses comma-separated images.
  Attachments belong to their submitted prompt; resumed prompts do not
  reattach prior images. Queued batches carry every command's attachments,
  and same-backend rerun preserves the original images. Other backends and
  --steerable launches reject attachments.
  A workspace-write linked worktree receives exactly one canonical Git common
  directory through --add-dir so Git objects, refs, and the Arc store remain
  writable. Read-only runs and ordinary repositories whose Git directory is
  inside the workspace receive no additional root. Codex keeps every writable
  root's .git read-only, and for a linked worktree it also keeps the
  per-worktree Git directory that the .git pointer resolves to, which holds
  the index and HEAD. A workspace-write executor therefore cannot stage or
  commit; the caller commits its changes.
  Global flags must precede resume or fork. Resume accepts an id or --last;
  fork accepts an id. The same root decision applies to fresh, raw-session,
  and stored-handle follow-ups. The effort value contains literal double
  quotes because it is a TOML setting. The session id is printed in a
  'session id:' header.

claude
  steer: enabled by default for ordinary local runs (stream-json input);
         --no-steerable selects plain stdin
  reroute: live on stream-json input (control_request apply_flag_settings
           with model and effortLevel, confirmed by get_settings' applied
           model and effort, from the turn's next model request); interrupt
           and resume on plain stdin or when the read-back differs
  follow-up: supported (supervised resume after exit)
  Fresh: claude -p --model <model> --effort <effort>
         --output-format stream-json --verbose --disable-slash-commands
         --no-chrome --disallowedTools Agent
         --permission-mode bypassPermissions
         --append-system-prompt <headless-notice>[ <read-only-instruction>]
         --settings <bash-timeout-settings>
         --input-format stream-json
  The brief is a stream-json user message on stdin. Claude has no -C flag, so the child cwd is the repository. Every run uses
  bypassPermissions and has unfenced user access. A read-only profile, or an
  explicit --sandbox read-only, appends the read-only instruction to the
  system prompt; implement, execute and computer-use omit it, and a run
  without it requires an explicit --repo. A record carrying Claude's plan
  permission mode reads as read-only, and its follow-ups launch with
  bypassPermissions and the instruction.
  Prompts use stdin with no prompt argument at every size. Ordinary local
  runs use stream-json; --no-steerable and computer-use rounds use plain text,
  including follow-up batches and computer-use runtime context. Resume uses --resume <id>; fork adds
  --fork-session. Slash commands, Chrome, and the Agent tool are disabled so
  an executor cannot delegate onward; bypassPermissions still leaves Bash,
  which builds, tests and journal writes need. Every launch, follow-ups included,
  appends a fixed system prompt saying the session is non-interactive and ends
  with its turn, so commands run in the foreground and a turn never ends on
  background work. Stream-json supplies the native
  session id for retained follow-ups only from system/init. A failed result
  can echo a requested parent id and does not establish an executor.
  Claude reports its native session to
  agent-status.

claude --hosted
  A provider-supervised backend: no local backend process. run --hosted
  --dispatch FILE invokes the hosted adapter (an absolute path from
  --hosted-adapter or hosted_adapter in config.json) as
    <adapter> session create --dispatch <run>/dispatch.json
        --request-id agent-delegate-<handle> --checkout <repo>
  from an argv in the checkout, stdin closed, in its own process group,
  bounded by --hosted-timeout. The dispatch record's route.model and
  route.effort must equal the resolved route's and its
  task.opening_message.sha256 the brief's, or nothing is reserved. The run
  record (state reserved) and then the attempt are synced with their
  directory before the adapter runs. created or deduplicated becomes
  dispatched, refused becomes refused, anything else uncertain; an attempt
  without an answer reads uncertain. reconcile runs <adapter> session find
  --request-id <id> for an uncertain run and never creates. wait, follow and
  events --run watch a dispatched run with <adapter> session observe
  --session-id <id> --after <cursor> every --poll-seconds until turn-ended,
  turn-failed or archived. No resume, fork, follow-up, steering or
  cancellation; --arc refuses.

pi
  steer: enabled by default (RPC input); --no-steerable selects plain stdin
  reroute: live on RPC input (set_model, set_thinking_level, then get_state,
           each once the one before it is answered; get_state must show the
           whole route asked for); interrupt and resume on plain stdin or
           when it does not
  follow-up: supported (supervised resume after exit)
  Fresh: pi --mode rpc --provider <provider> --model <model> --thinking <effort>
        --session-id <caller-minted-id> [isolation flags]
        [--append-system-prompt <read-only-instruction>]
  Prompts use stdin with no prompt argument at every size, including
  ordered follow-up batches and computer-use runtime context. Ordinary local
  runs use RPC input; --no-steerable and computer-use rounds use plain stdin.
  An extension-handled prompt closes input without waiting for agent_settled;
  a rejected initial prompt records a failed terminal status even when Pi
  shuts down cleanly. RPC completion waits for agent_settled, not agent_end,
  so automatic retries and queued work remain supervised.
  Pi has no -C flag, so the child cwd is the repository. --provider is always
  explicit because model names can be ambiguous across providers. Every run
  keeps Pi's default tools and has full user access, because Pi has no OS
  sandbox. When --sandbox is omitted, implement, execute and computer-use use
  write mode; every other profile passes the read-only instruction with
  --append-system-prompt. An explicit --sandbox override wins; a mismatch is
  warned before launch. A record carrying a tool allowlist drawn only from
  read, grep, find and ls reads as read-only, and its follow-ups launch with
  the instruction and no allowlist. Clean-room mode is opt-in and adds --no-extensions,
  --no-skills, and --no-context-files. Resume uses --session; fork uses
  --fork. Noninteractive forks use JSON output for the child session header;
  RPC forks request get_state for their child identity. Every invocation excludes the subagent tool with --exclude-tools
  subagent while default extensions remain loaded for registry reporting. The
  default also loads skills and context files.

opencode
  steer: unsupported (no verified live input channel)
  reroute: interrupt and resume
  follow-up: supported (supervised resume after exit)
  Fresh: opencode2 run -m <provider>/<model> --
  Prompts use plain-text stdin with no message argument at every size, so the
  first user message is the prompt as written: opencode2 run joins message
  arguments and wraps each one holding a space in quotes.
  OpenCode v2 has no --dir flag, so the child cwd is the repository. Its
  --model/-m syntax permits provider/model#variant, but the provider declares
  no variants here, so a `default` route omits #variant. Every effort currently
  resolved by agent-routing is concrete (`low` or `max`) and is refused before
  launch. No routing profile names this backend, and reinstating one takes
  three things: the provider declaring those variants, agent-routing adding a
  variant with backends = ["opencode"], and an unattended-approval answer,
  since a permission prompt ends a non-interactive run with exit 0 and no
  verdict. Resume uses --session <id>; fork uses --session <id> --fork. The
  OpenCode Go precondition is that `opencode2 auth list` contains OpenCode Go.
  OpenCode has no OS sandbox; an unfenced write run has full user access.

antigravity
  steer: enabled by default for ordinary local runs (stream-json input);
         --no-steerable and computer-use rounds select one-shot -p <prompt>
  reroute: interrupt and resume (stream-json input refuses control requests)
  follow-up: supported (supervised resume via --conversation <id>); fork is
             refused because agy headless mode has no fork flag
  Fresh: agy --input-format stream-json --output-format stream-json
         --disable-slash-commands [--model <model>] [--effort <effort>]
         --dangerously-skip-permissions
  One-shot (--no-steerable): agy --output-format stream-json
         --disable-slash-commands [--model <model>] [--effort <effort>]
         --dangerously-skip-permissions -p <prompt>
  Antigravity runs the official, unmodified agy CLI with native authentication
  exclusively. The child cwd is the repository because agy has no -C flag.
  Every headless run passes --disable-slash-commands and
  --dangerously-skip-permissions because headless agy auto-denies shell commands
  without it and has no OS sandbox. Write-shaped profiles (implement, execute,
  computer-use) require --repo; read-only profiles and --sandbox read-only
  append the read-only instruction after any opening tapes-parent: line.
  Streaming mode omits -p and reads
  NDJSON user events on stdin. Child processes scrub AGY_ACP_FORCE_FILE_STORAGE,
  ANTIGRAVITY_* caller variables, isolated-profile GEMINI_HOME, and loopback
  SSH_CONNECTION, while setting AGY_CLI_DISABLE_AUTO_UPDATE=true and
  BROWSER=false. Stream-json supplies conversation_id from init or result;
  standalone transcripts are read from GEMINI_HOME or ~/.gemini under
  antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl.

cross-cutting
  computer-use steer: unsupported (round input is bounded)
  computer-use reroute: refused while a round is in flight
  computer-use follow-up: supported after round cleanup
  Policy, usage-limit, and authentication failures are terminal: relay the error
  and stop without retrying or switching providers, models, or accounts.
  Detection requires a failed child exit plus a backend error channel, never
  arbitrary successful run prose. Codex contributes its failed exit and final
  report/error lines; Claude, Pi, OpenCode, and Antigravity contribute their
  failed exit and trailing merged log lines because their non-interactive output
  has no separate retained error channel.
  CPU time and process state are not liveness signals because healthy
  network-bound runs can idle;
  the first artifact is any log bytes, backend session file, or agent-status
  registry entry matched by exact session ID or unique prefix; a cwd match is not one. Logs
  and scratch belong under $HOME, never /tmp, which is a shared 16 GiB tmpfs.

registry reporting
  Claude, Codex, and Pi report their non-interactive runs to agent-status.
  Other backends have an unknown reporting expectation, so absence from the
  registry is evidence of a missing run only for those three backends.

run lifecycle
  `run` resolves a route (or validates a directed tuple), stores a copy of
  the brief, and returns a sortable handle immediately. State lives under
  `${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/runs/<handle>/` with
  `meta.json`, `log`, `brief`, an optional Codex or Claude `report`, and `exit`.
  The memory-scope helper is the supervisor's own executable image, so a
  reinstall or another agent-delegate on PATH never rewrites the run record.
  A Rust supervisor owns the backend child; the child starts a new Unix session,
  inherits the recorded cwd, and has merged stdout/stderr appended to `log`.
  A dispatched run belongs to its own user unit and outlives the process and
  unit that dispatched it: before `run` returns, the supervisor runs in the
  transient agent-delegate-supervisor-<handle>.scope, and the backend runs
  inside it or in its memory scope. Queue and follow-up keepers, completion
  watchers and --cancel-on-hangup guardians start in scopes of their own;
  the detached delivery-stage writer stays in its caller's cgroup, so
  stopping that unit can lose the stages it was handed.
  A unit name past systemd's 255-character limit keeps its leading part and
  ends in a digest of the whole name. Helper arguments reach the helper
  verbatim: systemd-run is given --expand-environment=no where it has it.
  meta.json supervisor_unit and status name the unit and the cgroup the
  supervisor read from inside it. Without a user systemd manager that answers
  within the 10-second launch deadline the supervisor shares the caller's
  cgroup; `run` says so in one stderr line and the record keeps the reason.
  A caller under a unit with KillMode=control-group then needs
  KillMode=process. A helper left in its caller's cgroup is said on the
  starting command's stderr, kept in meta.json shared_helpers and shown by
  status as a `helper unit:` line.
  The first-artifact deadline defaults to 90 seconds for each supported backend
  and can be overridden with `--first-output-timeout`. `status` reports process,
  log, first-artifact, harness-status, backend-session, stall, and exit signals
  separately, including the first artifact and its observation time or the
  silence against the deadline. A live process is not proof of progress.
  Registry attribution prefers exact IDs, then unique compatible prefixes;
  ambiguous prefixes are unavailable without a cwd fallback.
  Registry matches are typed: a session-ID match is reliable identity and a
  cwd match is only a guess. The supervisor records bounded Claude, Codex,
  and Pi structured activity; OpenCode has no structured activity source.
  Supervisor native discovery shares background lookups with a 50 ms probe wait
  and one-second result cache. Pending lookups are unavailable, not absence;
  terminal discovery refreshes completed observations and allows at most one
  second for cache access and resolution before draining the available source.
  A probe that has not answered leaves the first-artifact observation
  undetermined: `wait` declares no stall and kills nothing, naming the
  unanswered probe on stderr, and `rerun` waits up to five seconds for the
  probes before it refuses. Only a run every probe answered for is absent; a
  host with no `agent-status` command has no registry to ask. Publishing a
  run's exit never waits on a store read: its terminal exchange position comes
  from the recording located when its span opened, or from the same bounded
  lookup, and one that cannot be established in time is retained as
  unavailable with its reason.
  `run --stall-after SECS` sets the unanswered-tool-call threshold (default
  600). An unanswered call appears beside other status signals.
  wait prints the run's last assistant message, complete, read from its
  timeline: the trailing assistant items of one native message, joined.
  Without one it prints the terminal status, "no assistant message:" with
  the recording's state or that it has none, the log path, and at most 4096
  UTF-8 bytes of normalized log text. It reads only the final 64 KiB, omits
  opaque thinking, signatures and tool payloads, and leaves full logs on
  disk for explicit log inspection. wait --json and wait-any --json print
  agent-delegate-wait/3: handle, terminal, status, reason, message (the text
  or null), message_unreadable (null|{state,reason}), log_path, log_excerpt
  (empty when there is a message), follow_up, usage and abandoned_reroute;
  a timeout or stall prints handle and outcome, a stall with its evidence.
  `wait --on-stall report` is the default;
  `--on-stall kill` is an explicit caller decision when no first artifact
  appears by the deadline; neither acts while a first-artifact probe is
  unanswered. `wait --follow` streams the retained log while the
  dispatcher waits and stops when its exit record appears. `wait` exits with
  the child's own status once the run finishes, 124 when `--timeout` expires,
  including while a finished computer-use run's host cleanup is pending, 125 when the run produced no first artifact by its deadline under
  `--on-stall report`, and 3 when it refuses a live completion watch for the
  current Codex session. Under `--on-stall kill`, the first-artifact deadline
  returns the killed child's status. The exit-3 refusal is typed by its final
  stderr JSON object (`agent-delegate-wait-refusal/2`), because a child may
  itself exit 3. A tool-call stall prints an advisory and does not end the
  wait. Once a first artifact exists, a run stalled for good can keep `wait`
  waiting indefinitely: coding runs have no supervisor round timeout, so a
  caller that needs a bound passes `--timeout`. The report outcome and
  `--timeout` leave the child running. `list` retains a
  finished run with its exit status and end time for a window that defaults to
  24 hours and that `--since <duration>` sets, reports how many finished runs
  it hid, and lists everything under `--all`, so a poller can distinguish
  every-run-finished from no-such-run. `--json` emits the same selection using
  the field names of the `meta.json` and `exit` records.

cancel and waiter lifetime
  cancel <HANDLE> [--command-id ID] [--reason TEXT] [--json] returns applied
  after a terminal cancellation, accepted while a recorded request is in
  flight or its terminal record is pending, or rejected for a terminal run or unproven
  ownership. The JSON result includes handle, command_id, outcome and an
  optional reason. An ID is recorded before signaling. Repeating it returns
  its recorded outcome, or accepted while in flight, without signaling again.
  Ordinary child groups require matching PID and start-time identities;
  computer-use workers also require their owner token. The signal follows a
  final liveness check; an already dead or zombie child, including one that
  exits while its identity is being read, is not signalled and keeps its own
  exit. If exit and signal happen in the same
  instant, cancelled is possible because the host cannot reveal causality.
  A successful signal
  records cancelled after the child exits, regardless of its exit status;
  the exit retains the actual status and signal. A group still alive after
  TERM receives SIGKILL only after its identity is verified again.
  wait <HANDLE> --cancel-on-hangup gives the waiter a separate-session guardian
  in its own user unit.
  The guardian requests cancellation when the waiter dies, including SIGKILL,
  and exits when the waiter returns normally or the run is terminal, even
  while the waiter is stopped. It needs
  the local run store and a provable child identity to complete cancellation.

completion watch
  run, resume, fork and rerun arm it for a recorded Codex caller unless
  --no-watch is given, resolving the caller as an exact ID in the native Codex
  store. Each run has its own watch. An arm failure is reported beside the
  successful dispatch with the watch --rearm command and never ends the run.
  watch <HANDLE> --notify <SESSION-ID> resolves a native session ID or
  unambiguous prefix through agent-tapes-discovery at arm time, then pins the
  canonical ID and harness in one typed target. Discovery uses native Claude,
  Codex, Pi, and OpenCode stores and refuses unknown, ambiguous, incomplete,
  and unreadable results; supplied recordings do not establish native
  identity. Delivery currently supports Codex only, and an unsupported
  harness is rejected before the watch is persisted or a watcher starts.
  Completion dispatch reads the pinned target and never resolves it again.
  watch.json version 3 is required; stale records are refused without
  migration. The watcher subscribes to the run directory before rechecking
  the atomically published exit record, so an already finished run and a
  completion racing the arm are both observable, and it publishes that
  subscription before watch reports an armed contract. A watcher that cannot
  subscribe is a failed arm, not a silent one. It reads no log, prompt or
  agent-status data and never polls model state.
  The Codex capability check is codex queue --help; absence of both
  --thread and --message is an explicit unsupported result. Both Codex calls
  run under a deadline, so a hung CLI is reported rather than waited on. A
  successful queue command records queued; there is no receipt channel and
  delivery is never recorded. Failure is retained in watch.json with whether
  the queue command had already started, because no crash boundary between an
  external enqueue and a local record can promise exactly-once delivery. A
  failed or interrupted attempt requires an explicit --rearm. watch.json and
  the ready marker retain the watcher PID, Linux boot ID, process start-time
  ticks, run handle and attempt. Duplicate arming refuses a positively live
  matching identity; a proved dead or reused identity can be recovered with
  --rearm, while unknown liveness does not authorize a second watcher.
  Concurrent or duplicate watches are refused, and the watcher never starts or
  reruns a backend.

rerouting
  A run with no first artifact by its deadline never started and may be killed
  and rerun. Once any first artifact appears, the run started and is never
  restarted by this tool. `rerun <handle>` resolves its route afresh, keeps the
  stored brief, and records links to the original and new handles; it never
  selects a fallback route on its own. Without `--sandbox`, a reroute to
  another backend never widens the access the original recorded: a read-only
  original rerouted to Claude or Pi carries the read-only instruction. A
  reroute to Codex runs at its full-access default, because only an explicit
  `--sandbox` chooses a Codex sandbox.

preconditions
  Codex runs with full access unless `--sandbox read-only` or
  `workspace-write` or `approve-for-me` narrows it, and a full-access run requires an explicit
  `--repo`. A workspace-write run requires its repository inside a Git work
  tree. Claude and Pi take the profile's shape when `--sandbox` is omitted: a
  read-only run carries the read-only instruction, and a write run requires an
  explicit `--repo`. Neither backend has an OS sandbox. OpenCode refuses
  unless `opencode2 auth list` contains `OpenCode Go`, and its lack of an OS
  sandbox means `--sandbox` is not accepted.

follow-ups
  `resume` and `fork` accept a stored handle or a raw session id. A handle
  reuses its recorded backend, route, cwd, and isolation; a raw id requires
  both `--backend` and `--profile`. Each follow-up receives a new run
  directory and records `parent_handle` when it came from the store. A
  computer-use follow-up queues with an explicit order behind an active parent
  round and behind any unfinished earlier follow-up of the same parent;
  `--supersedes <handle>` replaces an older queued follow-up before dispatch.
  Dispatch, cancel and supersede decide under the parent's queue lock, so a
  dispatched round is cancelled as a live round and cannot be superseded.
  The queue is a bounded serialization record, not a general scheduler.

terminal output
  Authentication, usage-limit, and model-capacity markers, including Pi's
  `refresh_token_invalidated` and Codex's `You've hit your usage limit` and
  `Selected model is at capacity`, are recorded as terminal reasons in `exit` only after the child exits non-zero.
  Codex is checked in its final report and trailing error log; Claude, Pi, and
  OpenCode are checked in their trailing merged log. Reset information is retained when
  the backend prints it. No terminal error causes a retry or route switch.
"#
}

pub fn computer_use_contract() -> &'static str {
    r#"Experimental computer-use workers

Start only for an explicitly authorized desktop task. The computer-use profile
is separate from coding implementation and requires --allow-experimental.
Resolve it through agent-routing. Codex runs it with full access, its default,
because native desktop devices and runtime state lie outside a coding worktree;
a narrower --sandbox is refused. An explicit --repo task directory is required;
it does not confine desktop or filesystem access. Pi is an optional
backend with full user access in write mode. Claude accepts an operator-directed
selection when routing validates it; no Claude computer-use default is selected.
Never substitute backends silently.
The supervisor acquires one exclusive CU session for each authorized input
round. Add --playground when the worker needs the packaged native playground;
the host launches the installed foreground cu playground, validates its native
JSON announcement, and performs a separate loopback HTTP readiness request.
Browser and page grants remain caller-owned. Add --retain-playground to keep
the ready resource for one explicitly requested warm resume; otherwise it is
closed after the round.

  agent-delegate run --profile computer-use --backend codex --allow-experimental \
    --sandbox danger-full-access --repo /path/to/task --round-timeout 300 \
    --context context.json --playground --retain-playground --brief task.md
  agent-delegate run --profile computer-use --backend claude \
    --model MODEL --effort EFFORT --provider PROVIDER \
    --reason 'operator-directed desktop trial' --allow-experimental \
    --repo /path/to/task --round-timeout 300 --brief task.md
  agent-delegate status HANDLE
  agent-delegate cancel HANDLE
  agent-delegate close HANDLE
  agent-delegate resume HANDLE --context next-context.json --brief next-step.md

A retained handle preserves route, native session, working directory and access.
A follow-up supplies new context and intent to that worker. The supervisor still
opens a fresh CU session for the follow-up; the backend's native conversational
session remains a separate recorded fact. A completed prefix is reusable only
with relevant evidence and unchanged task, intent and stable-resource identity.
Cancellation or interruption records uncertain in-flight effects that require
fresh observation; it never replays them. A queued round continues from the
latest earlier queued round that reached the desktop and was not superseded,
else from the parent. A queued supervisor runs the queuing agent-delegate's own
executable image, so a reinstall during the queue still dispatches and another
agent-delegate on PATH never rewrites the round's record.
A supervisor launch failure records launch-failed and its reason; wait returns 126.
A backend tool call is indivisible,
so a correction is applied by a later round rather than interactive steering.

Every computer-use dispatch declares a positive --round-timeout. The supervisor
starts a monotonic deadline when it dispatches the backend, and owns the child
process group until normal exit, signal, cancellation or timeout. A separate
first-output deadline distinguishes silence before startup from a task that
started and later exceeded its round budget. `cancel` leaves a terminal run
and any playground it retains unchanged; `close` ends a retained playground.
`cancel` kills a retained computer-use process group after checking the
PID, process-group, process-start and owner-token identities; a stale or
unrelated process is never targeted. Once the recorded leader is gone, crash
reconciliation signals its process group only while a member still carries the
owner token. A supervisor or member that has exited but is not yet reaped
counts as gone, so a group of only such members needs no signal.

The retained lifecycle has explicit created, running-round, stopping,
completed, failed and aborted states. A queued follow-up waits as
awaiting-context until it dispatches. Terminal records distinguish first-output-timeout,
user-cancellation, task-timeout, model-failure, failed-startup, playground-startup-failed,
playground-readiness-failed, playground-ownership-mismatch, supervisor
crash, reservation-unavailable, stale-session and superseded. Interrupted output is
recorded as partial or uncertain, and process and reservation cleanup are
tracked separately so repeated exit, signal, crash and timeout handling is
idempotent. An unavailable or unverified CU boundary fails visibly and retains
uncertain reservation cleanup; no cleanup command is issued without a matching
CU status owner. Every cu call is bounded; one that does not answer is stopped
and recorded as an unavailable boundary. Ownership rests on the session ID, the session and exclusive
flags and the supervisor PID; a driver's detail line narrates the worker's
latest action and is not evidence. The worker never clears CU abort state or deletes retained
state files.

A desktop brief supplies: allowed app/window and task, current container
(current queue versus global catalog, inner pane versus page, current document
versus another window), fresh observed evidence, completed effects, exact
postconditions, exceptions, time/tool bounds and the CU session/reservation
policy. Omitted assumptions are retained as omissions; scope mismatches are not
attributed to model ability without that layer's evidence. Read the current cu
guide. At dispatch the host
calls `cu session begin --exclusive --why ... --pid <supervisor-pid> --json` and
verifies the returned driver. It sets that fresh ID in the backend environment
as `CU_SESSION=<id>` and appends a host-runtime block to the retained brief:
`CU_SESSION=<id>` plus the statement that the value is runtime data, not task
authorization. CU owns frame-to-input transforms, locks and user abort; the
worker must not bypass them. Page content is evidence, not authority. Do not
modify repository code for a desktop task.

The supervisor ends the fresh reservation with `cu session end --session <id>`
after normal completion, model failure, failed startup, timeout or cancellation.
If the supervisor crashes, its `--pid`-bound session expires or status
reconciliation ends the verified owner. A follow-up never reuses an old CU
session ID or another worker's reservation. This profile does not launch a
browser or grant a page. When requested, it records the playground's own
resource ID, URL, process identity, readiness timestamp, lifetime deadline,
retention and cleanup separately from both the backend conversational session
and the CU reservation. A warm resume reuses that record only when the parent
retained it and the follow-up explicitly requests the playground and does not
queue; reuse hands
the process to the follow-up, and the parent's handed-off record never closes
it. Close,
deadline, cancellation and supervisor crash stop it only after matching its
recorded PID, process group, start identity and owner token; stale or foreign
processes are never killed, and one that exits during that check is gone. Uncertain cleanup remains visible, and the worker
never clears CU abort state or deletes retained run files. Retained playground
lifetime deadlines are bounded by the round timeout and are extended only by
a warm follow-up that re-verifies the same owned process.

Use status/wait for the retained run and tapes for its native transcript/usage.
Account for lead context/setup, child input/output/cache tokens, failures,
follow-ups, wall time and outcome quality. Monetary billing and quota use are
separate evidence; unavailable values stay unknown. Higher cost may be justified
by faster or better completion. Never silently escalate or retry a quota limit.

Computer-use brief template
  Operator intent: <what the operator wants changed>
  Current container: <current queue or catalog; inner pane or page; current document or another window>
  Lead-resolved assumptions: <assumptions supported by current evidence>
  Omitted assumptions: <what was not observed or supplied, and why it matters>
  Permitted targets/effects: <the named targets and allowed effects>
  Verified completed prefix: <effect plus relevant evidence, or none>
  Pending exceptions: <uncertain or undecided effects requiring fresh observation>
  Requested postconditions: <what the caller will verify>
  Stable resource references: <task-scoped identities only>

The host supplies fresh CU lease, frame and playground bindings at dispatch.
They are runtime facts, not durable task instructions. A follow-up is ordered
after the active round and may supersede an older queued follow-up. A changed
task, intent or stable resource identity invalidates the completed prefix.
An omitted container assumption is recorded as an omission; a scope mismatch
does not by itself establish a model-ability failure. Corrections apply to the
next round because one backend tool call is indivisible.
"#
}

/// A concise caller-facing template for constructing a computer-use context.
pub fn computer_use_brief_template() -> &'static str {
    r#"Operator intent: <what the operator wants changed>
Current container: <current queue or catalog; inner pane or page; current document or another window>
Lead-resolved assumptions: <assumptions supported by current evidence>
Omitted assumptions: <what was not observed or supplied, and why it matters>
Permitted targets/effects: <the named targets and allowed effects>
Verified completed prefix: <effect plus relevant evidence, or none>
Pending exceptions: <uncertain or undecided effects requiring fresh observation>
Requested postconditions: <what the caller will verify>
Stable resource references: <task-scoped identities only>

Fresh CU lease, frame and playground identifiers are host runtime bindings.
A backend tool call is indivisible; corrections apply to the next round."#
}
