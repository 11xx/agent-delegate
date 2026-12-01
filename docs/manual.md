# agent-delegate manual

`agent-delegate` runs a bounded task on another model through a coding-agent
backend and reports what happened. It owns the mechanics of launching,
detaching, retaining, and inspecting that run. A caller supplies the task
profile and backend; the resolved route and the child invocation are retained
as facts.

Pi fork runs begin without an executor session ID. Noninteractive forks use
JSON output to retain the child's native session header; steerable forks
request their own session identity through RPC `get_state`. A later resume
uses that confirmed child ID. Recording lookup uses the configured native
stores across project directories, independently of the dispatch directory.

Run metadata, controls, event logs and state snapshots must be regular files.
Dashboard action validation rejects FIFOs and devices before reading, so a
damaged run directory cannot occupy the shared validation worker indefinitely.

## Chat On Steroids sessions and workers (optional)

`agent-delegate cos` talks to Chat On Steroids (CoS) through its loopback Local
control API (`127.0.0.1`) and, for multi-agent worker orchestration, through the
separately installed [cos-bridge](https://github.com/abdulsalamgs/cos-bridge)
CLI. No bridge installation or fallback occurs inside `agent-delegate`: missing
prerequisites produce structured diagnostics. Worker commands forwarded to
`cos-bridge` leave its JSON Lines output and exit status unchanged on success;
`cos health` and `cos status` automatically attach `local_preflight` on failure
(and unconditionally with `--preflight`).

Enable **Local control API** and **Allow actions** in CoS **Settings → General →
For developers** (plus **Sub-agents / Workers** for multi-agent `delegate`).
The API listens only on loopback, but its bearer token is readable by processes
running as your user and authorizes reading local chat history; **Allow actions**
also allows those processes to send messages and spawn workers. Do not forward
the listener or token to untrusted peers.

### Single-pass preflight and model inspection

Run `cos preflight` (or `cos health --preflight` / `cos status --preflight`) to
check every prerequisite in one pass—even when the Local control API is off or
`cos-bridge` is absent:

```sh
agent-delegate cos preflight
agent-delegate cos preflight --scope ask --tier pro
agent-delegate cos health --preflight
agent-delegate cos models
```

Preflight checks `cos-bridge` availability, `config.json` toggles (`controlApi.enabled`,
`controlApi.allowActions`, `multiAgent.enabled`), `control-api/{endpoint.json,token}`,
live `/v1/health` reachability, browser extension bridge liveness (`GET /v1/status`
`bridge.present` / `running` / `paired`), model-catalog existence and 72-hour freshness
(preferring live `GET /v1/models` merged with local `state/chat-models.json` aliases
when `observedAt` matches), alias-collision detection, non-fatal advisories for
background-window model-picker timeouts (`ui.backgroundChats=true` with
`ui.backgroundPlacement="window"`), and both single-shot `ask` and worker `delegate`
policy alignment, returning a deduplicated `checklist` of exact CoS UI actions required
for the chosen `--scope`.

### Single-shot consultation (`cos ask`)

Use `agent-delegate cos ask` (alias `query`) for fast single-turn questions or
follow-ups against an existing session without worker-broker ceremony:

```sh
agent-delegate cos ask --prompt "Summarize the architecture tradeoffs."
agent-delegate cos ask --prompt-file prompt.md --tier pro --timeout 600 --json
agent-delegate cos ask --model <observed-id> --effort high --prompt "..."
agent-delegate cos ask --use-chatgpt-default --prompt "Use active picker model"
agent-delegate cos ask --session-id <session-id> --prompt "Follow-up question"
```

`cos ask` speaks directly to CoS's loopback Local control API (`POST /v1/inputs`
with explicit `model` and `reasoningEffort`, or omitting both when
`--use-chatgpt-default` is passed so ChatGPT uses its active picker setting
without triggering browser picker switching), checks `GET /v1/status` for
browser bridge liveness before submitting, streams events from
`/v1/sessions/{id}/events/stream` (falling back to `/events` polling when SSE is
absent), and recovers full untruncated text from CoS's local session store
(`<data-dir>/sessions/<id>/messages/*.json`) if the Control API clips responses
at 4,000 characters. It does not require `cos-bridge`, Workers, or changing CoS's
global sub-agent defaults.

A fail-fast watchdog runs periodically inside both open SSE streams (on every
read-slice timeout and keepalive comment) and polling cycles:
- Pre-delivery (`!saw_user_message`): checks `GET /v1/inputs` for immediate
  `failed`/`cancelled` states, follows `deliveredSessionId` redirects cleanly,
  and enforces `--delivery-timeout` (default `90`s) with best-effort
  `POST /v1/inputs/{id}/cancel` if the prompt never reaches ChatGPT.
- Completion without `turn_end`: once a final `assistant_message` arrives,
  probes `GET /v1/sessions/{id}?live=1` so sessions that finish without emitting
  `turn_end` complete immediately.
- Periodic liveness: checks `?live=1` during long turns so disappeared sessions
  or failed turns surface promptly instead of waiting for the full timeout.
- Strict outcomes: any non-success `turn_end` outcome (anything other than
  `completed` / `success` / `ok`) and blocking non-recoverable `chat_error`
  events exit `1` with `"status": "error"` (preserving any partial assistant
  text under `"partial_answer"`).

`--no-wait` admits the prompt and returns JSON immediately; overall timeouts
exit `124` with `input_id`, `session_id`, and `next_from` recovery coordinates
without resending.

### Dedicated ACP v1 server for T3 Code (`cos acp`)

`agent-delegate cos acp` runs a dedicated ACP v1 JSON-RPC 2.0 stdio server
backed by CoS's Local control API, keeping CoS browser sessions cleanly
isolated from `agent-delegate`'s run store, admission caps, and Arc dispatch.
Print a ready-to-paste T3 Code `acpRegistry` local provider entry with:

```sh
agent-delegate cos acp t3-provider
```

The server implements `initialize`, health-probe-safe `session/new`,
`session/set_config_option`, `session/prompt`, `session/cancel`, `session/list`,
and `session/load`:
- Config options expose a `model` select (`"default"` for ChatGPT's active
  picker setting without switching models, plus every unambiguous
  `<model>/<effort>` pair from CoS's observed catalog) and a `tools` select
  (`"off"` / `"on"`) to toggle streaming CoS `tool_call` / `page_tool` events.
- Prompts bind ACP sessions and T3 threads to CoS session IDs in a lightweight
  index for multi-turn reuse, prepend a compact `[Workspace: <cwd>]` header on
  the first turn (noting when `cwd` falls outside CoS's configured `roots`),
  stream incremental assistant text deltas, recover >4,000-character replies
  from CoS's local message store, and enforce the same fail-fast watchdog as
  `cos ask`.
- `session/cancel` cancels pending pre-delivery inputs via
  `POST /v1/inputs/{id}/cancel` or stops active turns via
  `POST /v1/sessions/{id}/stop`.

### Multi-agent workers (`cos delegate` and broker commands)

```sh
agent-delegate cos health
agent-delegate cos delegate --request-file worker-job.json
agent-delegate cos delegate --tier pro --request-file worker-job.json
agent-delegate cos agents --request-file owner.json
agent-delegate cos reports --request-file owner.json
agent-delegate cos ack --request-file receipts.json
```

`worker-job.json` names a persistent lowercase UUID `ownerId` and one to eight
workers. An optional `projectId` binds the CoS project and its workspace:

```json
{
  "ownerId": "00000000-0000-4000-8000-000000000001",
  "context": "Project: /home/me/code/example. Read project instructions; report findings without editing.",
  "workers": [{
    "label": "Review",
    "task": "Read the implementation and return file/line-specific findings."
  }]
}
```

`owner.json` contains just the same `ownerId` (and optionally `runId`), and
the acknowledgement file adds the exact `messageIds` reported by `reports`.
The caller retains the returned worker and run IDs, reads reports, and
acknowledges only results it has actually consumed. Reports are redelivered
until acknowledged. If acceptance is uncertain, inspect `agents` and
`reports` before resubmitting. `delegate` returning success means the broker
accepted work, **not** that the worker finished or that its result passed
review. Use `message` to continue or wake an existing worker. The read-only
`sessions`, `session`, `updates` and `inputs` operations inspect ordinary
chat sessions without asserting worker completion.

### Dynamic model policy and Pro-tier opt-in

The adapter contains no model ID or release-specific ranking. It reads CoS's
recently observed native model-picker catalog (at most 72 hours old). Because
the picker does not expose release dates, its order is a preference proxy rather
than proof of chronological recency:

- **Standard (default):** first non-Pro model offering `xhigh` in observed
  picker order, at `xhigh` reasoning.
- **Pro (`--tier pro` or `--allow-pro`):** explicit opt-in required whenever a
  Pro-tier model or `pro` reasoning effort is selected. Unrequested Pro models
  are refused rather than entered silently.
- **Explicit override (`--model <id>` / `--effort <effort>`):** resolved
  against CoS's observed catalog by ID, alias, or label; Pro models/efforts still
  require `--allow-pro` or `--tier pro`.

For `cos ask`, the chosen `model` and `reasoningEffort` are sent per request in
`POST /v1/inputs`. For `cos delegate`, CoS's external worker spawn API cannot
select a model or thinking level per spawn, so the adapter checks CoS's
**Default sub-agent model** and **Default sub-agent reasoning** preferences
**before** invoking `cos-bridge`. On a missing/stale catalog or mismatched
defaults the command refuses with exact Settings instructions (for single-effort
Pro models, an explicit matching effort or empty Automatic reasoning is accepted).
Continuing a sleeping worker preserves its existing conversation/model, so spawn
a new worker rather than reviving an old one when that model changes.

### External `cos-bridge` shim and CLI help

The external `cos-bridge` executable is an internal JSON-lines protocol shim;
it does not implement `--help` and emits `{"error":"bridge_error"}` with a
non-zero exit status on unknown flags. Always inspect usage through
`agent-delegate cos --help`, `agent-delegate cos <subcommand> --help`, and
`agent-delegate guide cos`.

This is a separate browser-session and browser-worker lifecycle, **not**
`run --backend cos`: sessions do not have a local executor PID, a native backend
recording, the `agent-delegate` run-store's wait/cancel/supervision, or automatic
Arc dispatch/bind. Work remains subject to CoS's existing workspace access and
worker-worktree configuration; Arc-managed tasks should leave CoS automatic
worktree creation off and explicitly name the assigned worktree in the brief.
This bridge also does not introduce a static `agent-routing` seat: its ChatGPT
subscription models are discovered by CoS, and they do not have the route,
quota and review-tier evidence required by the ordinary backend resolver.
Treat a CoS reply or worker report as auxiliary evidence until the lead verifies
it.

For request shapes, follow-up commands and local agent setup, see
[`skills/cos-bridge/SKILL.md`](../skills/cos-bridge/SKILL.md).

## Managed swarms

`agent-delegate swarm` manages a durable queue of lanes declared in a JSON
manifest. The lead chooses the work, briefs and routes; the controller owns
admission, dependencies, retained launch identity and lifecycle controls.

```sh
agent-delegate swarm validate swarm.json
agent-delegate swarm start swarm.json
agent-delegate swarm events example --follow --until-terminal
```

The `agent-delegate-swarm/1` manifest names an `id`, resource `guards`, and
`lanes`. Each lane names `id`, `repo`, `brief`, `profile`, `backend`, and an
Arc `subject` containing exactly one `change` or `journal`. Relative paths
resolve against the manifest. Optional `items` have one owner; `depends_on`
and `priority` express ordering. Route validation precedes all dispatches.
The guide printed by the binary and `swarm --help` describe the controls.
`swarm events ID --attention --follow` limits the feed to failures, holds,
quota stops and handoffs.
`swarm report ID` joins retained lane outcomes, Arc subjects and handoffs.
Successful process exits do not establish task acceptance or approval.

`pause` stops admission while running lanes finish. `freeze` and `thaw`
control verified owned scopes; frozen lanes retain memory and build leases.
`caps` replaces live resource limits, `cancel` preserves terminal outcomes,
and `resume` recovers a stopped controller. Requeue uses the retained session
while warm; `--fresh --brief FILE --reason TEXT` requires a reconstruction
brief. Quota exhaustion stops admission until `resume --clear-quota`.
Capacity retries are bounded and preserve the lane session. Quota burn needs
both the manifest's opt-in and `start --allow-quota-burn`.

Default guards permit four running lanes and one building lane, with two
build jobs and a 200% CPU quota per lane. The ordinary memory admission
remains authoritative: a `memory_floor_bytes` guard holds a lane before
anything launches, and an omitted one leaves host headroom to the run's own
admission, which holds it to the reserve of the pool its mechanism names.
The default quota is best effort: where the host has no verified resource
scope to apply it, the run launches and its record says the quota is
unenforced. A quota stated in the manifest or a caps document, and the
ordinary-run setting, must be enforced; startup refuses when nothing can
apply it. Builders also need 20 GiB free disk. The optional ordinary-run
setting is `AGENT_DELEGATE_CPU_QUOTA_PERCENT`.
Changes to CPU and build-job caps apply to subsequent launches.

The central event feed and per-lane outcome/handoff records survive the
lead's restart. The controller and supervisors use their own user units
where a manager is available. Launch intent and resource leases are durable;
an uncertain launch stays held rather than creating a second run.

## Run lifetime

A dispatched run belongs to its own user unit and outlives the process and
the systemd unit that dispatched it. Before `run` returns, the supervisor is
running in the transient scope `agent-delegate-supervisor-<handle>.scope`,
started through `systemd-run --user --scope`, with `--expand-environment=no`
where systemd-run has it so a `$` in the run directory or another argument
reaches the supervisor unchanged; the backend runs inside it or in its own
memory scope. Helpers that outlive their caller start in scopes of their own: the queued follow-up keeper (`agent-delegate-queue-<handle>`), the
`follow-up` keeper (`agent-delegate-follow-up-<handle>-<index>`), each
completion watcher (`agent-delegate-watch-<handle>-<attempt>`) and the
`wait --cancel-on-hangup` guardian (`agent-delegate-wait-<handle>-<pid>`), so
a waiter killed together with its unit still cancels its run. The detached
writer that records delivery stages is the exception: it outlives the
command that handed it the stages but stays in that command's cgroup, so
stopping the caller's unit can end it before it appends them. A unit name
past systemd's 255-character limit, as a long `--label` produces, keeps its
leading part and ends in a digest of the whole name. The run record's
`supervisor_unit` holds the unit and the cgroup the supervisor read from its
own `/proc/self/cgroup`, and `status` reports both.

Without a reachable user systemd manager, as in a container or a CI job, the
supervisor shares the caller's cgroup. The manager query and the scope start
share one 10-second launch deadline; a manager that does not answer by then
counts as unreachable. `run` still dispatches, prints one stderr line saying
the run shares the caller's cgroup, and the record keeps the reason under
`supervisor_unit.shared_reason`. A caller running under a
unit with the default `KillMode=control-group` then needs `KillMode=process`,
or the unit's stop kills the run with it.

A helper whose own scope cannot be started, because no manager answers or
systemd-run refuses the scope, runs in its caller's cgroup instead. The command that
started it prints `agent-delegate: <helper> shares the caller's cgroup instead
of <unit>: <reason>` on stderr, and the run record keeps the latest such
helper of each kind under `shared_helpers`, which `status` reports.

## Host admission queue

Every local run enters one host ledger before its supervisor starts a backend.
Fresh launches, resumes, forks, reruns, automatic follow-ups, reroute
continuations, computer-use rounds, shared-daemon turns, managed swarm lanes,
pickup scouts and ACP launches use this boundary. Hosted provider sessions do not launch a
local backend and use their provider's lifecycle.

A launch that cannot fit returns its retained handle immediately. Its Arc
record is a dispatch; known native session IDs bind only after backend startup.
A queued launch that is cancelled or loses its waiter acquires no executor binding. `status`
shows `queued: <reason>` and a one-based position; `status HANDLE --json`
includes `queue`, and `list --json` includes each run's `admission` entry.
`agent-delegate admission` always prints the host ledger as JSON, including
caps and queue entries. `events` and subscriptions include `admission-queued`,
`admission-admitted` and `admission-cancelled` lifecycle events. `exchange`
treats a queued run as pending, including a resume whose native session already
exists; its metadata includes `admission` and renders the queue reason.
The ACP thread says `queued: <reason>` and keeps its turn open.

Higher `--priority N` values enter first; equal priorities enter by their
ledger-assigned enqueue sequence. The first waiting launch holds precedence
until it fits or leaves, so a blocked launch can hold up unrelated routes;
there is no preemption or caller sharing.

`--no-wait` requests immediate refusal, with a preflight before a handle is
allocated. `--memory-overcommit` overrides only the memory guards and keeps
the kernel's limits; it does not override caps or queue order. Queued waiters
hold no memory reservation. Memory reservation charges end when the backend's
run is registered. `wait` keeps waiting through admission, applying its overall
timeout while the first-artifact deadline begins at admission. `cancel`
concludes a queued handle as cancelled and removes its place. A cancel that
meets admission before backend registration also fences startup and concludes
the handle; repeated command IDs retain their accepted outcome. `steer` rejects
live input before admission and directs the caller to `follow-up`, which holds
its brief for a resume after this run ends; that resume enters admission too.
A queued run cannot be rerouted: cancel it and launch the desired route.

Backend and repository caps count admitted local launches across stores sharing
the ledger. A shared-daemon turn consumes one host seat, while its daemon's
physical memory remains outside per-run memory accounting. Supervisor loss
retains that seat until the run's liveness reconciliation records its unknown
outcome as `executor-lost`; admission does not call a started turn unlaunched.
Caps are absent
unless explicitly set; zero pauses a key. Retuning is serialized with admission
and takes effect on its next decision without restarting any process:

```sh
agent-delegate admission caps backend pi 2
agent-delegate admission caps repository /path/to/repository 1
agent-delegate admission caps backend pi unlimited
```

Repository keys are canonical absolute paths. A cap reduced below current use
lets existing runs finish and holds later admissions. A swarm's explicit
backend and repository caps must be at most the host caps when its manifest
or live caps document is validated; omitted keys inherit the host ceiling.
Swarm running limits, model limits, build slots, CPU quotas, disk floors,
dependencies and holds remain additional constraints on its own lanes.
Frozen lanes retain host seats, memory and build leases. Host model and quota
pool caps, caller shares, and releasing idle leases on freeze are outside this
queue's controls.

The ledger is `host-admission.json` under
`${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/pools`, or the directory
named by `AGENT_DELEGATE_ADMISSION_DIR`. Separate state stores on the host must
name that same admission directory to share caps and memory accounting.
Each waiting supervisor owns a ticket identified by kernel boot, PID and process
start time. New tickets require a readable `/proc/sys/kernel/random/boot_id`. A boot change concludes queued tickets even when PID/start ticks
are reused; unconcluded previously admitted runs end as `executor-lost`. A reader of the queue concludes a dead waiter as `launch-failed`, removes
its place and starts no replacement. A per-run owner lock prevents duplicate
supervisors, and the backend's launch fence protects startup and reroute
reconciliation. Exit, enqueue and retune events wake waiters; memory counters
and process death are rechecked within a second. Queue readers reconcile stale
tickets and can write the ledger and terminal run records.

## Memory limits

Status reports effective memory enforcement under the optional
`signals.memory` observation. Existing status fields retain their meanings. The cap
is the smallest readable `memory.max` along the scope's cgroup ancestry and
is retained before the backend starts. An unreadable cap or OOM counter is
`null` in JSON and `unknown` in text. A retained scope OOM count takes
precedence over a missing observation; exit 137 with a positive count has a
`memory-limit` terminal reason. `state.dispatch.memory` records the initial
request, before the scope starts, and does not describe effective enforcement.

Bare `status` names the strongest mechanism that would bound a launch
(`systemd`, `cgroup`, `accounting` or `ledger`), the capacity and its source,
the budget admission holds a launch to, the working set, the live runs' holds,
the memory pressure and whether a per-run mechanism is available. Capacity is
the smallest finite `memory.max` on the selected pool's visible ancestry, so a
tighter enclosing limit clamps it. Discovery reads the cgroup filesystem and
asks the user manager what it already reports; it starts no probe and writes
no cgroup or run-store file. A run record carries the mechanism selected at
launch, the stronger mechanisms it rejected with a reason category, and its
enclosing limit. Records written before those fields read as unrecorded.

Under the `systemd` mechanism, every backend runs in a transient user scope
with `MemorySwapMax=0` and `OOMPolicy=continue`, so the scope helper survives
when the kernel kills an over-limit process. Backend processes start with `oom_score_adj=1000`, so
the kernel kills any of them before the helper that records the kill; this
also makes them the first candidates of a host-wide OOM. The helper lowers a
positive score it inherits to 0, so a run launched from inside another run's
backend keeps that order. When the scope's `memory.events` `oom_kill` count rises
while the run is alive, the helper terminates the backend's process group:
the run ends with exit status 137, a `memory-limit` terminal reason and the
`oom_kill` count, whether the kernel killed the backend itself or a
descendant that outlived the kill.
The per-run `MemoryMax` defaults to 6 GiB, or to the pool's budget when that
is smaller. `run`, `resume`, `fork`, and `rerun` accept `--memory-max SIZE`
(bytes, `K`, `M`, or `G`). Without it, `resume` and `fork`, and so a queued
follow-up, keep the limit their parent requested. The selected per-run limit
cannot exceed the shared capacity.

Under `systemd`, the shared `agent-delegate.slice` bounds every run in it
together, and its `MemoryMax`
is the pool's capacity: `memory_total`, by default 16 GiB on any machine,
since the machine's size says nothing about what its desktop, browsers and
lead harnesses need. Its `MemoryHigh`, `memory_high` as a size or a percentage
of the capacity and by default 90%, makes the kernel reclaim the runs' memory
under pressure before it kills any of them. Reclaim throttles the runs; it
guarantees neither that no run is OOM-killed nor that the desktop never
stalls. A `memory_high` at or above the capacity would never throttle, so it
gives way to the default share; `MemoryMax` wins. Every scoped launch sets both on the
slice at runtime, so a value set on it by hand lasts only until the next run.
`status` with no handle prints the mechanism, capacity and source, the budget,
working set, live holds, pressure and whether a per-run mechanism is available,
then the host's headroom.

Admission is against the pool the mechanism names: the slice under `systemd`,
the enclosing cgroup under `accounting`, and nothing measured under the
`ledger`. The budget is what the pool leaves a launch:

```
budget = min(capacity − memory_reserve, the pool's own memory.high)
```

An enclosing cgroup's capacity is its `memory.max`. Every other pool carries
`memory_total`, or 16 GiB, clamped to any limit read above it. `memory_reserve`
defaults to `max(1 GiB, 10% of the capacity)` where the pool is an enclosing
cgroup, whose limit the host set, and to zero where it is not, since a pool
agent-delegate throttles is budgeted at its own capacity.

Before it records a run, `run` admits it against that budget by actual use:

```
working set + Σ holds + new request ≤ budget
```

The working set is the pool's `memory.current` less its reclaimable
`inactive_file`, the measure kubelet uses: page cache left behind by builds
otherwise fills `memory.current` up to the limit, and the kernel can drop it.
A pool whose `memory.stat` cannot be read is charged its whole
`memory.current`. A hold is the part of a run's request admission charges
before the run has grown into it, `min(request, 1 GiB)`. Under `systemd` a run
is charged its hold beyond its scope's own `memory.current`, so a run whose
scope already uses more than its hold adds nothing beyond that use; under
`accounting` there is no per-run counter, so each run's whole hold is charged;
under the `ledger` nothing is measured, so every live or starting run is
charged its full request. The sum runs over the pool's live runs, whichever
store launched them, and over its reservations. A run is live while its scope
or its own process group still holds a process, and while its supervisor runs
before the run records an exit. An exit record ends the supervisor's share and
releases nothing else: a supervisor records one as soon as the backend exits,
while a descendant can outlive it, and a killed supervisor leaves its backend
behind, which its process group still shows. A launch registers its run in the
pool's own directory, so another store's launch charges it, and a scan retires
that registration only once no process of the run remains.

A counter nobody can read is never nothing. A scope cgroup that is unrecorded
or cannot be read is charged the run's whole hold. A pool whose use cannot be
read holds the run, naming the failure, unless `--memory-overcommit` is
given. With `--no-wait`, a run that does not fit refuses with the pool's use,
the holds, the request and the budget, and the remedies: a smaller `--memory-max`, waiting
for a run to finish, or `--memory-overcommit`, which starts the run with a
warning since the limits the kernel enforces on the pool still bind it.

A run waits while the pool's own `memory.pressure` reads `full avg10` at
or above `memory_pressure_full`, by default 1%. A pool that is already
stalling gains nothing from another run, and the brake holds new runs rather
than killing any. Host-wide pressure is reported as host-wide and never
brakes.

A run waits while the host's `MemAvailable`, from `/proc/meminfo`, is
below `memory_host_reserve`. Pool accounting cannot see pressure outside the
pool, from the desktop, browsers and lead harnesses, and that pressure is what
stalls the desktop. The reserve defaults to 6 GiB where the pool is not itself
a limit, and to 1 GiB where it is an enclosing cgroup, whose own limit already
protects the host outside it. The refusal names `MemAvailable` and the reserve,
and the remedies: free memory outside the pool, wait for a run to finish,
lower `memory_host_reserve`, or pass `--memory-overcommit`, which overrides
the budget, the headroom and the brake. An unreadable `MemAvailable` refuses
nothing.

Memory accounting is serialized per pool: a launch holds the
pool's admission lock while it reads what admission charges and writes a
pending reservation, so two dispatches at the same moment see each other
whatever store they come from. The lock and the reservations live in
`${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/pools/<pool>`, so every
store under that state home shares one ledger for each pool, and
`AGENT_DELEGATE_ADMISSION_DIR` names another directory for a store whose state
lives elsewhere. The reservation charges what the run holds from admission
until the run is registered, and a launch that fails before its run starts
retires it. A started run's registration takes that charge over, so a reading
launch meets every starting run as its reservation or as its live run, never
as neither, and meets one run where both records coexist. A registration that
cannot be written leaves the reservation charging the live run, and the
launch warns `pool-run-unregistered` beside the run that started. A started
launch waits at most two seconds for that lock; a reservation it cannot retire
then stays behind, charged once beside its live run. A reservation whose
launch recorded no process and whose launching process is gone is stale and
charges nothing. Codex daemon runs and queued computer-use follow-ups skip
admission. Supervisor scopes live outside the slice, under the user manager's
default slice, and so does a backend whose memory scope could not start; only
the host-headroom check sees their memory, as it sees the dispatching harness
and its shells.

Each memory scope is `agent-delegate-<handle>.scope`, after a start probe
`agent-delegate-probe-<handle>.scope`. Both names are bounded like helper
units, the helper's arguments reach it verbatim, and systemd unloads each
scope once it ends, even one that failed. The manager
query, the slice update and the probe share the 10-second launch deadline,
so a stalled manager leaves the run without a verified limit rather than
blocking `run`. `AGENT_DELEGATE_SLICE` names another slice, which must be a
plain slice name; a name such as `agent-delegate-test.slice` nests inside
`agent-delegate.slice`, and its scopes are then
`agent-delegate-test-<handle>.scope`. The repository's
`.cargo/config.toml` forces that test slice on every process cargo starts,
whatever the invoking environment names, and sets `AGENT_DELEGATE_TESTING`,
under which agent-delegate refuses to touch `agent-delegate.slice` and runs
without a memory scope instead. It also sets `AGENT_DELEGATE_MEMINFO` to a
fixture with ample `MemAvailable`, so whether a cargo-run test is admitted
never depends on the machine's load, and points `AGENT_DELEGATE_CGROUP_ROOT`
at a tree that carries no limit, so a cargo-run test is admitted against the
ledger rather than against whatever scope it runs in; a test executable run
directly reads the host's. `AGENT_DELEGATE_CGROUP_ROOT` and
`AGENT_DELEGATE_PROC_SELF_CGROUP` name the cgroup root and this process's
cgroup for tests that do not read the live hierarchy, and
`AGENT_DELEGATE_ADMISSION_DIR` the directory holding the pools' locks and
reservations. Every test executable also carries a guard that runs before its
tests, cargo or not: it sets the test slice when `AGENT_DELEGATE_SLICE` is
unset, keeps a slice nested in it, and exits before any test on an empty
value or any other slice. It also sets `XDG_STATE_HOME` to a directory under
the build output, so a run a test launches from its own process, and any
child given no state home of its own, resolves its state and the host
admission ledger there.

Optional defaults live in
`${XDG_CONFIG_HOME:-$HOME/.config}/agent-delegate/config.json`:

```json
{"memory_max":"6G","memory_total":"16G","memory_high":"90%","memory_host_reserve":"6G","memory_reserve":"1G","memory_pressure_full":"1%"}
```

The run record and dispatch event carry the selected cap. Cancellation still
targets the scoped backend's process group. Without a verified per-run
mechanism, the backend has no per-run limit. The run record names the
mechanism it fell back to, the stronger mechanisms it rejected and its
enclosing limit, with the reason; launch or first collection warns once on
stderr, naming that mechanism.

With no arguments, the CLI prints a map of at most 80 lines and 6,144 bytes:
the order the commands are used in and the name of every guide topic.
`agent-delegate guide` lists the topics, `guide <topic>` prints one of at most
16,384 bytes, `guide --search TEXT` lists the topics and command helps that
mention a text, and `guide --all` prints every topic. Harness adapters use
`attach --caller-session SESSION --consumer NAME --follow` to discover live and pending terminal
runs and register each emitted `follow` argv as a native background or
extension task. The task exposes compact progress and a terminal summary,
acknowledges its consumer and exits with the run's status. An adapter that
delivers results as messages reads `attach --results` instead. The guide is
the point-of-use contract for this workflow.

## Completion watch

A local run dispatched from a Codex thread notifies that thread when it ends.
`run`, `resume`, `fork` and `rerun` arm the completion watch of the recorded
Codex caller once the run is launched, and print

    watch:   armed for codex:THREAD

in place of the `wait:` hint, because the wait guard below refuses an
ordinary `wait` from the watched thread. The caller is the
`--caller-harness`/`--caller-session` pair or the harness session variables,
and it resolves only as an exact ID in the native Codex store. `--no-watch`
skips the arm, for a caller that will collect synchronously with `wait`.

A dispatch with no recorded caller, session variables naming more than one
caller, or a Codex thread that does not resolve still launches, and its
`watch:` line states that no completion notification is armed and why. A
caller of another harness gets no `watch:` line: its adapter collects results
its own way, and the queue delivers to Codex only. An arm that fails keeps the
dispatch's success status and leaves the run running; the `watch:` line names
the error, and a `rearm:` line names the recovery:

    agent-delegate watch HANDLE --notify THREAD --rearm

Each field of dispatch output is one `key: value` line: control characters in
a printed path or value are escaped, so no value can start another field.

`watch` arms the same detached notification by hand, for any local run and
native session:

    agent-delegate watch HANDLE --notify SESSION-ID

A hosted run is not watched: its dispatch arms nothing and `watch` refuses it.
It is followed through its explicit observation workflow, `wait`, `follow` or
`events --run` (see [Watching a hosted run](#watching-a-hosted-run)).

At arm time, `SESSION-ID` may be a full native session ID or an unambiguous
prefix. `agent-tapes-discovery` resolves it from the native Claude, Codex, Pi,
and OpenCode stores. The resolved harness and canonical ID are pinned together in
watch.json; it stores no store path or transcript content, and completion
never resolves the query again. Only Codex delivery is available, so a session
discovered in Claude, Pi, or OpenCode returns an explicit unsupported-delivery
error before an attempt is persisted or a watcher is started. Unknown,
ambiguous, incomplete, or unreadable discovery also fails without arming.
Supplied recordings do not establish native identity.

For a supported Codex target, the command validates that the installed Codex
CLI exposes `codex queue --thread THREAD --message TEXT`, persists watch.json,
and returns once the watcher has published its subscription to the run
directory. The watcher subscribes before rechecking the supervisor's
atomically published exit record, and a watcher that cannot subscribe makes
the arm fail instead of reporting a watch nothing is behind. A failed arm
revokes its attempt, so a watcher that acknowledges after the arm deadline
exits instead of waiting for the run to end. After the terminal record, it
observes queued automatic follow-up outcomes until their launch attempts finish.
It does not query backend process state, agent-status, cwd
fallbacks, logs, or prompts. The arm and the wait guard do inspect the
detached watcher itself through its versioned readiness identity. Both Codex
calls run under a deadline, so a hung CLI is reported rather than waited on.
The queue call's exit status is its whole answer: its output is discarded, so
a queue that exits 0 is recorded `queued` even while a descendant it started
still runs.

The notification starts with a fixed wake line per thread:

    [agent-delegate] delegated work finished. Results for this thread are attached as context; if none are, run: agent-delegate events --pending --consumer codex-hook --caller-session THREAD --ack

Automatic follow-up outcomes follow the wake line, including command IDs,
rejection reasons and resumed child handles. Each launched child's own
`watch:` outcome and, after a failed arm, its `rearm:` command follow its
outcome line. The watcher waits for queued
automatic follow-up launch attempts to finish before sending the notice.
The outcome notice fits within 2000 UTF-8 bytes, marks elided fields or outcomes,
and names the `wait --json` command for full retained diagnostics.
Notification does not confirm that the resumed worker acted on a brief.

The queue is the only unsolicited wake Codex offers. The run details reach the
thread through [`hook codex`](#hook-codex), installed in both the
`UserPromptSubmit` and the `PostToolUse` arrays of `~/.codex/hooks.json`:

```json
{"hooks":{
  "UserPromptSubmit":[{"hooks":[{"command":"agent-delegate hook codex","timeout":5,"type":"command"}]}],
  "PostToolUse":[{"hooks":[{"command":"agent-delegate hook codex","timeout":5,"type":"command"}]}]
}}
```

The `UserPromptSubmit` entry attaches finished runs when the thread's next
prompt is submitted, typed or queued. The `PostToolUse` entry names no
matcher, so it runs after every successful tool call, and carries finished
runs into a turn still busy with its own tools, at no request of its own.

The wake line hands collection to that hook. Each dispatched run has its own
watch, every run's watcher queues the same line, and the first hook
invocation attaches every finished run, so
later wakes in the wave, a wake for a result a tool call already carried, or
a wake for a result already taken with `wait`, find nothing to attach. The hook rejects such a bare wake when its scan proves
it stale, and Codex consumes it before normal sampling. A wake carrying
follow-up outcomes, or one the scan cannot prove stale, reaches the thread
and keeps the recovery command the line names.

Without the hook, the command the wake line names prints and acknowledges the
same runs. A successful
queue call is recorded as queued; that proves acceptance by the Codex CLI, not
delivery to the parent. There is no receipt channel, so delivery is never
recorded; the watcher's `released`, `transport-accepted` and `suppressed`
[stages](#events) describe the transport only. A failed watch requires an explicit rearm:

    agent-delegate watch HANDLE --notify SESSION-ID --rearm

`--json` prints the arm result as one `agent-delegate-watch/1` object with
`handle`, `outcome` (`armed`, or `existing` for a watch already recorded),
`watch_state`, `watch_record`, and the `collect` command.

A failure whose queue command had already started is retained as uncertain,
and rearming it is an explicit acceptance of possible duplicate delivery.
Concurrent and duplicate watches are refused. A duplicate arm trusts a
watcher only when its PID, Linux boot ID, process start-time ticks, readiness
marker, run directory and attempt identify the same running internal watcher;
proved dead or reused identities can be recovered with `--rearm`, while
unknown identity does not authorize a second watcher. The wait guard matches
both the pinned `codex` harness and canonical session ID against
`CODEX_THREAD_ID`.

After an ordinary run has produced its first artifact, `wait` refuses to block
when a positively verified live watch targets the current `CODEX_THREAD_ID`:

    agent-delegate wait HANDLE --allow-watched-wait --reason TEXT

Use that explicit override for deliberate blocking or recovery. The reason is
diagnostic context, not authorization. A run dispatched with `--no-watch` has
no watch for the guard to find. A missing, failed, stopped, dead,
mismatched, or otherwise uncertain watch permits ordinary wait and reports the
uncertain evidence; a missing watch needs no warning. Terminal collection,
`--timeout`, and the ordinary first-artifact stall result keep precedence, and
`--follow` does not override the guard. Exit 3 is this tool refusal only when
the final stderr object has schema `agent-delegate-wait-refusal/2`; a child may
also exit 3. A live identity proves only that the ready attempt's watcher is
present during the bounded inspection, not that it will complete or deliver a
future notification. Completion watch records use version 3 and stale records
are refused without migration.

## Native session discovery dependency

`agent-tapes-core` and `agent-tapes-discovery` are Git dependencies on the
tapes repository (`https://github.com/11xx/tapes`), pinned to one revision
and required at the version that revision declares; the two move together.
Cargo.lock records that revision, so every build resolves the same source
without any machine-wide Cargo patch or local tapes checkout. The crate is not
published (`publish = false`), since a registry package cannot depend on Git
sources.

## Experimental computer-use workers

`agent-delegate computer-use` explains the desktop-worker contract. A separately
named `computer-use` routing profile supports explicitly requested experiments
and requires `--allow-experimental`. Codex runs it with
full access, its default for every profile, and refuses a narrower `--sandbox`;
task directories outside Git are accepted. Pi runs also have full user access.
Claude accepts an operator-directed selection for this profile when routing
validates it, and uses `bypassPermissions`, as every Claude run does. No Claude
model is selected implicitly for computer use.
An explicit task directory is required; it is not an OS confinement boundary. The supervisor opens a fresh exclusive CU reservation for each authorized input round. Add `--playground` when the worker needs the packaged native suite; the host launches the installed foreground `cu playground`, validates its announcement, and performs a separate loopback HTTP readiness request. Browser and page grants remain caller-owned.

```sh
agent-delegate run --profile computer-use --backend codex --allow-experimental \
  --sandbox danger-full-access --repo /path/to/task --round-timeout 300 \
  --context context.json --playground --retain-playground --brief task.md
agent-delegate cancel HANDLE
agent-delegate close HANDLE
agent-delegate resume HANDLE --context next-context.json --brief next-step.md
```

For a manual Claude trial, name the full tuple and the effort to measure:

```sh
agent-delegate run --profile computer-use --backend claude \
  --model MODEL --effort EFFORT --provider PROVIDER \
  --reason 'operator-directed desktop trial' --allow-experimental \
  --repo /path/to/task --round-timeout 300 --brief task.md
```

The optional versioned context envelope carries operator intent, lead-resolved
assumptions, current container identity, permitted targets/effects, task
version/attempt, evidence-backed completed effects, pending exceptions,
postconditions and stable resource references. Without `--context`, the brief
is the only task context: the envelope refers to it for scope and permissions
and uses its SHA-256 digest as the task identity. The prompt contains the brief
once. The supervisor appends the
current `CU_SESSION=<id>` as host runtime data to the retained brief and sets
the same value in the backend environment. When requested, it also binds
`CU_PLAYGROUND_ID`, `CU_PLAYGROUND_URL` and the bounded lifetime deadline in
both the environment and retained brief. These fresh lease/frame/resource
bindings are runtime facts, not durable context claims.

The brief should name the current queue versus the global catalog, the inner
pane versus the page, and the current document versus another window. Record
omitted assumptions explicitly. A mismatch caused by an omitted container
detail is not evidence about model ability. One backend tool call is
indivisible, so corrections apply to the next round.

An active computer-use round queues a follow-up instead of racing a second
native resume. Queue order is durable; `--supersedes HANDLE` marks an older
queued follow-up as obsolete. Dispatch, cancellation and supersession of a
queued round take the parent's queue lock, so a round is either stopped before
it starts or already dispatched: cancellation then stops it as a live round,
and supersession is refused. A queued round continues from the latest earlier
queued round that reached the desktop and was not superseded, or from the
parent when none did. A cancelled or interrupted round marks uncertain
in-flight effects for fresh observation. A completed prefix is reused only
when relevant evidence and task, intent and stable-resource identity are
unchanged. Usage and cost accounting remain a separate consumer concern.
Use a retained handle for context-rich follow-ups. The caller verifies results;
uncertain actions are not blindly replayed. Record tokens, monetary/allowance
usage when reported, speed, failures and recovery separately. CU capabilities
are independent of the worker's selected model or reasoning tier.

Each computer-use dispatch requires a positive `--round-timeout`. The supervisor
starts a monotonic round deadline at backend dispatch and owns the identified
child process group through normal exit, signal, cancellation, failed startup,
or timeout. The existing first-artifact deadline remains separate: silence is
recorded as `first-output-timeout`, while a started round that exceeds its
declared budget is `task-timeout`. `cancel HANDLE` is the explicit user
cancellation path.

A queued computer-use supervisor is the queuing process's own executable
image, and the memory-scope helper is the supervisor's own, each named through
`/proc/<pid>/exe`. A reinstall during the queue still dispatches, and another
`agent-delegate` on `PATH` never runs as a process that rewrites the run
record. A queued supervisor launch
failure records a terminal `launch-failed` result and its reason; `wait`
returns 126.

Computer-use metadata records `awaiting-context` (a queued follow-up),
`created`, `running-round`, `stopping`, `completed`, `failed`, or `aborted`
lifecycle states and the current round state. Terminal records distinguish first-output timeout, user cancellation,
task timeout, model failure, failed startup, supervisor crash,
playground startup/readiness or ownership failure, reservation-unavailable, and
stale-session. Output observed before interruption
is retained as partial or uncertain; process and CU reservation cleanup are
separate idempotent records. The supervisor uses `cu session begin --exclusive
--pid <supervisor-pid> --json`, validates the returned driver, and ends it with
`cu session end --session <id>`. Each `cu` call has a bounded deadline; one
that does not answer is stopped with its process group and recorded as an
unavailable boundary. Ownership is proved by the fields fixed when
the session begins: its ID, session and exclusive flags, and the supervisor PID.
The driver's detail line narrates the worker's latest action and proves
nothing. A crash relies on the supported PID-bound
expiry or status reconciliation. Cancellation validates the recorded PID,
process group, process start identity, and owner token before signaling, so
stale handles and another worker's process are refused without a kill. When
crash reconciliation finds the recorded leader gone, it signals the recorded
process group only while a member still carries the run's owner token. A
supervisor or group member that has exited but is not yet reaped counts as
gone, so a group of only such members is cleaned up without a signal. CU
boundary failures remain visible as typed uncertainty. A requested playground
records its own identity, URL, readiness, lifetime, retention and cleanup
separately from the backend session and CU reservation. Close, deadline,
cancellation and supervisor-crash cleanup use the recorded process identity;
stale or foreign processes are never killed. The lifecycle never clears abort
or deletes retained run state. A retained resource has a bounded lifetime
deadline derived from the round timeout; a warm resume extends that deadline
only after it reuses and re-verifies the owned process. Exactly one run record
owns a playground: a warm resume takes it over, and the parent's record stays
`handed-off`.

## Hosted runs

A retained hosted dispatch stays reserved when its run metadata cannot be
read or is missing. An expired hosted wait starts no new provider
observation; an already-final retained result remains collectable.

A hosted run is a provider-supervised backend. Its truth is a provider cloud
session reached through an external adapter command, agent-remote's
`hosted-provider`, not a local child process: it has no systemd scope, child
PID, native recording or stall clock.

```sh
agent-delegate run --profile implement --backend claude --hosted \
  --dispatch dispatch.json --brief opening-message.md --repo /path/to/checkout
agent-delegate status HANDLE
agent-delegate reconcile HANDLE
agent-delegate wait HANDLE
agent-delegate follow HANDLE
```

The adapter is an absolute path: `--hosted-adapter PATH`, else
`hosted_adapter` in `config.json` beside the memory keys:

```json
{"memory_max":"6G","memory_total":"16G","memory_high":"90%","memory_host_reserve":"6G","hosted_adapter":"/abs/path/to/hosted-provider"}
```

No adapter, or a relative path from either source, refuses the launch.

Before anything is reserved, the launch reads the
`agent-remote-hosted-dispatch/1` record and refuses it when:

- `schema` is not `agent-remote-hosted-dispatch/1`, or a required section
  (`repository`, `source`, `packet`, `task`, `authority`, `route`, `budget`,
  `environment`, `prepared`) is missing;
- `source.revision` or `source.tree` is not a full object ID, a ref is not
  under `refs/heads/`, or `source.result_ref` equals `source.input_ref`;
- `authority.publication` is not `none`, or `task.receipt_path` is missing;
- `route.model` or `route.effort` differs from the route the profile resolves
  to on the claude backend;
- the brief's SHA-256 is not `task.opening_message.sha256`;
- another run holds the same record: it is reserved, uncertain or dispatched.

The record's digest is the SHA-256 of its canonical form: keys sorted, no
whitespace, strings as UTF-8 with only `"`, `\` and control characters
escaped, and numbers as Python's `json.dumps` writes them.

The launch writes the run record, `meta.json` with a `hosted` object, in state
`reserved` with the request ID (`agent-delegate-<handle>`), the dispatch
digest, the resolved adapter path and the adapter argv, and syncs the file and
its directory. It then records the attempt and syncs again, and only then runs:

```sh
hosted-provider session create --dispatch RUN_DIR/dispatch.json \
  --request-id agent-delegate-HANDLE --checkout CHECKOUT
```

`dispatch.json` is the run's private copy of the validated record. The adapter
runs from an argv, in the checkout, with stdin closed, in its own process
group, bounded by `--hosted-timeout SECS` (default 600), after which the group
is killed. Its stdout is read as one JSON document. Its stderr is kept,
bounded, in a 0600 file in the run directory and is never shown. Each answer
is retained privately beside it and recorded in the run record as an
observation: the command, its outcome, the state it produced and when.

| State | Meaning |
| --- | --- |
| `reserved` | The run record is reserved; no create request has been sent. |
| `uncertain` | A create request may have reached the provider and no answer settled it; a session may exist. An attempt with no recorded answer reads uncertain. |
| `dispatched` | The provider accepted the session and work proceeds remotely, awaiting collection. It is never completion, task success or delivery. |
| `refused` | The provider or its CLI definitively created no session for this request. |
| `not-created` | No session exists: reconciliation found none, the adapter could not be started, or the launcher ended before its attempt. |
| `turn-ended` | The session went idle after a result newer than every input, and that result was not an error. It is never task success or delivery: collection decides the work's outcome. |
| `turn-failed` | The same, with the newest result an error (`is_error: true`). |
| `archived` | The session was archived before a turn ended. |

`refused`, `not-created`, `turn-ended`, `turn-failed` and `archived` are final
and never change again: a session archived after its turn ended stays
`turn-ended`.

`created` or `deduplicated` with a session ID and exit status 0 becomes
`dispatched`; `refused` with a nonzero exit status becomes `refused`. Anything
else becomes `uncertain`: no document, an unparseable one, a request ID other
than the run's, the bound passing, an unknown outcome, or an outcome its exit
status contradicts. `run --hosted` exits 0 when dispatched, 2 when refused or
not created, and 3 when uncertain.

`reconcile HANDLE` settles an uncertain run with one read-only
`hosted-provider session find --request-id ID`: `found` becomes `dispatched`,
`absent` becomes `not-created`, and `unavailable` leaves the run `uncertain`
and exits 3. It refuses a run that is not uncertain or whose create is still
in flight. A handle sends at most one create request and reconciliation never
sends one; a new attempt is a new explicit run, which the launch allows once
the earlier run of the same record reads `refused` or `not-created`.

### Watching a hosted run

`wait`, `follow` and `events --run` watch a dispatched run by reading its
provider session every `--poll-seconds SECS` (a positive integer, default 20):

```sh
hosted-provider session observe --session-id ID --after CURSOR
```

The call runs from an argv with stdin closed, bounded by `--observe-timeout
SECS` (default 60); a call past its bound counts as unavailable. `CURSOR` is
the one the run record holds. An answer reporting `complete: false` is
followed at once at its cursor, and a final state is decided only on a
complete read:

- `idle` with a recorded result newer than every recorded input ends the
  turn: `turn-failed` when that result is an error, else `turn-ended`;
- `archived` archives the run;
- `requires_action` is not final: the run records that it needs input and
  keeps waiting; any other status keeps it waiting too.

A document that is not `observed` or `unavailable`, names another session, or
reports a cursor below the recorded one is recorded as unavailable with its
reason and moves nothing.

Under the run's watch lock, and synced as the create path is, the run record's
`watch` object keeps the cursor, the newest input and result sequence numbers,
the newest result's facts, the last `session_status`, usage (`cost_usd` is a
list-price estimate, not a charge) and observation time, whether input is
needed, and event counts by kind. Each answer that adds events or changes the
state or whether input is needed is kept as `hosted-observe-N.json`, with its
`.stderr`, in the run directory; the rest are counted, not kept. The observe
answer that settles a final state is recorded as the observation that settled
it. Two watchers of one run never count an event twice: each answer counts
only the events above the cursor recorded when it is applied.

`follow` prints a header, a line per kept answer, then the terminal summary.
`events --run HANDLE` prints the run's `agent-delegate-run-event/4` log:
`dispatched`, an `activity` event per kept answer (`type:
hosted-observation`) carrying the counts and cursor, `needs-input` when the
session starts requiring action, and exactly one terminal kind at the final
state. With `--follow`, it reads the named hosted runs' sessions as `follow`
does.

| Final state | Terminal kind | Exit status |
| --- | --- | --- |
| `turn-ended` | `exited`, status 0 | `0` |
| `turn-failed` | `exited`, status 1 | `1` |
| `archived` | `executor-lost` | `126` |
| `refused`, `not-created` | `launch-failed` | `126`, at once and without an adapter call |

`wait` records consumer `collect` and `follow` its consumer when they return
a final state. `wait --timeout` exits `124` with the run still dispatched.

`69` means the run cannot be observed. One `quota`, `unauthorized`,
`forbidden`, `capability`, `credential` or `identity` answer stops `wait`,
`follow` and `events --follow` at once, as do five unavailable answers in a
row within one command; the message names the reason and the run stays
dispatched. Other unavailable answers are recorded and polling continues at
the same interval; no answer is retried at once. An `uncertain` or `reserved`
run has no session to observe: `wait` and `follow` refuse it with `69`, and an
uncertain one names `reconcile`. `69` is sysexits' `EX_UNAVAILABLE`, apart
from the terminal statuses and `wait`'s `3`, `124` and `125`.

On a hosted run, `wait` refuses `--follow`, `--cancel-on-hangup`,
`--first-output-timeout` and `--on-stall kill`; `--poll-seconds` and
`--observe-timeout` refuse on a run that is not hosted.

### Hosted views and refusals

`status`, `list` and `dash` show the hosted state distinctly from the run
record alone, never calling the provider: `status --json` prints
`agent-delegate-hosted-status/1` (state, request ID, dispatch digest, provider
session once established, adapter, the last observation's time and age, the
observation that settled the state, and the `watch` object), `list` prints
`state=hosted:<state>`, with `observed=TIME observed_age=AGE` once an answer
is recorded, and `list --summary`
counts hosted runs apart from running ones until they are final. None reports
a hosted run as completed, succeeded or exited, or prints an exit status.

`attach` names a dispatched hosted run, and one final since the consumer's
first attach that the consumer has not acknowledged, with a `follow` argv, so
a harness row mirroring it ends at its final state. An uncertain or reserved
run waits until it has a session.

`cancel`, `steer`, `follow-up`, `exchange`, `resume`, `fork`, `watch`,
`wait-any` and `ack` refuse a hosted run with a message naming what is
missing: steering and cancelling a hosted session are not built. `rerun`
refuses it; none falls back to local-process behavior. `events --pending
--run HANDLE` reads a hosted run's recorded event log as it does a local
run's and calls no provider; a hosted run whose terminal event is not yet
recorded is not pending. Selection by caller session leaves hosted runs out. Options that shape a local
process (`--steerable`, `--no-steerable`, `--memory-max`, `--sandbox`, `--attach` and the
others) refuse with `--hosted`.

`--arc` refuses with `--hosted`. An Arc run dispatch binds a native executor
session, and a hosted run's provider session is not a native recording; its
final states end a turn, not the task. Hosted work reaches Arc through
collection.

## ACP front

`agent-delegate acp` serves the Agent Client Protocol, version 1, as
newline-delimited JSON-RPC on stdin and stdout, so an ACP client shows
agent-delegate runs as conversations. T3 Code starts it as a local ACP
command. `agent-delegate acp t3-provider` prints the provider-instance entry
naming this executable, for T3's settings; it writes nothing:

```json
{"driver": "acpRegistry", "config": {"source": "local", "commandPath": "/path/to/agent-delegate", "commandArgs": ["acp"]}}
```

### A front, not a supervisor

Every run the front starts is an ordinary run in the run store, launched by
this executable's own `run` or `resume` with a [launch receipt](#run), each
with the T3 thread as its consumer of record (`--consumer t3:THREAD`), or the
ACP session outside T3 (see [`events`](#events)): no harness adapter
delivers the run's result anywhere else. The thread is told when a run ends
by the turn following it, which acknowledges consumer `t3` (or `acp`) as it
shows the outcome. A run that ends while no turn follows it, its front gone,
is told to no one until the conversation is loaded, when `session/load`
replays it; nothing else delivers it. A continuation started from a
shell rather than the front has no consumer of record and is delivered to
that shell's harness. The run records no caller unless the
first prompt's directive names one with `--caller-harness` and
`--caller-session`, which pass to `run` as given; the harness session the
front itself may run inside is never taken for it. A run keeps
going when the front exits; closing the front stops no run except through
the cancel window below. No T3 variable reaches a run's backend, and T3's
MCP credential reaches only its T3 bridge calls; run launchers, backends and other subprocesses receive none.

### Descendants and swarms

While a run is fronted in T3, agent-delegate runs whose recorded caller
matches that run's executor harness and session appear as nested child
threads. Each child fronts its existing handle and follows its own descendants
in the same way. A run already shown in T3 is not projected again. Native
backend subagents remain tool rows in their backend's conversation.

A projection is a view: it keeps the run's caller and completion consumer.
The caller's completion adapters still deliver a projected run that has no
other consumer of record. Viewing it neither acknowledges that completion
nor transfers it to T3. The bridge inherits the front's own provider instance
and uses `delegate_task` in wait mode. The front's turn ends when its run
ends, even with children still running, and those children keep running.
T3 holds back the parent task's completion while a projected child is live:
a delegated run's completion reaches the lead when the run and every run it
started through agent-delegate have ended. A late projected-child notice
repeats the parent's own final message verbatim so the lead receives that
run's result. A notice about another task is ordinary input.

Stop on a child thread cancels that run. Stop on a parent thread makes T3
stop its projected thread tree, deepest children first; each child's front
cancels its run. Interrupted child threads stay in the tree. This is wider
than `agent-delegate cancel HANDLE`, which cancels one run and follows its
reroute continuation, leaving independently supervised descendants running.
T3 Stop acts on the thread tree the operator sees.

`agent-delegate: swarm ID` fronts a retained swarm without selecting a route.
The thread shows readable rows from `swarm events`, projects every lane's
retained runs through the same per-run mechanism, and ends when all lanes
are terminal. Its final message is exactly `swarm report ID`. Further
messages reattach to that swarm; Stop invokes `swarm cancel ID`.

Reservations under `acp/projections/<handle>.json` make projection once per
run across concurrent fronts, load, context replay and process restarts.
They retain `agent-delegate-acp-projection/1`: the run handle, parent thread,
stable request id, state (`pending`, `created` or `failed`), task id and child
thread when returned. A pending reservation survives a front dying during
its call: the remote task may already exist. A known failed call is retried
on a later turn; failures leave the run and its turn intact and are explained
once per turn. No detached projection helper is needed: T3 keeps the parent
front open while nested children run.

### Models

Routed (see [Routing](#routing)), the client's model selector lists the
launchable routes that
`agent-routing routes --json` reports, as `<backend>/<profile>` or
`<backend>/<profile>:<variant>`, without prohibited tiers. The list is
cached in `${XDG_CACHE_HOME:-~/.cache}/agent-delegate/acp/routes.json` with
the routing source that produced it: the resolved path of the routing
program and the repository `agent-routing root` names. A front uses the
cache only when that source is its own, and ignores one another routing
wrote. Every session asks routing for the list as it opens, so a route
routing gains is offered by the next session that opens. The cache is the
fallback: when routing fails, or has not answered within two seconds, the
session is answered from its own source's cache however old it is, and the
list is fetched again in the background for the next session, as it is when
a launch resolves a newer routing version. With no usable cache, asking
routing has two steps, each given five seconds: identifying the routing
source, which a front does once, and fetching the list. So a new session
then waits at most ten seconds for routing and fails naming the cause. A
route a client selects, or a loaded session records, that the session's
list lacks is looked up in
routing's list first, within the same bound, and is refused only when
routing does not list it either; the refusal names the route and the
`route_version` the list came from.

Unrouted, the selector lists each backend whose program is on `PATH` as
`<backend>/implement`, named `<backend> — backend default (implement)`: the
backend's own default model under the `implement` profile's sandbox and
lifecycle. Such a front reads and writes no route cache and never runs
`agent-routing`, so a list a routed front cached is not offered, and a
selection it does not list is refused naming that the list is the installed
backends.

Changing the selection while the conversation's run is alive changes that
run's route through [`reroute`](#reroute). The thread says how it was
applied: the backend took the route on the running session and the run keeps
its turn, or the turn was interrupted and its session resumed as a new run,
which the conversation binds and follows from there. A route of another
backend or profile is refused in the thread, and the selection stays as it
was. Once the run has ended, the selection is the route the next prompt's
resume runs under.

### Prompts

A session's first prompt launches the selected route with the prompt as the
brief. Its first line may be a directive instead:

- `agent-delegate: run <flags>` launches with `run`'s own flags, such as
  `--label`, `--repo`, `--arc --change ID` or `--memory-max`. A flag that
  chooses the route or the brief (`--profile`, `--backend`, `--variant`,
  `--model`, `--effort`, `--provider`, `--reason`, `--operator-named`,
  `--brief`) is refused: the route is chosen in the client. Unrouted,
  `--model`, `--effort`, `--provider` and `--reason` are taken and go to the
  backend as given, so `agent-delegate: run --model MODEL --effort high`
  names the model the selected backend runs. `--consumer` and `--receipt`
  are refused too, since the front sets them itself.
- `agent-delegate: handle <HANDLE>` fronts an existing run: the turn follows
  it from its first row until it ends, or replays it when it has ended.

A refusal, such as no selected route, a refused flag, an unknown handle, a
flag `run` rejects, routing refusing the launch, or `--no-wait` admission
refusing it, is
the turn's agent message in its own words, and the turn ends normally.

`--repo` defaults to the session's working directory. T3's diff view
follows the thread's workspace, not a directive's `--repo`: changes a run
makes in another repository do not show there.

T3 wraps a message sent to a finished child thread exactly as it wraps a
first prompt, and resends a conversation's first prompt in that framing when
it opens a new session for an existing thread. A wrapped prompt on a
conversation that has a run is that resend only when its directive and its
task both equal the conversation's first prompt, compared whole before
anything is stripped: it follows the latest run without giving it the
text. Any other wrapped prompt is a later
prompt like a plain one, its `Act as ...` line kept, except that an
`agent-delegate: handle <HANDLE>` directive fronts that run instead, and an
`agent-delegate: run` directive is refused: a new thread starts another run.

A later prompt goes to the conversation's latest run: as live input through
[`steer`](#steer) while the run is live and accepts it, and as a resume once
the run has ended, of the same backend session, inheriting its repository,
memory cap and Arc subject, and its route unless the conversation selected
another of the run's profile. An accepted steer is input the run
received, not a sign the backend acted on it. When the live run cannot take
live input or refuses the steer, the front says so in one message and holds
the text itself: the turn follows the run to its end, then resumes it with
the text and follows the resume, provided the run ended on its own: when the
run's end is a cancellation, whoever asked for it, the text is dropped,
nothing starts, and the thread says the run was stopped. Held text exists
only in that turn. A Stop
drops it with the cancel, and if the front dies first the text is lost and
the thread shows the prompt unanswered; nothing is queued for the run.

Each turn follows one run's timeline to its end (see
[`exchange`](#exchange)). By default it shows prose: the assistant's
messages, each complete and sent once, as a paragraph of its own after a
blank line; the brief and steers are not echoed. The session's **Tool
detail** option (`tools`, `off` or `on`) adds reasoning as thoughts, tool
calls with their arguments, and their results, the same items
`exchange --tools` shows. A tool call's title is its shell command's first
line, its file tool's verb and path, or else the tool's name. The option is
kept on the session and applies from the next prompt or `session/load`.

A run that exits 0 ends with its final message, its last assistant message;
any other end adds one message naming the outcome, the exit status or
reason, and the handle. A run of which no message was shown answers with its
last assistant message read from its recording, or says there is none, with
the recording's state when it cannot be read (missing, replaced, changed),
and names `agent-delegate log HANDLE` to read its output. When a live run's
recording cannot be read, the turn says so once, with the reason, and keeps
following the run's lifecycle until it ends; the next prompt reads the
recording afresh.

`session/load` replays each conversation the session's runs recorded into,
oldest first, from its session file through the same reader and in the
session's view, the operator's prompts included, then the outcome of each run
that did not exit 0. A conversation that cannot be read is reported once and
records no position, so the next prompt follows the run until it ends.

### Stop and the cancel window

T3 steers a running turn by sending `session/cancel` and then the new
prompt. The front stops the turn, records the cancel on the session as
pending, and only then answers the prompt `cancelled`. The pending cancel
names the conversation's current launch: while a launch or resume is
reserved and not yet bound, the run that launch produces; otherwise the
latest run. A Stop belongs to the conversation, whichever front took it:
every recorded Stop advances the session's stop generation once, and a turn
that started before it, in any front, starts no launch or resume afterwards.
A turn holding text drops it and says in the thread that the conversation
was stopped. The window ends 1.5 seconds, or `AGENT_DELEGATE_ACP_CANCEL_WINDOW_MS`
milliseconds, after the cancel. A prompt read inside the window, by this
front or by another serving the same thread, is a steer: once the run takes
it, as live input, text the turn holds for the run's end, or a resume, the
pending cancel is withdrawn. A prompt that never reaches the run leaves the
cancel pending.

A cancel still pending when its window ends is carried out: the run is
cancelled, and when the cancel names a launch, the run is cancelled once
that launch binds it; a launch that ended without starting a run leaves
nothing to cancel. Stop therefore takes effect when the window ends. A front
that ends, by its stdin closing or by SIGTERM, SIGINT or SIGHUP, first
carries out the pending cancels it holds, whether or not their windows have
ended. A cancel that fails or is rejected stays pending, with the failure
recorded, and is retried with backoff while the front lives; one still
failing when the front ends is reported in the thread, and the next prompt
in the conversation carries it out before it is taken. A prompt read after
the window ended waits for the cancel, then resumes the cancelled run.

A cancel the front cannot record, such as on an unwritable session store,
is carried out at once instead, and the prompt is answered after it; it
writes no session record. That direct cancel is all such a Stop guarantees.
The front cannot tell another front serving the same conversation, so text
that front holds for the run is dropped when the cancel ends the run, but is
still delivered if the run ended on its own before the cancel reached it.
When the direct cancel fails too the thread says so, and nothing records the
Stop. A front
that dies between reading a cancel and answering it leaves the prompt
unanswered and the cancel possibly unrecorded.

Fronts hold a thread's update lock only to read and write its records,
never while a cancel command, a run or a timer is awaited. A prompt that
reaches another front while one front carries out a cancel waits for that
cancel to finish, for up to a minute, and is then taken.

### Sessions

A session is recorded at its first accepted prompt, under the run store's
root:

```text
acp/sessions/<id>/session.json   agent-delegate-acp-session/1: cwd, selected route,
                                 optional swarm and final assistant message,
                                 T3 thread, the runs it fronted, title, an
                                 unbound launch reservation, a pending cancel,
                                 the stop generation
acp/sessions/<id>/brief.md       the first launch's brief
acp/sessions/<id>/task.md        the first prompt's whole task, directive included
acp/sessions/<id>/input/         later prompts given to runs, and each launch's
                                 receipt and output
acp/sessions/<id>/position.json  where its last turn stopped following (owner-only)
acp/threads/<sha256>.json        the session a T3 thread's prompts belong to
```

T3 starts a front per message, so a later prompt in a new process finds its
session through the thread and continues from the recorded position.

Every launch, a first prompt's `run` or a later prompt's `resume`, is
reserved on the session before it starts, under a label unique to it. The
`run` or `resume` command holds the reservation until it exits, whatever
becomes of the front that started it, so a front that dies mid-launch
neither loses the run nor lets another front start a second one: the next
prompt on the thread waits for the launch to finish, for up to a minute,
then finds the run by its label and gives it the prompt.
`session/load` replays a session's runs in order as user, agent, thought
and tool updates. `session/list` shows the sessions for a working
directory, then each retained run there that no session fronts, as
`run.<HANDLE>`; loading that id records a session fronting the run.

## Routing

`agent-delegate` asks `agent-routing` for a run's model when it is installed,
and runs what it was asked for when it is not. The `routing` setting decides
which:

- `auto`, the default: routed when an `agent-routing` is on `PATH`, unrouted
  when none is.
- `required`: routed. A command that selects a route refuses when
  `agent-routing` is not on `PATH`, naming the setting and where it was set.
- `off`: `agent-routing` is never run, and every run is unrouted.

The setting is taken from `--routing auto|required|off` on the command, then
the `AGENT_DELEGATE_ROUTING` environment variable, then `"routing"` in
`${XDG_CONFIG_HOME:-~/.config}/agent-delegate/config.json`, then `auto`. The
flag sets the variable, so every `agent-delegate` process the command starts
(a supervisor, a queued follow-up, a swarm controller, a front's launches)
uses it too. A backend's environment never carries the variable: an executor
that delegates again uses its own setting. A process reads `config.json`
once, so a running front keeps the setting it started with.

Only the absence of `agent-routing` makes a run unrouted. Any entry of that
name on `PATH` counts as installed, one that cannot run or a dangling link
included, and routing that refuses, exits non-zero, does not answer in time
or answers something that does not parse refuses the launch.

Routed, a profile resolves to a route, a named model is validated, and
prohibited tiers and the pool guard refuse, as [`run`](#run) describes.

Unrouted:

- `--model`, `--effort` and `--provider`, any of them, go to the backend as
  given, and each one left out is the backend's own default: its flag is not
  passed. `--reason` is recorded with them. `--profile` still selects the
  sandbox and lifecycle. `--variant`, and a variant-qualified `--profile`,
  name a route only routing resolves and are refused.
  `--allow-experimental`, `--operator-named` and `--allow-cross-pool` have
  no policy to opt into and change nothing.
- `resume`, `fork`, `follow-up`, `rerun` and `reroute` keep the run's own
  model, effort and provider, and take any of them named again; a variant is
  refused. A `rerun` on another backend keeps none of them, since they name
  nothing that backend runs.
- A run launched unrouted is refused a follow-up once `agent-routing` is on
  `PATH`, because its values were never validated; `--profile`, `--variant`
  or a directed tuple names a route routing then resolves or validates.
- A swarm lane runs its `directed` values as given and refuses a `variant`.

An unrouted run's route records `"selection_kind": "unrouted"`, an
`unrouted` object naming why (`cause`: `absent` or `off`) and which values
the backend's default supplies (`backend_default`), and only the model,
effort and provider the caller named. It has no `route_version` or
`stability`, which only routing gives. A bare unrouted run on Claude records:

```json
{"backend":"claude","profile":"implement","selection_kind":"unrouted","unrouted":{"cause":"absent","backend_default":["model","effort","provider"]}}
```

The launch record, the launch receipt, the `dispatched` event,
`status --json` (`route.in_force`) and `meta.json` carry that route.
`status` prints `route: unrouted (agent-routing is not on PATH): model=...
effort=... provider=... backend=...; nothing validated it`, naming
`backend default` for each value left out. `list` shows the model as
`unrouted:<model>` or `unrouted:backend-default`, and `list --json` leaves
`model` out and adds `unrouted`. The Arc dispatch's route is
`unrouted <model>#<effort> via <backend>`, with `backend-default` for each
value left out.

An unrouted review makes no independence claim. Its route's `review` is
`{"author": ..., "independence": "unassessed", "reason": ...}`, the reason
saying that no routing assessed the review's independence or the reviewer's
eligibility, and `status` shows `independence=unassessed`.

## Boundaries

The sibling tools have separate authorities because each answers a different
question:

- `agent-routing`, when installed, decides which model, effort, provider,
  and backend a task profile uses ([Routing](#routing)).
- `agent-status` answers whether a native harness session is registered and
  what state that authority reports.
- `tapes` retrieves retained session transcripts and the usage they record.
- `arc` records changes, reviews, and the lifecycle of an explicitly recorded
  delegated run.

`agent-delegate` shells out to sibling command-line tools at these boundaries
and keeps their answers separate from its own process and log evidence. An
absent or failing optional sibling becomes a warning or an explicit
`unavailable` result; it does not change the backend invocation. A validated
route is a required launch precondition because a run cannot be built without
one: either the resolver maps the chosen profile to a model, or the caller
names the tuple directly and routing validates it.

The caller chooses the profile. `agent-delegate` never chooses a profile,
classifies a task from prompt text, or decides whether to resume a session or
start fresh. The caller makes those decisions from evidence; this tool reports
the resulting facts.

## Run-liveness contract

Queued runs have no backend progress to measure. Their first-artifact deadline
begins at admission, and overall collection timeouts still include queue time.

Claude, Codex, and Pi report non-interactive runs to `agent-status`; other
backends are unknown, so registry absence is evidence only for reporting
backends. Registry attribution prefers an exact ID, then a unique prefix among
entries not attributed to another backend. An ambiguous prefix is unavailable
and cannot fall back to a same-directory thread. The watchdog measures first-artifact appearance—log bytes,
a backend session file, or a registry entry matched by exact session ID or a unique ID prefix, never
by cwd alone—because process state and CPU time
do not indicate progress; the documented default deadline is 90 seconds and
`--first-output-timeout` overrides it. A run with no artifact by its deadline
may be rerouted, while a run that produced one is reported and never restarted.
A probe that has not answered is not absence. When the backend session lookup
exceeds its bound or fails, or an installed `agent-status` times out or errors,
the first-artifact observation is undetermined: `wait` declares no stall and
kills nothing, naming the unanswered probe on stderr once per distinct reason,
and `rerun` waits up to five seconds for the probes before it refuses. Only a
run that every probe answered for is absent. A host with no `agent-status`
command has no registry to ask, and a run with no recorded session has no
recording to look for.
Completion watches are a separate terminal-record observation and do not
change these liveness or rerun rules. The detached watcher does not take over
first-artifact supervision: a run/watch sequence that never invokes `wait` has
no asynchronous first-artifact stall notification from this feature.

## Follow-up decisions

There are three native follow-up shapes:

- Resume a session while its cache is warm.
- Fork a session when two directions must run from one prefix.
- Pick the session up from its recordings with `pickup` when it cannot itself
  be resumed: it has gone cold, died, ran on another harness or belonged to
  another agent.

An unfinished computer-use round adds a fourth caller-visible state: a
follow-up to a parent whose round, or an earlier follow-up of the same parent,
has not finished is retained as `awaiting-context` until its parent and every
earlier follow-up are terminal and have released their CU reservation and any playground they do
not retain. It receives a fresh CU reservation when dispatched.

A cold resume resends the whole history at full input price. One hour of
inactivity is the only horizon worth planning against. Providers describe
caching as best effort and do not commit to a cache duration.

## Versions

A release is named by its date, `YYYY.M.D` with no leading zeros, and its
head is tagged `v<version>`. Cargo accepts no fourth field, so a second
release waits for the next date. The manifest keeps the latest release's
version. The version a binary reports is derived when it is built
(`src/build_version.rs`):

- A clean checkout of a release-tagged commit reports that release.
- Any other checkout reports a PEP 440 development release of the next
  release: `<release>a0.dev<N>+g<short commit>`, with `.dirty` when the
  worktree, untracked files included, differs from the commit.
  - The next release is the commit's UTC date, or the day after the newest
    reachable release when that release falls on or after that date.
  - `N` counts the commits since that release, or since the date began.
- A build outside a checkout of this repository reports the manifest's
  release.

`agent-delegate --version` prints that version, then
`build: <commit> (clean|dirty)`, or `build: unknown` outside a checkout.
`-V` prints the version line alone.

## Commands

A command whose stdout reader closes, as when its output is piped into
`head`, ends by SIGPIPE with nothing on stderr, as `cat` does; a shell reports
status 141. A closed socket or child pipe stays an ordinary error. `hook codex`
keeps its own contract instead: it exits 0, reports the failed write on
stderr and leaves the results pending.

### `steer`

```sh
agent-delegate run --profile explore --backend pi --repo /path/to/task \
  --brief task.md --steerable
agent-delegate steer HANDLE --message 'Use the corrected premise' \
  --command-id correction-1 --json
agent-delegate steer HANDLE --brief correction.md
```

`run --backend codex --codex-daemon` starts a fresh persistent thread on
an existing shared Codex daemon through `codex app-server proxy`, which owns
the local WebSocket `/rpc` transport. This mode is opt-in; ordinary Codex
runs use their own processes. It sends `thread/start` and `turn/start` with
the route, repository, sandbox, approval policy and delegation labels.
`turn/started`, output-bearing item notifications and `turn/completed`
establish the run lifecycle. The run records the daemon version, native
thread, turn IDs and logical turn status. Collection by consumer `collect`
archives the owned thread once; a failed archive is recorded as unconfirmed.

The proxy owns only transport. The shared executor has no owned process
group, per-run memory scope or OS exit status. Explicit `--memory-max`,
`--attach` and computer-use runs are refused in daemon mode. The first-output timeout is a
notification deadline; connection loss, supervisor loss or the deadline records
`executor-lost` with an unknown turn outcome and never retries. Logical
cancellation sends `turn/interrupt` and requires a matching interrupted
terminal notification. Tool commands can outlive that notification.
Daemon updates and restarts can lose terminal notifications. A completed
turn maps to caller status 0, a failed turn to 1, and cancellation or loss to
126; event data names `status_source=codex-turn` and `native_exit_status=null`.
Status distinguishes proxy liveness from executor ownership. Live steering
is rejected; collected native threads can be followed up through ordinary
Codex resume or fork. Only a lead on the daemon with `multi_agent_v2` can
use its native thread waiting; completion watches remain available to other
leads.

### Codex service tiers

`run`, `resume`, and `fork` accept `--service-tier default|priority|ultrafast`
for Codex. These values request Standard, Fast, and Ultrafast respectively.
`fast` is an alias for `priority`.
The Codex model and account determine availability. A retained handle
carries its requested tier into follow-ups unless one is specified on the
new command. Omit the option on a fresh run to use Codex's configuration.

In T3 Code's agent-delegate provider, put
`agent-delegate: run --service-tier ultrafast` on the first line of the
task. The selected route still determines the model and reasoning effort.

`status --json` reports an explicit request as `service_tier_requested`.
For steerable and shared daemon runs, the app-server must confirm the tier
before it gets the brief. For exec runs, the tier is passed as a Codex
configuration override and Codex controls its availability.

Ordinary local Codex, Claude and Pi runs accept live input by default. `--no-steerable`
selects plain stdin; it conflicts with `--steerable`. This default applies to
`run`, `resume`, `fork`, `rerun` and automatic follow-ups. OpenCode, hosted
runs and computer-use rounds keep their own
launch paths without live input. Codex `--attach` prompts use exec.

Dispatch receipts and `status` report whether steering is enabled and currently
available, with the reason when unavailable. JSON status includes
`signals.steering` with `enabled`, `available` and nullable `reason`. Startup
failures retain the brief and terminal outcome. A disabled run can queue a
brief with `follow-up`. Pi closes input after an extension-handled prompt
without waiting for an agent run; a rejected initial prompt records a failed
terminal status even when the RPC process shuts down cleanly.

Steering delivers one message to a running run's enabled input channel. Codex uses a dedicated `codex app-server` process and
`turn/steer` with the live turn ID; Claude uses stream-json input and Pi uses
RPC input. Codex rejects steering without a live turn, including between
turns. Its thread retains the selected model, effort, cwd, sandbox and
`approvalPolicy=never` unless automatic approval review was selected; native rollout files provide session and activity
evidence, the Timeline reader supplies the last assistant message, and memory limits and
cancellation apply to the app-server process. Runs with `--no-steerable` or `--attach` use
`codex exec`. Requested context is retained separately from the executor
identity confirmed by the thread response. Startup has a 30-second budget
covering initialization, thread setup and the first turn. A failure before the
first confirmed turn records `launch-failed` and `codex-startup-failed: phase=initialize|thread|turn`;
`wait`, `follow` and `wait-any` return 126 while retaining the backend status.
A timeout names its pending phase. Either `turn/started` or the `turn/start`
response confirms the first turn; a failure after that is an ordinary exit.
Backend error categories, memory-limit outcomes and confirmed cancellation
retain their meaning and precedence. An unconfirmed app-server run
has no executor session, native session file or harness registry match.

A command ID deduplicates retries. `accepted` means the input was handed to
the backend, with a server receipt for Codex; it does not prove consumption. Codex
receipts are correlated with the request ID and the turn recorded when sent,
including replies after turn completion. Shutdown drains replies before
rejecting requests without a receipt. Matching user-item records establish
`applied`, including items observed during shutdown. Final consumption checks
refresh native recording discovery; live checks use the bounded lookup cache.
`applied` requires a matching user turn in the backend session file or a
matching Codex user-item notification. A terminal run returns `rejected`
with a reminder to use `resume`. OpenCode and computer-use rounds reject
live steering. A steer never starts another round.

### `follow-up`

```sh
agent-delegate follow-up HANDLE --brief next-step.md \
  --command-id next-step-1 --json
```

An active run retains follow-up briefs in submission order. The keeper and the
`resume` it launches are the accepting process's own executable image, named
through `/proc/<pid>/exe`, so replacing the installed executable during the
parent run still delivers, and another `agent-delegate` on `PATH` never writes
the resumed record.
`status` and completion notices report each retained follow-up outcome,
including rejection reasons. An applied outcome also retains the resumed
child's notification outcome as `notification` and, when its watch failed to
arm, the exact recovery command as `rearm`; the follow-up stays `applied`. Each pending command retains its keeper's Linux
process ID, boot ID and process start time. An exited keeper produces a retained
rejection when outcomes are observed. If it dies during dispatch, the rejection
marks delivery unverified; inspect the retained results before retrying. A
terminal pending command without a keeper identity is rejected as unavailable.
Keeper identities also reside in `follow-up-keepers.json`, so control writers
that omit the inline field cannot erase ownership. A batch with omitted inline
identities remains pending while any of its recorded keepers is live.
The Codex hook defers completion acknowledgement while launch outcomes
are pending or unreadable, and reports finalized outcomes on a later prompt
or tool call.
It records an exited keeper's rejection only once the rejection's
`follow-up` event is appended within its lock budget; until then the launch
stays accepted for another reader to reject.
After the run exits and host cleanup finishes, one
resumed child receives an ordered batch, with each brief labeled by its command
ID. A terminal run dispatches immediately,
including any pending briefs. Claude batches use stream-json input, Pi batches use RPC input and OpenCode
batches use plain-text stdin so the ordered batch fits the backend transport.

Use `--supersedes COMMAND-ID` to withdraw one queued command under the same
parent when submitting its replacement. The withdrawn command has outcome
`superseded` and names its replacement in `superseded_by`; the replacement takes
its own submission position. An unknown, dispatching or terminal target is
`rejected`. Other queued commands keep their positions and are delivered.

`accepted` means the brief is retained or dispatching. `applied` means it was
delivered to a launched resume, with `new_handle` and the ordered `command_ids`
that child received; it does not confirm the worker acted on the briefs.
Each command records its own queue, dispatch and delivery events. A retry with
the same command ID returns the retained outcome without another delivery or
supersession. Cancelling the parent still delivers queued briefs after exit and
cleanup. This command-ID queue is distinct from computer-use
`resume`/`fork --supersedes HANDLE`, which names a queued round's handle.

### `reroute`

Change the route of a live run: its effort, or its model within the run's
backend and provider.

```sh
agent-delegate reroute HANDLE --variant high
agent-delegate reroute HANDLE --model invented-model --effort high \
  --provider example --reason 'operator asked for more effort' \
  --message 'Re-check the parser with the new budget' --json
```

The route is named as `run` names it: `--variant` of the run's own profile, a
directed tuple (`--model`, `--effort`, `--provider`, `--reason`) with the same
opt-ins, or neither for the profile's default route. It is resolved or
validated through agent-routing as a dispatch's is. A prohibited tier, an
effort the backend cannot run, another backend (`--backend` may name only the
run's own), another provider and the route the run already has are refused
before the run is touched.

Route changes of one run happen one at a time: each holds the run's route
lock (`.reroute.lock`) from its request through the backend's confirmation to
the record, and is built on the route the one before it confirmed. How a
change is applied depends on the backend:

| Run | Applied | How |
| --- | --- | --- |
| Claude, stream-json input | `live` | one `apply_flag_settings` control request with the changed `model` and `effortLevel`, then `get_settings`, whose `applied` model and effort must be the route asked for |
| Pi, RPC input | `live` | `set_model` when the model changes, `set_thinking_level`, then `get_state`, each sent once the one before it is answered; the state must be the whole route asked for |
| Codex app-server | `resumed` | `turn/start` takes a model and effort only for the turns after the running one |
| Codex exec, OpenCode, Antigravity, any `--no-steerable` run | `resumed` | no live route-change channel |

A live change keeps the run's handle, process and turn and applies from its
next model request. It counts only when the state the backend reads back is
the whole route asked for: Claude may step a model down and still acknowledge
the change, and Pi clamps a thinking level the model does not offer. A
request the backend refuses is followed by the read-back alone. A switch the
backend refuses, does not answer, or answers with another route in force is
not applied, and the reroute falls back to interrupting the run, saying why
in `reason`. When the state read back is a route other than the one the run
records, the run records it as the route in force, with a `partial` change
naming the route asked for and why it was not applied.

Everything that fallback needs is established before the first command that
can change the backend: the backend session, the sandbox, an effort the
backend cannot run, and the memory pool's admission, which the continuation
takes over from the run it replaces. A reroute missing any of them is
refused with the run and its backend untouched.

A resumed change interrupts the turn and resumes the same backend session as
one new run under the whole requested route, inheriting repository, sandbox,
memory cap, Arc subject, caller, consumer and the exact completion watch
target, a manually armed one included. Its brief says the route changed and
to continue from the state on disk and in the conversation rather than start
over. `--message` or `--brief` text is added to that brief, or steered to a
live-switched run. The answer says which way the change was applied, the
route before and after, and the run doing the work; `--json` prints it as
one object with `handle`, `command_id`, `applied`, `from`, `to`, `run`, and
`reason`, `requested`, `on_behalf_of` and `message` when they apply.

Refusals name what to do instead: an ended run (`resume HANDLE --variant
VARIANT`), a hosted run, a computer-use round, a shared-daemon Codex turn and
a run with a queued follow-up. `follow-up` in turn refuses a run that is being
rerouted, or that forwards, naming the run to queue it on.

#### The handoff

A resumed change reserves the handoff in the run's `route.json` and starts
one detached `__reroute` process, which inherits the route lock, holds it
until the forward is published, and carries the reservation out:

1. It interrupts the run with its own cancel command id, and counts the run's
   end as its interrupt only when that command signalled it.
2. It launches the continuation under a label fixed by the run and the
   command (`<label>-<12 hex>`). A continuation that cannot start under the
   route asked for resumes the session under the run's own route, and the
   answer's `requested` names the route asked for.
3. It binds the continuation: the completion watch is handed over, the
   continuation's history is written, and then the old run links to it.

A launch completes when the continuation's supervisor and backend child
are both recorded. Two locks keep a conclusion from racing one. The route
lock excludes the handoff: a process that takes it knows the handoff is
gone. It does not exclude the continuation's supervisor, which starts in
its own unit and can still be starting when the handoff dies. That is the
continuation's launch fence (`.launch.lock` in its run directory): the
supervisor holds it from its last check that the run has not ended until it
has recorded the backend child it started, and a process concluding the
reservation decides under it whether the launch completed and, when it did
not, ends the run `launch-failed` before releasing it. So a supervisor
either records its child, and the reroute is forwarded to that run, or finds
the run ended and starts no backend. While a supervisor holds the fence the
reservation stays pending.

A direct backend starts with a parent-death signal and dies with its
supervisor, including before its child pid is recorded. A backend in a
memory scope may outlive its supervisor and is reached through the scope,
whose unit and control group the supervisor records before starting it;
the scope helper, from inside the scope and before it starts the backend,
records the identity of that
generation of the scope (its control group directory's device and inode, in
`scope-identity`). A process concluding such a launch ends the run
`launch-failed` only on evidence read from the cgroup tree, not from the
user manager, that no process of that generation is left, and acts on no
other: a scope stopped and started again under the same name has the same
path and another identity.

- With an identity recorded, the control group directory is opened and
  checked against it, and everything after goes through the open
  directory. A directory that is gone or has another identity means this
  launch's scope is gone. One that still holds processes is killed through
  it (`cgroup.kill`, or a signal to each process its `cgroup.procs` lists),
  then checked again. Nothing is stopped through the user manager, which
  knows the scope only by name.
- With none recorded, the helper never reached the point where it records
  it, which comes before it starts any backend, so the scope holds at most
  the helper, which dies with its supervisor or gives up within its
  five-second wait for readiness. Nothing is signalled: the control group
  at the path, whichever generation it is, must be gone or unpopulated.

A scope that cannot be emptied holds the reservation: it is neither
forwarded nor abandoned, and the work is not reported stopped. The
reservation records the continuation, the unit, its control group and what
failed (`route.reservation.held`), and the next command that concludes
reservations tries again. `status` shows the held reroute (`held_reroute`
in `status --json`), a `wait` that reaches its `--timeout` prints it on
stderr and as `held_reroute` in `--json`, a run subscription's terminal item
carries it in its `data`, `exchange --follow` adds a `held-reroute` row, and
the ACP front shows it and ends the turn `refusal`. Each names the unit,
what failed and how to empty the scope: `systemctl --user stop UNIT.scope`,
or writing `1` to its `cgroup.kill`.

The reservation outlives the command that made it. Once its handoff is gone,
the commands that read a run's forwarding conclude it: `wait`,
`events --follow`, `log --follow`, `follow`, `events --pending`, `cancel`,
`reroute`, `follow-up`, the completion watch and the ACP front. Concluding
never starts a continuation. It ends in one of two states:

- **forwarded**: a run carrying the label whose launch completed is bound as
  the continuation.
- **abandoned**: anything else. Every run carrying the label whose launch did
  not complete ends `launch-failed`, so nothing waits on it, and the
  reservation is withdrawn. The old run's `abandoned` list records the
  command, the reason, whether the reroute's own interrupt had ended the
  run, and the command that resumes the session under the route the reroute
  asked for, with the brief its continuation would have had
  (`reroute-resume-brief.md` in the run directory), for example
  `agent-delegate resume HANDLE --variant high --brief RUN_DIR/reroute-resume-brief.md`.
  For a run bound to Arc the command names the run's change (or journal
  artifact) and the `--on-behalf-of` coordinate the continuation would have
  been recorded under, for example `--arc --change CHANGE --on-behalf-of
  HARNESS:MODEL#high`.

When a run's end was the interrupt of a reroute that was then abandoned,
every terminal view of the run keeps the run's own outcome, a cancellation,
and adds the abandonment: one paragraph naming the reroute, its reason and
that command, and as JSON an `abandoned_reroute` object (`command_id`, `at`,
`reason`, `resume`, `message`). `wait` prints the paragraph on stderr and
the object in `--json`; `follow --json`'s summary, `status` (and
`route.abandoned_reroute` in `status --json`) and a run subscription's
terminal item (in its `data`) carry it; `exchange` adds an
`abandoned-reroute` row; and the ACP front shows the paragraph and ends the
turn `refusal`, the stop reason ACP offers for work the agent will not
carry further as asked, since `end_turn` would report the work done and
`cancelled` a Stop the client did not send. The raw streams stay raw:
`events --follow` shows the `forward-abandoned` event, and `log --follow`
ends with the run's own log, neither with the paragraph or the resume
command.

| The handoff ended | The reservation concludes |
| --- | --- |
| before it interrupted the run | abandoned; the run keeps its route |
| after signalling the run, before the run ended | stays pending until the run ends, then as the next row |
| after the interrupt ended the run, before a launch | abandoned; `resume` continues the session |
| during a launch, before its supervisor took the launch fence | abandoned; that run ends `launch-failed`, and its supervisor starts no backend |
| while its supervisor held the launch fence | stays pending until the child is recorded, then as the next row |
| while its supervisor held the launch fence, and the supervisor then died | abandoned; that run ends `launch-failed`, and the backend its supervisor started ends with it; a scope that cannot be emptied holds the reservation instead |
| after a launch completed | forwarded to that run |

A reservation stands while the run its reroute signalled has not ended.
`status HANDLE` shows it: `reroute reserved:` with the interrupt's stage
(`not-interrupted`, `interrupting`, `interrupted` or `overtaken`) and the
handoff `running` or `gone`; `status --json` has the same under
`route.reservation` as `stage` and `handoff`. With the handoff gone and the
run still interrupting, `agent-delegate cancel HANDLE` stops the work, and
repeating `agent-delegate reroute HANDLE --command-id ID` withdraws the
reroute and leaves the run its route. Repeating a reroute that settled
answers what it did.

A cancel of the run during a reroute is a cancel of the work. It is recorded
on the reservation, and the handoff launches no continuation after it.
Publishing the forward moves the cancel the reservation holds at that moment
onto the old run's record (`cancel`), and the handoff, or the next process
to read the forward, cancels the continuation from it, whether or not the
cancel's own command is still running. `cancel` waits for the reroute to
settle and reaches the run doing the work; one whose wait ends first says
the cancel is recorded on the reroute. A Stop from the ACP front records the
cancel on the reroute before it waits, and stays pending while the handoff
has not settled. A cancel from `dash` takes the same path as `cancel`.

#### Forwarding

A resumed reroute leaves the old handle valid. `wait`, `wait-any`, `status`,
`log`, `exchange`, `events`, `follow`, `steer` and `cancel` given it act on
the run doing the work, through every hop of a chain of reroutes, up to 64,
and say so once on stderr. `wait`, `follow`, `events --follow` and
`log --follow` already running on the old run keep going through the
interrupt and end when the work ends, with the continuation's outcome;
`follow` emits a `forwarded` item, a run subscription yields
`Item::Forwarded`, and the old run's completion watch yields only once the
continuation is watched for the same session, reporting a watch failure if
it cannot be. `events --pending` reports the old run as `forwarded`, with
`forwarded_to`.

#### The route record

Every route change is recorded in the run's `route.json`
(`agent-delegate-route-record/1`):

```json
{"schema": "agent-delegate-route-record/1",
 "changes": [{"at": "2026-01-01T00:00:00Z", "command_id": "reroute-1",
              "requester": {"harness": "claude", "session": "SESSION"},
              "from": {"profile": "implement", "backend": "codex", "provider": "example",
                       "model": "invented-model", "effort": "low", "selection_kind": "resolved"},
              "to": {"profile": "implement", "backend": "codex", "provider": "example",
                     "model": "invented-model", "effort": "high", "selection_kind": "resolved"},
              "applied": "resumed", "run": "OLD", "continued_by": "NEW",
              "on_behalf_of": "codex:invented-model#high",
              "reason": "codex has no live channel for a route change on this run"}],
 "forwarded_to": "NEW"}
```

`requester` is the caller as a dispatch records it. `applied` is `live`,
`resumed`, or `partial` for a live switch the backend did not take whose
read-back named another route than the run recorded: `to` is then that
route, now in force, and `requested` the route asked for. On a resumed
change, `requested` appears when the continuation runs another route than
the one asked for. While a handoff is under way the record holds
`reservation`: `command_id`, `since`, `label`, `interrupt` (the interrupt's
cancel command id), the requested `route`, `requester`, `reason`,
`on_behalf_of`, `trailer`, `message`, `selection` (the route arguments the
reroute was given), and `cancel` (`command_id`, `at`) once a cancel of the
work arrived. A published forward keeps that cancel as the record's
`cancel`. `abandoned` lists the reroutes withdrawn without forwarding the
run: `command_id`, `at`, `reason`, `interrupted`, `interrupt` and `resume`,
the command that continues the session. The
continuation's history is written before the old run links to it, so
`status` on either handle shows the route in force and every change (`route`
in `status --json`: `in_force`, `changes`, `forwarded_from`, `forwarded_to`,
`reservation` and `abandoned`). Events mark each step: `route-changed` on
the run the route applies to, `forward-pending` (`command_id`, `label`) when
the handoff is reserved, `forwarded` (`to`, `command_id`) once the
continuation is bound, and `forward-abandoned` (`command_id`, `reason`,
`interrupted`) when the reservation is withdrawn, leaving the old handle the
run's own.

#### Arc

On an Arc-bound run the dispatch in force ends at the change (outcome
`stopped`) and a dispatch under the new coordinate takes over, bound to the
same executor session. The `--on-behalf-of` coordinate's `model#effort` is
rewritten to the new route, or named with `--on-behalf-of` when the subject
does not carry the route's model and effort, and the brief or steer tells
the executor the `Implemented-by` coordinate its commits carry from then on.
Commits on each side of the change then match their own dispatch. Arc keeps
one coordinate per executor session within a snapshot range, so snapshot at
the change when one range would hold commits from both sides.

### `events`

`agent-delegate events --run HANDLE --follow` prints only JSON lines. Select
several runs with repeated `--run`, or select runs by exact
`--caller-session SESSION`, adding `--caller-harness HARNESS` to keep only
that harness's session; with neither, all retained runs match. Each event
uses `agent-delegate-run-event/4` and carries `schema`, `handle`, `seq`, `id`
(`HANDLE#SEQ`), UTC `ts`, CU `attempt` (1 otherwise), `kind`, `caller`, and an
object `data`. Dispatch records the route including selection kind and
`route_version`, backend, mode, parent, label, repo, caller, `t3_thread`, and
Arc change, and the consumer of record when the run has one.
`--caller-harness` and `--caller-session` on dispatch override harness
session variables; an ambiguous environment records candidates and leaves
`caller` null. A Claude caller's messaging socket is retained as `inbox`
only when the environment session matches the recorded caller session.
`t3_thread` is the T3 Code thread the run is shown in: the consumer of
record when it is a T3 thread, else the thread the dispatch ran in, from
`T3CODE_THREAD_ID`. It is recorded beside the caller, never in the
launch-parent marker, and a backend child does not inherit the variable.

The caller is the harness session that dispatched the run: the
launch-parent marker, [`evidence`](#evidence), `attach` and delivery
attribution read it. Who is told when the run ends is recorded apart, as
its consumer of record, set by `--consumer KIND:ID` on `run`, `resume`,
`fork` or `rerun` and shown by
`status` and the dispatch event as `{"kind": KIND, "id": ID}`. A run with a
consumer of record is delivered only to it, matched by kind and id both:
every completion adapter (the Codex watch and hook, `attach`, `events` and
`ack` selecting by `--caller-session`) whose harness and session are not
the consumer's skips the run, whoever its caller is, and a dispatch arms no
completion watch for it, so an id shared by two namespaces reaches one
party. An adapter selecting by `--caller-session` names its harness with
`--caller-harness`; without it, the adapter's harness is the one its own
environment names, detected as a dispatch detects its caller (from
`CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`, `PI_SESSION_ID` or
`OPENCODE_SESSION`), and an environment naming none or several selects no
run with a consumer of record. A run without one
is delivered by its caller's adapters. A consumer of record belongs to the
launch that names it: a `resume`, `fork` or `rerun` without `--consumer`,
and the resume a queued `follow-up` starts, have none, so a continuation
started from a shell is delivered to that shell's harness. The
[ACP front](#acp-front) passes the consumer `t3:THREAD`, or `acp:SESSION`
outside a T3 thread, on every launch and resume it makes, and acknowledges
consumer `t3` or `acp` when it shows the outcome.

A run whose dispatch records a caller hands its backend a prompt whose first
line is tapes' launch-parent marker naming that caller, with the brief after
it:

```text
tapes-parent: <harness>:<session-id>
```

This holds for every backend and launch shape: `run`, `resume`, `fork`,
`rerun`, follow-up batches, steerable stream input and the shared Codex
daemon's turn. A resume or fork names the session that dispatched it, and a
rerun names its own caller in place of the original's. A null caller, or one
whose harness is not `claude`, `codex`, `pi` or `opencode` or whose id is not
1 to 128 ASCII letters, digits, `-`, `_` or `.`, leaves the prompt the brief
as written. tapes reads the marker from a session's first prompt only and
ranks a recorded fork origin above it, so `tapes usage --by parent` groups a
delegated session under the session that launched it, and a resumed session
stays under its first launcher.

Lifecycle kinds are `dispatched`, `started`, `executor-identified`,
`first-output`, `stalled`, `cancel-requested`, `exited`, `cancelled`,
`launch-failed`, and `executor-lost`. The terminal kinds are `exited`,
`cancelled`, `launch-failed`, and `executor-lost`: each run has at most one,
and only non-lifecycle events may follow it. The reserved kinds `activity`,
`stall-cleared`, `needs-input`, `steer`, and `follow-up` are valid for
readers; unrecognized kinds remain readable.
`first-output` and `activity` have no guaranteed relative order; `seq` records
append order.
`steer` and `follow-up` data contain `command_id`, `requester`,
`text_digest` or `brief_digest`, `outcome`, and `detail`. A dispatched
follow-up also carries `new_handle`, and `notification` and `rearm` when the
resumed child reported them. Replacements produce a `rejected`
follow-up event for the displaced command. Events contain digests rather
than the message or brief text. Delivery outcomes come from the durable
control record even if best-effort event emission fails.
`acknowledged` records that a named consumer took a run's terminal result;
its data is `{"consumer": NAME, "through_seq": N}`. A run is pending for a
consumer when it has a terminal event and no `acknowledged` event from that
consumer whose `through_seq` reaches the terminal event's `seq`. A run without
an event log is never pending, and acknowledging it writes nothing. An
acknowledgement checks that the run is pending and appends under one hold of
the run's lifecycle lock, so of concurrent acknowledgements for one consumer
exactly one writes and claims the result. [`hook codex`](#hook-codex) is the
exception: it checks pending in its scan and appends its `codex-hook`
acknowledgement after writing its answer, under a separate hold, so two hooks
running at once for one thread can both report a result. `wait`
records consumer `collect` when it returns a terminal result, never on a
timeout, stall or refusal; a failure to record it does not change what `wait`
prints or returns.
`notified` records one stage of a run's result on its way to a caller:

```json
{"consumer":"codex-hook","stage":"transport-accepted","adapter":"codex-watch","caller":{"harness":"codex","session":"THREAD"},"detail":null,"at":"2026-01-01T00:00:00Z"}
```

`caller` is the session the stage concerns, which need not be the run's
dispatching caller, or `null` when unknown. `stage` is `released` (the
adapter decided to deliver the result), `transport-accepted` (the transport
took the wake), `context-emitted` (the result was placed in the caller's
context), `suppressed` (a wake was withheld or could not be sent) or
`collected` (a command printed the result for the consumer and acknowledged
it). No stage says that a model read or understood a result. `adapter` is
`codex-watch`, `codex-hook`, `claude-plugin`, `pi-extension`, `wait` or `acp`, and
`detail` is a reason of at most 200 characters, or `null`, and `at` is when
the adapter observed the stage. `notified` is not a lifecycle kind: it may
follow the terminal event, and recorded stages are never rewritten.
Recording a stage is best effort and never fails or delays the delivery it
describes: agent-delegate's own adapters hand their stages, once the delivery
is done, to a detached writer that holds no stdio, so no answer, queue
command or acknowledgement waits on the event log's lock or fsync. The
event's `ts` is when that writer appended it.

- The Codex completion watcher records `released`, observed when it decides
  to notify, then `transport-accepted` when `codex queue` succeeds, or
  `suppressed` with the queue or refusal error, all for consumer
  `codex-hook`, once the queue command has returned.
- `hook codex` records `context-emitted` on each run whose result it printed
  as context, after its answer is written and the result acknowledged. A
  rejected stale wake records `suppressed`, after the block, with detail
  `stale-wake` on one run: of the runs already taken, the one whose watch
  queued to the thread last, else the one that finished last. One rejected
  wake is then one stage however many runs the thread holds; a scan with no
  taken run holds no run that could have queued the wake and records
  nothing.
- `wait`, `wait-any`, `follow` and `events --pending --ack` record
  `collected` with adapter `wait` and the command as detail when they
  claim a pending result, with the session their environment names as the
  caller. A command that takes nothing records nothing, so concurrent
  commands taking one result record it once.
- Adapters outside this crate record their stages with
  [`notified`](#notified).
The supervisor records bounded `activity` from Claude stream-json stdout,
Codex rollout records, and Pi session records. Until a Codex or Pi session
file appears, the tailer looks for it with a backoff that grows to five
seconds, taking the Codex session id from the head of the run log. OpenCode
has no structured activity source. Activity data has `type` (`turn-start`, `turn-end`, `tool-call`,
`tool-result`, `message`, or `usage`), optional bounded `tool`, `summary` (at
most 200 characters), `call_id`, `tokens` (`input`, `cached_input`, `output`),
and backend `source_ts` when present. Assistant message events carry a
sanitized one-line preview in `summary`, bounded to 200 characters. Full
message text, tool arguments and output stay in backend transcripts. Usage is
coalesced to at most one event per turn.
Tool results pair with their calls by `call_id`, and a turn boundary closes
every open call. When the oldest unanswered tool call is older than the run's
stall threshold, it emits one `stalled` event with `signal:
unanswered-tool-call`, `tool`, `summary`, `since`, and `age_secs`. That call's
result, or the end of its turn, emits `stall-cleared`; results of other
parallel calls leave the stall in place. Ordinary runs are
tailed through child exit; computer-use rounds are outside this tailer.
A Codex or Pi run's tail stops where the first later run of its backend
started in the same recording. A tail pass rules out a run whose current
session key names another backend, and a run of the same backend that has no
boundary file or whose current boundary key names another recording, without
reading its files. It reads any other run's `meta.json` and boundary and
records the keys they settle. Once every run's keys are current, a pass reads
only the tailed run's own files and those of runs that started in its
recording, whatever the store holds; each other run still costs a few `stat`
calls and a `readlink`.
`exit-annotated` carries a later exit record and updates the snapshot's exit
fields. `rerouted` names the replacement on the original run, while the
replacement's `dispatched` event names `rerouted_from`; both fold into the
snapshot.

`started` records the child PID, process group, child start-time ticks and
supervisor PID. `cancel-requested` records `command_id`, `requester` (the
caller record captured from the invoking harness), and `reason`. A terminal
`cancelled` event carries the exit fields, `command_id`, and `confirmed_by`.
`executor-lost` carries the exit fields and `evidence` with the supervisor
and child PIDs and their recorded start-time ticks. Process identity comes
from `meta.json`; an event reader may recover `started` after metadata was
written.

`--after HANDLE#SEQ` excludes events through that sequence. `--cursor FILE`
loads a `{handle: seq}` map and atomically saves it after each printed line;
the two options combine by taking the later sequence for that handle. A
run-scoped follow ends after all selected runs' terminal events are printed.
Caller-scoped and unfiltered follows include newly dispatched runs and remain
open; `--until-terminal` fixes their scope to the matching runs at startup and
ends when those runs are terminal. `state.json` uses
`agent-delegate-run-state/4` and folds the ordered log. An `exit` file stores
the terminal kind; a missing terminal event is backfilled with that kind.
Older exit records without a kind backfill as `exited`. When status, reason or
end timestamp in `exit` differs from the folded terminal record, the next
reader or writer appends one `exit-annotated` event. While a run is active,
missing child PID, executor ID, first artifact and reroute target facts in
`meta.json` produce events with `"recovered": true`. After a terminal event,
the snapshot fills those missing fields from meta without appending lifecycle
events. Repeated reads add no duplicate events. Runs without a log are read as
synthesized events without writing files. Lifecycle commands use the `exit`
file as their result even if event recording fails; event emission waits up
to five seconds for the lifecycle and event locks before reporting once in
the run log. `events` reports malformed or unreadable event logs as errors.

`--pending --consumer NAME` prints, as JSON lines, the terminal event of each
selected run pending for that consumer, and exits. With `--ack` each printed
run is then acknowledged, so repeated calls print each terminal event once.
`--pending` does not combine with `--follow`, `--after` or `--cursor`.

With `--json`, which requires `--run`, `--pending` prints one
`agent-delegate-pending/1` line per named run instead, so a caller never
infers a state from empty output:

```json
{"schema":"agent-delegate-pending/1","run":"HANDLE","consumer":"NAME","state":"pending","terminal":{"kind":"exited","seq":4,"...":"..."}}
{"schema":"agent-delegate-pending/1","run":"HANDLE","consumer":"NAME","state":"acknowledged","acknowledged":{"seq":5,"ts":"2026-01-01T00:00:00Z"}}
```

`state` is `pending` (with the `terminal` event), `acknowledged` (with the
`seq` and `ts` of the consumer's `acknowledged` event), `forwarded` (with
`forwarded_to`, the run a reroute continued the work in), `no-terminal` or
`no-log`. With `--ack` the line reports the state the acknowledgement left.
An unreadable event log exits 1 rather than reporting a state.

### `ack`

Acknowledge finished runs for a consumer:

```sh
agent-delegate ack --consumer dashboard --caller-session SESSION --json
```

Select runs with repeated `--run HANDLE` or with `--caller-session SESSION`
(and `--caller-harness HARNESS`, as for `events`).
Every selected run pending for the consumer gains one `acknowledged` event
through its terminal `seq`; a run that is not pending is left unchanged.
`--json` prints the acknowledged handles as an array, and the plain output is
one `acknowledged: HANDLE` line each. Event log errors are reported.

### `notified`

Record one delivery stage for an adapter outside this crate, such as the
Claude plugin or the pi extension:

```sh
agent-delegate notified --run HANDLE --consumer NAME --stage STAGE --adapter ADAPTER \
  [--caller-harness HARNESS --caller-session SESSION] [--detail TEXT]
```

It appends one [`notified`](#events) event and prints it as a JSON line.
`--stage` and `--adapter` take the vocabulary the event defines; an unknown
value refuses with status 2 and records nothing. The caller defaults to the
run's recorded caller, and `--detail` keeps at most 200 characters. A run
without an event log refuses with status 1.

### `delivery`

Report recorded delivery stages and the lead provider requests that
delegated delivery cost each caller:

```sh
agent-delegate delivery [--caller-session SESSION] [--since DURATION] [--json]
```

For each caller, and each run within it, the report lists the stages and
when each was observed; `--json` prints one `agent-delegate-delivery/1`
document. `--caller-session` keeps the stages concerning that session.
A log that cannot be read, or whose presence cannot be established, is listed
in `unreadable`; a log established absent is omitted.
`--since` shows the stages observed within the duration and the wake turns
of every submission group with a submission accepted within it, and lists
only the runs and callers with a stage shown. A group straddling the cutoff
keeps all its turns, those of its earlier submissions included, and a group
of several runs' submissions still owns none of them. Turns are matched to
submissions over every recorded stage, so a cutoff never changes which run
owns a turn. It only reads: it
never repairs, backfills or acknowledges a run.

Requests are counted, not turns. For a Codex caller, each
`transport-accepted` wake claims a turn of the caller's rollout whose
`turn_attribution.turn_trigger` is `queue`, that started after the wake's
`released` stage, and that is not another sender's queued message: a turn
recording user messages, none of which is the wake line. A wake's queue
submission runs from its `released` to its `transport-accepted`. Taken in
release order, wakes whose submissions overlap form one group, which claims
that many of the first unclaimed such turns. A group of one run's wakes owns
its turns. A group of several runs' wakes cannot: a later release may queue
first, and the rollout carries no identity tying a turn to the queue item
`codex queue` reported. Its turns count toward the caller with `run` null
and `ambiguous_among` naming the runs, and each of those runs reads
`ambiguous`. A turn's requests are the distinct response ids of
its `token_usage_record`s, a remote compaction's included; the `token_count`
events mirroring them add none. A rollout without usage records counts
instead each `token_count` that moved the cumulative total, which a
compaction never does, and `request_basis` (`usage-records` or
`token-count-advances`) names which basis a caller was counted on. A turn's
outcome is `context-emitted` or `suppressed` when `hook codex` recorded that
stage between the turn's start and the next turn's, else `nothing`.
`requests` sums the wake turns and `carrying_nothing_new` the subset whose
outcome is not `context-emitted`. A stale wake the hook blocked counts zero
while the thread is below Codex's compaction threshold; a wake turn that
opens above it compacts before the hook runs, and that compaction is
counted.

The thread's rollouts are found through the native Codex store: the one it
resolves, which is the newest, and every earlier rollout of the thread beside
it, since a resumed thread continues in a newer file. They are read from the
end of the newest back, 16 MiB in all, and a turn or response repeated in a
later rollout is read once. When earlier history is left unread, by that
bound, an unreadable or compressed (`.jsonl.zst`) rollout, or a directory
the search could not read, a
wake released before the first record read has its run's requests not
attributed with reason `outside-recording-window`, since its turn may lie in
that history. A wake with no matching turn yet reads `wake-turn-not-found`. A whole caller reads as not attributed, never as
zero, when its rollout is missing (`recording-missing`) or unreadable
(`recording-unreadable`), when it is a Claude caller, since no stage names
the transcript turn its admitted prompt opened
(`turn-correlation-unrecorded`), for another harness
(`harness-unsupported`), and for stages naming no caller
(`caller-unknown`).

### `hook codex`

Codex `UserPromptSubmit` and `PostToolUse` hook: attach finished runs to the
thread as context.

```sh
agent-delegate hook codex < payload.json
```

It reads the Codex hook payload from stdin and uses its `session_id` as the
thread. Its `hook_event_name` decides when results arrive. A
`UserPromptSubmit` attaches them when the thread's next prompt is submitted,
typed or the watcher's queued wake. A `PostToolUse` carries them into a busy
turn after the tool call Codex just ran; Codex records the context as a
separate developer message while it completes the tool call, before the
next model request, so the result costs no request of its own and the wake
queued for it is later rejected as stale. A payload
naming any other event, or none, is answered as a `UserPromptSubmit`.

A prompt scans every run in the store. A tool call, which runs the hook far
more often, reads only the runs the [caller index](#run-store) lists for the
thread, so its cost follows the thread's runs, not the store's, and with
nothing to carry it makes no backend call. A run the
index does not list, such as one whose dispatch wrote no entry, waits
for the thread's next prompt, which delivers it if it has finished and
indexes it for later tool calls otherwise.

It selects runs whose caller session is that thread and that are
pending for both consumer `codex-hook` and `collect`, so a run already
collected with `wait` is not reported. For each, oldest terminal `ts` first, it
emits one JSON object with `hookSpecificOutput.hookEventName` set to the
event it answers and `hookSpecificOutput.additionalContext` containing a
block naming the handle, terminal kind, status, the first 300 characters of
the reason, the last assistant message from Timeline or its typed absence, and the
`wait` command that collects the full result. Follow-up notices use the same
2000-byte bound as watcher notifications. Each run block fits within 6000 UTF-8
bytes, marks elided context and retains its full-result collection command.
After writing the object, it acknowledges those runs for `codex-hook` and
then records `context-emitted` on each.
Its waits on run locks are bounded so the hook stays inside Codex's
five-second timeout; reading and parsing the runs it scans is not, and a
`PostToolUse` scans every run indexed for its thread, finished ones
included. Its scan waits at most 1.5 seconds in all for run locks another
process holds, such as a stage writer syncing to disk, and reads a run still
locked then as unreadable for this invocation: it is neither reported nor
rejected and stays pending. The same 1.5 seconds bound reconciling the
runs' follow-up launches: a launch whose keeper ended is rejected only once
its `follow-up` event is appended within them, and one that is not stays
accepted, leaving its run deferred for `status`, `wait`, the keeper or a
later invocation to settle. Its acknowledgements wait at most one second in
all; a run whose acknowledgement is not appended by then stays pending and
is reported again by the next invocation.
The included run blocks together fit within 8000 UTF-8 bytes; an
`N more finished runs` line names the command that lists any
remainder. That keeps the context inside Codex's default 2500-token hook
context limit, which Codex enforces on both events by saving larger context
to a file and keeping a preview. Unprinted runs stay pending for the next
invocation, a prompt or a tool call. With nothing pending, and no stale wake
to reject, it writes nothing to stdout. A `PostToolUse` never writes a
`decision` and never blocks the tool call. It
always exits 0: malformed stdin, a missing `session_id`, or an unreadable store
prints nothing on stdout and one diagnostic line on stderr.

A payload whose `hook_event_name` is `UserPromptSubmit` and whose entire
`prompt` is the thread's wake line is a bare wake. When a complete, readable
scan of the store shows that nothing is owed to the thread, the hook writes

```json
{"decision":"block","reason":"[agent-delegate] no delegated result is owed to this thread"}
```

and Codex consumes the wake before normal sampling. Nothing is owed when the
store holds runs of the thread and each of them either was reported or
collected with no automatic follow-up launch still dispatching or in flight,
or has neither an exit record nor a terminal event, and when no run without
metadata has an exit record or an event log. A watcher on one of the thread's
runs queued the wake, so a store holding none of them is not the history it
came from. The rejection carries no context and acknowledges nothing; after the
block it records a [`suppressed`](#events) stage on the taken run the wake
most plausibly came from.

A wake decorated with follow-up outcomes, a prompt that quotes, embeds, trims
or extends the line, another thread's line and a payload missing either field
are never rejected, and neither is a wake whose scan meets an unreadable or
still-locked log, a deferred launch, unreadable launch outcomes, or an exit record whose
terminal event is not visible; those prompts get the output described above.

### `wait-any`

Collect whichever selected run finishes next:

```sh
agent-delegate wait-any --caller-session SESSION --timeout 3600 --json
```

Select runs with repeated `--run HANDLE` or with `--caller-session SESSION`; a
caller-scoped wait includes runs dispatched while it waits. It blocks on the
same file-change monitor `events --follow` uses until at least one selected run
is pending for `--consumer` (default `collect`), then acknowledges the one
whose terminal event has the earliest `ts` and prints its handle, or with
`--json` the object `wait --json` prints. Terminal kind `exited` returns the
child's status; every other terminal kind, including `cancelled`,
`executor-lost` and `launch-failed`, returns `126`. Legacy exit records without
a kind use `exited`. JSON `status` preserves the child's status.
When `--timeout` expires first it exits `124` and prints nothing, or
`{"outcome":"timeout"}` with `--json`. Runs already collected by `wait` or an
earlier `wait-any` are not returned again.

### `pickup`

Recovery classifies retained terminal outcomes before new launches, including
quota stops. Unreadable retained state refuses recovery. A dry run preserves
prior generated reread references when verified facts cannot be read.

Pick up a session's work from its recordings when that session cannot itself
be resumed.

#### Pick up a session

Use `pickup` for a long session, or one with relatives, executors or
delegated runs. Use `tapes brief` for a short cold session, and resume in
place while the session is warm. One command does the rest:

```sh
agent-delegate pickup --latest --here --harness codex --backend <scout backend> --reconcile
```

The scout backend is whatever the caller's routing instructions name for
scouts; `agent-routing resolve explore --backend <b>` shows what each backend
resolves to.

pickup then prints a `next:` block with absolute paths, and the lead works
through it:

1. Every `operator-direction`, `side-effect`, `debt` and `question` fact, and
   every `claim` of completion, approval or exposure, is reread at its
   reference with `tapes locate --text-bytes` before it enters the account.
   The block prints that command, shell-quoted, for each kind with its
   count, over `pickup/reread/<kind>.jsonl`: one `{"ref","lane"}` object per
   line, split into `<kind>-<n>.jsonl` files of at most 10,000 refs so each
   stays under locate's limit. Claims have a file of their own, so the lead
   can reread only the claims of completion, approval or exposure it relies
   on.
2. Other kinds are reread when contradicted or cited.
3. Join the facts with current state: `arc catchup` and `arc resume`, plus
   `pickup/reconcile.verified.jsonl` when present.
4. Write the account or handoff.

pickup does not resume implementation, approve, close a topic or discharge
review debt. Exit 2 marks a partial result. `pickup/coverage.json` says which
lanes failed and why, `pickup/facts.unresolved.jsonl` holds facts whose ref did
not resolve, and a rerun on the same bundle launches only what is missing.

#### Selection, bundle and mechanics

```sh
agent-delegate pickup [SESSION | --latest] [--exclude S]... [--harness H] \
    [--here | --project PATH | --global] [--bundle DIR] --backend B [--lanes N] \
    [--lane-bytes N] [--arc [--change C | --journal F]] \
    [--reconcile [--max-commits N]] [--dry-run]
```

`SESSION` is an id, a unique prefix or `self`. Without it, `--latest` and
tapes' selectors choose the session. `--exclude` repeats, and
`--exclude self` passes over the caller's own session. Unless a named
session comes with `--bundle`, pickup first resolves the selection with one
bounded read, `tapes show <selectors> --tail 1 --json`. It prints
`pickup: <harness> session <id> (<how>)` on stderr and forwards tapes' notes.
When tapes refuses an ambiguous or absent session, pickup fails with tapes'
stderr. A `SESSION` together with `--latest` is refused. The resolved id and
harness are what `tapes workset` freezes.

`--bundle` defaults to
`${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/pickup/<harness>-<session>`,
so picking up the same session again reuses its bundle and resumes the
pickup. pickup prints the bundle path on stderr. A default that would fall
inside a Git repository is refused; pass `--bundle` instead.

`tapes workset` freezes the session and its direct relatives into
`DIR/workset.json` (`tapes-workset/1`) and one lane file per lane under
`DIR/lanes/`. It runs only when `DIR/workset.json` is missing, with
`--lane-bytes` passed through; an existing workset is reused, so a pickup never
re-freezes its bundle. A workset of any other schema is refused. tapes is the
executable named by `AGENT_DELEGATE_TAPES`, else `tapes` on `PATH`; a missing
executable or a failed `tapes workset` is an error carrying tapes' stderr.

For each lane, pickup writes a read-only scout brief,
`DIR/pickup/briefs/<lane>.md`: the lane file is the only file it reads,
`DIR/pickup/facts/<lane>.jsonl` the only file it writes, and it runs no git,
network, journal or Arc command and delegates nothing. `DIR/pickup/plan.json`
(`pickup-plan/1`) records the session, the workset's root and schema, and for
each lane its id, source key, assigned
turn range, lane file, brief, output and route profile `explore`.

`--dry-run` stops there and launches nothing; `--backend` is required
otherwise. `--backend opencode` is refused before any work: no routing profile
serves it, and `run` refuses `--sandbox` for it, so a scout could not be held
to its read-only brief.

Without it, pickup runs every lane whose output does not validate as covered,
so a rerun on the same bundle launches only the lanes still missing.
`DIR/pickup/run-state.json` (`pickup-run-state/1`) records each lane's
attempts, handles, failures, a durable `launching` intent and the last
`collected` handle. Each intent names a unique attempt label, bundle and
backend before dispatch. Recovery binds only one exact retained run; missing,
ambiguous or conflicting receipts refuse another launch. Recovery collects every uncollected retained outcome before
admitting new work, even when its output validates or its run has ended.
A live run holds a slot; a terminal usage-limit refusal stops launching.
Unreadable retained state refuses recovery. A
lane skipped as covered keeps the runs behind its facts. A pickup holds
`DIR/pickup.lock` throughout and refuses a bundle another pickup is using. A
bundle whose `workset.json` froze another session, or the same id under
another harness, is refused before any work, naming both. At most
`--lanes` (default 16, at least 1) run at once, so a pickup with 16 lanes or
fewer dispatches them all together. Each lane asks for `--memory-max 1G`,
where scout lanes usually peak below half a GiB. A lane that does not fit the
host's caps or memory budget keeps its handle queued and counts toward the
lane window until collection; progress reports its queue reason. An immediate
memory refusal waits for a running lane instead of failing. Each lane is an `agent-delegate
run --profile explore` on `--backend` with `--sandbox read-only`, or
`workspace-write` on Codex, whose read-only OS sandbox would block the lane's
one write: a Codex scout's OS sandbox confines its writes to the bundle. Each
run gets the lane's brief, a unique attempt label beginning `pickup-<lane>` and the bundle as its working directory, so
it gets the routing, memory scope, events and Arc ceremonies of any run;
`--arc` and its subject pass through, and are refused when the bundle is not
inside a Git repository. Finished lanes are collected as `wait-any` does,
under a consumer of this pickup's own (`pickup-<pid>-<time>`), so an
interrupted pickup's leftover collector cannot take its events, and free
slots refill from the lanes still waiting. A lane that fails or leaves invalid coverage runs once more as a
fresh run, never a resume; a second failure leaves it failed. The first
usage-limit refusal stops launching: running lanes are still collected,
nothing is retried and no other backend or model is tried.

Every valid fact of a covered lane is then checked with `tapes locate
--workset DIR --refs FILE --json`: its own `ref`, against its lane, and each
`supersedes` ref, against any lane. All of them are written to
`DIR/pickup/refs.jsonl` and sent in batches of 10,000, well under locate's
limit of 100,000 references, then merged back by line. A covered lane with
more than half its facts unresolved runs once more, fresh, within the attempt
limit, with the reason recorded. Results land in `DIR/pickup/`:

- `facts.verified.jsonl`: facts whose every ref resolved, each with a
  `locate` object carrying the resolved turn's kind, lane and timestamp.
  `native_id` and `subject` are the scout's transcription, unchecked; joins
  to machine facts are what the reconciliation lane verifies.
- `facts.unresolved.jsonl`: invalid fact lines (lane, line, reason) and facts
  with a ref that did not resolve (lane, fact, and a reason naming locate's
  outcome, or `supersedes <ref>: <outcome>`).
- `contradictions.jsonl` (`pickup-contradiction/1`): each pair of verified
  facts where one's `supersedes` names a ref the other cites, and each
  `correction` fact, with the refs and lanes involved.
- `coverage.json` (`pickup-run/1`): each lane's state (`covered`, `failed`,
  `not-run`), attempts, run handles, each failed attempt's reason, coverage
  record, `count_mismatch` (`claimed` and `counted`, or null: the scout
  miscounted its own lines, which changes nothing, since pickup keeps the
  counted lines) and counts of
  valid, invalid, verified and unresolved facts; the workset's root, sources,
  `stale` and `problems` (sources locate reports changed or unreadable, or
  that a cited reference found changed); whether the run is complete, and its
  stop reason.

`--reconcile` collects machine facts after the workset is frozen and before
any lane launches, with or without `--dry-run`, into
`DIR/pickup/machine-facts.jsonl`, and then runs the reconciliation lane
described below. It stays off by default. The
root session's span runs from `started_at` to `last_activity_at` in
`tapes brief <root> --json`; without an end the collection time stands in and
an absence records it. Each source's `session.directory` from `tapes brief`
(a child briefed with `--harness` set to its recorded harness) names a
repository (`git rev-parse --show-toplevel`), deduplicated. A sub-agent
source, `<root>::<agent>`, ran in the root's process; tapes cannot brief it by
id, so it is recorded as an absence and the root's directory stands. Each line
is a `pickup-machine-fact/1` object with `schema`, `kind`, `id` (the native
identifier), `repository`, `observed_by` (`command` and its output `schema`)
and a small `data` object:

- `arc-change`: a change open now or with recorded activity in the span
  (opened, patchsets, verdicts, verification, changelog, integration), from
  `arc list --json` and `arc show <id> --json`; `id` is the change id, `data`
  its state, status, slug, title, branch, integrated revision and last
  activity.
- `arc-debt`: an owed review, from `arc query --debt --json` and
  `arc show --json`; `id` is the debt event id, `data` its change, kind,
  reason and declaration time.
- `journal-artifact`: an artifact whose own `note` (filing) or `consumed`
  event in `arc journal events` falls in the span, so one filed before the
  session, consumed in it and archived after it counts; `id` is the filename,
  `data` its kind, topic, state, consuming changes (from
  `arc journal filed --json` where it lists the artifact), `filed_at`,
  `consumed_at`, `outcome`, `filed_in_span` and `consumed_in_span`.
- `git-commit`: a commit on `HEAD` authored or committed in the span (the
  walk examines at most 20,000 commits and records reaching that bound), and
  each commit a collected change names: its patchset heads and its
  integrated range. `id` is the sha; `data` holds the subject, author and
  committer times, trailers, `selected_by` (`committer-date`, `author-date`,
  `patchset-head`, `integrated-range`) and `named_by`, the naming changes. A
  named commit git cannot read is an absence. At most `--max-commits`
  (default 500) per repository across every rule.
- `absence`: a source that could not be read or does not exist (a session
  tapes cannot brief, a missing directory, no repository, no Arc ledger, no
  journal, a failed command) or the commit cap reached, with the command and
  its stderr, bounded. An absence is never an error.

Every command is read-only (`tapes brief`, `arc doctor`, `arc list`,
`arc show`, `arc query`, `arc journal filed`, `arc journal events`,
`git rev-parse`, `git log`),
runs in the repository, is killed after 60 seconds and has its output capped.

Once the scout lanes are collected and verified, `--reconcile` launches one
more lane, `reconcile`, through the same dispatch path, profile, per-backend
sandbox and `--arc` pass-through as the scouts. Its brief,
`DIR/pickup/briefs/reconcile.md`, is written by the dry run too. The lane
reads only compact copies of `facts.verified.jsonl` and `machine-facts.jsonl`,
`DIR/pickup/reconcile-input/facts.jsonl` (each fact's `ref`, `kind`, `text`,
`subject` and `native_id`) and `DIR/pickup/reconcile-input/machine.jsonl`
(each non-absence machine fact's `id`, `kind` and `data`), and writes only
`DIR/pickup/reconcile.jsonl`. Each line is a `pickup-join/1` object:

- `relation`: `confirms` (the machine fact shows the claim true),
  `contradicts` (false or stale), `supersedes` (the machine fact is a later
  state of what the fact describes) or `unmatched` (one side has no
  counterpart).
- `fact_ref`, a `ref` copied from a verified fact, and `machine_id`, an `id`
  copied from a machine fact. `confirms`, `contradicts` and `supersedes` name
  both; `unmatched` names exactly one.
- `note`, at most 300 characters.

The last line is `{"schema":"pickup-join-end/1","joins":N}`.

The verb validates every join mechanically, with no model judging another's
output. `fact_ref` must name a verified fact, and `machine_id` must equal the
`id` of a machine fact that is not an `absence`. For a `git-commit`, a hex
prefix of at least 7 characters that matches exactly one commit is accepted
and written out as the full id; an ambiguous prefix is rejected. The relation
must be known and its fields must agree. Valid joins, with the machine
fact's kind, go to `reconcile.verified.jsonl`. Invalid ones go to
`reconcile.unresolved.jsonl` with their line and reason.

A missing or malformed end record fails the lane, and it is retried once as a
fresh run. A `joins` count that differs from the lines written is recorded,
not failed. `coverage.json` gains a `reconcile` record: its state
(`covered`, `failed` or `skipped`), skip reason, attempts, handles, failures,
verified joins counted by relation, the unresolved count, any count
mismatch, `inputs`, the SHA-256 of the compact inputs the run that wrote the
joins read, and `joins_current`. The lane is skipped, with the reason recorded and the exit status
unaffected, in four cases: after a usage-limit stop, on a stale workset, when
there are no verified facts and no machine facts other than absences, and
when the two inputs together exceed 256 KiB. A failed reconciliation lane
makes the result partial. `run-state.json` records the inputs each
reconcile run read and which run wrote `reconcile.jsonl`. A rerun keeps the
joins only when that run read the current inputs and its output still
validates; changed inputs relaunch the lane, within the retry and quota
rules. A reconcile run an earlier pickup left live is collected when it read
the current inputs, and otherwise cancelled and waited out before anything
else writes its output. When the inputs changed and the lane is skipped or
fails, its old output and joins are removed, and any pickup, with or without
`--reconcile`, removes joins whose inputs no longer match, so no join outlives
the evidence it was read from. The size of the inputs is checked before
either is loaded.

pickup prints one summary line, after a line counting the machine facts under
`--reconcile`, where the summary also ends with the reconciliation lane's
outcome. It exits 0 when every lane is covered and every source is intact, 2
on a partial result (a lane not covered, a quota stop, a failed reconciliation
lane, a failed `tapes locate`, or a stale workset or changed or unreadable
source, which needs a new workset), and 1 on an error before any launch. A `next:`
block follows, launch or dry run. It names `facts.verified.jsonl`, one
`tapes locate --workset DIR --refs FILE --text-bytes N --json` command per
reread file with each kind's count and every path shell-quoted,
`reconcile.verified.jsonl` when current joins exist or that none are, and
`arc catchup`. Progress goes to stderr: one line as each lane launches and
finishes (lane, attempt, outcome, fact count, elapsed time) and as
verification and the reconciliation lane start and finish.

A lane output is JSON lines. Each fact is `pickup-fact/1`: `schema`, `lane`,
`kind`, `ref`, `text` of at most 400 characters and `status` (`observed` for a
tool result, `claimed` for an operator or assistant statement), with optional
`subject`, `supersedes` (refs), `native_id` and `ts`. The kinds are
`operator-direction`, `decision`, `claim`, `verification`, `debt`, `write`,
`side-effect`, `correction`, `next-action` and `question`. A `ref` is a
`<key>#<ordinal>` reference copied from the lane section. The last line is a
`pickup-coverage/1` record: `schema`, `lane`, `assigned` and `read` (each
`first` and `last` refs), `omissions`, `failures`, `truncated`, `unresolved`
refs and `facts`, the count. Validation is syntactic: a ref has the
`<key>#<ordinal>` shape and the lane's source key, the lane id and assigned
range match, and `read` is a range inside the assigned one. A `facts` count that differs from the valid fact lines leaves the
lane covered: the lines are trusted and the run record keeps the mismatch.
Invalid fact lines are reported by line number. Facts with no coverage record, or a missing output,
make a failed lane; a coverage record with no facts is full coverage. Lane
outputs, like every file pickup reads back from a bundle, are opened without
waiting on a FIFO or following a symbolic link, must be regular files, and
are read up to a cap: 16 MiB for a lane output, 256 KiB for the reconcile
output and inputs. A refused output fails its lane with the reason.

### `run`

Start a new bounded task and return a handle immediately:

```sh
agent-delegate run --profile implement --backend codex \
  --repo ./project --sandbox workspace-write --brief ./brief.md \
  --arc --change change-123 --on-behalf-of lead
```

Default runs use unfenced user access: Claude runs use `bypassPermissions`, Pi runs keep their
default tools, and Codex runs default to `danger-full-access`. Read-only on Claude and Pi is an
instruction the run carries. A Claude or Pi run on any profile
other than `implement`, `execute`, and `computer-use` carries the read-only
instruction: change no repository or configuration file, while journal entries
(`arc journal ...`), the run's own scratch directory, its report and the output
of builds and tests stay writable. Claude appends it to its system prompt and Pi
receives it through `--append-system-prompt`. The write-shaped profiles omit it
and therefore require an explicit repository:

```sh
agent-delegate run --profile implement --backend claude \
  --repo ./project --brief ./brief.md
```

`--sandbox approve-for-me` is a Codex-only opt-in: exec uses
`--approve-for-me`, and steerable runs use `workspace-write`,
`approval_policy="on-request"` and `approvals_reviewer="auto_review"` with
matching thread settings.
Approval requests go to Codex's automatic action reviewer; this does not
supply independent code review. Same-backend resumes, forks and reruns retain
the selection. A reroute to another backend requires an explicit sandbox
choice because the approval reviewer cannot be preserved there. Full access
is the default. Account and managed-policy availability is controlled by Codex.

`--sandbox` overrides the profile's shape. On Claude and Pi, `read-only` adds
the instruction and `workspace-write` omits it; on Codex the flag selects the
OS sandbox, which no profile chooses.

`--arc` is opt-in on `run`, `resume`, and `fork`; `--change`, `--journal`
and `--on-behalf-of` are accepted only with it. `--change` and `--journal`
name the run's Arc subject, and a dispatch names at most one. `--journal FILE`
names a journal artifact: a filename in this project's journal, or
`<journal-dir>::<file>` for another project's.

An Arc-enabled run records `arc run dispatch` when it starts. Once both the
dispatch and the backend session are known, it records which session executed
the run:

```sh
arc run bind DISPATCH --executor-harness BACKEND --executor-session SESSION --handle HANDLE [--forked-from SESSION]
```

The Arc dispatch and its retained event ID precede backend startup on
`run`, `resume`, `fork`, `rerun` and automatic follow-ups, including queued
launches. This establishes the assignment boundary before a fresh backend
can record consumption. A failed dispatch warns and the backend still launches.

The bind runs when the run's `executor-identified` event is recorded, or right
after startup when the session ID was known first, and at most once per run.
A fork passes `--forked-from` with the recorded origin backend session in the
same harness, whose history the executor started as a copy of. An unknown
origin omits the field; usage still carries the `forked` flag. Repeating
identical binding values records nothing; different values refuse. Binding
waits for enclosing metadata and cancellation locks to be released, including
when the executor is identified only at exit. Each run has one best-effort
bind attempt.
A follow-up of an Arc-enabled stored handle is its own dispatch with its own
bind: `resume`, `fork`, an automatic `follow-up` and `rerun` each record one,
inheriting the parent's subject and `--on-behalf-of` unless `--arc` names
their own. Every Arc call is best effort. An `arc` that is missing, or that
refuses `--journal` or `run bind`, prints a warning and never fails the run or
changes its invocation. A failed bind is also kept in `meta.json` as
`bind_failure` as a fixed reason category, since the background supervisor
that often identifies the session has no visible stderr; a `status`, `wait`
or `cancel` of the run prints that category while the run stays unbound.

The supervisor records `arc run end` right after it writes the run's exit
record, on every path that writes one, so no observer is needed. An observer
that finds an exit with no recorded end records it too; the durable claim
keeps concurrent callers to one attempt. A bind or an end counts as done
(`bound_session`, `end_recorded`) only once `arc` succeeded. A failed attempt
releases its claim, so the next observer attempts it again.

Arc ceremonies run in the run's recorded repository while it exists. Dispatch
also records the repository's main checkout, the worktree that owns the git
common directory, as `main_checkout`; once the recorded repository is gone,
as after `arc integrate` removes a change's worktree, `arc` runs there, where
the ledger shared by every worktree of the repository is still reachable.
Runs recorded without it fall back to the recorded repository alone.
Arc diagnostics and terminal notes omit raw command/reader errors and private
locators. Failure categories include `arc-command-unavailable`,
`arc-command-failed`, `arc-bind-claim-failed` and `arc-bind-result-unrecorded`.
Terminal notes retain fixed outcome reasons or the numeric exit status.

For independent review, pass `--author '<model>#<effort>'` to `run` with
`--profile review` or a review variant. Unrouted, the author is recorded and
no independence is assessed ([Routing](#routing)). The resolver checks family exclusion
and the reviewer tier against that author and refuses before launch when
independence cannot be established. Without `--author`, review dispatch still
works and records `review.independence: "unverified"`.

`resume` and `fork` accept `--author` for raw review sessions and retained
review handles. `follow-up HANDLE --author '<model>#<effort>'` checks the author
before queuing and passes it to the eventual resume for another check at
launch. Retained handles keep their model, effort, provider and backend; an
author check that would select a different tuple refuses and requires a fresh
run. Queued commands combined into one brief must name the same author;
`--supersedes` can replace a pending command. A follow-up without `--author`
retains its recorded review result. The supplied author and full resolver
`review` result are stored with the route in `meta.json`; `status` shows the
author and independence, and `status --json` includes them under `signals`.

`--author` is restricted to resolved review profiles. It cannot accompany an
operator-directed tuple, whose independence needs a separate check. `--reason`
belongs to a complete directed tuple; it does not establish review independence.

A caller that already knows which model to use names it instead of resolving
one. `--profile` and `--backend` still supply the execution shape, permissions
and lifecycle. Routed, `--model`, `--effort`, `--provider` and `--reason` are
added together as one all-or-none group; unrouted, any of them go to the
backend as given ([Routing](#routing)):

```sh
agent-delegate run --profile implement --backend codex \
  --sandbox read-only --repo ./project --brief ./brief.md \
  --model gpt-6-astra --effort medium --provider openai-codex \
  --reason "operator directed" --allow-experimental
```

Resolution is skipped, validation is not: `agent-routing` still refuses a
prohibited tier, an unknown model or effort, an unsupported provider/backend
pair, a model role the profile excludes, unknown pool membership, and a
selection it classifies as experimental without an opt-in. Two opt-ins admit
a tier routing does not seat, and they are exclusive: `--allow-experimental`
runs it as an experiment, and `--operator-named` says the operator named this
exact tuple. Neither waives a ban or pool support. A stability refusal names
only the opt-ins the refused command accepts. `--variant` and a
variant-qualified `--profile` are refused alongside a named model, because
both name the model a second way. The run record carries the
`selection_kind` validation reported (`operator-escalation` for a stable
upgrade the profile or its escalation sources seat, which launches without
`--allow-experimental`; `operator-directed` otherwise) with its `direction`
and `baseline`, the base profile, canonical and backend model, effort,
provider, backend, reason, and the routing version it was validated against, so a route no profile produces reads as a deliberate
choice rather than drift. An operator-named selection also records
`operator_named: true`, and the launch record prints `operator_named: true`;
`stability` stays routing's classification of the tier. Resume and fork keep that tuple and validate it
again before each launch, so a fence that moved refuses the follow-up instead
of inheriting an old approval or resolving a different model. The
revalidation repeats the recorded opt-in: `--operator-named` for an
operator-named route, `--allow-experimental` for another one routing does not
seat.

It prints the handle, validated route, log and retained-brief paths, child PID,
program, and exact argument vector. An Arc-enabled run also prints its dispatch
event when Arc returns one. The brief is copied into the run directory before
the child is detached. A computer-use run also prints its round budget and
handle-specific cancellation command.

`--receipt FILE` on `run`, `resume` and `fork` writes one JSON object, so a
program that starts them reads that instead of their printed lines. A local
run is required: `--hosted` refuses it. A launched run writes, once it is
live and before the dispatch lines print:

```json
{"schema":"agent-delegate-launch-receipt/1","outcome":"launched","handle":"HANDLE","route":{"...":"..."},"arc_dispatch_event":null,"warnings":[]}
```

`route` is the route the run recorded and `arc_dispatch_event` the Arc
dispatch event's ID, or `null`. Once the backend has started the receipt is
`launched` whatever fails afterwards, and `warnings` lists those failures,
such as metadata that could not be updated. A receipt that cannot be written
then fails the command, which names the started run on stderr and writes no
refusal; a program that started it finds the run by its label. A command
that starts no run writes
`"outcome":"refused"` with `kind`, `message` (the error it printed) and
`refusal`:

- `routing`: `agent-routing` refused the route; `refusal` is routing's own
  `agent-routing-refusal/1` object.
- `memory-admission`: [memory admission](#memory-limits) refused the run.
- `invalid-arguments`: the command line did not parse.
- `launch-failed`: anything else.

`refusal` is `null` for every kind but `routing`. The file is replaced
atomically, so a reader finds no receipt or a whole one.

### `resume`

Continue a retained session with a new brief:

```sh
agent-delegate resume implement-20260828T120000Z-01ab \
  --brief ./follow-up.md
```

It prints the same launch record as `run`, with `mode` retained as `resume` in
`meta.json`. A stored handle supplies its original backend, route, repository,
and isolation; a directed selection keeps its recorded tuple and is validated
again before the new launch. `--allow-experimental` and `--allow-cross-pool`
reach routing policy only beside a complete tuple that reselects the route, and
a stored-handle follow-up refuses either one without it. `--operator-named`
also applies to the recorded tuple of a directed handle: the operator named
it, so its revalidation accepts a tier routing has since unseated, and the new
run records it as operator-named. A handle whose route was resolved refuses
`--operator-named` without a reselecting tuple. `--variant`, or `--profile`
naming the run's own profile, resolves another route of that profile on the
run's backend, so an ended run can continue under a new effort or model:

```sh
agent-delegate resume implement-20260828T120000Z-01ab --variant high \
  --brief ./follow-up.md
```

A raw session ID additionally requires
`--backend`, `--profile`, and the repository and isolation options required by
that backend.

### `fork`

Start a branch from a retained session:

```sh
agent-delegate fork implement-20260828T120000Z-01ab \
  --brief ./alternative.md --arc
```

It prints the new handle and exact child invocation. The new run records its
parent handle when the target was a stored run. Forking does not alter the
parent run.

### `status`

Inspect one run or all open runs:

```sh
agent-delegate status implement-20260828T120000Z-01ab
```

It prints process, log, first-artifact, `harness-status`, backend-session-file,
and exit observations separately, and a `supervisor unit` line naming the
supervisor's transient unit and cgroup, or the reason it shares its caller's
cgroup. A `helper unit` line names each recorded helper that shares its
caller's cgroup. Retained automatic follow-up outcomes include
command IDs, rejection reasons and resumed child handles. A live unanswered
tool call past its threshold adds a stall line with its tool and age; clearing
the stall removes that line. A harness match says whether it matched by
session ID or by cwd; a cwd match is weaker evidence. The three harness
answers are explicit: `unavailable` means the command was missing or failed,
a matched state reports the authority's state, and `not registered` means the
authority answered without this session. The status line identifies whether
the backend reports, does not report, or has an unknown reporting expectation.

`status HANDLE --json` prints one object with schema
`agent-delegate-status/6`, the same observations under `signals`, the
backend session file under `backend_session_file`, retained follow-up outcomes
under `signals.follow_up`, the supervisor's `unit`, `cgroup` or
`shared_reason` under `signals.supervisor_unit`, each helper sharing its
caller's cgroup as `helper`, `unit` and `reason` under
`signals.shared_helpers`, and the run's folded event
state under `state`. It also carries `capacity` (mechanism, rejected stronger
mechanisms, pool, memory and CPU facts), `admission` (the runs' holds,
working set and host headroom) and `enforcement` (the run's verified applied
state, its mechanism and limits, and separately whether the pool's mechanism
can enforce per-run limits). `enforcement.state` is `enforced`, `unenforced`
or `unrecorded`; `enforcement.per_run_limits` is the applied state, null when
the record established neither.
`backend_session_file.state` is `found` with `path` and
`age_secs` (seconds since its last write, or null when unreadable), `missing`
with the `expected` path, `unavailable` with a `detail`, or `not-applicable`.
Read the path from this object; the `signals` strings are rendered prose. A run without an event log folds its
synthesized events. `--json` requires a handle; `list` is the plural form.

An ended local run carries `message`, its complete last assistant message
read through Timeline at the time of the call, and `message_unreadable`, null
or the reader's `{state, reason}`. Both fields appear at the top level only;
`state.exit` contains lifecycle facts and no result fields. A readable recording without assistant prose yields `missing`.
An active run omits both fields. Reading status acknowledges no consumer and
holds no follow claim. The fields have the shapes used by `wait --json`;
`wait/3` keeps both null when a readable recording contains no assistant message.
Hosted status uses `agent-delegate-hosted-status/1`; final hosted runs carry
`message: null` and typed `unsupported` availability because the provider keeps
their conversation. Recording availability never changes the retained outcome.

A finished run's object also carries `usage`: what its backend session
recorded, read whole through tapes. It is `null` while the run is live.
`usage.observation` is `final` when every run that executed in the session
exited; `partial` when one is still live or was cancelled, lost or never
launched, so the figures are the latest observation at
`measurement.frontier`; and `unavailable`, with a `reason`, when no session
was recorded or its recording cannot be read.

`usage.scope` is the measurement scope: the backend session
(`kind: "backend-session"`), every retained run that executed in it (`runs`,
in dispatch order), whether it is `shared`, and `forked: true` when the
session branched from another and its recording may repeat that consumption.
A resumed run continues its parent's session, so both report one shared
scope, and `usage.measurement` is the session's figure, never either run's own.
Unreadable peers leave the session measurement visible. `scope.unmeasured`
names their handles and fixed reasons; unknown peer membership sets
`scope.membership_incomplete`, and an unlistable peer store adds
`peer-store-unreadable` to `scope.notes`. These uncertainties make the
lifecycle observation `partial`. Known unrelated peers do not qualify it.
If one recording store fails, another readable exact-session candidate can
supply the measurement.

`usage.measurement` carries tapes' `accounting` (`basis` `recorded-total` or
`summed-requests`; `coverage` `session`, `read-window` or `since-reset`), the
token categories under `tokens` (`input`, `output`, `reasoning`,
`cache_read`, `cache_write`, each present only when recorded), the served
`models` with any per-model split the harness recorded, `model_observation`,
`frontier` (`source_length`, `observed_at`, `last_activity_at`), `truncated`,
and fixed reason categories in `notes`. Recording paths and raw reader errors
are excluded. `source_complete` describes the reader's accounting coverage;
`counters` gives each category its own `complete`, `counted`, `missing`,
`amount`, `known_subtotal`, `at_least` and `at_most`. An absent upper bound
means the source cannot bound unmeasured consumption. `complete` requires
every category and money to be complete. A dollar figure the harness wrote
appears under `money`:

```json
{"kind":"harness-calculated-estimate","currency":"USD","amount":0.375,
 "pricing_basis":"unknown","source":"pi recording","scope":"backend-session",
 "coverage":"session","precision":"as-recorded","complete":false}
```

`kind` is the kind tapes names on the cost it read. `cost_coverage` is tapes'
pricing coverage for the figure (`complete`, `zero_written_requests`,
`zero_written_observations`), and each served model carries its own. Money is
`complete` only when that coverage is complete or absent, so a priced total
beside a component whose zero was written beside usage is a known subtotal,
noted `money-coverage-incomplete`.

`money_status` is `measured`, `unmeasured` or `unpriced`, independently of
counter completeness. Without a harness figure, `money` is absent and
`money_status` is `unmeasured`. A harness-written zero with no usage evidence
is unmeasured; a zero beside positive usage, which tapes withholds as a price
and counts in `cost_coverage`, is unpriced. Both withhold the amount. A zero
estimate requires a counted request usage observation and every normalized session and component-model counter explicitly recorded
as zero. The same
rule applies to served-model money, using its own request evidence. Positive
model usage or price also prevents treating a session zero as a
zero estimate. Each model keeps its own price observation.
Per-model counters follow tapes' completeness for that model over the active
branch alone and are never added to the session figure. Human `status`
prints the same usage as one `usage:` line with category qualifications.

A final process observation does not establish complete accounting. Source
bounds, read gaps, usage tapes could not read and accounting notes make
measurements incomplete. A record that carries usage-shaped fields no counter
read is tapes' `unrecognized-usage` reason against every counter and is noted
`source-unrecognized-usage`; a record that carries no usage, such as a Claude
attachment, leaves the figure complete. A recording that retains branches, as Pi's does when
a session is rewound, reports tapes' typed `consumption`: every branch's
requests counted once, `summed-requests` over `retained-branches`. Its
`consumption_events` split the counted events between the active branch and
the others; served models stay the active branch's, noted
`served-models-active-branch`. An unreadable record, a stopped request or a
partial read is `source-consumption-incomplete`.

A run whose session other runs share also carries its own figure. The
session's read is divided, in the same pass, into each run's span: the
session's requests from the run's `start_timestamp` to its terminal record's
`end_timestamp`, as tapes places them by time.

- `usage.run_span` is this run's span: `handle`, `from`, `to`, `requests` and
  its own `measurement`.
- `usage.split` is the whole division: `schema` (tapes' `tapes-usage-spans/5`),
  every run's span under `spans`, the `remainder` no span holds and `session`,
  the whole session in the spans' accounting basis, each with its `requests`
  and `measurement`. The spans and the remainder conserve `session` per
  counter. That basis can differ from `usage.measurement`'s: a Claude span
  sums the requests, because a `cost-state` total covers one process up to
  where it was written and no span can hold it.
- `split.unsplit` names the session's other runs whose span is unestablished,
  with a fixed reason; their consumption stays in the remainder.
- `split.notes` is `span-reader-note` when the reader explained how it divides
  the recording. That explanation qualifies no figure; what a figure could not
  count is in its own completeness.

A run whose own span is unestablished keeps only the session figure, and
`usage.run_span_reason` says why: `run-end-unestablished` (no terminal record),
`run-boundaries-inverted` (a terminal record before the start),
`run-spans-overlap` (two runs' spans intersect, so they would share requests)
or `session-spans-unreadable` (the reader cannot divide the recording). Human
`status` names the whole-session figure, then this run's own span, then the
requests outside every run's span.

A price table puts tapes' `list_price_estimate` beside the session figure,
each span, the remainder and each served model. It sits next to any harness
`money` and never replaces it. `status --prices FILE` names the table;
otherwise it is the file `TAPES_PRICES` names, then tapes' configured
`$XDG_CONFIG_HOME/tapes/prices.toml` merged over the table `tapes prices
update` fetched. A named or `TAPES_PRICES` table that is missing or invalid
refuses `status` and `list --usage`. An invalid configured table is reported
on stderr and leaves estimates absent, as does any unusable table for `wait`
and `follow`, which never withhold a result for it; a fetched table tapes sets
aside is reported on stderr as a warning.

Counter completeness is tapes' own answer. `measurement.incomplete` maps each
counter that is not completely measured (`input`, `output`, `reasoning`,
`cache_read`, `cache_write`, `cost`) to the fixed reasons tapes records
against it: `missing-counter`, `missing-price`, `unpriced`, `stopped-attempt`,
`unreadable-record`, `unrecognized-usage`, `read-window`, `since-reset`,
`unestablished-scope`, `incomplete-attribution` and `undetermined`. A counter absent from the map is
complete, and a qualified counter's amount is a known subtotal. The events a
counter is counted over follow the reader: a Claude or Pi sum counts requests,
a Codex or OpenCode total is one event, and a Claude cost-state total counts
its models. A counter some counted events did not record, and a cost some
events did not price, is therefore a known subtotal, per category, and an
unpriced event leaves money a known subtotal. When tapes states no event
coverage for a figure, its counters are never complete and the figure is noted
`event-counter-coverage-unavailable`.

Claude executor identity comes from the stream-json `system/init` record.
A result record can echo a requested parent and does not establish an
executor identity; a fork that fails before initialization remains unbound.

Claude launches pin `BASH_DEFAULT_TIMEOUT_MS=1800000` (30 minutes) and
`BASH_MAX_TIMEOUT_MS=7200000` (two hours) in the child environment and the
invocation's `--settings` environment block. Fresh, resumed, forked and
steerable runs receive the same budgets. The headless instruction states
both timeouts and asks the executor to include build-slot waits in its
foreground timeout. The run record and human/JSON status expose
`claude_bash_timeouts` with `default_ms` and `max_ms`; older records omit it.
Claude's stall observation starts after at least the maximum Bash timeout.

Claude terminal events carry `warnings` and `pending_background_work`. A
`background-work-pending` warning lists unresolved work as objects with
`tool_use_id` and `task_id` (null when the stream provides no corresponding
ID). Human status prints the warning and IDs; JSON status exposes them under
`state.exit`, and `events` exposes them under terminal `data`. Empty arrays
mean the stream supplied no pending-work signal. The warning preserves the
numeric exit status and terminal kind.

Detection uses the run's Claude stream-json: Bash, Agent and Task calls with
`run_in_background: true`, structured background launch results, and system
`task_started`/`task_updated` records. A structured finished tool result or a
terminal `task_notification`/`task_updated` clears the matching work. Monitor
results start a watch; reading a task output file with Read can return partial
output and does not establish completion. Assistant text and shell output
are not completion evidence. Ambient tasks and nested subagent records are
excluded. Missing or unrecognized records limit what the warning can detect.
Codex launches use human-readable exec output; pi's stock Bash stream has no
background-task lifecycle. These backends emit no pending-work warning.
Stored version 1 events remain readable; new events and folded state use
version 2. Existing terminal events retain their recorded evidence.

An Arc-enabled run that has exited without a recorded end, as after a failed
attempt, has it recorded by `status`. The call is best effort and never
changes the status command's answer.

### `reconcile`

`agent-delegate reconcile HANDLE [--json]` settles an uncertain hosted run with
one read-only provider query; see [Hosted runs](#hosted-runs). It prints the
run's hosted status, `--json` as `agent-delegate-hosted-status/1`, and exits 0
when the answer settled the run and 3 when it stays uncertain.

### `cancel`

Cancel a live run by its retained handle:

```sh
agent-delegate cancel HANDLE --command-id request-123 --reason 'stop requested' --json
```

The command returns `applied` when cancellation reaches a terminal cancelled
record within the bounded wait, `accepted` while a recorded request is in
flight or its terminal record is pending, or `rejected` when the run is terminal or its
process identity cannot be proved. The JSON object includes `handle`,
`command_id`, `outcome`, and an optional rejection `reason`. An omitted command
ID is generated. The command ID is recorded before signalling; repeating it
returns the recorded outcome, or `accepted` while it is in flight, without
another signal. Ordinary runs require the recorded PID and start time and a process
group still led by that PID. Computer-use runs also verify their owner token.
A child already gone or zombie at the final ownership check, including one
that exits while its identity is being read, is not signalled; its own exit
remains `exited`. A child that exits in the same instant as a
successful signal can still be recorded as `cancelled`: the operating system
does not reveal which action caused that exit.
A successful ordinary cancel signal makes the eventual terminal kind
`cancelled`, including when the backend handles TERM and exits normally. The
exit record retains the backend's actual status and signal. An ordinary child
that remains alive after the bounded TERM wait receives SIGKILL only after its
recorded group identity is verified again.
A terminal run and any retained playground stay unchanged; `close` ends the
playground.

### Close a retained playground

Close a playground retained by a terminal computer-use run:

    agent-delegate close HANDLE

The close operation is handle-scoped and refuses an active worker. A warm
resume reuses a retained playground only when the follow-up requests
--playground or --retain-playground and dispatches without queueing; a queued
round that requests one starts its own. Reuse hands the process to the follow-up:
the parent's record becomes `handed-off` and names the new owner, closing the
parent is refused, and cancellation, deadlines and reconciliation of the parent
leave the process alone. The supervisor verifies the playground
PID, process group, process-start identity and owner token before stopping it.
An ownership mismatch leaves the process untouched and records uncertain
cleanup in the run state. A playground that exits while it is being verified,
such as one another closer has just stopped, is gone and its cleanup is
complete.

### `wait`

Wait for a run and print its last assistant message, or say there is none:

```sh
agent-delegate wait implement-20260828T120000Z-01ab --timeout 3600
```

Add `--follow` to stream the retained log while waiting. It stops when the
retained exit record appears and then prints the run's last assistant
message; when there is none, the streamed log is already the output:

```sh
agent-delegate wait implement-20260828T120000Z-01ab --follow
```

The follower reads only the bytes appended since its previous poll. A log that
is truncated or replaced by another file is printed again from its start after
a notice on stderr.

It prints the run's last assistant message, complete, read from the run's
timeline as [`exchange`](#exchange) reads it: the trailing assistant items of
one native message, joined by blank lines. A run whose recording holds no
assistant message, or cannot be read, prints its retained terminal status,
`no assistant message:` with the recording's state (missing, replaced,
changed) or that it has none, the log path, and at most 4096 UTF-8 bytes of
normalized text from the final 64 KiB of the log. Opaque
thinking, signatures and tool payloads are omitted; full logs remain on disk
for explicit `log` inspection. Terminal
usage-limit, authentication, and model-capacity errors are printed on stderr. Ordinary
terminal error detection requires a non-zero child exit and reads the backend's
error log: Codex's error-bearing log, or the trailing merged log for Claude, Pi,
and OpenCode. Computer-use rounds also use the native assistant message as
round evidence. Successful-run prose is never a terminal verdict. A wait timeout
reports the deadline and does not kill the child. When no first artifact
appears by its deadline, the default `--on-stall report` reports the stall
without killing; `--on-stall kill` explicitly kills it. Neither acts while a
first-artifact probe is unanswered, and `wait` keeps waiting. An unanswered tool
call past the stall threshold is also reported without killing the child.
`run --stall-after SECS` sets that threshold in run metadata; it defaults to
600 seconds.

`--cancel-on-hangup` starts a small guardian tied to the waiter's pipe. If the
waiter dies before the run is terminal, including from SIGKILL, the pipe closes
and the guardian requests cancellation. It watches the run's exit record and
exits as soon as the run is terminal, even if the waiter remains alive or is
stopped. A normal waiter return also ends the guardian. It runs in its own process
session so a signal to the waiter's process group leaves it alive. The
guarantee depends on the guardian process and local run store remaining
available; it cannot cancel a process whose recorded identity is unproven.

For computer-use workers, round and first-output deadlines belong to the
supervisor rather than to `wait`: an expired round is terminated and recorded
with its lifecycle reason. `wait --timeout` remains a caller-side observation
deadline and does not cancel either kind of run.

The exit status separates the outcomes a poller must act on differently: the
child's own status for terminal kind `exited` (including legacy kindless
records), `126` for every other terminal kind, including `cancelled`,
`executor-lost` and `launch-failed`, `124` when `--timeout` expires while
the run continues or a finished computer-use run's host cleanup is still
pending, `125` when the run produced no first artifact by its
deadline under `--on-stall report`, and `3` when a live completion watch for
the current Codex session causes a typed refusal. A hosted run's statuses,
including `69` when it cannot be observed, are in
[Watching a hosted run](#watching-a-hosted-run). Under `--on-stall kill`, the
first-artifact deadline collects the killed run using the same terminal-kind
mapping. Retained records, event data and summaries preserve the child's status
and signal. A child can itself exit `124`, `125` or `126`; read
`terminal`/`outcome` and `status` to distinguish the results. The refusal's final
stderr JSON object has schema `agent-delegate-wait-refusal/2`, because a child
may itself exit 3. A tool-call stall prints an advisory and does not end the
wait. Once a first artifact exists, a run stalled for good can keep `wait`
waiting indefinitely: coding runs have no supervisor round timeout, so a
caller that needs a bound passes `--timeout`. A stalled run may be rerouted; a
run that outlasted a `--timeout` may only be waited on again. `wait` records
the Arc end outcome of an exit whose end is not yet recorded.
Arc maps a zero exit to `completed`, a detected usage-limit, authentication,
or model-capacity failure to `stopped` with the error as its note, and another non-zero exit to
`unknown` with its status as the note.

`--json` changes only the output, never the exit status. A terminal result
prints one `agent-delegate-wait/3` object with `handle`, `terminal` (the
terminal event kind), `status` (the retained child status, not the caller exit),
`reason`, `message` (the last assistant message, or null),
`message_unreadable` (null, or `{state, reason}` when the recording cannot be
read), `log_path`, `log_excerpt` (at most 4096 UTF-8 bytes, empty when there is
a message), `follow_up` (the retained automatic follow-up outcomes), `usage`
(the object `status --json` carries) and `abandoned_reroute`. Terminal collection waits for
queued automatic follow-up launch attempts and includes rejection reasons in
text output. `--timeout` bounds waiting for the parent exit; collecting its
follow-up launch outcomes can take longer. `wait-any` uses the same collection
rule. A timeout prints
`{"schema":"agent-delegate-wait/3",
"handle":…, "outcome":"timeout"}`, and a first-output stall prints
`"outcome":"stall"` with its `evidence`. The watch refusal keeps its stderr
object.

### `rerun`

Reroute a run that produced no first artifact by its deadline:

```sh
agent-delegate rerun implement-20260828T120000Z-01ab --backend pi
```

The command first waits up to five seconds for every first-artifact probe to
answer; a run whose probes have not all answered by then is refused, because an
unanswered probe may hide a started run. It then kills the stalled child,
records the stall, resolves the selected
route afresh, and starts a new run from the retained brief. `--backend` and
`--profile` select the next route; no fallback is chosen automatically. A run
whose route a caller named keeps that tuple and validates it again
unless `--backend` or `--profile` asks for an explicit reroute.
`--operator-named` passes that revalidation the operator-named opt-in and is
refused beside `--backend` or `--profile`, or for a run whose route was
resolved, since a reroute resolves a profile and names no tuple. Without
`--sandbox`, a retry on the same backend keeps the recorded access, and a
reroute derives access for the new backend but never wider than the original
recorded: a read-only Pi, Claude or Codex run rerouted to Claude or Pi carries
the read-only instruction, and a write run reaches at most workspace-write. A
reroute to Codex runs at its full-access default whatever the original
recorded, because only an explicit `--sandbox` chooses a Codex sandbox. A run
with any artifact is refused and is never restarted.

### `list`

List retained runs:

```sh
agent-delegate list
agent-delegate list --since 7d --json
```

It prints one line per run with handle, backend, model, mode, age, and the
current process-derived state; a finished run also carries its exit status and
`ended=` end time. Finished runs stay listed for a retention window that
`--since <duration>` sets and that defaults to 24 hours, so a caller polling
`list` can tell "every run finished" from "no such run". Durations are a count
with an `s`, `m`, `h`, or `d` suffix, and a bare count is seconds. When
finished runs fall outside the window, a trailing line reports how many were
hidden. `--all` lists every retained run whatever its age.

`--json` prints the same selection as an array of objects with `handle`,
`backend`, `model`, `mode`, `start_timestamp`, `state`, and, for a finished
run, `status`, `end_timestamp`, and any terminal `reason`. The field names are
the ones in `meta.json` and `exit`, so a monitor can diff the listing against
the records themselves.

Computer-use JSON listings additionally expose `lifecycle_state`, `round_state`,
`round_deadline`, `termination_reason`, `outcome`, `cleanup`,
`cu_session_id`, `cu_reservation_cleanup`, and any `cu_reservation_error`.
When a playground was requested they also expose `playground_state`,
`playground_id`, `playground_url`, `playground_retention`,
`playground_lifetime_deadline`, `playground_cleanup`, `playground_pid`,
any `playground_error`, and, once a warm resume took the process over,
`playground_handed_off_to`.

`--caller-session SESSION` keeps only runs whose recorded caller session
equals `SESSION`, and combines with `--json`, `--all` and `--since`.
`--label LABEL`, `--change CHANGE` and `--journal FILE` keep only runs with
that label or Arc subject, and combine the same way.

`--usage` totals what the same selection consumed instead of listing it:

```sh
agent-delegate list --usage --change change-123 --all --json
agent-delegate list --usage --by label --since 7d
```

Each backend session is read once and counted once, however many selected
runs executed in it, so a resumed run and its parent count one session. An
unshared session counts whole, including consumption outside the window. A
session other runs share counts by its selected runs' own spans, divided as
`status` divides it: `sessions[].split` holds the selected runs' spans and the
`remainder` they leave, which holds the unselected runs' consumption and any
outside every run. The selected spans and the remainder add up to the
session. When a selected run's span is unestablished, the session counts
whole and `sessions[].split_reason` names why. Totals are
partitioned by harness and accounting basis: `recorded-total` and
`summed-requests` figures are never added together. Dollar estimates remain
within the same harness, basis, kind and currency. `--by label` or `--by
change` adds the same partitions per group; groups can share a session, so
the overall `totals` are computed independently of group totals. Activity
events' `usage` rows are coalesced telemetry and never enter these totals.

Raw `input` is never summed across harnesses, because harnesses count it
differently: Codex counts cache reads inside `input`, the others do not.
`token_totals`, overall and per group, add tokens across harnesses through
tapes' disjoint categories: `uncached_input`, `cache_read`, `cache_write`
(across TTLs) and `output`, with `reasoning` as a share of output and `total`
as the four categories' sum. Each harness is converted from its own
convention, named per harness in `conventions`, and `missing` counts the
sessions whose counters a convention does not determine. There is one total
per accounting basis, so `recorded-total` and `summed-requests` figures are
never added together. Every category carries its own `complete`, `counted`,
`missing`, `known_subtotal`, `at_least` and `at_most`: a category some session
did not record is a known subtotal, a harness total holding an overlap group
withholds its exact figure and contributes only its bounds, and a selected
run no measurement reached, such as one with no session id or an unreadable
exit record, is counted in `unmeasured_runs` and withholds the amounts and
upper bounds of the totals holding its harness, and of every other total whose
basis tapes declares its harness can produce: a Claude run may have been a
`summed-requests` or a `recorded-total` session, a Pi run only the former. A
run whose harness tapes declares no basis for, and an unreadable record whose
harness cannot be established, qualify every total. The known figures stay
visible either way.

Sessions add as disjoint unless tapes relates them. Sessions a recording or
its store relates form overlap groups: one declares the other as its fork
origin or parent (Codex `forked_from_id`, Pi's parent header, OpenCode
`fork_session_id` and `parent_id`), both are forks of the same source, or both
recorded the same request id or message uuid, which is how a Claude fork
shows. Relatedness is transitive, and a group counts within a total only
where the total holds two or more of its members. A total holding an overlap
group withholds an exact amount and a summed subtotal; each session's own
figure remains visible, and the total reports at least the largest member of
each group plus every unrelated session. A finite upper bound is the sum of
fully measured observations, which holds however the sessions overlap; gaps,
missing categories, live frontiers or events tapes did not count leave the
upper bound unestablished. Disjointness without copy evidence is inferred, not
established, and each total says so in `overlap`.

`--json` prints one `agent-delegate-usage/3` object:

- `selection`: `label`, `change`, `journal`, `caller_session`, and `window`
  (`since`, `until`), which is null under `--all`, and `possibly_incomplete`;
- `by`, and `groups`, each with `by`, `key`, `runs` and `totals`;
- `totals`, one per harness and accounting `basis` over selected sessions;
- `token_totals`, one per accounting `basis`, adding tokens across harnesses
  through the disjoint categories (see above);
- `sessions`: each session's `harness`, `session_id`, the selected `runs` that
  executed in it, the `observation`, `scope` and `measurement` that
  `status --json` carries, and `split` or `split_reason` (see above);
- `unmeasured`: each selected run without a measurement, with `handle`,
  nullable `harness` and a fixed `reason` category. Unreadable retained records
  are included even when their membership in the selection cannot be established.

A total carries `sessions`, `figures`, `spans`, `runs`, `basis`, `counters`,
`counted`, `coverage`, `overlap`, `complete`, `money`,
`list_price_estimate`, `money_missing_sessions`, `money_unpriced_sessions`,
`cost_coverage`, `notes` and `models`. `overlap`, present for a total of more
than one session, is tapes' summary overlap object: `disjointness`
(`inferred-from-absent-copy-evidence`, or `inferred-from-sampled-copy-evidence`
with the sessions in `sampled` when a long recording's id check kept only a
sample of its ids), absent when every session is in one group, and `related`,
each overlap group's `sessions`, `evidence`, `union` (`withheld`) and the
`withheld` reasons. `figures` counts what was summed: an unshared session once and
each selected run's span of a shared one, which `spans` counts. Counters,
money and money counts are per figure, and a split session's spans share no
request, so one session's spans add exactly.
`list_price_estimate` adds the figures' estimates under the amount, known
subtotal and bounds rule money follows, with `figures`, `missing` and the
price-table `models` it used. A figure priced between rates, for a cache
write of unrecorded TTL, a price-table term priced by the request, or billing
the recording does not establish, keeps its upper bound, so the total's upper
bound is the sum of the figures' upper bounds; a figure missing a counter or
a price has none; `--prices FILE` selects the table as for
`status`. `money` holds one total per kind and
currency; kinds are never added together. Despite their names,
`money_missing_sessions` counts figures without a usable amount, so a shared
session's spans count one each, and `money_unpriced_sessions` is the subset
with a zero beside positive usage. `cost_coverage` combines the sessions' tapes
cost coverage: complete only when each is, with zero-written counts summed.
Human output distinguishes unmeasured and unpriced money. Each
counter has independent `complete`, `counted`, `missing` and bounds. Only a
complete counter has `amount`. Comparable observed figures use
`known_subtotal`; overlapping observations withhold it. The compatibility
`tokens` fields carry those same known subtotals and are omitted for overlap.
`coverage` counts accounting coverage, partial and forked sessions, source
gaps, unproven event coverage, `overlapping` sessions (those in overlap
groups) and unmeasured runs. Overall
`complete` requires all categories and money to be complete. Each monetary
partition follows the same amount/subtotal/bounds rule, with its kind,
currency, unknown pricing basis and session coverage.

Unreadable metadata or exit records remain in `unmeasured` with their handle
and the fixed reason `metadata-unreadable` or `exit-unreadable`. A selected
run disappearing between listing and measurement uses
`selected-run-unreadable`. An unestablished harness is null. Such records
with unknown membership cannot be matched reliably to subject or time filters, so
`selection.possibly_incomplete` is true and human output says the selection
is possibly incomplete. These rows are not assigned to a guessed group.

Readable sessions keep their individual figures and comparable known
subtotals. Affected fleet and group totals withhold complete amounts and finite
upper bounds. Readable metadata confines an exit-record failure to its matching
selection, harness and groups; known unrelated records do not qualify healthy
figures. `coverage.unmeasured_runs` includes unreadable retained
records whose selection or harness cannot be established. Known session and
counter counts describe the readable matched scopes. A run store that cannot
be listed still refuses with `run-store-unreadable`.

`status` and `wait` for a named run fail with exit code 1 and no JSON result
when that run's metadata or exit record cannot be read. Their single-run
errors do not become fleet diagnostics; fleet rows retain fixed categories
without source paths or raw reader errors.

`--summary` counts the same selection instead of listing it:

```sh
agent-delegate list --summary --caller-session SESSION --json
```

`running` counts runs without a terminal event, `ready` counts runs pending for
`--consumer` (default `collect`), `stalled` counts running runs whose latest
`stalled` event has no later `stall-cleared`, and `total` counts every selected
run. `--json` prints them in an `agent-delegate-summary/1` object; the plain
output is one `N running · N ready · N stalled` line.

### `evidence`

Write the launches the run records hold as lineage evidence for tapes:

```sh
agent-delegate evidence --all > launches.jsonl
agent-delegate evidence --all --caller-session SESSION > launches.jsonl
tapes usage SESSION --family --evidence launches.jsonl
tapes usage --range A..B --evidence launches.jsonl
```

The output is a `tapes-attribution-evidence/1` file: UTF-8 JSON Lines whose
first line is the header (`schema`, `producer` as `agent-delegate/VERSION`,
`written_at`), followed by one `lineage` record per distinct (caller session,
executor session) pair among the selected runs whose record names both:

```json
{"kind":"lineage","parent":{"harness":"claude","id":"..."},"child":{"harness":"codex","id":"..."},"tier":"bound","at":"2026-10-20T07:03:20.512903117Z","label":"nightly-review","subject":"auth-rework"}
```

The parent is the caller's harness and session, the child is the run's backend
and executor session, and the tier is `bound` because both were recorded when
the run launched. `at` (the run's start, to the nanosecond), `label` and
`subject` (the Arc change, else the journal artifact) come from the pair's
earliest selected run; a resumed run keeps its executor session and repeats no
pair. Records are sorted by `at`, parent and
child, so two exports of an unchanged store differ only in `written_at`.

`evidence` takes `list`'s selectors (`--all`, `--since`, `--caller-session`,
`--label`, `--change`, `--journal`) with the same meaning, but only reads: it
never reconciles a lost executor, repairs an event log or acknowledges a run. A
run with no caller, no executor session, an executor that is its caller, a
caller harness other than `claude`, `codex`, `pi` or `opencode`, or an
unreadable record writes nothing. When different parents claim one child
session, as when runs from several callers share an executor session, both
records are written and the conflict is reported.

The summary goes to stderr: runs selected, records written, runs repeating a
written pair, runs skipped by reason, and each conflict naming its child and
parents. This reaches launches that carry no `tapes-parent:` marker, such as
sessions launched before the marker existed.

### `dash`

```sh
agent-delegate dash [--caller-session SESSION | --all] [--once]
```

The terminal dashboard shows active runs first, then recent dispatches in
pages of 100. Ordering uses the dispatch timestamp in directory names from
one directory listing. The first frame opens no run file: placeholders use
the names and the host admission ledger. Only rows on screen load metadata
and lifecycle events, in a background worker. Scrolling near the end exposes
the next page. Caller scope is checked as each row loads; unmatched rows are
removed. `--caller-session` selects that caller, `--all` selects every caller,
and the default uses the captured caller session when available.

Rows show status, label, route, Arc change, elapsed time and lifecycle
activity. Queued launches show their reason and one-based queue position;
admission and startup update them automatically. `Q` opens the launches
waiting in order with their reasons, the host caps with what each holds,
and the seats in use by backend, without leaving the dashboard. Backend
and repository caps omitted from the ledger are unlimited. A ticket the
ledger still holds admitted for a run whose row shows it ended is concluded
by a reconciling read, so a finished run leaves the active rows and the
seats in use.

`Enter` opens one conversation pane at the newest 40 timeline items. Prose
is the operator's prompts and the assistant's messages, complete. `t` toggles
reasoning, tool calls and tool results with the same selection as
`exchange --tools`. Scrolling to the top requests the preceding page;
prepending it preserves the held item and text offset. Appends extend the
conversation while `G` follows its end. Each item is a heading, who or
what it is and its local time, over its text; the date leads the first item
and each change of day. Message text keeps the terminal's own colour, and
reasoning and tool items are dimmed. The lifecycle line above the pane
comes from retained events, independently of the conversation, and names
the view.

Run spans, conversation/estimated attribution and unreadable states have
the meaning [`exchange`](#exchange) defines. Native recording IO and wrapping
run in the background; input remains responsive while a read or resize is
pending. Unchanged recordings are not read again. Peer-boundary notifications
reopen an open span through Timeline before reading its next items.

Keys:

- `j`/`k`, arrows, `PageUp`/`PageDown`, `g` and `G` move or scroll.
- `Enter`, `l` or right opens a run; `Esc`, `Backspace`, `Enter`, `h` or
  left returns to the list. `t` switches tools in the conversation.
- `Q` opens or closes admission; `Esc` returns from it.
- `c` cancels after a `y/N` confirmation; `a` acknowledges for `collect`.
- `s` opens `$EDITOR` for live steering where the control channel permits it.
  `f` opens it for a follow-up. Empty messages send nothing. Message files
  must remain regular files, and every action rechecks current run state.
- `r` refreshes directory order, admission and visible rows. `q` or Ctrl-C
  quits, waiting for delivered actions still in flight.

Selection, open detail and confirmations retain their run identity through
refreshes. Background action validation has a half-second deadline. Cached
rows remain visible while owner locks are contended; timed-out reads retry.
Notices expire after six seconds or the next key, and pending actions occupy
the footer. Each run accepts one action at a time.

Status marks are `⣿` running, `⌛` queued, `!` stalled, `✓` ready,
`·` collected, `✗` failed, `⊘` cancelled and `?` unknown. Running marks cycle
colour on truecolor terminals and alternate braille frames elsewhere.
`NO_COLOR` or `TERM=dumb` retains only attributes. Terminal controls in run
text are made visible; widths and wrapping use display cells.

Redraws use filesystem notifications, a steady animation cadence while
running, and one-second elapsed-time updates otherwise. SIGTERM, SIGHUP and
SIGINT restore the terminal before taking their default action; ignored
signals stay ignored. stdin and stdout must be terminals. `--once` prints
one plain-text snapshot of live runs and runs finished within 24 hours,
with current metadata, then exits.

### Run subscriptions

Library callers read a run's timeline with `timeline::Timeline`:
`Timeline::run(stores, paths, view)` opens a run's span and
`Timeline::conversation(stores, harness, session, view)` a whole
conversation; `newest(n)`, `before(mark, n)` and `after(mark, n)` page it,
and `last_message()` is its last assistant message, the trailing assistant
items of one native message joined. A timeline that cannot be read is a
`timeline::Unreadable` state (see [`exchange`](#exchange)).

Followers hold `subscription::Subscription` for one `RunPaths` and
`exchange::Stores`. `Options::timeline(view)` selects lifecycle events and the
run's timeline in a view; `from_mark(mark)` starts after a mark rather than at
the span's start, and `exit_authoritative()` takes a retained exit as the end
without reading events after it. `Subscription::open(paths, stores, options,
saved_cursor)` starts at the beginning or resumes a serde `Cursor`;
`next(timeout)` returns an `Item::Event`, `Item::Timeline` (one item),
`Item::Note` (once per note), `Item::Unreadable` (once per change of state),
`Item::Forwarded { from, to }` or `Item::Terminal`. A run a reroute
interrupted yields no terminal item: the subscription yields
`Item::Forwarded` and continues on the run doing the work, from the start of
its span, and `handle()` names the run it follows. A chain that comes back to
a run it passed, or passes 64 hops, ends with a `Failed` terminal outcome.
`cursor()` checkpoints the position after the last consumed item, including
unread queued items and the timeline mark. The cursor uses
`agent-delegate-subscription-cursor/2`; retain it privately because it
contains conversation text. Its versioned wire object carries an opaque JSON
`payload` string; forward it unchanged to preserve positions and argument
values through JSON consumers that represent numbers as doubles. Resume with
the same run, stores and options. `is_finished()` distinguishes terminal
exhaustion from a timeout.

Each observation emits lifecycle records in log order followed by timeline
items in recording order. The logs have no shared transaction or total causal
order. Termination is observed before reading the timeline, and the items the
recording holds are drained before one terminal outcome,
`Ended { event, data }` or `Failed { reason }`. Retained exit annotations
update the terminal outcome's data before it is yielded. A timeline replaced
or changed under the subscription's mark, or one that cannot be read once the
run has ended, ends it with `Failed`; a recording not yet written or missing
while the run lives is a state, and the subscription keeps reading. A wake
checks the recording's length and modification time and, when it grew, reads
only the records after the mark; a record still being written is read once it
is complete. File notifications wake a reader where available; otherwise it
polls every 250 ms. Subscriptions own their state and can coexist in one
process.

`Options::events(after_sequence)` selects lifecycle records only.
`Options::event_log(after_sequence)` also repairs the retained state and backfills
metadata and exit facts, as the `events` command does. For a plural event-log
viewer, `read_events()` reads without waiting and remains usable after termination
to observe delivery annotations; use it instead of `next()` for that lifetime.
`has_terminal_event()` reports whether that log has reached termination.

### `exchange`

Legacy handles resolve an unambiguous session-ID prefix and retain that canonical
session while streaming. Boundary capture resolves native identity and recording
locations without decoding unrelated candidate transcripts; exact IDs take precedence
and ambiguous prefixes are unavailable. Claude, Codex and Pi capture validate the
selected recording through tapes' native backend using a temporary store containing
only that recording. Fork boundaries read the last inherited turn from the validated
session, including recordings whose header identity differs from their filename.
Status lookup uses native-store identity rules.
Supervisor activity and first-artifact probes share background native lookups,
wait at most 50 ms per probe, and reuse completed observations for one second.
Pending lookups are unavailable, distinct from absence; store failures retain
their diagnostics. Terminal discovery refreshes completed observations and
allows at most one second for cache access and resolution before draining the
available source. Publishing a run's exit never waits on a store read: its
terminal position comes from the recording located when the run's span opened,
or from the same bounded lookup, and a position that cannot be established in
time is retained as unavailable with its reason, which readers treat like a
span without a captured boundary.

Read a run's timeline: its span of the backend's own session file, as items
in recording order.

```sh
agent-delegate exchange HANDLE                 # the newest page of prose
agent-delegate exchange HANDLE --tools         # with reasoning and tools
agent-delegate exchange HANDLE --before MARK   # the page before a mark
agent-delegate exchange HANDLE --follow        # the newest page, then follow
agent-delegate exchange HANDLE --page          # agent-delegate-timeline/1
agent-delegate exchange HANDLE --json          # agent-delegate-exchange/1
```

A run is a span of its session file: from the boundary it recorded when it
started to the end it recorded when it stopped, or open-ended while it runs.
A conversation resumed several times is one file, and each run reads only its
own span of it. A span whose start and end are in different files, because
the session was relocated or forked, reads as the part of the first file the
second copied, then the second after that copy, without a gap or a repeat.
A run whose span cannot be established reads as the whole conversation it
recorded into, and says once that the view is not limited to the run:
OpenCode, whose database has no span reads, and a run that recorded no
boundary, whose session no other run shares. A run without a boundary whose
session another run shares reads the items its recorded times enclose, and
its attribution is estimated.

**Views.** Prose, the default, is the operator's prompts and the assistant's
messages. `--tools` is every item: reasoning, tool calls and tool results
besides. The view is applied in the reader. Text is complete and never
clipped; it is made safe for a terminal, with terminal and bidirectional
controls made visible.

**Pages.** Without a position the command prints the newest page. Each page
holds at most `--items N` items (default 40, range 1–10000; `--tail` is an
alias). `--before MARK` prints the page that ends at a mark and
`--after MARK` the page that starts at one; text output names the command
for the earlier page. `--follow` prints the page, then reads forwards from
its end as the run writes, and exits 0 once the run has ended and its last
items are printed. A mark is an opaque string; pass it unchanged.

**States.** A recording that cannot be read is one typed state, the same in
`exchange`, `wait` and the ACP front:

| state | meaning | exit |
| --- | --- | --- |
| `pending` | the run has not written its recording yet | 0 |
| `missing` | the recording is not where the run wrote it | 0 |
| `replaced` | the recording was replaced or truncated under a recorded position | 1 |
| `changed` | the content under a recorded position changed | 1 |
| `unsupported` | the recording's store cannot be read by position | 1 |
| `failed` | the recording could not be read | 1 |

Reads never acknowledge a consumer, hold a follow claim, repair lifecycle
artifacts or change run state. A retained exit is authoritative for
completion even when the lifecycle log is unreadable. Invalid arguments or
unreadable run metadata fail on stderr.

**`--page`** prints one `agent-delegate-timeline/1` object per page:

| field | meaning |
| --- | --- |
| `view` | `prose` or `tools` |
| `scope` | `run`, `conversation` or `estimated` |
| `notes` | what the view is, when it is not the run's span alone |
| `unreadable` | null, or `{state, reason}` |
| `admission` | retained admission entry while the run is queued; omitted otherwise |
| `terminal` | the run has ended and the page is final |
| `items` | the page's items |
| `start`, `end` | the marks before and after the page |
| `more_before`, `more_after` | items precede or already follow the page |

Each item has `id` (the mark before it), `end` (the mark after it), `kind`
(`user`, `assistant`, `reasoning`, `tool-call`, `tool-result`, or another
kind the recording names), complete `text`, and, when recorded, `ts`,
`message_id` (shared by the parts of one native message), `call_id` (shared
by a tool call and its result) and `tool` (`name`, `arguments`, `output`,
`status`). Following prints one object per batch with `view`, `unreadable`,
`terminal` and `items`.

**`--json`** prints the same items as `agent-delegate-exchange/1` lines, each
with `schema`, `kind`, `handle` and sanitized `rendered` text. Callers accept
unknown future fields.

| `kind` | Fields |
| --- | --- |
| `metadata` | `backend`, `availability`, `estimated`, `scope`, `view`, `terminal`, `tail`, `more_before`, `start`, `end`, `reader`; `message_chars` null, `message_tail` false, `earlier` null |
| `absence` | `state`, `reason` |
| `note` | `text` |
| `message` | `id`, `timestamp`, `role`, `text`, `elided` (false), `omitted_chars` (0) |
| `thought` | as `message`, for reasoning |
| `tool` | `id`, `timestamp`, `name`, `input`, `arguments`, `result` |

While a run awaits admission, its timeline reports `pending` with a
`queued: REASON` explanation and opens no backend recording. The JSON
metadata row includes the retained `admission` entry with its `phase`,
`reason` and `position`; the page object carries the same entry.

A page starts with metadata. `availability` is `available`, `pending`,
`absent` (missing) or `failed` (replaced, changed, unsupported or failed);
`absence` carries the state and its reason. `tail` is the page's item bound
and `reader` is `page`, or `incremental` when following. A follow ends with a
metadata row whose `terminal` is true. Message roles are `operator` or
`assistant`. A tool row's `input` is a one-line label of its arguments,
`arguments` the structured value with every string sanitized, and `result`
null while unanswered or `{"text", "error", "elided": false}`; a call and its
result share an `id`, so a result arriving later repeats the row under that
id and callers upsert by id. Names, inputs, notes and reasons retain at most
240 characters plus an elision marker. Ids are opaque; infer no order from
them.

### `follow` and `attach`

Harness adapters surface delegated runs as native background tasks or extension
tasks. Each native task runs one `agent-delegate follow` process:

```sh
agent-delegate attach --caller-session SESSION --consumer native-tasks --follow
agent-delegate follow HANDLE --consumer native-tasks
```

`attach` emits one `agent-delegate-attach/1` JSON object per run of the caller
session without a held follower claim for that consumer, limited to runs
dispatched by that session of `--caller-harness HARNESS` when the adapter
names its harness, and skipping a run whose consumer of record is not that
harness's session (see [`events`](#events)): live runs, plus
unacknowledged terminal runs assigned to that session as their explicit
consumer, regardless of completion time. Terminal runs without an explicit
consumer are eligible when their retained completion time is at or after
that adapter consumer's first attach; a persistent per-consumer watermark
excludes earlier terminal results. Live runs are always eligible, including
those dispatched before the first attach. Each row has
`handle`, `label`, `model`, `effort`, `backend`, `arc_change`, a ready `title`,
and the exact `argv` array for the follower. The title combines the label,
`model#effort` and any Arc change. Without `--follow`, discovery exits after
one snapshot. With it, discovery watches new dispatches until stopped. One
invocation emits each handle at most once and uses its own event-log cursors;
retained activity from past runs does not need replaying.

A terminal result still pending 24 hours after its run ended is not offered.
`attach` settles it for the consumer with an `acknowledged` event whose
`reason` is `expired`, and each scan that settles any prints one
`agent-delegate-attach-expired/1` object with `consumer`, `count`,
`window_hours` and `handles`.

`attach --results` serves an adapter that hands results to its session itself
and registers no task, as Claude Code's does. It emits one
`agent-delegate-result/1` object per ended run, with the row's fields, the
run's `ended_at`, and `summary`, the text block `follow` prints, in place of
`argv`. Offering a result acknowledges it for the consumer, so of every
invocation, concurrent or later, exactly one is offered a given result; the
adapter that reads the object owns handing it on, and the result stays
readable with `status` and `wait`. A live run is offered when it ends and a
hosted run never. A result `wait` or explicit collection already took is
settled with reason `collected` and not offered.

`follow HANDLE [--consumer NAME] [--tools] [--json]` holds a per-run, per-consumer flock
for its lifetime. A retained lock file alone is not a live claim. Two followers
for the same run and consumer cannot hold the claim together; different
consumers have independent claims. The consumer defaults to `collect`.

`follow` opens the newest 40 items of the run's Timeline, then reads the
subscription's timeline items as they arrive. Prose is the default: operator
prompts and assistant messages, complete and terminal-safe. `--tools` adds
reasoning, tool calls and results with the same selection as `exchange`.
Captured spans, whole-conversation or estimated attribution and typed
unreadable states have the meaning [`exchange`](#exchange) defines.

Lifecycle observations are a separate status stream. They retain log order
and source timestamps; timeline items retain recording order. These streams
have no shared transaction or total causal clock. The header names the run's
label, route, backend, Arc change and repository. Queue events include the
reason and position. Startup, first output, turn boundaries, stalls, reroutes
and cancellation requests appear as lifecycle lines. Tool counts are
coalesced at most once per ten seconds and flush at turn end when permitted;
closed turns' throttled counts remain in the summary.

Unchanged recordings are not reread. Notifications of newly created peer
runs and their boundaries reopen an open Timeline span before the next
read. Pending recordings remain pending; a failed recording emits a typed
`exchange unavailable` notice while lifecycle completion remains authoritative.
A terminal run replays its newest page or states why its recording is
unavailable, then prints its summary. The final subscription drain precedes
that summary and the acknowledgement. The summary reads the last assistant
message or typed absence through Timeline when it prints and includes status, duration, Arc change, warnings, pending background work, retained automatic
follow-up outcomes and usage. Collection waits for queued follow-up launch
attempts to finish.

Terminal kind `exited` returns the child's status; other terminal kinds
return 126. Kindless legacy exits use `exited`. Summary `status` remains the
child's status. A reroute yields `forwarded` with `to`; the follower claims
and follows that continuation. Stopping the follower releases its claims
without cancelling or acknowledging unfinished work.

`--json` emits `agent-delegate-follow/2` lines. Every row has `schema`, `kind`
and `handle`. Conversation kinds are `message` (operator or assistant),
`thought`, `tool-call`, `tool-result` and any additional kind Timeline names.
They carry `id`, nullable `time`, `role`, complete terminal-safe `text`, and
`item`, the typed Timeline item with complete tool arguments/output.
`header` also carries `view`. `lifecycle` carries `event`, `seq`, source
`timestamp`, `turn` and retained event `data`. `note` carries text;
`exchange-unavailable` carries typed `state`, `reason` and `text`.
`tools` carries per-turn counts. `summary` carries `terminal`, `status`,
`signal`, `reason`, `duration_secs`, `message`, `message_unreadable`, `arc_change`, `warnings`,
`pending_background_work`, `remaining_tool_calls`, `follow_up`, `usage` and
any abandoned-reroute notice.

### `log`

Read or follow a run log:

```sh
agent-delegate log implement-20260828T120000Z-01ab --tail 80
agent-delegate log implement-20260828T120000Z-01ab --follow
```

The first form prints the complete log or its requested tail. The follow form
prints existing content, streams appended content, and stops after `exit` is
recorded. It reads only appended bytes, and prints a truncated or replaced log
again from its start after a notice on stderr, as `wait --follow` does.

### `backends`

Print the complete backend invocation contract:

```sh
agent-delegate backends
```

This command is the authority for backend details. The short table below is a
readable mirror of the same contract.

## Run store

Runs are stored under:

```text
${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/runs/<handle>/
```

Beside `runs/`, `session-keys/<handle>` is a symlink whose target names the
backend and session id of one version of that run's `meta.json`, and
`boundary-keys/<handle>` one whose target names the backend and recording of
one version of the boundary file the run's span start is read from
(`exchange-boundary.json`, or `codex-activity-boundary.json` when that is
absent). Each key is a cache, trusted only while its file keeps the length,
modification and change times and inode the key records: a missing or
out-of-date key is rebuilt from the run's files, and a key without its run is
ignored. `callers/<session>/<handle>` is an empty entry listing a run the
session dispatched, written at dispatch and by each `hook codex` prompt scan
for the runs of its thread. The index is a list of candidates for
[`hook codex`](#hook-codex) on a tool call: a reader still checks each run's
recorded caller, and an entry without its run is ignored. A session id that
is not a single path component of letters, digits, `-`, `_` and `.` has no
index.

Each run directory contains:

```text
meta.json
events.jsonl           # ordered run events
state.json              # event-derived snapshot
.events.lock            # run event transition lock
.events-fold.json       # event-fold checkpoint that writers append from
.events-error-reported  # one-time error-report marker, when needed
.meta.lock              # internal metadata-write lock
.lifecycle.lock         # at-most-once terminal-record lock
.watch.lock             # concurrent completion-watch arm lock
.watch.ready            # watcher-published subscription for the current attempt
log
playground.log          # foreground cu playground output, when requested
brief
context.json             # versioned caller-managed computer-use context
follow-up.json           # ordered parent/supersession link, when queued
queue.json               # parent-owned ordered follow-up entries
controls.json            # steer and automatic follow-up command outcomes
follow-up-keepers.json   # automatic follow-up keeper identities by command ID
control-follow-up-N.md   # retained automatic follow-up brief, when queued
watch.json             # durable completion notification state, when armed
route.json             # route changes, forwarding links and a handoff's reservation
.route.lock            # route-record write lock
.reroute.lock          # route lock: one route change, follow-up queueing or handoff at a time
reroute.log            # diagnostics of the process carrying out a handoff
reroute-resume-brief.md  # brief an abandoned reroute's resume command passes
.launch.lock           # launch fence: supervisor's last exit check to recording its child
scope-identity         # identity of the memory scope generation the backend starts in
exit                   # written after the child exits
.arc-bind-claimed      # Arc-enabled runs only, while a bind is in flight or done
.arc-end-claimed       # Arc-enabled runs only, while an end is in flight or done
dispatch.json          # hosted runs: private copy of the validated dispatch record
hosted-create-1.json   # hosted runs: the create answer, kept privately (0600)
hosted-create-1.stderr # hosted runs: the adapter's bounded stderr (0600)
hosted-find-N.json     # hosted runs: each reconcile answer, with its .stderr
hosted-observe-N.json  # hosted runs: each kept observe answer, with its .stderr
.hosted-reconcile.lock # hosted runs: one reconcile at a time
.hosted-watch.lock     # hosted runs: one watcher records an answer at a time
```

Beside `runs/`, `hosted.lock` serializes hosted reservations, so two launches
of one dispatch record cannot both reserve it.

- `meta.json` records the resolved route, exact program and arguments, child
  cwd, repository, brief provenance, session ID, child PID, timestamps,
  isolation-related arguments, first-artifact observation, parent handle,
  reroute links, an optional stall reason, and optional Arc `change` or
  `journal` subject, `on_behalf_of`, `dispatch_event_id`, `bind_event_id`,
  `bound_session`, `bind_failure`, `main_checkout`, and `end_recorded` state. Computer-use
  lifecycle metadata also records any supervisor-owned playground identity,
  URL, readiness, lifetime, retention and cleanup state. A hosted run's
  `hosted` object records its state, request ID, dispatch digest, adapter and
  argv, checkout, reservation and attempt times, launcher identity, provider
  session once established, every create and find observation and the observe
  answer that settled a final state, and the `watch` object; `program` and
  `argv` are the adapter's create invocation. A hosted run's `events.jsonl`
  is created by its first `wait`, `follow` or `events --run`.
The result is the run's last assistant message in its native recording, read
through Timeline by status, wait, follow, the Codex hook and swarm readers.
Retained report files are left untouched and never read. Metadata accepts
obsolete `report_path` and `observed_report_bytes` as unknown fields.
Computer-use lifecycle records carry `observed_message_bytes` only when a
Timeline message was read; successful completion and failed/partial/uncertain
outcomes still follow exit, termination and output evidence.
Terminal and exit-annotation `agent-delegate-run-event/4` data and
`agent-delegate-run-state/4` `exit` contain lifecycle facts, with no
`report_path`, `message` or `message_unreadable`. Terminal event writers read
no native messages. Incremental event reads reject a record above 4 MiB.
`status/6` reads the result from Timeline when called, at the top level only.
`agent-delegate-follow/2` summaries and `hook codex` read when they print.
`agent-delegate-swarm-event/2` lane-outcome data uses
`agent-delegate-swarm-outcome/2`, with no `report`, `message` or
`message_unreadable`; `agent-delegate-swarm-report/2` reads each lane's latest
run through Timeline when requested. A lane with no run has typed `missing`
availability in the report. Swarm state, status, manifest, transaction and
handoff records use version 1.
Run-event versions 1, 2 and 3 remain readable. The version 4 fold omits
`report_path`, `message` and `message_unreadable` from retained terminal data.
The internal `agent-delegate-run-fold/3` checkpoint is rebuilt when
incompatible or when its exit contains those fields.

- `events.jsonl` carries `agent-delegate-run-event/4` objects with per-run
  sequence numbers starting at 1. `state.json` carries the
  `agent-delegate-run-state/4` fold and is rebuilt from complete event lines
  when missing or behind. Terminal snapshots fill missing child PID, executor
  ID, first artifact and reroute target fields from `meta.json`. The transition
  writer truncates an incomplete final line before appending. Writers resume
  the fold from `.events-fold.json` and read only the lines after the final
  line it names, so an append costs the same at any log length. The
  checkpoint holds only while the log keeps the inode, length and
  modification and change times it was saved with; a missing, torn or
  mismatched checkpoint, or a log written since by anything else, folds the
  whole log, as readers always do. Runs without an event file yield synthesized
  `dispatched` and, when an exit exists, `exited` events without changing the
  directory. A later rewrite of `exit` appends `exit-annotated` with the new
  status, reason and timestamp; the snapshot applies the annotation.
- `.meta.lock` serializes metadata updates from the supervisor and the caller.
- `log` contains merged backend stdout and stderr.
- `brief` is the retained prompt sent to the backend.
- `context.json` is the versioned task-scoped handoff envelope. It excludes
  fresh CU lease, frame and playground identifiers.
- `follow-up.json` records the parent handle, queue order and explicit
  supersession link for a queued computer-use round.
- `queue.json` is the parent-owned ordered queue; it is not a general task
  scheduler or recipe engine.
- `controls.json` records command IDs, digests, requesters and outcomes for
  live steers and automatic follow-ups, including the process identity owning
  each pending launch. A queued follow-up uses its retained
  `control-follow-up-N.md` brief when the keeper launches `resume`.
- `playground.log` contains the foreground playground's announcement and
  diagnostics; its durable identity and cleanup state remain in `meta.json`.
- `report` holds Codex's `-o` output, a steerable Codex turn's final agent
  message, or Claude's final stream-json result.
- `exit` records the numeric status, end timestamp, and detected terminal
  reason.
- `watch.json` records the explicit Codex parent, watcher attempt, watcher PID,
  Linux boot ID, process start-time ticks, terminal status, and notification
  state. `.watch.ready` carries the same run, attempt, and watcher identity.
  `queued` is not delivery; `notifying` and `failed` require an explicit rearm
  after inspection, and a retained uncertainty flag marks an attempt whose
  enqueue outcome is unknown.
- `.arc-bind-claimed` and `.arc-end-claimed` are durable markers that keep
  the Arc bind and end ceremonies to one concurrent attempt, and to one
  success. A failed attempt removes its marker. They are not backend output.

The store refuses `/tmp`, which is a shared temporary filesystem. Run files
remain available for later `status`, `wait`, `log`, `resume`, `fork`, and
eligible `rerun` operations.

Image attachments are accepted by `run`, `resume`, `fork`, and `follow-up`
for Codex exec prompts. Repeat `--attach reference.png` for multiple files.
Paths resolve from the caller's working directory to readable regular files;
canonical UTF-8 paths are retained and passed through Codex's `-i` flag after
any resume or fork subcommand. Paths containing commas are refused because
Codex treats commas as image separators. Files must remain readable until the
round launches. Each attachment belongs to its submitted prompt; follow-ups
supply their own images, and queued batches carry all submitted attachments.
A same-backend `rerun` preserves the original images. Other backends and
`--steerable` launches reject attachments.

## Backend contract

Prompts use stdin with no prompt argument at every size on Codex, Claude, Pi,
OpenCode, and steerable Antigravity runs, including ordered follow-up batches
and computer-use runtime context. Ordinary local Claude and Antigravity runs use
stream-json, Pi uses RPC and Codex uses app-server. `--no-steerable`, OpenCode
and computer-use rounds use plain input (one-shot `-p <prompt>` for Antigravity);
Codex `--attach` uses exec.

| Backend | Fresh invocation | Repository and isolation | Follow-up and session facts |
| --- | --- | --- | --- |
| `codex --no-steerable` or `--attach` | `codex exec -s <sandbox> -C <repo> [--add-dir <git-common-dir>] -m <model> -c model_reasoning_effort="<effort>" [-o <report>] -` | The sandbox defaults to `danger-full-access`, the same unfenced user access every Claude and Pi run has, and a full-access run requires `--repo`; `--sandbox read-only`, `workspace-write` or `approve-for-me` narrows it. All exec runs pass `--skip-git-repo-check`, so task directories need not be Git work trees, including under `workspace-write`. The brief is on stdin through the final `-`. A workspace-write linked worktree automatically receives exactly one canonical Git common directory through `--add-dir` so Git objects, refs, and the Arc store remain writable, while read-only runs and ordinary repositories whose Git directory is inside the workspace receive no additional root. Under workspace-write, Codex keeps every writable root's `.git` read-only, and for a linked worktree it also keeps the per-worktree Git directory that the `.git` pointer resolves to, which holds the index and HEAD. The executor therefore cannot stage or commit; the caller commits its changes. | Global flags precede `resume` or `fork`; resume accepts an ID or `--last`, fork accepts an ID; the same root rule applies to fresh, raw-session, and stored-handle follow-ups; the session ID is printed in a `session id:` header. |
| `codex` | `codex app-server` with stdio JSON-RPC | `initialize`, `thread/start`, and `turn/start` carry the brief and recorded settings; approval policy is `never`, or `on-request` with `approvalsReviewer=auto_review` for `approve-for-me`. The sandbox and linked-worktree writable roots match exec. `turn/steer` requires the live turn ID and a server receipt. The returned thread establishes activity identity; its advertised rollout path supplies the pre-brief position without a history scan, with bounded discovery when the path is omitted. Its pre-brief rollout position and the confirmed turn's matching native start/end records bound activity independently of timestamps. A persistent native rollout provides session and activity evidence; the Timeline reader supplies the last assistant message. The run supervisor owns memory limits and cancellation. | `thread/resume` and `thread/fork` select the recorded thread; a run without a live turn rejects steering. |
| `claude` | `claude -p --model <model> --effort <effort> --output-format stream-json --verbose --disable-slash-commands --no-chrome --disallowedTools Agent --permission-mode bypassPermissions --append-system-prompt <headless-notice>[ <read-only-instruction>] --settings <bash-timeout-settings> --input-format stream-json` | The brief is a stream-json user message on stdin. `--no-steerable` and computer-use rounds use plain stdin with the trailing `--` marker. The child cwd is the explicit repository. Every run uses `bypassPermissions` and has unfenced user access. A read-only profile, or an explicit `--sandbox read-only`, appends the read-only instruction to the system prompt; `implement`, `execute`, and `computer-use` omit it and require `--repo`. Slash commands, Chrome, and the Agent tool are disabled; `bypassPermissions` still leaves Bash. The appended system prompt says the session is non-interactive and ends with its turn, so commands run in the foreground and a turn never ends on background work; every launch and follow-up carries it. A record carrying Claude's `plan` permission mode reads as read-only, and its follow-ups launch with `bypassPermissions` and the instruction. | Resume uses `--resume <id>`; fork adds `--fork-session`; stream-json supplies the session ID and turn evidence; Timeline reads the result from the native session file, while that file and agent-status provide liveness evidence. |
| `claude --hosted` | `<hosted-adapter> session create --dispatch <run>/dispatch.json --request-id agent-delegate-<handle> --checkout <repo>` | No local backend process: the adapter runs from an argv in the checkout with stdin closed, in its own process group, under `--hosted-timeout`. The run record is reserved and synced, then the attempt, before it runs. See [Hosted runs](#hosted-runs). | No resume, fork, follow-up, steering or cancellation; `reconcile` runs `session find --request-id <id>` and never creates; `wait`, `follow` and `events --run` run `session observe --session-id <id> --after <cursor>`. |
| `pi` | `pi --mode rpc --provider <provider> --model <model> --thinking <effort> --session-id <caller-minted-id> [isolation flags] [--append-system-prompt <read-only-instruction>]` | `--no-steerable` and computer-use rounds select `-p` with plain stdin. The child cwd is the repository because Pi has no `-C`. Every run keeps Pi's default tools and has full user access. When `--sandbox` is omitted, `implement`, `execute`, and `computer-use` use write mode and every other profile passes the read-only instruction with `--append-system-prompt`; an explicit `--sandbox` override wins and a profile mismatch is warned before launch. Every invocation excludes the `subagent` tool with `--exclude-tools subagent` while retaining default extensions for registry reporting. Write mode requires an explicit `--repo`; clean-room mode adds `--no-extensions`, `--no-skills`, and `--no-context-files`. A record carrying a tool allowlist drawn only from `read`, `grep`, `find` and `ls` reads as read-only, and its follow-ups launch with the instruction and no allowlist. | Resume uses `--session`; fork uses `--fork`; the provider is always explicit. |
| `opencode` | `opencode2 run -m <provider>/<model> --` | OpenCode v2 has no `--dir` flag, so the child working directory is the repository; it has no OS sandbox. The `OpenCode Go` auth entry from `opencode2 auth list` is required before launch. The provider declares no variants, so a `default` route omits `#variant`; every effort currently resolved by `agent-routing` is concrete (`low` or `max`) and is refused before launch. No routing profile names this backend; reinstating one needs the provider to declare those variants, `agent-routing` to add a variant with `backends = ["opencode"]`, and an unattended-approval answer, because a permission prompt ends a non-interactive run with exit 0 and no verdict. The brief is on stdin with no message argument, so OpenCode records it as written; `opencode2 run` wraps each message argument holding a space in quotes. | Resume uses `--session <id>`; fork uses `--session <id> --fork`. |
| `antigravity` | `agy --input-format stream-json --output-format stream-json --disable-slash-commands [--model <model>] [--effort <effort>] --dangerously-skip-permissions` | Runs the official, unmodified `agy` CLI with native authentication exclusively. The child cwd is the repository because `agy` has no `-C` flag. Every headless run passes `--disable-slash-commands` and `--dangerously-skip-permissions` because headless `agy` auto-denies shell commands without it and has no OS sandbox. Write-shaped profiles (`implement`, `execute`, `computer-use`) require `--repo`; read-only profiles and `--sandbox read-only` append the read-only instruction after any opening `tapes-parent:` line. `--no-steerable` and computer-use rounds use one-shot `-p <prompt>` without `--input-format stream-json`. Child processes scrub `AGY_ACP_FORCE_FILE_STORAGE`, `ANTIGRAVITY_*` caller variables, isolated-profile `GEMINI_HOME`, and loopback `SSH_CONNECTION`, and set `AGY_CLI_DISABLE_AUTO_UPDATE=true` and `BROWSER=false`. | Resume uses `--conversation <id>`; fork is refused because headless `agy` has no fork flag; `conversation_id` comes from stream-json `init` or `result`, and standalone transcripts are read under `$GEMINI_HOME` or `~/.gemini` (`antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl`). |

## Deliberate omissions

This tool does not retry a policy, usage-limit, authentication, or capacity failure, kill another
agent's run on an ordinary wait timeout, provide a general task scheduler or
recipe engine, or express an opinion about which model should do the work.
The ordered queue exists only to serialize explicitly requested computer-use
follow-ups behind an active round. Model selection belongs to the caller or
the sibling tool that owns it.

## Fixture publication

Test executables are published through `tests/common/executable.rs`. A separate
publisher process owns every writable descriptor and exits before the file is
renamed into place, including for binary fixtures. Resolver fixtures make at most
100 exec attempts, sleeping 10 ms between `ETXTBSY` failures, and return the last
error when that bound is exhausted. Live fixture state is published by rename.
Watcher assertions observe recorded terminal notification state; dashboard input
assertions observe a frame produced after each key. Compile probes use the compiler
beside their Cargo binary so scratch crates retain the suite's toolchain.
