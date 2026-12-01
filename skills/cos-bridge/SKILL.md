---
name: cos-bridge
description: Consult ChatGPT single-shot, expose CoS to T3 Code via ACP, or delegate to Chat On Steroids workers from any local harness through agent-delegate's optional CoS bridge.
---

# Chat On Steroids sessions, ACP front, and worker broker

Use `agent-delegate cos <subcommand>`. CoS owns the browser conversations,
model discovery, and broker worker state; the caller decides the work.
Read `agent-delegate cos --help`, `agent-delegate cos <subcommand> --help`,
`agent-delegate guide cos`, and the Chat On Steroids section of `docs/manual.md`
before dispatch. Do not install tools, change CoS settings, or create ChatGPT
sessions automatically when preflight refuses.

Always start with a single-pass preflight check:

```sh
agent-delegate cos preflight
agent-delegate cos preflight --scope ask --tier pro
agent-delegate cos health --preflight
```

`cos preflight` inspects all local and runtime prerequisites in one pass—even
when the Local control API is off or `cos-bridge` is absent—and prints the
complete `checklist` of exact CoS UI toggles needed:
- **Local control API** and **Allow actions** in CoS **Settings → General → For developers**
- **Browser extension bridge** (`GET /v1/status` reporting `bridge.present=true`)
- **Sub-agents (Workers)** in CoS Home / **Settings → Agents & automation** (only needed for worker commands, not `cos ask` or `cos acp`)
- **Available ChatGPT models → Refresh** in CoS **Settings → Agents & automation → Models** (catalog must be <= 72h old)
- **Default sub-agent model / reasoning** in CoS **Settings → Agents & automation → Models** (only needed for `cos delegate`)
- Non-fatal advisories for catalog alias collisions and `ui.backgroundChats=true` + `ui.backgroundPlacement="window"` (which can cause browser picker timeouts on Wayland/Linux when switching models)

`cos health` and `cos status` automatically attach `local_preflight` whenever
the Local control API returns an error. If prerequisites are missing, report the
exact checklist to the operator; there is no fallback to other backends or API
credits.

| `agent-delegate cos` subcommand | Purpose / inputs |
| --- | --- |
| `preflight` | Single-pass local + live readiness report (`--scope all\|read\|ask\|delegate`, `--tier`, `--allow-pro`, `--model`, `--effort`) |
| `health`, `status` | Live Local control API health/status (`--preflight` always attaches full preflight) |
| `models` | List observed ChatGPT models (live `/v1/models` merged with local aliases, plus `alias_collisions`) |
| `ask` (alias `query`) | Single-shot prompt via `POST /v1/inputs` (`--prompt TEXT \| --prompt-file FILE`, `--tier`, `--allow-pro`, `--model`, `--effort`, `--use-chatgpt-default`, `--session-id`, `--project-id`, `--timeout`, `--delivery-timeout`, `--no-wait`, `--json`) |
| `acp` | Dedicated ACP v1 JSON-RPC stdio server backed by CoS's Local control API (`cos acp t3-provider` prints the T3 Code local provider JSON entry) |
| `delegate` | Spawn 1-8 workers (`--request-file FILE`: `ownerId, workers:[{label?,task}], context?, projectId?, runId?`; optional `--tier`, `--allow-pro`, `--model`, `--effort`) |
| `message` | Message 1-16 workers (`--request-file FILE`: `ownerId, messages:[{to,text,label?}], runId?`) |
| `agents`, `reports` | Inspect worker state or unread reports (`--request-file FILE`: `ownerId, runId?`) |
| `ack` | Acknowledge consumed report IDs (`--request-file FILE`: `ownerId, messageIds:[...], runId?`) |
| `sessions` | Optional `--request-file FILE`: `limit?, cursor?` |
| `session`, `updates` | `--request-file FILE`: `sessionId` (plus `from?,durationMs?,limit?` for updates) |
| `inputs` | Optional `--request-file FILE`: `id?` |

## Single-shot consultation (`cos ask`)

Prefer `agent-delegate cos ask` for one-off ChatGPT queries, sidecar research,
or follow-ups in an existing session. It checks browser extension liveness
before sending, passes `model` and `reasoningEffort` explicitly in
`POST /v1/inputs` (or omits both when `--use-chatgpt-default` is passed so
ChatGPT uses its active picker setting without switching models), does not
require `cos-bridge` or Workers, and does not depend on CoS's global
`multiAgent` defaults.

A fail-fast watchdog monitors delivery and generation across both SSE streams
and polling fallbacks: outbox failures (`failed` / `cancelled`), session
redirects (`deliveredSessionId`), pre-delivery timeouts (`--delivery-timeout`,
default 90s, with best-effort cancel), final answers emitted without `turn_end`,
periodic live-session checks, and non-success `turn_end` outcomes all surface
immediately instead of hanging until the overall timeout. If the Control API
clips a long reply at 4,000 characters, `cos ask` recovers the untruncated reply
from CoS's local session store automatically. Overall timeouts exit `124` with
`input_id`, `session_id`, and `next_from` recovery cursors—never resend an
unconfirmed turn.

## T3 Code ACP provider (`cos acp`)

`agent-delegate cos acp` exposes CoS as a standalone ACP v1 stdio server for T3
Code (`agent-delegate cos acp t3-provider` prints the `acpRegistry` local
provider entry). Sessions stay isolated from `agent-delegate`'s run store,
admission caps, and Arc dispatch. `session/new` is health-probe safe and offers
`default` (active ChatGPT picker model without model switching) plus every
unambiguous `<model>/<effort>` pair from CoS's catalog, alongside a `tools`
toggle (`off` / `on`) for streaming CoS tool calls. Prompts bind T3 threads to
CoS sessions for multi-turn continuity, prepend a compact workspace header on
the first turn, stream incremental text deltas (recovering >4,000-char replies
from CoS's local store), and support `session/cancel`, `session/list`, and
`session/load`.

## Multi-agent workers (`cos delegate`)

Worker commands (`delegate`, `message`, `agents`, `reports`, `ack`, `sessions`,
`session`, `updates`, `inputs`) forward to the separately installed `cos-bridge`
CLI on PATH. `cos-bridge` is an external JSON-lines protocol shim and does not
accept `--help` (unknown flags emit `{"error":"bridge_error"}` and exit
non-zero); use `agent-delegate cos --help` for usage.

Use a unique lowercase UUID as `ownerId` per orchestration task. Persist that
ID with the returned run ID and worker IDs; later `reports`, `message` and
`ack` calls must use the same owner. Worker task and shared context each fit
4,000 characters; spawn one to eight, message one to sixteen. Record the
chosen repository and Arc worktree, exact file scope, permission boundary,
test/acceptance criteria and report shape in the brief. Never grant a review
worker authority to integrate its own unverified changes.

## Dynamic model policy and Pro opt-in

Both `cos ask` and `cos delegate` read CoS's recently observed model catalog
without hardcoding model IDs, merging `aliases` from local `state/chat-models.json`
into live `/v1/models` snapshots whenever `observedAt` matches so ambiguous IDs
that CoS rejects with `409 model_unknown` are avoided automatically:
- Default (`--tier standard`): first unambiguous non-Pro model offering `xhigh`, at `xhigh`.
- Pro (`--tier pro` or `--allow-pro`): explicit opt-in required for any Pro
  model or `pro` reasoning effort, skipping ambiguous colliding IDs in favor of
  unambiguous entries offering `pro` effort.
- `--model <id>` / `--effort <effort>`: validated against the observed catalog;
  colliding IDs resolve to their unambiguous counterpart when one offers the
  requested effort (or fail with an actionable message naming the unambiguous
  ID). Pro targets still require `--allow-pro` or `--tier pro`.
- `--use-chatgpt-default` (`cos ask` only): omits `model` and `reasoningEffort`
  to avoid browser model-picker switching.

Because CoS's worker spawn API cannot override model per task, `cos delegate`
verifies CoS's saved Default sub-agent model and reasoning before invoking
`cos-bridge` (passing `--allow-pro` alone accepts either the observed standard
or Pro default). Refresh Available ChatGPT models after launches and migrations.
When the default model changes, spawn fresh workers for tasks that require the
new model; messaging a sleeping worker continues its existing model/session.

After a successful `delegate`, collect worker `reports`, verify claims against
source, and `ack` exactly the message IDs you consumed; reports repeat until
acknowledged. If a mutation result is uncertain, inspect `agents` and `reports`
before retrying. CoS retains broker history; `agent-delegate` does not create a
run handle, impose a process sandbox, auto-run Arc gates, or register a routed
subscription seat. The local API is a browser automation interface, not a
guarantee of unattended API access or provider quota.

The upstream CLI's own contract is at
https://github.com/abdulsalamgs/cos-bridge and its skill at
https://github.com/abdulsalamgs/cos-bridge/blob/main/skills/cos-bridge/SKILL.md.
