---
name: cos-bridge
description: Delegate to Chat On Steroids workers from any local harness through agent-delegate's optional CoS bridge.
---

# Chat On Steroids worker broker

Use `agent-delegate cos <command> --request-file <json>`. The caller decides
the work; CoS owns the browser conversations and the broker's worker state.
Read `agent-delegate cos --help` and the Chat On Steroids section of
`agent-delegate`'s manual (`docs/manual.md`) before dispatch. Do not install
tools, change CoS settings, or create ChatGPT sessions automatically when a
preflight refuses.

The separate `cos-bridge` CLI must be available on PATH. It uses CoS's Local
control API at `127.0.0.1`, the endpoint/token CoS creates in its user-data
folder, and CoS's paired ChatGPT browser. Enable Local control API, Allow
actions, and Workers explicitly in CoS. If absent, report the exact reason;
there is no fallback to Codex/Claude/API credits.

| `agent-delegate cos` command | JSON request fields |
| --- | --- |
| `health`, `status` | No request required |
| `delegate` | `ownerId, workers:[{label?,task}], context?, projectId?, runId?` |
| `message` | `ownerId, messages:[{to,text,label?}], runId?` |
| `agents`, `reports` | `ownerId, runId?` |
| `ack` | `ownerId, messageIds:[...], runId?` |
| `sessions` | `limit?, cursor?` |
| `session`, `updates` | `sessionId` (plus `from?,durationMs?,limit?` for updates) |
| `inputs` | `id?` |

Use a unique lowercase UUID as `ownerId` per orchestration task. Persist that
ID with the returned run ID and worker IDs; later `reports`, `message` and
`ack` calls must use the same owner. Worker task and shared context each fit
4,000 characters; spawn one to eight, message one to sixteen. Record the
chosen repository and Arc worktree, exact file scope, permission boundary,
test/acceptance criteria and report shape in the brief. Never grant a
review worker authority to integrate its own unverified changes.

`delegate` requires CoS's worker model to match the first non-Pro `xhigh`
entry in its recently observed model-picker order, and its worker reasoning
to be `xhigh`. The policy reads CoS's state at dispatch, without hardcoding
a model name. If it refuses, follow its explicit Settings advice; only CoS
can change the broker's worker defaults. A model whose release is newer is
not inferable from timestamps CoS doesn't supply, and the external worker API
does not support per-spawn model overrides. Refresh the account model list
after launches and migrations. Do not create a worker-shaped task through
ordinary cos-bridge `send`, which does not enforce this policy.
When the default model changes, spawn fresh workers for tasks that require the
new model; messaging a sleeping worker continues its existing model/session.

After a successful `delegate`, collect worker `reports`, verify claims against
source, and `ack` exactly the message IDs you consumed; reports repeat until
acknowledged. If a mutation result is uncertain, inspect `agents` and
`reports` before retrying. CoS retains broker history; `agent-delegate` does
not create a run handle, impose a process sandbox, auto-run Arc gates, or
register a routed subscription seat. The local API is a browser automation
interface, not a guarantee of unattended API access or provider quota.

The upstream CLI's own contract is at
https://github.com/abdulsalamgs/cos-bridge and its skill at
https://github.com/abdulsalamgs/cos-bridge/blob/main/skills/cos-bridge/SKILL.md.
