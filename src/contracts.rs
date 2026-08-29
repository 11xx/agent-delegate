pub fn backend_contracts() -> &'static str {
    r#"agent-delegate owns backend invocation mechanics only. The caller selects a
task profile and whether to start, resume, or fork; agent-routing owns route
policy, harness-status owns registry observations, and tapes owns transcript
recovery.

codex
  Fresh: codex exec -s <sandbox> -C <repo>
         [--add-dir <git-common-dir>] -m <model>
         -c model_reasoning_effort="<effort>" [-o <report>] -
  The sandbox is mandatory: read-only or workspace-write. The repository is
  supplied with -C and the brief is supplied on stdin through the final '-'.
  A workspace-write linked worktree receives exactly one canonical Git common
  directory through --add-dir so Git refs, objects, locks, and Arc state remain
  writable. Read-only runs and ordinary repositories whose Git directory is
  inside the workspace receive no additional root. Global flags must precede
  resume or fork. Resume accepts an id or --last; fork accepts an id. The
  same root decision applies to fresh, raw-session, and stored-handle
  follow-ups. The effort value contains literal double quotes because it is a
  TOML setting. The session id is printed in a 'session id:' header.

pi
  Fresh: pi -p --provider <provider> --model <model> --thinking <effort>
        --session-id <caller-minted-id> [isolation flags] <prompt>
  Pi has no -C flag, so the child cwd is the repository. --provider is always
  explicit because model names can be ambiguous across providers. When
  --sandbox is omitted, implement and execute use write mode and every other
  profile uses --tools read,grep,find,ls. An explicit --sandbox override wins;
  a mismatch is warned before launch. Write mode has full user access because
  Pi has no OS sandbox. Clean-room mode is opt-in and adds --no-extensions,
  --no-skills, and --no-context-files. Resume uses --session; fork uses
  --fork. Every invocation excludes the subagent tool with --exclude-tools
  subagent while default extensions remain loaded for registry reporting. The
  default also loads skills and context files.

opencode
  Fresh: opencode run --dir <repo> -m <provider>/<model>
            --variant <effort> <prompt>
  --dir owns the repository path, so the child cwd remains unset. Resume uses
  --session <id>; fork uses --session <id> --fork. Effort is a variant, and a
  variant a model does not declare is a hard error rather than a fallback:
  measured on the v2 binary, every effort name is refused for a model whose
  definition carries no variants, so such a model is reachable only at its
  default effort and a route naming any other effort cannot be honoured here.
  The v1 binary was not measured for this because its configuration currently
  fails to parse. The OpenCode Go precondition is that `opencode auth list`
  contains OpenCode Go. OpenCode has no OS sandbox; an unfenced write run has
  full user access.

cross-cutting
  Usage-limit and authentication failures are terminal: relay the error and
  stop without retrying or switching providers or models. Detection requires a
  failed child exit plus a backend error channel, never arbitrary successful
  run prose. Codex contributes its failed exit and final report/error lines;
  Pi and OpenCode contribute their failed exit and trailing merged log lines
  because their non-interactive output has no separate retained error channel.
  CPU time and process state are not liveness signals because healthy
  network-bound runs can idle;
  the first artifact is any log bytes, backend session file, or matching
  harness-status registry entry. Logs and scratch belong under $HOME, never
  /tmp, which is a shared 16 GiB tmpfs.

registry reporting
  Codex and Pi report their non-interactive runs to harness-status. Claude does
  not report its non-interactive runs. Other backends have an unknown reporting
  expectation, so absence from the registry is evidence of a missing run only
  for Codex or Pi.

run lifecycle
  `run` resolves a route, stores a copy of the brief, and returns a sortable
  handle immediately. State lives under
  `${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/runs/<handle>/` with
  `meta.json`, `log`, `brief`, an optional Codex `report`, and `exit`.
  A Rust supervisor owns the backend child; the child starts a new Unix session,
  inherits the recorded cwd, and has merged stdout/stderr appended to `log`.
  The first-artifact deadline defaults to 90 seconds for each supported backend
  and can be overridden with `--first-output-timeout`. `status` reports process,
  log, first-artifact, harness-status, backend-session, and exit signals
  separately, including the first artifact and its observation time or the
  silence against the deadline. A live process is not proof of progress.
  Registry matches are typed: a session-ID match is reliable identity and a
  cwd match is only a guess. `wait --on-stall report` is the default;
  `--on-stall kill` is an explicit caller decision when no first artifact
  appears by the deadline. `wait --follow` streams the retained log while the
  dispatcher waits and stops when its exit record appears.

rerouting
  A run with no first artifact by its deadline never started and may be killed
  and rerun. Once any first artifact appears, the run started and is never
  restarted by this tool. `rerun <handle>` resolves its route afresh, keeps the
  stored brief, and records links to the original and new handles; it never
  selects a fallback route on its own.

preconditions
  Codex refuses a run without an explicit `read-only` or `workspace-write`
  sandbox. Pi defaults to its read-only tool allowlist; a write-capable Pi run
  requires an explicit `--repo` because Pi has no OS sandbox. OpenCode refuses
  unless `opencode auth list` contains `OpenCode Go`, and its lack of an OS
  sandbox means `--sandbox` is not accepted.

follow-ups
  `resume` and `fork` accept a stored handle or a raw session id. A handle
  reuses its recorded backend, route, cwd, and isolation; a raw id requires
  both `--backend` and `--profile`. Each follow-up receives a new run
  directory and records `parent_handle` when it came from the store.

terminal output
  Authentication and usage-limit markers, including Pi's
  `refresh_token_invalidated` and Codex's `You've hit your usage limit`, are
  recorded as terminal reasons in `exit` only after the child exits non-zero.
  Codex is checked in its final report and trailing error log; Pi and OpenCode
  are checked in their trailing merged log. Reset information is retained when
  the backend prints it. No terminal error causes a retry or route switch.
"#
}
