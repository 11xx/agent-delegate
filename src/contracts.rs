pub fn backend_contracts() -> &'static str {
    r#"agent-delegate owns backend invocation mechanics only. The caller selects a
task profile and whether to start, resume, or fork; agent-routing owns route
policy, harness-status owns liveness, and tapes owns transcript recovery.

codex
  Fresh: codex exec -s <sandbox> -C <repo> -m <model>
         -c model_reasoning_effort="<effort>" [-o <report>] -
  The sandbox is mandatory: read-only or workspace-write. The repository is
  supplied with -C and the brief is supplied on stdin through the final '-'.
  Global flags must precede resume or fork. Resume accepts an id or --last;
  fork accepts an id. The effort value contains literal double quotes because
  it is a TOML setting. The session id is printed in a 'session id:' header.

pi
  Fresh: pi -p --provider <provider> --model <model> --thinking <effort>
        --session-id <caller-minted-id> [isolation flags] <prompt>
  Pi has no -C flag, so the child cwd is the repository. --provider is always
  explicit because model names can be ambiguous across providers. Read-only
  mode adds --tools read,grep,find,ls; write mode has full user access because
  Pi has no OS sandbox. Clean-room mode is opt-in and adds --no-extensions,
  --no-skills, and --no-context-files. Resume uses --session; fork uses
  --fork. The default loads extensions, skills, and context files.

opencode
  Fresh: opencode run --dir <repo> -m <provider>/<model>
            --variant <effort> <prompt>
  --dir owns the repository path, so the child cwd remains unset. Resume uses
  --session <id>; fork uses --session <id> --fork. --variant is copied without
  validation, and an invalid value silently falls back to a default. The
  OpenCode Go precondition is that `opencode auth list` contains OpenCode Go.
  OpenCode has no OS sandbox; an unfenced write run has full user access.

cross-cutting
  Usage-limit and authentication failures are terminal: relay the error and
  stop without retrying or switching providers or models. CPU time is not a
  liveness signal because healthy network-bound runs can idle; judge progress
  from output and the backend's own session file. Logs and scratch belong
  under $HOME, never /tmp, which is a shared 16 GiB tmpfs.

run lifecycle
  `run` resolves a route, stores a copy of the brief, and returns a sortable
  handle immediately. State lives under
  `${XDG_STATE_HOME:-$HOME/.local/state}/agent-delegate/runs/<handle>/` with
  `meta.json`, `log`, `brief`, an optional Codex `report`, and `exit`.
  A Rust supervisor owns the backend child; the child starts a new Unix session,
  inherits the recorded cwd, and has merged stdout/stderr appended to `log`.
  `status` reports process, log, first-output, harness-status, backend-session,
  and exit signals separately. A live process is not proof of progress.
  `wait` never kills a child, including when its first-output deadline expires.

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
  recorded as terminal reasons in `exit`. Reset information is retained when
  the backend prints it. No terminal error causes a retry or route switch.
"#
}
