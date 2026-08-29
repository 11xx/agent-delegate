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
  under $HOME, never /tmp, which is a shared 16 GiB tmpfs. Process execution,
  run storage, logs, and lifecycle status are outside the current core.
"#
}
