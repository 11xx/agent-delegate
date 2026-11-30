# agent-delegate

Launch bounded tasks on coding-agent backends, supervise their runs, and read
their recordings.

## Prohibited backend integrations

- **Do not integrate Google Antigravity (`agy` / `antigravity`) as an execution
  backend** until further notice or until the Google Antigravity Additional
  Terms of Service explicitly permit third-party agent orchestration.
  - This prohibition covers every execution path: headless CLI mode
    (`agy -p` / `--print` / `--input-format stream-json`), ACP client adapters
    (`agy acp` / `antigravity acp`), and OAuth or hosted bridges.
  - Google Antigravity's Additional Terms of Service prohibit accessing the
    service through third-party software, tools, or services under consumer
    OAuth credentials; driving Antigravity programmatically from an external
    delegation harness risks account suspension.
  - Caller-side interop stays separate and in scope: recognizing Antigravity as
    an upstream caller environment, scrubbing caller-private `ANTIGRAVITY_*`
    variables from delegated child processes, recording lineage, and reading
    native Antigravity recordings through `tapes` for `exchange` and `pickup`.
