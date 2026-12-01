# agent-delegate

Launch bounded tasks on coding-agent backends, supervise their runs, and read
their recordings.

## Google Antigravity backend policy

Google Antigravity (`agy` / `antigravity`) is permitted as a first-class
execution backend subject to the Google Antigravity Additional Terms of Service
(`https://antigravity.google/terms`) and official FAQ
(`https://antigravity.google/docs/faq`):

- **Permitted integration:** Delegate bounded tasks by invoking the official,
  unmodified `agy` runtime through its supported headless CLI (`agy -p`,
  `stream-json` input/output) or ACP interfaces, using native Antigravity
  authentication exclusively.
- **Prohibited practices:**
  - Never extract, forward, pool, or independently consume Antigravity OAuth
    credentials outside the official runtime.
  - Never modify or bypass the Antigravity runtime, or repurpose it as a raw
    model or inference proxy for an external agent loop.
  - Never query undocumented internal Google service APIs, including internal
    quota or account endpoints.
  - Never rotate or pool accounts to circumvent quotas, rate limits, or policy
    enforcement.
- **Compliance and circuit breaking:** Respect rate limits, quota exhaustion,
  authentication failures, and policy suspensions. Stop automated Antigravity
  dispatch immediately on policy or Terms of Service failures pending manual
  investigation rather than retrying or switching accounts.
- **Caller-side interop:** Recognizing Antigravity as an upstream caller
  environment, scrubbing caller-private environment variables from delegated
  children, recording lineage, and reading local Antigravity recordings through
  `tapes` for `exchange` and `pickup` remain in scope.
