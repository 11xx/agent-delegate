# agent-delegate

Hand a bounded task to another coding agent, keep the run, and read what it did.

An agent that hands work to another model needs more than a subprocess. The
work should outlive the session that started it, stay inside a memory limit,
answer for itself while it runs, and leave a record of which model did what.

`agent-delegate` launches a coding-agent CLI (Claude Code, Codex, Pi or
OpenCode) as a detached run and prints a handle. Any session can then wait on
that handle, read the run's conversation, steer it, resume it or cancel it.
The model and effort come from a routing profile the caller names, resolved
by `agent-routing`, so a prohibited model tier is refused before anything
starts.

A run is plain files in a state directory, supervised outside the caller's
process: closing the terminal or the harness that started it does not stop
it. Each run is admitted against a memory budget and, where the host offers
one, bounded by a cgroup limit.

## Install

```sh
cargo install --git https://github.com/11xx/agent-delegate --locked
```

Linux only: supervision and memory limits rest on systemd user scopes and
cgroups. From a checkout, run `cargo install --path . --locked`; the pinned
toolchain is Rust 1.97. At run time it needs `agent-routing` on `PATH` and
the CLI of each backend it is asked to use, already signed in.

## Hand off a task

```sh
agent-delegate run --profile implement --backend codex \
  --repo . --brief brief.md            # starts the run, prints its handle, returns

agent-delegate wait HANDLE             # block until it ends; exits with its status
agent-delegate exchange HANDLE         # the conversation so far
agent-delegate steer HANDLE --message "Cover the empty input too."
agent-delegate resume --brief next.md HANDLE   # continue the same backend session
agent-delegate cancel HANDLE
```

`--profile` names the shape of the work and `--backend` the CLI that does it;
routing picks the model. `--memory-max 8G` sets the run's limit, and
`--arc --change ID` records the dispatch in [arc](https://github.com/11xx/arc).

## See runs as threads in T3 Code

```sh
agent-delegate acp t3-provider         # prints a provider entry for T3 Code's settings
```

With that entry in place T3 Code lists the routes as models. A task
delegated to the provider starts a run and appears as a child thread: live
output, a Stop that cancels the run, and later messages that steer or resume
it. The first line of the task can carry `run`'s own flags, such as
`agent-delegate: run --repo PATH --memory-max 8G`.

## Where the rest is

`agent-delegate` with no arguments prints the workflow guide, and every
command has `--help`. [docs/manual.md](docs/manual.md) is the reference: run
lifetime, memory admission, managed swarms of lanes (`swarm`), the terminal
dashboard (`dash`), the T3 front and the run store.

Session recordings are read through [tapes](https://github.com/11xx/tapes).

## License

Public domain, under the [Unlicense](UNLICENSE).
