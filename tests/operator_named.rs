//! `--operator-named`: a directed tuple routing does not seat runs because the
//! operator named it, is recorded as operator-named rather than as an
//! experiment, and keeps that opt-in across resume, fork and rerun. A
//! stability refusal names only the opt-ins the refused command accepts.
//!
//! The fixture's `agent-routing` answers `validate` the way the routing CLI
//! does for an unseated tier: it refuses without an opt-in, advising both of
//! its flags, and accepts either one. Nothing here names a roster model.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const CODEX_SESSION: &str = "4c1d2e3f-5a6b-4c7d-8e9f-0a1b2c3d4e5f";

/// The routing CLI's stability refusal for a directed tier it does not seat,
/// advising both of its opt-ins.
const ROUTING: &str = r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$ROUTING_CALLS"
verb=$1
shift
model= effort= provider= profile= backend= reason=
experimental=false named=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --model) model=$2; shift 2 ;;
    --effort) effort=$2; shift 2 ;;
    --provider) provider=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    --reason) reason=$2; shift 2 ;;
    --allow-experimental) experimental=true; shift ;;
    --operator-named) named=true; shift ;;
    *) shift ;;
  esac
done
if [ "$verb" = resolve ]; then
  printf '%s\n' '{"backend":"codex","effort":"low","model":"resolved-model-1","profile":"implement","provider":"fixture-provider","route_version":"fixture-resolved","stability":"stable"}'
  exit 0
fi
stability=experimental kind=operator-directed
# The seated tier stays a stable escalation until the policy change unseats it.
if [ "$model" = seated-model-1 ] && [ ! -f "$ROUTING_POLICY_CHANGE" ]; then
  stability=stable kind=operator-escalation
fi
if [ "$stability" != stable ] && [ "$experimental" = false ] && [ "$named" = false ]; then
  message="operator-directed selection of '$model' at '$effort' is not a seated escalation of '$profile' on '$backend'; seated efforts for '$model' on '$profile'/'$backend'/'$provider': high; pass --allow-experimental to opt in, or --operator-named when the operator named this exact tuple"
  printf 'agent-routing: cannot validate operator-directed selection: %s\n' "$message" >&2
  printf '{"schema":"agent-routing-refusal/1","kind":"stability","message":"%s","override":"--allow-experimental"}\n' "$message" >&2
  exit 1
fi
[ "$named" = false ] || experimental=true
printf '%s\n' "{\"allow_cross_pool\":false,\"allow_experimental\":$experimental,\"backend\":\"$backend\",\"backend_model\":\"$model\",\"base_profile\":\"$profile\",\"canonical_model\":\"$model\",\"direction\":\"upgrade\",\"effort\":\"$effort\",\"model\":\"$model\",\"operator_named\":$named,\"profile\":\"$profile\",\"provider\":\"$provider\",\"reason\":\"$reason\",\"rostered\":false,\"route_version\":\"fixture-direct\",\"selection_kind\":\"$kind\",\"stability\":\"$stability\"}"
"#;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
    routing_calls: PathBuf,
    backend_calls: PathBuf,
    policy_change: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/operator-named-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        for dir in [&bin, &state, &task] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(
            &bin.join("codex"),
            format!(
                r#"#!/bin/sh
cat > /dev/null
printf '%s\n' "$*" >> "$CODEX_CALLS"
[ "${{CODEX_SILENT:-0}}" = 1 ] || printf 'session id: {CODEX_SESSION}\n'
exit 0
"#
            ),
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "Do the operator-named fixture task.\n").unwrap();
        Self {
            routing_calls: root.join("routing-calls"),
            backend_calls: root.join("backend-calls"),
            policy_change: root.join("policy-change"),
            root,
            bin,
            state,
            task,
            brief,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("ROUTING_CALLS", &self.routing_calls)
            .env("ROUTING_POLICY_CHANGE", &self.policy_change)
            .env("CODEX_CALLS", &self.backend_calls)
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    /// A directed `run` of `model` at `effort` with no opt-in.
    fn directed(&self, model: &str, effort: &str) -> Command {
        let mut command = self.command();
        command
            .args([
                "run",
                "--no-steerable",
                "--profile",
                "implement",
                "--backend",
                "codex",
            ])
            .args(["--sandbox", "read-only"])
            .args(["--model", model, "--effort", effort])
            .args(["--provider", "fixture-provider"])
            .args(["--reason", "the operator named this tuple"])
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    fn launch(&self, command: &mut Command) -> String {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        handle(&output)
    }

    fn follow(&self, verb: &str, handle: &str) -> Command {
        let mut command = self.command();
        command
            .args([verb, handle, "--no-steerable"])
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    fn route(&self, handle: &str) -> serde_json::Value {
        let path = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        let meta: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        meta["route"].clone()
    }

    /// The `validate` calls routing received, oldest first.
    fn validations(&self) -> Vec<String> {
        fs::read_to_string(&self.routing_calls)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with("validate "))
            .map(str::to_owned)
            .collect()
    }

    fn run_count(&self) -> usize {
        fs::read_dir(self.state.join("agent-delegate/runs")).map_or(0, |dir| dir.count())
    }

    /// Wait until the backend has run `count` times, so a follow-up reads a
    /// parent whose session id has reached its record.
    fn wait_for_backend(&self, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            let calls = fs::read_to_string(&self.backend_calls).unwrap_or_default();
            if calls.lines().count() >= count {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("the backend never ran {count} times");
    }

    fn wait_for_session(&self, handle: &str) {
        let path = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if fs::read_to_string(&path).is_ok_and(|meta| meta.contains(CODEX_SESSION)) {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("the fake backend session id never reached the run record");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn handle(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| panic!("no handle in {stdout:?}"))
        .trim()
        .to_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Claim: `run --operator-named` passes routing's operator-named opt-in for
/// an unseated directed tier, launches it, and records the route as
/// operator-named. Rejects a run that only reaches the tier through
/// `--allow-experimental`, or that drops the opt-in from its record.
#[test]
fn an_operator_named_unseated_tier_runs_and_is_recorded_as_operator_named() {
    let fixture = Fixture::new();
    let output = fixture
        .directed("named-model-1", "low")
        .arg("--operator-named")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(stdout.contains("operator_named: true"), "{stdout}");
    let route = fixture.route(&handle(&output));
    assert_eq!(route["operator_named"], true, "{route}");
    assert_eq!(route["selection_kind"], "operator-directed");
    assert_eq!(route["canonical_model"], "named-model-1");
    let validations = fixture.validations();
    assert_eq!(validations.len(), 1, "{validations:?}");
    assert!(
        validations[0].contains("--operator-named"),
        "{validations:?}"
    );
    assert!(
        !validations[0].contains("--allow-experimental"),
        "the experimental opt-in is not what admitted the tier: {validations:?}"
    );
}

/// Claim: the experimental opt-in records no operator naming, so the two
/// opt-ins stay distinguishable in the record. Rejects a record that calls
/// every unseated directed run operator-named.
#[test]
fn an_experimental_unseated_tier_is_not_recorded_as_operator_named() {
    let fixture = Fixture::new();
    let handle = fixture.launch(
        fixture
            .directed("named-model-1", "low")
            .arg("--allow-experimental"),
    );
    let route = fixture.route(&handle);
    assert!(route.get("operator_named").is_none(), "{route}");
    assert_eq!(route["stability"], "experimental");
}

/// Claim: without an opt-in the unseated tier is refused before launch, and
/// the refusal names `--operator-named` beside `--allow-experimental`, both of
/// which `run` accepts. Rejects a refusal that offers no way to say the
/// operator named the tuple.
#[test]
fn an_unseated_tier_without_an_opt_in_is_refused_naming_operator_named() {
    let fixture = Fixture::new();
    let output = fixture.directed("named-model-1", "low").output().unwrap();
    assert!(!output.status.success());
    let stderr = stderr(&output);
    assert!(stderr.contains("(stability)"), "{stderr}");
    assert!(stderr.contains("--operator-named"), "{stderr}");
    assert!(stderr.contains("--allow-experimental"), "{stderr}");
    assert_eq!(fixture.run_count(), 0, "a refused launch created a run");
    assert!(!fixture.backend_calls.exists(), "the backend launched");
}

/// Claim: a resume and a fork of an operator-named run revalidate its tuple
/// with `--operator-named` and record it again. Rejects a follow-up that
/// revalidates as an experiment or loses the opt-in.
#[test]
fn follow_ups_of_an_operator_named_run_keep_the_opt_in() {
    let fixture = Fixture::new();
    let parent = fixture.launch(
        fixture
            .directed("named-model-1", "low")
            .arg("--operator-named"),
    );
    fixture.wait_for_session(&parent);
    for verb in ["resume", "fork"] {
        let child = fixture.launch(&mut fixture.follow(verb, &parent));
        assert_eq!(fixture.route(&child)["operator_named"], true, "{verb}");
    }
    let validations = fixture.validations();
    assert_eq!(validations.len(), 3, "{validations:?}");
    for validation in &validations {
        assert!(validation.contains("--operator-named"), "{validations:?}");
        assert!(
            !validation.contains("--allow-experimental"),
            "{validations:?}"
        );
    }
}

/// Claim: a stored handle whose recorded tier routing has since unseated
/// takes `--operator-named` on resume without naming its tuple again, and
/// without it the refusal names only `--operator-named`, the one opt-in a
/// stored follow-up accepts. Rejects advice naming `--allow-experimental`,
/// which a stored handle refuses.
#[test]
fn a_stored_follow_up_of_an_unseated_tier_is_offered_only_operator_named() {
    let fixture = Fixture::new();
    let parent = fixture.launch(&mut fixture.directed("seated-model-1", "xhigh"));
    fixture.wait_for_session(&parent);
    fs::write(&fixture.policy_change, "unseated\n").unwrap();

    let refused = fixture.follow("fork", &parent).output().unwrap();
    assert!(!refused.status.success());
    let message = stderr(&refused);
    assert!(message.contains("(stability)"), "{message}");
    assert!(message.contains("--operator-named"), "{message}");
    assert!(!message.contains("--allow-experimental"), "{message}");
    assert_eq!(fixture.run_count(), 1, "a refused fork created a run");

    let resumed = fixture.launch(fixture.follow("resume", &parent).arg("--operator-named"));
    let route = fixture.route(&resumed);
    assert_eq!(route["operator_named"], true, "{route}");
    assert_eq!(route["canonical_model"], "seated-model-1");
}

/// Claim: `rerun --operator-named` revalidates a directed run's recorded
/// tuple with the opt-in and records it, and a rerun refused without it is
/// told only about `--operator-named`, since `rerun` has no experimental
/// opt-in. Rejects advice naming a flag `rerun` cannot pass.
#[test]
fn a_rerun_of_an_unseated_tier_takes_operator_named() {
    let fixture = Fixture::new();
    let first = fixture.launch(
        fixture
            .directed("seated-model-1", "xhigh")
            .args(["--first-output-timeout", "0"])
            .env("CODEX_SILENT", "1"),
    );
    fixture.wait_for_backend(1);
    fs::write(&fixture.policy_change, "unseated\n").unwrap();

    let refused = fixture
        .command()
        .args(["rerun", "--no-steerable", &first])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let message = stderr(&refused);
    assert!(message.contains("(stability)"), "{message}");
    assert!(message.contains("--operator-named"), "{message}");
    assert!(!message.contains("--allow-experimental"), "{message}");

    let rerun = fixture.launch(fixture.command().args([
        "rerun",
        "--no-steerable",
        &first,
        "--operator-named",
    ]));
    let route = fixture.route(&rerun);
    assert_eq!(route["operator_named"], true, "{route}");
    assert_eq!(route["canonical_model"], "seated-model-1");
}

/// Claim: `--operator-named` without a directed tuple is refused before any
/// routing call, and alongside `--allow-experimental` it is a usage error.
/// Rejects silently resolving a profile while claiming the operator named a
/// tuple.
#[test]
fn operator_named_requires_a_directed_tuple_and_excludes_the_experimental_opt_in() {
    let fixture = Fixture::new();
    let resolved = fixture
        .command()
        .args([
            "run",
            "--no-steerable",
            "--profile",
            "implement",
            "--backend",
            "codex",
        ])
        .args(["--sandbox", "read-only", "--operator-named"])
        .arg("--repo")
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(!resolved.status.success());
    assert!(
        stderr(&resolved).contains("--operator-named names a directed tuple"),
        "{}",
        stderr(&resolved)
    );
    assert!(!fixture.routing_calls.exists(), "routing was consulted");

    let both = fixture
        .directed("named-model-1", "low")
        .args(["--operator-named", "--allow-experimental"])
        .output()
        .unwrap();
    assert_eq!(both.status.code(), Some(2), "{}", stderr(&both));
    assert!(
        stderr(&both).contains("cannot be used with"),
        "{}",
        stderr(&both)
    );
    assert_eq!(fixture.run_count(), 0);
}
