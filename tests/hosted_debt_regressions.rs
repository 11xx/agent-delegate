//! Hosted reservations and waiting remain bounded when retained state is unavailable.
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/hosted-debt-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        for directory in ["bin", "checkout"] {
            fs::create_dir_all(root.join(directory)).unwrap();
        }
        executable::write_executable(
            &root.join("bin/agent-routing"),
            r##"#!/bin/sh
printf '{"backend":"claude","effort":"low","model":"fixture-model","profile":"implement","provider":"fixture","route_version":"fixture","stability":"stable"}\n'
"##,
        );
        executable::write_executable(
            &root.join("bin/agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(
            &root.join("adapter"),
            r##"#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
printf '%s\n' "$2" >> "$root/calls"
command=$2
request=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    --request-id) request=$2; shift 2 ;;
    *) shift ;;
  esac
done
case "$command" in
  create) printf '{"outcome":"created","request_id":"%s","session_id":"cse_fixture"}\n' "$request" ;;
  observe) printf '{"schema":"agent-remote-hosted-provider/1","command":"session observe","outcome":"observed","session_id":"cse_fixture","session":{"session_status":"idle"},"events":[{"seq":1,"kind":"input"},{"seq":2,"kind":"result","result":{"is_error":false}}],"cursor":2,"complete":true}\n' ;;
  *) exit 65 ;;
esac
"##,
        );
        let brief = b"Perform the fixture task.\n";
        fs::write(root.join("brief"), brief).unwrap();
        let dispatch = json!({
            "schema": "agent-remote-hosted-dispatch/1",
            "repository": {},
            "source": {
                "revision": "0".repeat(40), "tree": "1".repeat(40),
                "input_ref": "refs/heads/input", "result_ref": "refs/heads/result"
            },
            "packet": {},
            "task": {"receipt_path": "receipt.json", "opening_message": {"sha256": format!("{:x}", Sha256::digest(brief))}},
            "authority": {"publication": "none"},
            "route": {"model": "fixture-model", "effort": "low"},
            "budget": {}, "environment": {}, "prepared": {}
        });
        fs::write(root.join("dispatch.json"), dispatch.to_string()).unwrap();
        Self { root }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(self.root.join("bin"));
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .current_dir(self.root.join("checkout"))
            .env("PATH", path)
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"));
        for variable in [
            "CODEX_THREAD_ID",
            "CLAUDE_CODE_SESSION_ID",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
        ] {
            command.env_remove(variable);
        }
        command
    }

    fn launch(&self) -> Output {
        self.command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--hosted",
            ])
            .arg("--brief")
            .arg(self.root.join("brief"))
            .arg("--dispatch")
            .arg(self.root.join("dispatch.json"))
            .arg("--hosted-adapter")
            .arg(self.root.join("adapter"))
            .arg("--repo")
            .arg(self.root.join("checkout"))
            .output()
            .unwrap()
    }

    fn dispatched(&self) -> String {
        let output = self.launch();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned()
    }

    fn calls(&self, command: &str) -> usize {
        fs::read_to_string(self.root.join("calls"))
            .unwrap()
            .lines()
            .filter(|line| *line == command)
            .count()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

/// Claim: unreadable hosted metadata preserves the dispatch reservation.
/// Rejects sending another provider create after losing the first run's state.
#[test]
fn unreadable_hosted_metadata_never_releases_a_dispatch() {
    for contents in [Some("{"), None] {
        let fixture = Fixture::new();
        let handle = fixture.dispatched();
        let meta = fixture
            .root
            .join("state/agent-delegate/runs")
            .join(&handle)
            .join("meta.json");
        match contents {
            Some(contents) => fs::write(meta, contents).unwrap(),
            None => fs::remove_file(meta).unwrap(),
        }
        let output = fixture.launch();
        assert!(!output.status.success(), "{output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("cannot establish dispatch ownership"),
            "{error}"
        );
        assert!(error.contains(&handle), "{error}");
        assert_eq!(fixture.calls("create"), 1);
    }
}

/// Claim: an incomplete local allocation has no hosted dispatch to reserve.
/// Rejects blocking hosted launches on unrelated run directories without a
/// retained dispatch record.
#[test]
fn an_incomplete_local_run_does_not_block_hosted_dispatch() {
    let fixture = Fixture::new();
    fs::create_dir_all(
        fixture
            .root
            .join("state/agent-delegate/runs/local-incomplete"),
    )
    .unwrap();
    fixture.dispatched();
    assert_eq!(fixture.calls("create"), 1);
}

/// Claim: an expired hosted wait starts no provider observation, while a
/// retained final state remains collectable. Rejects a zero timeout that
/// sends an observe request and returns its result instead of timing out.
#[test]
fn an_expired_hosted_wait_starts_no_observe_request() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched();
    let output = fixture
        .command()
        .args(["wait", &handle, "--timeout", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(124), "{output:?}");
    assert_eq!(fixture.calls("observe"), 0);
    let status = fixture
        .command()
        .args(["status", &handle, "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["state"], "dispatched");
    let ended = fixture.command().args(["wait", &handle]).output().unwrap();
    assert_eq!(ended.status.code(), Some(0), "{ended:?}");
    let collected = fixture
        .command()
        .args(["wait", &handle, "--timeout", "0"])
        .output()
        .unwrap();
    assert_eq!(collected.status.code(), Some(0), "{collected:?}");
    assert_eq!(fixture.calls("observe"), 1);
}
