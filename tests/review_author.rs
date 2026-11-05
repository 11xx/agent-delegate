#[path = "common/codex.rs"]
mod codex_fixture;
#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::{resolve_route_from, RouteRequest};
use std::{fs, path::PathBuf};

fn resolver() -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "target/review-author-fixture-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    std::os::unix::fs::symlink(
        env!("CARGO_BIN_EXE_agent-delegate"),
        root.join("agent-delegate"),
    )
    .unwrap();
    let path = root.join("agent-routing");
    executable::write_executable(
        &path,
        r#"#!/bin/sh
author=
printf '%s\n' "$@" > "$(dirname "$0")/resolve-args"
while [ $# -gt 0 ]; do
  case "$1" in --author) author=$2; shift;; esac
  shift
done
case "$author" in
  'opus-5.5#xhigh') printf '%s\n' '{"backend":"codex","effort":"xhigh","model":"gpt-6.1-sol","profile":"review","provider":"openai-codex","route_version":"fixture","stability":"stable","review":{"author":"opus-5.5#xhigh","independence":"eligible"}}';;
  'gpt-6.1-sol#xhigh') printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"review-independence","message":"author family excluded"}' >&2; exit 1;;
  'unclassified-model#xhigh') printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"review-independence","message":"cannot establish author tier"}' >&2; exit 1;;
  '') printf '%s\n' '{"backend":"codex","effort":"xhigh","model":"gpt-6.1-sol","profile":"review","provider":"openai-codex","route_version":"fixture","stability":"stable","review":{"author":null,"independence":"unverified"}}';;
  *) echo 'unexpected author' >&2; exit 1;;
esac
"#,
    );
    path
}

#[test]
fn eligible_author_is_passed_and_review_is_retained() {
    let mut request = RouteRequest::new("review", "codex");
    request.author = Some("opus-5.5#xhigh".into());
    let route = resolve_route_from(resolver(), &request).unwrap();
    assert_eq!(route.model, "gpt-6.1-sol");
    assert_eq!(route.effort, "xhigh");
    let json = serde_json::to_value(route).unwrap();
    assert_eq!(json["review"]["author"], "opus-5.5#xhigh");
    assert_eq!(json["review"]["independence"], "eligible");
}

#[test]
fn same_family_author_is_refused() {
    let mut request = RouteRequest::new("review", "codex");
    request.author = Some("gpt-6.1-sol#xhigh".into());
    let error = resolve_route_from(resolver(), &request).unwrap_err();
    assert!(error.to_string().contains("author family excluded"));
}

#[test]
fn unknown_tier_author_is_refused() {
    let mut request = RouteRequest::new("review", "codex");
    request.author = Some("unclassified-model#xhigh".into());
    let error = resolve_route_from(resolver(), &request).unwrap_err();
    assert!(error.to_string().contains("cannot establish author tier"));
}

#[test]
fn author_with_non_review_profile_is_refused() {
    let mut request = RouteRequest::new("implement", "codex");
    request.author = Some("opus-5.5#xhigh".into());
    let error = resolve_route_from(resolver(), &request).unwrap_err();
    assert!(error
        .to_string()
        .contains("--author requires --profile review"));
}

fn command(resolver: &std::path::Path) -> std::process::Command {
    let root = resolver.parent().unwrap();
    let mut path = std::ffi::OsString::from(root);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap());
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
    command
        .env("PATH", path)
        .env("XDG_STATE_HOME", root.join("state"))
        .env("CLAUDE_CONFIG_DIR", root.join("native/claude"))
        .env("CODEX_HOME", root.join("native/codex"))
        .env("PI_CODING_AGENT_DIR", root.join("native/pi"))
        .env(
            "PI_CODING_AGENT_SESSION_DIR",
            root.join("native/pi/sessions"),
        )
        .env_remove("AGENT_DELEGATE_WORKER_OWNER");
    command
}

#[test]
fn cli_refuses_authors_before_launch() {
    for (profile, author, message) in [
        ("review", "gpt-6.1-sol#xhigh", "author family excluded"),
        (
            "review",
            "unclassified-model#xhigh",
            "cannot establish author tier",
        ),
        (
            "implement",
            "opus-5.5#xhigh",
            "--author requires --profile review",
        ),
    ] {
        let resolver = resolver();
        let root = resolver.parent().unwrap();
        fs::write(root.join("brief.md"), "Review the fixture.").unwrap();
        executable::write_executable(
            &root.join("codex"),
            "#!/bin/sh\ntouch \"$(dirname \"$0\")/launched\"\n",
        );
        for mode in ["run", "resume", "fork"] {
            let mut cmd = command(&resolver);
            cmd.arg(mode);
            if mode != "run" {
                cmd.arg("fixture-session");
            }
            let output = cmd
                .args([
                    "--profile",
                    profile,
                    "--author",
                    author,
                    "--backend",
                    "codex",
                    "--sandbox",
                    "read-only",
                ])
                .arg("--repo")
                .arg(root)
                .arg("--brief")
                .arg(root.join("brief.md"))
                .output()
                .unwrap();
            assert!(!output.status.success());
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(message),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(!root.join("launched").exists());
        }
    }
}

#[test]
fn cli_records_author_and_status_and_rechecks_follow_up() {
    let resolver = resolver();
    let root = resolver.parent().unwrap();
    fs::write(root.join("brief.md"), "Review the fixture.").unwrap();
    executable::write_executable(&root.join("codex"), codex_fixture::COMPLETE);
    let output = command(&resolver)
        .args([
            "run",
            "--no-steerable",
            "--profile",
            "review",
            "--author",
            "opus-5.5#xhigh",
            "--backend",
            "codex",
            "--sandbox",
            "read-only",
        ])
        .arg("--repo")
        .arg(root)
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap();
    let wait = command(&resolver)
        .args(["wait", handle, "--timeout", "15"])
        .output()
        .unwrap();
    assert!(
        wait.status.success(),
        "{}",
        String::from_utf8_lossy(&wait.stderr)
    );
    let store = agent_delegate::RunStore::new(root.join("state/agent-delegate"));
    let meta = store.paths(handle).unwrap().read_meta().unwrap();
    assert_eq!(meta.route.author.as_deref(), Some("opus-5.5#xhigh"));
    assert_eq!(
        meta.route.review.as_ref().unwrap()["independence"],
        "eligible"
    );
    let output = command(&resolver)
        .args(["status", handle, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["signals"]["author"], "opus-5.5#xhigh");
    assert_eq!(json["signals"]["review"]["independence"], "eligible");
    let output = command(&resolver)
        .args(["status", handle])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stdout)
        .contains("author=opus-5.5#xhigh independence=eligible"));
    let refused = command(&resolver)
        .args(["follow-up", handle, "--author", "gpt-6.1-sol#xhigh"])
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("author family excluded"));
    let followed = command(&resolver)
        .args(["follow-up", handle, "--author", "opus-5.5#xhigh", "--json"])
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(
        followed.status.success(),
        "{}",
        String::from_utf8_lossy(&followed.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&followed.stdout).unwrap();
    assert_eq!(json["outcome"], "applied", "{json}");
    let child = json["new_handle"].as_str().unwrap();
    let child_meta = store.paths(child).unwrap().read_meta().unwrap();
    assert_eq!(child_meta.route.author.as_deref(), Some("opus-5.5#xhigh"));
    assert_eq!(
        child_meta.route.review.as_ref().unwrap()["independence"],
        "eligible"
    );
    let waited = command(&resolver)
        .args(["wait", child, "--timeout", "15"])
        .output()
        .unwrap();
    assert!(waited.status.success());
}

#[test]
fn review_without_author_retains_unverified_result() {
    let route = resolve_route_from(resolver(), &RouteRequest::new("review", "codex")).unwrap();
    assert!(route.author.is_none());
    assert_eq!(route.review.as_ref().unwrap()["independence"], "unverified");
}

#[test]
fn review_help_describes_author_and_unverified_independence() {
    for mode in ["run", "resume", "fork", "follow-up"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args([mode, "--help"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(help.contains("--author <MODEL#EFFORT>"), "{help}");
        assert!(help.contains("unverified"), "{help}");
    }
}

#[test]
fn queued_follow_up_rechecks_independence_at_launch() {
    let resolver = resolver();
    let root = resolver.parent().unwrap();
    fs::write(root.join("brief.md"), "Review the fixture.").unwrap();
    executable::write_executable(
        &root.join("codex"),
        r#"#!/bin/sh
cat >/dev/null
root=$(dirname "$0")
echo 'session id: 11111111-2222-4333-8444-555555555555'
touch "$root/launched"
while [ ! -f "$root/release" ]; do sleep 0.05; done
"#,
    );
    let output = command(&resolver)
        .args([
            "run",
            "--no-steerable",
            "--profile",
            "review:peer",
            "--author",
            "opus-5.5#xhigh",
            "--backend",
            "codex",
            "--sandbox",
            "read-only",
        ])
        .arg("--repo")
        .arg(root)
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap();
    let arguments = fs::read_to_string(root.join("resolve-args")).unwrap();
    assert!(arguments.contains("resolve\nreview\n"));
    assert!(arguments.contains("--variant\npeer\n"));
    let followed = command(&resolver)
        .args(["follow-up", handle, "--author", "opus-5.5#xhigh", "--json"])
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(
        followed.status.success(),
        "{}",
        String::from_utf8_lossy(&followed.stderr)
    );
    let outcome: serde_json::Value = serde_json::from_slice(&followed.stdout).unwrap();
    assert_eq!(outcome["outcome"], "accepted");
    let mixed = command(&resolver)
        .args(["follow-up", handle, "--json"])
        .arg("--brief")
        .arg(root.join("brief.md"))
        .output()
        .unwrap();
    assert!(!mixed.status.success());
    assert!(String::from_utf8_lossy(&mixed.stderr).contains("same --author"));
    executable::write_executable(&resolver, "#!/bin/sh\necho '{\"schema\":\"agent-routing-refusal/1\",\"kind\":\"review-independence\",\"message\":\"review eligibility withdrawn\"}' >&2\nexit 1\n");
    fs::write(root.join("release"), "").unwrap();
    let waited = command(&resolver)
        .args(["wait", handle, "--timeout", "15"])
        .output()
        .unwrap();
    assert!(waited.status.success());
    let store = agent_delegate::RunStore::new(root.join("state/agent-delegate"));
    let paths = store.paths(handle).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let controls: serde_json::Value =
            serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
        if controls["follow_up"][0]["outcome"] == "rejected" {
            assert!(controls["follow_up"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("review eligibility withdrawn"));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "queued author check never completed: {controls}"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_eq!(store.list_paths().unwrap().len(), 1);
}
