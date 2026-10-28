//! The CoS worker broker is external: verify the bridge boundary without
//! sending real ChatGPT messages or borrowing the operator's browser session.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    data: PathBuf,
    calls: PathBuf,
}

impl Fixture {
    fn new(with_bridge: bool) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/cos-bridge-fixtures-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let data = root.join("data");
        let calls = root.join("calls");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(data.join("state")).unwrap();
        if with_bridge {
            executable::write_executable(
                &bin.join("cos-bridge"),
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$COS_CALLS\"\nprintf '{\"accepted\":true}\\n'\nexit \"${COS_EXIT:-0}\"\n",
            );
        }
        Self {
            root,
            bin,
            data,
            calls,
        }
    }

    fn catalog(&self, age_ms: u64) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let catalog = serde_json::json!({
            "observedAt": now_ms - age_ms,
            "models": [
                {"id":"next-pro","label":"Next Pro","efforts":["pro"]},
                {"id":"next","label":"Next","efforts":["none","medium","xhigh"]},
                {"id":"previous","label":"Previous","efforts":["xhigh"]}
            ]
        });
        fs::write(
            self.data.join("state/chat-models.json"),
            catalog.to_string(),
        )
        .unwrap();
    }

    fn settings(&self, model: &str, reasoning: &str) {
        fs::write(
            self.data.join("config.json"),
            serde_json::json!({"multiAgent": {"defaultModel": model, "defaultReasoning": reasoning}}).to_string(),
        ).unwrap();
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(args)
            .env("PATH", &self.bin)
            .env("COS_CALLS", &self.calls)
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[test]
fn missing_cli_is_a_clear_refusal_without_installing_anything() {
    let fixture = Fixture::new(false);
    let output = fixture.run(&["cos", "health"]);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("cos-bridge is not installed"), "{error}");
    assert!(error.contains("never installs"), "{error}");
}

#[test]
fn read_commands_pass_through_to_the_installed_cli() {
    let fixture = Fixture::new(true);
    let output = fixture.run(&["cos", "health"]);
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "{\"accepted\":true}\n"
    );
    assert_eq!(fs::read_to_string(&fixture.calls).unwrap(), "health\n");
}

#[test]
fn a_worker_spawn_refuses_automatic_or_stale_defaults_without_a_message() {
    let fixture = Fixture::new(true);
    fixture.catalog(0);
    fixture.settings("", "");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("Next (next) at xhigh"), "{error}");
    assert!(error.contains("No worker was created"), "{error}");
    assert!(!fixture.calls.exists());

    fixture.settings("previous", "xhigh");
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(!fixture.calls.exists());
}

#[test]
fn a_matched_dynamic_model_and_effort_pass_to_cos_bridge_unchanged() {
    let fixture = Fixture::new(true);
    fixture.catalog(0);
    fixture.settings("next", "xhigh");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        fs::read_to_string(&fixture.calls).unwrap(),
        format!(
            "delegate\n--request-file\n{}\n--data-dir\n{}\n",
            request.display(),
            fixture.data.display()
        )
    );
}

#[test]
fn old_model_catalog_requires_refresh_instead_of_guessing() {
    let fixture = Fixture::new(true);
    fixture.catalog(4 * 24 * 60 * 60 * 1000);
    fixture.settings("next", "xhigh");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("older than 72 hours"));
    assert!(!fixture.calls.exists());
}

#[test]
fn exit_code_from_bridge_is_preserved() {
    let fixture = Fixture::new(true);
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["cos", "health"])
        .env("PATH", &fixture.bin)
        .env("COS_CALLS", &fixture.calls)
        .env("COS_EXIT", "17")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(17));
}
