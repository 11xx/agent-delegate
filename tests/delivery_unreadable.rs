#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::RunStore;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

/// A delivery report lists an inaccessible event-log lookup as unreadable.
/// The rejected behavior is a successful report silently omitting that run.
#[test]
fn an_inaccessible_event_log_is_reported_as_unreadable() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("delivery-unreadable-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let state = root.join("state");
    let store = RunStore::new(state.join("agent-delegate"));
    let paths = store.paths("inaccessible").unwrap();
    fs::create_dir_all(&paths.dir).unwrap();
    fs::write(&paths.events, "").unwrap();
    let absent = store.paths("absent").unwrap();
    fs::create_dir_all(&absent.dir).unwrap();

    fs::set_permissions(&paths.dir, fs::Permissions::from_mode(0o000)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["delivery", "--json"])
        .env("XDG_STATE_HOME", &state)
        .output();
    fs::set_permissions(&paths.dir, fs::Permissions::from_mode(0o700)).unwrap();
    let output = output.unwrap();
    let _ = fs::remove_dir_all(&root);

    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["unreadable"], serde_json::json!(["inaccessible"]));
    assert_eq!(report["callers"], serde_json::json!([]));
}
