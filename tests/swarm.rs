#[path = "common/swarm_fixture.rs"]
mod fixture;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use fixture::Fixture;
use serde_json::json;

/// A malformed queue must refuse before any backend launch or retained swarm.
#[test]
fn manifest_rejects_duplicate_owners_cycles_and_missing_subjects_before_dispatch() {
    let f = Fixture::new();
    let mut a = f.lane("a", "success");
    let mut b = f.lane("b", "success");
    a["items"] = json!(["same-item"]);
    b["items"] = json!(["same-item"]);
    let mut m = f.write(vec![a, b]);
    let output = f
        .command()
        .args(["swarm", "validate"])
        .arg(&f.manifest)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("belongs to both"));
    m["lanes"][1]["items"] = json!([]);
    m["lanes"][0]["depends_on"] = json!(["b"]);
    m["lanes"][1]["depends_on"] = json!(["a"]);
    f.write_value(&m);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("cycle"));
    m["lanes"][0]["depends_on"] = json!([]);
    m["lanes"][1]["depends_on"] = json!([]);
    m["lanes"][0]["subject"] = json!({});
    f.write_value(&m);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("exactly one Arc subject"));
    assert!(!f.root.join("activity.jsonl").exists());
    assert!(!f.root.join("state/agent-delegate/swarms/fixture").exists());
}

/// Validating all routes is read-only, and explicit quota burn needs two opt-ins.
#[test]
fn route_validation_does_not_dispatch_and_quota_burn_needs_start_opt_in() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "success")]);
    let output = f
        .command()
        .args(["swarm", "validate"])
        .arg(&f.manifest)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["routes"]["a"]["model"], "fixture-model");
    assert!(!f.root.join("state/agent-delegate/swarms/fixture").exists());
    m["quota_burn"] = json!(true);
    f.write_value(&m);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--allow-quota-burn"));
    assert!(!f.root.join("activity.jsonl").exists());
}

/// Schema/id failures cannot write outside the swarm's state namespace.
#[test]
fn unsupported_schema_and_path_ids_refuse_without_state() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "success")]);
    m["schema"] = json!("agent-delegate-swarm/99");
    f.write_value(&m);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported swarm schema"));
    m["schema"] = json!("agent-delegate-swarm/1");
    m["id"] = json!("../escape");
    f.write_value(&m);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("ASCII"));
    assert!(!f.root.join("activity.jsonl").exists());
}

/// A declared allowance threshold includes finish reserve and stops before dispatch.
#[test]
fn allowance_threshold_preserves_queued_handoffs_and_reports_them() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "success")]);
    m["allowance"] = json!({"probe":["/bin/echo","{\"used_percent\":75}"],"stop_percent":80,"reserve_percent":10});
    f.write_value(&m);
    let output = f.start();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(f.state()["quota_stop"]
        .as_str()
        .unwrap()
        .contains("allowance threshold"));
    assert!(!f.root.join("activity.jsonl").exists());
    let output = f.invoke(&["swarm", "report", "fixture"]);
    assert!(output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["schema"], "agent-delegate-swarm-report/1");
    assert_eq!(report["all_runs_exited_zero"], false);
    assert_eq!(report["lanes"][0]["handoff_required"], true);
    assert_eq!(report["lanes"][0]["subject"]["change"], "fixture-a");
}

/// Claim: with routing off, a swarm lane freezes the directed values it
/// names as given, with no routing version, a lane naming nothing freezes
/// none, and a lane naming a variant is refused. Rejects lanes resolved
/// through the routing on PATH, or a variant silently dropped.
#[test]
fn unrouted_lanes_freeze_their_named_values_and_refuse_a_variant() {
    let f = Fixture::new();
    let mut directed = f.lane("a", "success");
    directed["directed"] = json!({"model":"fixture-named","effort":"high",
        "provider":"fixture-provider","reason":"operator named"});
    f.write(vec![directed, f.lane("b", "success")]);
    let output = f
        .command()
        .args(["swarm", "validate", "--routing", "off"])
        .arg(&f.manifest)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["routes"]["a"],
        json!({"model":"fixture-named","effort":"high","provider":"fixture-provider"})
    );
    assert_eq!(value["routes"]["b"], json!({}));

    let mut variant = f.lane("c", "success");
    variant["variant"] = json!("fixture-variant");
    f.write(vec![variant]);
    let output = f
        .command()
        .args(["swarm", "validate", "--routing", "off"])
        .arg(&f.manifest)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("variant") && stderr.contains("routing is off"),
        "{stderr}"
    );
}
