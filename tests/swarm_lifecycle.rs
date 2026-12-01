#[path = "common/swarm_fixture.rs"]
mod fixture;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use fixture::Fixture;
use serde_json::{json, Value};
use std::fs;
use std::process::Stdio;

fn succeeded(output: &std::process::Output) {
    assert!(
        output.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// One running seat serializes independent lanes; dependencies never start early.
#[test]
fn queue_enforces_caps_dependencies_and_retained_id_uniqueness() {
    let f = Fixture::new();
    let a = f.lane("a", "success");
    let mut b = f.lane("b", "success");
    let c = f.lane("c", "success");
    b["depends_on"] = json!(["a"]);
    let mut m = f.write(vec![a, b, c]);
    m["guards"]["max_running"] = json!(1);
    f.write_value(&m);
    succeeded(&f.start());
    let state = f.state();
    for id in ["a", "b", "c"] {
        assert_eq!(state["lanes"][id]["phase"], "succeeded");
    }
    let activity: Vec<Value> = fs::read_to_string(f.root.join("activity.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut active = 0;
    let mut a_finished = false;
    for event in activity {
        if event["kind"] == "started" {
            active += 1;
            assert!(active <= 1);
            if event["lane"] == "b" {
                assert!(a_finished);
            }
        } else {
            active -= 1;
            if event["lane"] == "a" {
                a_finished = true;
            }
        }
    }
    assert_eq!(active, 0);
    let output = f.start();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("ids are unique"));
    for id in ["a", "b", "c"] {
        assert_eq!(
            fs::read_to_string(f.root.join(format!("{id}.count"))).unwrap(),
            "1"
        );
    }
    let events = f.invoke(&["swarm", "events", "fixture"]);
    succeeded(&events);
    let events: Vec<Value> = String::from_utf8(events.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["kind"] == "lane-outcome")
            .count(),
        3
    );
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event["sequence"], index as u64 + 1);
    }
}

/// A failed prerequisite blocks its descendants without spending their routes.
#[test]
fn failed_dependency_is_retained_without_dispatching_its_child() {
    let f = Fixture::new();
    let a = f.lane("a", "fail");
    let mut b = f.lane("b", "success");
    b["depends_on"] = json!(["a"]);
    f.write(vec![a, b]);
    succeeded(&f.start());
    let state = f.state();
    assert_eq!(state["lanes"]["a"]["phase"], "failed");
    assert_eq!(state["lanes"]["b"]["phase"], "blocked");
    assert!(!f.root.join("b.started").exists());
}

/// Capacity retries resume one warm native session and stop after three retries.
#[test]
fn capacity_backoff_resumes_the_same_session_instead_of_restarting_reconnaissance() {
    let f = Fixture::new();
    f.write(vec![f.lane("a", "capacity")]);
    succeeded(&f.start());
    let state = f.state();
    assert_eq!(state["lanes"]["a"]["phase"], "succeeded");
    assert_eq!(state["lanes"]["a"]["capacity_retries"], 3);
    let sessions: Vec<Value> = fs::read_to_string(f.root.join("sessions.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(sessions.len(), 4);
    assert_eq!(sessions[0]["resume"], false);
    for session in &sessions[1..] {
        assert_eq!(session["session"], sessions[0]["session"]);
        assert_eq!(session["resume"], true);
    }
}

/// A quota stop spends no queued lane and requires explicit acknowledgement.
#[test]
fn quota_refusal_stops_admission_without_retrying_or_changing_harness() {
    let f = Fixture::new();
    let mut a = f.lane("a", "quota");
    a["priority"] = json!(100);
    let mut m = f.write(vec![a, f.lane("b", "success")]);
    m["guards"]["max_running"] = json!(1);
    f.write_value(&m);
    succeeded(&f.start());
    let state = f.state();
    assert!(state["quota_stop"].is_string());
    assert_eq!(state["lanes"]["a"]["attempt"], 1);
    assert_eq!(state["lanes"]["b"]["phase"], "queued");
    assert!(!f.root.join("b.started").exists());
    let attention = f.invoke(&["swarm", "events", "fixture", "--attention"]);
    succeeded(&attention);
    let attention: Vec<Value> = String::from_utf8(attention.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(attention.iter().any(|event| event["kind"] == "quota-stop"));
    assert!(!attention.iter().any(|event| event["kind"] == "launched"));
    let resume = f.invoke(&["swarm", "resume", "fixture"]);
    assert!(!resume.status.success());
    assert!(String::from_utf8_lossy(&resume.stderr).contains("--clear-quota"));
}

/// A policy or authentication failure halts further swarm admission immediately.
#[test]
fn policy_and_auth_errors_halt_swarm_admission_immediately() {
    for (mode, expected_event) in [("policy", "policy-stop"), ("auth", "auth-stop")] {
        let f = Fixture::new();
        let mut a = f.lane("a", mode);
        a["priority"] = json!(100);
        let mut m = f.write(vec![a, f.lane("b", "success")]);
        m["guards"]["max_running"] = json!(1);
        f.write_value(&m);
        succeeded(&f.start());
        let state = f.state();
        assert!(
            state["quota_stop"].is_string(),
            "mode={mode}: expected quota_stop to halt admission, got {state}"
        );
        assert_eq!(state["lanes"]["a"]["phase"], "failed");
        assert_eq!(state["lanes"]["a"]["attempt"], 1);
        assert_eq!(state["lanes"]["b"]["phase"], "queued");
        assert!(!f.root.join("b.started").exists());

        let attention = f.invoke(&["swarm", "events", "fixture", "--attention"]);
        succeeded(&attention);
        let attention: Vec<Value> = String::from_utf8(attention.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            attention
                .iter()
                .any(|event| event["kind"] == expected_event),
            "mode={mode}: missing {expected_event} in {attention:?}"
        );
        let resume = f.invoke(&["swarm", "resume", "fixture"]);
        assert!(!resume.status.success());
        assert!(String::from_utf8_lossy(&resume.stderr).contains("--clear-quota"));
    }
}

/// A killed controller can be replaced without launching a second copy of its lane.
#[test]
fn controller_recovery_keeps_the_existing_supervised_run() {
    let f = Fixture::new();
    f.write(vec![f.lane("a", "hold")]);
    let mut controller = f
        .command()
        .args(["swarm", "start"])
        .arg(&f.manifest)
        .arg("--foreground")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    f.wait("first backend", || f.root.join("a.started").exists());
    controller.kill().unwrap();
    controller.wait().unwrap();
    succeeded(&f.invoke(&["swarm", "resume", "fixture"]));
    fs::write(f.root.join("release"), "release").unwrap();
    f.wait("recovered outcome", || {
        f.maybe_state()
            .is_some_and(|state| state["lanes"]["a"]["phase"] == "succeeded")
    });
    assert_eq!(fs::read_to_string(f.root.join("a.count")).unwrap(), "1");
    assert_eq!(
        f.state()["lanes"]["a"]["handles"].as_array().unwrap().len(),
        1
    );
}

/// Pausing drains running work but preserves queued work for a later resume.
#[test]
fn pause_does_not_cancel_a_running_lane_or_admit_its_successor() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "hold"), f.lane("b", "success")]);
    m["guards"]["max_running"] = json!(1);
    f.write_value(&m);
    let mut controller = f
        .command()
        .args(["swarm", "start"])
        .arg(&f.manifest)
        .arg("--foreground")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    f.wait("running lane", || f.root.join("a.started").exists());
    succeeded(&f.invoke(&["swarm", "pause", "fixture"]));
    fs::write(f.root.join("release"), "release").unwrap();
    assert!(controller.wait().unwrap().success());
    assert_eq!(f.state()["lanes"]["a"]["phase"], "succeeded");
    assert!(!f.root.join("b.started").exists());
    succeeded(&f.invoke(&["swarm", "resume", "fixture"]));
    f.wait("resumed successor", || {
        f.maybe_state()
            .is_some_and(|state| state["lanes"]["b"]["phase"] == "succeeded")
    });
}

/// A cold continuation holds for reconstruction; a supplied fresh brief is retained.
#[test]
fn cold_requeue_requires_a_self_contained_reconstruction_brief() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "fail")]);
    m["warm_seconds"] = json!(1);
    m["capacity_backoff_seconds"] = json!([]);
    f.write_value(&m);
    succeeded(&f.start());
    std::thread::sleep(std::time::Duration::from_millis(1100));
    succeeded(&f.invoke(&["swarm", "requeue", "fixture", "a"]));
    f.wait("cold handoff", || {
        f.maybe_state()
            .is_some_and(|state| state["lanes"]["a"]["phase"] == "handoff")
    });
    let invalid = f.invoke(&[
        "swarm",
        "requeue",
        "fixture",
        "a",
        "--fresh",
        "--reason",
        "reconstructed",
    ]);
    assert!(!invalid.status.success());
    let brief = f.root.join("reconstruction.md");
    fs::write(
        &brief,
        "lane: a\nmode: success\nprevious result: fixture failed, continue with corrected inputs\n",
    )
    .unwrap();
    let output = f
        .command()
        .args([
            "swarm",
            "requeue",
            "fixture",
            "a",
            "--fresh",
            "--reason",
            "reconstructed",
            "--brief",
        ])
        .arg(&brief)
        .output()
        .unwrap();
    succeeded(&output);
    f.wait("fresh corrected run", || {
        f.maybe_state()
            .is_some_and(|state| state["lanes"]["a"]["phase"] == "succeeded")
    });
    let sessions: Vec<Value> = fs::read_to_string(f.root.join("sessions.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(sessions.len(), 2);
    assert_ne!(sessions[0]["session"], sessions[1]["session"]);
    assert_eq!(sessions[1]["resume"], false);
}

/// Independent controllers see each other's durable running leases and exits.
#[test]
fn two_swarms_share_admission_and_wake_when_another_swarm_releases_its_seat() {
    let f = Fixture::new();
    let mut first = f.write(vec![f.lane("a", "hold")]);
    first["guards"]["max_running"] = json!(1);
    f.write_value(&first);
    succeeded(
        &f.command()
            .args(["swarm", "start"])
            .arg(&f.manifest)
            .output()
            .unwrap(),
    );
    f.wait("first swarm lane", || f.root.join("a.started").exists());
    let mut second = first.clone();
    second["id"] = json!("second");
    second["lanes"] = json!([f.lane("b", "success")]);
    f.write_value(&second);
    let mut controller = f
        .command()
        .args(["swarm", "start"])
        .arg(&f.manifest)
        .arg("--foreground")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    f.wait("second swarm lease hold", || {
        let out = f.invoke(&["swarm", "status", "second"]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).unwrap()["state"]["lanes"]["b"]
                ["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("running cap"))
    });
    assert!(!f.root.join("b.started").exists());
    fs::write(f.root.join("release"), "release").unwrap();
    f.wait("second swarm started after release", || {
        f.root.join("b.started").exists()
    });
    assert!(controller.wait().unwrap().success());
    assert_eq!(fs::read_to_string(f.root.join("a.count")).unwrap(), "1");
    assert_eq!(fs::read_to_string(f.root.join("b.count")).unwrap(), "1");
}

/// Relative repository caps name the same canonical repository as their lanes.
#[test]
fn repository_caps_are_canonicalized_before_admission() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "success"), f.lane("b", "success")]);
    m["guards"]["per_repository"] = json!({"repo":1});
    f.write_value(&m);
    succeeded(&f.start());
    let activity: Vec<Value> = fs::read_to_string(f.root.join("activity.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut active = 0;
    for event in activity {
        if event["kind"] == "started" {
            active += 1;
            assert!(active <= 1);
        } else {
            active -= 1;
        }
    }
    assert_eq!(active, 0);
}

/// Live cap controls wake a held queue and the central feed ends on completion.
#[test]
fn cap_changes_admit_waiting_work_and_event_follow_returns_its_outcomes() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "hold"), f.lane("b", "success")]);
    m["guards"]["max_running"] = json!(1);
    f.write_value(&m);
    let mut controller = f
        .command()
        .args(["swarm", "start"])
        .arg(&f.manifest)
        .arg("--foreground")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    f.wait("held first lane", || f.root.join("a.started").exists());
    let feed = f.root.join("feed.jsonl");
    let output = fs::File::create(&feed).unwrap();
    let mut follower = f
        .command()
        .args(["swarm", "events", "fixture", "--follow", "--until-terminal"])
        .stdout(output)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut caps = m["guards"].clone();
    caps["max_running"] = json!(2);
    let caps_file = f.root.join("caps.json");
    fs::write(&caps_file, serde_json::to_vec(&caps).unwrap()).unwrap();
    succeeded(
        &f.command()
            .args(["swarm", "caps", "fixture"])
            .arg(&caps_file)
            .output()
            .unwrap(),
    );
    f.wait_for(
        std::time::Duration::from_secs(5),
        "newly admitted second lane without waiting for the 30-second resource timer",
        || f.root.join("b.started").exists(),
    );
    fs::write(f.root.join("release"), "release").unwrap();
    assert!(controller.wait().unwrap().success());
    assert!(follower.wait().unwrap().success());
    let events: Vec<Value> = fs::read_to_string(&feed)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(events.iter().any(|event| event["kind"] == "caps-changed"));
    assert_eq!(
        events
            .iter()
            .filter(|event| event["kind"] == "lane-outcome")
            .count(),
        2
    );
}

/// Claim: cancellation retains lifecycle-only outcomes and swarm report
/// names typed missing for an undispatched lane. Rejects retained result
/// fields in outcome/2 or an untyped absence in the requested report.
#[test]
fn cancelling_a_swarm_retains_cancelled_running_and_queued_outcomes() {
    let f = Fixture::new();
    let mut m = f.write(vec![f.lane("a", "hold"), f.lane("b", "success")]);
    m["guards"]["max_running"] = json!(1);
    f.write_value(&m);
    let mut controller = f
        .command()
        .args(["swarm", "start"])
        .arg(&f.manifest)
        .arg("--foreground")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    f.wait("running lane", || f.root.join("a.started").exists());
    succeeded(&f.invoke(&["swarm", "cancel", "fixture"]));
    f.wait("cancelled outcome", || {
        f.maybe_state()
            .is_some_and(|state| state["lanes"]["a"]["phase"] == "cancelled")
    });
    assert!(controller.wait().unwrap().success());
    let state = f.state();
    assert_eq!(state["lanes"]["b"]["phase"], "cancelled");
    assert!(!f.root.join("b.started").exists());
    let output = f.invoke(&["swarm", "events", "fixture"]);
    succeeded(&output);
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let outcome = events
        .iter()
        .find(|event| event["kind"] == "lane-outcome" && event["lane"] == "b")
        .unwrap();
    assert_eq!(outcome["data"]["dispatched"], false);
    assert!(outcome["data"].get("message").is_none());
    assert!(outcome["data"].get("message_unreadable").is_none());
    let report: Value =
        serde_json::from_slice(&f.invoke(&["swarm", "report", "fixture"]).stdout).unwrap();
    let lane = report["lanes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|lane| lane["id"] == "b")
        .unwrap();
    assert!(lane["message"].is_null());
    assert_eq!(lane["message_unreadable"]["state"], "missing");
    assert_eq!(lane["message_unreadable"]["reason"], "the lane has no run");
}
