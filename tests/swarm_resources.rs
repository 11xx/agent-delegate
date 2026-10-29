//! Swarm seats, build leases and scope controls retain their resource authority.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::swarm::resources::{
    admit_at, observe_run_frozen_using, set_run_frozen_using, LaneResources, ResourceLimits,
    ResourceSnapshot, ResourceUse,
};
use agent_delegate::{memory, user_unit, RunPaths, RunStore};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const GIB: u64 = 1024 * 1024 * 1024;

fn lane(builds: bool) -> LaneResources {
    LaneResources {
        backend: "pi".into(),
        model: "fixture".into(),
        repository: "/fixture/repository".into(),
        builds,
        memory_bytes: GIB,
    }
}

fn usage(frozen: bool, builds: bool) -> ResourceUse {
    let lane = lane(builds);
    ResourceUse {
        lane_id: "swarm:lane-one".into(),
        backend: lane.backend,
        model: lane.model,
        repository: lane.repository,
        builds,
        memory_bytes: lane.memory_bytes,
        frozen,
    }
}

fn roomy() -> ResourceSnapshot {
    ResourceSnapshot {
        host_available_bytes: Some(32 * GIB),
        repository_free_bytes: Some(100 * GIB),
        disk_error: None,
    }
}

/// A frozen builder gives back its running seat while retaining the build
/// lease. Releasing both admits another compiler beside a frozen lock holder.
#[test]
fn frozen_lane_returns_a_seat_but_keeps_its_build_lease() {
    let limits = ResourceLimits {
        max_running: 1,
        build_slots: 1,
        ..ResourceLimits::default()
    };
    let uses = [usage(true, true)];
    assert_eq!(
        admit_at(&limits, &lane(false), &uses, &roomy()).unwrap(),
        None
    );
    let hold = admit_at(&limits, &lane(true), &uses, &roomy())
        .unwrap()
        .expect("a frozen builder must retain its build lease");
    assert!(hold.starts_with("build cap:"), "{hold}");
    assert!(hold.contains("including frozen"), "{hold}");
}

/// Live backend, model and repository caps are independent of the overall
/// cap. Lowering one blocks new admission without evicting a running lane.
#[test]
fn every_live_cap_controls_its_own_dimension() {
    for dimension in ["backend", "model", "repository"] {
        let mut limits = ResourceLimits::default();
        let lane = lane(false);
        match dimension {
            "backend" => limits.per_backend.insert(lane.backend.clone(), 1),
            "model" => limits.per_model.insert(lane.model.clone(), 1),
            _ => limits.per_repository.insert(lane.repository.clone(), 1),
        };
        let hold = admit_at(&limits, &lane, &[usage(false, false)], &roomy())
            .unwrap()
            .unwrap();
        assert!(hold.starts_with(dimension), "{dimension}: {hold}");
        assert_eq!(
            admit_at(&limits, &lane, &[usage(true, false)], &roomy()).unwrap(),
            None
        );
    }
    let limits = ResourceLimits {
        max_running: 0,
        ..ResourceLimits::default()
    };
    assert!(admit_at(&limits, &lane(false), &[], &roomy())
        .unwrap()
        .unwrap()
        .starts_with("running cap:"));
}

/// Freezing does not free host memory. A declared host memory floor still
/// holds a launch, and an unreadable one must not fabricate free space.
#[test]
fn frozen_memory_and_unknown_measurements_still_hold_admission() {
    let limits = ResourceLimits {
        memory_floor_bytes: Some(memory::DEFAULT_HOST_RESERVE_BYTES),
        ..ResourceLimits::default()
    };
    let uses = [usage(true, false)];
    let observed = ResourceSnapshot {
        host_available_bytes: Some(GIB),
        ..roomy()
    };
    assert!(admit_at(&limits, &lane(false), &uses, &observed)
        .unwrap()
        .unwrap()
        .starts_with("host memory floor:"));
    let observed = ResourceSnapshot {
        host_available_bytes: None,
        ..roomy()
    };
    assert!(admit_at(&limits, &lane(false), &[], &observed)
        .unwrap()
        .unwrap()
        .contains("unreadable"));
    let observed = ResourceSnapshot {
        repository_free_bytes: None,
        disk_error: Some("fixture denied".into()),
        ..roomy()
    };
    assert!(admit_at(&limits, &lane(true), &[], &observed)
        .unwrap()
        .unwrap()
        .contains("fixture denied"));
    assert_eq!(
        admit_at(&limits, &lane(false), &[], &observed).unwrap(),
        None
    );
}

/// Claim: the default guards declare no host memory floor, so a lane with 4 GiB
/// available is not held here: the run's own admission holds the host to the
/// reserve of the pool its mechanism names, which is 1 GiB inside an enclosing
/// cgroup and 6 GiB where the host carries no limit. An explicit floor of
/// either size still holds the lane. Rejects the default guard holding every
/// lane to the desktop's 6 GiB inside a container the decision intends to
/// admit.
#[test]
fn the_default_swarm_guard_leaves_host_headroom_to_admission() {
    let limits = ResourceLimits::default();
    assert_eq!(
        limits.memory_floor_bytes, None,
        "the default guards declare no floor of their own"
    );
    let observed = ResourceSnapshot {
        host_available_bytes: Some(4 * GIB),
        ..roomy()
    };
    assert_eq!(
        admit_at(&limits, &lane(false), &[], &observed).unwrap(),
        None,
        "4 GiB available must not hold a default lane"
    );
    for floor in [
        memory::ENCLOSED_HOST_RESERVE_BYTES,
        memory::DEFAULT_HOST_RESERVE_BYTES,
    ] {
        let declared = ResourceLimits {
            memory_floor_bytes: Some(floor),
            ..ResourceLimits::default()
        };
        let short = ResourceSnapshot {
            host_available_bytes: Some(floor - 1),
            ..roomy()
        };
        assert!(
            admit_at(&declared, &lane(false), &[], &short)
                .unwrap()
                .unwrap()
                .starts_with("host memory floor:"),
            "a declared {floor}-byte floor must hold the lane"
        );
    }
}

struct Fixture {
    root: PathBuf,
    paths: RunPaths,
    controller: PathBuf,
    unit: String,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/swarm-resources-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let paths = RunStore::new(root.join("store"))
            .create_run(Some("resource"), "pi")
            .unwrap();
        let unit = user_unit::scope_unit(&format!("agent-delegate-test-{}", paths.handle));
        let cgroup = format!("/fixture/{unit}");
        let pid = std::process::id();
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        let start: u64 = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .nth(19)
            .unwrap()
            .parse()
            .unwrap();
        fs::write(&paths.meta, serde_json::to_vec(&json!({
            "route":{"profile":"execute","backend":"pi","provider":"fixture","model":"fixture","effort":"low","route_version":"fixture","stability":"stable"},
            "backend":"pi","mode":"run","program":"true","argv":[],"cwd":root,"repo":root,
            "brief_path":paths.brief,"brief_source":"fixture","label":"resource",
            "supervisor_pid":pid,"supervisor_start_time_ticks":start,
            "start_timestamp":"2026-10-26T00:00:00Z","first_output_deadline":"2026-10-26T00:01:00Z",
            "memory":{"requested_bytes":GIB,"total_bytes":16*GIB,"slice":"agent-delegate-test.slice","applied":true,
                "unit":unit.trim_end_matches(".scope"),"cgroup":cgroup}
        })).unwrap()).unwrap();
        let controller = root.join("systemctl");
        let body = format!(
            "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$*\" >> {log}\ncase \"$*\" in\n  *--property=ControlGroup*) printf '%s\\n' {cgroup};;\n  *--property=FreezerState*) if test -f {frozen}; then echo frozen; else echo running; fi;;\n  *' freeze '*) touch {frozen};;\n  *' thaw '*) rm -f {frozen};;\n  *) exit 1;;\nesac\n",
            log=quote(&root.join("calls").display().to_string()),
            cgroup=quote(&cgroup), frozen=quote(&root.join("frozen").display().to_string()),
        );
        executable::write_executable(&controller, body);
        Self {
            root,
            paths,
            controller,
            unit,
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// Control must reach the verified run scope and confirm the kernel freezer
/// state. A queue pause or an arbitrary recorded unit must never count as freeze.
#[test]
fn freeze_and_thaw_control_only_the_owned_scope() {
    let fixture = Fixture::new();
    assert!(!observe_run_frozen_using(&fixture.paths, &fixture.controller).unwrap());
    set_run_frozen_using(&fixture.paths, true, &fixture.controller).unwrap();
    assert!(fixture.root.join("frozen").exists());
    assert!(observe_run_frozen_using(&fixture.paths, &fixture.controller).unwrap());
    set_run_frozen_using(&fixture.paths, false, &fixture.controller).unwrap();
    assert!(!fixture.root.join("frozen").exists());
    let calls = fs::read_to_string(fixture.root.join("calls")).unwrap();
    assert!(calls.contains(&format!("--user freeze {}", fixture.unit)));
    assert!(calls.contains(&format!("--user thaw {}", fixture.unit)));
    let mut meta: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.paths.meta).unwrap()).unwrap();
    meta["memory"]["unit"] = json!("another-run");
    fs::write(&fixture.paths.meta, serde_json::to_vec(&meta).unwrap()).unwrap();
    let error = set_run_frozen_using(&fixture.paths, true, &fixture.controller).unwrap_err();
    assert!(error.to_string().contains("owned identity"), "{error:#}");
    assert_eq!(
        fs::read_to_string(fixture.root.join("calls")).unwrap(),
        calls
    );
}

/// A CPU-bounded lane must fail before its backend when the resource manager
/// is unavailable; silently taking the ordinary unscoped fallback is wrong.
#[test]
fn configured_cpu_quota_refuses_an_unbounded_backend() {
    let fixture = Fixture::new();
    let bin = fixture.root.join("bin");
    fs::create_dir(&bin).unwrap();
    executable::write_executable(
        &bin.join("systemctl"),
        "#!/bin/sh\necho unavailable >&2\nexit 1\n",
    );
    let backend = fixture.root.join("backend");
    executable::write_executable(
        &backend,
        format!(
            "#!/bin/sh\ntouch {}\n",
            quote(&fixture.root.join("backend-started").display().to_string())
        ),
    );
    let mut meta: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.paths.meta).unwrap()).unwrap();
    meta["memory"]["applied"] = json!(false);
    meta["memory"]["cpu_quota_percent"] = json!(200);
    meta["program"] = json!(backend);
    fs::write(&fixture.paths.meta, serde_json::to_vec(&meta).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["__supervise", "--run-dir"])
        .arg(&fixture.paths.dir)
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("CPU quota requires a verified resource scope"),
        "{stderr}"
    );
    assert!(!fixture.root.join("backend-started").exists());
}
