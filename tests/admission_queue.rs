//! Caller-visible admission claims exercised with retained runs and fake backends.
#[path = "common/swarm_fixture.rs"]
mod fixture;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/slice_guard.rs"]
mod slice_guard;
use fixture::Fixture;
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

struct Queue(Fixture, Option<std::path::PathBuf>, Option<String>);
impl Queue {
    fn new() -> Self {
        let f = Fixture::new();
        fs::create_dir_all(f.root.join("config/agent-delegate")).unwrap();
        fs::create_dir_all(f.root.join("cgroup")).unwrap();
        fs::write(f.root.join("cgroup/memory.max"), "max").unwrap();
        fs::write(f.root.join("self-cgroup"), "0::/\n").unwrap();
        fs::write(f.root.join("meminfo"), "MemAvailable: 33554432 kB\n").unwrap();
        let q = Self(f, None, None);
        q.budget("1G");
        q
    }
    fn budget(&self, total: &str) {
        fs::write(
            self.0.root.join("config/agent-delegate/config.json"),
            json!({"memory_total":total,"memory_host_reserve":"1M"}).to_string(),
        )
        .unwrap();
    }
    fn command(&self) -> Command {
        let mut command = self.0.command();
        command.env_remove("AGENT_DELEGATE_ADMISSION_DIR");
        if let Some(hold) = &self.2 {
            command.env("AGENT_DELEGATE_SUPERVISOR_HOLD", hold);
        }
        if let Some(dir) = &self.1 {
            command.env("AGENT_DELEGATE_ADMISSION_DIR", dir);
        }
        command
            .env("AGENT_DELEGATE_CGROUP_ROOT", self.0.root.join("cgroup"))
            .env(
                "AGENT_DELEGATE_PROC_SELF_CGROUP",
                self.0.root.join("self-cgroup"),
            )
            .env("AGENT_DELEGATE_MEMINFO", self.0.root.join("meminfo"));
        command
    }
    fn invoke(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }
    fn good(&self, args: &[&str]) -> Value {
        let out = self.invoke(args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn cap(&self, kind: &str, key: &str, limit: &str) {
        self.good(&["admission", "caps", kind, key, limit]);
    }
    fn launch(&self, name: &str, mode: &str, repo: &Path, extra: &[&str]) -> Output {
        let brief = self.0.root.join(format!("{name}.md"));
        fs::write(&brief, format!("lane: {name}\nmode: {mode}\n")).unwrap();
        let mut command = self.command();
        command.arg("run");
        if !extra.contains(&"--memory-max") {
            command.args(["--memory-max", "64M"]);
        }
        command
            .args([
                "--profile",
                "execute",
                "--backend",
                "pi",
                "--no-steerable",
                "--no-watch",
                "--label",
                name,
                "--repo",
            ])
            .arg(repo)
            .arg("--brief")
            .arg(brief)
            .arg("--receipt")
            .arg(self.0.root.join(format!("{name}.receipt")))
            .args(extra)
            .output()
            .unwrap()
    }
    fn run(&self, name: &str, mode: &str, extra: &[&str]) -> String {
        self.run_in(name, mode, &self.0.repo, extra)
    }
    fn run_in(&self, name: &str, mode: &str, repo: &Path, extra: &[&str]) -> String {
        let output = self.launch(name, mode, repo, extra);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let receipt: Value =
            serde_json::from_slice(&fs::read(self.0.root.join(format!("{name}.receipt"))).unwrap())
                .unwrap();
        assert_eq!(receipt["outcome"], "launched");
        receipt["handle"].as_str().unwrap().into()
    }
    fn dir(&self, handle: &str) -> std::path::PathBuf {
        self.0.root.join("state/agent-delegate/runs").join(handle)
    }
    fn queued(&self, handle: &str) -> Value {
        let status = self.good(&["status", handle, "--json"]);
        assert_eq!(status["queue"]["phase"], "queued", "{status}");
        status["queue"].clone()
    }
    fn finish(&self, handle: &str) {
        let out = self.invoke(&["wait", handle, "--timeout", "20", "--json"]);
        assert!(
            out.status.success(),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    fn release(&self) {
        fs::write(self.0.root.join("release"), "").unwrap();
    }
    fn started(&self) -> Vec<String> {
        fs::read_to_string(self.0.root.join("activity.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|v| v["kind"] == "started")
            .map(|v| v["lane"].as_str().unwrap().into())
            .collect()
    }
}

/// Independent state homes keep their caps and queued tickets separate unless
/// they explicitly share an admission directory. Rejects cross-store blocking.
#[test]
fn independent_state_homes_do_not_share_default_admission() {
    let a = Queue::new();
    let b = Queue::new();
    a.budget("128M");
    b.budget("128M");
    a.cap("backend", "pi", "1");
    let blocker = a.run("isolated-blocker", "hold", &["--memory-max", "96M"]);
    let waiting = a.run("isolated-waiter", "success", &[]);
    a.queued(&waiting);
    let running = b.run(
        "independent-run",
        "success",
        &["--no-wait", "--memory-max", "96M"],
    );
    b.finish(&running);
    let first = a.good(&["admission"]);
    let second = b.good(&["admission"]);
    assert!(first["entries"]
        .as_array()
        .unwrap()
        .iter()
        .all(|e| e["handle"] != running));
    assert!(second["entries"]
        .as_array()
        .unwrap()
        .iter()
        .all(|e| e["handle"] != waiting));
    assert_eq!(second["caps"]["backend"], json!({}));
    a.queued(&waiting);
    a.release();
    a.finish(&blocker);
    a.finish(&waiting);
}

/// Every handle reader can observe an owned queued run before a backend exists.
/// Rejects hiding its dispatch, reason or pending subscription behind startup.
#[test]
fn queued_dispatch_is_visible_to_attach_events_and_subscriptions() {
    use agent_delegate::subscription::{Item, Options, Subscription};
    use agent_delegate::timeline::{Timeline, View};
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let handle = q.run(
        "reader-waiter",
        "success",
        &[
            "--caller-harness",
            "codex",
            "--caller-session",
            "reader-owner",
            "--consumer",
            "codex:reader-owner",
        ],
    );
    let queued = q.queued(&handle);
    let attached = q.invoke(&[
        "attach",
        "--caller-harness",
        "codex",
        "--caller-session",
        "reader-owner",
        "--consumer",
        "native-tasks",
    ]);
    assert!(attached.status.success(), "{attached:?}");
    assert!(
        String::from_utf8_lossy(&attached.stdout).contains(&handle),
        "{attached:?}"
    );
    let events = q.invoke(&["events", "--run", &handle]);
    assert!(events.status.success(), "{events:?}");
    assert!(String::from_utf8_lossy(&events.stdout).contains("admission-queued"));
    let paths = agent_delegate::RunStore::new(q.0.root.join("state/agent-delegate"))
        .paths(&handle)
        .unwrap();
    let stores =
        agent_delegate::exchange::Stores::rooted("pi", q.0.root.join("pi/sessions")).unwrap();
    let pending = match Timeline::run(&stores, &paths, View::Prose) {
        Err(pending) => pending,
        Ok(_) => panic!("queued timeline has no backend recording"),
    };
    assert!(pending.is_pending(), "{pending:?}");
    assert!(pending.reason().contains("queued"), "{pending:?}");
    assert!(
        pending
            .reason()
            .contains(queued["reason"].as_str().unwrap()),
        "{pending:?}"
    );
    let exchange = q.invoke(&["exchange", &handle, "--json"]);
    assert!(exchange.status.success(), "{exchange:?}");
    let text = String::from_utf8_lossy(&exchange.stdout);
    assert!(text.contains("\"phase\":\"queued\""), "{text}");
    assert!(text.contains(queued["reason"].as_str().unwrap()), "{text}");
    let page = q.good(&["exchange", &handle, "--page"]);
    assert_eq!(page["admission"]["phase"], "queued", "{page}");
    let list = q.good(&["list", "--all", "--json"]);
    assert!(list.to_string().contains(&handle));
    let mut subscription =
        Subscription::open(paths, stores, Options::timeline(View::Prose), None).unwrap();
    let mut visible = false;
    for _ in 0..32 {
        match subscription.next(std::time::Duration::ZERO) {
            Some(Item::Unreadable(state)) => {
                assert!(state.is_pending(), "{state:?}");
                visible = state.reason().contains("queued")
                    && state.reason().contains(queued["reason"].as_str().unwrap());
            }
            Some(Item::Terminal(outcome)) => panic!("queued subscription ended: {outcome:?}"),
            Some(_) => {}
            None => break,
        }
    }
    assert!(visible, "queued metadata absent from subscription");
    assert!(!subscription.is_finished());
    let wait = q.invoke(&["wait", &handle, "--timeout", "0"]);
    assert_eq!(wait.status.code(), Some(124), "{wait:?}");
    q.cap("backend", "pi", "1");
    q.finish(&handle);
}

/// A memory-blocked launch returns a usable handle and waits through collection;
/// refusing it, charging its waiting supervisor, or timing it out as stalled is wrong.
#[test]
fn memory_queue_returns_handle_reason_position_and_starts_after_release() {
    let q = Queue::new();
    q.budget("128M");
    let a = q.run("blocker", "hold", &["--memory-max", "96M"]);
    let b = q.run(
        "waiting",
        "success",
        &["--memory-max", "64M", "--first-output-timeout", "1"],
    );
    let entry = q.queued(&b);
    assert!(entry["reason"]
        .as_str()
        .unwrap()
        .contains("memory admission refused"));
    assert_eq!(entry["position"], 1);
    let wait = q.invoke(&["wait", &b, "--timeout", "1"]);
    assert_eq!(
        wait.status.code(),
        Some(124),
        "{}",
        String::from_utf8_lossy(&wait.stderr)
    );
    assert!(!q.0.root.join("waiting.started").exists());
    let status = q.good(&["status", &b, "--json"]);
    assert_eq!(
        status["admission"]["runs"], 1,
        "queued waiter was charged: {status}"
    );
    let exchange = q.invoke(&["exchange", &b, "--json"]);
    assert!(
        exchange.status.success(),
        "{}",
        String::from_utf8_lossy(&exchange.stderr)
    );
    assert!(String::from_utf8_lossy(&exchange.stdout).contains("\"phase\":\"queued\""));
    let list = q.good(&["list", "--all", "--json"]);
    assert!(list.to_string().contains("queued"));
    let steer = q.good(&[
        "steer",
        &b,
        "--command-id",
        "queued-steer",
        "--message",
        "hello",
        "--json",
    ]);
    assert_eq!(steer["outcome"], "rejected", "{steer}");
    q.release();
    q.finish(&a);
    q.finish(&b);
    assert_eq!(q.started(), ["blocker", "waiting"]);
}

/// Opting out of waiting preserves refusal before creating a run record.
#[test]
fn no_wait_refuses_without_a_handle() {
    let q = Queue::new();
    q.budget("128M");
    let a = q.run("blocker", "hold", &["--memory-max", "96M"]);
    let count = fs::read_dir(q.0.root.join("state/agent-delegate/runs"))
        .unwrap()
        .count();
    let out = q.launch("refused", "success", &q.0.repo, &["--no-wait"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("memory admission refused"));
    assert_eq!(
        fs::read_dir(q.0.root.join("state/agent-delegate/runs"))
            .unwrap()
            .count(),
        count
    );
    q.release();
    q.finish(&a);
}

/// Higher priority wins, and equal priorities use enqueue age rather than waiter races.
#[test]
fn priority_then_fifo_orders_waiters() {
    let q = Queue::new();
    q.cap("backend", "pi", "1");
    let block = q.run("blocker", "hold", &[]);
    let a = q.run("first", "success", &[]);
    let b = q.run("second", "success", &[]);
    let high = q.run("urgent", "success", &["--priority", "10"]);
    q.good(&["admission"]);
    assert_eq!(q.queued(&high)["position"], 1);
    assert_eq!(q.queued(&a)["position"], 2);
    assert_eq!(q.queued(&b)["position"], 3);
    q.release();
    for h in [&block, &a, &b, &high] {
        q.finish(h);
    }
    assert_eq!(q.started(), ["blocker", "urgent", "first", "second"]);
}

/// Backend seats span repositories; live retuning wakes the existing supervisor.
#[test]
fn backend_cap_and_live_retune_share_one_authority() {
    let q = Queue::new();
    q.cap("backend", "pi", "1");
    let other = q.0.root.join("other");
    fs::create_dir_all(&other).unwrap();
    let a = q.run("blocker", "hold", &[]);
    let b = q.run_in("other", "success", &other, &[]);
    assert!(q.queued(&b)["reason"]
        .as_str()
        .unwrap()
        .contains("backend cap"));
    q.cap("backend", "pi", "2");
    q.finish(&b);
    assert!(!q.dir(&a).join("exit").exists());
    q.release();
    q.finish(&a);
    assert_eq!(q.started(), ["blocker", "other"]);
}

/// Repository seats block memory-admissible work and reject loosening manifests.
#[test]
fn repository_cap_holds_and_manifest_cannot_loosen_it() {
    let q = Queue::new();
    let repo = q.0.repo.to_str().unwrap();
    q.cap("repository", repo, "1");
    let a = q.run("blocker", "hold", &[]);
    let b = q.run("waiting", "success", &[]);
    assert!(q.queued(&b)["reason"]
        .as_str()
        .unwrap()
        .contains("repository cap"));
    let lane = q.0.lane("lane", "success");
    let mut manifest = q.0.write(vec![lane]);
    manifest["guards"]["per_repository"] = json!({repo:2});
    q.0.write_value(&manifest);
    let out = q
        .command()
        .args(["swarm", "validate"])
        .arg(&q.0.manifest)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("loosen"));
    q.release();
    q.finish(&a);
    q.finish(&b);
}

/// Cancellation concludes the handle and removes its place before any backend starts.
#[test]
fn cancellation_releases_a_queued_place() {
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let a = q.run("cancelled", "success", &[]);
    let b = q.run("next", "success", &[]);
    let out = q.invoke(&["cancel", &a]);
    assert!(out.status.success());
    let exit: Value = serde_json::from_slice(&fs::read(q.dir(&a).join("exit")).unwrap()).unwrap();
    assert_eq!(exit["kind"], "cancelled");
    assert_eq!(q.queued(&b)["position"], 1);
    q.cap("backend", "pi", "1");
    q.finish(&b);
    assert_eq!(q.started(), ["next"]);
}

/// A killed waiter is concluded by a reader and cannot launch again or retain a seat.
#[test]
fn dead_waiter_is_reaped_without_double_launch() {
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let a = q.run("dead", "success", &[]);
    let b = q.run("next", "success", &[]);
    let entry = q.queued(&a);
    let pid = entry["waiter_pid"].as_u64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    q.0.wait("waiter process exits", || {
        !process_state::is_alive(pid as u32)
    });
    q.good(&["admission"]);
    assert!(
        q.dir(&a).join("exit").exists(),
        "queue reader must conclude the dead waiter"
    );
    let exit: Value = serde_json::from_slice(&fs::read(q.dir(&a).join("exit")).unwrap()).unwrap();
    assert_eq!(exit["kind"], "launch-failed");
    assert_eq!(q.queued(&b)["position"], 1);
    q.cap("backend", "pi", "1");
    q.finish(&b);
    let duplicate = q
        .command()
        .arg("__supervise")
        .arg("--run-dir")
        .arg(q.dir(&b))
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert_eq!(q.started(), ["next"]);
}

/// A managed lane and a single run contend for the same backend seat.
#[test]
fn swarm_and_single_run_compete_under_one_cap() {
    let q = Queue::new();
    q.cap("backend", "pi", "1");
    let a = q.run("single", "hold", &[]);
    q.0.write(vec![q.0.lane("swarm", "success")]);
    let mut controller = q
        .command()
        .args(["swarm", "start"])
        .arg(&q.0.manifest)
        .arg("--foreground")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    q.0.wait("swarm retained queued handle", || {
        q.0.root.join("swarm.started").exists()
            || q.good(&["admission"])["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| {
                    e["phase"] == "queued"
                        && e["reason"]
                            .as_str()
                            .is_some_and(|r| r.contains("backend cap"))
                })
    });
    assert!(!q.0.root.join("swarm.started").exists());
    q.release();
    q.finish(&a);
    assert!(controller.wait().unwrap().success());
    assert_eq!(q.started(), ["single", "swarm"]);
}

/// A live supervisor cannot be replaced by a second hidden invocation.
/// Rejects a duplicate that starts a second backend or concludes the valid run.
#[test]
fn retained_queue_dispatch_and_duplicate_supervision_keep_one_owner() {
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let handle = q.run("owned", "hold", &[]);
    let duplicate = q
        .command()
        .arg("__supervise")
        .arg("--run-dir")
        .arg(q.dir(&handle))
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(!q.dir(&handle).join("exit").exists());
    q.cap("backend", "pi", "1");
    q.0.wait("one backend started", || {
        q.0.root.join("owned.started").exists()
    });
    let duplicate = q
        .command()
        .arg("__supervise")
        .arg("--run-dir")
        .arg(q.dir(&handle))
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(!q.dir(&handle).join("exit").exists());
    q.release();
    q.finish(&handle);
    assert_eq!(q.started(), ["owned"]);
}

/// Explicitly shared admission state binds independent run stores, and a
/// memory override cannot purchase another backend seat.
#[test]
fn independent_stores_share_caps_even_with_memory_overcommit() {
    let mut a = Queue::new();
    let mut b = Queue::new();
    let shared = a.0.root.join("shared-admission");
    a.1 = Some(shared.clone());
    b.1 = Some(shared);
    a.cap("backend", "pi", "1");
    let first = a.run("first-store", "hold", &[]);
    let second = b.run("second-store", "success", &["--memory-overcommit"]);
    assert!(b.queued(&second)["reason"]
        .as_str()
        .unwrap()
        .contains("backend cap"));
    assert!(!b.0.root.join("second-store.started").exists());
    a.release();
    a.finish(&first);
    b.finish(&second);
    assert_eq!(b.started(), ["second-store"]);
}

/// A follow-up submitted before admission is accepted for a later resume;
/// both the original run and that resume retain their own admission entry.
#[test]
fn follow_up_to_a_queued_run_enters_the_same_authority() {
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let first = q.run("parent", "hold", &[]);
    let brief = q.0.root.join("later.md");
    fs::write(&brief, "lane: later\nmode: success\n").unwrap();
    let out = q
        .command()
        .args([
            "follow-up",
            &first,
            "--command-id",
            "later",
            "--json",
            "--brief",
        ])
        .arg(brief)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let accepted: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(accepted["outcome"], "accepted", "{accepted}");
    q.cap("backend", "pi", "1");
    q.0.wait("parent starts", || q.0.root.join("parent.started").exists());
    q.cap("backend", "pi", "0");
    q.release();
    q.finish(&first);
    let ledger = q.good(&["admission"]);
    let entries = ledger["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2, "{ledger}");
    let second = entries.iter().find(|e| e["handle"] != first).unwrap()["handle"]
        .as_str()
        .unwrap();
    assert!(q.queued(second)["reason"]
        .as_str()
        .unwrap()
        .contains("backend cap"));
    q.cap("backend", "pi", "1");
    q.finish(second);
    assert_eq!(q.started(), ["parent", "later"]);
}

/// Rerouting may dispatch a retained continuation into the host queue. Its
/// handoff dies after dispatch; recovery forwards once instead of concluding
/// the queued launch as failed.
#[test]
fn reroute_forwards_to_a_queued_continuation_once() {
    let q = Queue::new();
    q.cap("backend", "pi", "1");
    let first = q.run("original", "hold", &[]);
    q.cap("backend", "pi", "0");
    let output = q
        .command()
        .env("AGENT_DELEGATE_REROUTE_FAULT", "launched")
        .args([
            "reroute",
            &first,
            "--model",
            "invented-next",
            "--effort",
            "low",
            "--provider",
            "fixture",
            "--reason",
            "test continuation admission",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["applied"], "resumed", "{result}");
    let status = q.good(&["status", &first, "--json"]);
    assert_eq!(status["queue"]["phase"], "queued", "{status}");
    let next = status["signals"]["handle"].as_str().unwrap();
    assert_ne!(next, first);
    q.cap("backend", "pi", "1");
    q.finish(next);
    let ledger = q.good(&["admission"]);
    assert_eq!(ledger["entries"].as_array().unwrap().len(), 2);
}

/// Cancellation wins before the backend launch fence even when a queued
/// handle has just been admitted. Rejects the starting window in which a
/// cancel is refused because the child PID does not exist yet.
#[test]
fn cancel_after_admission_before_backend_start_concludes_the_handle() {
    let mut q = Queue::new();
    let hold = q.0.root.join("before-fence");
    fs::write(&hold, "hold").unwrap();
    q.2 = Some(format!("before-fence:{}", hold.display()));
    q.cap("backend", "pi", "0");
    let handle = q.run("never-start", "success", &[]);
    q.cap("backend", "pi", "1");
    q.0.wait("admitted supervisor before launch fence", || {
        hold.with_extension("reached").exists()
    });
    let cancel = q.good(&[
        "cancel",
        &handle,
        "--command-id",
        "before-backend",
        "--json",
    ]);
    fs::remove_file(hold).unwrap();
    assert_eq!(cancel["outcome"], "accepted", "{cancel}");
    let repeated = q.good(&[
        "cancel",
        &handle,
        "--command-id",
        "before-backend",
        "--json",
    ]);
    assert_eq!(repeated["outcome"], "accepted", "{repeated}");
    let exit: Value =
        serde_json::from_slice(&fs::read(q.dir(&handle).join("exit")).unwrap()).unwrap();
    assert_eq!(exit["kind"], "cancelled");
    assert!(!q.0.root.join("never-start.started").exists());
}

/// A cancel waiting for one launch fence leaves host admission available.
/// Rejects holding the host lock while a scoped startup needs it to finish.
#[test]
fn cancellation_waits_for_a_launch_fence_without_holding_host_admission() {
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let handle = q.run("blocked-fence", "success", &[]);
    let fence_path = q.dir(&handle).join(".launch.lock");
    let fence = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&fence_path)
        .unwrap();
    assert_eq!(unsafe { libc::flock(fence.as_raw_fd(), libc::LOCK_EX) }, 0);
    let mut cancel = q
        .command()
        .args(["cancel", &handle, "--json"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    q.0.wait("cancel opens the held fence", || {
        fs::read_dir(format!("/proc/{}/fd", cancel.id()))
            .unwrap()
            .flatten()
            .any(|entry| fs::read_link(entry.path()).ok().as_ref() == Some(&fence_path))
    });
    let mut query = q
        .command()
        .arg("admission")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let responsive = loop {
        if let Some(status) = query.try_wait().unwrap() {
            break status.success();
        }
        if Instant::now() >= deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    drop(fence);
    assert!(cancel.wait().unwrap().success());
    query.wait().unwrap();
    assert!(
        responsive,
        "a cancel held host admission while waiting for another launch fence"
    );
    assert!(!q.0.root.join("blocked-fence.started").exists());
}

/// A dead waiter whose retained directory disappears cannot block host admission.
/// Rejects queue reconciliation failing while opening the missing launch fence.
#[test]
fn a_missing_dead_waiter_directory_does_not_block_the_host_queue() {
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let old = q.run("removed", "success", &[]);
    let entry = q.queued(&old);
    let pid = entry["waiter_pid"].as_u64().unwrap() as u32;
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    q.0.wait("removed waiter exits", || !process_state::is_alive(pid));
    fs::remove_dir_all(q.dir(&old)).unwrap();
    let ledger = q.good(&["admission"]);
    assert!(!ledger["entries"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["handle"] == old && e["phase"] == "queued"));
    q.cap("backend", "pi", "1");
    let next = q.run("next", "success", &[]);
    q.finish(&next);
    assert_eq!(q.started(), ["next"]);
}

/// A seat held for a run whose directory is gone and whose owner has ended
/// returns to the host. Rejects a vanished run holding its backend seat for as
/// long as the ledger exists.
#[test]
fn a_vanished_admitted_run_returns_its_seat() {
    let q = Queue::new();
    q.cap("backend", "pi", "1");
    let gone = q.run("gone", "hold", &[]);
    let admitted = |ledger: &Value| {
        ledger["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["handle"] == gone && e["phase"] == "admitted")
            .cloned()
    };
    let mut owner = 0;
    q.0.wait("the held run takes its seat", || {
        admitted(&q.good(&["admission"]))
            .map(|entry| owner = entry["waiter_pid"].as_u64().unwrap() as u32)
            .is_some()
    });
    q.0.wait("the held backend starts", || q.started() == ["gone"]);
    assert_eq!(unsafe { libc::kill(owner as i32, libc::SIGKILL) }, 0);
    q.0.wait("the seat's owner exits", || !process_state::is_alive(owner));
    q.release();
    fs::remove_dir_all(q.dir(&gone)).unwrap();
    assert_eq!(admitted(&q.good(&["admission"])), None);
    let next = q.run("next", "success", &[]);
    q.finish(&next);
    assert_eq!(q.started(), ["gone", "next"]);
}

/// The test process resolves host admission under the build output. Rejects a
/// run enrolled from a test taking a seat in the operator's ledger.
#[test]
fn the_test_process_keeps_its_ledger_under_the_build_output() {
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
    let ledger = agent_delegate::admission::directory().unwrap();
    assert!(ledger.starts_with(&target), "{}", ledger.display());
}

/// A stale kernel boot cannot lend its queue place to a reused live PID.
/// Rejects accepting PID/start ticks without the retained boot identity.
#[test]
fn a_waiter_from_a_previous_boot_cannot_hold_a_queue_place() {
    use std::os::fd::AsRawFd;
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let old = q.run("previous-boot", "success", &[]);
    let dir = q.0.root.join("state/agent-delegate/pools");
    let lock = fs::OpenOptions::new()
        .write(true)
        .open(dir.join("host-admission.lock"))
        .unwrap();
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    let file = dir.join("host-admission.json");
    let mut ledger: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    let entry = ledger["entries"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["handle"] == old)
        .unwrap();
    entry["waiter_boot_id"] = json!("invented-prior-boot");
    fs::write(file, serde_json::to_vec(&ledger).unwrap()).unwrap();
    drop(lock);
    let ledger = q.good(&["admission"]);
    let entry = ledger["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["handle"] == old)
        .unwrap();
    assert_eq!(
        entry["phase"], "waiter-lost",
        "a waiter from another boot retained its place: {entry}"
    );
    let exit: Value = serde_json::from_slice(&fs::read(q.dir(&old).join("exit")).unwrap()).unwrap();
    assert_eq!(exit["kind"], "launch-failed");
    q.cap("backend", "pi", "1");
    let next = q.run("next", "success", &[]);
    q.finish(&next);
    assert_eq!(q.started(), ["next"]);
}

/// Claim: queued cancellation finishes without projecting a result into
/// its lifecycle record, and a later status read yields typed missing.
/// Rejects result retention or a synchronous terminal read under admission.
#[test]
fn queued_terminal_results_do_not_reenter_admission() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    let q = Queue::new();
    q.cap("backend", "pi", "0");
    let handle = q.run("terminal-result", "success", &[]);
    let mut child = q
        .command()
        .args(["cancel", &handle])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("queued cancellation deadlocked while recording its terminal result");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success(), "queued cancellation failed: {status}");
    let status = q.good(&["status", &handle, "--json"]);
    assert_eq!(status["state"]["terminal"], "cancelled");
    assert!(status["message"].is_null());
    assert_eq!(status["message_unreadable"]["state"], "missing");
    assert!(status["state"]["exit"].get("message").is_none());
    assert!(status["state"]["exit"].get("message_unreadable").is_none());
}
