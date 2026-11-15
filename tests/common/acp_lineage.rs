//! The T3 stand-in retains a wait call until its run ends, records its
//! request, and can refuse or answer late. Tests supply T3's nested fronts,
//! child-first Stop and late terminal prompt at their protocol boundaries.

use super::*;

const SECRET: &str = "Bearer invented-lineage-credential";
const BRIDGE: &str = r#"#!/usr/bin/env python3
import json, os, sys, time
a=json.loads(sys.argv[3])
root=os.path.dirname(os.environ['BACKEND_LOG'])
handle=a['task'].split()[-1]
with open(root+'/bridge.jsonl','a') as f:
    f.write(json.dumps({'args':a,'bridge':sys.argv[1:3], 'authorized':bool(os.environ.get('T3_ACP_MCP_AUTHORIZATION'))})+'\n')
if a['mode']=='async':
    print(json.dumps({'structuredContent':{'taskId':'task:'+handle,'childThreadId':'thread:'+handle},'isError':False}))
    sys.exit(0)
until=time.monotonic()+60
while os.path.exists(root+'/bridge.fail-late') and time.monotonic()<until:
    time.sleep(0.02)
if os.path.exists(root+'/bridge.fail'):
    print('bridge refused '+os.environ['T3_ACP_MCP_AUTHORIZATION'],file=sys.stderr)
    sys.exit(1)
until=time.monotonic()+60
run=os.environ['XDG_STATE_HOME']+'/agent-delegate/runs/'+handle
while not os.path.exists(run+'/exit') and time.monotonic()<until:
    time.sleep(0.02)
while os.path.exists(root+'/bridge.block') and time.monotonic()<until:
    time.sleep(0.02)
print(json.dumps({'structuredContent':{'taskId':'task:'+handle,'childThreadId':'thread:'+handle},'isError':False}))
"#;

impl Fixture {
    fn lineage_front(&self, thread: &str) -> Front {
        executable::write_executable(&self.bin.join("t3-stand-in"), BRIDGE);
        self.start_launching(&[
            ("T3CODE_THREAD_ID", thread),
            (
                "T3_ACP_MCP_NODE",
                self.bin.join("t3-stand-in").to_str().unwrap(),
            ),
            ("T3_ACP_MCP_AUTHORIZATION", SECRET),
            ("T3_ACP_MCP_ENDPOINT", "http://fixture.invalid/mcp"),
        ])
    }

    fn lineage_run(&self, name: &str, caller: Option<&str>) -> String {
        let brief = self.root.join(format!("{name}.brief"));
        fs::write(
            &brief,
            format!(
                "scenario: hold\n{}\n{name}",
                if name.starts_with("final-hold-") {
                    "scenario: final-hold"
                } else if name.starts_with("failing-") {
                    "scenario: fail"
                } else {
                    ""
                }
            ),
        )
        .unwrap();
        let mut command = self.command();
        command
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--memory-max",
                "64M",
                "--brief",
            ])
            .arg(brief)
            .arg("--repo")
            .arg(&self.work)
            .env("BACKEND_GATE", self.root.join(format!("{name}.done")));
        if let Some(caller) = caller {
            let (harness, caller) = caller
                .strip_prefix("codex:")
                .map_or(("claude", caller), |id| ("codex", id));
            command.args(["--caller-harness", harness, "--caller-session", caller]);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = String::from_utf8_lossy(&output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        wait_for("executor identity", || {
            self.meta(&handle)["session_id"].is_string()
        });
        handle
    }

    fn bridge_calls(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("bridge.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn projection(&self, handle: &str) -> Value {
        fs::read(
            self.state
                .join("agent-delegate/acp/projections")
                .join(format!("{handle}.json")),
        )
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(Value::Null)
    }

    fn finish_lineage(&self, name: &str, handle: &str) {
        fs::write(self.root.join(format!("{name}.done")), "").unwrap();
        self.wait_exit(handle);
    }
}

fn view(front: &mut Front, fixture: &Fixture, handle: &str) -> (String, u64) {
    let session = front.new_session(&fixture.cwd());
    let id = front.send("session/prompt", json!({"sessionId":session,"prompt":t3_first_prompt(&format!("agent-delegate: handle {handle}"))}));
    wait_for("view bound", || {
        fixture
            .handles(&session)
            .last()
            .is_some_and(|last| last == handle)
    });
    (session, id)
}

/// Claim: only runs whose caller equals the executor's harness AND session
/// are nested, once over concurrent fronts, load, replay and front death.
/// Rejects in-memory deduplication, caller-id-only matching, and projecting
/// an existing T3 view. The stand-in keeps wait calls live like T3 does.
#[test]
fn lineage_once_across_restart_and_two_fronts() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let other = f.lineage_run("other", Some("another-caller"));
    let wrong_harness = f.lineage_run("wrong-harness", Some(&format!("codex:{executor}")));
    let existing = f.lineage_run("existing", Some(&executor));
    let mut meta = f.meta(&existing);
    meta["t3_thread"] = json!("already-shown");
    fs::write(f.run_file(&existing, "meta.json"), meta.to_string()).unwrap();
    let mut first = f.lineage_front("parent-thread");
    let (session, _) = view(&mut first, &f, &parent);
    wait_for("one projected descendant", || !f.bridge_calls().is_empty());
    first.quiet_for(Duration::from_millis(200));
    assert_eq!(
        f.bridge_calls().len(),
        1,
        "projected an unrelated caller or existing T3 view"
    );
    let mut second = f.lineage_front("parent-thread");
    second.result("session/load", json!({"sessionId":session}));
    let second_id = second.send("session/prompt", json!({"sessionId":session,"prompt":t3_first_prompt(&format!("agent-delegate: handle {parent}"))}));
    second.quiet_for(Duration::from_millis(250));
    first.kill();
    let mut third = f.lineage_front("parent-thread");
    let (_, third_id) = view(&mut third, &f, &parent);
    third.quiet_for(Duration::from_millis(250));
    let calls = f.bridge_calls();
    assert_eq!(calls.len(), 1, "duplicate projection across fronts");
    assert_eq!(
        calls[0]["args"]["task"],
        format!("agent-delegate: handle {child}")
    );
    assert_eq!(
        calls[0]["args"]["mode"], "wait",
        "async mode injects a completion prompt"
    );
    assert_eq!(calls[0]["args"]["timeoutMs"], 3600000);
    assert!(
        calls[0]["args"].get("target").is_none(),
        "the provider instance is inherited from this front's T3 scope"
    );
    assert_eq!(calls[0]["authorized"], true);
    f.finish_lineage("parent", &parent);
    assert_eq!(second.answer(second_id)["result"]["stopReason"], "end_turn");
    assert_eq!(third.answer(third_id)["result"]["stopReason"], "end_turn");
    f.finish_lineage("child", &child);
    f.finish_lineage("other", &other);
    f.finish_lineage("wrong-harness", &wrong_harness);
    f.finish_lineage("existing", &existing);
    second.close();
    third.close();
}

/// Claim: a projected child remains deliverable to its origin, and its
/// frontend has no consumer of record to acknowledge. Rejects treating
/// viewing a run as completion consumption or a dispatch with a new origin.
#[test]
fn lineage_view_preserves_caller_completion_and_credentials() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let before = f.meta(&child);
    let mut front = f.lineage_front("parent-thread");
    let (_, parent_id) = view(&mut front, &f, &parent);
    wait_for("projection", || f.bridge_calls().len() == 1);
    let mut child_front = f.lineage_front(&format!("thread:{child}"));
    let (_, child_id) = view(&mut child_front, &f, &child);
    // Register the origin adapter before completion, as its watermark requires.
    let initial = f
        .command()
        .args([
            "attach",
            "--caller-harness",
            "claude",
            "--caller-session",
            &executor,
            "--consumer",
            "fixture-caller",
        ])
        .output()
        .unwrap();
    assert!(initial.status.success());
    f.finish_lineage("child", &child);
    child_front.answer(child_id);
    assert_eq!(f.meta(&child)["caller"], before["caller"]);
    assert!(
        f.meta(&child)["consumer"].is_null(),
        "projection took completion ownership"
    );
    assert!(
        !f.events(&child)
            .iter()
            .any(|row| row["kind"] == "acknowledged"),
        "view consumed the caller's completion"
    );
    let delivered = f
        .command()
        .args([
            "attach",
            "--caller-harness",
            "claude",
            "--caller-session",
            &executor,
            "--consumer",
            "fixture-caller",
        ])
        .output()
        .unwrap();
    assert!(delivered.status.success(), "{delivered:?}");
    assert!(
        String::from_utf8_lossy(&delivered.stdout).contains(&child),
        "origin lost its completion: {delivered:?}"
    );
    let mut launched = f.lineage_front("credential-launch-thread");
    let launch_session = launching_session(&mut launched, &f);
    launched.prompt(&launch_session, text_prompt("credential retention check"));
    let fresh = f.handles(&launch_session).pop().unwrap();
    for launch in f.backend_log() {
        assert_eq!(launch["t3"], json!({}), "backend inherited T3 access");
    }
    for handle in [&parent, &child, &fresh] {
        for (path, bytes) in snapshot(f.run_file(handle, "meta.json").parent().unwrap()) {
            assert!(
                !String::from_utf8_lossy(&bytes).contains(SECRET),
                "credential retained in {}",
                path.display()
            );
        }
    }
    assert!(!front.written().contains(SECRET));
    f.finish_lineage("parent", &parent);
    front.answer(parent_id);
    child_front.close();
    launched.close();
    front.close();
}

/// Claim: R's turn ends with R even when its child and bridge wait remain
/// live; a late notice repeats R's last message verbatim and starts nothing.
/// Mirrors T3's normal-parent-end and delayed-summary checks. Rejects joining
/// wait workers to the parent turn, and steering/resuming a child notice.
#[test]
fn lineage_late_notice_repeats_result_without_starting_work() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let mut front = f.lineage_front("parent-thread");
    let (session, id) = view(&mut front, &f, &parent);
    wait_for("projection", || f.bridge_calls().len() == 1);
    f.finish_lineage("parent", &parent);
    assert_eq!(front.answer(id)["result"]["stopReason"], "end_turn");
    assert!(
        f.exit(&child).is_none(),
        "parent completion cancelled child"
    );
    let final_message = f.session_record(&session).unwrap()["final_message"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(final_message, "final: parent");
    f.finish_lineage("child", &child);
    wait_for("task id retained before notice", || {
        f.projection(&child)["task_id"].is_string()
    });
    let count = f.runs().len();
    // A fresh process loads exactly as T3 does after an idle front closes.
    front.close();
    let mut loaded = f.lineage_front("parent-thread");
    loaded.result("session/load", json!({"sessionId":session}));
    loaded.notifications.clear();
    let notice = format!("Delegated task task:{child} (run {child}) [completed]:\nchild result");
    assert_eq!(
        loaded.prompt(&session, text_prompt(&notice))["stopReason"],
        "end_turn"
    );
    assert_eq!(
        loaded.agent_text(&session),
        final_message,
        "late child summary replaced the parent's result"
    );
    assert_eq!(f.runs().len(), count, "notice launched or resumed work");
    assert!(!f
        .events(&parent)
        .iter()
        .any(|event| event["kind"] == "steer"));
    loaded.notifications.clear();
    loaded.prompt(
        &session,
        text_prompt("Delegated task somebody-elses-task (ordinary) [completed]:\nnew input"),
    );
    assert_eq!(
        f.runs().len(),
        count + 1,
        "unowned task notice was swallowed"
    );
    loaded.close();
}

/// Claim: a late T3 task notice is still recognized after the front holding
/// its wait call dies. Mirrors T3's delayed-summary check across process
/// death. Rejects depending on a task id available only in a wait result.
#[test]
fn lineage_late_notice_after_wait_front_dies_keeps_the_parent_result() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    fs::write(f.root.join("bridge.block"), "").unwrap();
    let mut front = f.lineage_front("parent-thread");
    let (session, id) = view(&mut front, &f, &parent);
    wait_for("projection", || f.bridge_calls().len() == 1);
    f.finish_lineage("parent", &parent);
    front.answer(id);
    let request = f.bridge_calls()[0]["args"]["clientRequestId"]
        .as_str()
        .unwrap()
        .to_owned();
    front.kill();
    // No task id was returned to the dead process. T3's local task id
    // encodes the durable request key, including the command separators.
    assert!(f.projection(&child)["task_id"].is_null());
    f.finish_lineage("child", &child);
    let count = f.runs().len();
    let mut loaded = f.lineage_front("parent-thread");
    loaded.result("session/load", json!({"sessionId":session}));
    loaded.notifications.clear();
    loaded.prompt(&session, text_prompt(&format!("Delegated task node:delegated-task:command%3Amcp%3Afixture%3Adelegate-task%3A{request} (child) [completed]:\nchild result")));
    assert_eq!(
        loaded.agent_text(&session),
        "final: parent",
        "lost ownership of the dead front's task notice"
    );
    assert_eq!(
        f.runs().len(),
        count,
        "orphaned wait notice resumed the parent"
    );
    fs::remove_file(f.root.join("bridge.block")).unwrap();
    loaded.close();
}

/// Claim: a failed run's child notice repeats the run's own reply verbatim,
/// without its frontend exit annotation. Mirrors T3's delayed-summary check;
/// rejects replacing the run's answer with the frontend's failure sentence.
#[test]
fn lineage_failed_parent_notice_repeats_its_own_final_message() {
    let f = Fixture::new();
    let parent = f.lineage_run("failing-parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let mut front = f.lineage_front("parent-thread");
    let (session, id) = view(&mut front, &f, &parent);
    wait_for("projection", || f.bridge_calls().len() == 1);
    f.finish_lineage("failing-parent", &parent);
    front.answer(id);
    assert!(front.agent_text(&session).contains("exit status 3"));
    f.finish_lineage("child", &child);
    wait_for("projected task id", || {
        f.projection(&child)["task_id"].is_string()
    });
    front.notifications.clear();
    front.prompt(
        &session,
        text_prompt(&format!(
            "Delegated task task:{child} (child) [completed]:\nchild answer"
        )),
    );
    assert_eq!(
        front.agent_text(&session),
        "final: failing-parent",
        "exit annotation replaced the run's final reply"
    );
    front.close();
}

/// Claim: direct cancel of R leaves a child running; T3's parent Stop
/// sends child-first session/cancel to both visible fronts and cancels both.
/// Mirrors the tree Stop check, rejecting a view that suppresses child Stop.
#[test]
fn lineage_parent_tree_stop_and_direct_cancel_have_distinct_boundaries() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let cancelled = f.command().args(["cancel", &parent]).output().unwrap();
    assert!(cancelled.status.success());
    f.wait_exit(&parent);
    assert!(
        f.exit(&child).is_none(),
        "direct cancel cascaded by caller lineage"
    );
    f.finish_lineage("child", &child);

    let parent = f.lineage_run("tree-parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("tree-child", Some(&executor));
    let mut p = f.lineage_front("tree-parent-thread");
    let (ps, pi) = view(&mut p, &f, &parent);
    wait_for("projection", || f.bridge_calls().len() == 1);
    let mut c = f.lineage_front(&format!("thread:{child}"));
    let (cs, ci) = view(&mut c, &f, &child);
    c.cancel(&cs);
    p.cancel(&ps);
    assert_eq!(c.answer(ci)["result"]["stopReason"], "cancelled");
    assert_eq!(p.answer(pi)["result"]["stopReason"], "cancelled");
    wait_for("both runs cancelled", || {
        was_cancelled(&f, &parent) && was_cancelled(&f, &child)
    });
    c.close();
    p.close();
}

/// Claim: T3's child-only Stop cancels that run; its child-first parent Stop
/// cancels both projected runs. Direct cancel HANDLE selects only that run.
/// Mirrors T3's two nested-Stop checks; rejects a frontend caller cascade.
#[test]
fn lineage_stop_boundaries_and_recursive_depth() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    let child_executor = f.meta(&child)["session_id"].as_str().unwrap().to_owned();
    let grandchild = f.lineage_run("grandchild", Some(&child_executor));
    let mut p = f.lineage_front("parent-thread");
    let (_ps, pi) = view(&mut p, &f, &parent);
    let mut c = f.lineage_front(&format!("thread:{child}"));
    let (cs, ci) = view(&mut c, &f, &child);
    wait_for("recursive projection", || f.bridge_calls().len() == 2);
    c.cancel(&cs);
    assert_eq!(c.answer(ci)["result"]["stopReason"], "cancelled");
    wait_for("child cancelled", || was_cancelled(&f, &child));
    assert!(f.exit(&parent).is_none(), "child Stop cancelled its parent");
    assert!(
        f.exit(&grandchild).is_none(),
        "single-run cancel selected descendants itself"
    );
    // T3's tree Stop delivers separate cancels, deepest front first.
    let mut g = f.lineage_front(&format!("thread:{grandchild}"));
    let (gs, gi) = view(&mut g, &f, &grandchild);
    g.cancel(&gs);
    g.answer(gi);
    wait_for("grandchild cancelled", || was_cancelled(&f, &grandchild));
    let cancelled = f.command().args(["cancel", &parent]).output().unwrap();
    assert!(cancelled.status.success());
    p.answer(pi);
    assert!(was_cancelled(&f, &parent));
    g.close();
    c.close();
    p.close();
}

/// Claim: refused/missing bridges leave the run and turn live, say why once,
/// redact the credential, and retry on a subsequent turn. Rejects fatal
/// projection errors, a retry loop, or permanent success marking on failure.
#[test]
fn lineage_failed_projection_retries_without_failing_the_run() {
    let f = Fixture::new();
    let parent = f.lineage_run("parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    fs::write(f.root.join("bridge.fail"), "").unwrap();
    let mut p = f.lineage_front("parent-thread");
    let (session, _) = view(&mut p, &f, &parent);
    p.until(&session, "projection failure", |u| {
        u["content"]["text"]
            .as_str()
            .is_some_and(|t| t.contains("Descendants are not shown"))
    });
    p.quiet_for(Duration::from_millis(300));
    assert_eq!(
        p.agent_text(&session)
            .matches("Descendants are not shown")
            .count(),
        1
    );
    assert!(
        !p.written().contains(SECRET),
        "credential leaked from refused bridge"
    );
    assert!(f.exit(&parent).is_none());
    assert!(f.exit(&child).is_none());
    assert_eq!(
        f.bridge_calls().len(),
        1,
        "failed projection retried in the same turn"
    );
    p.kill();
    fs::remove_file(f.root.join("bridge.fail")).unwrap();
    let mut next = f.lineage_front("parent-thread");
    let (_, id) = view(&mut next, &f, &parent);
    wait_for("retry on next turn", || f.bridge_calls().len() == 2);
    assert_eq!(
        f.bridge_calls()[0]["args"]["clientRequestId"],
        f.bridge_calls()[1]["args"]["clientRequestId"]
    );
    f.finish_lineage("parent", &parent);
    next.answer(id);
    f.finish_lineage("child", &child);
    next.close();
}

fn start_swarm(f: &Fixture) -> Child {
    executable::write_executable(
        &f.bin.join("arc"),
        "#!/bin/sh\necho 'fixture ledger unavailable' >&2\nexit 1\n",
    );
    let mut lanes = Vec::new();
    for name in ["one", "two"] {
        let brief = f.root.join(format!("{name}.md"));
        fs::write(&brief, format!("scenario: hold\n{name}")).unwrap();
        lanes.push(json!({"id":name,"repo":f.work,"brief":brief,"profile":"implement","backend":"claude", "subject":{"change":format!("fixture-{name}")},"memory_max":"64M"}));
    }
    let manifest = f.root.join("swarm.json");
    fs::write(
        &manifest,
        json!({"schema":"agent-delegate-swarm/1","id":"fixture", "lanes":lanes}).to_string(),
    )
    .unwrap();
    let child = f
        .command()
        .args(["swarm", "start"])
        .arg(manifest)
        .arg("--foreground")
        .env("BACKEND_GATE", f.root.join("swarm.done"))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for("swarm lane launches", || {
        swarm_state(f)["lanes"]
            .as_object()
            .is_some_and(|lanes| lanes.values().all(|lane| lane["phase"] == "running"))
    });
    child
}

fn swarm_state(f: &Fixture) -> Value {
    let transactions = f.state.join("agent-delegate/swarms/fixture/transactions");
    let latest = fs::read_dir(transactions)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .max();
    latest
        .and_then(|path| fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .map(|value| value["state"].clone())
        .unwrap_or(Value::Null)
}

/// Claim: two fronts on a swarm project each retained lane once, show the
/// central feed, and end with exactly the CLI report. Rejects a refused
/// directive, one thread per swarm with hidden lanes, or invented summaries.
#[test]
fn lineage_swarm_projects_once_and_ends_with_report() {
    let f = Fixture::new();
    let mut controller = start_swarm(&f);
    let mut first = f.lineage_front("swarm-thread");
    let session = first.new_session(&f.cwd());
    let id = first.start_prompt(&session, "agent-delegate: swarm fixture");
    wait_for("swarm projections", || f.bridge_calls().len() == 2);
    let mut second = f.lineage_front("swarm-thread");
    second.result("session/load", json!({"sessionId":session}));
    let second_id = second.start_prompt(&session, "watch the swarm");
    second.quiet_for(Duration::from_millis(200));
    assert_eq!(f.bridge_calls().len(), 2, "swarm lanes projected twice");
    assert!(
        second.agent_text(&session).contains("Swarm #"),
        "central event feed missing"
    );
    fs::write(f.root.join("swarm.done"), "").unwrap();
    let status = controller.wait().unwrap();
    assert!(status.success());
    assert_eq!(first.answer(id)["result"]["stopReason"], "end_turn");
    assert_eq!(second.answer(second_id)["result"]["stopReason"], "end_turn");
    let report = f
        .command()
        .args(["swarm", "report", "fixture"])
        .output()
        .unwrap();
    assert!(report.status.success());
    assert_eq!(
        f.session_record(&session).unwrap()["final_message"],
        String::from_utf8(report.stdout).unwrap()
    );
    first.close();
    second.close();
}

/// Claim: Stop on the swarm thread invokes swarm cancel and cancels every
/// lane, including undispatched work. Rejects cancelling a made-up run id
/// or ending the view while leaving the swarm admitting lanes.
#[test]
fn lineage_swarm_stop_cancels_lanes() {
    let f = Fixture::new();
    let mut controller = start_swarm(&f);
    let mut front = f.lineage_front("swarm-thread");
    let session = front.new_session(&f.cwd());
    let id = front.start_prompt(&session, "agent-delegate: swarm fixture");
    wait_for("swarm projections", || f.bridge_calls().len() == 2);
    front.cancel(&session);
    assert_eq!(front.answer(id)["result"]["stopReason"], "cancelled");
    wait_for("swarm cancelled", || {
        swarm_state(&f)["lanes"]
            .as_object()
            .is_some_and(|lanes| lanes.values().all(|lane| lane["phase"] == "cancelled"))
    });
    assert_eq!(swarm_state(&f)["paused"], true);
    assert!(controller.wait().unwrap().success());
    front.close();
}

/// Claim: a late projection diagnostic stays visible without becoming the
/// delegated run's result: the session retains the run's final message.
/// Rejects retaining the bridge warning as the result.
#[test]
fn lineage_projection_warning_preserves_parent_result() {
    let f = Fixture::new();
    let parent = f.lineage_run("final-hold-parent", None);
    let executor = f.meta(&parent)["session_id"].as_str().unwrap().to_owned();
    let child = f.lineage_run("child", Some(&executor));
    fs::write(f.root.join("bridge.fail"), "").unwrap();
    fs::write(f.root.join("bridge.fail-late"), "").unwrap();
    let mut front = f.lineage_front("parent-thread");
    let (session, id) = view(&mut front, &f, &parent);
    wait_for("projection call", || f.bridge_calls().len() == 1);
    fs::write(f.root.join("final-hold-parent.done"), "").unwrap();
    front.until(
        &session,
        "backend final reply",
        says("final: final-hold-parent"),
    );
    fs::remove_file(f.root.join("bridge.fail-late")).unwrap();
    front.until(
        &session,
        "late projection warning",
        says("Descendants are not shown"),
    );
    fs::write(f.root.join("final-hold-parent.done.exit"), "").unwrap();
    assert_eq!(front.answer(id)["result"]["stopReason"], "end_turn");
    f.finish_lineage("child", &child);
    let text = front.agent_text(&session);
    assert!(text.contains("final: final-hold-parent"), "{text}");
    assert!(text.contains("Descendants are not shown"), "{text}");
    assert_eq!(
        f.session_record(&session).unwrap()["final_message"],
        "final: final-hold-parent",
        "projection warning replaced the run result"
    );
    front.close();
}
