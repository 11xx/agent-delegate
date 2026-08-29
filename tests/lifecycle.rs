use agent_delegate::{
    deadline_from, spawn_detached_with_supervisor, Route, RunMeta, RunMode, RunStore,
    DEFAULT_FIRST_OUTPUT_TIMEOUT,
};
use chrono::Utc;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

fn test_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("target/lifecycle-tests-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn detached_supervisor_runs_a_local_command_and_records_exit() {
    let root = test_root();
    let store = RunStore::new(&root);
    let paths = store.create_run(Some("local"), "pi").unwrap();
    let start = Utc::now();
    let repo = fs::canonicalize(env!("CARGO_MANIFEST_DIR")).unwrap();
    paths
        .write_brief("unused by an argument-prompt command")
        .unwrap();
    paths
        .write_meta(&RunMeta {
            route: Route {
                backend: "pi".to_owned(),
                effort: "low".to_owned(),
                model: "local-test".to_owned(),
                profile: "extract".to_owned(),
                provider: "local".to_owned(),
                route_version: "test".to_owned(),
                stability: "stable".to_owned(),
            },
            backend: "pi".to_owned(),
            mode: RunMode::Run,
            program: "/bin/echo".to_owned(),
            argv: vec!["local-supervisor-ok".to_owned()],
            cwd: repo.clone(),
            repo,
            brief_path: paths.brief.clone(),
            brief_source: "-".to_owned(),
            label: "local".to_owned(),
            session_id: Some("local-test-session".to_owned()),
            child_pid: None,
            start_timestamp: start,
            first_output_deadline: deadline_from(start, DEFAULT_FIRST_OUTPUT_TIMEOUT),
            first_output_timeout_secs: DEFAULT_FIRST_OUTPUT_TIMEOUT,
            first_artifact: None,
            parent_handle: None,
            rerouted_from: None,
            rerouted_to: None,
            stall_reason: None,
            prompt_on_stdin: false,
            report_path: None,
            arc: None,
        })
        .unwrap();

    let supervisor = Path::new(env!("CARGO_BIN_EXE_agent-delegate"));
    let child_pid = spawn_detached_with_supervisor(supervisor, &paths).unwrap();
    assert!(child_pid > 0);

    for _ in 0..100 {
        if let Some(exit) = paths.read_exit().unwrap() {
            assert_eq!(exit.status, 0);
            assert_eq!(exit.reason, None);
            let log = fs::read_to_string(&paths.log).unwrap();
            assert!(log.contains("local-supervisor-ok"));
            let meta = paths.read_meta().unwrap();
            assert_eq!(meta.child_pid, Some(child_pid));
            fs::remove_dir_all(root).unwrap();
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }

    panic!("local supervisor did not write exit");
}
