use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    fn new(fake_manager: bool) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/memory-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&repo).unwrap();
        let brief = root.join("brief.md");
        fs::write(&brief, "memory fixture").unwrap();
        fs::write(
            bin.join("agent-routing"),
            "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"pi\",\"effort\":\"low\",\"model\":\"fixture\",\"profile\":\"extract\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n",
        ).unwrap();
        fs::write(
            bin.join("pi"),
            "#!/usr/bin/env python3\nimport os, time\nmode=os.environ['MEMORY_FIXTURE_MODE']\nif mode=='oom':\n    chunks=[]\n    while True: chunks.append(bytearray(4*1024*1024))\nelif mode=='wait':\n    pid=os.fork()\n    if pid==0:\n        while True: time.sleep(1)\n    with open(os.environ['MEMORY_FIXTURE_CHILD'], 'w') as file: file.write(str(pid))\n    print('ready',flush=True)\n    while True: time.sleep(1)\nelse:\n    print('complete',flush=True)\n",
        ).unwrap();
        if fake_manager {
            fs::write(
                bin.join("systemctl"),
                "#!/bin/sh\necho 'manager unavailable' >&2\nexit 1\n",
            )
            .unwrap();
        }
        for name in ["agent-routing", "pi"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
        if fake_manager {
            fs::set_permissions(bin.join("systemctl"), fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self {
            root,
            bin,
            state,
            repo,
            brief,
        }
    }

    fn command(&self, mode: &str) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("MEMORY_FIXTURE_MODE", mode)
            .env("MEMORY_FIXTURE_CHILD", self.root.join("child.pid"));
        command
    }

    fn run(&self, mode: &str, cap: Option<&str>) -> (String, String) {
        let mut command = self.command(mode);
        command
            .args(["run", "--profile", "extract", "--backend", "pi", "--repo"])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief);
        if let Some(cap) = cap {
            command.args(["--memory-max", cap]);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        (handle, String::from_utf8(output.stderr).unwrap())
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn wait_exit(&self, handle: &str) -> Value {
        let paths = self.paths(handle);
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(exit) = paths.read_exit().unwrap() {
                return serde_json::to_value(exit).unwrap();
            }
            assert!(Instant::now() < deadline, "run did not exit: {handle}");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn scope_available() -> bool {
    Command::new("systemd-run")
        .args([
            "--user",
            "--scope",
            "--quiet",
            "-p",
            "MemoryMax=32M",
            "-p",
            "MemorySwapMax=0",
            "--",
            "true",
        ])
        .output()
        .is_ok_and(|output| output.status.success())
}

#[test]
fn scope_kills_over_limit_and_cancel_reaches_its_process_group() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let fixture = Fixture::new(false);
    let (fast, _) = fixture.run("fast", Some("64M"));
    assert_eq!(fixture.wait_exit(&fast)["status"], 0);
    let (oom, _) = fixture.run("oom", Some("64M"));
    let exit = fixture.wait_exit(&oom);
    assert_eq!(exit["status"], 137);
    assert!(
        exit["reason"].as_str().unwrap().contains("memory-limit"),
        "{exit}"
    );
    assert!(exit["reason"].as_str().unwrap().contains("oom_kill="));
    let meta = fixture.paths(&oom).read_meta().unwrap();
    let memory = meta.memory.unwrap();
    assert!(memory.applied);
    assert!(memory.oom_kill > 0);
    assert_eq!(memory.requested_bytes, 64 * 1024 * 1024);
    let unit = memory.unit.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", &format!("{unit}.scope")])
        .status()
        .unwrap()
        .success()
    {
        assert!(Instant::now() < deadline, "scope still active after exit");
        thread::sleep(Duration::from_millis(20));
    }

    let (waiting, _) = fixture.run("wait", Some("64M"));
    let child_file = fixture.root.join("child.pid");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !child_file.exists() {
        assert!(Instant::now() < deadline, "capped backend did not start");
        thread::sleep(Duration::from_millis(20));
    }
    let child_pid: u32 = fs::read_to_string(&child_file).unwrap().parse().unwrap();
    let output = fixture
        .command("wait")
        .args(["cancel", &waiting, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let exit = fixture.wait_exit(&waiting);
    assert!(exit["reason"]
        .as_str()
        .unwrap()
        .contains("user-cancellation"));
    let memory = fixture.paths(&waiting).read_meta().unwrap().memory.unwrap();
    assert!(memory.applied);
    let unit = memory.unit.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", &format!("{unit}.scope")])
        .status()
        .unwrap()
        .success()
    {
        assert!(Instant::now() < deadline, "cancelled scope still active");
        thread::sleep(Duration::from_millis(20));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    while Path::new(&format!("/proc/{child_pid}/stat")).exists() {
        let stat = fs::read_to_string(format!("/proc/{child_pid}/stat")).unwrap_or_default();
        if stat
            .split(')')
            .nth(1)
            .is_some_and(|tail| tail.trim_start().starts_with('Z'))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "descendant survived cancellation"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn unavailable_manager_runs_unbounded_and_records_why() {
    let fixture = Fixture::new(true);
    let config = fixture.root.join("config/agent-delegate");
    fs::create_dir_all(&config).unwrap();
    fs::write(
        config.join("config.json"),
        r#"{"memory_max":"48M","memory_total":"1G"}"#,
    )
    .unwrap();
    let (handle, stderr) = fixture.run("fast", None);
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0);
    assert_eq!(stderr.matches("running unbounded").count(), 1);
    let inspected = fixture
        .command("fast")
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(inspected.status.success());
    assert!(!String::from_utf8_lossy(&inspected.stderr).contains("running unbounded"));
    let paths = fixture.paths(&handle);
    let memory = paths.read_meta().unwrap().memory.unwrap();
    assert_eq!(memory.requested_bytes, 48 * 1024 * 1024);
    assert_eq!(memory.total_bytes, 1024 * 1024 * 1024);
    assert!(!memory.applied);
    assert!(memory
        .unavailable_reason
        .unwrap()
        .contains("manager unavailable"));
    let events = agent_delegate::events::read(&paths).unwrap();
    assert_eq!(
        events[0].data["memory"]["requested_bytes"],
        48 * 1024 * 1024
    );
}
