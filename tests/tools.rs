//! Exact tool allowlists: refused before launch where a backend cannot honour
//! one, and carried to a rerun from the run that declared it.

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A fake routing CLI that resolves any profile onto the requested backend,
/// and silent fake backends that exit without output.
struct ToolsFixture {
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
}

impl ToolsFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/tools-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        for dir in [&bin, &state, &task] {
            fs::create_dir_all(dir).unwrap();
        }
        fs::write(
            bin.join("agent-routing"),
            r#"#!/bin/sh
set -eu
profile=
backend=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    resolve) profile=$2; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"backend":"%s","effort":"low","model":"fixture-model","profile":"%s","provider":"fixture-provider","route_version":"fixture","stability":"stable"}\n' "$backend" "$profile"
"#,
        )
        .unwrap();
        for name in ["pi", "codex", "claude"] {
            fs::write(bin.join(name), "#!/bin/sh\ncat > /dev/null\nexit 0\n").unwrap();
        }
        for name in ["agent-routing", "pi", "codex", "claude"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "Do the tools fixture task.\n").unwrap();
        Self {
            bin,
            state,
            task,
            brief,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn run(&self, backend: &str, tools: &str) -> Output {
        self.command()
            .args(["run", "--profile", "explore", "--backend", backend])
            .args(["--tools", tools, "--first-output-timeout", "0"])
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap()
    }

    fn metas(&self) -> Vec<PathBuf> {
        fn walk(dir: &Path, found: &mut Vec<PathBuf>) {
            let Ok(entries) = fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, found);
                } else if path.file_name().is_some_and(|name| name == "meta.json") {
                    found.push(path);
                }
            }
        }
        let mut found = Vec::new();
        walk(&self.state, &mut found);
        found
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        let path = self
            .metas()
            .into_iter()
            .find(|path| path.parent().unwrap().ends_with(handle))
            .unwrap_or_else(|| panic!("no meta for {handle}"));
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }
}

fn handle(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| panic!("no handle in {stdout}"))
        .to_owned()
}

#[test]
fn codex_refuses_tools_before_creating_a_run() {
    let fixture = ToolsFixture::new();
    let output = fixture.run("codex", "read");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("backend codex cannot restrict its tool set"));
    assert!(fixture.metas().is_empty());
}

#[test]
fn an_unknown_tool_is_refused_with_the_allowed_names() {
    let fixture = ToolsFixture::new();
    let output = fixture.run("pi", "read,telnet");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("read, grep, find, ls, bash, edit, write"),
        "{stderr}"
    );
    assert!(fixture.metas().is_empty());
}

#[test]
fn a_rerun_inherits_the_tool_allowlist() {
    let fixture = ToolsFixture::new();
    let first = fixture.run("pi", "read,bash");
    assert!(
        first.status.success(),
        "pi launch failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let first = handle(&first);
    assert_eq!(
        fixture.meta(&first)["tools"],
        serde_json::json!(["read", "bash"])
    );

    let rerun = fixture.command().args(["rerun", &first]).output().unwrap();
    assert!(
        rerun.status.success(),
        "rerun failed: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    let meta = fixture.meta(&handle(&rerun));
    assert_eq!(meta["tools"], serde_json::json!(["read", "bash"]));
    let argv: Vec<&str> = meta["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    assert!(argv.windows(2).any(|pair| pair == ["--tools", "read,bash"]));
}

/// The comma-separated names following `<backend> accepts ` in `text`.
fn accepted_names(text: &str, backend: &str) -> Vec<String> {
    let marker = format!("{backend} accepts ");
    let start = text
        .find(&marker)
        .unwrap_or_else(|| panic!("no {marker:?} in {text}"))
        + marker.len();
    text[start..]
        .split(|c: char| !(c.is_ascii_lowercase() || c == ','))
        .next()
        .unwrap()
        .split(',')
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

fn stdout_of(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn the_guide_and_help_name_exactly_the_tools_each_backend_accepts() {
    let fixture = ToolsFixture::new();
    let guide = stdout_of(&mut fixture.command());
    let help = stdout_of(fixture.command().args(["run", "--help"]));
    let canonical = ["read", "grep", "find", "ls", "bash", "edit", "write"];

    for (backend, label) in [("pi", "Pi"), ("claude", "Claude")] {
        let in_guide = accepted_names(&guide, label);
        assert_eq!(in_guide, accepted_names(&help, label), "{label} help");
        for name in canonical {
            let output = fixture.run(backend, name);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.success(),
                in_guide.iter().any(|listed| listed == name),
                "{backend} --tools {name} disagrees with the guide {in_guide:?}: {stderr}"
            );
            if !output.status.success() {
                assert_eq!(accepted_names(&stderr, label), in_guide, "{stderr}");
            }
        }
    }
    assert!(!accepted_names(&guide, "Claude").contains(&"ls".to_owned()));
    assert_eq!(accepted_names(&guide, "Pi"), canonical);
}
