mod common;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static PROBE_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Probe {
    root: PathBuf,
}

impl Probe {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "route-boundary-probe-{}-{}",
                std::process::id(),
                PROBE_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(
            root.join("Cargo.toml"),
            format!(
                concat!(
                    "[package]\n",
                    "name = \"route-boundary-probe\"\n",
                    "version = \"0.0.0\"\n",
                    "edition = \"2021\"\n\n",
                    "[dependencies]\n",
                    "agent-delegate = {{ path = {:?} }}\n",
                    "serde_json = \"1\"\n"
                ),
                env!("CARGO_MANIFEST_DIR")
            ),
        )
        .unwrap();
        fs::write(
            root.join("src/main.rs"),
            r##"use agent_delegate::parse_route;

fn main() {
    let forged = r#"{
        "backend":"codex","effort":"max","model":"a-model-no-resolver-would-pick",
        "profile":"implement","provider":"whoever","route_version":"forged",
        "stability":"stable"
    }"#;
    match parse_route(forged) {
        Ok(route) => panic!("BYPASS OPEN: built a Route naming model {:?}", route.model),
        Err(e) => println!("refused as intended: {e}"),
    }
}
"##,
        )
        .unwrap();
        Self { root }
    }

    fn write_main(&self, source: &str) {
        fs::write(self.root.join("src/main.rs"), source).unwrap();
    }

    fn cargo(&self, command: &str) -> Output {
        Command::new("cargo")
            .env_remove("CARGO_MAKEFLAGS")
            .env("RUSTC", Path::new(env!("CARGO")).with_file_name("rustc"))
            .args([
                command,
                "--quiet",
                "--offline",
                "--manifest-path",
                self.root.join("Cargo.toml").to_str().unwrap(),
                "--target-dir",
                self.root.join("target").to_str().unwrap(),
            ])
            .output()
            .unwrap()
    }
}

#[test]
fn route_is_not_publicly_deserializable() {
    let probe = Probe::new();
    probe.write_main(
        r#"use agent_delegate::Route;

fn main() {
    let _: Route = serde_json::from_str("{}").unwrap();
}
"#,
    );
    let build = probe.cargo("build");
    assert!(
        !build.status.success(),
        "outside crate deserialized a Route"
    );
    let stderr = String::from_utf8_lossy(&build.stderr);
    assert!(
        stderr.contains("Route") && stderr.contains("Deserialize"),
        "route probe failed for an unrelated reason:\n{stderr}"
    );
}

impl Drop for Probe {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn an_outside_caller_cannot_assert_a_route() {
    let probe = Probe::new();
    let build = probe.cargo("build");
    if !build.status.success() {
        let stderr = String::from_utf8_lossy(&build.stderr);
        assert!(
            stderr.contains("parse_route")
                && (stderr.contains("private") || stderr.contains("no `parse_route`")),
            "route probe failed for an unrelated reason:\n{stderr}"
        );
        return;
    }

    let run = probe.cargo("run");
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
}

#[test]
fn resolve_route_accepts_the_resolvers_json_shape() {
    let route = common::resolved_route(
        "extract",
        "codex",
        r#"{
            "backend":"codex","effort":"low","model":"example-model-1",
            "profile":"extract","provider":"openai-codex",
            "route_version":"5bf2abc9a675","stability":"stable"
        }"#,
    );

    assert_eq!(route.backend, "codex");
    assert_eq!(route.effort, "low");
    assert_eq!(route.model, "example-model-1");
    assert_eq!(route.profile, "extract");
    assert_eq!(route.provider, "openai-codex");
    assert_eq!(route.route_version, "5bf2abc9a675");
    assert_eq!(route.stability, "stable");
}
