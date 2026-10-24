//! Record what the binary was built from, for `--version`: the version
//! `src/build_version.rs` derives from the checkout's release tags, and the
//! commit with whether the worktree differed from it. A build outside a
//! checkout of this repository reports the manifest's release and an unknown
//! build.

#[path = "src/build_version.rs"]
mod build_version;

use std::path::{Path, PathBuf};
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn watch(path: PathBuf) {
    println!("cargo:rerun-if-changed={}", path.display());
}

fn main() {
    watch(PathBuf::from("build.rs"));
    watch(PathBuf::from("Cargo.toml"));
    watch(PathBuf::from("src"));
    if let (Some(git_dir), Some(common_dir)) = (
        git(&["rev-parse", "--git-dir"]),
        git(&["rev-parse", "--git-common-dir"]),
    ) {
        let git_dir = PathBuf::from(git_dir);
        let common_dir = PathBuf::from(common_dir);
        watch(git_dir.join("HEAD"));
        watch(git_dir.join("index"));
        watch(common_dir.join("packed-refs"));
        watch(common_dir.join("refs/tags"));
        if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
            watch(common_dir.join(branch));
        }
    }
    let root = std::env::var("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR");
    let (version, build) = match build_version::describe(Path::new(&root)) {
        Some(build) => {
            let state = if build.dirty { "dirty" } else { "clean" };
            (build.version, format!("{} ({state})", build.commit))
        }
        None => (
            std::env::var("CARGO_PKG_VERSION").expect("cargo sets CARGO_PKG_VERSION"),
            "unknown".to_owned(),
        ),
    };
    println!("cargo:rustc-env=AGENT_DELEGATE_VERSION={version}");
    println!("cargo:rustc-env=AGENT_DELEGATE_BUILD={build}");
}
