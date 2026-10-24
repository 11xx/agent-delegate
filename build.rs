//! Record the source the binary was built from, for `--version`'s second line:
//! the commit and whether tracked files differed from it, or `unknown` for a
//! build outside a checkout of this repository.

use std::path::PathBuf;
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
    // A copy of the crate inside another repository must not report that
    // repository's commit, so the commit counts only while git tracks this
    // crate's own manifest.
    let tracked = git(&["ls-files", "--", "Cargo.toml"]).is_some_and(|files| !files.is_empty());
    let commit = tracked.then(|| git(&["rev-parse", "HEAD"])).flatten();
    let state = commit.as_ref().and_then(|_| {
        git(&["status", "--porcelain", "--untracked-files=no"]).map(|status| {
            if status.is_empty() {
                "clean"
            } else {
                "dirty"
            }
        })
    });
    if let (Some(git_dir), Some(common_dir)) = (
        git(&["rev-parse", "--git-dir"]),
        git(&["rev-parse", "--git-common-dir"]),
    ) {
        let git_dir = PathBuf::from(git_dir);
        let common_dir = PathBuf::from(common_dir);
        watch(git_dir.join("HEAD"));
        watch(git_dir.join("index"));
        watch(common_dir.join("packed-refs"));
        if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
            watch(common_dir.join(branch));
        }
    }
    let build = match (commit, state) {
        (Some(commit), Some(state)) => format!("{commit} ({state})"),
        _ => "unknown".to_owned(),
    };
    println!("cargo:rustc-env=AGENT_DELEGATE_BUILD={build}");
}
