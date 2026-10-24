#[path = "common/slice_guard.rs"]
mod slice_guard;
use std::process::Command;

fn version_output(flag: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .arg(flag)
        .output()
        .unwrap();
    assert!(output.status.success(), "{flag} failed: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

/// A release is its date, `YYYY.M.D`, with no leading zero and nothing after.
fn is_calver(version: &str) -> bool {
    let fields: Vec<&str> = version.split('.').collect();
    fields.len() == 3
        && fields.iter().all(|field| {
            !field.is_empty()
                && field.chars().all(|c| c.is_ascii_digit())
                && !(field.len() > 1 && field.starts_with('0'))
        })
        && fields[0].len() == 4
        && (1..=12).contains(&fields[1].parse::<u32>().unwrap())
        && (1..=31).contains(&fields[2].parse::<u32>().unwrap())
}

/// The releases a commit of this checkout is tagged with.
fn releases_at(commit: &str) -> Vec<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(env!("CARGO_MANIFEST_DIR"))
        .args(["tag", "--points-at", commit])
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|tag| tag.strip_prefix('v').unwrap_or(tag).to_owned())
        .filter(|release| is_calver(release))
        .collect()
}

#[test]
fn long_version_derives_the_version_from_the_build_it_names() {
    let text = version_output("--version");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "--version printed {text:?}");
    let version = lines[0]
        .strip_prefix("agent-delegate ")
        .expect("the first line names the command");
    let build = lines[1]
        .strip_prefix("build: ")
        .expect("the second line names the build");
    if build == "unknown" {
        assert_eq!(version, env!("CARGO_PKG_VERSION"));
        return;
    }
    let (commit, state) = build
        .split_once(' ')
        .unwrap_or_else(|| panic!("{build:?} is not `<commit> (clean|dirty)`"));
    assert!(commit.len() == 40 && commit.chars().all(|c| c.is_ascii_hexdigit()));
    let dirty = match state {
        "(clean)" => false,
        "(dirty)" => true,
        _ => panic!("{build:?} is not `<commit> (clean|dirty)`"),
    };
    let releases = releases_at(commit);
    if !dirty && !releases.is_empty() {
        assert!(
            releases.iter().any(|release| release == version),
            "a clean build of a release reports it: {version:?} not in {releases:?}"
        );
        return;
    }
    let (release, local) = version
        .split_once("a0.dev")
        .unwrap_or_else(|| panic!("{version:?} is not a development release"));
    assert!(is_calver(release), "{release:?} is not a YYYY.M.D release");
    let (count, local) = local
        .split_once("+g")
        .unwrap_or_else(|| panic!("{version:?} names no commit"));
    assert!(!count.is_empty() && count.chars().all(|c| c.is_ascii_digit()));
    let short = local.strip_suffix(".dirty").unwrap_or(local);
    assert!(
        short.len() >= 4 && commit.starts_with(short),
        "{version:?} names a commit other than {commit}"
    );
    assert_eq!(
        local.ends_with(".dirty"),
        dirty,
        "{version:?} beside {build:?}"
    );
}

#[test]
fn short_version_is_the_version_line_alone() {
    let long = version_output("--version");
    let first = long.lines().next().unwrap();
    assert_eq!(version_output("-V"), format!("{first}\n"));
}
