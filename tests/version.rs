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

#[test]
fn long_version_names_the_release_then_the_build_commit() {
    let text = version_output("--version");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "--version printed {text:?}");
    let release = lines[0]
        .strip_prefix("agent-delegate ")
        .expect("the first line names the command");
    assert_eq!(release, env!("CARGO_PKG_VERSION"));
    assert!(is_calver(release), "{release:?} is not a YYYY.M.D release");
    let build = lines[1]
        .strip_prefix("build: ")
        .expect("the second line names the build");
    let known = build.split_once(' ').is_some_and(|(commit, state)| {
        commit.len() == 40
            && commit.chars().all(|c| c.is_ascii_hexdigit())
            && matches!(state, "(clean)" | "(dirty)")
    });
    assert!(
        known || build == "unknown",
        "{build:?} is neither `<commit> (clean|dirty)` nor `unknown`"
    );
}

#[test]
fn short_version_is_the_release_line_alone() {
    assert_eq!(
        version_output("-V"),
        format!("agent-delegate {}\n", env!("CARGO_PKG_VERSION"))
    );
}
