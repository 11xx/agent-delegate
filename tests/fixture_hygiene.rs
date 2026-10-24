//! Executable fixture publication uses a process that owns every writer.
#[test]
fn executable_fixtures_use_the_isolated_publisher() {
    for (name, source) in [
        ("codex_boundaries.rs", include_str!("codex_boundaries.rs")),
        ("codex_hook.rs", include_str!("codex_hook.rs")),
        ("control.rs", include_str!("control.rs")),
        ("dash.rs", include_str!("dash.rs")),
        (
            "directed_selection.rs",
            include_str!("directed_selection.rs"),
        ),
        ("events.rs", include_str!("events.rs")),
        ("lifecycle.rs", include_str!("lifecycle.rs")),
        ("memory.rs", include_str!("memory.rs")),
        ("surfaces.rs", include_str!("surfaces.rs")),
        ("process", include_str!("../src/process.rs")),
    ] {
        assert!(
            !publishes_directly(source),
            "{name} publishes an executable directly"
        );
    }
}

fn publishes_directly(source: &str) -> bool {
    let compact: String = source.chars().filter(|ch| !ch.is_whitespace()).collect();
    [
        "fs::copy(",
        "fs::write(bin.join(",
        "fs::write(fixture.bin.join(",
    ]
    .iter()
    .any(|pattern| compact.contains(pattern))
        || compact
            .match_indices("set_permissions(")
            .any(|(index, call)| {
                // Event-log and run-directory permission tests operate on
                // data, not executable fixtures.
                let target = &compact[index + call.len()..];
                !target.starts_with("&paths.events,") && !target.starts_with("&paths.dir,")
            })
}

#[test]
fn scanner_rejects_permission_changes_with_any_mode_or_spacing() {
    for source in [
        "fs::set_permissions(path, Permissions::from_mode(0o700))",
        "std::fs::set_permissions (path, permissions)",
        "file.set_permissions(permissions)",
        "set_permissions\n(path, Permissions::from_mode(0x1c0))",
    ] {
        assert!(publishes_directly(source), "{source}");
    }
}

#[test]
fn scanner_allows_event_log_permission_tests() {
    assert!(!publishes_directly(
        "fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444))"
    ));
}
