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
        for direct in [
            "from_mode(0o755)",
            "fs::copy(",
            "fs::write(bin.join(",
            "fs::write(fixture.bin.join(",
        ] {
            assert!(
                !source.contains(direct),
                "{name} publishes an executable directly"
            );
        }
    }
}
