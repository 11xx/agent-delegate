mod executable;

pub use executable::write_executable;

use agent_delegate::{resolve_route_from, Route, RouteRequest};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Resolve a route through a stub resolver that answers `json`.
///
/// The stub is named to `resolve_route_from` directly, so no test touches the
/// process-wide `PATH` that sibling tests read.
pub fn resolved_route(profile: &str, backend: &str, json: &str) -> Route {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "resolver-fixture-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("route.json"), json).unwrap();
    let resolver = root.join("agent-routing");
    write_executable(
        &resolver,
        "#!/bin/sh\nexec cat \"$(dirname \"$0\")/route.json\"\n",
    );

    let request = RouteRequest::new(profile, backend);
    let result = loop {
        match resolve_route_from(&resolver, &request) {
            // Another test thread can fork while the stub's write descriptor
            // is still open, and `execve` refuses the file until that child
            // has exec'd. Renaming does not end the window, so wait it out.
            Err(error) if format!("{error:#}").contains("Text file busy") => {
                thread::sleep(Duration::from_millis(10));
            }
            other => break other,
        }
    };
    let _ = fs::remove_dir_all(root);
    result.unwrap()
}
