pub mod executable;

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
    let result = retry_text_file_busy(|| resolve_route_from(&resolver, &request));
    let _ = fs::remove_dir_all(root);
    result.unwrap()
}

fn retry_text_file_busy<T>(mut operation: impl FnMut() -> anyhow::Result<T>) -> anyhow::Result<T> {
    for attempt in 1..=100 {
        match operation() {
            Err(error) if attempt < 100 && format!("{error:#}").contains("Text file busy") => {
                thread::sleep(Duration::from_millis(10));
            }
            other => return other,
        }
    }
    unreachable!("the final attempt returns its result")
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn busy_retry_stops_after_one_hundred_attempts() {
        let mut attempts = 0;
        let result = retry_text_file_busy(|| {
            attempts += 1;
            if attempts <= 100 {
                Err(anyhow::anyhow!("Text file busy"))
            } else {
                Ok(())
            }
        });
        assert!(result.is_err(), "persistent exec failure must be returned");
        assert_eq!(attempts, 100);
    }

    #[test]
    fn busy_retry_recovers_and_preserves_other_errors() {
        let mut attempts = 0;
        assert_eq!(
            retry_text_file_busy(|| {
                attempts += 1;
                if attempts == 1 {
                    Err(anyhow::anyhow!("Text file busy"))
                } else {
                    Ok(42)
                }
            })
            .unwrap(),
            42
        );
        let error =
            retry_text_file_busy::<()>(|| Err(anyhow::anyhow!("permission denied"))).unwrap_err();
        assert_eq!(error.to_string(), "permission denied");
    }
}
