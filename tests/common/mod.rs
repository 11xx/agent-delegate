use agent_delegate::{resolve_route, Route, RouteRequest};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

static PATH_LOCK: Mutex<()> = Mutex::new(());
static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

pub fn resolved_route(profile: &str, backend: &str, json: &str) -> Route {
    let _path_guard = PATH_LOCK.lock().unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "resolver-fixture-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
    let bin = root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    fs::write(root.join("route.json"), json).unwrap();
    let resolver = bin.join("agent-routing");
    fs::write(
        &resolver,
        "#!/bin/sh\nexec cat \"$(dirname \"$0\")/../route.json\"\n",
    )
    .unwrap();
    fs::set_permissions(&resolver, fs::Permissions::from_mode(0o755)).unwrap();

    let previous_path = std::env::var_os("PATH");
    let mut path = OsString::from(&bin);
    if let Some(previous) = &previous_path {
        path.push(":");
        path.push(previous);
    }
    std::env::set_var("PATH", path);
    let result = resolve_route(&RouteRequest::new(profile, backend));
    match previous_path {
        Some(previous) => std::env::set_var("PATH", previous),
        None => std::env::remove_var("PATH"),
    }
    let _ = fs::remove_dir_all(root);
    result.unwrap()
}
