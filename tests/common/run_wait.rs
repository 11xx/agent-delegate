//! Waits that follow a run's own progress rather than a fixed wall-clock
//! budget, so a host busy with other work slows them without failing them.

use agent_delegate::RunPaths;
use std::fs;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

/// How long a run may leave its directory unchanged before a wait on it
/// fails, on a host with no more runnable work than CPUs. It only catches a
/// supervisor that hangs; a supervisor that exits is noticed at once.
pub const QUIET: Duration = Duration::from_secs(60);

/// Wait until `condition` holds for the run at `paths`.
///
/// The wait fails as soon as the run's supervisor has exited with the
/// condition still false, or once the run's directory has stayed unchanged
/// for [`QUIET`] scaled by [`load_scale`].
#[track_caller]
pub fn until(paths: &RunPaths, what: &str, mut condition: impl FnMut() -> bool) {
    let mut seen = progress(paths);
    let mut since = Instant::now();
    while !condition() {
        if supervisor_gone(paths) {
            assert!(
                condition(),
                "{what}: the supervisor of {} exited first",
                paths.handle
            );
            return;
        }
        let now = progress(paths);
        if now != seen {
            seen = now;
            since = Instant::now();
        }
        let quiet = QUIET.mul_f64(load_scale());
        assert!(
            since.elapsed() < quiet,
            "{what}: {} changed nothing for {quiet:?}",
            paths.handle
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// The host's one-minute load average per available CPU, at least 1.
pub fn load_scale() -> f64 {
    let cpus = thread::available_parallelism().map_or(1, |count| count.get()) as f64;
    fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|text| text.split_whitespace().next()?.parse::<f64>().ok())
        .map_or(1.0, |load| (load / cpus).max(1.0))
}

/// Every file in the run's directory with its size and modification time.
fn progress(paths: &RunPaths) -> Vec<(String, u64, Option<SystemTime>)> {
    let mut files: Vec<_> = fs::read_dir(&paths.dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let metadata = entry.metadata().ok()?;
            Some((
                entry.file_name().to_string_lossy().into_owned(),
                metadata.len(),
                metadata.modified().ok(),
            ))
        })
        .collect();
    files.sort();
    files
}

/// Whether the supervisor recorded in the run's metadata has exited: its
/// process is gone, a zombie, or a later process reusing its id.
fn supervisor_gone(paths: &RunPaths) -> bool {
    let Ok(meta) = paths.read_meta() else {
        return false;
    };
    let Some(pid) = meta.supervisor_pid else {
        return false;
    };
    let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return true;
    };
    let Some((_, fields)) = stat.rsplit_once(')') else {
        return true;
    };
    let fields: Vec<&str> = fields.split_whitespace().collect();
    matches!(fields.first(), Some(&"Z" | &"X"))
        || meta
            .supervisor_start_time_ticks
            .is_some_and(|ticks| fields.get(19) != Some(&ticks.to_string().as_str()))
}
