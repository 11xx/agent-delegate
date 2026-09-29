use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

static TEMPORARY_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Write an executable file that is complete, closed, and mode 0755 by the
/// time it appears at `path`.
///
/// The bytes go to a sibling temporary name that is renamed into place, so a
/// reader or `execve` at `path` never meets a half-written or not-yet-
/// executable file.
pub fn write_executable(path: &Path, contents: &str) {
    let name = path.file_name().unwrap().to_string_lossy();
    let temporary = path.with_file_name(format!(
        ".{name}.{}-{}.tmp",
        std::process::id(),
        TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o755)
        .open(&temporary)
        .unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    drop(file);
    fs::rename(&temporary, path).unwrap();
}
