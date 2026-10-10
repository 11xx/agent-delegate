use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

static TEMPORARY_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Write an executable file that is complete, closed, and mode 0755 by the
/// time it appears at `path`.
///
/// The bytes go to a sibling temporary name that is renamed into place, so a
/// reader or `execve` at `path` never meets a half-written or not-yet-
/// executable file.
pub fn write_executable(path: &Path, contents: impl AsRef<[u8]>) {
    publish_executable(path, contents, || {});
}

fn publish_executable(path: &Path, contents: impl AsRef<[u8]>, before_publish: impl FnOnce()) {
    let name = path.file_name().unwrap().to_string_lossy();
    let temporary = path.with_file_name(format!(
        ".{name}.{}-{}.tmp",
        std::process::id(),
        TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    // A sibling fork can retain a writer even after the publishing thread
    // closes it. Only the publisher process owns the writable file descriptor.
    let mut publisher = Command::new("sh")
        .args([
            "-c",
            "set -euC; umask 022; cat > \"$1\"; chmod 755 \"$1\"",
            "publish-executable",
        ])
        .arg(&temporary)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    publisher
        .stdin
        .take()
        .unwrap()
        .write_all(contents.as_ref())
        .unwrap();
    assert!(publisher.wait().unwrap().success());
    before_publish();
    fs::rename(&temporary, path).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::process::Command;

    #[test]
    fn publication_survives_a_sibling_fork_before_exec() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/executable-fork-{}-{}",
            std::process::id(),
            TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let executable = root.join("fixture");
        let (mut release, gate) = UnixStream::pair().unwrap();
        let mut child = -1;
        publish_executable(&executable, "#!/bin/sh\nexit 0\n", || {
            // The child models a sibling between fork and exec. Its inherited
            // descriptors survive until the parent releases the gate.
            child = unsafe { libc::fork() };
            assert!(child >= 0);
            if child == 0 {
                unsafe {
                    let mut byte = 0u8;
                    libc::read(gate.as_raw_fd(), (&mut byte as *mut u8).cast(), 1);
                    libc::_exit(0);
                }
            }
        });
        let result = Command::new(&executable).status();
        release.write_all(&[1]).unwrap();
        unsafe {
            libc::waitpid(child, std::ptr::null_mut(), 0);
        }
        fs::remove_dir_all(root).unwrap();
        assert!(result
            .expect("published executable retained a writable descriptor")
            .success());
    }
}
