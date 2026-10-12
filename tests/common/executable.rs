use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, RawFd};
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
    publish_executable(path, contents, |_| {});
}

/// Publish `contents` at `path`. `while_writer_open` runs once the publisher
/// holds the file open for writing and before it has received any bytes; it is
/// given the descriptors this process holds toward the publisher, which a
/// forked copy of this process must close to leave the publisher's input alone.
fn publish_executable(
    path: &Path,
    contents: impl AsRef<[u8]>,
    while_writer_open: impl FnOnce(&[RawFd]),
) {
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
            "set -euC; umask 022; exec 3>&1 >\"$1\"; echo open >&3; exec 3>&-; cat; chmod 755 \"$1\"",
            "publish-executable",
        ])
        .arg(&temporary)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut opened = BufReader::new(publisher.stdout.take().unwrap());
    let mut line = String::new();
    opened.read_line(&mut line).unwrap();
    assert_eq!(line, "open\n", "the publisher did not open its writer");
    let mut input = publisher.stdin.take().unwrap();
    while_writer_open(&[input.as_raw_fd(), opened.get_ref().as_raw_fd()]);
    input.write_all(contents.as_ref()).unwrap();
    drop(input);
    assert!(publisher.wait().unwrap().success());
    fs::rename(&temporary, path).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    /// A sibling process forked while the publisher's writer is open, which
    /// outlives the publication. It stands for another thread's `fork` that
    /// has not yet reached `exec`.
    struct Sibling {
        pid: libc::pid_t,
        release: UnixStream,
    }

    impl Sibling {
        fn fork(inherited_pipes: &[RawFd]) -> Self {
            let (release, gate) = UnixStream::pair().unwrap();
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0);
            if pid == 0 {
                unsafe {
                    // The publisher's input ends when every holder of its
                    // write side has closed it.
                    for fd in inherited_pipes {
                        libc::close(*fd);
                    }
                    libc::close(release.as_raw_fd());
                    let mut byte = 0u8;
                    libc::read(gate.as_raw_fd(), (&mut byte as *mut u8).cast(), 1);
                    libc::_exit(0);
                }
            }
            Self { pid, release }
        }

        fn finish(mut self) {
            self.release.write_all(&[1]).unwrap();
            unsafe {
                libc::waitpid(self.pid, std::ptr::null_mut(), 0);
            }
        }
    }

    fn scratch(label: &str) -> std::path::PathBuf {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/executable-{label}-{}-{}",
            std::process::id(),
            TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        root
    }

    #[test]
    fn publication_survives_a_sibling_fork_while_its_writer_is_open() {
        let root = scratch("fork-open-writer");
        let executable = root.join("fixture");
        let mut sibling = None;
        publish_executable(&executable, "#!/bin/sh\nexit 0\n", |pipes| {
            sibling = Some(Sibling::fork(pipes));
        });
        // The sibling is alive here; it holds nothing the publisher wrote through.
        let result = Command::new(&executable).status();
        sibling.unwrap().finish();
        fs::remove_dir_all(root).unwrap();
        assert!(result
            .expect("published executable retained a writable descriptor")
            .success());
    }

    /// A writer opened in this process would be copied into the sibling, and
    /// executing the file while the sibling lives would fail. This keeps the
    /// test above able to fail.
    #[test]
    fn an_in_process_writer_is_inherited_by_a_sibling_fork() {
        let root = scratch("fork-inherited-writer");
        let executable = root.join("fixture");
        fs::write(&executable, "#!/bin/sh\nexit 0\n").unwrap();
        let mut permissions = fs::metadata(&executable).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        fs::set_permissions(&executable, permissions).unwrap();
        let writer = fs::OpenOptions::new()
            .append(true)
            .open(&executable)
            .unwrap();
        let sibling = Sibling::fork(&[]);
        drop(writer);
        let result = Command::new(&executable).status();
        sibling.finish();
        fs::remove_dir_all(root).unwrap();
        let error = result.expect_err("a sibling still held the writer");
        assert_eq!(error.raw_os_error(), Some(libc::ETXTBSY));
    }
}
