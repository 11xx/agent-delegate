//! Standard output for the user-facing commands.
//!
//! A reader that goes away ends the command the way it ends `cat`: the
//! process dies by SIGPIPE, prints nothing on stderr, and a shell reports
//! status 141. Only writes to stdout end the process this way. SIGPIPE itself
//! stays ignored, so a closed socket or child pipe is still an ordinary error,
//! and the internal supervisor, watcher and keeper processes never write here.

use std::io::{self, Write};

/// Locked stdout whose closed reader ends the process instead of returning
/// [`io::ErrorKind::BrokenPipe`].
pub struct CliStdout(io::StdoutLock<'static>);

impl CliStdout {
    pub fn lock() -> Self {
        Self(io::stdout().lock())
    }
}

impl Write for CliStdout {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        end_if_reader_closed(self.0.write(buf))
    }

    fn flush(&mut self) -> io::Result<()> {
        end_if_reader_closed(self.0.flush())
    }
}

fn end_if_reader_closed<T>(result: io::Result<T>) -> io::Result<T> {
    if result
        .as_ref()
        .is_err_and(|error| error.kind() == io::ErrorKind::BrokenPipe)
    {
        end_by_sigpipe();
    }
    result
}

fn end_by_sigpipe() -> ! {
    // SAFETY: both calls change only this process's own signal state.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
        libc::raise(libc::SIGPIPE);
    }
    std::process::exit(128 + libc::SIGPIPE)
}

/// [`print!`] through [`CliStdout`].
macro_rules! out {
    ($($arg:tt)*) => {
        ::std::io::Write::write_fmt(
            &mut $crate::cli_stdout::CliStdout::lock(),
            format_args!($($arg)*),
        )
            .unwrap_or_else(|error| panic!("failed printing to stdout: {error}"))
    };
}

/// [`println!`] through [`CliStdout`].
macro_rules! outln {
    () => {
        out!("\n")
    };
    ($($arg:tt)*) => {
        out!("{}\n", format_args!($($arg)*))
    };
}
