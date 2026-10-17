//! Bounded reads of the files a pickup bundle holds. Scouts, tapes and earlier
//! runs write them, so a read never waits on a FIFO, never follows anything
//! but a regular file, and never loads more than its cap.

use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

/// Why a bounded read refused a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadRefusal {
    Missing,
    NotRegular,
    TooLarge { cap: u64 },
    Unreadable(String),
}

impl std::fmt::Display for ReadRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadRefusal::Missing => write!(f, "is missing"),
            ReadRefusal::NotRegular => write!(f, "is not a regular file"),
            ReadRefusal::TooLarge { cap } => write!(f, "exceeds the {cap}-byte cap"),
            ReadRefusal::Unreadable(error) => write!(f, "is unreadable: {error}"),
        }
    }
}

/// The largest `workset.json` read: tapes writes a few hundred bytes per
/// lane.
pub const WORKSET_CAP_BYTES: u64 = 64 * 1024 * 1024;

/// Open `path` without blocking on a FIFO or following a symbolic link, and
/// confirm it is a regular file no larger than `cap`.
pub fn open_regular(path: &Path, cap: u64) -> Result<File, ReadRefusal> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| match error.kind() {
            ErrorKind::NotFound => ReadRefusal::Missing,
            _ if error.raw_os_error() == Some(libc::ELOOP) => ReadRefusal::NotRegular,
            _ => ReadRefusal::Unreadable(error.to_string()),
        })?;
    let metadata = file
        .metadata()
        .map_err(|error| ReadRefusal::Unreadable(error.to_string()))?;
    if !metadata.file_type().is_file() {
        return Err(ReadRefusal::NotRegular);
    }
    if metadata.len() > cap {
        return Err(ReadRefusal::TooLarge { cap });
    }
    Ok(file)
}

/// Read a regular file of at most `cap` bytes.
pub fn read_bounded(path: &Path, cap: u64) -> Result<Vec<u8>, ReadRefusal> {
    let file = open_regular(path, cap)?;
    let mut bytes = Vec::new();
    // The file may grow after the size check; never read past the cap.
    file.take(cap + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| ReadRefusal::Unreadable(error.to_string()))?;
    if bytes.len() as u64 > cap {
        return Err(ReadRefusal::TooLarge { cap });
    }
    Ok(bytes)
}

/// Read a bundle's `workset.json`.
pub fn read_workset(path: &Path) -> anyhow::Result<serde_json::Value> {
    let bytes = read_bounded(path, WORKSET_CAP_BYTES)
        .map_err(|refusal| anyhow::anyhow!("{} {refusal}", path.display()))?;
    serde_json::from_slice(&bytes)
        .map_err(|error| anyhow::anyhow!("parse {}: {error}", path.display()))
}

/// Read a regular UTF-8 text file of at most `cap` bytes.
pub fn read_text_bounded(path: &Path, cap: u64) -> Result<String, ReadRefusal> {
    String::from_utf8(read_bounded(path, cap)?)
        .map_err(|error| ReadRefusal::Unreadable(error.to_string()))
}

/// The SHA-256 of a regular file of at most `cap` bytes, as lowercase hex.
pub fn sha256_bounded(path: &Path, cap: u64) -> Result<String, ReadRefusal> {
    let bytes = read_bounded(path, cap)?;
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

/// The size of a regular file, refusing anything else.
pub fn regular_len(path: &Path) -> Result<u64, ReadRefusal> {
    Ok(open_regular(path, u64::MAX)?
        .metadata()
        .map_err(|error| ReadRefusal::Unreadable(error.to_string()))?
        .len())
}
