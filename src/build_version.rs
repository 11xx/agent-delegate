//! The version a build reports, derived from its checkout's release tags.
//!
//! A release tag is `vYYYY.M.D`, or the bare date. A clean checkout of a
//! commit tagged with a release reports that release. Any other checkout
//! reports a PEP 440 development release of the next release,
//! `<release>a0.dev<N>+g<short commit>`, with `.dirty` appended when the
//! worktree, untracked files included, differs from the commit. The next
//! release is the commit's UTC date. When the newest release reachable from
//! the commit falls on or after that date, the next release is the day after
//! it, since a Cargo version has no field for a second release in one day.
//! `N` counts the commits since that newest release in the first case, and
//! since the date began in the second. A directory that is not the root of a
//! checkout derives nothing.
//!
//! The build script and this crate's tests share this file.

use chrono::{DateTime, Datelike, NaiveDate};
use std::path::Path;
use std::process::Command;

/// What a checkout's state says about the build made from it.
pub struct Build {
    pub version: String,
    pub commit: String,
    pub dirty: bool,
}

fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// The release a tag names, when it names a real date.
pub fn release_of(tag: &str) -> Option<NaiveDate> {
    let fields: Vec<&str> = tag.strip_prefix('v').unwrap_or(tag).split('.').collect();
    let [year, month, day] = fields[..] else {
        return None;
    };
    let digits = |field: &str, widths: std::ops::RangeInclusive<usize>| {
        widths.contains(&field.len()) && field.bytes().all(|byte| byte.is_ascii_digit())
    };
    if !(digits(year, 4..=4) && digits(month, 1..=2) && digits(day, 1..=2)) {
        return None;
    }
    NaiveDate::from_ymd_opt(year.parse().ok()?, month.parse().ok()?, day.parse().ok()?)
}

/// A release's version: its date as `YYYY.M.D`.
pub fn release_name(date: NaiveDate) -> String {
    format!("{}.{}.{}", date.year(), date.month(), date.day())
}

pub fn describe(root: &Path) -> Option<Build> {
    let top = git(root, &["rev-parse", "--show-toplevel"])?;
    if Path::new(&top).canonicalize().ok()? != root.canonicalize().ok()? {
        return None;
    }
    let commit = git(root, &["rev-parse", "HEAD"])?;
    let seconds = git(root, &["show", "-s", "--format=%ct", "HEAD"])?
        .parse()
        .ok()?;
    let day = DateTime::from_timestamp(seconds, 0)?.date_naive();
    let dirty = !git(root, &["status", "--porcelain", "--untracked-files=normal"])?.is_empty();
    let exact = git(root, &["tag", "--points-at", "HEAD"])?
        .lines()
        .filter_map(release_of)
        .max();
    if let (Some(release), false) = (exact, dirty) {
        return Some(Build {
            version: release_name(release),
            commit,
            dirty,
        });
    }
    let newest = git(root, &["tag", "--merged", "HEAD"])?
        .lines()
        .filter_map(|tag| Some((release_of(tag)?, tag.to_owned())))
        .max();
    let (next, count) = match newest {
        Some((release, tag)) if release >= day => (
            release.succ_opt()?,
            git(root, &["rev-list", "--count", &format!("{tag}..HEAD")])?,
        ),
        _ => (
            day,
            git(
                root,
                &[
                    "rev-list",
                    "--count",
                    &format!("--since={day}T00:00:00Z"),
                    "HEAD",
                ],
            )?,
        ),
    };
    let short = git(root, &["rev-parse", "--short", "HEAD"])?;
    let local = if dirty { ".dirty" } else { "" };
    Some(Build {
        version: format!("{}a0.dev{count}+g{short}{local}", release_name(next)),
        commit,
        dirty,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    struct History {
        root: PathBuf,
        date: String,
    }

    impl History {
        fn new(date: &str) -> Self {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "target/build-version-tests-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).unwrap();
            let history = Self {
                root,
                date: date.to_owned(),
            };
            history.git(&["init", "-q"]);
            history.commit();
            history
        }

        fn git(&self, args: &[&str]) {
            let status = Command::new("git")
                .arg("-C")
                .arg(&self.root)
                .args([
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "tag.gpgsign=false",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .env("GIT_AUTHOR_DATE", &self.date)
                .env("GIT_COMMITTER_DATE", &self.date)
                .env("TZ", "Pacific/Honolulu")
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?} failed");
        }

        fn commit(&self) {
            self.git(&["commit", "--allow-empty", "-qm", "fixture"]);
        }

        fn version(&self) -> String {
            describe(&self.root).expect("a checkout root").version
        }
    }

    impl Drop for History {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn assert_dev(version: &str, release: &str, count: u32, dirty: bool) {
        let prefix = format!("{release}a0.dev{count}+g");
        let local = version
            .strip_prefix(&prefix)
            .unwrap_or_else(|| panic!("{version:?} does not start with {prefix:?}"));
        let (short, suffix) = local.split_at(local.find('.').unwrap_or(local.len()));
        assert!(
            !short.is_empty() && short.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{version:?} names no commit"
        );
        assert_eq!(suffix, if dirty { ".dirty" } else { "" }, "{version:?}");
    }

    #[test]
    fn a_clean_tagged_commit_is_its_release_and_anything_else_a_development_release() {
        // 02:00Z is the previous evening in TZ, so the date is the commit's UTC date.
        let mut history = History::new("2026-09-11T02:00:00Z");
        assert_dev(&history.version(), "2026.9.11", 1, false);
        history.git(&["tag", "v2026.9.11"]);
        assert_eq!(history.version(), "2026.9.11");
        let clean = describe(&history.root).unwrap();
        assert!(!clean.dirty);
        std::fs::write(history.root.join("untracked"), "").unwrap();
        assert_dev(&history.version(), "2026.9.12", 0, true);
        let dirty = describe(&history.root).unwrap();
        assert!(dirty.dirty, "an untracked file makes the build dirty");
        assert_eq!(dirty.commit, clean.commit);
        assert!(clean.commit.len() == 40 && clean.commit.bytes().all(|b| b.is_ascii_hexdigit()));
        history.git(&["add", "untracked"]);
        history.commit();
        assert_dev(&history.version(), "2026.9.12", 1, false);
        history.date = "2026-09-14T09:00:00Z".to_owned();
        history.commit();
        assert_dev(&history.version(), "2026.9.14", 1, false);
    }

    #[test]
    fn release_tags_name_real_dates_with_an_optional_v() {
        let date = |y, m, d| NaiveDate::from_ymd_opt(y, m, d);
        assert_eq!(release_of("v2026.10.23"), date(2026, 10, 23));
        assert_eq!(release_of("2026.9.11"), date(2026, 9, 11));
        assert_eq!(release_of("v2026.09.01"), date(2026, 9, 1));
        for tag in [
            "v2026.2.30",
            "v2026.13.1",
            "v26.1.1",
            "v2026.1.1.1",
            "v2026.1",
            "w2026.1.1",
            "v2026.1.1-rc1",
            "v2026.001.1",
        ] {
            assert_eq!(release_of(tag), None, "{tag} is not a release");
        }
        assert_eq!(release_name(date(2026, 1, 5).unwrap()), "2026.1.5");
    }

    #[test]
    fn a_directory_that_is_not_a_checkout_root_derives_nothing() {
        let history = History::new("2026-09-11T02:00:00Z");
        let inner = history.root.join("inner");
        std::fs::create_dir_all(&inner).unwrap();
        assert!(describe(&inner).is_none());
    }
}
