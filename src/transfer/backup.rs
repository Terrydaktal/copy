//! Destination backup naming and backup-copy operations.

use super::command::run_command_capture_os;
use super::copy_engine::stage_backup_tree;
use crate::domain::{LogLevel, TransferMode};
use crate::output::log;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod libc_time {
    use nix::libc::{localtime_r, time_t, tm};

    #[derive(Clone, Copy)]
    pub struct LocalTime {
        pub year: i32,
        pub month: i32,
        pub day: i32,
        pub hour: i32,
        pub min: i32,
        pub sec: i32,
    }

    impl LocalTime {
        pub fn from_unix(secs: i64) -> Option<Self> {
            let mut out = tm {
                tm_sec: 0,
                tm_min: 0,
                tm_hour: 0,
                tm_mday: 0,
                tm_mon: 0,
                tm_year: 0,
                tm_wday: 0,
                tm_yday: 0,
                tm_isdst: 0,
                #[cfg(any(target_env = "gnu", target_env = "musl", target_os = "android"))]
                tm_gmtoff: 0,
                #[cfg(any(target_env = "gnu", target_env = "musl", target_os = "android"))]
                tm_zone: std::ptr::null(),
            };
            let t: time_t = secs as time_t;
            let ptr = unsafe { localtime_r(&t, &mut out) };
            if ptr.is_null() {
                return None;
            }
            Some(Self {
                year: out.tm_year + 1900,
                month: out.tm_mon + 1,
                day: out.tm_mday,
                hour: out.tm_hour,
                min: out.tm_min,
                sec: out.tm_sec,
            })
        }

        pub fn fallback(secs: i64) -> Self {
            let sec = (secs % 60).abs() as i32;
            Self {
                year: 1970,
                month: 1,
                day: 1,
                hour: 0,
                min: 0,
                sec,
            }
        }
    }
}

// Like Path::with_added_extension, without requiring Rust 1.91 on Termux.
fn append_extension(path: &Path, extension: String) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".");
    name.push(extension);
    PathBuf::from(name)
}

fn backup_base_path(path: &Path) -> Option<PathBuf> {
    let src = if path == Path::new("/") {
        return None;
    } else {
        path
    };
    src.file_name()?;
    Some(append_extension(src, chrono_like_stamp()))
}

pub(crate) fn chrono_like_stamp() -> String {
    // YYYYMMDD-HHMMSS localtime without external crates.
    // Falls back to unix seconds formatting if conversion fails.
    let now = SystemTime::now();
    let secs = now
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_secs() as i64;
    let t = libc_time::LocalTime::from_unix(secs)
        .unwrap_or_else(|| libc_time::LocalTime::fallback(secs));
    format!(
        "{:04}{:02}{:02}-{:02}{:02}{:02}",
        t.year, t.month, t.day, t.hour, t.min, t.sec
    )
}

pub(crate) fn next_backup_candidate_from_base(base: &Path) -> Option<PathBuf> {
    for idx in 0..1000 {
        let candidate = if idx == 0 {
            base.to_path_buf()
        } else {
            append_extension(base, idx.to_string())
        };
        if fs::symlink_metadata(&candidate).is_err() {
            return Some(candidate);
        }
    }
    None
}

pub(crate) fn plan_backup_path(path: &Path) -> Option<PathBuf> {
    let base = backup_base_path(path)?;
    next_backup_candidate_from_base(&base)
}

pub(crate) fn backup_path_with_base(
    path: &Path,
    use_sudo: bool,
    base: &Path,
    mode: TransferMode,
) -> Option<PathBuf> {
    if path == Path::new("/") {
        log(mode, "Refusing to backup root path.", LogLevel::Error);
        return None;
    }

    for idx in 0..1000 {
        let candidate = if idx == 0 {
            base.to_path_buf()
        } else {
            append_extension(base, idx.to_string())
        };
        match move_path_for_replace(path, &candidate, use_sudo) {
            Ok(()) => return Some(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                log(
                    mode,
                    &format!("Cannot create backup '{}': {error}", candidate.display()),
                    LogLevel::Error,
                );
                return None;
            }
        }
    }

    log(
        mode,
        &format!(
            "Failed to create unique backup name for: {}",
            path.display()
        ),
        LogLevel::Error,
    );
    None
}

/// Same-parent publication and rollback must never replace an unexpected
/// arrival or silently nest inside a directory that appeared meanwhile.
pub(crate) fn move_path_for_replace(
    source: &Path,
    destination: &Path,
    use_sudo: bool,
) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    if !use_sudo {
        return super::rename::no_replace(source, destination);
    }
    if destination.symlink_metadata().is_ok() {
        return Err(ErrorKind::AlreadyExists.into());
    }
    let cmd = [
        std::ffi::OsString::from("mv"),
        "-T".into(),
        "-n".into(),
        "--".into(),
        source.as_os_str().to_owned(),
        destination.as_os_str().to_owned(),
    ];
    let output = run_command_capture_os(&cmd, true)?;
    if output.code != 0 {
        return Err(Error::other("privileged move failed"));
    }
    // mv -n also exits zero for a skipped conflict. Permission errors
    // inspecting the old name are not evidence it went away.
    match source.symlink_metadata() {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            destination.symlink_metadata().map(|_| ())
        }
        Err(error) => Err(error),
        Ok(_) => Err(ErrorKind::AlreadyExists.into()),
    }
}

pub(crate) fn copy_path_to_backup(
    path: &Path,
    backup_path: &Path,
    use_sudo: bool,
    mode: TransferMode,
) -> Option<PathBuf> {
    let parent = backup_path.parent().unwrap_or_else(|| Path::new("."));
    let staging_dir = match tempfile::Builder::new()
        .prefix(".copy-rs-backup-")
        .tempdir_in(parent)
    {
        Ok(dir) => dir,
        Err(_) => {
            log(
                mode,
                &format!(
                    "Failed to allocate backup staging area: {}",
                    backup_path.display()
                ),
                LogLevel::Error,
            );
            return None;
        }
    };
    let staged = staging_dir.path().join("payload");
    let ok = if use_sudo {
        let cmd = vec![
            std::ffi::OsString::from("cp"),
            std::ffi::OsString::from("-a"),
            std::ffi::OsString::from("--"),
            path.as_os_str().to_owned(),
            staged.as_os_str().to_owned(),
        ];
        let copied = run_command_capture_os(&cmd, true)
            .map(|o| o.code == 0)
            .unwrap_or(false);
        copied && move_path_for_replace(&staged, backup_path, true).is_ok()
    } else {
        stage_backup_tree(path, &staged)
            .and_then(|_| move_path_for_replace(&staged, backup_path, false))
            .is_ok()
    };

    if !ok {
        log(
            mode,
            &format!("Failed to create backup copy: {}", path.display()),
            LogLevel::Error,
        );
        return None;
    }
    Some(backup_path.to_path_buf())
}
