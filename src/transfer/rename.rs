//! Same-filesystem rename accelerators for merge and move operations.

use crate::domain::{ManifestFileEntry, TransferManifest};
use crate::plan::can_fast_rename_same_fs;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

pub(crate) fn matches_plan(entry: &ManifestFileEntry, md: &fs::Metadata) -> bool {
    entry.dev == md.dev()
        && entry.ino == md.ino()
        && if entry.is_symlink {
            md.is_symlink()
        } else {
            md.is_file()
                && entry.size == md.len()
                && entry
                    .mtime
                    .is_none_or(|time| md.modified().ok() == Some(time))
        }
}

pub(crate) fn unchanged(old: &fs::Metadata, new: &fs::Metadata) -> bool {
    old.dev() == new.dev()
        && old.ino() == new.ino()
        && old.file_type() == new.file_type()
        && old.len() == new.len()
        && old.modified().ok() == new.modified().ok()
        && (old.ctime(), old.ctime_nsec()) == (new.ctime(), new.ctime_nsec())
}

// An atomic directory move includes *every* child. Reconcile native path
// membership before taking this shortcut, including empty directories.
pub(crate) fn validate_move(
    root: &Path,
    manifest: &TransferManifest,
    exclude: Option<&str>,
) -> io::Result<()> {
    let mut approved = HashSet::new();
    for file in manifest.copy_files.iter().chain(&manifest.identical_files) {
        let rel = file
            .relative_path
            .as_deref()
            .ok_or_else(|| io::Error::other("missing source path"))?;
        if !matches_plan(file, &root.join(rel).symlink_metadata()?) {
            return Err(io::Error::other(format!(
                "source changed: {}",
                rel.display()
            )));
        }
        approved.insert(rel);
    }
    for dir in &manifest.dir_times {
        if !dir.relative_path.as_os_str().is_empty() {
            approved.insert(&dir.relative_path);
        }
    }
    for dir in &manifest.dir_times {
        let path = root.join(&dir.relative_path);
        let md = path.symlink_metadata()?;
        if !md.is_dir() || filetime::FileTime::from_last_modification_time(&md) != dir.mtime {
            return Err(io::Error::other(format!(
                "directory changed: {}",
                path.display()
            )));
        }
        for child in fs::read_dir(&path)? {
            let rel = dir.relative_path.join(child?.file_name());
            if exclude.is_some_and(|prefix| rel == Path::new(prefix)) {
                continue;
            }
            if !approved.remove(rel.as_path()) {
                return Err(io::Error::other(format!(
                    "unplanned entry: {}",
                    rel.display()
                )));
            }
        }
    }
    if !approved.is_empty() {
        return Err(io::Error::other("a planned entry disappeared"));
    }
    Ok(())
}

// An existence probe followed by rename is not a no-replace operation.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) fn no_replace(from: &Path, to: &Path) -> io::Result<()> {
    no_replace_at(nix::libc::AT_FDCWD, from, to)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn no_replace_at(parent: i32, from: &Path, to: &Path) -> io::Result<()> {
    use nix::libc;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let src = CString::new(from.as_os_str().as_bytes())?;
    let dst = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: both C strings outlive the syscall; 1 is RENAME_NOREPLACE.
    if unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            parent,
            src.as_ptr(),
            parent,
            dst.as_ptr(),
            1u32,
        )
    } == 0
    {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(crate) fn no_replace(_: &Path, _: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

fn top(rel: &Path) -> &OsStr {
    rel.iter().next().unwrap_or_default()
}

#[derive(Default, Clone, Copy)]
pub(crate) struct PreMergeFastRenameStats {
    pub(crate) moved_entries: u64,
    pub(crate) moved_bytes: u64,
    pub(crate) removed_copy_bytes: u64,
}

pub(crate) fn premerge_fast_rename_noncolliding_children(
    src_root: &Path,
    dst_root: &Path,
    manifest: Option<&mut TransferManifest>,
    exclude_top_level_name: Option<&str>,
) -> PreMergeFastRenameStats {
    if !src_root.is_dir() || !dst_root.is_dir() {
        return PreMergeFastRenameStats::default();
    }

    let Some(manifest) = manifest else {
        return PreMergeFastRenameStats::default();
    };
    let mut aggregate = HashMap::new();
    for entry in &manifest.dir_times {
        if !entry.relative_path.as_os_str().is_empty() {
            aggregate
                .entry(top(&entry.relative_path).to_owned())
                .or_insert(0u64);
        }
    }
    for entry in manifest.copy_files.iter().chain(&manifest.identical_files) {
        let Some(rel) = entry.relative_path.as_deref() else {
            return PreMergeFastRenameStats::default();
        };
        *aggregate.entry(top(rel).to_owned()).or_default() += entry.size;
    }
    let mut moved_names = HashSet::new();
    let mut stats = PreMergeFastRenameStats::default();
    for (name, bytes) in aggregate {
        if exclude_top_level_name.is_some_and(|excluded| name == OsStr::new(excluded)) {
            continue;
        }
        let source = src_root.join(&name);
        let destination = dst_root.join(&name);
        if can_fast_rename_same_fs(&source, &destination)
            && no_replace(&source, &destination).is_ok()
        {
            moved_names.insert(name);
            stats.moved_entries += 1;
            stats.moved_bytes += bytes;
        }
    }
    if moved_names.is_empty() {
        return stats;
    }
    let keep = |rel: &Path| !moved_names.contains(top(rel));
    manifest.dirs.retain(|path| keep(path));
    manifest.dir_times.retain(|d| keep(&d.relative_path));
    let mut anchors = HashSet::new();
    let mut remaining = HashSet::new();
    manifest.copy_files.retain(|entry| {
        let retain = entry.relative_path.as_deref().is_none_or(keep);
        if !entry.is_symlink {
            let key = (entry.dev, entry.ino);
            if !entry.can_publish_hardlink() || anchors.insert(key) {
                stats.removed_copy_bytes += entry.size;
            }
            if retain && (!entry.can_publish_hardlink() || remaining.insert(key)) {
                stats.removed_copy_bytes -= entry.size;
            }
        }
        retain
    });
    manifest
        .identical_files
        .retain(|entry| entry.relative_path.as_deref().is_none_or(keep));

    stats
}
