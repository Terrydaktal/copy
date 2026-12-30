//! Source cleanup and recursive removal for move and sync operations.
#![allow(clippy::too_many_arguments)]

use super::command::run_command_capture;
use super::copy_engine::{ensure_no_symlink_ancestors, remove_path_local_if_exists};
use crate::domain::{DeleteCleanupOutcome, LogLevel, SrcObjKind, TransferManifest, TransferMode};
use crate::output::log;
use crate::plan::{
    map_dir_dest_path, map_dir_dest_relative_path, mtimes_equal_precision_aware, normalize_rel,
    rel_matches_prefix,
};
use crate::runtime::symlink_targets_equal;
use fsx::delete::{for_each_entry, Directory};
use rustc_hash::FxHashMap;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

fn with_leaf<T>(
    path: &Path,
    action: impl FnOnce(&fsx::delete::Entry<'_>) -> io::Result<T>,
) -> io::Result<T> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("missing cleanup basename"))?;
    let dir = Directory::open(path.parent().unwrap_or(Path::new(".")))?;
    action(&dir.entry(name)?)
}

pub(crate) fn regular_files_equal(left: &Path, right: &Path) -> io::Result<bool> {
    let left_meta = fs::symlink_metadata(left)?;
    let right_meta = fs::symlink_metadata(right)?;
    if left_meta.file_type().is_symlink() || right_meta.file_type().is_symlink() {
        return Ok(symlink_targets_equal(left, right));
    }
    if !left_meta.is_file() || !right_meta.is_file() || left_meta.len() != right_meta.len() {
        return Ok(false);
    }
    let mut left_file = fs::File::open(left)?;
    let mut right_file = fs::File::open(right)?;
    let capacity = left_meta.len().clamp(1, 1024 * 1024) as usize;
    super::content::streams_equal(&mut left_file, &mut right_file, capacity)
}

pub(crate) fn remove_path_recursive(path: &Path, use_sudo: bool, mode: TransferMode) -> bool {
    if ensure_no_symlink_ancestors(path.parent().unwrap_or_else(|| Path::new("."))).is_err() {
        log(
            mode,
            &format!(
                "Refusing removal through a symlink ancestor: {}",
                path.display()
            ),
            LogLevel::Error,
        );
        return false;
    }
    if matches!(
        fs::symlink_metadata(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound
    ) {
        return true;
    }
    if use_sudo {
        let cmd = vec![
            "rm".to_string(),
            "-rf".to_string(),
            "--".to_string(),
            path.display().to_string(),
        ];
        match run_command_capture(&cmd, true) {
            Ok(out) if out.code == 0 => true,
            _ => {
                log(
                    mode,
                    &format!("Failed to remove existing path: {}", path.display()),
                    LogLevel::Error,
                );
                false
            }
        }
    } else {
        if remove_path_local_if_exists(path).is_err() {
            log(
                mode,
                &format!("Failed to remove existing path: {}", path.display()),
                LogLevel::Error,
            );
            return false;
        }
        true
    }
}

pub(crate) fn delete_sync_destination_extras(
    destination_root: &Path,
    manifest: &TransferManifest,
) -> io::Result<DeleteCleanupOutcome> {
    ensure_no_symlink_ancestors(destination_root)?;
    let files = &manifest.sync_delete_files;
    for_each_entry(
        destination_root,
        files,
        |item| &item.relative_path,
        |item, leaf| {
            let meta = match leaf.stat() {
                Ok(meta) => meta,
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(err),
            };
            let same = if item.is_symlink {
                meta.kind == fsx::EntryKind::Symlink
                    && meta.device == item.dev
                    && meta.inode == item.ino
                    && item.link_target.as_ref().is_some_and(|target| {
                        leaf.read_link().is_ok_and(|actual| actual == *target)
                    })
            } else {
                meta.kind == fsx::EntryKind::File
                    && meta.device == item.dev
                    && meta.inode == item.ino
                    && meta.size == item.size
                    && item.mtime.is_none_or(|expected| {
                        meta.modified
                            .is_some_and(|actual| mtimes_equal_precision_aware(actual, expected))
                    })
            };
            if !same {
                return Err(io::Error::other(format!(
                    "destination entry changed during sync cleanup: {}",
                    destination_root.join(&item.relative_path).display()
                )));
            }
            leaf.unlink()
        },
    )?;

    // The manifest is child-first. Never recurse into a directory that may
    // have acquired new contents since the preview.
    let root = Directory::open(destination_root)?;
    for item in &manifest.sync_delete_dirs {
        let result = root.with_entry(&item.relative_path, |leaf| {
            let meta = leaf.stat()?;
            if meta.kind != fsx::EntryKind::Directory
                || meta.device != item.dev
                || meta.inode != item.ino
            {
                return Err(io::Error::other(format!(
                    "destination directory changed during sync cleanup: {}",
                    destination_root.join(&item.relative_path).display()
                )));
            }
            leaf.remove_empty()
        });
        if let Err(err) = result {
            if !matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) {
                return Err(err);
            }
        }
    }
    Ok(DeleteCleanupOutcome {
        files: files.len() as u64,
        bytes: files
            .iter()
            .fold(0u64, |total, item| total.saturating_add(item.size)),
        ..DeleteCleanupOutcome::default()
    })
}

pub(crate) fn remove_empty_dirs(path: &Path, remove_root: bool) -> bool {
    if !fs::symlink_metadata(path)
        .map(|md| md.file_type().is_dir())
        .unwrap_or(false)
    {
        return true;
    }
    let root = path.to_path_buf();
    let Ok(anchor) = Directory::open(path) else {
        return false;
    };
    let mut stack: Vec<(PathBuf, bool)> = vec![(root.clone(), false)];
    let mut success = true;
    while let Some((dir, visited)) = stack.pop() {
        if !visited {
            stack.push((dir.clone(), true));
            let entries = match fs::read_dir(&dir) {
                Ok(v) => v,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(_) => {
                    success = false;
                    continue;
                }
            };
            for ent in entries {
                let ent = match ent {
                    Ok(ent) => ent,
                    Err(_) => {
                        success = false;
                        continue;
                    }
                };
                let kind = match ent.file_type() {
                    Ok(kind) => kind,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                    Err(_) => {
                        success = false;
                        continue;
                    }
                };
                if kind.is_dir() {
                    stack.push((ent.path(), false));
                }
            }
            continue;
        }

        if !remove_root && dir == root {
            continue;
        }
        // Let the kernel check emptiness atomically, including late arrivals.
        let result = if dir == root {
            with_leaf(&dir, |leaf| leaf.remove_empty())
        } else {
            let relative = dir.strip_prefix(&root).expect("descendant of scan root");
            anchor.with_entry(relative, |leaf| leaf.remove_empty())
        };
        if let Err(err) = result {
            if !matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            ) {
                success = false;
            }
        }
    }
    success
}

pub(crate) fn cleanup_source_dirs(
    src_root: &Path,
    remove_root: bool,
    use_sudo: bool,
    mode: TransferMode,
) -> bool {
    if !src_root.is_dir() {
        return true;
    }
    if use_sudo {
        let mut cmd = vec!["find".to_string(), src_root.display().to_string()];
        if !remove_root {
            cmd.push("-mindepth".to_string());
            cmd.push("1".to_string());
        }
        cmd.extend([
            "-depth".to_string(),
            "-type".to_string(),
            "d".to_string(),
            "-empty".to_string(),
            "-delete".to_string(),
        ]);
        let success = run_command_capture(&cmd, true)
            .map(|out| out.code == 0)
            .unwrap_or(false);
        if !success {
            log(
                mode,
                "Source cleanup failed: could not remove all empty directories.",
                LogLevel::Error,
            );
        }
        success
    } else {
        let success = remove_empty_dirs(src_root, remove_root);
        if !success {
            log(
                mode,
                "Source cleanup failed: could not inspect or remove all empty directories.",
                LogLevel::Error,
            );
        }
        success
    }
}

pub(crate) fn cleanup_source_dirs_from_manifest(
    src_root: &Path,
    manifest: &TransferManifest,
    remove_root: bool,
    exclude_rel: Option<&str>,
) -> bool {
    // Resolve raw paths once: searching the timestamp vector for every directory
    // made a move's cleanup quadratic in the number of directories.
    let mut directory_paths: FxHashMap<&str, &Path> = FxHashMap::default();
    let root = match Directory::open(src_root) {
        Ok(root) => root,
        Err(err) => return err.kind() == io::ErrorKind::NotFound,
    };
    for entry in &manifest.dir_times {
        directory_paths
            .entry(entry.rel.as_str())
            .or_insert(entry.relative_path.as_path());
    }
    let mut success = true;
    for rel in manifest.dirs.iter().rev() {
        if exclude_rel
            .map(|prefix| rel_matches_prefix(rel, prefix))
            .unwrap_or(false)
        {
            continue;
        }
        let relative = directory_paths
            .get(rel.as_str())
            .copied()
            .unwrap_or_else(|| Path::new(rel));
        if let Err(err) = root.with_entry(relative, |leaf| leaf.remove_empty()) {
            if err.kind() != io::ErrorKind::NotFound
                && err.kind() != io::ErrorKind::DirectoryNotEmpty
            {
                success = false;
            }
        }
    }
    if remove_root {
        if let Err(err) = with_leaf(src_root, |leaf| leaf.remove_empty()) {
            if err.kind() != io::ErrorKind::NotFound
                && err.kind() != io::ErrorKind::DirectoryNotEmpty
            {
                success = false;
            }
        }
    }
    success
}

pub(crate) fn remove_single_file(
    path: &Path,
    expected: &fs::Metadata,
    use_sudo: bool,
    mode: TransferMode,
) -> bool {
    if ensure_no_symlink_ancestors(path.parent().unwrap_or_else(|| Path::new("."))).is_err() {
        log(
            mode,
            &format!(
                "Refusing removal through a symlink ancestor: {}",
                path.display()
            ),
            LogLevel::Error,
        );
        return false;
    }
    if matches!(
        fs::symlink_metadata(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound
    ) {
        return true;
    }
    if use_sudo {
        let cmd = vec![
            "rm".to_string(),
            "-f".to_string(),
            "--".to_string(),
            path.display().to_string(),
        ];
        run_command_capture(&cmd, true)
            .map(|o| o.code == 0)
            .unwrap_or_else(|_| {
                log(
                    mode,
                    &format!("Failed to remove source file: {}", path.display()),
                    LogLevel::Warn,
                );
                false
            })
    } else {
        with_leaf(path, |leaf| {
            let actual = leaf.metadata()?;
            if actual.dev() != expected.dev()
                || actual.ino() != expected.ino()
                || actual.len() != expected.len()
                || actual.modified().ok() != expected.modified().ok()
            {
                return Err(io::Error::other("move source changed during verification"));
            }
            leaf.unlink()
        })
        .is_ok()
    }
}

pub(crate) fn prune_move_source_duplicates(
    src_root: &Path,
    dst_base: &Path,
    src_obj_kind: SrcObjKind,
    include_root: bool,
    exclude_rel: Option<&str>,
    use_sudo: bool,
    mode: TransferMode,
    manifest: Option<&TransferManifest>,
    _expected_files: u64,
    _expected_bytes: u64,
) -> DeleteCleanupOutcome {
    let mut removed = DeleteCleanupOutcome::default();
    let report_progress = |_force: bool, _removed: &DeleteCleanupOutcome| {};

    match src_obj_kind {
        SrcObjKind::File => {
            let src = src_root;
            let mut dst_buf = dst_base.to_path_buf();
            if dst_buf.is_dir() {
                let src_name = match src.file_name() {
                    Some(v) => v,
                    None => return removed,
                };
                dst_buf = dst_buf.join(src_name);
            }
            let dst = dst_buf.as_path();
            let src_lmd = match fs::symlink_metadata(src) {
                Ok(v) => v,
                Err(_) => {
                    removed.success = false;
                    return removed;
                }
            };
            let same = regular_files_equal(src, dst).unwrap_or(false);
            if same {
                if remove_single_file(src, &src_lmd, use_sudo, mode) {
                    removed.files += 1;
                    removed.bytes += if src_lmd.file_type().is_symlink() {
                        0
                    } else {
                        src_lmd.len()
                    };
                } else {
                    removed.success = false;
                }
            }
            report_progress(false, &removed);
        }
        SrcObjKind::Dir => {
            let Some(src_base) = src_root.file_name() else {
                removed.success = false;
                return removed;
            };

            if let Some(m) = manifest {
                let mut privileged_deletes: Vec<(PathBuf, u64)> = Vec::new();
                for entries in [&m.copy_files, &m.identical_files] {
                    for entry in entries {
                        if entry.rel.is_empty()
                            || exclude_rel
                                .map(|prefix| rel_matches_prefix(&entry.rel, prefix))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let src_file = entry.source_path.clone().unwrap_or_else(|| {
                            entry
                                .relative_path
                                .as_deref()
                                .map(|path| src_root.join(path))
                                .unwrap_or_else(|| src_root.join(entry.rel.as_ref()))
                        });
                        let dst_item = entry
                            .relative_path
                            .as_deref()
                            .map(|rel| {
                                map_dir_dest_relative_path(include_root, src_base, rel, dst_base)
                            })
                            .unwrap_or_else(|| {
                                map_dir_dest_path(include_root, src_base, &entry.rel, dst_base)
                            });
                        if src_file == dst_item {
                            continue;
                        }
                        let src_md = match fs::symlink_metadata(&src_file) {
                            Ok(md) => md,
                            Err(_) => {
                                removed.success = false;
                                continue;
                            }
                        };
                        let source_unchanged = src_md.dev() == entry.dev
                            && src_md.ino() == entry.ino
                            && (entry.is_symlink || src_md.len() == entry.size)
                            && (entry.is_symlink
                                || entry.mtime.is_none()
                                || src_md.modified().ok().zip(entry.mtime).is_some_and(
                                    |(actual, expected)| {
                                        mtimes_equal_precision_aware(actual, expected)
                                    },
                                ));
                        if !source_unchanged {
                            continue;
                        }
                        let destination_matches =
                            regular_files_equal(&src_file, &dst_item).unwrap_or(false);
                        if !destination_matches {
                            continue;
                        }
                        if use_sudo {
                            privileged_deletes.push((src_file, entry.size));
                        } else if remove_single_file(&src_file, &src_md, false, mode) {
                            removed.files = removed.files.saturating_add(1);
                            removed.bytes = removed.bytes.saturating_add(entry.size);
                        } else {
                            removed.success = false;
                        }
                        report_progress(false, &removed);
                    }
                }
                const PRIVILEGED_DELETE_CHUNK: usize = 256;
                for chunk in privileged_deletes.chunks(PRIVILEGED_DELETE_CHUNK) {
                    let mut cmd = vec!["rm".to_string(), "-f".to_string(), "--".to_string()];
                    cmd.extend(chunk.iter().map(|(path, _)| path.display().to_string()));
                    let command_ok = run_command_capture(&cmd, true)
                        .map(|output| output.code == 0)
                        .unwrap_or(false);
                    if !command_ok {
                        removed.success = false;
                    }
                    for (path, size) in chunk {
                        if fs::symlink_metadata(path).is_err() {
                            removed.files = removed.files.saturating_add(1);
                            removed.bytes = removed.bytes.saturating_add(*size);
                        } else {
                            removed.success = false;
                        }
                    }
                }
                report_progress(true, &removed);
                return removed;
            }

            for ent in crate::runtime::scan_walk_with_timeout(src_root, std::time::Duration::ZERO) {
                let ent = match ent {
                    Ok(ent) => ent,
                    Err(_) => {
                        removed.success = false;
                        continue;
                    }
                };
                let p = ent.path();
                if p == src_root {
                    continue;
                }
                let md = match fs::symlink_metadata(&p) {
                    Ok(v) => v,
                    Err(_) => {
                        removed.success = false;
                        continue;
                    }
                };
                if !md.is_file() && !md.file_type().is_symlink() {
                    continue;
                }
                let rel = match p.strip_prefix(src_root) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let rel_str = normalize_rel(rel);
                if exclude_rel
                    .map(|prefix| rel_matches_prefix(&rel_str, prefix))
                    .unwrap_or(false)
                {
                    continue;
                }
                let dst_item = if include_root {
                    dst_base.join(src_base).join(rel)
                } else {
                    dst_base.join(rel)
                };

                if p == dst_item {
                    continue;
                }

                if regular_files_equal(&p, &dst_item).unwrap_or(false) {
                    if remove_single_file(&p, &md, use_sudo, mode) {
                        removed.files += 1;
                        removed.bytes += md.len();
                    } else {
                        removed.success = false;
                    }
                }
                report_progress(false, &removed);
            }
        }
    }

    report_progress(true, &removed);
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::MergeCollisionPolicy;
    use crate::plan::pre_scan_directory;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use tempfile::tempdir;

    fn directory_entry(rel: &str, path: PathBuf) -> crate::domain::ManifestDirTimeEntry {
        crate::domain::ManifestDirTimeEntry {
            rel: rel.to_owned(),
            relative_path: path,
            atime: filetime::FileTime::from_unix_time(0, 0),
            mtime: filetime::FileTime::from_unix_time(0, 0),
        }
    }

    #[test]
    fn manifest_cleanup_keeps_raw_names_and_removes_children_before_parents() {
        let root = tempdir().unwrap();
        let raw = PathBuf::from(OsString::from_vec(vec![0xff]));
        let child = raw.join("child");
        fs::create_dir_all(root.path().join(&child)).unwrap();
        fs::create_dir(root.path().join("%FF")).unwrap();
        let raw_rel = fsx::encode_lossless_path(&raw);
        let child_rel = fsx::encode_lossless_path(&child);
        let manifest = TransferManifest {
            dirs: vec![raw_rel.clone(), child_rel.clone()],
            dir_times: vec![
                directory_entry(&child_rel, child),
                directory_entry(&raw_rel, raw.clone()),
            ],
            ..TransferManifest::default()
        };
        assert!(cleanup_source_dirs_from_manifest(
            root.path(),
            &manifest,
            false,
            None
        ));
        assert!(!root.path().join(raw).exists());
        assert!(root.path().join("%FF").is_dir());
        assert!(root.path().is_dir());
    }

    #[test]
    fn manifest_cleanup_preserves_exclusions_nonempty_dirs_and_reports_type_errors() {
        let root = tempdir().unwrap();
        fs::create_dir(root.path().join("keep")).unwrap();
        fs::create_dir(root.path().join("nonempty")).unwrap();
        fs::write(root.path().join("nonempty/file"), b"keep").unwrap();
        fs::write(root.path().join("changed-type"), b"keep").unwrap();
        let manifest = TransferManifest {
            dirs: vec!["keep".into(), "nonempty".into(), "missing".into()],
            ..TransferManifest::default()
        };
        assert!(cleanup_source_dirs_from_manifest(
            root.path(),
            &manifest,
            false,
            Some("keep")
        ));
        assert!(root.path().join("keep").is_dir());
        assert_eq!(
            fs::read(root.path().join("nonempty/file")).unwrap(),
            b"keep"
        );
        let changed = TransferManifest {
            dirs: vec!["changed-type".into()],
            ..TransferManifest::default()
        };
        assert!(!cleanup_source_dirs_from_manifest(
            root.path(),
            &changed,
            false,
            None
        ));
        assert_eq!(fs::read(root.path().join("changed-type")).unwrap(), b"keep");
    }

    #[test]
    fn manifest_cleanup_handles_many_directories_and_keeps_first_duplicate_path() {
        let root = tempdir().unwrap();
        let mut manifest = TransferManifest::default();
        for index in 0..1024 {
            let rel = format!("directory-{index}");
            fs::create_dir(root.path().join(&rel)).unwrap();
            manifest.dirs.push(rel.clone());
            manifest
                .dir_times
                .push(directory_entry(&rel, PathBuf::from(&rel)));
        }
        fs::create_dir(root.path().join("unrelated")).unwrap();
        manifest
            .dir_times
            .push(directory_entry("directory-0", PathBuf::from("unrelated")));
        assert!(cleanup_source_dirs_from_manifest(
            root.path(),
            &manifest,
            false,
            None
        ));
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        assert!(root.path().join("unrelated").is_dir());
    }

    #[test]
    fn fallback_prunes_only_empty_directories_and_never_follows_links() {
        let td = tempdir().unwrap();
        let src = td.path().join("src");
        let outside = td.path().join("outside");
        fs::create_dir_all(src.join("old/empty")).unwrap();
        fs::create_dir_all(src.join("new")).unwrap();
        fs::write(src.join("new/file"), b"safe").unwrap();
        fs::create_dir_all(outside.join("empty")).unwrap();
        std::os::unix::fs::symlink(&outside, src.join("link")).unwrap();
        assert!(remove_empty_dirs(&src, true));
        assert!(!src.join("old").exists());
        assert!(src.join("new/file").is_file());
        assert!(outside.join("empty").is_dir());
    }

    #[test]
    fn sync_refuses_replacements_and_new_contents_after_scan() {
        for kind in ["file", "link", "directory", "new-child"] {
            let td = tempdir().unwrap();
            let src = td.path().join("src");
            let dst = td.path().join("dst");
            fs::create_dir(&src).unwrap();
            fs::create_dir(&dst).unwrap();
            let extra = dst.join("extra");
            let create = || match kind {
                "file" => fs::write(&extra, b"data"),
                "link" => std::os::unix::fs::symlink("target", &extra),
                _ => fs::create_dir(&extra),
            };
            create().unwrap();
            let scan = pre_scan_directory(
                &src,
                &dst,
                false,
                true,
                false,
                false,
                false,
                true,
                false,
                MergeCollisionPolicy::default(),
                None,
                None,
                false,
            );
            let manifest = scan.transfer_manifest.unwrap();
            if kind == "new-child" {
                fs::write(extra.join("keep"), b"safe").unwrap();
            } else {
                fs::rename(&extra, td.path().join("old")).unwrap();
                create().unwrap();
            }
            assert!(
                delete_sync_destination_extras(&dst, &manifest).is_err(),
                "{kind}"
            );
            assert!(fs::symlink_metadata(&extra).is_ok());
            if kind == "new-child" {
                assert!(extra.join("keep").exists());
            }
        }
    }

    #[test]
    fn move_cleanup_rejects_different_contents_and_replaced_source() {
        let td = tempdir().unwrap();
        let src = td.path().join("src");
        let dst = td.path().join("dst");
        fs::write(&src, b"before").unwrap();
        fs::write(&dst, b"change").unwrap();
        assert!(!regular_files_equal(&src, &dst).unwrap());
        let expected = src.metadata().unwrap();
        fs::rename(&src, td.path().join("old")).unwrap();
        fs::write(&src, b"before").unwrap();
        assert!(!remove_single_file(
            &src,
            &expected,
            false,
            TransferMode::Move
        ));
        assert!(src.exists());
    }

    #[test]
    fn sync_cleanup_deletes_exact_non_utf8_path_without_touching_percent_sibling() {
        let td = tempdir().expect("tempdir");
        let source = td.path().join("source");
        let destination = td.path().join("destination");
        fs::create_dir(&source).expect("source directory");
        fs::create_dir(&destination).expect("destination directory");

        let literal_name = OsString::from("%FF");
        let invalid_name = OsString::from_vec(vec![0xff]);
        fs::write(source.join(&literal_name), b"source").expect("source percent file");
        fs::write(destination.join(&literal_name), b"destination")
            .expect("destination percent file");
        fs::write(destination.join(&invalid_name), b"delete me")
            .expect("destination non-UTF-8 file");

        let scan = pre_scan_directory(
            &source,
            &destination,
            false,
            true,
            false,
            false,
            false,
            true,
            false,
            MergeCollisionPolicy::default(),
            None,
            None,
            false,
        );
        assert!(scan.scan_complete);
        let manifest = scan.transfer_manifest.expect("sync manifest");
        assert_eq!(manifest.sync_delete_files.len(), 1);
        assert_eq!(
            manifest.sync_delete_files[0].relative_path,
            PathBuf::from(&invalid_name)
        );

        let outcome = delete_sync_destination_extras(&destination, &manifest)
            .expect("delete destination extras");
        assert_eq!(outcome.files, 1);
        assert!(destination.join(&literal_name).exists());
        assert!(!destination.join(&invalid_name).exists());
    }
}
