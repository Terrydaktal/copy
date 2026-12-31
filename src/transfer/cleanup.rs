//! Source cleanup and recursive removal for move and sync operations.
#![allow(clippy::too_many_arguments)]

use super::command::run_command_capture_os;
use super::copy_engine::{ensure_no_symlink_ancestors, remove_path_local_if_exists};
use crate::domain::{DeleteCleanupOutcome, LogLevel, SrcObjKind, TransferManifest, TransferMode};
use crate::output::log;
use crate::plan::{map_dir_dest_path, map_dir_dest_relative_path, rel_matches_prefix};
use crate::runtime::symlink_targets_equal;
use fsx::delete::{for_each_entry, Directory};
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
    super::content::regular_file_contents_equal(left, right)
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
            std::ffi::OsString::from("rm"),
            std::ffi::OsString::from("-rf"),
            std::ffi::OsString::from("--"),
            path.as_os_str().to_owned(),
        ];
        match run_command_capture_os(&cmd, true) {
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
                        meta.modified.is_some_and(|actual| actual == expected)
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

/// For every planned source, including --sudo, never rediscover empty directories.
pub(crate) fn cleanup_source_dirs_from_manifest(
    src_root: &Path,
    manifest: &TransferManifest,
    remove_root: bool,
    exclude_rel: Option<&str>,
    use_sudo: bool,
) -> bool {
    let root = match Directory::open(src_root) {
        Ok(root) => root,
        Err(err) => return err.kind() == io::ErrorKind::NotFound,
    };
    let removed = |result: io::Result<()>, path: &dyn Fn() -> PathBuf| match result {
        Ok(()) => true,
        Err(err) => match err.kind() {
            io::ErrorKind::NotFound => true,
            io::ErrorKind::DirectoryNotEmpty => exclude_rel.is_some(),
            io::ErrorKind::PermissionDenied if use_sudo => {
                let path = path();
                if ensure_no_symlink_ancestors(path.parent().unwrap_or_else(|| Path::new(".")))
                    .is_err()
                {
                    return false;
                }
                // rmdir atomically rejects non-empty directories, including
                // paths populated after verification. Never run recursive find.
                let cmd = ["rmdir".into(), "--".into(), path.into_os_string()];
                run_command_capture_os(&cmd, true).is_ok_and(|out| out.code == 0)
            }
            _ => false,
        },
    };
    let mut success = true;
    for relative in manifest.dirs.iter().rev() {
        if exclude_rel.is_some_and(|prefix| relative.starts_with(prefix)) {
            continue;
        }
        success &= removed(
            root.with_entry(relative, |leaf| leaf.remove_empty()),
            &|| src_root.join(relative),
        );
    }
    if remove_root {
        success &= removed(with_leaf(src_root, |leaf| leaf.remove_empty()), &|| {
            src_root.to_owned()
        });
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
            std::ffi::OsString::from("rm"),
            std::ffi::OsString::from("-f"),
            std::ffi::OsString::from("--"),
            path.as_os_str().to_owned(),
        ];
        run_command_capture_os(&cmd, true)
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
) -> DeleteCleanupOutcome {
    let mut removed = DeleteCleanupOutcome::default();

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
            if !same {
                removed.success = false;
            } else {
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
                        if !super::rename::matches_plan(entry, &src_md) {
                            removed.success = false;
                            continue;
                        }
                        let destination_matches =
                            regular_files_equal(&src_file, &dst_item).unwrap_or(false);
                        if !destination_matches {
                            removed.success = false;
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
                    }
                }
                const PRIVILEGED_DELETE_CHUNK: usize = 256;
                for chunk in privileged_deletes.chunks(PRIVILEGED_DELETE_CHUNK) {
                    let mut cmd = vec![
                        std::ffi::OsString::from("rm"),
                        std::ffi::OsString::from("-f"),
                        std::ffi::OsString::from("--"),
                    ];
                    cmd.extend(chunk.iter().map(|(path, _)| path.as_os_str().to_owned()));
                    let command_ok = run_command_capture_os(&cmd, true)
                        .map(|output| output.code == 0)
                        .unwrap_or(false);
                    if !command_ok {
                        removed.success = false;
                    }
                    for (path, size) in chunk {
                        if fs::symlink_metadata(path)
                            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
                        {
                            removed.files = removed.files.saturating_add(1);
                            removed.bytes = removed.bytes.saturating_add(*size);
                        } else {
                            removed.success = false;
                        }
                    }
                }
                return removed;
            }

            // A live rescan could widen a move to include files that were
            // never previewed or transferred.
            removed.success = false;
        }
    }

    removed
}

#[cfg(test)]
mod tests {
    use super::*;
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
            dirs: vec![raw.clone(), child.clone()],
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
            None,
            false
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
            Some("keep"),
            false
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
            None,
            false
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
            manifest.dirs.push(PathBuf::from(&rel));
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
            None,
            false
        ));
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        assert!(root.path().join("unrelated").is_dir());
    }

    #[test]
    fn manifest_cleanup_refuses_symlink_ancestors_and_keeps_unplanned_dirs() {
        let td = tempdir().unwrap();
        let src = td.path().join("src");
        let outside = td.path().join("outside");
        fs::create_dir_all(src.join("old/empty")).unwrap();
        fs::create_dir_all(src.join("new")).unwrap();
        fs::write(src.join("new/file"), b"safe").unwrap();
        fs::create_dir_all(outside.join("empty")).unwrap();
        std::os::unix::fs::symlink(&outside, src.join("link")).unwrap();
        let manifest = TransferManifest {
            dirs: vec!["old".into(), "old/empty".into(), "link/empty".into()],
            ..Default::default()
        };
        fs::create_dir(src.join("late")).unwrap();
        assert!(!cleanup_source_dirs_from_manifest(
            &src, &manifest, false, None, false
        ));
        assert!(src.join("late").is_dir());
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
                &Default::default(),
                &src,
                &dst,
                crate::plan::DirectoryOptions {
                    build_manifest: true,

                    sync_mode: true,

                    ..Default::default()
                },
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
            &Default::default(),
            &source,
            &destination,
            crate::plan::DirectoryOptions {
                build_manifest: true,

                sync_mode: true,

                ..Default::default()
            },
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
