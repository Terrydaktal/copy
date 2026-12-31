//! Source scanning, destination indexing, and transfer-plan construction.
#![allow(clippy::too_many_arguments)]
#![allow(clippy::field_reassign_with_default)]

mod walk;
pub(crate) use walk::*;
mod paths;
pub(crate) use paths::*;
mod counts;
pub(crate) use counts::*;
mod single;
pub(crate) use single::*;
#[cfg(test)]
mod tests;

use crate::domain::{
    ChangeItem, ChangeKind, DstObjKind, FileRelationBreakdown, ManifestDeleteDirEntry,
    ManifestDeleteEntry, ManifestDirTimeEntry, ManifestFileEntry, MediaKind, MergeCollisionPolicy,
    PreScan, TransferManifest,
};
use crate::plan::{
    classify_file_relation, realpath_allow_missing, regular_file_collision_change,
    regular_file_relation_change,
};
use crate::runtime::{dev_media_kind, symlink_targets_equal};
use filetime::FileTime;
use rustc_hash::{FxHashMap, FxHashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

mod files;
use files::{plan_files, FilePlan};

/// Preview detail and execution policy are independent; name each switch
/// so a change to one cannot silently toggle the next boolean.
#[derive(Default)]
pub(crate) struct DirectoryOptions<'a> {
    pub(crate) staged_replacement: bool,
    pub(crate) include_root: bool,
    pub(crate) build_manifest: bool,
    pub(crate) retain_identical_manifest: bool,
    pub(crate) build_source_display_paths: bool,
    pub(crate) collect_file_relation_breakdown: bool,
    pub(crate) sync_mode: bool,
    pub(crate) replace_dest_symlink: bool,
    pub(crate) merge_collision_policy: MergeCollisionPolicy,
    pub(crate) exclude_rel: Option<&'a str>,
    pub(crate) bounded_preview_depth: Option<usize>,
    pub(crate) preview_lite: bool,
}

pub(crate) fn pre_scan_directory(
    devices: &fsx::storage::Devices,
    src_root: &Path,
    dst_base: &Path,
    options: DirectoryOptions<'_>,
) -> PreScan {
    let DirectoryOptions {
        staged_replacement,
        include_root,
        build_manifest,
        retain_identical_manifest,
        build_source_display_paths,
        sync_mode,
        exclude_rel,
        bounded_preview_depth,
        preview_lite,
        ..
    } = options;
    let src_base = match src_root.file_name() {
        Some(name) => name,
        None => {
            return PreScan {
                scan_complete: false,
                ..PreScan::default()
            }
        }
    };
    let src_base_display = display_rel_path(Path::new(src_base));

    let destination_root = if include_root {
        dst_base.join(src_base)
    } else {
        dst_base.to_path_buf()
    };
    // A staged replacement always starts empty. Preview never creates
    // a temporary destination or falls back to comparing the old tree.
    let destination_metadata = if staged_replacement {
        None
    } else {
        match destination_root.symlink_metadata() {
            Ok(meta) => Some(meta),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => {
                return PreScan {
                    scan_complete: false,
                    ..PreScan::default()
                }
            }
        }
    };
    let destination_missing = destination_metadata.is_none();

    if preview_lite && !build_manifest && destination_missing {
        return pre_scan_new_tree_lite(
            devices,
            src_root,
            include_root,
            &src_base_display,
            exclude_rel,
            build_source_display_paths,
            bounded_preview_depth,
        );
    }

    let source_media = dev_media_kind(devices, src_root);
    let scan_source = || {
        scan_source_entries(
            devices,
            src_root,
            exclude_rel,
            source_media != MediaKind::Hdd,
            build_manifest,
        )
    };
    let ((mut dirs, files, mut dir_times, source_scan_complete), destination_index) =
        if let Some(metadata) = destination_metadata.as_ref().filter(|meta| meta.is_dir()) {
            let destination_media = dev_media_kind(devices, &destination_root);
            let parallel = (source_media == MediaKind::Nvme
                && destination_media == MediaKind::Nvme)
                || (!(source_media == MediaKind::Hdd && destination_media == MediaKind::Hdd)
                    && fs::metadata(src_root).is_ok_and(|src| src.dev() != metadata.dev()));
            let scan_destination = || build_destination_index(devices, &destination_root);
            if parallel {
                std::thread::scope(|scope| {
                    let handle = scope.spawn(scan_destination);
                    let source = scan_source();
                    let index = handle.join().unwrap_or_else(|_| DestinationIndex {
                        complete: false,
                        ..Default::default()
                    });
                    (source, Some(index))
                })
            } else {
                (scan_source(), Some(scan_destination()))
            }
        } else {
            (scan_source(), None)
        };

    let mut out = PreScan::default();
    out.scan_complete = source_scan_complete
        && destination_index
            .as_ref()
            .map(|index| index.complete)
            .unwrap_or(true);
    let mut regular_files = 0;
    let mut regular_bytes = 0u64;
    for file in files.iter().filter(|entry| !entry.is_symlink) {
        regular_files += 1;
        let Some(bytes) = regular_bytes.checked_add(file.size) else {
            out.scan_complete = false;
            return out;
        };
        regular_bytes = bytes;
    }
    out.total_regular_files = Some(regular_files);
    out.total_regular_bytes = Some(regular_bytes);
    if build_source_display_paths {
        let mut source_display_paths: FxHashSet<String> = FxHashSet::default();
        let within_display_depth = |key: &str| {
            bounded_preview_depth
                .map(|depth| key.split('/').count() <= depth)
                .unwrap_or(true)
        };
        if include_root && !src_base_display.is_empty() {
            source_display_paths.insert(src_base_display.clone());
        }
        for rel in dirs
            .iter()
            .map(|entry| entry.rel.as_str())
            .chain(files.iter().map(|entry| entry.rel.as_ref()))
        {
            let key = map_display_rel(include_root, &src_base_display, rel);
            if !key.is_empty() && within_display_depth(&key) {
                source_display_paths.insert(key);
            }
        }
        out.source_display_paths = source_display_paths;
    }
    let has_destination_entries = destination_index
        .as_ref()
        .is_some_and(|idx| !idx.entries.is_empty());
    let mut source_rel_files: FxHashSet<Arc<str>> = FxHashSet::default();
    if sync_mode && has_destination_entries {
        source_rel_files.extend(files.iter().map(|entry| Arc::clone(&entry.identity_rel)));
        out.scan_complete &= source_rel_files.len() == files.len();
    }
    let root_new_dir = include_root
        && !destination_metadata
            .as_ref()
            .is_some_and(fs::Metadata::is_dir);
    out.total_dirs = Some(dirs.len() as u64 + u64::from(include_root));

    let mut directory_preview_changes: FxHashMap<String, ChangeKind> = FxHashMap::default();
    if include_root && destination_missing {
        let display_rel = map_display_rel(true, &src_base_display, "");
        if !display_rel.is_empty() {
            insert_preview_change(
                &mut directory_preview_changes,
                display_rel,
                ChangeKind::NewDir,
                bounded_preview_depth,
            );
            out.has_itemized_changes = true;
            out.has_planned_changes = true;
        }
    }

    let mut missing_dir_prefixes: FxHashSet<String> = FxHashSet::default();
    dirs.sort_by_cached_key(|entry| {
        (
            entry.relative_path.components().count(),
            entry.identity_rel.clone(),
        )
    });
    let source_rel_dirs: FxHashSet<&str> = dirs
        .iter()
        .map(|entry| entry.identity_rel.as_str())
        .collect();
    out.scan_complete &= source_rel_dirs.len() == dirs.len();
    let source_display_dirs: FxHashSet<&str> =
        dirs.iter().map(|entry| entry.rel.as_str()).collect();

    for entry in &dirs {
        let identity_rel = &entry.identity_rel;
        // The physical destination index cannot contain children of a missing
        // directory or symlink. Don't probe the same paths a second time.
        let dir_missing = !destination_index
            .as_ref()
            .and_then(|index| index.entries.get(identity_rel.as_str()))
            .is_some_and(|dst| dst.kind == DestinationKind::Directory);
        if dir_missing {
            missing_dir_prefixes.insert(identity_rel.clone());
            let display_rel = map_display_rel(include_root, &src_base_display, &entry.rel);
            let rel_dir = format!("{display_rel}/").replace("//", "/");
            insert_preview_change(
                &mut directory_preview_changes,
                rel_dir,
                ChangeKind::NewDir,
                bounded_preview_depth,
            );
            out.has_itemized_changes = true;
            out.has_planned_changes = true;
        }
    }

    let plan = plan_files(
        devices,
        source_media,
        &destination_root,
        destination_index.as_ref(),
        &src_base_display,
        files,
        &options,
    );
    let FilePlan {
        add_files,
        mod_files,
        regular_matches,
        displaced_dirs,
        planned_bytes,
        detailed_changes,
        mut manifest_copy_files,
        mut manifest_identical_files,
        mut changed_parent_dirs,
        planned_change_count,
        file_relation_breakdown,
        ..
    } = plan;
    out.add_files += add_files;
    out.mod_files += mod_files;
    out.planned_bytes += planned_bytes;

    out.add_dirs = missing_dir_prefixes.len() as u64 + u64::from(root_new_dir);
    let missing_display_dirs: FxHashSet<&str> = dirs
        .iter()
        .filter(|entry| missing_dir_prefixes.contains(&entry.identity_rel))
        .map(|entry| entry.rel.as_str())
        .collect();
    for rel in &missing_display_dirs {
        add_parent_dir_chain(rel, include_root, &mut changed_parent_dirs);
    }
    let mod_dirs_count = changed_parent_dirs
        .iter()
        .filter(|rel| {
            if rel.is_empty() {
                include_root && !root_new_dir
            } else {
                source_display_dirs.contains(rel.as_str())
                    && !missing_display_dirs.contains(rel.as_str())
            }
        })
        .count() as u64;
    let total_dirs = out.total_dirs.unwrap_or(0);
    out.mod_dirs = mod_dirs_count.min(total_dirs.saturating_sub(out.add_dirs));
    let mut sync_delete_files = Vec::new();
    let mut sync_delete_dirs = Vec::new();
    if let Some(idx) = destination_index {
        // A type conflict displaces the directory as a unit. Its descendants
        // are not independent extras to report or delete through its replacement.
        for (rel, entry) in idx.entries {
            if !displaced_dirs.is_empty()
                && rel
                    .match_indices('/')
                    .any(|(end, _)| displaced_dirs.contains(&rel[..end]))
            {
                continue;
            }
            let source_dir = source_rel_dirs.contains(rel.as_str());
            match entry.kind {
                DestinationKind::Regular => out.uncollided_files += 1,
                DestinationKind::Directory if !source_dir => out.uncollided_dirs += 1,
                _ => {}
            }
            if !sync_mode || source_dir || source_rel_files.contains(rel.as_str()) {
                continue;
            }
            let entry_display = display_rel_path(&entry.relative_path);
            let mut display_rel = map_display_rel(include_root, &src_base_display, &entry_display);
            let change = if entry.kind == DestinationKind::Directory {
                sync_delete_dirs.push(ManifestDeleteDirEntry {
                    rel: entry_display,
                    relative_path: entry.relative_path,
                    dev: entry.dev,
                    ino: entry.ino,
                });
                display_rel.push('/');
                ChangeKind::RemovedDir
            } else {
                sync_delete_files.push(ManifestDeleteEntry {
                    rel: entry_display.into(),
                    relative_path: entry.relative_path,
                    size: entry.size,
                    dev: entry.dev,
                    ino: entry.ino,
                    mtime: entry.mtime,
                    is_symlink: entry.kind == DestinationKind::Symlink,
                    link_target: entry.link_target,
                });
                ChangeKind::RemovedFile
            };
            insert_preview_change(
                &mut directory_preview_changes,
                display_rel,
                change,
                bounded_preview_depth,
            );
        }
        // Count only like-for-like overlaps, never subtract a file that
        // actually matched a destination directory or link.
        let Some(remaining) = out.uncollided_files.checked_sub(regular_matches) else {
            // Concurrent enumeration returned more matches than indexed files.
            out.scan_complete = false;
            return out;
        };
        out.uncollided_files = remaining;
    }
    if sync_mode {
        sync_delete_files.sort_by(|a, b| a.rel.cmp(&b.rel));
        sync_delete_dirs.sort_by_cached_key(|entry| {
            (
                std::cmp::Reverse(entry.relative_path.components().count()),
                entry.rel.clone(),
            )
        });
    }

    if out.add_files > 0
        || out.mod_files > 0
        || !sync_delete_files.is_empty()
        || !sync_delete_dirs.is_empty()
    {
        out.has_itemized_changes = true;
    }
    if planned_change_count > 0 || !sync_delete_files.is_empty() || !sync_delete_dirs.is_empty() {
        out.has_planned_changes = true;
    }

    directory_preview_changes.extend(detailed_changes);
    out.change_preview.extend(
        directory_preview_changes
            .into_iter()
            .map(|(rel, kind)| ChangeItem { kind, rel }),
    );
    out.file_relation_breakdown = file_relation_breakdown;

    if build_manifest {
        let manifest_dirs = dirs.into_iter().map(|entry| entry.relative_path).collect();
        manifest_copy_files.sort_by(|a, b| a.rel.cmp(&b.rel));
        if retain_identical_manifest {
            manifest_identical_files.sort_by(|a, b| a.rel.cmp(&b.rel));
        }
        dir_times.sort_by_cached_key(|entry| {
            (
                std::cmp::Reverse(entry.relative_path.components().count()),
                entry.rel.clone(),
            )
        });
        out.transfer_manifest = Some(TransferManifest {
            dirs: manifest_dirs,
            dir_times,
            copy_files: manifest_copy_files,
            identical_files: manifest_identical_files,
            sync_delete_files,
            sync_delete_dirs,
        });
    }

    out
}
