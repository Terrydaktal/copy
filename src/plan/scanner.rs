//! Source scanning, destination indexing, and transfer-plan construction.
#![allow(clippy::too_many_arguments)]
#![allow(clippy::field_reassign_with_default)]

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
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

#[derive(Default, Clone, Copy)]
pub(crate) struct TreeCounts {
    pub(crate) files: u64,
    pub(crate) bytes: u64,
    pub(crate) dirs: u64,
}

pub(crate) fn count_tree_any(path: &Path, include_root_dir: bool) -> TreeCounts {
    let root_snapshot = match fsx::metadata::metadata_snapshot_for(path) {
        Ok(snapshot) => snapshot,
        Err(_) => return TreeCounts::default(),
    };
    if root_snapshot.kind == fsx::EntryKind::File {
        return TreeCounts {
            files: 1,
            bytes: root_snapshot.logical_size,
            dirs: 0,
        };
    }
    if root_snapshot.kind != fsx::EntryKind::Directory {
        return TreeCounts::default();
    }
    let mut counts = count_files_under(path, None);
    counts.dirs = counts.dirs.saturating_add(u64::from(include_root_dir));
    counts
}

fn count_files_under(root: &Path, excluded: Option<&FxHashSet<OsString>>) -> TreeCounts {
    let totals = std::sync::Mutex::new(TreeCounts::default());
    let threads = fsx::storage::Workload::Metadata.for_path(root);
    fsx::discovery::adaptive_tasks(
        root.to_owned(),
        threads,
        |_| false,
        |dir, stack| {
            let mut local = TreeCounts::default();
            let before = stack.len();
            let _ = fsx::scan::walk::read_files(dir, true, stack, |name, size| {
                if excluded
                    .is_some_and(|names| size.is_none() || (dir == root && names.contains(name)))
                {
                    return;
                }
                local.files = local.files.saturating_add(1);
                local.bytes = local.bytes.saturating_add(size.unwrap_or(0));
            });
            let mut total = totals.lock().unwrap();
            total.dirs = total.dirs.saturating_add((stack.len() - before) as u64);
            total.files = total.files.saturating_add(local.files);
            total.bytes = total.bytes.saturating_add(local.bytes);
        },
    );
    totals.into_inner().unwrap()
}

pub(crate) fn top_level_rel_component(rel: &str) -> Option<&str> {
    let trimmed = rel.trim_start_matches("./").trim_start_matches('/');
    let first = trimmed.split('/').next().unwrap_or("");
    if first.is_empty() {
        None
    } else {
        Some(first)
    }
}

pub(crate) fn rel_matches_prefix(rel: &str, prefix: &str) -> bool {
    rel == prefix
        || rel
            .strip_prefix(prefix)
            .map(|suffix| suffix.starts_with('/'))
            .unwrap_or(false)
}

/// Only direct children can collide with single-file source basenames. Nested
/// files (even with the same name) still contribute to the recursive count.
pub(crate) fn destination_uncollided_files(
    destination_root: &Path,
    source_names: &FxHashSet<OsString>,
) -> u64 {
    if !destination_root.is_dir() {
        return 0;
    }
    count_files_under(destination_root, Some(source_names)).files
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DestinationKind {
    Regular,
    Directory,
    Symlink,
}

#[derive(Clone)]
pub(crate) struct DestinationEntry {
    pub(crate) relative_path: PathBuf,
    pub(crate) kind: DestinationKind,
    pub(crate) size: u64,
    pub(crate) dev: u64,
    pub(crate) ino: u64,
    pub(crate) mtime: Option<SystemTime>,
    pub(crate) link_target: Option<PathBuf>,
}

pub(crate) struct DestinationIndex {
    pub(crate) entries: FxHashMap<String, DestinationEntry>,
    pub(crate) complete: bool,
}

impl Default for DestinationIndex {
    fn default() -> Self {
        Self {
            entries: FxHashMap::default(),
            complete: true,
        }
    }
}

impl DestinationIndex {
    pub(crate) fn path_exists(&self, rel: &str) -> bool {
        self.entries.contains_key(rel)
    }
}

// Both source and destination scans fail closed on missing identities,
// unsupported file types or partial enumeration. Publish one batch per directory.
fn scan_plan<B: Default + Send>(
    root: &Path,
    threads: usize,
    exclude: Option<&str>,
    capture_times: bool,
    collect: impl Fn(&mut B, PathBuf, PathBuf, fsx::MetadataSnapshot) -> bool + Sync,
    merge: impl Fn(&mut B, B) + Sync,
) -> (B, Vec<ManifestDirTimeEntry>, bool) {
    use fsx::scan::walk::{read_for_metadata, Action};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    };
    let output = Mutex::new((B::default(), Vec::new()));
    let complete = AtomicBool::new(true);
    fsx::discovery::adaptive_tasks(
        root.to_owned(),
        threads,
        |_| false,
        |dir, pending| {
            // Reading the directory can update atime. Capture it before enumeration.
            let times = if capture_times {
                let Ok(meta) = dir.symlink_metadata() else {
                    complete.store(false, Ordering::Relaxed);
                    return;
                };
                if !meta.is_dir() {
                    complete.store(false, Ordering::Relaxed);
                    return;
                }
                let relative_path = dir.strip_prefix(root).unwrap().to_owned();
                Some(ManifestDirTimeEntry {
                    rel: lossless_rel(&relative_path),
                    relative_path,
                    atime: FileTime::from_last_access_time(&meta),
                    mtime: FileTime::from_last_modification_time(&meta),
                })
            } else {
                None
            };
            let mut batch = B::default();
            let mut ok = true;
            let result = read_for_metadata(dir, |entry| {
                let path = entry.path();
                let relative_path = path.strip_prefix(root).unwrap().to_owned();
                if exclude.is_some_and(|prefix| {
                    rel_matches_prefix(&display_rel_path(&relative_path), prefix)
                }) {
                    return Ok(Action::Skip);
                }
                let Ok((meta, _)) = entry.metadata() else {
                    ok = false;
                    return Ok(Action::Skip);
                };
                if meta.kind == fsx::EntryKind::Other
                    || meta.device.is_none()
                    || meta.inode.is_none()
                    || meta.links.is_none()
                {
                    ok = false;
                    return Ok(Action::Skip);
                }
                if meta.kind.is_dir() {
                    pending.push(path.clone());
                }
                ok &= collect(&mut batch, path, relative_path, meta);
                Ok(Action::Visit)
            });
            if !ok || !matches!(result, Ok(true)) {
                complete.store(false, Ordering::Relaxed);
            }
            let mut out = output.lock().unwrap();
            merge(&mut out.0, batch);
            if let Some(time) = times {
                out.1.push(time);
            }
        },
    );
    let (batch, times) = output.into_inner().unwrap();
    (batch, times, complete.into_inner())
}

pub(crate) fn build_destination_index(destination_root: &Path) -> DestinationIndex {
    match destination_root.symlink_metadata() {
        Ok(meta) if !meta.is_dir() => return DestinationIndex::default(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return DestinationIndex::default(),
        Err(_) => {
            return DestinationIndex {
                complete: false,
                ..Default::default()
            }
        }
        _ => (),
    }
    let threads = fsx::storage::Workload::Metadata.for_path(destination_root);
    let (entries, _, complete) = scan_plan(
        destination_root,
        threads,
        None,
        false,
        |entries: &mut FxHashMap<String, DestinationEntry>, path, relative_path, meta| {
            let (kind, size, mtime, link_target) = match meta.kind {
                fsx::EntryKind::Directory => (DestinationKind::Directory, 0, meta.modified, None),
                fsx::EntryKind::File => (
                    DestinationKind::Regular,
                    meta.logical_size,
                    meta.modified,
                    None,
                ),
                fsx::EntryKind::Symlink => {
                    (DestinationKind::Symlink, 0, None, fs::read_link(path).ok())
                }
                fsx::EntryKind::Other => return false,
            };
            let valid = kind != DestinationKind::Symlink || link_target.is_some();
            entries.insert(
                lossless_rel(&relative_path),
                DestinationEntry {
                    relative_path,
                    kind,
                    size,
                    dev: meta.device.unwrap(),
                    ino: meta.inode.unwrap(),
                    mtime,
                    link_target,
                },
            );
            valid
        },
        |all, batch| all.extend(batch),
    );
    DestinationIndex { entries, complete }
}

pub(crate) fn add_parent_dir_chain(rel: &str, include_root: bool, out: &mut FxHashSet<String>) {
    if rel.is_empty() {
        return;
    }
    let mut cur = rel;
    loop {
        match cur.rfind('/') {
            Some(idx) => {
                let parent = &cur[..idx];
                if parent.is_empty() {
                    if include_root {
                        out.insert(String::new());
                    }
                    break;
                }
                out.insert(parent.to_string());
                cur = parent;
            }
            None => {
                if include_root {
                    out.insert(String::new());
                }
                break;
            }
        }
    }
}

pub(crate) fn normalize_rel(path: &Path) -> String {
    // Join actual path components so a literal backslash in a Unix filename
    // is preserved instead of being mistaken for a directory separator.
    path.iter()
        .map(|component| component.to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn path_components_are_utf8(path: &Path) -> bool {
    path.iter().all(|component| component.to_str().is_some())
}

fn lossless_rel(path: &Path) -> String {
    fsx::encode_lossless_path(path)
}

fn display_rel_path(path: &Path) -> String {
    if path_components_are_utf8(path) {
        normalize_rel(path)
    } else {
        lossless_rel(path)
    }
}

pub(crate) fn map_dir_dest_path(
    include_root: bool,
    src_base: &OsStr,
    rel: &str,
    dst_base: &Path,
) -> PathBuf {
    if include_root {
        if rel.is_empty() {
            dst_base.join(src_base)
        } else {
            dst_base.join(src_base).join(rel)
        }
    } else if rel.is_empty() {
        dst_base.to_path_buf()
    } else {
        dst_base.join(rel)
    }
}

pub(crate) fn map_dir_dest_relative_path(
    include_root: bool,
    src_base: &OsStr,
    rel: &Path,
    dst_base: &Path,
) -> PathBuf {
    if include_root {
        dst_base.join(src_base).join(rel)
    } else {
        dst_base.join(rel)
    }
}

pub(crate) fn map_display_rel(include_root: bool, src_base: &str, rel: &str) -> String {
    if include_root {
        if rel.is_empty() {
            format!("{src_base}/")
        } else {
            format!("{src_base}/{rel}")
        }
    } else if rel.is_empty() {
        String::new()
    } else {
        rel.to_string()
    }
}

pub(crate) fn bounded_preview_change(
    rel: String,
    kind: ChangeKind,
    depth: Option<usize>,
) -> (String, ChangeKind) {
    let Some(depth) = depth.filter(|depth| *depth > 0) else {
        return (rel, kind);
    };
    let components: Vec<&str> = rel.trim_end_matches('/').split('/').collect();
    if components.len() <= depth {
        return (rel, kind);
    }
    let mut bounded = components[..depth].join("/");
    bounded.push('/');
    let bounded_kind = match kind {
        ChangeKind::NewFile => ChangeKind::NewDir,
        ChangeKind::RemovedFile => ChangeKind::RemovedDir,
        other => other,
    };
    (bounded, bounded_kind)
}

pub(crate) fn insert_preview_change(
    changes: &mut FxHashMap<String, ChangeKind>,
    rel: String,
    kind: ChangeKind,
    depth: Option<usize>,
) {
    let (rel, kind) = bounded_preview_change(rel, kind, depth);
    changes
        .entry(rel)
        .and_modify(|existing| {
            if matches!(kind, ChangeKind::ModFile) {
                *existing = kind;
            }
        })
        .or_insert(kind);
}

fn ensure_dst_file_relative_path<'a>(
    dst_file: &'a mut Option<PathBuf>,
    include_root: bool,
    src_base: &OsStr,
    relative_path: &Path,
    dst_base: &Path,
) -> &'a Path {
    dst_file
        .get_or_insert_with(|| {
            map_dir_dest_relative_path(include_root, src_base, relative_path, dst_base)
        })
        .as_path()
}

pub(crate) fn parent_rel_in_set(rel: &str, set: &FxHashSet<String>) -> bool {
    if set.is_empty() {
        return false;
    }
    match rel.rfind('/') {
        Some(idx) => set.contains(&rel[..idx]),
        None => false,
    }
}

pub(crate) fn pre_scan_new_tree_lite(
    src_root: &Path,
    include_root: bool,
    src_base: &str,
    exclude_rel: Option<&str>,
    build_source_display_paths: bool,
    bounded_preview_depth: Option<usize>,
) -> PreScan {
    let mut out = PreScan {
        planned_bytes_exact: false,
        ..PreScan::default()
    };
    let mut preview: FxHashMap<String, ChangeKind> = FxHashMap::default();
    if include_root && !src_base.is_empty() {
        insert_preview_change(
            &mut preview,
            format!("{src_base}/"),
            ChangeKind::NewDir,
            bounded_preview_depth,
        );
    }

    let threads = fsx::storage::Workload::Search { default: 8 }.for_path(src_root);
    let totals = std::sync::Mutex::new((
        0u64,
        u64::from(include_root),
        true,
        preview,
        out.source_display_paths,
    ));
    fsx::discovery::adaptive_tasks(
        (src_root.to_owned(), 0usize),
        threads,
        |_| false,
        |(dir, depth), pending| {
            use fsx::scan::walk::{self, Action};
            let child_depth = depth + 1;
            let needs_rel = exclude_rel.is_some()
                || build_source_display_paths
                || bounded_preview_depth.is_none_or(|limit| {
                    child_depth <= limit.saturating_add(usize::from(include_root))
                });
            let mut files = 0u64;
            let mut dirs = 0u64;
            let mut visible = Vec::new();
            let mut complete = true;
            let result = walk::read(dir, None, |entry| {
                let rel = needs_rel
                    .then(|| display_rel_path(entry.path().strip_prefix(src_root).unwrap()));
                if rel
                    .as_deref()
                    .zip(exclude_rel)
                    .is_some_and(|(rel, prefix)| rel_matches_prefix(rel, prefix))
                {
                    return Ok(Action::Skip);
                }
                match entry.kind {
                    fsx::EntryKind::Directory => {
                        pending.push((entry.path(), child_depth));
                        dirs += 1;
                    }
                    fsx::EntryKind::File => files += 1,
                    fsx::EntryKind::Symlink => (),
                    fsx::EntryKind::Other => {
                        files += 1;
                        complete = false;
                        return Ok(Action::Skip);
                    }
                }
                if let Some(rel) = rel {
                    visible.push((rel, entry.kind.is_dir()));
                }
                Ok(Action::Visit)
            });
            let mut total = totals.lock().unwrap();
            total.0 = total.0.saturating_add(files);
            total.1 = total.1.saturating_add(dirs);
            total.2 &= complete && matches!(result, Ok(true));
            for (rel, is_dir) in visible {
                let display = map_display_rel(include_root, src_base, &rel);
                if build_source_display_paths {
                    total.4.insert(display.trim_end_matches('/').to_string());
                }
                insert_preview_change(
                    &mut total.3,
                    if is_dir {
                        format!("{}/", display.trim_end_matches('/'))
                    } else {
                        display
                    },
                    if is_dir {
                        ChangeKind::NewDir
                    } else {
                        ChangeKind::NewFile
                    },
                    bounded_preview_depth,
                );
            }
        },
    );
    let (files, dirs, complete, preview, display_paths) = totals.into_inner().unwrap();
    out.source_display_paths = display_paths;
    out.scan_complete = complete;
    out.total_regular_files = Some(files);
    out.total_regular_bytes = None;
    out.total_dirs = Some(dirs);
    out.add_files = files;
    out.add_dirs = dirs;
    out.has_itemized_changes = !preview.is_empty();
    out.has_planned_changes = out.has_itemized_changes;
    out.change_preview.extend(
        preview
            .into_iter()
            .map(|(rel, kind)| ChangeItem { kind, rel }),
    );
    out
}

pub(crate) struct ScannedFileEntry {
    rel: Arc<str>,
    identity_rel: Arc<str>,
    relative_path: PathBuf,
    source_path: Option<PathBuf>,
    size: u64,
    is_symlink: bool,
    dev: u64,
    ino: u64,
    nlink: u64,
    mtime: Option<SystemTime>,
}

pub(crate) struct ScannedDirEntry {
    rel: String,
    identity_rel: String,
    relative_path: PathBuf,
}

type SrcScanEntries = (
    Vec<ScannedDirEntry>,
    Vec<ScannedFileEntry>,
    Vec<ManifestDirTimeEntry>,
    bool,
);

pub(crate) fn scan_source_entries(
    src_root: &Path,
    exclude_rel: Option<&str>,
    parallel_directory_walk: bool,
    collect_dir_times: bool,
) -> SrcScanEntries {
    let threads = if parallel_directory_walk {
        fsx::storage::Workload::Metadata.for_path(src_root)
    } else {
        1
    };
    type Batch = (Vec<ScannedDirEntry>, Vec<ScannedFileEntry>);
    let ((dirs, files), times, complete) = scan_plan(
        src_root,
        threads,
        exclude_rel,
        collect_dir_times,
        |batch: &mut Batch, path, relative_path, meta| {
            let rel = display_rel_path(&relative_path);
            let identity_rel = lossless_rel(&relative_path);
            if meta.kind.is_dir() {
                batch.0.push(ScannedDirEntry {
                    rel,
                    identity_rel,
                    relative_path,
                });
            } else {
                let is_symlink = meta.kind == fsx::EntryKind::Symlink;
                batch.1.push(ScannedFileEntry {
                    rel: rel.into(),
                    identity_rel: identity_rel.into(),
                    relative_path,
                    source_path: Some(path),
                    size: if is_symlink { 0 } else { meta.logical_size },
                    is_symlink,
                    dev: meta.device.unwrap(),
                    ino: meta.inode.unwrap(),
                    nlink: meta.links.unwrap(),
                    mtime: if is_symlink { None } else { meta.modified },
                });
            }
            true
        },
        |all, batch| {
            all.0.extend(batch.0);
            all.1.extend(batch.1);
        },
    );
    (dirs, files, times, complete)
}

pub(crate) fn pre_scan_directory(
    src_root: &Path,
    dst_base: &Path,
    include_root: bool,
    build_manifest: bool,
    retain_identical_manifest: bool,
    build_source_display_paths: bool,
    collect_file_relation_breakdown: bool,
    sync_mode: bool,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    exclude_rel: Option<&str>,
    bounded_preview_depth: Option<usize>,
    preview_lite: bool,
) -> PreScan {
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
    let destination_missing = !destination_root.exists();

    if preview_lite && destination_missing {
        return pre_scan_new_tree_lite(
            src_root,
            include_root,
            &src_base_display,
            exclude_rel,
            build_source_display_paths,
            bounded_preview_depth,
        );
    }

    // Strict fast-path for non-verbose preview when destination root is missing:
    // all source content is guaranteed "new", so skip destination path construction/stat checks.
    let src_dev = fs::metadata(src_root).ok().map(|m| m.dev());
    let dst_dev = fs::metadata(&destination_root).ok().map(|m| m.dev());
    let source_media = dev_media_kind(src_root);
    let destination_media = dev_media_kind(&destination_root);
    // scan_plan captures each directory's timestamps before reading it.
    let parallel_source_scan = source_media != MediaKind::Hdd;
    let can_parallel_scans = !destination_missing
        && src_dev.is_some()
        && dst_dev.is_some()
        && ((src_dev != dst_dev
            && !(source_media == MediaKind::Hdd && destination_media == MediaKind::Hdd))
            || (source_media == MediaKind::Nvme && destination_media == MediaKind::Nvme));
    let (mut dirs, files, mut dir_times, source_scan_complete, destination_index): (
        Vec<ScannedDirEntry>,
        Vec<ScannedFileEntry>,
        Vec<ManifestDirTimeEntry>,
        bool,
        Option<DestinationIndex>,
    ) = if destination_missing {
        let (d, f, t, scan_complete) =
            scan_source_entries(src_root, exclude_rel, parallel_source_scan, build_manifest);
        (d, f, t, scan_complete, None)
    } else if can_parallel_scans {
        std::thread::scope(|scope| {
            let idx_handle = scope.spawn(|| build_destination_index(&destination_root));
            let (d, f, t, scan_complete) =
                scan_source_entries(src_root, exclude_rel, parallel_source_scan, build_manifest);
            let idx = idx_handle
                .join()
                .unwrap_or_else(|_| build_destination_index(&destination_root));
            (d, f, t, scan_complete, Some(idx))
        })
    } else {
        let (d, f, t, scan_complete) =
            scan_source_entries(src_root, exclude_rel, parallel_source_scan, build_manifest);
        let idx = build_destination_index(&destination_root);
        (d, f, t, scan_complete, Some(idx))
    };

    let mut out = PreScan::default();
    out.scan_complete = source_scan_complete
        && destination_index
            .as_ref()
            .map(|index| index.complete)
            .unwrap_or(true);
    out.total_regular_files = Some(files.iter().filter(|entry| !entry.is_symlink).count() as u64);
    out.total_regular_bytes = Some(
        files
            .iter()
            .filter(|entry| !entry.is_symlink)
            .map(|entry| entry.size)
            .sum(),
    );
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
        for entry in &dirs {
            let mapped = map_display_rel(include_root, &src_base_display, &entry.rel);
            let key = mapped.trim_end_matches('/').to_string();
            if !key.is_empty() && within_display_depth(&key) {
                source_display_paths.insert(key);
            }
        }
        for entry in &files {
            let mapped = map_display_rel(include_root, &src_base_display, &entry.rel);
            let key = mapped.trim_end_matches('/').to_string();
            if !key.is_empty() && within_display_depth(&key) {
                source_display_paths.insert(key);
            }
        }
        out.source_display_paths = source_display_paths;
    }
    let source_rel_files: FxHashSet<Arc<str>> = if sync_mode {
        files
            .iter()
            .map(|entry| Arc::clone(&entry.identity_rel))
            .collect()
    } else {
        FxHashSet::default()
    };
    let root_new_dir = include_root && !destination_root.is_dir();
    out.total_dirs = Some(dirs.len() as u64 + u64::from(include_root));

    let mut directory_preview_changes: FxHashMap<String, ChangeKind> = FxHashMap::default();
    if include_root && destination_missing {
        let dst_root = dst_base.join(src_base);
        let display_rel = map_display_rel(true, &src_base_display, "");
        if !dst_root.is_dir() && !display_rel.is_empty() {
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
    let source_display_dirs: FxHashSet<&str> =
        dirs.iter().map(|entry| entry.rel.as_str()).collect();

    for entry in &dirs {
        let identity_rel = &entry.identity_rel;
        let parent_missing = match identity_rel.rfind('/') {
            Some(idx) => missing_dir_prefixes.contains(&identity_rel[..idx]),
            None => false,
        };
        let dir_missing = if destination_missing || parent_missing {
            true
        } else if let Some(idx) = destination_index.as_ref() {
            !matches!(
                idx.entries
                    .get(identity_rel.as_str())
                    .map(|entry| entry.kind),
                Some(DestinationKind::Directory)
            )
        } else {
            !map_dir_dest_relative_path(include_root, src_base, &entry.relative_path, dst_base)
                .is_dir()
        };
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

    let source_dir_count = dirs.len();

    type FileReduce = (
        u64,
        u64,
        u64,
        FxHashMap<String, ChangeKind>,
        Vec<ManifestFileEntry>,
        Vec<ManifestFileEntry>,
        FxHashSet<String>,
        u64,
        FileRelationBreakdown,
    );
    let has_missing_subtrees = !missing_dir_prefixes.is_empty();
    let (
        add_files,
        mod_files,
        planned_bytes,
        detailed_changes,
        mut manifest_copy_files,
        mut manifest_identical_files,
        mut changed_parent_dirs,
        planned_change_count,
        file_relation_breakdown,
    ): FileReduce = files
        .into_par_iter()
        .fold(
            || {
                (
                    0,
                    0,
                    0,
                    FxHashMap::default(),
                    Vec::new(),
                    Vec::new(),
                    FxHashSet::default(),
                    0,
                    FileRelationBreakdown::default(),
                )
            },
            |mut acc, entry| {
                let rel = &entry.rel;
                let identity_rel = &entry.identity_rel;
                let src_file = &entry.source_path;
                let size = entry.size;
                let is_symlink = entry.is_symlink;
                let dst_idx = destination_index.as_ref();
                let mut dst_file: Option<PathBuf> = None;
                // Keep presentation independent from execution: relation_change always uses
                // type/size/mtime, while planned_change follows the selected collision policy.
                let (planned_change, relation_change) = if destination_missing
                    || (has_missing_subtrees
                        && parent_rel_in_set(identity_rel, &missing_dir_prefixes))
                {
                    let change = Some(ChangeKind::NewFile);
                    (change, change)
                } else if is_symlink {
                    let change = match src_file.as_deref() {
                        Some(src_link) => {
                            if let Some(idx) = dst_idx {
                                if matches!(
                                    idx.entries
                                        .get(identity_rel.as_ref())
                                        .map(|entry| entry.kind),
                                    Some(DestinationKind::Symlink)
                                ) {
                                    if symlink_targets_equal(
                                        src_link,
                                        ensure_dst_file_relative_path(
                                            &mut dst_file,
                                            include_root,
                                            src_base,
                                            &entry.relative_path,
                                            dst_base,
                                        ),
                                    ) {
                                        None
                                    } else {
                                        Some(ChangeKind::ModFile)
                                    }
                                } else if idx.path_exists(identity_rel.as_ref()) {
                                    Some(ChangeKind::ModFile)
                                } else {
                                    Some(ChangeKind::NewFile)
                                }
                            } else {
                                match fs::symlink_metadata(ensure_dst_file_relative_path(
                                    &mut dst_file,
                                    include_root,
                                    src_base,
                                    &entry.relative_path,
                                    dst_base,
                                )) {
                                    Ok(dm)
                                        if dm.file_type().is_symlink()
                                            && symlink_targets_equal(
                                                src_link,
                                                ensure_dst_file_relative_path(
                                                    &mut dst_file,
                                                    include_root,
                                                    src_base,
                                                    &entry.relative_path,
                                                    dst_base,
                                                ),
                                            ) =>
                                    {
                                        None
                                    }
                                    Ok(_) => Some(ChangeKind::ModFile),
                                    Err(_) => Some(ChangeKind::NewFile),
                                }
                            }
                        }
                        None => Some(ChangeKind::ModFile),
                    };
                    (change, change)
                } else {
                    let src_mtime = entry.mtime;
                    let dst_path = ensure_dst_file_relative_path(
                        &mut dst_file,
                        include_root,
                        src_base,
                        &entry.relative_path,
                        dst_base,
                    );
                    let dst_entry = dst_idx.and_then(|idx| idx.entries.get(identity_rel.as_ref()));
                    let live = dst_entry
                        .is_none()
                        .then(|| fs::symlink_metadata(dst_path).ok())
                        .flatten();
                    let dst_exists = dst_idx.map_or_else(
                        || live.is_some(),
                        |idx| idx.path_exists(identity_rel.as_ref()),
                    );
                    let dst_is_symlink = dst_entry.map_or_else(
                        || live.as_ref().is_some_and(fs::Metadata::is_symlink),
                        |entry| entry.kind == DestinationKind::Symlink,
                    );
                    let dst_size = if let Some(entry) = dst_entry {
                        (entry.kind == DestinationKind::Regular).then_some(entry.size)
                    } else {
                        live.as_ref().filter(|m| m.is_file()).map(fs::Metadata::len)
                    };
                    let dst_mtime = if replace_dest_symlink && dst_is_symlink {
                        None
                    } else if dst_idx.is_some() {
                        dst_entry.and_then(|entry| entry.mtime)
                    } else if dst_is_symlink {
                        fs::metadata(dst_path).ok().and_then(|m| m.modified().ok())
                    } else {
                        live.as_ref().and_then(|m| m.modified().ok())
                    };
                    if collect_file_relation_breakdown && dst_exists && !dst_is_symlink {
                        if let Some(breakdown) =
                            classify_file_relation(size, src_mtime, dst_size, dst_mtime)
                        {
                            acc.8.add_assign(breakdown);
                        }
                    }
                    let relation_change = if dst_exists {
                        regular_file_relation_change(
                            size,
                            src_mtime,
                            !dst_is_symlink && dst_size.is_some(),
                            dst_size,
                            dst_mtime,
                        )
                    } else {
                        Some(ChangeKind::NewFile)
                    };
                    let planned_change = if sync_mode {
                        relation_change
                    } else {
                        regular_file_collision_change(
                            merge_collision_policy,
                            size,
                            src_mtime,
                            dst_exists,
                            dst_size,
                            dst_mtime,
                        )
                    };
                    (planned_change, relation_change)
                };
                if let Some(kind) = relation_change {
                    if !is_symlink {
                        match kind {
                            ChangeKind::NewFile => acc.0 += 1,
                            _ => acc.1 += 1,
                        }
                    }
                    let display_rel = map_display_rel(include_root, &src_base_display, rel);
                    insert_preview_change(&mut acc.3, display_rel, kind, bounded_preview_depth);
                    add_parent_dir_chain(rel, include_root, &mut acc.6);
                }
                if planned_change.is_some() {
                    acc.7 += 1;
                    if !is_symlink {
                        acc.2 += size;
                    }
                    if build_manifest {
                        acc.4.push(ManifestFileEntry {
                            rel: entry.rel,
                            source_path: entry.source_path,
                            relative_path: Some(entry.relative_path),
                            size,
                            dev: entry.dev,
                            ino: entry.ino,
                            nlink: entry.nlink,
                            is_symlink,
                            mtime: entry.mtime,
                        });
                    }
                } else if build_manifest && retain_identical_manifest {
                    acc.5.push(ManifestFileEntry {
                        rel: entry.rel,
                        source_path: entry.source_path,
                        relative_path: Some(entry.relative_path),
                        size,
                        dev: entry.dev,
                        ino: entry.ino,
                        nlink: entry.nlink,
                        is_symlink,
                        mtime: entry.mtime,
                    });
                }
                acc
            },
        )
        .reduce(
            || {
                (
                    0,
                    0,
                    0,
                    FxHashMap::default(),
                    Vec::new(),
                    Vec::new(),
                    FxHashSet::default(),
                    0,
                    FileRelationBreakdown::default(),
                )
            },
            |mut a, b| {
                a.0 += b.0;
                a.1 += b.1;
                a.2 += b.2;
                for (rel, kind) in b.3 {
                    insert_preview_change(&mut a.3, rel, kind, None);
                }
                a.4.extend(b.4);
                a.5.extend(b.5);
                a.6.extend(b.6);
                a.7 += b.7;
                a.8.add_assign(b.8);
                a
            },
        );

    out.add_files += add_files;
    out.mod_files += mod_files;
    out.planned_bytes += planned_bytes;

    if destination_missing {
        out.uncollided_files = 0;
    } else if let Some(idx) = destination_index.as_ref() {
        let dest_total_files = idx
            .entries
            .values()
            .filter(|entry| entry.kind == DestinationKind::Regular)
            .count() as u64;
        let source_regular_total = out.total_regular_files.unwrap_or(0);
        let overlap_files = source_regular_total.saturating_sub(add_files);
        let uncollided_by_overlap = dest_total_files.saturating_sub(overlap_files);
        out.uncollided_files = uncollided_by_overlap;
    } else {
        out.scan_complete = false;
        out.uncollided_files = 0;
    }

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
    if destination_missing {
        out.uncollided_dirs = 0;
    } else if let Some(idx) = destination_index.as_ref() {
        let dest_total_dirs = idx
            .entries
            .values()
            .filter(|entry| entry.kind == DestinationKind::Directory)
            .count() as u64;
        let uncollided_dirs_by_scan = idx
            .entries
            .iter()
            .filter(|(rel, entry)| {
                entry.kind == DestinationKind::Directory && !source_rel_dirs.contains(rel.as_str())
            })
            .count() as u64;
        let source_dir_total_no_root = source_dir_count as u64;
        let source_dirs_not_new =
            source_dir_total_no_root.saturating_sub(missing_dir_prefixes.len() as u64);
        let uncollided_dirs_by_overlap = dest_total_dirs.saturating_sub(source_dirs_not_new);
        out.uncollided_dirs = uncollided_dirs_by_scan.max(uncollided_dirs_by_overlap);
    } else {
        out.scan_complete = false;
        out.uncollided_dirs = 0;
    }

    let mut sync_delete_files = Vec::new();
    let mut sync_delete_dirs = Vec::new();
    if sync_mode {
        if let Some(idx) = destination_index.as_ref() {
            for (rel, entry) in &idx.entries {
                if entry.kind == DestinationKind::Regular
                    && !source_rel_files.contains(rel.as_str())
                    && !source_rel_dirs.contains(rel.as_str())
                {
                    let entry_display = display_rel_path(&entry.relative_path);
                    sync_delete_files.push(ManifestDeleteEntry {
                        rel: Arc::from(entry_display.as_str()),
                        relative_path: entry.relative_path.clone(),
                        size: entry.size,
                        dev: entry.dev,
                        ino: entry.ino,
                        mtime: entry.mtime,
                        is_symlink: false,
                        link_target: entry.link_target.clone(),
                    });
                    let display_rel =
                        map_display_rel(include_root, &src_base_display, &entry_display);
                    insert_preview_change(
                        &mut directory_preview_changes,
                        display_rel,
                        ChangeKind::RemovedFile,
                        bounded_preview_depth,
                    );
                }
            }
            for (rel, entry) in &idx.entries {
                if entry.kind == DestinationKind::Symlink
                    && !source_rel_files.contains(rel.as_str())
                    && !source_rel_dirs.contains(rel.as_str())
                {
                    let entry_display = display_rel_path(&entry.relative_path);
                    sync_delete_files.push(ManifestDeleteEntry {
                        rel: Arc::from(entry_display.as_str()),
                        relative_path: entry.relative_path.clone(),
                        size: 0,
                        dev: entry.dev,
                        ino: entry.ino,
                        mtime: None,
                        is_symlink: true,
                        link_target: entry.link_target.clone(),
                    });
                    let display_rel =
                        map_display_rel(include_root, &src_base_display, &entry_display);
                    insert_preview_change(
                        &mut directory_preview_changes,
                        display_rel,
                        ChangeKind::RemovedFile,
                        bounded_preview_depth,
                    );
                }
            }
            for (rel, entry) in &idx.entries {
                if entry.kind == DestinationKind::Directory
                    && !source_rel_dirs.contains(rel.as_str())
                    && !source_rel_files.contains(rel.as_str())
                {
                    let entry_display = display_rel_path(&entry.relative_path);
                    sync_delete_dirs.push(ManifestDeleteDirEntry {
                        rel: entry_display.clone(),
                        relative_path: entry.relative_path.clone(),
                        dev: entry.dev,
                        ino: entry.ino,
                    });
                    let display_rel = format!(
                        "{}/",
                        map_display_rel(include_root, &src_base_display, &entry_display)
                            .trim_end_matches('/')
                    );
                    insert_preview_change(
                        &mut directory_preview_changes,
                        display_rel,
                        ChangeKind::RemovedDir,
                        bounded_preview_depth,
                    );
                }
            }
        }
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
        let manifest_dirs = dirs.into_iter().map(|entry| entry.identity_rel).collect();
        manifest_copy_files.sort_by(|a, b| a.rel.cmp(&b.rel));
        if retain_identical_manifest {
            manifest_identical_files.sort_by(|a, b| a.rel.cmp(&b.rel));
        }
        dir_times.sort_by_cached_key(|entry| {
            (
                std::cmp::Reverse(entry.rel.bytes().filter(|byte| *byte == b'/').count()),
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

pub(crate) fn pre_scan_file(
    src_mnt: &Path,
    dst_path: &Path,
    dst_obj_kind: DstObjKind,
    build_source_display_paths: bool,
    collect_file_relation_breakdown: bool,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    count_uncollided: bool,
) -> PreScan {
    let mut out = PreScan::default();
    let src_lmd = match fs::symlink_metadata(src_mnt) {
        Ok(m) => m,
        Err(_) => {
            out.scan_complete = false;
            return out;
        }
    };
    let src_is_symlink = src_lmd.file_type().is_symlink();
    let src_meta = if src_is_symlink {
        None
    } else {
        match fs::metadata(src_mnt) {
            Ok(m) => Some(m),
            Err(_) => {
                out.scan_complete = false;
                return out;
            }
        }
    };
    let size = src_meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let src_mtime = src_meta.as_ref().and_then(|m| m.modified().ok());
    out.total_regular_files = Some(if src_is_symlink { 0 } else { 1 });
    out.total_regular_bytes = Some(size);
    out.total_dirs = Some(0);

    let Some(src_name) = src_mnt.file_name() else {
        out.scan_complete = false;
        return out;
    };
    let src_name_display = display_rel_path(Path::new(src_name));

    let (dst_file, display_rel) = match dst_obj_kind {
        DstObjKind::Dir | DstObjKind::DirExisting => {
            (dst_path.join(src_name), src_name_display.clone())
        }
        _ => {
            let n = dst_path
                .file_name()
                .map(|name| display_rel_path(Path::new(name)))
                .unwrap_or(src_name_display.clone());
            (dst_path.to_path_buf(), n)
        }
    };

    let destination_root = match dst_obj_kind {
        DstObjKind::Dir | DstObjKind::DirExisting => Some(dst_path.to_path_buf()),
        _ => dst_file.parent().map(|p| {
            if p.as_os_str().is_empty() {
                PathBuf::from(".")
            } else {
                p.to_path_buf()
            }
        }),
    };
    if let Some(root) = destination_root.filter(|_| count_uncollided) {
        if root.is_dir() {
            let mut names = FxHashSet::default();
            if let Some(name) = dst_file.strip_prefix(&root).ok().and_then(Path::file_name) {
                names.insert(name.to_os_string());
            }
            // For file-to-file moves within the same destination directory (rename case),
            // exclude the source filename from uncollided totals. It is part of the move
            // operation and should not be treated as unrelated destination-only content.
            let src_parent = src_mnt.parent().unwrap_or_else(|| Path::new("."));
            if realpath_allow_missing(src_parent) == realpath_allow_missing(&root) {
                names.insert(src_name.to_os_string());
            }
            out.uncollided_files = destination_uncollided_files(&root, &names);
        }
    }

    if build_source_display_paths && !display_rel.is_empty() {
        out.source_display_paths
            .insert(display_rel.trim_end_matches('/').to_string());
    }

    let (planned_change, relation_change) = if src_is_symlink {
        let change = match fs::symlink_metadata(&dst_file) {
            Ok(dm) if dm.file_type().is_symlink() && symlink_targets_equal(src_mnt, &dst_file) => {
                None
            }
            Ok(_) => Some(ChangeKind::ModFile),
            Err(_) => Some(ChangeKind::NewFile),
        };
        (change, change)
    } else {
        let dst_lmd = fs::symlink_metadata(&dst_file).ok();
        let dst_is_symlink = dst_lmd
            .as_ref()
            .map(|md| md.file_type().is_symlink())
            .unwrap_or(false);
        let dst_exists = dst_lmd.is_some();
        let dst_meta = if replace_dest_symlink && dst_is_symlink {
            None
        } else {
            fs::metadata(&dst_file).ok()
        };
        let dst_size = dst_meta.as_ref().map(|m| m.len());
        let dst_mtime = dst_meta.as_ref().and_then(|m| m.modified().ok());
        if collect_file_relation_breakdown && dst_meta.is_some() && !dst_is_symlink {
            if let Some(breakdown) = classify_file_relation(size, src_mtime, dst_size, dst_mtime) {
                out.file_relation_breakdown = breakdown;
            }
        }
        let relation_change = if dst_exists {
            regular_file_relation_change(
                size,
                src_mtime,
                !dst_is_symlink && dst_meta.is_some(),
                dst_size,
                dst_mtime,
            )
        } else {
            Some(ChangeKind::NewFile)
        };
        let planned_change = regular_file_collision_change(
            merge_collision_policy,
            size,
            src_mtime,
            dst_exists,
            dst_size,
            dst_mtime,
        );
        (planned_change, relation_change)
    };

    if planned_change.is_some() {
        out.has_planned_changes = true;
        out.planned_bytes = if src_is_symlink { 0 } else { size };
    }
    if let Some(ch) = relation_change {
        out.has_itemized_changes = true;
        match ch {
            ChangeKind::NewFile => {
                if !src_is_symlink {
                    out.add_files = 1;
                }
            }
            _ => {
                if !src_is_symlink {
                    out.mod_files = 1;
                }
            }
        }
        out.change_preview.push(ChangeItem {
            kind: ch,
            rel: display_rel,
        });
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{DstObjKind, MergeCollisionPolicy};
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::fs::PermissionsExt;
    use tempfile::tempdir;

    #[test]
    fn serial_and_parallel_manifests_preserve_times_exclusions_and_links() {
        let td = tempdir().unwrap();
        let root = td.path();
        for i in 0..16 {
            let dir = root.join(format!("dir{i}"));
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("file"), b"data").unwrap();
        }
        fs::hard_link(root.join("dir0/file"), root.join("alias")).unwrap();
        std::os::unix::fs::symlink("dir1", root.join("link")).unwrap();
        let stamp = FileTime::from_unix_time(1_000_000, 0);
        let run = |parallel| {
            filetime::set_file_atime(&root.join("dir0"), stamp).unwrap();
            let (dirs, files, times, complete) =
                scan_source_entries(root, Some("dir1"), parallel, true);
            assert!(complete);
            assert_eq!(dirs.len(), 15);
            assert_eq!(times.len(), 16);
            assert_eq!(times.iter().find(|t| t.rel == "dir0").unwrap().atime, stamp);
            assert_eq!(files.len(), 17);
            assert!(files.iter().any(|f| f.is_symlink && &*f.rel == "link"));
            assert_eq!(files.iter().filter(|f| f.nlink == 2).count(), 2);
            let mut facts: Vec<_> = files
                .into_iter()
                .map(|f| (f.relative_path, f.dev, f.ino, f.size, f.mtime))
                .collect();
            facts.sort();
            facts
        };
        assert_eq!(run(false), run(true));
    }

    #[test]
    fn destination_index_does_not_alias_percent_escapes_and_non_utf8_names() {
        let td = tempdir().expect("tempdir");
        let literal_percent = td.path().join("%FF");
        let invalid_byte = td.path().join(std::ffi::OsString::from_vec(vec![0xff]));
        fs::write(&literal_percent, b"literal").expect("write literal percent file");
        fs::write(&invalid_byte, b"invalid").expect("write non-UTF-8 file");

        let index = build_destination_index(td.path());

        assert!(index.complete);
        assert_eq!(index.entries.len(), 2);
        assert_eq!(
            index.entries.get("%25FF").map(|entry| &entry.relative_path),
            Some(&PathBuf::from("%FF"))
        );
        assert_eq!(
            index.entries.get("%FF").map(|entry| &entry.relative_path),
            Some(&PathBuf::from(std::ffi::OsString::from_vec(vec![0xff])))
        );
    }

    #[test]
    fn parallel_source_scan_marks_unreadable_subtrees_incomplete_when_permissions_apply() {
        let td = tempdir().expect("tempdir");
        let blocked = td.path().join("blocked");
        fs::create_dir(&blocked).expect("blocked directory");
        fs::write(blocked.join("hidden"), b"payload").expect("hidden file");
        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o0)).expect("remove permissions");

        if fs::read_dir(&blocked).is_ok() {
            fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700))
                .expect("restore permissions");
            return;
        }

        let (_, _, _, complete) = scan_source_entries(td.path(), None, true, false);
        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700))
            .expect("restore permissions");
        assert!(!complete);
    }

    #[test]
    fn pre_scan_file_counts_uncollided_siblings_for_file_target() {
        let td = tempdir().expect("tempdir");
        let src = td.path().join("src").join("auth.json");
        let dst_dir = td.path().join("dst").join("accounts");
        let dst_file = dst_dir.join("personal2.json");
        fs::create_dir_all(src.parent().expect("src parent")).expect("mkdir src");
        fs::create_dir_all(&dst_dir).expect("mkdir dst");
        fs::write(&src, b"token\n").expect("write src");
        fs::write(dst_dir.join("other.json"), b"other\n").expect("write sibling");

        let mut src_rel_files = FxHashSet::default();
        src_rel_files.insert(OsString::from("personal2.json"));
        let uncollided = destination_uncollided_files(&dst_dir, &src_rel_files);
        assert_eq!(uncollided, 1);

        let ps = pre_scan_file(
            &src,
            &dst_file,
            DstObjKind::File,
            false,
            false,
            false,
            MergeCollisionPolicy::default(),
            true,
        );
        assert_eq!(ps.uncollided_files, 1);
    }
}
