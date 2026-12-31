use super::*;

#[derive(Default, Clone, Copy)]
pub(crate) struct TreeCounts {
    pub(crate) incomplete: bool,
    pub(crate) files: u64,
    pub(crate) dirs: u64,
}

pub(crate) fn count_tree_any(
    devices: &fsx::storage::Devices,
    path: &Path,
    include_root_dir: bool,
) -> TreeCounts {
    let root_snapshot = match fsx::metadata::metadata_snapshot_for(path) {
        Ok(snapshot) => snapshot,
        Err(_) => {
            return TreeCounts {
                incomplete: true,
                ..Default::default()
            }
        }
    };
    if root_snapshot.kind == fsx::EntryKind::File {
        return TreeCounts {
            files: 1,
            dirs: 0,
            incomplete: false,
        };
    }
    if root_snapshot.kind != fsx::EntryKind::Directory {
        return TreeCounts::default();
    }
    let mut counts = count_files_under(devices, path, None);
    counts.dirs = counts.dirs.saturating_add(u64::from(include_root_dir));
    counts
}

fn count_files_under(
    devices: &fsx::storage::Devices,
    root: &Path,
    excluded: Option<&FxHashSet<OsString>>,
) -> TreeCounts {
    use fsx::{
        hierarchy::PathRequests,
        scan::forest::{measure, Measure},
    };
    let requests = PathRequests::new([root.to_owned()]);
    let totals = measure(
        &requests,
        Measure::RegularCounts,
        |path| devices.workers(fsx::storage::Workload::Metadata, path),
        |dir, name| dir != root || !excluded.is_some_and(|names| names.contains(name)),
    );
    let measured = &totals[0];
    TreeCounts {
        files: measured.total.files,
        dirs: measured.total.dirs.saturating_sub(1),
        incomplete: !measured.complete(),
    }
}

/// Only direct children can collide with single-file source basenames. Nested
/// files (even with the same name) still contribute to the recursive count.
pub(crate) fn destination_uncollided_files(
    devices: &fsx::storage::Devices,
    destination_root: &Path,
    source_names: &FxHashSet<OsString>,
) -> TreeCounts {
    count_files_under(devices, destination_root, Some(source_names))
}

pub(crate) fn pre_scan_new_tree_lite(
    devices: &fsx::storage::Devices,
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

    let threads = devices.workers(fsx::storage::Workload::Search { default: 8 }, src_root);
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
