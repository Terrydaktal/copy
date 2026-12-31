use super::*;

pub(crate) fn pre_scan_file(
    devices: &fsx::storage::Devices,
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
            let extra = destination_uncollided_files(devices, &root, &names);
            out.uncollided_files = extra.files;
            out.uncollided_incomplete = extra.incomplete;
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
        let comparable = crate::plan::comparison_mtime(
            || src_mnt.to_owned(),
            &dst_file,
            size,
            src_mtime,
            dst_size,
            dst_mtime,
        );
        if collect_file_relation_breakdown && dst_meta.is_some() && !dst_is_symlink {
            if let Some(breakdown) = classify_file_relation(size, src_mtime, dst_size, comparable) {
                out.file_relation_breakdown = breakdown;
            }
        }
        let relation_change = if dst_exists {
            regular_file_relation_change(
                size,
                src_mtime,
                !dst_is_symlink && dst_meta.is_some(),
                dst_size,
                comparable,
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
            if merge_collision_policy.predicates.newer {
                dst_mtime
            } else {
                comparable
            },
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
