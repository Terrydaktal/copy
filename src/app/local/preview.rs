//! Build one transfer plan for both the preview and execution.
use super::*;
pub(super) struct Plan {
    pub(super) planned_bytes: u64,
    pub(super) transfer_manifest: Option<TransferManifest>,
    pub(super) has_itemized_changes: bool,
    pub(super) has_planned_changes: bool,
    pub(super) overwrite_requires_action: bool,
    pub(super) sync_delete_requires_action: bool,
    pub(super) move_cleanup_only: bool,
    pub(super) likely_cleanup_bytes: u64,
    pub(super) media: crate::domain::MediaKind,
    pub(super) backend: TransferBackend,
    pub(super) original_source: Option<fs::Metadata>,
}

pub(super) fn prepare(
    request: LocalTransferRequest<'_>,
    target: &Target,
    devices: &fsx::storage::Devices,
) -> ControlFlow<i32, Plan> {
    let LocalTransferRequest {
        args,
        requested_mode,
        preview_only,
        ..
    } = request;
    let is_move = requested_mode == TransferMode::Move;
    let use_sudo = args.sudo;

    let mode_backup = target.planned_backup_path.is_some();
    let contents_mode_active = target.effective_contents_mode_requested;

    println!(
        "{}",
        [
            fmt_mode_word("Copy", !is_move),
            fmt_mode_word("Move", is_move),
            fmt_mode_word("Sync", args.sync_mode),
            fmt_mode_word("Backup", mode_backup),
            "|".to_string(),
            fmt_mode_word("Merge", target.mode_merge),
            fmt_mode_word("Overwrite", target.mode_overwrite),
            fmt_mode_word("Contents", contents_mode_active),
            fmt_mode_word("File", target.src_obj_kind == SrcObjKind::File),
        ]
        .join(" ")
    );
    println!();

    let source_media = dev_media_kind(devices, &target.src_mnt);
    let destination_media = dev_media_kind(devices, &target.dst_mnt);
    let media = transfer_media_kind(source_media, destination_media);
    let backend = if use_sudo {
        TransferBackend::Rsync
    } else {
        TransferBackend::Rust
    };
    let original_source = fs::symlink_metadata(&target.src_mnt).ok();
    let build_transfer_manifest = !preview_only
        && target.src_obj_kind == SrcObjKind::Dir
        && (matches!(backend, TransferBackend::Rust) || is_move);

    let prescan = if target.source_already_in_destination {
        PreScan::default()
    } else {
        match target.src_obj_kind {
            SrcObjKind::Dir => pre_scan_directory(
                devices,
                &target.src_mnt,
                &target.dst_mnt,
                crate::plan::DirectoryOptions {
                    staged_replacement: target.overwrite_target_path.is_some(),
                    include_root: target.include_source_root,
                    build_manifest: build_transfer_manifest,
                    retain_identical_manifest: is_move,
                    build_source_display_paths: args.showall,
                    collect_file_relation_breakdown: preview_only,
                    sync_mode: args.sync_mode,
                    replace_dest_symlink: args.replace_dest_symlink,
                    merge_collision_policy: args.merge_collision_policy,
                    exclude_rel: target.descendant_target_exclude_rel.as_deref(),
                    bounded_preview_depth: args.tree_depth,
                    preview_lite: args.preview_lite,
                },
            ),
            SrcObjKind::File => pre_scan_file(
                devices,
                &target.src_mnt,
                &target.dst_mnt,
                target.dst_obj_kind,
                args.showall,
                preview_only,
                args.replace_dest_symlink,
                args.merge_collision_policy,
                true,
            ),
        }
    };

    let planned_bytes = prescan.planned_bytes;
    let planned_bytes_exact = prescan.planned_bytes_exact;
    let total_regular_files = prescan.total_regular_files;
    let total_regular_bytes = prescan.total_regular_bytes;
    let total_dirs = prescan.total_dirs;
    let add_files = prescan.add_files;
    let mod_files = prescan.mod_files;
    let uncollided_files = prescan.uncollided_files;
    let add_dirs = prescan.add_dirs;
    let mod_dirs = prescan.mod_dirs;
    let uncollided_dirs = prescan.uncollided_dirs;
    let transfer_manifest = prescan.transfer_manifest;
    let mut display_change_preview = prescan.change_preview;
    let mut source_display_paths: HashSet<String> = if args.showall {
        prescan.source_display_paths.into_iter().collect()
    } else {
        HashSet::new()
    };
    let has_itemized_changes = prescan.has_itemized_changes;
    let has_planned_changes = prescan.has_planned_changes;

    let (manifest_cleanup_files, manifest_cleanup_bytes) = if is_move {
        if let Some(m) = transfer_manifest.as_ref() {
            let mut seen: HashSet<&str> = HashSet::new();
            let mut files: u64 = 0;
            let mut bytes: u64 = 0;
            for e in m.identical_files.iter().chain(m.copy_files.iter()) {
                if e.rel.is_empty() || !seen.insert(e.rel.as_ref()) {
                    continue;
                }
                files += 1;
                bytes = bytes.saturating_add(e.size);
            }
            (files, bytes)
        } else {
            (0, 0)
        }
    } else {
        (0, 0)
    };

    let dst_preview_root = if matches!(
        target.dst_obj_kind,
        DstObjKind::Dir | DstObjKind::DirExisting | DstObjKind::DirNew
    ) {
        directory_display_path(&target.dst_mnt)
    } else {
        directory_display_path(target.dst_mnt.parent().unwrap_or_else(|| Path::new("/")))
    };

    let mut simple_rename_src: Option<String> = None;
    let mut simple_rename_dst: Option<String> = None;
    let mut simple_rename_parent: Option<PathBuf> = None;
    let mut rename_target_only: Option<String> = None;
    let mut rename_target_is_dir = false;

    if target.src_obj_kind == SrcObjKind::Dir && target.rename_dir_to_new_path {
        let src_base_os = target.src_mnt.file_name().unwrap_or_default();
        let dst_base_os = target.dst_mnt.file_name().unwrap_or_default();
        let src_base = display_file_name(src_base_os);
        let dst_base = display_file_name(dst_base_os);
        let src_parent = target
            .src_mnt
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("/"));
        let dst_parent = target
            .dst_mnt
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("/"));
        if src_parent == dst_parent
            && !src_base.is_empty()
            && !dst_base.is_empty()
            && src_base_os != dst_base_os
        {
            simple_rename_src = Some(src_base);
            simple_rename_dst = Some(dst_base);
            simple_rename_parent = Some(src_parent);
        } else if !src_base.is_empty() && !dst_base.is_empty() {
            rename_target_only = Some(dst_base);
            rename_target_is_dir = true;
        }
    } else if target.src_obj_kind == SrcObjKind::File && target.dst_obj_kind == DstObjKind::File {
        let src_base_os = target.src_mnt.file_name().unwrap_or_default();
        let dst_base_os = target.dst_mnt.file_name().unwrap_or_default();
        let src_base = display_file_name(src_base_os);
        let dst_base = display_file_name(dst_base_os);
        let src_parent = target
            .src_mnt
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("/"));
        let dst_parent = target
            .dst_mnt
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("/"));
        if src_parent == dst_parent
            && !src_base.is_empty()
            && !dst_base.is_empty()
            && src_base_os != dst_base_os
        {
            simple_rename_src = Some(src_base);
            simple_rename_dst = Some(dst_base);
            simple_rename_parent = Some(src_parent);
        } else if !src_base.is_empty()
            && !dst_base.is_empty()
            && (src_parent != dst_parent || src_base_os != dst_base_os)
        {
            rename_target_only = Some(dst_base);
        }
    }

    let preview_inside_target_dir = rename_target_only.is_some()
        && rename_target_is_dir
        && target.overwrite_target_path.is_some();

    let mut preview_root = if let Some(parent) = &simple_rename_parent {
        directory_display_path(parent)
    } else if rename_target_only.is_some() && !preview_inside_target_dir && !rename_target_is_dir {
        let rename_parent = if rename_target_is_dir {
            target.dst_mnt.parent().unwrap_or_else(|| Path::new("/"))
        } else {
            target.dst_mnt.parent().unwrap_or_else(|| Path::new("/"))
        };
        directory_display_path(rename_parent)
    } else {
        dst_preview_root.clone()
    };

    if simple_rename_parent.is_some()
        && target.src_obj_kind == SrcObjKind::Dir
        && simple_rename_dst.is_some()
    {
        let dst_name = simple_rename_dst.clone().unwrap_or_default();
        if args.showall {
            source_display_paths = remap_path_set_under_prefix(&source_display_paths, &dst_name);
        }
        if !display_change_preview.is_empty() {
            let mut remapped = Vec::new();
            for ch in display_change_preview {
                let item = ch.rel.trim_start_matches("./").to_string();
                let rel = remap_item_under_prefix(&item, &dst_name);
                remapped.push(ChangeItem { kind: ch.kind, rel });
            }
            display_change_preview = remapped;
        }
    }

    if let Some(pb) = &target.planned_backup_path {
        if target.overwrite_target_path.is_none() {
            let backup_parent = pb.parent().unwrap_or_else(|| Path::new("/"));
            let current_root = preview_root.clone();
            if realpath_allow_missing(backup_parent) != realpath_allow_missing(&current_root) {
                let current_root_name = current_root
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
                    .unwrap_or_default();
                if args.showall && !current_root_name.is_empty() {
                    source_display_paths =
                        remap_path_set_under_prefix(&source_display_paths, &current_root_name);
                    if !display_change_preview.is_empty() {
                        let mut remapped = Vec::new();
                        for ch in display_change_preview {
                            let item = ch.rel.trim_start_matches("./").to_string();
                            let rel = remap_item_under_prefix(&item, &current_root_name);
                            remapped.push(ChangeItem { kind: ch.kind, rel });
                        }
                        display_change_preview = remapped;
                    }
                }
                preview_root = directory_display_path(backup_parent);
            }
        }
    }

    if is_move && target.merge_child_into_parent && target.src_obj_kind == SrcObjKind::Dir {
        let preview_root_real = realpath_allow_missing(&preview_root);
        let src_real = realpath_allow_missing(&target.src_mnt);
        if let Ok(removed_rel) = src_real.strip_prefix(&preview_root_real) {
            let rel = normalize_rel(removed_rel);
            if !rel.is_empty() && rel != "." && rel != ".." && !rel.starts_with("../") {
                display_change_preview.push(ChangeItem {
                    kind: ChangeKind::RemovedDir,
                    rel: format!("{}/", rel.trim_end_matches('/')),
                });
            }
        }
    }

    let preview_root_trimmed = preview_root.as_path();
    let highlight_new_preview_leaf = target.src_obj_kind == SrcObjKind::Dir
        && matches!(target.dst_obj_kind, DstObjKind::DirNew)
        && !preview_root_trimmed.exists();
    let overwrite_requires_action = target
        .overwrite_target_path
        .as_ref()
        .map(|p| p.exists())
        .unwrap_or(false);
    let has_move_cleanup_work = is_move
        && !target.source_already_in_destination
        && (manifest_cleanup_files > 0 || manifest_cleanup_bytes > 0);
    let sync_delete_requires_action =
        args.sync_mode && (uncollided_files > 0 || uncollided_dirs > 0);
    let emphasize_preview_root = has_itemized_changes
        || has_planned_changes
        || planned_bytes > 0
        || overwrite_requires_action
        || sync_delete_requires_action
        || has_move_cleanup_work;
    print_preview_root_line(
        &preview_root,
        highlight_new_preview_leaf,
        emphasize_preview_root,
    );

    let mut extra_added: HashSet<String> = HashSet::new();
    let extra_modified: HashSet<String> = HashSet::new();
    let mut extra_replaced: HashSet<String> = HashSet::new();
    let mut extra_removed: HashSet<String> = HashSet::new();

    if let Some(pb) = &target.planned_backup_path {
        if target.overwrite_target_path.is_none() {
            if let Some(n) = pb.file_name().map(|s| s.to_string_lossy().to_string()) {
                extra_added.insert(n);
            }
        }
    }
    if let Some(otp) = &target.overwrite_target_path {
        if !preview_inside_target_dir {
            if let Some(n) = otp.file_name().map(|s| s.to_string_lossy().to_string()) {
                extra_replaced.insert(n);
            }
        }
    }
    if let Some(rt) = &rename_target_only {
        if !preview_inside_target_dir && !rename_target_is_dir {
            // An existing target is not necessarily modified.  The relation
            // preview already classifies it from type/size/mtime, so forcing
            // `modified` here made metadata-identical file targets render
            // yellow while the counts correctly reported them as identical.
            if !target.existing_same_name_target {
                extra_added.insert(rt.trim_end_matches('/').to_string());
            }
        }
    }
    if let Some(sd) = &simple_rename_dst {
        // As above, leave existing targets to the relation-based preview.
        if !target.existing_same_name_target {
            extra_added.insert(sd.trim_end_matches('/').to_string());
        }
    }
    if is_move {
        if let Some(ss) = &simple_rename_src {
            extra_removed.insert(ss.trim_end_matches('/').to_string());
        }
    }

    let preview_root_path = preview_root.as_path();
    {
        const BODY_MAX_LINES: usize = 25;
        let max_depth = args.tree_depth.unwrap_or(1);
        let trunc = args.tree_trunc.max(1);
        let preview_tree = build_change_tree(&display_change_preview);
        let mut dir_cache = PreviewCache::for_depth_retries(max_depth > 1);

        let mut best_render: Option<String> = None;
        for try_depth in 1..=max_depth {
            if let Some(rendered) = render_showall_tree_to_string_with_cache(
                preview_root_path,
                &preview_tree,
                &source_display_paths,
                args.showall,
                &extra_added,
                &extra_modified,
                &extra_replaced,
                &extra_removed,
                try_depth,
                trunc,
                Some(BODY_MAX_LINES),
                &mut dir_cache,
            ) {
                best_render = Some(rendered);
            } else {
                break;
            }
        }

        if let Some(rendered) = best_render {
            print!("{rendered}");
            println!();
        } else {
            let source_top_entries = collect_source_top_entries(
                &target.src_mnt,
                target.src_obj_kind,
                target.src_obj_kind == SrcObjKind::File || target.include_source_root,
                simple_rename_dst.as_deref(),
                rename_target_only.as_deref(),
                rename_target_is_dir,
            );
            print_changed_top_preview_with_cache(
                preview_root_path,
                &display_change_preview,
                &source_top_entries,
                args.showall,
                &extra_added,
                &extra_modified,
                &extra_replaced,
                &extra_removed,
                trunc,
                Some(&mut dir_cache),
            );
        }
    }

    let move_cleanup_only = is_move
        && !target.source_already_in_destination
        && target.existing_same_name_target
        && planned_bytes == 0
        && !has_planned_changes
        && !overwrite_requires_action;

    let likely_cleanup_files = if is_move && !target.source_already_in_destination {
        if manifest_cleanup_files > 0 {
            manifest_cleanup_files
        } else {
            total_regular_files.unwrap_or(0)
        }
    } else {
        0
    };
    let likely_cleanup_bytes = if is_move && !target.source_already_in_destination {
        if manifest_cleanup_bytes > 0 {
            manifest_cleanup_bytes
        } else {
            total_regular_bytes.unwrap_or(0)
        }
    } else {
        0
    };
    let likely_cleanup_dirs = if is_move && !target.source_already_in_destination {
        total_dirs.unwrap_or(0)
    } else {
        0
    };

    let overwrite_target_counts = if !args.sync_mode {
        target
            .overwrite_target_path
            .as_ref()
            .map(|path| count_tree_any(devices, path, true))
    } else {
        None
    };
    let file_row = total_regular_files.map(|total_regular| {
        let identical_files = total_regular.saturating_sub(add_files + mod_files);
        let deleted_src_files = if is_move && !target.source_already_in_destination {
            if likely_cleanup_files > 0 {
                likely_cleanup_files
            } else {
                total_regular
            }
        } else {
            0
        };
        let deleted_dest_files = if args.sync_mode {
            uncollided_files
        } else {
            overwrite_target_counts
                .map(|counts| counts.files)
                .unwrap_or(0)
        };
        (
            add_files,
            mod_files,
            identical_files,
            uncollided_files,
            deleted_src_files,
            deleted_dest_files,
        )
    });
    let dir_row = total_dirs.map(|total_source_dirs| {
        let identical_dirs = total_source_dirs.saturating_sub(add_dirs + mod_dirs);
        let deleted_src_dirs = if is_move && !target.source_already_in_destination {
            likely_cleanup_dirs
        } else {
            0
        };
        let deleted_dest_dirs = if args.sync_mode {
            uncollided_dirs
        } else {
            overwrite_target_counts
                .map(|counts| counts.dirs)
                .unwrap_or(0)
        };
        (
            add_dirs,
            mod_dirs,
            identical_dirs,
            uncollided_dirs,
            deleted_src_dirs,
            deleted_dest_dirs,
        )
    });
    if preview_only {
        if file_row.is_some() || dir_row.is_some() {
            print_preview_counts_table(file_row, dir_row, prescan.file_relation_breakdown);
        }
    } else if file_row.is_some() || dir_row.is_some() {
        print_counts_table(file_row, dir_row);
    }

    println!();
    if planned_bytes_exact {
        println!(
            "Planned transfer bytes: {} ({})",
            format_number(planned_bytes),
            format_bytes_binary(planned_bytes, 2)
        );
    } else {
        println!(
            "Planned transfer bytes: {} ({}) [preview-lite: exact byte scan skipped]",
            format_number(planned_bytes),
            format_bytes_binary(planned_bytes, 2)
        );
    }
    println!();

    if prescan.uncollided_incomplete {
        crate::output::warn_uncollided_incomplete(requested_mode);
    }
    if !prescan.scan_complete || overwrite_target_counts.is_some_and(|count| count.incomplete) {
        log(
            requested_mode,
            "Transfer plan is incomplete because one or more paths could not be scanned; refusing to execute or delete anything.",
            LogLevel::Error,
        );
        return Break(1);
    }

    if preview_only {
        return Break(i32::from(prescan.uncollided_incomplete));
    }

    Continue(Plan {
        planned_bytes,
        transfer_manifest,
        has_itemized_changes,
        has_planned_changes,
        overwrite_requires_action,
        sync_delete_requires_action,
        move_cleanup_only,
        likely_cleanup_bytes,
        media,
        backend,
        original_source,
    })
}
