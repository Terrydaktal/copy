//! Resolve user syntax and collisions once, before planning or confirmation.
use super::*;
pub(super) struct Target {
    pub(super) src_mnt: PathBuf,
    pub(super) src_obj_kind: SrcObjKind,
    pub(super) dst_mnt: PathBuf,
    pub(super) dst_obj_kind: DstObjKind,
    pub(super) descendant_target_exclude_rel: Option<String>,
    pub(super) effective_contents_mode_requested: bool,
    pub(super) effective_source_contents_mode: bool,
    pub(super) rename_dir_to_new_path: bool,
    pub(super) merge_child_into_parent: bool,
    pub(super) source_already_in_destination: bool,
    pub(super) overwrite_parent_from_child: bool,
    pub(super) overwrite_rename_dir_target: bool,
    pub(super) overwrite_replace_file_target: bool,
    pub(super) target_conflict_path: Option<PathBuf>,
    pub(super) existing_same_name_target: bool,
    pub(super) original_target: Option<io::Result<fs::Metadata>>,
    pub(super) overwrite_target_path: Option<PathBuf>,
    pub(super) overwrite_target_kind: Option<&'static str>,
    pub(super) include_source_root: bool,
    pub(super) src_transfer_arg: OsString,
    pub(super) dst_transfer_arg: OsString,
    pub(super) mode_overwrite: bool,
    pub(super) mode_merge: bool,
    pub(super) backup_source_path: Option<PathBuf>,
    pub(super) backup_source_kind: Option<&'static str>,
    pub(super) planned_backup_path: Option<PathBuf>,
}

pub(super) fn resolve(request: LocalTransferRequest<'_>) -> ControlFlow<i32, Target> {
    let LocalTransferRequest {
        args,
        source,
        destination,
        source_input_display,
        destination_display,
        requested_mode,
        preview_only: _,
        contents_mode_requested,
        force,
        source_glob_contents,
    } = request;
    let backup_requested = args.backup;
    let overwrite = args.overwrite;
    let (src_mnt, src_obj_kind) =
        match resolve_source_path(source, requested_mode, source_input_display) {
            Ok(v) => v,
            Err(code) => return Break(code),
        };
    if args.sync_mode && src_obj_kind != SrcObjKind::Dir {
        log(
            requested_mode,
            "--sync currently supports directory sources only.",
            LogLevel::Error,
        );
        return Break(1);
    }

    if args.create_destination_parents {
        if let Err(code) = create_destination_parents_path(destination, requested_mode) {
            return Break(code);
        }
    }

    let (dst_mnt, dst_obj_kind) = match src_obj_kind {
        SrcObjKind::File => match resolve_destination_for_file_path(
            destination,
            requested_mode,
            args.replace_dest_symlink,
        ) {
            Ok(v) => v,
            Err(code) => return Break(code),
        },
        SrcObjKind::Dir => {
            match resolve_destination_for_dir_path(destination, requested_mode, overwrite) {
                Ok(v) => v,
                Err(code) => return Break(code),
            }
        }
    };

    let source_contents_mode = source_glob_contents && !force;
    let mut descendant_target_contents_mode = false;
    let mut descendant_target_exclude_rel: Option<String> = None;
    if src_obj_kind == SrcObjKind::Dir
        && matches!(
            dst_obj_kind,
            DstObjKind::Dir | DstObjKind::DirExisting | DstObjKind::DirNew
        )
        && !overwrite
    {
        let dst_real = realpath_allow_missing(&dst_mnt);
        if dst_real != src_mnt {
            if let Ok(rel) = dst_real.strip_prefix(&src_mnt) {
                let rel_norm = normalize_rel(rel);
                if !rel_norm.is_empty() {
                    descendant_target_contents_mode = true;
                    descendant_target_exclude_rel = Some(rel_norm);
                }
            }
        }
    }
    let effective_contents_mode_requested = (contents_mode_requested
        || descendant_target_contents_mode)
        && src_obj_kind == SrcObjKind::Dir;
    let effective_source_contents_mode = (source_contents_mode || descendant_target_contents_mode)
        && src_obj_kind == SrcObjKind::Dir;
    let dest_tail_raw = destination_display
        .trim_end_matches('/')
        .split('/')
        .next_back()
        .unwrap_or("");
    let destination_is_dir_ref = destination_display.ends_with('/')
        || dest_tail_raw.is_empty()
        || dest_tail_raw == "."
        || dest_tail_raw == "..";

    let mut rename_dir_to_new_path = false;
    let mut merge_child_into_parent = false;
    let mut source_already_in_destination = false;
    let mut overwrite_parent_from_child = false;

    if src_obj_kind == SrcObjKind::Dir
        && matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting)
    {
        let dst_slot_for_src =
            realpath_allow_missing(&dst_mnt.join(src_mnt.file_name().unwrap_or_default()));
        if dst_slot_for_src == src_mnt {
            if src_mnt.file_name() == dst_mnt.file_name() {
                source_already_in_destination = true;
                if force && !effective_source_contents_mode {
                    merge_child_into_parent = true;
                    source_already_in_destination = false;
                }
            } else {
                source_already_in_destination = true;
                if overwrite && !effective_source_contents_mode && !destination_is_dir_ref {
                    overwrite_parent_from_child = true;
                    source_already_in_destination = false;
                } else if force && !effective_source_contents_mode {
                    source_already_in_destination = false;
                }
            }
        } else {
            let src_parent_real =
                realpath_allow_missing(src_mnt.parent().unwrap_or_else(|| Path::new(".")));
            if dst_slot_for_src == src_parent_real {
                source_already_in_destination = true;
                if force && !effective_source_contents_mode {
                    merge_child_into_parent = true;
                    source_already_in_destination = false;
                }
            }
        }
    }

    // Never allow a copy or move to replace one of its own ancestors. The
    // resolver can otherwise turn `parent/child -> parent` into a destructive
    // self-replacement before the transfer phase has a chance to protect it.
    if src_obj_kind == SrcObjKind::Dir {
        let source_real = realpath_allow_missing(&src_mnt);
        let destination_real = realpath_allow_missing(&dst_mnt);
        let ancestor_overlap = destination_real != Path::new("/")
            && source_real.starts_with(&destination_real)
            && !source_already_in_destination
            && !merge_child_into_parent
            && !overwrite_parent_from_child;
        let same_path_overlap = source_real == destination_real
            && !source_already_in_destination
            && !merge_child_into_parent
            && !overwrite_parent_from_child;
        if same_path_overlap || ancestor_overlap {
            log(
                requested_mode,
                "Source and destination overlap; refusing ancestor replacement.",
                LogLevel::Error,
            );
            return Break(1);
        }
    }

    let rename_style_existing_dir_target = src_obj_kind == SrcObjKind::Dir
        && dst_obj_kind == DstObjKind::DirExisting
        && !effective_source_contents_mode
        && !destination_is_dir_ref
        && src_mnt.file_name() != dst_mnt.file_name();

    let mut target_dir_for_name: Option<PathBuf> = None;
    let mut target_name_for_conflict: Option<OsString> = None;
    let mut overwrite_rename_dir_target = false;
    let mut overwrite_replace_file_target = false;

    if overwrite_parent_from_child || (overwrite && force && rename_style_existing_dir_target) {
        overwrite_rename_dir_target = true;
    }

    if overwrite
        && src_obj_kind == SrcObjKind::Dir
        && dst_obj_kind == DstObjKind::FileExistingForDir
        && !effective_source_contents_mode
    {
        overwrite_replace_file_target = true;
    }

    let force_merge_dir_target = force
        && src_obj_kind == SrcObjKind::Dir
        && matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting)
        && !effective_source_contents_mode
        && !source_already_in_destination
        && !overwrite_parent_from_child
        && !overwrite_rename_dir_target;

    if matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting) {
        if overwrite_rename_dir_target
            || force_merge_dir_target
            || (merge_child_into_parent && src_obj_kind == SrcObjKind::Dir)
        {
            target_dir_for_name = dst_mnt.parent().map(|p| p.to_path_buf());
            target_name_for_conflict = dst_mnt.file_name().map(OsStr::to_os_string);
        } else {
            target_dir_for_name = Some(dst_mnt.clone());
            target_name_for_conflict = src_mnt.file_name().map(OsStr::to_os_string);
        }
    } else if dst_obj_kind == DstObjKind::DirNew && src_obj_kind == SrcObjKind::Dir {
        target_dir_for_name = dst_mnt.parent().map(|p| p.to_path_buf());
        target_name_for_conflict = dst_mnt.file_name().map(OsStr::to_os_string);
    } else if matches!(
        dst_obj_kind,
        DstObjKind::File | DstObjKind::FileExistingForDir
    ) {
        target_dir_for_name = dst_mnt.parent().map(|p| p.to_path_buf());
        target_name_for_conflict = dst_mnt.file_name().map(OsStr::to_os_string);
    }

    let mut target_conflict_path: Option<PathBuf> = None;
    let mut existing_same_name_target = false;
    if let (Some(dir), Some(name)) = (&target_dir_for_name, &target_name_for_conflict) {
        let p = dir.join(name);
        existing_same_name_target = p.exists();
        target_conflict_path = Some(p);
    }

    let original_target = target_conflict_path
        .as_ref()
        .map(|target| target.symlink_metadata());
    let mut overwrite_target_path: Option<PathBuf> = None;
    let mut overwrite_target_kind: Option<&str> = None;

    if overwrite_rename_dir_target {
        let candidate_real = realpath_allow_missing(&dst_mnt);
        if candidate_real == src_mnt {
            log(
                requested_mode,
                "Refusing to overwrite source directory itself.",
                LogLevel::Error,
            );
            return Break(1);
        }
        overwrite_target_path = Some(candidate_real);
        overwrite_target_kind = Some("dir");
    } else if overwrite_replace_file_target {
        let candidate_real = realpath_allow_missing(&dst_mnt);
        if candidate_real == src_mnt {
            log(
                requested_mode,
                "Refusing to overwrite source directory itself.",
                LogLevel::Error,
            );
            return Break(1);
        }
        overwrite_target_path = Some(candidate_real);
        overwrite_target_kind = Some("file");
    } else if overwrite
        && src_obj_kind == SrcObjKind::Dir
        && matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting)
        && !effective_source_contents_mode
        && !merge_child_into_parent
        && !source_already_in_destination
    {
        if let Some(src_name) = src_mnt.file_name() {
            let candidate = dst_mnt.join(src_name);
            if candidate.exists() && candidate.is_dir() {
                let candidate_real = realpath_allow_missing(&candidate);
                if candidate_real == src_mnt {
                    log(
                        requested_mode,
                        "Refusing to overwrite source directory itself.",
                        LogLevel::Error,
                    );
                    return Break(1);
                }
                overwrite_target_path = Some(candidate_real);
                overwrite_target_kind = Some("dir");
            }
        }
    }

    let src_path = match src_obj_kind {
        SrcObjKind::File => src_mnt.display().to_string(),
        SrcObjKind::Dir => {
            let src_s = src_mnt.display().to_string();
            if (overwrite_rename_dir_target || overwrite_replace_file_target)
                && !effective_source_contents_mode
            {
                rename_dir_to_new_path = true;
                format!("{}/", src_s.trim_end_matches('/'))
            } else if effective_source_contents_mode || force_merge_dir_target {
                format!("{}/", src_s.trim_end_matches('/'))
            } else if dst_obj_kind == DstObjKind::DirNew && !effective_source_contents_mode {
                if !force {
                    rename_dir_to_new_path = true;
                }
                format!("{}/", src_s.trim_end_matches('/'))
            } else if merge_child_into_parent && !effective_source_contents_mode {
                format!("{}/", src_s.trim_end_matches('/'))
            } else {
                src_s.trim_end_matches('/').to_string()
            }
        }
    };
    let include_source_root = src_obj_kind == SrcObjKind::Dir && !src_path.ends_with('/');

    let dst_path = if overwrite_rename_dir_target || overwrite_replace_file_target {
        dst_mnt
            .display()
            .to_string()
            .trim_end_matches('/')
            .to_string()
    } else if matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting) {
        format!("{}/", dst_mnt.display().to_string().trim_end_matches('/'))
    } else {
        dst_mnt
            .display()
            .to_string()
            .trim_end_matches('/')
            .to_string()
    };
    let src_transfer_arg = transfer_path_arg(
        &src_mnt,
        src_obj_kind == SrcObjKind::Dir && !include_source_root,
    );
    let dst_transfer_arg = transfer_path_arg(&dst_mnt, dst_path.ends_with('/'));

    let mut mode_overwrite = false;
    let mut mode_merge = false;
    if src_obj_kind == SrcObjKind::Dir {
        if overwrite_target_path.is_some() || (existing_same_name_target && overwrite) {
            mode_overwrite = true;
        } else if force_merge_dir_target || existing_same_name_target {
            mode_merge = true;
        }
    } else if existing_same_name_target {
        mode_overwrite = true;
    }

    if source_already_in_destination {
        mode_overwrite = false;
        mode_merge = false;
    }

    let mut backup_source_path: Option<PathBuf> = None;
    let mut backup_source_kind: Option<&str> = None;
    if backup_requested && !source_already_in_destination {
        if args.sync_mode {
            let sync_root = if effective_source_contents_mode {
                dst_mnt.clone()
            } else if matches!(dst_obj_kind, DstObjKind::Dir | DstObjKind::DirExisting) {
                dst_mnt.join(src_mnt.file_name().unwrap_or_default())
            } else {
                dst_mnt.clone()
            };
            if sync_root.exists() {
                let p = realpath_allow_missing(&sync_root);
                if p != src_mnt {
                    backup_source_kind = Some(if p.is_dir() { "dir" } else { "file" });
                    backup_source_path = Some(p);
                }
            }
        } else if let Some(otp) = &overwrite_target_path {
            backup_source_path = Some(otp.clone());
            backup_source_kind = overwrite_target_kind;
        } else if (mode_merge || mode_overwrite)
            && target_conflict_path
                .as_ref()
                .map(|p| p.exists())
                .unwrap_or(false)
        {
            if let Some(tp) = &target_conflict_path {
                let p = realpath_allow_missing(tp);
                if p != src_mnt {
                    backup_source_kind = Some(if p.is_dir() { "dir" } else { "file" });
                    backup_source_path = Some(p);
                }
            }
        }
    }

    let mut planned_backup_path: Option<PathBuf> = None;
    if let Some(bsp) = &backup_source_path {
        planned_backup_path = plan_backup_path(bsp);
        if planned_backup_path.is_none() {
            log(
                requested_mode,
                &format!("Failed to plan backup path for: {}", bsp.display()),
                LogLevel::Error,
            );
            return Break(1);
        }
    }

    Continue(Target {
        src_mnt,
        src_obj_kind,
        dst_mnt,
        dst_obj_kind,
        descendant_target_exclude_rel,
        effective_contents_mode_requested,
        effective_source_contents_mode,
        rename_dir_to_new_path,
        merge_child_into_parent,
        source_already_in_destination,
        overwrite_parent_from_child,
        overwrite_rename_dir_target,
        overwrite_replace_file_target,
        target_conflict_path,
        existing_same_name_target,
        original_target,
        overwrite_target_path,
        overwrite_target_kind,
        include_source_root,
        src_transfer_arg,
        dst_transfer_arg,
        mode_overwrite,
        mode_merge,
        backup_source_path,
        backup_source_kind,
        planned_backup_path,
    })
}
