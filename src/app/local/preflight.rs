//! Confirmation, identity validation, and no-copy rename fast path.
use super::*;
pub(super) fn confirm(
    request: LocalTransferRequest<'_>,
    target: &Target,
    plan: &Plan,
) -> ControlFlow<i32> {
    let LocalTransferRequest {
        args,
        requested_mode,
        ..
    } = request;
    let is_move = requested_mode == TransferMode::Move;
    let use_sudo = args.sudo;

    let backup_requested = args.backup;
    if is_move
        && target.src_obj_kind == SrcObjKind::Dir
        && !target.source_already_in_destination
        && plan.transfer_manifest.is_none()
    {
        log(
            requested_mode,
            "Missing directory manifest; refusing to move.",
            LogLevel::Error,
        );
        return Break(1);
    }
    run_test_hook("after-preview-before-preflight", &target.src_mnt);

    // Allow fast rename for contents-only moves when destination is a brand-new
    // directory path. In this case, moving source children into a new target dir
    // is equivalent to a single rename(src_dir -> dst_dir).
    let contents_only_dirnew_fastpath = target.effective_contents_mode_requested
        && target.src_obj_kind == SrcObjKind::Dir
        && target.dst_obj_kind == DstObjKind::DirNew;

    let maybe_fast_rename_target = if is_move
        && !use_sudo
        && !backup_requested
        && !plan.overwrite_requires_action
        && !plan.move_cleanup_only
        && !target.effective_source_contents_mode
        && (!target.effective_contents_mode_requested || contents_only_dirnew_fastpath)
        && !target.merge_child_into_parent
        && !target.overwrite_parent_from_child
        && !target.overwrite_rename_dir_target
        && !target.overwrite_replace_file_target
    {
        match target.src_obj_kind {
            SrcObjKind::File => {
                if matches!(
                    target.dst_obj_kind,
                    DstObjKind::Dir | DstObjKind::DirExisting
                ) {
                    target.src_mnt.file_name().map(|n| target.dst_mnt.join(n))
                } else {
                    Some(target.dst_mnt.clone())
                }
            }
            SrcObjKind::Dir => match target.dst_obj_kind {
                DstObjKind::Dir | DstObjKind::DirExisting => {
                    target.src_mnt.file_name().map(|n| target.dst_mnt.join(n))
                }
                DstObjKind::DirNew => Some(target.dst_mnt.clone()),
                _ => None,
            },
        }
    } else {
        None
    };

    let fast_rename_possible = maybe_fast_rename_target
        .as_ref()
        .map(|rename_target| {
            can_fast_rename_same_fs(&target.src_mnt, rename_target)
                && rename_target
                    .symlink_metadata()
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
                && *rename_target != target.src_mnt
        })
        .unwrap_or(false);

    // Whole-tree renames need directory permissions, not readable file contents.
    // Merges still preflight all reads before moving any individual children.
    if !use_sudo && plan.has_planned_changes && !fast_rename_possible {
        let planned_sources = planned_regular_source_paths(
            &target.src_mnt,
            target.src_obj_kind,
            plan.transfer_manifest.as_ref(),
        );
        let failures = preflight_source_file_reads(&planned_sources);
        if !failures.is_empty() {
            report_source_read_preflight_failures(requested_mode, &failures);
            return Break(NONMUTATING_PREFLIGHT_FAILURE);
        }
    }

    let move_requires_material_action =
        is_move && !target.source_already_in_destination && !target.existing_same_name_target;
    let no_changes_planned = target.source_already_in_destination
        || ((plan.planned_bytes == 0
            && !plan.has_planned_changes
            && !plan.overwrite_requires_action)
            && !plan.sync_delete_requires_action
            && !plan.move_cleanup_only
            && !move_requires_material_action);

    if plan.overwrite_requires_action && plan.planned_bytes == 0 && !plan.has_itemized_changes {
        log(
            requested_mode,
            "Overwrite requested: destination conflict will be replaced.",
            LogLevel::Info,
        );
    }
    if plan.sync_delete_requires_action && plan.planned_bytes == 0 && !plan.has_itemized_changes {
        log(
            requested_mode,
            "Sync mode: destination-only entries will be deleted.",
            LogLevel::Info,
        );
    }
    if no_changes_planned {
        log(
            requested_mode,
            &format!("No changes detected; nothing to {}.", requested_mode.word()),
            LogLevel::Info,
        );
        return Break(0);
    }
    if plan.move_cleanup_only {
        log(
            requested_mode,
            "Destination already has matching files; source files will be removed to complete move.",
            LogLevel::Info,
        );
    }

    print!("Proceed with {}? [Y/n]: ", requested_mode.word());
    let _ = io::stdout().flush();
    let mut ans = String::new();
    if let Err(err) = io::stdin().read_line(&mut ans) {
        log(
            requested_mode,
            &format!("Could not read confirmation: {err}; refusing to continue."),
            LogLevel::Error,
        );
        return Break(1);
    }
    if ans.is_empty() {
        log(
            requested_mode,
            "Confirmation input ended before approval; refusing to continue.",
            LogLevel::Error,
        );
        return Break(1);
    }
    let ans = ans.trim().to_ascii_lowercase();
    if !ans.is_empty() && ans != "y" && ans != "yes" {
        println!("{FAIL}Cancelled.{ENDC}");
        // An explicit negative answer is a successful, non-mutating
        // cancellation. EOF and input errors above remain failures.
        return Break(0);
    }

    if target.source_already_in_destination {
        log(
            requested_mode,
            "No changes: source is already in destination directory.",
            LogLevel::Info,
        );
        return Break(0);
    }

    run_test_hook("after-preflight-before-execution", &target.src_mnt);
    if !use_sudo && !target.source_already_in_destination {
        use crate::transfer::rename::{unchanged, validate_move};
        if target.src_obj_kind == SrcObjKind::File || target.overwrite_target_path.is_some() {
            if let (Some(path), Some(prior)) =
                (&target.target_conflict_path, &target.original_target)
            {
                let approved = match (prior, path.symlink_metadata()) {
                    (Ok(old), Ok(md)) => unchanged(old, &md),
                    (Err(old), Err(now)) => {
                        old.kind() == io::ErrorKind::NotFound
                            && now.kind() == io::ErrorKind::NotFound
                    }
                    _ => false,
                };
                if !approved {
                    log(
                        requested_mode,
                        "Destination changed after preview; refusing replacement.",
                        LogLevel::Error,
                    );
                    return Break(NONMUTATING_PREFLIGHT_FAILURE);
                }
            }
        }
        if target.src_obj_kind == SrcObjKind::File
            && !plan
                .original_source
                .as_ref()
                .zip(target.src_mnt.symlink_metadata().ok().as_ref())
                .is_some_and(|(old, new)| unchanged(old, new))
        {
            log(
                requested_mode,
                "Source file changed after preview; refusing transfer.",
                LogLevel::Error,
            );
            return Break(NONMUTATING_PREFLIGHT_FAILURE);
        }
        if is_move && target.src_obj_kind == SrcObjKind::Dir {
            if let Some(plan) = plan.transfer_manifest.as_ref() {
                if let Err(err) = validate_move(
                    &target.src_mnt,
                    plan,
                    target.descendant_target_exclude_rel.as_deref(),
                ) {
                    log(
                        requested_mode,
                        &format!("Move plan no longer valid: {err}"),
                        LogLevel::Error,
                    );
                    return Break(NONMUTATING_PREFLIGHT_FAILURE);
                }
            }
        }
    }

    // A backup is an in-filesystem rename and does not require a second copy
    // of the backup tree. Counting it here rejects valid low-free-space moves.
    let required_space = plan.planned_bytes;
    if required_space > 0 && !fast_rename_possible {
        match destination_available_bytes(&target.dst_mnt) {
            Ok((available_bytes, probe_path)) => {
                if available_bytes < required_space {
                    let msg = format!(
                        "Insufficient free space on destination filesystem (probe: {}). Need: {} ({}), available: {} ({}).",
                        probe_path.display(),
                        format_number(required_space),
                        format_bytes_binary(required_space, 2),
                        format_number(available_bytes),
                        format_bytes_binary(available_bytes, 2)
                    );
                    log(requested_mode, &msg, LogLevel::Error);
                    return Break(1);
                }
            }
            Err(err) => {
                log(
                    requested_mode,
                    &format!("Could not determine destination free space: {err}"),
                    LogLevel::Warn,
                );
            }
        }
    }

    if let Some(rename_target) = maybe_fast_rename_target {
        let renamed = fast_rename_possible
            && match crate::transfer::rename::no_replace(&target.src_mnt, &rename_target) {
                Ok(()) => true,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    log(
                        requested_mode,
                        "Destination appeared after preview; refusing replacement.",
                        LogLevel::Error,
                    );
                    return Break(NONMUTATING_PREFLIGHT_FAILURE);
                }
                Err(_) => false,
            };
        if renamed {
            if let Err(error) = crate::transfer::orchestrator::flush_rename_metadata(
                &target.src_mnt,
                &rename_target,
            ) {
                log(
                        requested_mode,
                        &format!("Rename completed, but parent directory flush failed: {error}. Durability is unconfirmed."),
                        LogLevel::Error,
                    );
                return Break(1);
            }
            log(
                requested_mode,
                &format!(
                    "Fast-path rename on same filesystem: {} -> {}",
                    target.src_mnt.display(),
                    rename_target.display()
                ),
                LogLevel::Info,
            );
            println!();
            log_transfer_complete(requested_mode);
            return Break(0);
        }
    }

    // A failed rename has not moved the source. Before falling back to copying,
    // perform the read and space checks skipped for the rename candidate.
    if fast_rename_possible {
        let planned_sources = planned_regular_source_paths(
            &target.src_mnt,
            target.src_obj_kind,
            plan.transfer_manifest.as_ref(),
        );
        let failures = preflight_source_file_reads(&planned_sources);
        if !failures.is_empty() {
            report_source_read_preflight_failures(requested_mode, &failures);
            return Break(NONMUTATING_PREFLIGHT_FAILURE);
        }
        if let Ok((available_bytes, _)) = destination_available_bytes(&target.dst_mnt) {
            if available_bytes < required_space {
                log(
                    requested_mode,
                    "Insufficient free space for copy fallback after failed rename.",
                    LogLevel::Error,
                );
                return Break(NONMUTATING_PREFLIGHT_FAILURE);
            }
        }
    }

    Continue(())
}
