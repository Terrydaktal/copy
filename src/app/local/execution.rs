//! Execute exactly the confirmed plan. Cleanup is reachable only from a
//! successful transfer and flush, or an explicit verified cleanup-only move.
use super::*;

pub(super) struct Job<'a> {
    pub(super) request: LocalTransferRequest<'a>,
    pub(super) target: Target,
    pub(super) plan: Plan,
    pub(super) devices: &'a fsx::storage::Devices,
    pub(super) summary: crate::transfer::Summary,
}

impl Job<'_> {
    pub(super) fn run(mut self) -> i32 {
        let requested_mode = self.request.requested_mode;
        let target = &self.target;
        let devices = self.devices;
        let use_sudo = self.request.args.sudo;
        let source_input_display = self.request.source_input_display;
        let destination_display = self.request.destination_display;
        prefer_hdd_scheduler_for_paths(
            devices,
            &[&target.src_mnt, &target.dst_mnt],
            use_sudo,
            requested_mode,
        );

        let backend_name = match self.plan.backend {
            TransferBackend::Rust => "rust",
            TransferBackend::Rsync => "rsync",
        };

        if self.plan.move_cleanup_only {
            log(
                requested_mode,
                &format!(
                    "Starting {} cleanup: {} -> {}...",
                    requested_mode.word(),
                    source_input_display,
                    destination_display
                ),
                LogLevel::Info,
            );
        } else {
            log(
                requested_mode,
                &format!(
                    "Starting {} ({} backend): {} -> {}...",
                    requested_mode.word(),
                    backend_name,
                    source_input_display,
                    destination_display
                ),
                LogLevel::Info,
            );
        }

        let start_ts = Instant::now();

        let result = self.execute();
        self.summary.print(
            requested_mode == TransferMode::Move,
            start_ts.elapsed().as_secs_f64(),
        );
        i32::from(result.is_err())
    }

    fn execute(&mut self) -> Result<(), ()> {
        let mode = self.request.requested_mode;
        let target = &self.target;
        if let Some(path) = &target.overwrite_target_path {
            return self.replace_directory(path.clone());
        }
        if let (Some(original), Some(backup)) =
            (&target.backup_source_path, &target.planned_backup_path)
        {
            println!();
            let kind = if target.backup_source_kind == Some("file") {
                "file"
            } else {
                "directory"
            };
            log(
                mode,
                &format!("Backing up existing {kind}: {}", original.display()),
                LogLevel::Info,
            );
            copy_path_to_backup(original, backup, self.request.args.sudo, mode).ok_or(())?;
            log(
                mode,
                &format!("Backup saved as: {}", backup.display()),
                LogLevel::Info,
            );
            println!();
        }
        self.premerge()?;
        let destination = self.target.dst_mnt.clone();
        if !self.plan.move_cleanup_only {
            let transfer = self.transfer(&destination, false)?;
            self.flush(&destination, transfer)?;
            let target = &self.target;
            // Rust already restored directory times through the manifest.
            if matches!(self.plan.backend, TransferBackend::Rsync) {
                if let Some(manifest) = self.plan.transfer_manifest.as_ref() {
                    let base = target.src_mnt.file_name().ok_or(())?;
                    crate::transfer::preserve_directory_times_tree(
                        &target.dst_mnt,
                        target.include_source_root,
                        base,
                        &manifest.dir_times,
                    )
                    .map_err(|err| {
                        log(
                            mode,
                            &format!("Failed to restore directory timestamps: {err}"),
                            LogLevel::Error,
                        )
                    })?;
                }
            }
        }
        self.finish(&destination, false)
    }

    fn premerge(&mut self) -> Result<(), ()> {
        let target = &self.target;
        let plan = &mut self.plan;
        let LocalTransferRequest {
            args,
            requested_mode,
            ..
        } = self.request;
        let is_move = requested_mode == TransferMode::Move;
        let use_sudo = args.sudo;

        let backup_requested = args.backup;
        if is_move
            && matches!(plan.backend, TransferBackend::Rust)
            && target.src_obj_kind == SrcObjKind::Dir
            && target.effective_contents_mode_requested
            && matches!(
                target.dst_obj_kind,
                DstObjKind::Dir | DstObjKind::DirExisting
            )
            && !target.source_already_in_destination
            && !use_sudo
            && !backup_requested
            && !plan.overwrite_requires_action
            && !target.overwrite_parent_from_child
            && !target.overwrite_rename_dir_target
            && !target.overwrite_replace_file_target
        {
            let rename_stats = premerge_fast_rename_noncolliding_children(
                &target.src_mnt,
                &target.dst_mnt,
                plan.transfer_manifest.as_mut(),
                target
                    .descendant_target_exclude_rel
                    .as_deref()
                    .and_then(top_level_rel_component),
            );
            if rename_stats.moved_entries > 0 {
                let destination = crate::transfer::orchestrator::fsync_directory(&target.dst_mnt);
                let source = crate::transfer::orchestrator::fsync_directory(&target.src_mnt);
                if let Err(error) = destination.and(source) {
                    log(
                        requested_mode,
                        &format!(
                            "Pre-merge rename completed but a directory flush failed: {error}"
                        ),
                        LogLevel::Error,
                    );
                    return Err(());
                }
                plan.planned_bytes = plan
                    .planned_bytes
                    .saturating_sub(rename_stats.removed_copy_bytes);
                plan.likely_cleanup_bytes = plan
                    .likely_cleanup_bytes
                    .saturating_sub(rename_stats.moved_bytes);
                log(
                    requested_mode,
                    &format!(
                        "Fast-path pre-merge rename: moved {} non-colliding entries directly into destination.",
                        rename_stats.moved_entries
                    ),
                    LogLevel::Info,
                );
            }
        }

        Ok(())
    }
    pub(super) fn transfer(
        &mut self,
        destination: &Path,
        staged: bool,
    ) -> Result<crate::domain::TransferOutcome, ()> {
        let target = &self.target;
        let plan = &self.plan;
        let mode = self.request.requested_mode;
        let args = self.request.args;
        let source_arg;
        let transfer = match plan.backend {
            TransferBackend::Rsync => {
                let (src, dst) = if staged {
                    source_arg = transfer_path_arg(&target.src_mnt, true);
                    (source_arg.as_os_str(), destination.as_os_str())
                } else {
                    (
                        target.src_transfer_arg.as_os_str(),
                        target.dst_transfer_arg.as_os_str(),
                    )
                };
                run_rsync_transfer_os(
                    self.devices,
                    src,
                    dst,
                    plan.planned_bytes,
                    args.sudo,
                    args.sync_mode,
                    RsyncCollisionPolicy::for_mode(mode),
                )
            }
            TransferBackend::Rust => run_rust_transfer(
                self.devices,
                &target.src_mnt,
                destination,
                !staged && target.include_source_root,
                target.src_obj_kind,
                mode,
                plan.planned_bytes,
                plan.transfer_manifest.as_ref(),
                plan.media,
                args.replace_dest_symlink,
                args.merge_collision_policy,
                args.sync_mode,
                args.verify,
            ),
        };
        self.summary.transfer(&transfer);
        match transfer.rc {
            0 => return Ok(transfer),
            24 => {
                log(
                    mode,
                    &format!(
                        "{} failed: some source files vanished during transfer (rsync exit 24).",
                        mode.word_cap()
                    ),
                    LogLevel::Error,
                );
                log(
                    mode,
                    &format!(
                        "Re-run {} to converge once the source tree is stable.",
                        mode.word()
                    ),
                    LogLevel::Error,
                );
            }
            rc => log(
                mode,
                &format!(
                    "{} failed: transfer exited with status {rc}.",
                    mode.word_cap()
                ),
                LogLevel::Error,
            ),
        }
        Err(())
    }

    pub(super) fn flush(
        &mut self,
        destination: &Path,
        transfer: crate::domain::TransferOutcome,
    ) -> Result<(), ()> {
        let mode = self.request.requested_mode;
        let flush = flush_destination_writes(
            self.devices,
            destination,
            self.request.args.sudo,
            mode,
            transfer.progress_snapshot,
        );
        self.summary.flush(flush);
        if !flush.ok {
            log(
                mode,
                "Transfer completed but destination flush failed; refusing source cleanup.",
                LogLevel::Error,
            );
            return Err(());
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, destination: &Path, staged: bool) -> Result<(), ()> {
        let target = &self.target;
        let plan = &self.plan;
        let mode = self.request.requested_mode;
        if mode == TransferMode::Move {
            let cleanup = run_move_cleanup_phase(
                self.devices,
                &target.src_mnt,
                destination,
                target.src_obj_kind,
                !staged && target.include_source_root,
                target.effective_source_contents_mode,
                target.descendant_target_exclude_rel.as_deref(),
                staged || target.rename_dir_to_new_path,
                self.request.args.sudo,
                mode,
                plan.transfer_manifest.as_ref(),
                plan.likely_cleanup_bytes,
            );
            self.summary.cleanup(cleanup);
            if !cleanup.success {
                if plan.move_cleanup_only {
                    log(
                        mode,
                        "Move cleanup did not verify every source entry; source was retained.",
                        LogLevel::Error,
                    );
                }
                return Err(());
            }
        }
        if self.request.args.sync_mode && matches!(plan.backend, TransferBackend::Rust) {
            if let Some(manifest) = plan
                .transfer_manifest
                .as_ref()
                .filter(|m| !m.sync_delete_files.is_empty() || !m.sync_delete_dirs.is_empty())
            {
                let cleanup = run_sync_cleanup_phase(
                    self.devices,
                    &target.src_mnt,
                    destination,
                    target.include_source_root,
                    mode,
                    manifest,
                );
                self.summary.cleanup(cleanup);
                if !cleanup.success {
                    return Err(());
                }
            }
        }
        log_transfer_complete(mode);
        Ok(())
    }
}
