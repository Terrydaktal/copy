use super::*;

#[derive(Clone, Copy, Default)]
pub(crate) struct CleanupPhaseStats {
    pub(crate) deleted: DeleteCleanupOutcome,
    pub(crate) cleanup_elapsed_s: f64,
    pub(crate) flush: FlushStats,
    pub(crate) success: bool,
}

fn render_cleanup_phase_completion(
    total_elapsed_s: f64,
    cleanup_elapsed_s: f64,
    deleted: DeleteCleanupOutcome,
    expected_bytes: u64,
    proc_start: Option<ProcIoCounters>,
    device_window: &DeviceIoWindow,
    device_start: (Option<u64>, Option<u64>),
    flush: FlushStats,
    completed: bool,
) {
    let proc_end = read_proc_io_counters(std::process::id());
    let proc_delta = proc_io_deltas(proc_start, proc_end);
    let device_end = device_window.current_totals();
    let device_delta = device_io_deltas(device_start, device_end);

    let mut rates = TransferProgressRates::default();
    if cleanup_elapsed_s > 0.0 {
        rates.write_all_bps = Some(deleted.bytes as f64 / cleanup_elapsed_s.max(1e-6));
    }
    rates.rchar_bps = proc_delta.rchar.map(|v| v as f64 / total_elapsed_s);
    rates.wchar_bps = proc_delta.wchar.map(|v| v as f64 / total_elapsed_s);
    rates.read_bytes_bps = proc_delta.read_bytes.map(|v| v as f64 / total_elapsed_s);
    rates.write_bytes_bps = proc_delta.write_bytes.map(|v| v as f64 / total_elapsed_s);
    rates.read_complete_bps = device_delta
        .read_complete
        .map(|v| v as f64 / total_elapsed_s);
    rates.write_complete_bps = if flush.elapsed_s > 0.0 {
        flush
            .flushed_bytes
            .map(|v| v as f64 / flush.elapsed_s.max(1e-6))
            .or_else(|| {
                device_delta
                    .write_complete
                    .map(|v| v as f64 / total_elapsed_s)
            })
    } else {
        device_delta
            .write_complete
            .map(|v| v as f64 / total_elapsed_s)
    };

    let delete_total = deleted.bytes.max(expected_bytes);
    let delete_done = if completed {
        delete_total
    } else {
        deleted.bytes.min(delete_total)
    };
    let mut eta_estimator = TransferEtaEstimator::default();
    print_transfer_progress_bars(
        total_elapsed_s,
        delete_total,
        Some(delete_done),
        "Delete",
        rates,
        proc_delta,
        device_delta,
        None,
        None,
        Some(&mut eta_estimator),
        true,
        true,
    );
}

pub(crate) fn run_move_cleanup_phase(
    devices: &fsx::storage::Devices,
    src_mnt: &Path,
    dst_mnt: &Path,
    src_obj_kind: SrcObjKind,
    include_root: bool,
    source_contents_mode: bool,
    exclude_rel: Option<&str>,
    rename_dir_to_new_path: bool,
    use_sudo: bool,
    mode: TransferMode,
    transfer_manifest: Option<&TransferManifest>,
    expected_bytes: u64,
) -> CleanupPhaseStats {
    if src_obj_kind == SrcObjKind::Dir && transfer_manifest.is_none() {
        log(
            mode,
            "Missing directory manifest; refusing source cleanup.",
            LogLevel::Error,
        );
        return CleanupPhaseStats::default();
    }
    if interrupted() {
        log(
            mode,
            "Cleanup skipped because the transfer was interrupted.",
            LogLevel::Error,
        );
        return CleanupPhaseStats::default();
    }
    log(mode, "Starting cleanup", LogLevel::Info);
    println!();
    reset_progress_render_state();

    let pid = std::process::id();
    let proc_start = read_proc_io_counters(pid);
    let device_window = DeviceIoWindow::from_local_paths(devices, src_mnt, src_mnt);
    let device_start = device_window.current_totals();

    let cleanup_start = Instant::now();
    let deleted = prune_move_source_duplicates(
        src_mnt,
        dst_mnt,
        src_obj_kind,
        include_root,
        exclude_rel,
        use_sudo,
        mode,
        transfer_manifest,
    );
    let directory_cleanup_ok = if deleted.success && src_obj_kind == SrcObjKind::Dir {
        let remove_root = !source_contents_mode || rename_dir_to_new_path;
        transfer_manifest.is_some_and(|manifest| {
            cleanup_source_dirs_from_manifest(src_mnt, manifest, remove_root, exclude_rel, use_sudo)
        })
    } else {
        true
    };
    let cleanup_elapsed_s = cleanup_start.elapsed().as_secs_f64();

    let flush = flush_source_cleanup_writes(devices, src_mnt, use_sudo, mode);
    let total_elapsed_s = (cleanup_elapsed_s + flush.elapsed_s).max(1e-6);
    render_cleanup_phase_completion(
        total_elapsed_s,
        cleanup_elapsed_s,
        deleted,
        expected_bytes,
        proc_start,
        &device_window,
        device_start,
        flush,
        deleted.success && directory_cleanup_ok && flush.ok,
    );

    let success = deleted.success && directory_cleanup_ok && flush.ok;
    if success {
        log(mode, "Cleanup complete.", LogLevel::Info);
    } else {
        log(
            mode,
            "Move cleanup incomplete: source items remain or source durability is unconfirmed.",
            LogLevel::Error,
        );
    }
    CleanupPhaseStats {
        deleted,
        cleanup_elapsed_s,
        flush,
        success,
    }
}

pub(crate) fn run_sync_cleanup_phase(
    devices: &fsx::storage::Devices,
    src_root: &Path,
    dst_base: &Path,
    include_root: bool,
    mode: TransferMode,
    manifest: &TransferManifest,
) -> CleanupPhaseStats {
    log(mode, "Starting sync cleanup", LogLevel::Info);
    println!();
    reset_progress_render_state();

    let Some(src_base) = src_root.file_name() else {
        return CleanupPhaseStats::default();
    };
    let destination_root = if include_root {
        dst_base.join(src_base)
    } else {
        dst_base.to_path_buf()
    };
    let expected_bytes = manifest
        .sync_delete_files
        .iter()
        .map(|entry| entry.size)
        .sum();

    let proc_start = read_proc_io_counters(std::process::id());
    let device_window =
        DeviceIoWindow::from_local_paths(devices, &destination_root, &destination_root);
    let device_start = device_window.current_totals();
    let cleanup_start = Instant::now();
    let deletion = delete_sync_destination_extras(&destination_root, manifest);
    let cleanup_elapsed_s = cleanup_start.elapsed().as_secs_f64();
    let (deleted, cleanup_error) = match deletion {
        Ok(deleted) => (deleted, None),
        Err(err) => (DeleteCleanupOutcome::default(), Some(err)),
    };
    let deletion_ok = cleanup_error.is_none();

    let touched: std::collections::HashSet<_> = manifest
        .sync_delete_files
        .iter()
        .map(|f| &f.relative_path)
        .chain(manifest.sync_delete_dirs.iter().map(|d| &d.relative_path))
        .filter_map(|p| p.parent())
        .collect();
    let metadata_ok = preserve_directory_times_tree(
        dst_base,
        include_root,
        src_base,
        manifest
            .dir_times
            .iter()
            .filter(|e| touched.contains(e.relative_path.as_path())),
    )
    .is_ok();
    let flush = flush_source_cleanup_writes(devices, &destination_root, false, mode);
    let total_elapsed_s = (cleanup_elapsed_s + flush.elapsed_s).max(1e-6);
    render_cleanup_phase_completion(
        total_elapsed_s,
        cleanup_elapsed_s,
        deleted,
        expected_bytes,
        proc_start,
        &device_window,
        device_start,
        flush,
        deletion_ok && metadata_ok && flush.ok,
    );

    let success = deletion_ok && metadata_ok && flush.ok;
    if success {
        log(mode, "Sync cleanup complete.", LogLevel::Info);
    } else {
        log(
            mode,
            &format!(
                "Sync cleanup failed; destination-only entries may remain: {}",
                cleanup_error
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "unknown cleanup error".to_string())
            ),
            LogLevel::Error,
        );
    }
    CleanupPhaseStats {
        deleted,
        cleanup_elapsed_s,
        flush,
        success,
    }
}
