//! Transfer orchestration, batching, flush phases, and move cleanup phases.
#![allow(clippy::too_many_arguments)]

mod workers;
pub(crate) use workers::*;
mod flush;
pub(crate) use flush::*;
mod cleanup;
pub(crate) use cleanup::*;

use super::cleanup::{
    cleanup_source_dirs_from_manifest, delete_sync_destination_extras,
    prune_move_source_duplicates, regular_files_equal, remove_single_file,
};
use super::command::run_command_capture_os;
use super::content::regular_file_contents_equal;
use super::copy_engine::{
    copy_file_preserve_atomic_with_progress_buffer, copy_symlink, interrupted,
    preflight_source_file_reads, preserve_directory_times_tree,
    verify_regular_file_pair_with_buffers, VerificationBuffers,
};
use super::journal::TransferJournal;
use super::rsync::{run_rsync_transfer_sources, RsyncCollisionPolicy};
use super::telemetry::{counter_delta, device_io_deltas, proc_io_deltas, read_proc_io_counters};
use crate::domain::{
    AtomicEtaProgress, ChangeItem, DeleteCleanupOutcome, DeviceIoDeltas, DeviceIoWindow,
    DstObjKind, EtaWorkload, FileRelationBreakdown, InflightWriteLimiter, LogLevel, MediaKind,
    MergeCollisionPolicy, ProcIoCounters, ProcIoDeltas, ProcessIoWindow, ProgressSnapshot,
    SrcObjKind, TransferBackend, TransferManifest, TransferMode, TransferOutcome,
    TransferProgressRates, TransferRateSmoother,
};
use crate::output::{
    format_bytes_binary, format_number, log, log_transfer_complete, print_changed_top_preview,
    print_copy_duration_summary, print_counts_table, print_preview_counts_table,
    print_preview_root_line, print_transfer_progress_bars, reset_progress_render_state,
    TransferEtaEstimator,
};
use crate::plan::{
    can_fast_rename_same_fs, destination_uncollided_files, pre_scan_file, realpath_allow_missing,
    resolve_destination_for_dir_path, resolve_source_path, to_real_path_os,
};
use crate::runtime::{
    acquire_file_write_permit, batch_media_kind, configure_rayon_threads_for_media,
    inflight_max_bytes_for_media, option_u64_saturating_add, transfer_profile_key,
};
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const NONMUTATING_PREFLIGHT_FAILURE: i32 = 2;

pub(crate) fn report_source_read_preflight_failures(
    requested_mode: TransferMode,
    failures: &[(PathBuf, String)],
) {
    const DISPLAY_LIMIT: usize = 20;
    for (path, error) in failures.iter().take(DISPLAY_LIMIT) {
        log(
            requested_mode,
            &format!("Source file is not readable: '{}': {error}", path.display()),
            LogLevel::Error,
        );
    }
    if failures.len() > DISPLAY_LIMIT {
        log(
            requested_mode,
            &format!(
                "... and {} more unreadable planned source files.",
                failures.len() - DISPLAY_LIMIT
            ),
            LogLevel::Error,
        );
    }
    log(
        requested_mode,
        &format!(
            "Source-read preflight failed for {} planned file{}; no destination files were changed by this invocation. Fix the source permissions or rerun with --sudo.",
            failures.len(),
            if failures.len() == 1 { "" } else { "s" }
        ),
        LogLevel::Error,
    );
}

pub(crate) fn run_multi_source_file_batch(
    requested_mode: TransferMode,
    source_paths: &[OsString],
    destination: &OsStr,
    use_sudo: bool,
    preview_only: bool,
    is_move: bool,
    tree_trunc: usize,
    showall: bool,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    verify: bool,
) -> i32 {
    if preview_only {
        return run_multi_source_file_batch_inner(
            requested_mode,
            source_paths,
            destination,
            use_sudo,
            preview_only,
            is_move,
            tree_trunc,
            showall,
            replace_dest_symlink,
            merge_collision_policy,
            verify,
        );
    }

    let journal_sources = source_paths
        .iter()
        .map(|source| to_real_path_os(source.as_os_str()))
        .collect::<Vec<_>>();
    let journal_destination = to_real_path_os(destination);
    let mut journal =
        match TransferJournal::begin_many(&journal_sources, &journal_destination, requested_mode) {
            Ok(mut journal) => {
                if let Err(error) = journal.mark("transferring") {
                    eprintln!("copy: cannot persist operation journal: {error}");
                    return 1;
                }
                journal
            }
            Err(error) => {
                eprintln!("copy: cannot create operation journal: {error}");
                return 1;
            }
        };
    let result = run_multi_source_file_batch_inner(
        requested_mode,
        source_paths,
        destination,
        use_sudo,
        preview_only,
        is_move,
        tree_trunc,
        showall,
        replace_dest_symlink,
        merge_collision_policy,
        verify,
    );
    if result == NONMUTATING_PREFLIGHT_FAILURE {
        if let Err(error) = journal.abandon("source-read-preflight-failed") {
            eprintln!("copy: cannot remove the aborted operation journal: {error}");
        }
        return 1;
    }
    if result == 0 {
        if let Err(error) = journal.mark("published") {
            eprintln!("copy: transfer published but operation journal update failed: {error}");
            return 1;
        }
        if let Err(error) = journal.complete() {
            eprintln!("copy: transfer succeeded but operation journal cleanup failed: {error}");
            return 1;
        }
    } else {
        if let Err(error) = journal.mark("failed") {
            eprintln!("copy: cannot persist failed operation state: {error}");
        }
        if let Err(error) = journal.record_result(result) {
            eprintln!("copy: cannot persist failed operation result: {error}");
        }
    }
    result
}

fn run_multi_source_file_batch_inner(
    requested_mode: TransferMode,
    source_paths: &[OsString],
    destination: &OsStr,
    use_sudo: bool,
    preview_only: bool,
    is_move: bool,
    tree_trunc: usize,
    showall: bool,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    verify: bool,
) -> i32 {
    let devices = &fsx::storage::Devices::default();
    let destination_path = to_real_path_os(destination);
    let (dst_mnt, dst_obj_kind) =
        match resolve_destination_for_dir_path(&destination_path, requested_mode, false) {
            Ok(v) => v,
            Err(code) => return code,
        };
    if dst_obj_kind != DstObjKind::DirExisting {
        log(
            requested_mode,
            "Multiple source paths require an existing destination directory.",
            LogLevel::Error,
        );
        return 1;
    }

    let dst_real = realpath_allow_missing(&dst_mnt);
    let dst_display = format!("{}/", dst_mnt.display().to_string().trim_end_matches('/'));
    let mut seen_names: FxHashSet<OsString> = FxHashSet::default();
    let mut batch_items: Vec<(PathBuf, u64, bool)> = Vec::new();
    let mut identities = Vec::new();
    let mut planned_bytes: u64 = 0;
    let mut total_regular_files: u64 = 0;
    let mut add_files: u64 = 0;
    let mut mod_files: u64 = 0;
    let mut display_change_preview: Vec<ChangeItem> = Vec::new();
    let mut source_top_entries: HashSet<String> = HashSet::new();
    let mut has_planned_changes = false;
    let mut file_relation_breakdown = FileRelationBreakdown::default();

    for source in source_paths {
        let source_path = to_real_path_os(source);
        let source_display = source.to_string_lossy();
        let (src_mnt, src_obj_kind) =
            match resolve_source_path(&source_path, requested_mode, &source_display) {
                Ok(v) => v,
                Err(code) => return code,
            };
        if src_obj_kind != SrcObjKind::File {
            log(
                requested_mode,
                "Multiple source path support currently only handles files.",
                LogLevel::Error,
            );
            return 1;
        }

        let src_parent_real =
            realpath_allow_missing(src_mnt.parent().unwrap_or_else(|| Path::new(".")));
        if src_parent_real == dst_real {
            log(
                requested_mode,
                "Multiple source file glob mode requires a different destination directory.",
                LogLevel::Error,
            );
            return 1;
        }

        let Some(src_name) = src_mnt.file_name() else {
            log(
                requested_mode,
                "A source file has no basename.",
                LogLevel::Error,
            );
            return 1;
        };
        let src_name_display = src_name
            .to_str()
            .map(str::to_owned)
            .unwrap_or_else(|| fsx::encode_lossless_path(Path::new(src_name)));
        if !seen_names.insert(src_name.to_os_string()) {
            log(
                requested_mode,
                &format!(
                    "Multiple source paths resolve to the same destination name: {}",
                    src_name_display
                ),
                LogLevel::Error,
            );
            return 1;
        }

        let ps = pre_scan_file(
            devices,
            &src_mnt,
            &dst_mnt,
            DstObjKind::DirExisting,
            true,
            preview_only,
            replace_dest_symlink,
            merge_collision_policy,
            false,
        );
        if !ps.scan_complete {
            log(
                requested_mode,
                "Transfer plan is incomplete; refusing to process this batch.",
                LogLevel::Error,
            );
            return 1;
        }
        planned_bytes = planned_bytes.saturating_add(ps.planned_bytes);
        total_regular_files =
            total_regular_files.saturating_add(ps.total_regular_files.unwrap_or(0));
        add_files = add_files.saturating_add(ps.add_files);
        mod_files = mod_files.saturating_add(ps.mod_files);
        display_change_preview.extend(ps.change_preview);
        source_top_entries.insert(src_name_display.clone());
        file_relation_breakdown.add_assign(ps.file_relation_breakdown);
        if ps.has_planned_changes {
            has_planned_changes = true;
        }
        identities.push((
            src_mnt.symlink_metadata().ok(),
            dst_mnt
                .join(src_mnt.file_name().unwrap())
                .symlink_metadata()
                .ok(),
        ));
        batch_items.push((src_mnt, ps.planned_bytes, ps.has_planned_changes));
    }

    let extras = destination_uncollided_files(devices, &dst_mnt, &seen_names);
    let uncollided_files = extras.files;

    let preview_root_path = Path::new(&dst_display);
    print_preview_root_line(preview_root_path, false, true);
    let empty_extra: HashSet<String> = HashSet::new();
    print_changed_top_preview(
        preview_root_path,
        &display_change_preview,
        &source_top_entries,
        showall,
        &empty_extra,
        &empty_extra,
        &empty_extra,
        &empty_extra,
        tree_trunc,
    );

    println!();
    let file_row = Some((
        add_files,
        mod_files,
        total_regular_files.saturating_sub(add_files.saturating_add(mod_files)),
        uncollided_files,
        if is_move { total_regular_files } else { 0 },
        0,
    ));
    let dir_row = Some((0, 0, 0, 0, 0, 0));
    if preview_only {
        print_preview_counts_table(file_row, dir_row, file_relation_breakdown);
    } else {
        print_counts_table(file_row, dir_row);
    }

    println!();
    println!(
        "Planned transfer bytes: {} ({})",
        format_number(planned_bytes),
        format_bytes_binary(planned_bytes, 2)
    );
    println!();

    if extras.incomplete {
        crate::output::warn_uncollided_incomplete(requested_mode);
    }
    if preview_only {
        return i32::from(extras.incomplete);
    }

    if !use_sudo && has_planned_changes {
        let planned_sources: Vec<PathBuf> = batch_items
            .iter()
            .filter(|(_, _, planned)| *planned)
            .filter_map(|(source, _, _)| {
                fs::symlink_metadata(source)
                    .map(|metadata| (!metadata.file_type().is_symlink()).then(|| source.clone()))
                    .unwrap_or_else(|_| Some(source.clone()))
            })
            .collect();
        let failures = preflight_source_file_reads(&planned_sources);
        if !failures.is_empty() {
            report_source_read_preflight_failures(requested_mode, &failures);
            return NONMUTATING_PREFLIGHT_FAILURE;
        }
    }

    let no_changes_planned = planned_bytes == 0 && !has_planned_changes;
    if no_changes_planned && !is_move {
        log(
            requested_mode,
            &format!("No changes detected; nothing to {}.", requested_mode.word()),
            LogLevel::Info,
        );
        return 0;
    }

    print!("Proceed with {}? [Y/n]: ", requested_mode.word());
    let _ = io::stdout().flush();
    let mut ans = String::new();
    if !matches!(io::stdin().read_line(&mut ans), Ok(n) if n > 0) {
        return 1;
    }
    let ans = ans.trim().to_lowercase();
    if ans != "y" && ans != "yes" && !ans.is_empty() {
        return 1;
    }

    if !use_sudo {
        for ((src, _, _), (old, prior_target)) in batch_items.iter().zip(&identities) {
            let dest = dst_mnt.join(src.file_name().unwrap());
            let safe_target = match (prior_target, dest.symlink_metadata()) {
                (Some(before), Ok(after)) => super::rename::unchanged(before, &after),
                (None, Err(err)) => err.kind() == io::ErrorKind::NotFound,
                _ => false,
            };
            if !safe_target
                || !old
                    .as_ref()
                    .zip(src.symlink_metadata().ok().as_ref())
                    .is_some_and(|(before, after)| super::rename::unchanged(before, after))
            {
                log(
                    requested_mode,
                    "Batch source or destination changed after preview.",
                    LogLevel::Error,
                );
                return 1;
            }
        }
    }
    if no_changes_planned && is_move {
        log(
            requested_mode,
            "Destination already has matching files; source files will be removed to complete move.",
            LogLevel::Info,
        );
        log(requested_mode, "Starting cleanup", LogLevel::Info);
        let start_ts = Instant::now();
        let cleanup_start = Instant::now();
        let mut removed = DeleteCleanupOutcome::default();
        let mut flush_targets: HashSet<PathBuf> = HashSet::new();

        for (src_mnt, _, _) in &batch_items {
            let src = src_mnt.as_path();
            let src_lmd = match fs::symlink_metadata(src) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let src_name = match src.file_name() {
                Some(v) => v,
                None => continue,
            };
            let dst = dst_mnt.join(src_name);
            let same = regular_files_equal(src, &dst).unwrap_or(false);
            if same && remove_single_file(src, &src_lmd, use_sudo, requested_mode) {
                removed.files = removed.files.saturating_add(1);
                removed.bytes = removed
                    .bytes
                    .saturating_add(if src_lmd.file_type().is_symlink() {
                        0
                    } else {
                        src_lmd.len()
                    });
                if let Some(parent) = src.parent() {
                    flush_targets.insert(realpath_allow_missing(parent));
                }
            }
        }
        let cleanup_elapsed_s = cleanup_start.elapsed().as_secs_f64();
        let mut cleanup_flush_elapsed_s = 0.0f64;
        let mut cleanup_flush_bytes_total: u64 = 0;
        for target in flush_targets {
            let flush = flush_source_cleanup_writes(devices, &target, use_sudo, requested_mode);
            removed.success &= flush.ok;
            cleanup_flush_elapsed_s += flush.elapsed_s;
            if let Some(b) = flush.flushed_bytes {
                cleanup_flush_bytes_total = cleanup_flush_bytes_total.saturating_add(b);
            }
        }
        if !removed.success || removed.files != batch_items.len() as u64 {
            log(
                requested_mode,
                "Batch move cleanup incomplete.",
                LogLevel::Error,
            );
            return 1;
        }
        log(requested_mode, "Cleanup complete.", LogLevel::Info);
        log_transfer_complete(requested_mode);
        let cleanup_bps = if cleanup_elapsed_s > 0.0 {
            removed.bytes as f64 / cleanup_elapsed_s.max(1e-6)
        } else {
            0.0
        };
        let cleanup_flush_bps = if cleanup_flush_elapsed_s > 0.0 {
            cleanup_flush_bytes_total as f64 / cleanup_flush_elapsed_s.max(1e-6)
        } else {
            0.0
        };
        print_copy_duration_summary(
            0.0,
            0.0,
            0.0,
            0.0,
            Some((
                cleanup_elapsed_s,
                cleanup_bps,
                cleanup_flush_elapsed_s,
                cleanup_flush_bps,
            )),
            start_ts.elapsed().as_secs_f64(),
        );
        return 0;
    }

    if is_move && !use_sudo {
        let mut rename_plan: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(batch_items.len());
        let mut can_batch_fast_rename = true;
        for (src_mnt, _, _) in &batch_items {
            let src_name = match src_mnt.file_name() {
                Some(v) => v,
                None => {
                    can_batch_fast_rename = false;
                    break;
                }
            };
            let rename_target = dst_mnt.join(src_name);
            if !can_fast_rename_same_fs(src_mnt, &rename_target)
                || !rename_target
                    .symlink_metadata()
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
                || rename_target == *src_mnt
            {
                can_batch_fast_rename = false;
                break;
            }
            rename_plan.push((src_mnt.clone(), rename_target));
        }
        if can_batch_fast_rename {
            for (n, (src_mnt, rename_target)) in rename_plan.iter().enumerate() {
                if let Err(err) = super::rename::no_replace(src_mnt, rename_target) {
                    if n != 0 || err.kind() == io::ErrorKind::AlreadyExists {
                        if n != 0 && !flush_batch_parents(&dst_mnt, &rename_plan[..n]) {
                            log(
                                requested_mode,
                                "Partial batch directory flush failed.",
                                LogLevel::Error,
                            );
                        }
                        log(
                            requested_mode,
                            &format!("Batch rename stopped after {n} entries; no retry: {err}"),
                            LogLevel::Error,
                        );
                        return 1;
                    }
                    can_batch_fast_rename = false;
                    break;
                }
            }
            if can_batch_fast_rename {
                if !flush_batch_parents(&dst_mnt, &rename_plan) {
                    log(
                        requested_mode,
                        "Batch rename completed but directory flush failed.",
                        LogLevel::Error,
                    );
                    return 1;
                }
                log(
                    requested_mode,
                    &format!(
                        "Fast-path rename on same filesystem (batch): moved {} files into {}",
                        rename_plan.len(),
                        dst_mnt.display()
                    ),
                    LogLevel::Info,
                );
                println!();
                log_transfer_complete(requested_mode);
                return 0;
            }
        }
    }

    let backend = if use_sudo {
        TransferBackend::Rsync
    } else {
        TransferBackend::Rust
    };
    let start_ts = Instant::now();
    let mut summary = super::Summary::default();
    let batch_progress_snapshot: Option<ProgressSnapshot>;
    let completed_batch_items: Vec<(PathBuf, u64)>;

    if matches!(backend, TransferBackend::Rust) {
        let media = batch_media_kind(
            devices,
            std::iter::once(dst_mnt.as_path())
                .chain(batch_items.iter().map(|(source, _, _)| source.as_path())),
        );
        configure_rayon_threads_for_media(media, batch_items.len());
        let transfer = run_rust_file_batch(
            devices,
            &batch_items,
            &dst_mnt,
            planned_bytes,
            media,
            replace_dest_symlink,
            merge_collision_policy,
            requested_mode,
            verify,
        );
        summary.transfer(&transfer);
        if transfer.rc != 0 {
            log(
                requested_mode,
                &format!(
                    "{} failed: transfer exited with status {}.",
                    requested_mode.word_cap(),
                    transfer.rc
                ),
                LogLevel::Error,
            );
            return 1;
        }
        batch_progress_snapshot = transfer.progress_snapshot;
        completed_batch_items = batch_items
            .into_iter()
            .map(|(source, bytes, _)| (source, bytes))
            .collect();
    } else {
        let source_args: Vec<OsString> = batch_items
            .iter()
            .map(|(source, _, _)| source.as_os_str().to_os_string())
            .collect();
        let transfer = run_rsync_transfer_sources(
            devices,
            &source_args,
            dst_mnt.as_os_str(),
            planned_bytes,
            use_sudo,
            false,
            RsyncCollisionPolicy::for_mode(requested_mode),
        );
        summary.transfer(&transfer);
        if transfer.rc != 0 {
            log(
                requested_mode,
                &format!(
                    "{} failed: transfer exited with status {}.",
                    requested_mode.word_cap(),
                    transfer.rc
                ),
                LogLevel::Error,
            );
            return 1;
        }
        batch_progress_snapshot = transfer.progress_snapshot;
        completed_batch_items = batch_items
            .into_iter()
            .map(|(source, bytes, _)| (source, bytes))
            .collect();
    }

    let flush_stats = flush_destination_writes(
        devices,
        &dst_mnt,
        use_sudo,
        requested_mode,
        batch_progress_snapshot,
    );
    summary.flush(flush_stats);

    if !flush_stats.ok {
        log(
            requested_mode,
            "Destination flush failed; refusing source cleanup.",
            LogLevel::Error,
        );
        return 1;
    }
    if is_move {
        for (src_mnt, item_planned_bytes) in completed_batch_items {
            let cleanup = run_move_cleanup_phase(
                devices,
                &src_mnt,
                &dst_mnt,
                SrcObjKind::File,
                false,
                false,
                None,
                false,
                use_sudo,
                requested_mode,
                None,
                item_planned_bytes,
            );
            if !cleanup.success {
                return 1;
            }
            summary.cleanup(cleanup);
        }
    }

    log_transfer_complete(requested_mode);

    summary.print(is_move, start_ts.elapsed().as_secs_f64());
    0
}
