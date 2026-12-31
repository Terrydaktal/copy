//! Local Rust-backend transfer execution and worker coordination.
#![allow(clippy::too_many_arguments)]

#[cfg(test)]
mod tests;

use super::content::regular_file_contents_equal;
use super::copy_engine::{
    copy_file_preserve_atomic_with_progress_buffer, copy_hardlink_atomic, copy_symlink_atomic,
    ensure_directory_target, interrupted, preserve_directory_times_tree,
    verify_regular_file_pair_with_buffers, VerificationBuffers,
};
use super::telemetry::{counter_delta, device_io_deltas, proc_io_deltas};
use crate::domain::{
    AtomicEtaProgress, DeviceIoWindow, EtaWorkload, InflightWriteLimiter, LogLevel, MediaKind,
    MergeCollisionPolicy, ProcessIoWindow, ProgressSnapshot, SrcObjKind, TransferManifest,
    TransferMode, TransferOutcome, TransferProgressRates,
};
use crate::output::{
    log, print_transfer_columns_header, print_transfer_progress_bars, TransferEtaEstimator,
};
use crate::plan::{
    map_dir_dest_path, map_dir_dest_relative_path, regular_file_collision_change,
    regular_file_relation_change,
};
use crate::runtime::{
    acquire_file_write_permit, inflight_max_bytes_for_media, symlink_targets_equal,
    transfer_profile_key,
};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn remember_transfer_error(
    errors: &Arc<Mutex<Option<String>>>,
    operation: &str,
    path: &Path,
    error: &io::Error,
) {
    let message = format!("{operation} '{}': {error}", path.display());
    if let Ok(mut slot) = errors.lock() {
        if slot.is_none() {
            *slot = Some(message);
        }
    }
}

type Publication = Mutex<Option<(PathBuf, super::copy_engine::PublishedId)>>;

fn hardlink_publication_groups(manifest: &TransferManifest) -> FxHashMap<(u64, u64), Publication> {
    let mut groups = FxHashMap::default();
    for entry in &manifest.copy_files {
        if entry.can_publish_hardlink() {
            groups
                .entry((entry.dev, entry.ino))
                .or_insert_with(|| Mutex::new(None));
        }
    }
    groups
}

pub(crate) fn run_rust_transfer(
    devices: &fsx::storage::Devices,
    src_path: &Path,
    dst_path: &Path,
    include_root: bool,
    src_obj_kind: SrcObjKind,
    requested_mode: TransferMode,
    planned_bytes: u64,
    manifest: Option<&TransferManifest>,
    media: MediaKind,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    sync_mode: bool,
    verify: bool,
) -> TransferOutcome {
    super::copy_engine::install_interrupt_handler();
    let done = Arc::new(AtomicU64::new(0));
    let transfer_errors = Arc::new(Mutex::new(None::<String>));
    let mut copy_buffer = Vec::new();
    let mut verification_buffers = VerificationBuffers::default();
    let inflight_limiter = inflight_max_bytes_for_media(media)
        .map(InflightWriteLimiter::new)
        .map(Arc::new);
    let eta_workload = manifest
        .map(|m| {
            EtaWorkload::from_manifest(
                m,
                src_obj_kind == SrcObjKind::Dir && include_root,
                media,
                transfer_profile_key(src_path, dst_path),
            )
        })
        .or_else(|| {
            (src_obj_kind == SrcObjKind::File)
                .then(|| {
                    fs::symlink_metadata(src_path).ok().map(|meta| {
                        EtaWorkload::from_file(
                            meta.len(),
                            media,
                            transfer_profile_key(src_path, dst_path),
                        )
                    })
                })
                .flatten()
        });
    let eta_progress = Arc::new(AtomicEtaProgress::default());
    let transfer_start = Instant::now();
    print_transfer_columns_header();
    let io_window_for_avg = ProcessIoWindow::from_pid(std::process::id());
    let io_start_counters = io_window_for_avg.current_totals();
    let device_window_for_avg = Arc::new(DeviceIoWindow::from_local_paths(
        devices, src_path, dst_path,
    ));
    let device_start_totals = device_window_for_avg.current_totals();
    let transfer_start_for_ticker = transfer_start;
    let io_start_counters_for_ticker = io_start_counters;
    let device_start_totals_for_ticker = device_start_totals;
    let device_window_for_ticker = Arc::clone(&device_window_for_avg);
    let eta_workload_for_ticker = eta_workload.clone();
    let eta_progress_for_ticker = Arc::clone(&eta_progress);

    let done_for_ticker = Arc::clone(&done);
    let io_rates_shared = Arc::new(Mutex::new(TransferProgressRates::default()));
    let io_rates_for_ticker = Arc::clone(&io_rates_shared);
    let (ticker_stop_tx, ticker_stop_rx) = mpsc::channel::<()>();
    let ticker = thread::spawn(move || {
        let mut io_window = ProcessIoWindow::from_pid(std::process::id());
        let _ = io_window.sample();
        let device_window = device_window_for_ticker;
        let mut last_device_totals = device_start_totals_for_ticker;
        let mut last_device_at = transfer_start_for_ticker;
        let mut last_done_bytes: u64 = 0;
        let mut last_done_at = transfer_start_for_ticker;
        let mut eta_estimator = TransferEtaEstimator::default();
        loop {
            match ticker_stop_rx.recv_timeout(Duration::from_millis(200)) {
                Ok(_) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let now = Instant::now();
                    let done_bytes = done_for_ticker.load(Ordering::Relaxed);
                    let mut io_rates = io_window.sample();
                    let dt = now.duration_since(last_done_at).as_secs_f64().max(1e-6);
                    io_rates.write_all_bps =
                        Some(done_bytes.saturating_sub(last_done_bytes) as f64 / dt);
                    last_done_bytes = done_bytes;
                    last_done_at = now;
                    let io_delta =
                        proc_io_deltas(io_start_counters_for_ticker, io_window.last_counters);
                    let device_now_totals = device_window.current_totals();
                    let device_delta =
                        device_io_deltas(device_start_totals_for_ticker, device_now_totals);
                    let dt_dev = now.duration_since(last_device_at).as_secs_f64().max(1e-6);
                    io_rates.read_complete_bps =
                        counter_delta(last_device_totals.0, device_now_totals.0)
                            .map(|v| v as f64 / dt_dev);
                    io_rates.write_complete_bps =
                        counter_delta(last_device_totals.1, device_now_totals.1)
                            .map(|v| v as f64 / dt_dev);
                    last_device_totals = device_now_totals;
                    last_device_at = now;
                    if let Ok(mut g) = io_rates_for_ticker.lock() {
                        *g = io_rates;
                    }
                    print_transfer_progress_bars(
                        now.duration_since(transfer_start_for_ticker).as_secs_f64(),
                        planned_bytes,
                        Some(done_bytes),
                        "Transfer",
                        io_rates,
                        io_delta,
                        device_delta,
                        eta_workload_for_ticker.clone(),
                        Some(eta_progress_for_ticker.snapshot()),
                        Some(&mut eta_estimator),
                        false,
                        false,
                    );
                }
            }
        }
    });

    macro_rules! finish_transfer {
        ($rc:expr) => {{
            let transfer_rc = if interrupted() { 130 } else { $rc };
            let final_done = done.load(Ordering::Relaxed);
            let elapsed = transfer_start.elapsed().as_secs_f64().max(1e-6);
            let io_end_totals = io_window_for_avg.current_totals();
            let io_delta = proc_io_deltas(io_start_counters, io_end_totals);
            let device_end_totals = device_window_for_avg.current_totals();
            let device_delta = device_io_deltas(device_start_totals, device_end_totals);
            let mut final_io_rates = io_rates_shared.lock().map(|g| *g).unwrap_or_default();
            if final_io_rates.write_all_bps.is_none() {
                final_io_rates.write_all_bps = Some(final_done as f64 / elapsed);
            }
            if final_io_rates.rchar_bps.is_none() {
                final_io_rates.rchar_bps = io_delta.rchar.map(|v| v as f64 / elapsed);
            }
            if final_io_rates.wchar_bps.is_none() {
                final_io_rates.wchar_bps = io_delta.wchar.map(|v| v as f64 / elapsed);
            }
            if final_io_rates.read_bytes_bps.is_none() {
                final_io_rates.read_bytes_bps = io_delta.read_bytes.map(|v| v as f64 / elapsed);
            }
            if final_io_rates.write_bytes_bps.is_none() {
                final_io_rates.write_bytes_bps = io_delta.write_bytes.map(|v| v as f64 / elapsed);
            }
            if final_io_rates.read_complete_bps.is_none() {
                final_io_rates.read_complete_bps =
                    device_delta.read_complete.map(|v| v as f64 / elapsed);
            }
            if final_io_rates.write_complete_bps.is_none() {
                final_io_rates.write_complete_bps =
                    device_delta.write_complete.map(|v| v as f64 / elapsed);
            }
            let _ = ticker_stop_tx.send(());
            let _ = ticker.join();
            print_transfer_progress_bars(
                elapsed,
                planned_bytes,
                Some(final_done),
                "Transfer",
                final_io_rates,
                io_delta,
                device_delta,
                eta_workload.clone(),
                Some(eta_progress.snapshot()),
                None,
                true,
                false,
            );
            if let Ok(guard) = transfer_errors.lock() {
                if let Some(detail) = guard.as_deref() {
                    log(
                        requested_mode,
                        &format!("Rust backend failure: {detail}"),
                        LogLevel::Error,
                    );
                }
            }
            return TransferOutcome {
                rc: transfer_rc,
                bytes_done: final_done,
                elapsed_s: elapsed,
                progress_snapshot: Some(ProgressSnapshot {
                    elapsed_s: elapsed,
                    planned_bytes,
                    write_all_total: Some(final_done),
                    phase_label: "Transfer",
                    rates: final_io_rates,
                    proc_deltas: io_delta,
                    device_deltas: device_delta,
                    eta_workload: eta_workload.clone(),
                    eta_progress: Some(eta_progress.snapshot()),
                }),
            };
        }};
    }

    match src_obj_kind {
        SrcObjKind::File => {
            let src = src_path;
            let mut dst_buf = dst_path.to_path_buf();
            let dst_is_symlink = fs::symlink_metadata(&dst_buf)
                .map(|md| md.file_type().is_symlink())
                .unwrap_or(false);
            if dst_buf.is_dir() && !(replace_dest_symlink && dst_is_symlink) {
                let src_name = match src.file_name() {
                    Some(v) => v,
                    None => finish_transfer!(1),
                };
                dst_buf = dst_buf.join(src_name);
            }
            let dst = dst_buf.as_path();
            let src_lmd = match fs::symlink_metadata(src) {
                Ok(v) => v,
                Err(err) => {
                    remember_transfer_error(&transfer_errors, "read source metadata", src, &err);
                    finish_transfer!(1);
                }
            };
            if src_lmd.file_type().is_symlink() {
                let needs_copy = !symlink_targets_equal(src, dst);
                if needs_copy {
                    if let Err(err) = copy_symlink_atomic(src, dst) {
                        remember_transfer_error(&transfer_errors, "copy symlink", src, &err);
                        finish_transfer!(1);
                    }
                }
                eta_progress.mark_file(0);
                if let Some(workload) = eta_workload.as_ref() {
                    workload.mark_operation(0);
                }
                finish_transfer!(0);
            }
            let src_meta = match fs::metadata(src) {
                Ok(v) => v,
                Err(err) => {
                    remember_transfer_error(&transfer_errors, "read source metadata", src, &err);
                    finish_transfer!(1);
                }
            };
            let src_mtime = src_meta.modified().ok();
            let dst_lmd = fs::symlink_metadata(dst).ok();
            if dst_lmd
                .as_ref()
                .map(|meta| meta.file_type().is_dir())
                .unwrap_or(false)
                && !sync_mode
            {
                let err = io::Error::new(io::ErrorKind::IsADirectory, "Is a directory");
                remember_transfer_error(&transfer_errors, "copy file", dst, &err);
                finish_transfer!(1);
            }
            let dst_is_symlink = dst_lmd
                .as_ref()
                .map(|md| md.file_type().is_symlink())
                .unwrap_or(false);
            let dst_exists = dst_lmd.is_some();
            let dst_meta = if replace_dest_symlink && dst_is_symlink {
                None
            } else {
                fs::metadata(dst).ok()
            };
            let dst_size = dst_meta.as_ref().map(|m| m.len());
            let dst_mtime = dst_meta.as_ref().and_then(|m| m.modified().ok());
            let dst_mtime = if merge_collision_policy.predicates.newer {
                dst_mtime
            } else {
                crate::plan::comparison_mtime(
                    || src.to_owned(),
                    dst,
                    src_meta.len(),
                    src_mtime,
                    dst_size,
                    dst_mtime,
                )
            };
            let mut needs_copy = regular_file_collision_change(
                merge_collision_policy,
                src_meta.len(),
                src_mtime,
                dst_exists,
                dst_size,
                dst_mtime,
            )
            .is_some();
            if !needs_copy
                && merge_collision_policy.requires_content_identity_check()
                && dst_exists
                && !dst_is_symlink
            {
                match regular_file_contents_equal(src, dst) {
                    Ok(equal) => needs_copy = !equal,
                    Err(err) => {
                        remember_transfer_error(
                            &transfer_errors,
                            "compare file contents",
                            src,
                            &err,
                        );
                        finish_transfer!(1);
                    }
                }
            }
            if needs_copy {
                let _permit =
                    acquire_file_write_permit(inflight_limiter.as_ref(), src_meta.len(), media);
                let copy_result = copy_file_preserve_atomic_with_progress_buffer(
                    src,
                    dst,
                    media,
                    &mut copy_buffer,
                    dst_is_symlink && !replace_dest_symlink,
                    verify.then_some(&mut verification_buffers),
                    |n| {
                        done.fetch_add(n, Ordering::Relaxed);
                    },
                );
                if let Err(err) = copy_result {
                    remember_transfer_error(&transfer_errors, "copy file", src, &err);
                    finish_transfer!(1);
                }
            }
            if verify && !needs_copy {
                if let Err(err) =
                    verify_regular_file_pair_with_buffers(src, dst, &mut verification_buffers)
                {
                    remember_transfer_error(&transfer_errors, "verify file", src, &err);
                    finish_transfer!(1);
                }
            }
            eta_progress.mark_file(src_meta.len());
            if let Some(workload) = eta_workload.as_ref() {
                workload.mark_operation(0);
            }
        }
        SrcObjKind::Dir => {
            let Some(m) = manifest else {
                remember_transfer_error(
                    &transfer_errors,
                    "load transfer plan",
                    src_path,
                    &io::Error::other("missing directory manifest"),
                );
                finish_transfer!(1);
            };
            let src_root = src_path;
            let dst_base = dst_path;
            let Some(src_base) = src_root.file_name() else {
                finish_transfer!(1);
            };

            if include_root {
                let target = dst_base.join(src_base);
                if let Err(err) = ensure_directory_target(&target, sync_mode) {
                    remember_transfer_error(
                        &transfer_errors,
                        "create destination directory",
                        &target,
                        &err,
                    );
                    finish_transfer!(1);
                }
                eta_progress.mark_dir();
                if let Some(workload) = eta_workload.as_ref() {
                    workload.mark_operation(0);
                }
            } else if let Err(err) = ensure_directory_target(dst_base, sync_mode) {
                remember_transfer_error(
                    &transfer_errors,
                    "create destination directory",
                    dst_base,
                    &err,
                );
                finish_transfer!(1);
            }

            for (dir_index, relative) in m.dirs.iter().enumerate() {
                let dst_dir =
                    map_dir_dest_relative_path(include_root, src_base, relative, dst_base);
                if let Err(err) = ensure_directory_target(&dst_dir, sync_mode) {
                    remember_transfer_error(
                        &transfer_errors,
                        "create destination directory",
                        &dst_dir,
                        &err,
                    );
                    finish_transfer!(1);
                }
                eta_progress.mark_dir();
                if let Some(workload) = eta_workload.as_ref() {
                    workload.mark_operation(usize::from(include_root) + dir_index);
                }
            }
            let hardlink_groups = hardlink_publication_groups(m);
            let copy_one =
                |(buffer, verification): &mut (Vec<u8>, VerificationBuffers),
                 (file_index, entry): (usize, &crate::domain::ManifestFileEntry)| {
                    let src_file = entry.source_path.clone().unwrap_or_else(|| {
                        entry
                            .relative_path
                            .as_deref()
                            .map(|path| src_root.join(path))
                            .unwrap_or_else(|| src_root.join(entry.rel.as_ref()))
                    });
                    let exact_relative_path = entry
                        .relative_path
                        .as_deref()
                        .or_else(|| src_file.strip_prefix(src_root).ok());
                    let dst_item = exact_relative_path
                        .map(|relative_path| {
                            map_dir_dest_relative_path(
                                include_root,
                                src_base,
                                relative_path,
                                dst_base,
                            )
                        })
                        .unwrap_or_else(|| {
                            map_dir_dest_path(include_root, src_base, &entry.rel, dst_base)
                        });
                    let src_md = match fs::symlink_metadata(&src_file) {
                        Ok(md) => md,
                        Err(err) => {
                            remember_transfer_error(
                                &transfer_errors,
                                "read source metadata",
                                &src_file,
                                &err,
                            );
                            return false;
                        }
                    };
                    let dst_lmd = match dst_item.symlink_metadata() {
                        Ok(_) if entry.destination_new => {
                            remember_transfer_error(
                                &transfer_errors,
                                "check destination",
                                &dst_item,
                                &io::Error::other("destination appeared after preview"),
                            );
                            return false;
                        }
                        Ok(md) => Some(md),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                        Err(e) => {
                            remember_transfer_error(
                                &transfer_errors,
                                "read destination metadata",
                                &dst_item,
                                &e,
                            );
                            return false;
                        }
                    };
                    if dst_lmd.as_ref().is_some_and(fs::Metadata::is_dir) && !sync_mode {
                        let err = io::Error::new(io::ErrorKind::IsADirectory, "Is a directory");
                        remember_transfer_error(&transfer_errors, "copy file", &src_file, &err);
                        return false;
                    }
                    if !super::rename::matches_plan(entry, &src_md) {
                        remember_transfer_error(
                            &transfer_errors,
                            "validate source",
                            &src_file,
                            &io::Error::other("source changed after preview"),
                        );
                        return false;
                    }
                    let follows = !entry.is_symlink
                        && !sync_mode
                        && !replace_dest_symlink
                        && dst_lmd.as_ref().is_some_and(fs::Metadata::is_symlink);
                    if follows != entry.follow_destination_link {
                        remember_transfer_error(
                            &transfer_errors,
                            "validate destination",
                            &dst_item,
                            &io::Error::other("destination link changed after preview"),
                        );
                        return false;
                    }
                    let hardlink_key = entry
                        .can_publish_hardlink()
                        .then_some((entry.dev, entry.ino));
                    // Members of one identity wait until its anchor is
                    // published and verified. Independent identities do not
                    // block each other's copy or verification.
                    let mut publication = hardlink_key
                        .and_then(|key| hardlink_groups.get(&key))
                        .map(|group| {
                            group
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                        });
                    if let Some((anchor, id)) =
                        publication.as_ref().and_then(|guard| guard.as_ref())
                    {
                        match copy_hardlink_atomic(
                            anchor,
                            *id,
                            &dst_item,
                            verify.then_some((&src_file as &Path, &mut *verification)),
                        ) {
                            Ok(()) => {
                                eta_progress.mark_file(0);
                                if let Some(workload) = eta_workload.as_ref() {
                                    workload.mark_operation(
                                        usize::from(include_root) + m.dirs.len() + file_index,
                                    );
                                }
                                return true;
                            }
                            Err(err) => {
                                remember_transfer_error(
                                    &transfer_errors,
                                    "create hardlink",
                                    &dst_item,
                                    &err,
                                );
                                return false;
                            }
                        }
                    }
                    if src_md.file_type().is_symlink() {
                        let result = copy_symlink_atomic(&src_file, &dst_item);
                        match result {
                            Ok(()) => {
                                eta_progress.mark_file(0);
                                if let Some(workload) = eta_workload.as_ref() {
                                    workload.mark_operation(
                                        usize::from(include_root) + m.dirs.len() + file_index,
                                    );
                                }
                                true
                            }
                            Err(err) => {
                                remember_transfer_error(
                                    &transfer_errors,
                                    "copy symlink",
                                    &src_file,
                                    &err,
                                );
                                false
                            }
                        }
                    } else if src_md.is_file() {
                        let src_mtime = src_md.modified().ok();
                        let dst_is_symlink = dst_lmd
                            .as_ref()
                            .map(|md| md.file_type().is_symlink())
                            .unwrap_or(false);
                        let dst_exists = dst_lmd.is_some();
                        let dst_is_regular_file = dst_lmd
                            .as_ref()
                            .map(|md| md.file_type().is_file())
                            .unwrap_or(false);
                        let dst_meta = if !dst_is_symlink {
                            dst_lmd
                        } else if replace_dest_symlink {
                            None
                        } else {
                            fs::metadata(&dst_item).ok()
                        };
                        let dst_size = dst_meta.as_ref().map(|m| m.len());
                        let dst_mtime = dst_meta.as_ref().and_then(|m| m.modified().ok());
                        let dst_mtime = if merge_collision_policy.predicates.newer {
                            dst_mtime
                        } else {
                            crate::plan::comparison_mtime(
                                || src_file.to_owned(),
                                &dst_item,
                                src_md.len(),
                                src_mtime,
                                dst_size,
                                dst_mtime,
                            )
                        };
                        let mut needs_copy = if sync_mode {
                            regular_file_relation_change(
                                src_md.len(),
                                src_mtime,
                                dst_is_regular_file,
                                dst_size,
                                dst_mtime,
                            )
                            .is_some()
                        } else {
                            regular_file_collision_change(
                                merge_collision_policy,
                                src_md.len(),
                                src_mtime,
                                dst_exists,
                                dst_size,
                                dst_mtime,
                            )
                            .is_some()
                        };
                        if !needs_copy
                            && !sync_mode
                            && merge_collision_policy.requires_content_identity_check()
                            && dst_is_regular_file
                            && !dst_is_symlink
                        {
                            match regular_file_contents_equal(&src_file, &dst_item) {
                                Ok(equal) => needs_copy = !equal,
                                Err(err) => {
                                    remember_transfer_error(
                                        &transfer_errors,
                                        "compare file contents",
                                        &src_file,
                                        &err,
                                    );
                                    return false;
                                }
                            }
                        }
                        if !needs_copy {
                            if verify {
                                if let Err(err) = verify_regular_file_pair_with_buffers(
                                    &src_file,
                                    &dst_item,
                                    verification,
                                ) {
                                    remember_transfer_error(
                                        &transfer_errors,
                                        "verify file",
                                        &src_file,
                                        &err,
                                    );
                                    return false;
                                }
                            }
                            eta_progress.mark_file(src_md.len());
                            if let Some(workload) = eta_workload.as_ref() {
                                workload.mark_operation(
                                    usize::from(include_root) + m.dirs.len() + file_index,
                                );
                            }
                            return true;
                        }
                        let _permit = acquire_file_write_permit(
                            inflight_limiter.as_ref(),
                            src_md.len(),
                            media,
                        );
                        let result = copy_file_preserve_atomic_with_progress_buffer(
                            &src_file,
                            &dst_item,
                            media,
                            buffer,
                            follows,
                            verify.then_some(&mut *verification),
                            |n| {
                                done.fetch_add(n, Ordering::Relaxed);
                            },
                        );
                        match result {
                            Ok(id) => {
                                if let (Some(guard), Some(id)) = (publication.as_mut(), id) {
                                    **guard = Some((dst_item.clone(), id));
                                }
                                eta_progress.mark_file(src_md.len());
                                if let Some(workload) = eta_workload.as_ref() {
                                    workload.mark_operation(
                                        usize::from(include_root) + m.dirs.len() + file_index,
                                    );
                                }
                                true
                            }
                            Err(err) => {
                                remember_transfer_error(
                                    &transfer_errors,
                                    "copy file",
                                    &src_file,
                                    &err,
                                );
                                false
                            }
                        }
                    } else {
                        true
                    }
                };
            let count = m.copy_files.len();
            let copy_ok = if count <= 1 || (count < 8 && planned_bytes < 1024 * 1024) {
                let mut scratch = (copy_buffer, verification_buffers);
                let mut ok = true;
                for pair in m.copy_files.iter().enumerate() {
                    ok &= copy_one(&mut scratch, pair);
                }
                ok
            } else {
                crate::runtime::configure_rayon_threads_for_media(media, count);
                m.copy_files
                    .par_iter()
                    .enumerate()
                    .map_init(|| (Vec::new(), VerificationBuffers::default()), copy_one)
                    .reduce(|| true, |a, b| a && b)
            };
            if !copy_ok {
                finish_transfer!(1);
            }
            if let Err(err) =
                preserve_directory_times_tree(dst_base, include_root, src_base, &m.dir_times)
            {
                remember_transfer_error(
                    &transfer_errors,
                    "preserve directory metadata",
                    src_root,
                    &err,
                );
                finish_transfer!(1);
            }
            eta_progress.mark_metadata(m.dir_times.len() as u64);
            if let Some(workload) = eta_workload.as_ref() {
                let metadata_start = usize::from(include_root) + m.dirs.len() + m.copy_files.len();
                for index in 0..m.dir_times.len() {
                    workload.mark_operation(metadata_start + index);
                }
            }
        }
    }

    finish_transfer!(0)
}
