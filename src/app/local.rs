//! Local transfer workflow: destination resolution, preview, planning, and execution.

use crate::cli::CliArgs;
use crate::domain::{
    ChangeItem, ChangeKind, DstObjKind, LogLevel, PreScan, SrcObjKind, TransferBackend,
    TransferManifest, TransferMode,
};
use crate::output::{
    build_change_tree, collect_source_top_entries, fmt_mode_word, format_bytes_binary,
    format_number, log, log_transfer_complete, print_changed_top_preview_with_cache,
    print_counts_table, print_preview_counts_table, print_preview_root_line,
    remap_item_under_prefix, remap_path_set_under_prefix, render_showall_tree_to_string_with_cache,
    PreviewCache, ENDC, FAIL,
};
use crate::plan::{
    can_fast_rename_same_fs, count_tree_any, create_destination_parents_path,
    destination_available_bytes, normalize_rel, pre_scan_directory, pre_scan_file,
    realpath_allow_missing, resolve_destination_for_dir_path, resolve_destination_for_file_path,
    resolve_source_path, top_level_rel_component,
};
use crate::runtime::{dev_media_kind, transfer_media_kind};
use crate::transfer::{
    backup_path_with_base, copy_path_to_backup, flush_destination_writes, move_path_for_replace,
    plan_backup_path, prefer_hdd_scheduler_for_paths, preflight_source_file_reads,
    premerge_fast_rename_noncolliding_children, remove_path_recursive,
    report_source_read_preflight_failures, run_move_cleanup_phase, run_rsync_transfer_os,
    run_rust_transfer, run_sync_cleanup_phase, run_test_hook, RsyncCollisionPolicy,
    TransferJournal,
};
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

const NONMUTATING_PREFLIGHT_FAILURE: i32 = 2;

fn display_file_name(name: &OsStr) -> String {
    name.to_str()
        .map(str::to_owned)
        .unwrap_or_else(|| fsx::encode_lossless_path(Path::new(name)))
}

fn transfer_path_arg(path: &Path, trailing_slash: bool) -> OsString {
    let mut argument = path.as_os_str().to_os_string();
    if trailing_slash && !argument.is_empty() {
        argument.push("/");
    }
    argument
}

fn directory_display_path(path: &Path) -> PathBuf {
    PathBuf::from(transfer_path_arg(path, true))
}

#[derive(Clone, Copy)]
pub(crate) struct LocalTransferRequest<'a> {
    pub(crate) args: &'a CliArgs,
    pub(crate) source: &'a Path,
    pub(crate) destination: &'a Path,
    pub(crate) source_input_display: &'a str,
    pub(crate) destination_display: &'a str,
    pub(crate) requested_mode: TransferMode,
    pub(crate) preview_only: bool,
    pub(crate) contents_mode_requested: bool,
    pub(crate) force: bool,
    pub(crate) source_glob_contents: bool,
}

fn planned_regular_source_paths(
    source: &Path,
    source_kind: SrcObjKind,
    manifest: Option<&TransferManifest>,
) -> Vec<PathBuf> {
    match source_kind {
        SrcObjKind::File => fs::symlink_metadata(source)
            .map(|metadata| {
                if metadata.file_type().is_symlink() {
                    Vec::new()
                } else {
                    vec![source.to_path_buf()]
                }
            })
            // Let the open preflight produce the useful error if the source
            // disappeared after it was scanned.
            .unwrap_or_else(|_| vec![source.to_path_buf()]),
        SrcObjKind::Dir => manifest
            .map(|manifest| {
                manifest
                    .copy_files
                    .iter()
                    .filter(|entry| !entry.is_symlink)
                    .map(|entry| {
                        entry.source_path.clone().unwrap_or_else(|| {
                            entry
                                .relative_path
                                .as_deref()
                                .map(|path| source.join(path))
                                .unwrap_or_else(|| source.join(entry.rel.as_ref()))
                        })
                    })
                    .collect()
            })
            .unwrap_or_default(),
    }
}

pub(crate) fn run_local_transfer(request: LocalTransferRequest<'_>) -> i32 {
    if request.preview_only {
        return run_local_transfer_inner(request);
    }

    let mut journal =
        match TransferJournal::begin(request.source, request.destination, request.requested_mode) {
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
    let result = run_local_transfer_inner(request);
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
    } else if let Err(error) = journal.mark("failed") {
        eprintln!("copy: cannot persist failed operation state: {error}");
    }
    result
}

use std::ops::ControlFlow::{self, Break, Continue};
mod resolve;
use resolve::Target;
mod preview;
use preview::Plan;
mod execution;
mod preflight;
mod publication;

fn run_local_transfer_inner(request: LocalTransferRequest<'_>) -> i32 {
    let devices = fsx::storage::Devices::default();
    let target = match resolve::resolve(request) {
        Break(code) => return code,
        Continue(target) => target,
    };
    let plan = match preview::prepare(request, &target, &devices) {
        Break(code) => return code,
        Continue(plan) => plan,
    };
    if let Break(code) = preflight::confirm(request, &target, &plan) {
        return code;
    }
    execution::Job {
        request,
        target,
        plan,
        devices: &devices,
        summary: Default::default(),
    }
    .run()
}
