//! Transfer backends and operation lifecycle.

mod backup;
mod cleanup;
mod command;
mod content;
mod copy_engine;
mod journal;
mod local;
pub(crate) mod orchestrator;
mod remote;
pub(crate) mod rename;
mod rsync;
mod summary;
mod telemetry;
pub(crate) use summary::Summary;

pub(crate) use backup::{
    backup_path_with_base, copy_path_to_backup, move_path_for_replace, plan_backup_path,
};
pub(crate) use cleanup::remove_path_recursive;
pub(crate) use content::regular_file_contents_equal;
pub(crate) use copy_engine::{
    preflight_source_file_reads, preserve_directory_times_tree, reserve_existing,
    restore_or_retain, run_test_hook,
};
pub(crate) use journal::{
    acknowledge_operation_journal, inspect_operation_journal, list_operation_journals,
    TransferJournal,
};
pub(crate) use local::run_rust_transfer;
pub(crate) use orchestrator::{
    flush_destination_writes, report_source_read_preflight_failures, run_move_cleanup_phase,
    run_multi_source_file_batch, run_sync_cleanup_phase,
};
pub(crate) use remote::run_remote_transfer_mode;
pub(crate) use rename::premerge_fast_rename_noncolliding_children;
pub(crate) use rsync::{run_rsync_transfer_os, RsyncCollisionPolicy};
pub(crate) use telemetry::prefer_hdd_scheduler_for_paths;
