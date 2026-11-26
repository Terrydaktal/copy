//! Durable local-operation journal for crash and interruption recovery.

use crate::domain::TransferMode;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

mod history;
mod record;
mod storage;

pub(crate) use history::{
    acknowledge_operation_journal, inspect_operation_journal, list_operation_journals,
};
use storage::JournalDirectory;

pub(crate) struct TransferJournal {
    file: File,
    completed: bool,
    sequence: u64,
    directory: JournalDirectory,
    operation_id: String,
}

impl TransferJournal {
    pub(crate) fn begin(source: &Path, destination: &Path, mode: TransferMode) -> io::Result<Self> {
        let sources = [source.to_path_buf()];
        Self::begin_many(&sources, destination, mode)
    }

    pub(crate) fn begin_many(
        sources: &[PathBuf],
        destination: &Path,
        mode: TransferMode,
    ) -> io::Result<Self> {
        let directory = JournalDirectory::open(&journal_directory(), true)?
            .ok_or_else(|| io::Error::other("operation journal directory is unavailable"))?;
        // Retained history is diagnostic evidence, not a prerequisite for an
        // unrelated operation. Unsafe/unreadable history is exposed on demand.
        let _ = history::report_interruptions(&directory);

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let operation_id = format!("{}-{timestamp}", std::process::id());
        let mut file = directory.create_journal(&operation_id)?;
        // The descriptor owns the lease until Drop, including while recording
        // terminal outcomes. A PID can be reused; this lock cannot outlive its FD.
        storage::try_lock(&file)?
            .then_some(())
            .ok_or_else(|| io::Error::other("new operation journal unexpectedly already locked"))?;
        writeln!(file, "version=3")?;
        writeln!(file, "lock=flock")?;
        writeln!(file, "operation_id={operation_id}")?;
        if let Some(boot_id) = record::boot_id() {
            writeln!(file, "owner_boot_id={boot_id}")?;
        }
        if let Some(starttime) = record::process_starttime(std::process::id()) {
            writeln!(file, "owner_starttime={starttime}")?;
        }
        writeln!(
            file,
            "build_git_sha={}",
            fsx::build_info::current(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION")).git_sha
        )?;
        writeln!(file, "started_unix_ms={}", timestamp / 1_000_000)?;
        writeln!(file, "mode={}", mode.word())?;
        for source in sources {
            writeln!(file, "source={}", fsx::encode_lossless_path(source))?;
        }
        writeln!(
            file,
            "destination={}",
            fsx::encode_lossless_path(destination)
        )?;
        writeln!(file, "state=planned")?;
        file.sync_all()?;
        directory.sync()?;
        crash_test_boundary("planned");
        Ok(Self {
            file,
            completed: false,
            sequence: 0,
            directory,
            operation_id,
        })
    }

    pub(crate) fn mark(&mut self, state: &str) -> io::Result<()> {
        self.sequence = self.sequence.saturating_add(1);
        writeln!(self.file, "state={state}")?;
        writeln!(self.file, "transition_sequence={}", self.sequence)?;
        writeln!(
            self.file,
            "transition_unix_ms={}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
        )?;
        self.file.sync_all()?;
        crash_test_boundary(state);
        Ok(())
    }

    pub(crate) fn record_result(&mut self, result: i32) -> io::Result<()> {
        writeln!(self.file, "result={result}")?;
        self.file.sync_all()
    }

    pub(crate) fn complete(mut self) -> io::Result<()> {
        self.mark("complete")?;
        self.completed = true;
        self.directory
            .remove_journal(&self.operation_id, &self.file)
    }

    pub(crate) fn abandon(mut self, reason: &str) -> io::Result<()> {
        self.mark(&format!("aborted:{reason}"))?;
        self.completed = true;
        self.directory
            .remove_journal(&self.operation_id, &self.file)
    }
}

#[cfg(feature = "diagnostic-hooks")]
fn crash_test_boundary(boundary: &str) {
    if std::env::var("COPY_RS_TEST_CRASH_AT").as_deref() == Ok(boundary) {
        // Test-only failpoint: `_exit` deliberately skips destructors so the
        // integration suite observes the same journal state as a hard crash.
        unsafe { nix::libc::_exit(86) }
    }
}

#[cfg(not(feature = "diagnostic-hooks"))]
#[inline(always)]
fn crash_test_boundary(_boundary: &str) {}

impl Drop for TransferJournal {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.file.sync_all();
        }
    }
}

fn journal_directory() -> PathBuf {
    std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state")))
        .unwrap_or_else(|| std::env::temp_dir().join("copy-rs-state"))
        .join("copy-rs")
}

#[cfg(test)]
mod tests;
