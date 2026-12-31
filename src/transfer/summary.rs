//! Shared accounting for local, staged and batched transfers.
use super::orchestrator::{CleanupPhaseStats, FlushStats};
use crate::domain::TransferOutcome;
use crate::output::print_copy_duration_summary;

#[derive(Default)]
struct Phase {
    bytes: u64,
    seconds: f64,
}

impl Phase {
    fn add(&mut self, bytes: u64, seconds: f64) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.seconds += seconds;
    }
    fn rate(&self) -> f64 {
        if self.seconds > 0.0 {
            self.bytes as f64 / self.seconds
        } else {
            0.0
        }
    }
}

#[derive(Default)]
pub(crate) struct Summary {
    transfer: Phase,
    flush: Phase,
    cleanup: Phase,
    cleanup_flush: Phase,
}

impl Summary {
    pub(crate) fn transfer(&mut self, outcome: &TransferOutcome) {
        self.transfer.add(outcome.bytes_done, outcome.elapsed_s);
    }
    pub(crate) fn flush(&mut self, flush: FlushStats) {
        self.flush
            .add(flush.flushed_bytes.unwrap_or(0), flush.elapsed_s);
    }
    pub(crate) fn cleanup(&mut self, stats: CleanupPhaseStats) {
        self.cleanup
            .add(stats.deleted.bytes, stats.cleanup_elapsed_s);
        self.cleanup_flush.add(
            stats.flush.flushed_bytes.unwrap_or(0),
            stats.flush.elapsed_s,
        );
    }
    pub(crate) fn print(&self, is_move: bool, total_seconds: f64) {
        let cleanup = (is_move || self.cleanup.seconds > 0.0 || self.cleanup_flush.seconds > 0.0)
            .then(|| {
                (
                    self.cleanup.seconds,
                    self.cleanup.rate(),
                    self.cleanup_flush.seconds,
                    self.cleanup_flush.rate(),
                )
            });
        print_copy_duration_summary(
            self.transfer.seconds,
            self.transfer.rate(),
            self.flush.seconds,
            self.flush.rate(),
            cleanup,
            total_seconds,
        );
    }
}
