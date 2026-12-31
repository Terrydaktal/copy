use super::*;

const ETA_MIB: f64 = 1024.0 * 1024.0;
const ETA_FALLBACK_FILE_COST_S: f64 = 0.001;
const ETA_FALLBACK_DIR_COST_S: f64 = 0.002;

#[derive(Clone, Copy)]
pub(super) struct EtaLinearCost {
    pub(super) theta: [f64; 2],
    pub(super) covariance: [[f64; 2]; 2],
    pub(super) noise_var: f64,
    pub(super) observations: f64,
}

impl Default for EtaLinearCost {
    fn default() -> Self {
        Self {
            theta: [0.0; 2],
            covariance: [[10.0, 0.0], [0.0, 10.0]],
            noise_var: 1.0,
            observations: 0.0,
        }
    }
}

impl EtaLinearCost {
    fn basis(count: u64, bytes: u64) -> [f64; 2] {
        [count as f64, bytes as f64 / ETA_MIB]
    }

    fn predict(self, count: u64, bytes: u64) -> f64 {
        let x = Self::basis(count, bytes);
        (self.theta[0] * x[0] + self.theta[1] * x[1]).max(0.0)
    }

    pub(super) fn observe(&mut self, count: u64, bytes: u64, seconds: f64) {
        if count == 0 || !seconds.is_finite() || seconds <= 0.0 {
            return;
        }
        let x = Self::basis(count, bytes);
        let px = [
            self.covariance[0][0] * x[0] + self.covariance[0][1] * x[1],
            self.covariance[1][0] * x[0] + self.covariance[1][1] * x[1],
        ];
        let forgetting = 0.985;
        let denominator = forgetting + x[0] * px[0] + x[1] * px[1];
        if !denominator.is_finite() || denominator <= 0.0 {
            return;
        }
        let gain = [px[0] / denominator, px[1] / denominator];
        let prediction = self.predict(count, bytes);
        let error = seconds - prediction;
        self.theta[0] = (self.theta[0] + gain[0] * error).max(0.0);
        self.theta[1] = (self.theta[1] + gain[1] * error).max(0.0);
        for (row, gain_value) in gain.iter().enumerate() {
            for (col, px_value) in px.iter().enumerate() {
                self.covariance[row][col] =
                    (self.covariance[row][col] - gain_value * px_value) / forgetting;
            }
        }
        self.noise_var = (self.noise_var * 0.98 + error * error * 0.02).clamp(1e-6, 3600.0);
        self.observations += 1.0;
    }

    fn sample(self, count: u64, bytes: u64, rng: &mut EtaRng) -> f64 {
        let mean = self.predict(count, bytes);
        if mean <= 0.0 {
            return 0.0;
        }
        let x = Self::basis(count, bytes);
        let px = [
            self.covariance[0][0] * x[0] + self.covariance[0][1] * x[1],
            self.covariance[1][0] * x[0] + self.covariance[1][1] * x[1],
        ];
        let parameter_var = (x[0] * px[0] + x[1] * px[1]).max(0.0);
        let sigma = (self.noise_var * (1.0 + parameter_var)).sqrt().min(60.0);
        (mean + rng.normal() * sigma).max(0.0)
    }
}

#[derive(Clone, Copy)]
pub(super) struct EtaCostModel {
    pub(super) file: [EtaLinearCost; ETA_FILE_BIN_COUNT],
    pub(super) dirs: EtaLinearCost,
    pub(super) metadata: EtaLinearCost,
}

impl Default for EtaCostModel {
    fn default() -> Self {
        Self {
            file: [EtaLinearCost::default(); ETA_FILE_BIN_COUNT],
            dirs: EtaLinearCost::default(),
            metadata: EtaLinearCost::default(),
        }
    }
}

impl EtaCostModel {
    pub(super) fn observe(&mut self, dt_s: f64, progress: EtaProgressTotals) {
        if dt_s <= 0.0 || !dt_s.is_finite() {
            return;
        }
        let mut active: Vec<(usize, u64, u64, f64)> = Vec::new();
        for idx in 0..ETA_FILE_BIN_COUNT {
            let count = progress.file_bins[idx];
            if count > 0 {
                active.push((
                    idx,
                    count,
                    progress.file_bytes[idx],
                    self.file[idx].predict(count, progress.file_bytes[idx]),
                ));
            }
        }
        if progress.dirs > 0 {
            active.push((
                ETA_FILE_BIN_COUNT,
                progress.dirs,
                0,
                self.dirs.predict(progress.dirs, 0),
            ));
        }
        if progress.metadata > 0 {
            active.push((
                ETA_FILE_BIN_COUNT + 1,
                progress.metadata,
                0,
                self.metadata.predict(progress.metadata, 0),
            ));
        }
        if active.is_empty() {
            return;
        }
        let weight_sum: f64 = active
            .iter()
            .map(|(_, count, bytes, prediction)| {
                prediction.max(*count as f64 + *bytes as f64 / ETA_MIB)
            })
            .sum();
        for (idx, count, bytes, prediction) in active {
            let weight = prediction.max(count as f64 + bytes as f64 / ETA_MIB);
            let seconds = dt_s * weight / weight_sum.max(f64::EPSILON);
            if idx == ETA_FILE_BIN_COUNT {
                self.dirs.observe(count, bytes, seconds);
            } else if idx == ETA_FILE_BIN_COUNT + 1 {
                self.metadata.observe(count, bytes, seconds);
            } else {
                self.file[idx].observe(count, bytes, seconds);
            }
        }
    }

    fn summary_eta(&self, summary: EtaWorkSummary, capacity_bps: f64) -> (f64, f64) {
        let byte_eta =
            summary.file_bytes.iter().copied().sum::<u64>() as f64 / capacity_bps.max(1.0);
        let mut class_eta = 0.0;
        for idx in 0..ETA_FILE_BIN_COUNT {
            let fallback = summary.file_bins[idx] as f64 * ETA_FALLBACK_FILE_COST_S;
            class_eta += self.file[idx]
                .predict(summary.file_bins[idx], summary.file_bytes[idx])
                .max(fallback);
        }
        class_eta += self
            .dirs
            .predict(summary.dirs, 0)
            .max(summary.dirs as f64 * ETA_FALLBACK_DIR_COST_S);
        class_eta += self
            .metadata
            .predict(summary.metadata, 0)
            .max(summary.metadata as f64 * ETA_FALLBACK_FILE_COST_S);
        (byte_eta.max(class_eta), class_eta)
    }

    pub(super) fn remaining_eta_s(
        &self,
        workload: &EtaWorkload,
        progress: EtaProgressTotals,
        capacity_bps: f64,
        remaining_bytes: u64,
    ) -> (f64, f64) {
        let mut producer_eta = remaining_bytes as f64 / capacity_bps.max(1.0);
        let mut class_eta = 0.0;
        workload.for_each_remaining_segment(progress, |summary| {
            let (segment_eta, segment_class_eta) = self.summary_eta(summary, capacity_bps);
            // Completed-file counters retain the full size of in-flight files.
            // Charge only their residual logical bytes, retaining any additional
            // object/metadata cost learned for this segment.
            let segment_byte_eta =
                summary.file_bytes.iter().copied().sum::<u64>() as f64 / capacity_bps.max(1.0);
            producer_eta += (segment_eta - segment_byte_eta).max(0.0);
            class_eta += segment_class_eta;
        });
        (producer_eta, class_eta)
    }

    pub(super) fn sample_summary(
        &self,
        summary: EtaWorkSummary,
        capacity_bps: f64,
        rng: &mut EtaRng,
    ) -> f64 {
        let byte_eta =
            summary.file_bytes.iter().copied().sum::<u64>() as f64 / capacity_bps.max(1.0);
        let mut class_eta = 0.0;
        for idx in 0..ETA_FILE_BIN_COUNT {
            class_eta += self.file[idx]
                .sample(summary.file_bins[idx], summary.file_bytes[idx], rng)
                .max(summary.file_bins[idx] as f64 * ETA_FALLBACK_FILE_COST_S);
        }
        class_eta += self
            .dirs
            .sample(summary.dirs, 0, rng)
            .max(summary.dirs as f64 * ETA_FALLBACK_DIR_COST_S);
        class_eta += self
            .metadata
            .sample(summary.metadata, 0, rng)
            .max(summary.metadata as f64 * ETA_FALLBACK_FILE_COST_S);
        byte_eta.max(class_eta)
    }

    pub(super) fn ordered_pipeline_eta(
        &self,
        workload: &EtaWorkload,
        progress: EtaProgressTotals,
        capacity_bps: f64,
        drain_bps: Option<f64>,
        initial_backlog: u64,
        mut remaining_bytes: u64,
    ) -> f64 {
        let mut producer_elapsed_s = 0.0;
        let mut downstream_queue = initial_backlog as f64;
        workload.for_each_remaining_segment(progress, |summary| {
            let planned_bytes = summary.file_bytes.iter().copied().sum::<u64>();
            let segment_bytes = planned_bytes.min(remaining_bytes);
            remaining_bytes = remaining_bytes.saturating_sub(segment_bytes);
            let segment_elapsed_s = (self.summary_eta(summary, capacity_bps).0
                - planned_bytes as f64 / capacity_bps.max(1.0))
            .max(0.0)
                + segment_bytes as f64 / capacity_bps.max(1.0);
            let segment_bytes = segment_bytes as f64;
            if segment_elapsed_s <= 0.0 || !segment_elapsed_s.is_finite() {
                return;
            }
            if let Some(drain_bps) = drain_bps.filter(|rate| *rate > 0.0) {
                if segment_bytes > 0.0 {
                    downstream_queue += segment_bytes;
                    downstream_queue = (downstream_queue - drain_bps * segment_elapsed_s).max(0.0);
                } else {
                    downstream_queue = (downstream_queue - drain_bps * segment_elapsed_s).max(0.0);
                }
            }
            producer_elapsed_s += segment_elapsed_s;
        });
        producer_elapsed_s
            + drain_bps
                .filter(|rate| *rate > 0.0)
                .map(|rate| downstream_queue / rate)
                .unwrap_or(0.0)
    }

    pub(super) fn confidence(&self) -> f64 {
        let weight: f64 = self
            .file
            .iter()
            .map(|model| model.observations)
            .sum::<f64>()
            + self.dirs.observations
            + self.metadata.observations;
        (1.0 - (-weight / 500.0).exp()).clamp(0.0, 1.0)
    }
}
