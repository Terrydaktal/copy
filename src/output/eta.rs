mod regime;
use regime::*;
mod cost;
use cost::*;
mod priors;
use priors::*;
#[cfg(test)]
mod tests;

use crate::domain::{
    EtaProgressTotals, EtaWorkSummary, EtaWorkload, MediaKind, TransferProgressRates, ETA_BUCKET_S,
    ETA_FILE_BIN_COUNT, ETA_MAX_REGIME_HYPOTHESES, ETA_SAMPLE_RETENTION_S,
};
use std::collections::VecDeque;

mod throughput;
use throughput::ThroughputWindow;

#[cfg(test)]
mod regression_tests;

#[derive(Clone, Copy, Default)]
pub(crate) struct EtaTelemetry {
    pub(crate) write_bytes: Option<u64>,
    pub(crate) write_complete: Option<u64>,
    pub(crate) read_bytes: Option<u64>,
    pub(crate) read_complete: Option<u64>,
    /// True only when all four counters share one transfer-scoped baseline.
    /// Process I/O and diskstats are different accounting domains and must not
    /// be subtracted to manufacture a backlog.
    pub(crate) aligned_pipeline_counters: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum EtaActivity {
    WarmingUp,
    Active,
    WorkloadBound,
    PipelineBound,
    TransientStall,
    Stalled,
    Complete,
}

impl EtaActivity {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::WarmingUp => "warming-up",
            Self::Active => "active",
            Self::WorkloadBound => "workload-bound",
            Self::PipelineBound => "pipeline-bound",
            Self::TransientStall => "stalled briefly",
            Self::Stalled => "stalled",
            Self::Complete => "complete",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct EtaEstimate {
    pub(crate) p10_s: Option<f64>,
    pub(crate) p50_s: Option<f64>,
    pub(crate) p90_s: Option<f64>,
    pub(crate) confidence: f64,
    pub(crate) activity: EtaActivity,
}

#[derive(Clone, Copy)]
struct EtaPipelineState {
    write_backlog: u64,
    read_backlog: u64,
    write_rate_bps: Option<f64>,
    read_rate_bps: Option<f64>,
}

impl EtaPipelineState {
    fn eta_s(self, remaining_bytes: u64) -> Option<f64> {
        let write_eta = self
            .write_rate_bps
            .map(|rate| self.write_backlog.saturating_add(remaining_bytes) as f64 / rate.max(1.0));
        let read_eta = self
            .read_rate_bps
            .map(|rate| self.read_backlog.saturating_add(remaining_bytes) as f64 / rate.max(1.0));
        write_eta.into_iter().chain(read_eta).max_by(f64::total_cmp)
    }

    fn sampled_eta_s(self, remaining_bytes: u64, rng: &mut EtaRng, log_sigma: f64) -> Option<f64> {
        let sample_rate = |rate: Option<f64>, rng: &mut EtaRng| {
            rate.map(|rate| (rate.ln() + rng.normal() * log_sigma).exp())
        };
        Self {
            write_rate_bps: sample_rate(self.write_rate_bps, rng),
            read_rate_bps: sample_rate(self.read_rate_bps, rng),
            ..self
        }
        .eta_s(remaining_bytes)
    }
}

#[derive(Default)]
pub(crate) struct TransferEtaEstimator {
    samples: VecDeque<(f64, u64)>,
    display_finish_s: Option<f64>,
    last_elapsed_s: Option<f64>,
    last_done: Option<u64>,
    last_model_sample: Option<EtaWorkSample>,
    last_capacity_sample: Option<EtaWorkSample>,
    regime_start_s: f64,
    change_since_s: Option<(f64, f64, bool)>,
    zero_progress_s: f64,
    regime_model: EtaRegimeModel,
    cost_model: EtaCostModel,
    sequential_bps: Option<f64>,
    sequential_weight: f64,
    last_regime_change_s: Option<f64>,
    read_completion_window: ThroughputWindow,
    write_completion_window: ThroughputWindow,
    last_estimate: Option<EtaEstimate>,
    rng: EtaRng,
    prior_loaded: bool,
    prior_media: Option<MediaKind>,
    prior_profile_key: u64,
}

pub(crate) fn rate_over_window(
    samples: &VecDeque<(f64, u64)>,
    start_s: f64,
    now_s: f64,
    window_s: f64,
) -> Option<f64> {
    let cutoff_s = (now_s - window_s).max(start_s);
    let mut first: Option<(f64, u64)> = None;
    for &(t, bytes) in samples.iter().filter(|(t, _)| *t >= start_s) {
        if t <= cutoff_s {
            first = Some((t, bytes));
        } else if first.is_none() {
            first = Some((t, bytes));
            break;
        } else {
            break;
        }
    }
    let last = samples.iter().rev().find(|(t, _)| *t >= start_s).copied()?;
    let first = first?;
    let dt = last.0 - first.0;
    if dt <= 1e-6 {
        return None;
    }
    Some(last.1.saturating_sub(first.1) as f64 / dt)
}

pub(crate) fn median_rate(rates: impl IntoIterator<Item = Option<f64>>) -> Option<f64> {
    let mut values: Vec<f64> = rates
        .into_iter()
        .flatten()
        .filter(|rate| rate.is_finite() && *rate > 0.0)
        .collect();
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    Some(values[values.len() / 2])
}

impl TransferEtaEstimator {
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn update(
        &mut self,
        done: Option<u64>,
        total: u64,
        instant_bps: Option<f64>,
        elapsed_s: f64,
        finalize_line: bool,
        workload: Option<EtaWorkload>,
        progress: Option<EtaProgressTotals>,
    ) -> Option<f64> {
        self.update_with_telemetry(
            done,
            total,
            instant_bps,
            elapsed_s,
            finalize_line,
            workload,
            progress,
            EtaTelemetry::default(),
            TransferProgressRates::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn update_with_telemetry(
        &mut self,
        done: Option<u64>,
        total: u64,
        instant_bps: Option<f64>,
        elapsed_s: f64,
        finalize_line: bool,
        workload: Option<EtaWorkload>,
        progress: Option<EtaProgressTotals>,
        telemetry: EtaTelemetry,
        _rates: TransferProgressRates,
    ) -> Option<f64> {
        if !elapsed_s.is_finite() || elapsed_s < 0.0 {
            return None;
        }
        let done = done?;
        if total == 0 {
            return None;
        }
        let done_clamped = done.min(total);
        let remain = total.saturating_sub(done_clamped);
        if remain == 0 {
            self.last_estimate = Some(EtaEstimate {
                p10_s: Some(0.0),
                p50_s: Some(0.0),
                p90_s: Some(0.0),
                confidence: 1.0,
                activity: EtaActivity::Complete,
            });
            if finalize_line {
                if !cfg!(test) {
                    if let Some(media) = self.prior_media {
                        save_eta_prior(
                            self.prior_profile_key,
                            media,
                            self.cost_model,
                            self.sequential_bps,
                            self.sequential_weight,
                        );
                    }
                }
                *self = Self::default();
            }
            return Some(0.0);
        }

        if self
            .last_elapsed_s
            .map(|previous| elapsed_s < previous)
            .unwrap_or(false)
        {
            *self = Self::default();
        }
        if !self.prior_loaded {
            if let Some(workload) = workload.as_ref() {
                self.prior_loaded = true;
                self.prior_media = Some(workload.media);
                self.prior_profile_key = workload.profile_key;
                if !cfg!(test) {
                    if let Some((cost_model, sequential_bps, sequential_weight)) =
                        load_eta_prior(workload.profile_key, workload.media)
                    {
                        self.cost_model = cost_model;
                        self.sequential_bps = sequential_bps;
                        self.sequential_weight = sequential_weight;
                    }
                }
            }
        }
        let dt = self
            .last_elapsed_s
            .map(|previous| (elapsed_s - previous).max(0.0))
            .unwrap_or(0.0);
        if self.last_done == Some(done_clamped) {
            self.zero_progress_s += dt;
        } else {
            self.zero_progress_s = 0.0;
        }
        self.last_elapsed_s = Some(elapsed_s);
        self.last_done = Some(done_clamped);

        self.samples.push_back((elapsed_s, done_clamped));
        while self
            .samples
            .front()
            .map(|(t, _)| elapsed_s - *t > ETA_SAMPLE_RETENTION_S)
            .unwrap_or(false)
        {
            self.samples.pop_front();
        }
        let current_work_sample = EtaWorkSample {
            elapsed_s,
            bytes: done_clamped,
            progress: progress.unwrap_or_default(),
        };
        if let Some(previous) = self.last_model_sample {
            let model_dt = current_work_sample.elapsed_s - previous.elapsed_s;
            if model_dt >= ETA_BUCKET_S {
                let delta_bytes = current_work_sample.bytes.saturating_sub(previous.bytes);
                let delta_progress = current_work_sample.progress.delta(previous.progress);
                if delta_bytes > 0 {
                    let rate = delta_bytes as f64 / model_dt;
                    self.regime_model.observe(rate, model_dt);
                    let files = delta_progress.file_count();
                    let average_file_size = delta_bytes.checked_div(files).unwrap_or(0);
                    let sequential_sample = if workload.is_some() && progress.is_some() {
                        // A progressing in-flight stream can be arbitrarily
                        // slow. A bytes-per-bucket floor would prevent learning
                        // a genuine sub-4-MiB/s capacity collapse indefinitely.
                        files == 0 || average_file_size >= 1024 * 1024
                    } else {
                        true
                    };
                    // Measure consecutive positive samples across intervening
                    // idle buckets: repeated read/write bursts must learn their
                    // sustained delivery rate, not just the speed of each burst.
                    let capacity_rate = self
                        .last_capacity_sample
                        .and_then(|previous| {
                            let dt = elapsed_s - previous.elapsed_s;
                            (dt > 0.0)
                                .then(|| done_clamped.saturating_sub(previous.bytes) as f64 / dt)
                        })
                        .unwrap_or(rate);
                    self.update_capacity(capacity_rate, sequential_sample, elapsed_s, model_dt);
                    self.last_capacity_sample = Some(current_work_sample);
                    if workload.is_some() && progress.is_some() {
                        self.cost_model.observe(model_dt, delta_progress);
                    }
                } else {
                    self.regime_model.observe_zero(model_dt);
                    if workload.is_some()
                        && progress.is_some()
                        && (delta_progress.file_count() > 0 || delta_progress.dirs > 0)
                    {
                        self.cost_model.observe(model_dt, delta_progress);
                    }
                }
                self.last_model_sample = Some(current_work_sample);
            }
        } else {
            self.last_model_sample = Some(current_work_sample);
            self.last_capacity_sample = Some(current_work_sample);
        }

        // A genuine outage has no known end. Once it resumes, learn from new
        // progress rather than projecting that old outage across all future bytes.
        if self.zero_progress_s >= 5.0 {
            self.last_capacity_sample = Some(current_work_sample);
            self.regime_start_s = elapsed_s;
        }

        if self.zero_progress_s > 0.0 {
            if let Some(finish) = &mut self.display_finish_s {
                *finish += dt;
                if self.zero_progress_s >= 5.0 {
                    self.last_estimate = Some(EtaEstimate {
                        p10_s: None,
                        p50_s: None,
                        p90_s: None,
                        confidence: 0.0,
                        activity: EtaActivity::Stalled,
                    });
                    return None;
                }
                let eta = (*finish - elapsed_s).max(0.0).round();
                self.last_estimate = Some(EtaEstimate {
                    p10_s: Some(eta),
                    p50_s: Some(eta),
                    p90_s: Some(eta),
                    confidence: 0.25,
                    activity: EtaActivity::TransientStall,
                });
                return Some(eta);
            }
        }

        const WARMUP_S: f64 = 5.0;
        let sample_span_s = match (self.samples.front(), self.samples.back()) {
            (Some((first_t, _)), Some((last_t, _))) => (last_t - first_t).max(0.0),
            _ => 0.0,
        };
        let recent_rate = median_rate([
            rate_over_window(&self.samples, self.regime_start_s, elapsed_s, 1.2),
            rate_over_window(&self.samples, self.regime_start_s, elapsed_s, 2.5),
            rate_over_window(&self.samples, self.regime_start_s, elapsed_s, 5.0),
        ])
        .or_else(|| instant_bps.filter(|rate| rate.is_finite() && *rate > 0.0));

        if let Some(rate) = recent_rate {
            if self.regime_model.is_empty() {
                self.regime_model
                    .observe(rate, sample_span_s.max(ETA_BUCKET_S));
            }
        }

        if self.zero_progress_s >= 5.0 {
            self.last_estimate = Some(EtaEstimate {
                p10_s: None,
                p50_s: None,
                p90_s: None,
                confidence: 0.0,
                activity: EtaActivity::Stalled,
            });
            return None;
        }
        if self.zero_progress_s >= 1.5 {
            if let Some(finish) = &mut self.display_finish_s {
                *finish += dt;
                let eta = (*finish - elapsed_s).max(0.0).round();
                self.last_estimate = Some(EtaEstimate {
                    p10_s: Some(eta),
                    p50_s: Some(eta),
                    p90_s: Some(eta),
                    confidence: 0.25,
                    activity: EtaActivity::TransientStall,
                });
                return Some(eta);
            }
            return None;
        }

        let current_rate = recent_rate
            .or_else(|| self.regime_model.current_rate_bps())
            .filter(|rate| rate.is_finite() && *rate > 0.0);
        let rate = match current_rate {
            Some(rate) => rate,
            _ if sample_span_s < WARMUP_S => {
                self.last_estimate = Some(EtaEstimate {
                    p10_s: None,
                    p50_s: None,
                    p90_s: None,
                    confidence: 0.0,
                    activity: EtaActivity::WarmingUp,
                });
                return None;
            }
            _ => return None,
        };

        let capacity_bps = self.sequential_bps.unwrap_or(rate).max(1.0);
        let byte_eta_s = remain as f64 / capacity_bps;
        let (producer_eta_s, class_eta_s) = workload
            .as_ref()
            .zip(progress)
            .map(|(workload, progress)| {
                self.cost_model
                    .remaining_eta_s(workload, progress, capacity_bps, remain)
            })
            .unwrap_or((byte_eta_s, 0.0));
        let pipeline_state = self.pipeline_state(telemetry, elapsed_s);
        let pipeline_stage_eta_s = pipeline_state.and_then(|pipeline| pipeline.eta_s(remain));
        let ordered_pipeline_eta_s = workload.as_ref().zip(progress).zip(pipeline_state).map(
            |((workload, progress), pipeline)| {
                self.cost_model.ordered_pipeline_eta(
                    workload,
                    progress,
                    capacity_bps,
                    pipeline.write_rate_bps,
                    pipeline.write_backlog,
                    remain,
                )
            },
        );
        let pipeline_eta_s = pipeline_stage_eta_s
            .into_iter()
            .chain(ordered_pipeline_eta_s)
            .max_by(f64::total_cmp);
        let model_eta_s = pipeline_eta_s
            .map(|pipeline| producer_eta_s.max(pipeline))
            .unwrap_or(producer_eta_s);
        let model_eta_s = if model_eta_s.is_finite() && model_eta_s > 0.0 {
            model_eta_s
        } else {
            return None;
        };
        let workload_confidence = workload
            .as_ref()
            .zip(progress)
            .map(|_| self.cost_model.confidence())
            .unwrap_or(0.0);
        let pipeline_confidence = if pipeline_eta_s.is_some() { 0.45 } else { 0.0 };
        let confidence = (((1.0 - (-(self.regime_model.observations as f64) / 20.0).exp()) * 0.65
            + workload_confidence * 0.25
            + pipeline_confidence * 0.10)
            * (1.0 - 0.5 * self.regime_model.zero_probability()))
        .clamp(0.0, 1.0);
        let remaining_summary = workload
            .as_ref()
            .zip(progress)
            .map(|(workload, progress)| workload.remaining_ordered(progress));
        let mut forecast_samples = Vec::with_capacity(128);
        for _ in 0..128 {
            let sampled_regime_rate = self.regime_model.sample_rate_bps(&mut self.rng);
            let sampled_capacity = self
                .sequential_bps
                .or(sampled_regime_rate)
                .unwrap_or(rate)
                .max(1.0)
                * (self.rng.normal() * self.regime_model.log_rate_sigma() * 0.35).exp();
            let sampled_producer = remaining_summary
                .map(|summary| {
                    let full_byte_eta =
                        summary.file_bytes.iter().copied().sum::<u64>() as f64 / sampled_capacity;
                    (self
                        .cost_model
                        .sample_summary(summary, sampled_capacity, &mut self.rng)
                        - full_byte_eta)
                        .max(0.0)
                        + remain as f64 / sampled_capacity
                })
                .unwrap_or(remain as f64 / sampled_capacity);
            let sampled_pipeline = pipeline_state.and_then(|pipeline| {
                pipeline.sampled_eta_s(remain, &mut self.rng, self.regime_model.log_rate_sigma())
            });
            forecast_samples.push(
                sampled_producer
                    .max(sampled_pipeline.unwrap_or(0.0))
                    .max(0.0),
            );
        }
        forecast_samples.sort_by(f64::total_cmp);
        let p10_s = forecast_samples
            .get(forecast_samples.len() * 10 / 100)
            .copied()
            .unwrap_or(model_eta_s)
            .min(model_eta_s);
        // Sampling quantifies uncertainty; it must not randomly move the point
        // forecast on every UI tick when the actual transfer has not changed.
        let p50_model_s = model_eta_s;
        let p90_s = forecast_samples
            .get(forecast_samples.len() * 90 / 100)
            .copied()
            .unwrap_or(model_eta_s)
            .max(p50_model_s);
        let workload_bound = class_eta_s > byte_eta_s * 0.25;
        let pipeline_bound = pipeline_eta_s
            .map(|pipeline| pipeline > producer_eta_s * 1.25)
            .unwrap_or(false);
        let activity = if pipeline_bound {
            EtaActivity::PipelineBound
        } else if workload_bound {
            EtaActivity::WorkloadBound
        } else {
            EtaActivity::Active
        };
        let model_finish_s = elapsed_s + model_eta_s;
        let regime_changed = self
            .last_regime_change_s
            .map(|changed| elapsed_s - changed <= 5.0)
            .unwrap_or(false);
        if self.display_finish_s.is_none() {
            self.display_finish_s = Some(model_finish_s);
        } else if let Some(finish) = &mut self.display_finish_s {
            let smoothing_s = if regime_changed {
                0.75
            } else {
                2.0 + 4.0 * (1.0 - confidence)
            };
            let alpha = if dt > 0.0 {
                1.0 - (-dt / smoothing_s).exp()
            } else {
                0.0
            };
            *finish += alpha * (model_finish_s - *finish);
        }

        let displayed_s = self
            .display_finish_s
            .map(|finish| (finish - elapsed_s).max(0.0).round());
        self.last_estimate = Some(EtaEstimate {
            p10_s: Some(p10_s),
            p50_s: Some(p50_model_s),
            p90_s: Some(p90_s),
            confidence,
            activity,
        });
        if finalize_line {
            let result = displayed_s;
            if !cfg!(test) {
                if let Some(media) = self.prior_media {
                    save_eta_prior(
                        self.prior_profile_key,
                        media,
                        self.cost_model,
                        self.sequential_bps,
                        self.sequential_weight,
                    );
                }
            }
            *self = Self::default();
            return result;
        }
        displayed_s
    }

    fn update_capacity(&mut self, rate: f64, sequential_sample: bool, elapsed_s: f64, dt_s: f64) {
        if !sequential_sample || !rate.is_finite() || rate <= 0.0 {
            return;
        }
        let previous = self.sequential_bps;
        let ratio = previous.map(|old| rate / old.max(1.0));
        let candidate_s = ratio.and_then(|ratio| {
            if !(0.125..=8.0).contains(&ratio) {
                Some(3.0)
            } else if !(0.60..=1.67).contains(&ratio) {
                Some(4.0)
            } else {
                None
            }
        });
        let mut regime_changed = false;
        if let Some(required_s) = candidate_s {
            let slowing = ratio.is_some_and(|ratio| ratio < 1.0);
            if self.change_since_s.is_none_or(|(_, required, direction)| {
                direction != slowing || required != required_s
            }) {
                self.change_since_s = Some(((elapsed_s - dt_s).max(0.0), required_s, slowing));
            }
            if self
                .change_since_s
                .map(|(started, required, _)| elapsed_s - started >= required)
                .unwrap_or(false)
            {
                self.regime_start_s = self
                    .change_since_s
                    .map(|(started, _, _)| started)
                    .unwrap_or((elapsed_s - dt_s).max(0.0));
                self.change_since_s = None;
                regime_changed = true;
            }
        } else {
            self.change_since_s = None;
        }

        if regime_changed {
            // A confirmed capacity change invalidates the old cache-backed
            // rate. Do not let the lifetime estimate contaminate the new one.
            self.sequential_bps = Some(rate);
            self.sequential_weight = dt_s;
            self.regime_model = EtaRegimeModel::default();
            self.regime_model.observe(rate, dt_s);
            self.last_regime_change_s = Some(elapsed_s);
        } else if candidate_s.is_none() {
            // Do not drag capacity towards an unconfirmed outlier while also
            // waiting for evidence that it is a sustained change.
            let alpha = 1.0 - (-dt_s / 4.5).exp();
            self.sequential_bps = Some(match self.sequential_bps {
                Some(previous) => previous * (1.0 - alpha) + rate * alpha,
                None => rate,
            });
            self.sequential_weight += dt_s;
        }
    }

    fn pipeline_state(
        &mut self,
        telemetry: EtaTelemetry,
        elapsed_s: f64,
    ) -> Option<EtaPipelineState> {
        if !telemetry.aligned_pipeline_counters {
            // Device-wide physical sectors are not remaining logical bytes:
            // compression, sparse files, reflinks, FUSE and other writers all
            // break that equivalence. Keep those counters in the throughput UI,
            // but never use them as a hard bound on transfer completion time.
            self.read_completion_window = ThroughputWindow::default();
            self.write_completion_window = ThroughputWindow::default();
            return None;
        }
        let write_backlog = if telemetry.aligned_pipeline_counters {
            match (telemetry.write_bytes, telemetry.write_complete) {
                (Some(submitted), Some(completed)) => submitted.saturating_sub(completed),
                _ => 0,
            }
        } else {
            0
        };
        let read_backlog = if telemetry.aligned_pipeline_counters {
            match (telemetry.read_bytes, telemetry.read_complete) {
                (Some(submitted), Some(completed)) => submitted.saturating_sub(completed),
                _ => 0,
            }
        } else {
            0
        };
        let write_rate = self
            .write_completion_window
            .observe(elapsed_s, telemetry.write_complete)
            .filter(|rate| *rate > 0.0);
        let read_rate = self
            .read_completion_window
            .observe(elapsed_s, telemetry.read_complete)
            .filter(|rate| *rate > 0.0);
        let stage = EtaPipelineState {
            write_backlog,
            read_backlog,
            write_rate_bps: write_rate,
            read_rate_bps: read_rate,
        };
        (stage.write_rate_bps.is_some() || stage.read_rate_bps.is_some()).then_some(stage)
    }

    pub(crate) fn last_estimate(&self) -> Option<EtaEstimate> {
        self.last_estimate
    }
}
