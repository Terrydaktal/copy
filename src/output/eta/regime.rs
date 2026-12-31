use super::*;

#[derive(Clone, Copy)]
pub(super) struct EtaWorkSample {
    pub(super) elapsed_s: f64,
    pub(super) bytes: u64,
    pub(super) progress: EtaProgressTotals,
}

#[derive(Clone, Copy)]
struct EtaRegimeHypothesis {
    run_length_s: f64,
    mean_log_bps: f64,
    m2_log_bps: f64,
    observations: f64,
    log_probability: f64,
}

impl EtaRegimeHypothesis {
    fn variance(self) -> f64 {
        if self.observations > 1.0 {
            (self.m2_log_bps / (self.observations - 1.0)).max(0.04 * 0.04)
        } else {
            0.40 * 0.40
        }
    }

    fn observe(self, observation: f64, dt_s: f64, log_probability: f64) -> Self {
        let observations = self.observations + 1.0;
        let delta = observation - self.mean_log_bps;
        let mean_log_bps = self.mean_log_bps + delta / observations;
        let m2_log_bps = self.m2_log_bps + delta * (observation - mean_log_bps);
        Self {
            run_length_s: self.run_length_s + dt_s,
            mean_log_bps,
            m2_log_bps,
            observations,
            log_probability,
        }
    }
}

#[derive(Default)]
pub(super) struct EtaRegimeModel {
    hypotheses: Vec<EtaRegimeHypothesis>,
    pub(super) observations: u64,
    observed_s: f64,
    zero_progress_s: f64,
}

pub(crate) fn log_sum_exp(values: impl IntoIterator<Item = f64>) -> f64 {
    let values: Vec<f64> = values.into_iter().filter(|v| v.is_finite()).collect();
    let max = values.iter().copied().max_by(f64::total_cmp);
    let Some(max) = max else {
        return f64::NEG_INFINITY;
    };
    max + values
        .iter()
        .map(|value| (*value - max).exp())
        .sum::<f64>()
        .ln()
}

pub(crate) fn student_t_log_likelihood(observation: f64, mean: f64, variance: f64) -> f64 {
    const NU: f64 = 4.0;
    let variance = variance.max(0.04 * 0.04);
    let residual = observation - mean;
    -0.5 * variance.ln() - 0.5 * (NU + 1.0) * (1.0 + residual * residual / (NU * variance)).ln()
}

#[derive(Clone, Copy)]
pub(super) struct EtaRng {
    pub(super) state: u64,
}

impl Default for EtaRng {
    fn default() -> Self {
        Self {
            state: 0x9e37_79b9_7f4a_7c15,
        }
    }
}

impl EtaRng {
    fn next_u64(&mut self) -> u64 {
        let mut value = self.state;
        value ^= value << 7;
        value ^= value >> 9;
        value ^= value << 8;
        self.state = value;
        value
    }

    fn uniform(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64 / (1u64 << 53) as f64).clamp(1e-12, 1.0 - 1e-12)
    }

    pub(super) fn normal(&mut self) -> f64 {
        let u1 = self.uniform();
        let u2 = self.uniform();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
    }
}

impl EtaRegimeModel {
    pub(super) fn is_empty(&self) -> bool {
        self.hypotheses.is_empty()
    }

    pub(super) fn observe(&mut self, rate_bps: f64, dt_s: f64) {
        if !rate_bps.is_finite() || rate_bps <= 0.0 || dt_s <= 0.0 {
            return;
        }
        self.observed_s += dt_s;
        let observation = rate_bps.max(1.0).ln();
        self.observations = self.observations.saturating_add(1);
        if self.hypotheses.is_empty() {
            self.hypotheses.push(EtaRegimeHypothesis {
                run_length_s: dt_s,
                mean_log_bps: observation,
                m2_log_bps: 0.0,
                observations: 1.0,
                log_probability: 0.0,
            });
            return;
        }

        let hazard = (1.0 - (-dt_s / 240.0).exp()).clamp(0.0001, 0.5);
        let mut growth = Vec::with_capacity(self.hypotheses.len());
        let mut change_terms = Vec::with_capacity(self.hypotheses.len());
        for hypothesis in self.hypotheses.iter().copied() {
            let likelihood = student_t_log_likelihood(
                observation,
                hypothesis.mean_log_bps,
                hypothesis.variance(),
            );
            growth.push(hypothesis.observe(
                observation,
                dt_s,
                hypothesis.log_probability + (1.0 - hazard).ln() + likelihood,
            ));
            change_terms.push(hypothesis.log_probability + hazard.ln() + likelihood);
        }

        let change_log_probability = log_sum_exp(change_terms);
        let mut next = Vec::with_capacity(growth.len() + 1);
        next.push(EtaRegimeHypothesis {
            run_length_s: dt_s,
            mean_log_bps: observation,
            m2_log_bps: 0.0,
            observations: 1.0,
            log_probability: change_log_probability,
        });
        next.extend(growth);
        let normalizer = log_sum_exp(next.iter().map(|hypothesis| hypothesis.log_probability));
        for hypothesis in &mut next {
            hypothesis.log_probability -= normalizer;
        }
        next.sort_by(|a, b| b.log_probability.total_cmp(&a.log_probability));
        next.truncate(ETA_MAX_REGIME_HYPOTHESES);
        self.hypotheses = next;
    }

    pub(super) fn observe_zero(&mut self, dt_s: f64) {
        if dt_s > 0.0 {
            self.observed_s += dt_s;
            self.zero_progress_s += dt_s;
        }
    }

    pub(super) fn current_rate_bps(&self) -> Option<f64> {
        self.hypotheses
            .first()
            .map(|hypothesis| hypothesis.mean_log_bps.exp())
            .filter(|rate| rate.is_finite() && *rate > 0.0)
    }

    pub(super) fn sample_rate_bps(&self, rng: &mut EtaRng) -> Option<f64> {
        if self.hypotheses.is_empty() {
            return None;
        }
        let draw = rng.uniform();
        let mut cumulative = 0.0;
        let selected = self
            .hypotheses
            .iter()
            .find(|hypothesis| {
                cumulative += hypothesis.log_probability.exp();
                cumulative >= draw
            })
            .unwrap_or(&self.hypotheses[0]);
        Some(
            (selected.mean_log_bps + rng.normal() * selected.variance().sqrt())
                .exp()
                .max(1.0),
        )
    }

    pub(super) fn log_rate_sigma(&self) -> f64 {
        self.hypotheses
            .first()
            .map(|hypothesis| hypothesis.variance().sqrt())
            .unwrap_or(1.0)
            .clamp(0.12, 1.5)
    }

    pub(super) fn zero_probability(&self) -> f64 {
        if self.observed_s <= 0.0 {
            0.0
        } else {
            (self.zero_progress_s / self.observed_s).clamp(0.0, 1.0)
        }
    }
}
