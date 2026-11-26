//! Invocation-local rates for counters with one consistent accounting domain.

use std::collections::VecDeque;

const WINDOW_S: f64 = 10.0;
const MIN_OBSERVATION_S: f64 = 1.0;
const MAX_SAMPLES: usize = 1024;

#[derive(Clone, Copy)]
struct Sample {
    elapsed_s: f64,
    total: u64,
}

/// Arithmetic throughput over at most ten seconds of cumulative observations.
///
/// Zero-byte intervals participate in the rate. A missing/invalid observation
/// breaks continuity rather than borrowing an instantaneous or lifetime rate.
/// Counters must refer to the same byte domain throughout a window.
#[derive(Default)]
pub(super) struct ThroughputWindow {
    samples: VecDeque<Sample>,
}

impl ThroughputWindow {
    pub(super) fn observe(&mut self, elapsed_s: f64, total: Option<u64>) -> Option<f64> {
        let Some(total) = total.filter(|_| elapsed_s.is_finite() && elapsed_s >= 0.0) else {
            self.samples.clear();
            return None;
        };
        let sample = Sample { elapsed_s, total };
        if let Some(previous) = self.samples.back() {
            if elapsed_s < previous.elapsed_s || total < previous.total {
                self.samples.clear();
            } else if elapsed_s == previous.elapsed_s {
                // An unchanged duplicate adds no observation. An increase with
                // no elapsed time cannot be assigned a rate: rebaseline it.
                if total != previous.total {
                    self.samples.clear();
                    self.samples.push_back(sample);
                }
                return None;
            }
        }
        self.samples.push_back(sample);
        let cutoff_s = (elapsed_s - WINDOW_S).max(0.0);
        // Retain the predecessor of the exact window boundary, not merely the
        // first later tick. Its interval permits cadence-independent clipping.
        while self.samples.len() > 2 && self.samples[1].elapsed_s <= cutoff_s {
            self.samples.pop_front();
        }
        if self.samples.len() > MAX_SAMPLES {
            // Normally a 200 ms ticker retains about 52 samples. At pathological
            // sampling frequencies coarsen interior history instead of dropping
            // the boundary or retaining unbounded memory. Both endpoints remain.
            let last = self.samples.len() - 1;
            let mut index = 0;
            self.samples.retain(|_| {
                let keep = index == 0 || index == last || index % 2 == 0;
                index += 1;
                keep
            });
        }
        let first = self.samples.front()?;
        let start_s = first.elapsed_s.max(cutoff_s);
        let duration_s = elapsed_s - start_s;
        if duration_s < MIN_OBSERVATION_S {
            return None;
        }
        // Subtract integer counters before converting to f64 so small progress
        // remains measurable even when a cumulative counter is near u64::MAX.
        let mut bytes = (total - first.total) as f64;
        if first.elapsed_s < start_s {
            let next = self.samples.get(1)?;
            let fraction = (start_s - first.elapsed_s) / (next.elapsed_s - first.elapsed_s);
            bytes -= (next.total - first.total) as f64 * fraction;
        }
        let rate = bytes.max(0.0) / duration_s;
        rate.is_finite().then_some(rate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn close(actual: Option<f64>, expected: f64) {
        let actual = actual.expect("a full observation interval should yield a rate");
        assert!(
            (actual - expected).abs() <= expected.abs().max(1.0) * 1e-10,
            "actual {actual}, expected {expected}"
        );
    }

    #[test]
    fn stable_one_and_twenty_mib_rates_require_a_second_and_stay_exact() {
        for bytes_per_second in [MIB, 20 * MIB] {
            let mut window = ThroughputWindow::default();
            assert_eq!(window.observe(0.0, Some(0)), None);
            assert_eq!(window.observe(0.5, Some(bytes_per_second / 2)), None);
            close(
                window.observe(1.0, Some(bytes_per_second)),
                bytes_per_second as f64,
            );
            for tick in 2..=180 {
                close(
                    window.observe(tick as f64, Some(tick * bytes_per_second)),
                    bytes_per_second as f64,
                );
            }
            assert!(window.samples.len() <= 12);
        }
    }

    #[test]
    fn a_tiny_positive_tick_zero_tick_and_catch_up_burst_do_not_replace_the_rate() {
        let mut window = ThroughputWindow::default();
        let rate = 20 * MIB;
        for tick in 0..=50 {
            let elapsed_s = tick as f64 / 5.0;
            window.observe(elapsed_s, Some(tick * rate / 5));
        }
        let before = window.observe(10.0, Some(10 * rate));
        assert_eq!(
            before, None,
            "duplicate timestamps are not new measurements"
        );
        let tiny = window.observe(10.2, Some(10 * rate + 4096)).unwrap();
        let zero = window.observe(10.4, Some(10 * rate + 4096)).unwrap();
        let burst = window.observe(10.6, Some(53 * rate / 5)).unwrap();
        for observed in [tiny, zero, burst] {
            assert!(observed >= rate as f64 * 0.95 && observed <= rate as f64 * 1.01);
        }
        close(Some(burst), rate as f64);
    }

    #[test]
    fn a_sustained_twenty_to_five_mib_change_settles_after_ten_seconds() {
        let mut window = ThroughputWindow::default();
        for second in 0..=20 {
            window.observe(second as f64, Some(second * 20 * MIB));
        }
        for second in 1..=10 {
            let expected_mib = 20.0 - 1.5 * second as f64;
            close(
                window.observe((20 + second) as f64, Some((400 + 5 * second) * MIB)),
                expected_mib * MIB as f64,
            );
        }
        close(window.observe(31.0, Some(455 * MIB)), 5.0 * MIB as f64);
    }

    #[test]
    fn zero_intervals_are_included_and_sustained_zero_reports_zero() {
        let mut window = ThroughputWindow::default();
        window.observe(0.0, Some(0));
        close(window.observe(10.0, Some(20 * MIB)), 2.0 * MIB as f64);
        close(window.observe(15.0, Some(20 * MIB)), MIB as f64);
        close(window.observe(20.0, Some(20 * MIB)), 0.0);
    }

    #[test]
    fn interpolation_keeps_the_same_rate_across_different_tick_cadences() {
        // The last ten seconds contain 4.65 seconds at 20 MiB/s followed by
        // 5.35 seconds at 5 MiB/s, independently of the observation cadence.
        let expected = (4.65 * 20.0 + 5.35 * 5.0) * MIB as f64 / 10.0;
        for steps in [&[0.2][..], &[0.11, 0.31, 0.07, 0.51][..], &[0.73][..]] {
            let mut window = ThroughputWindow::default();
            let mut elapsed_s: f64 = 0.0;
            let mut index = 0;
            while elapsed_s < 15.35 {
                let bytes = elapsed_s.min(10.0) * 20.0 * MIB as f64
                    + (elapsed_s - 10.0).max(0.0) * 5.0 * MIB as f64;
                window.observe(elapsed_s, Some(bytes.round() as u64));
                elapsed_s += steps[index % steps.len()];
                index += 1;
            }
            let bytes = (10.0 * 20.0 + 5.35 * 5.0) * MIB as f64;
            let actual = window.observe(15.35, Some(bytes.round() as u64)).unwrap();
            assert!(
                (actual - expected).abs() < 0.2,
                "{actual} versus {expected}"
            );
            assert!(window.samples[0].elapsed_s <= 5.35);
            assert!(window.samples[1].elapsed_s > 5.35);
        }
    }

    #[test]
    fn missing_negative_and_nonfinite_observations_break_continuity() {
        for (elapsed_s, total) in [
            (2.0, None),
            (-1.0, Some(2 * MIB)),
            (f64::NAN, Some(2 * MIB)),
            (f64::INFINITY, Some(2 * MIB)),
            (f64::NEG_INFINITY, Some(2 * MIB)),
        ] {
            let mut window = ThroughputWindow::default();
            window.observe(0.0, Some(0));
            close(window.observe(1.0, Some(MIB)), MIB as f64);
            assert_eq!(window.observe(elapsed_s, total), None);
            assert!(window.samples.is_empty());
            assert_eq!(window.observe(3.0, Some(99 * MIB)), None);
            close(window.observe(4.0, Some(100 * MIB)), MIB as f64);
        }
    }

    #[test]
    fn counter_and_clock_rewinds_rebaseline_without_spurious_progress() {
        let mut window = ThroughputWindow::default();
        window.observe(10.0, Some(100 * MIB));
        close(window.observe(11.0, Some(120 * MIB)), 20.0 * MIB as f64);
        assert_eq!(window.observe(12.0, Some(2 * MIB)), None);
        close(window.observe(13.0, Some(3 * MIB)), MIB as f64);
        assert_eq!(window.observe(1.0, Some(90 * MIB)), None);
        close(window.observe(2.0, Some(110 * MIB)), 20.0 * MIB as f64);
    }

    #[test]
    fn duplicate_timestamps_are_not_observations_or_infinite_rate_samples() {
        let mut window = ThroughputWindow::default();
        window.observe(0.0, Some(0));
        close(window.observe(1.0, Some(MIB)), MIB as f64);
        let sample_count = window.samples.len();
        assert_eq!(window.observe(1.0, Some(MIB)), None);
        assert_eq!(window.samples.len(), sample_count);
        close(window.observe(2.0, Some(2 * MIB)), MIB as f64);
        assert_eq!(window.observe(2.0, Some(100 * MIB)), None);
        assert_eq!(window.samples.len(), 1);
        close(window.observe(3.0, Some(101 * MIB)), MIB as f64);
    }

    #[test]
    fn high_frequency_history_is_bounded_without_losing_window_endpoints() {
        let mut window = ThroughputWindow::default();
        for tick in 0..=20_000 {
            let elapsed_s = tick as f64 / 1000.0;
            let rate = window.observe(elapsed_s, Some(tick * 1024));
            assert!(window.samples.len() <= MAX_SAMPLES);
            if elapsed_s >= 1.0 {
                close(rate, 1_024_000.0);
            }
        }
        assert_eq!(window.samples.back().unwrap().elapsed_s, 20.0);
        assert!(window.samples.front().unwrap().elapsed_s <= 10.0);
        assert!(window.samples[1].elapsed_s > 10.0);
    }

    #[test]
    fn small_changes_near_the_counter_limit_keep_integer_precision() {
        let mut window = ThroughputWindow::default();
        let baseline = u64::MAX - 100;
        window.observe(0.0, Some(baseline));
        close(window.observe(1.0, Some(baseline + 7)), 7.0);
        close(window.observe(2.0, Some(baseline + 14)), 7.0);
        close(window.observe(11.0, Some(baseline + 77)), 7.0);
    }
}
