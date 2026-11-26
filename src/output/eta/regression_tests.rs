//! Physical-schedule oracles for ETA stability. These tests deliberately do not
//! reproduce the estimator's rate filters, regime model, or forecast sampling.
//! All clocks and counters are synthetic; no sleeps, transfer files, or priors
//! are involved. The 20% accuracy budget is chosen before observing results.

use super::{EtaActivity, EtaCostModel, EtaTelemetry, TransferEtaEstimator};
use crate::domain::{EtaProgressTotals, EtaWorkload, MediaKind, TransferProgressRates};
use std::collections::BTreeMap;

const MIB: u64 = 1024 * 1024;
const TOTAL: u64 = 132 * 1024 * MIB;
const BASE_BPS: u64 = 20 * MIB;
const RELATIVE_ERROR: f64 = 0.20;

#[test]
fn aligned_pipeline_producer_and_drain_work_overlap_instead_of_double_counting() {
    let workload = EtaWorkload::from_file(100 * MIB, MediaKind::Other, 0);
    // Producing 100 MiB takes one second. During that same second the drain
    // completes 50 MiB; its remaining 50 MiB then takes one more second.
    let eta = EtaCostModel::default().ordered_pipeline_eta(
        &workload,
        EtaProgressTotals::default(),
        100.0 * MIB as f64,
        Some(50.0 * MIB as f64),
        0,
        100 * MIB,
    );
    assert!((eta - 2.0).abs() < 1e-9, "overlapped pipeline ETA: {eta}");
}

fn constant_remaining(total: u64, done: u64, rate: u64) -> f64 {
    total.saturating_sub(done) as f64 / rate as f64
}

fn assert_accuracy(actual: Option<f64>, expected: f64, context: &str) -> f64 {
    let actual = actual.unwrap_or_else(|| panic!("missing ETA: {context}"));
    assert!(
        actual.is_finite() && actual >= 0.0,
        "invalid ETA {actual}: {context}"
    );
    // One extra second permits final integer-second display rounding.
    let allowance = expected * RELATIVE_ERROR + 1.0;
    assert!(
        (actual - expected).abs() <= allowance,
        "ETA {actual}s differs from physical oracle {expected}s by more than {allowance}s: {context}"
    );
    actual
}

fn assert_forecast_finite_and_ordered(estimator: &TransferEtaEstimator, context: &str) {
    let estimate = estimator
        .last_estimate()
        .expect("forecast after active progress");
    let (p10, p50, p90) = (
        estimate.p10_s.expect("P10"),
        estimate.p50_s.expect("P50"),
        estimate.p90_s.expect("P90"),
    );
    assert!(
        [p10, p50, p90]
            .into_iter()
            .all(|value| value.is_finite() && value >= 0.0),
        "nonfinite forecast: {context}"
    );
    assert!(p10 <= p50 && p50 <= p90, "unordered forecast: {context}");
    assert!(
        estimate.confidence.is_finite() && (0.0..=1.0).contains(&estimate.confidence),
        "invalid confidence: {context}"
    );
}

fn logical_tick(
    estimator: &mut TransferEtaEstimator,
    elapsed_s: f64,
    done: u64,
    rate: Option<f64>,
    workload: Option<&EtaWorkload>,
) -> Option<f64> {
    estimator.update_with_telemetry(
        Some(done),
        TOTAL,
        rate,
        elapsed_s,
        false,
        workload.cloned(),
        workload.map(|_| EtaProgressTotals::default()),
        EtaTelemetry::default(),
        TransferProgressRates::default(),
    )
}

#[derive(Clone, Copy, Debug)]
enum DeviceChannels {
    Read,
    Write,
    Both,
}

impl DeviceChannels {
    fn includes_read(self) -> bool {
        matches!(self, Self::Read | Self::Both)
    }

    fn includes_write(self) -> bool {
        matches!(self, Self::Write | Self::Both)
    }
}

#[test]
fn unaligned_device_dips_do_not_extrapolate_all_remaining_logical_bytes() {
    // Device-wide diskstats and per-process counters do not share an accounting
    // domain. They cannot establish a transfer backlog. Logical bytes continue
    // at 20 MiB/s throughout this schedule, so its exact oracle is remaining/rate.
    for channels in [
        DeviceChannels::Read,
        DeviceChannels::Write,
        DeviceChannels::Both,
    ] {
        for dip_rate in [Some(256.0 * 1024.0), Some(0.0), None] {
            for dip_ticks in [1_u64, 5, 10] {
                let mut estimator = TransferEtaEstimator::default();
                let mut physical_bytes = 0.0;
                let mut previous_s = 0.0;
                let schedule = (0..=60).map(|second| (second as f64, false)).chain(
                    (1..=dip_ticks + 30).map(|tick| (60.0 + tick as f64 / 5.0, tick <= dip_ticks)),
                );
                for (elapsed_s, dipping) in schedule {
                    let device_rate = if dipping {
                        dip_rate
                    } else {
                        Some(BASE_BPS as f64)
                    };
                    physical_bytes += device_rate.unwrap_or(0.0) * (elapsed_s - previous_s);
                    previous_s = elapsed_s;
                    let done = (elapsed_s * BASE_BPS as f64) as u64;
                    let counter = device_rate.map(|_| physical_bytes as u64);
                    let eta = estimator.update_with_telemetry(
                        Some(done),
                        TOTAL,
                        Some(BASE_BPS as f64),
                        elapsed_s,
                        false,
                        None,
                        None,
                        EtaTelemetry {
                            write_bytes: Some(done),
                            read_bytes: Some(done),
                            write_complete: channels.includes_write().then_some(counter).flatten(),
                            read_complete: channels.includes_read().then_some(counter).flatten(),
                            aligned_pipeline_counters: false,
                        },
                        TransferProgressRates {
                            write_all_bps: Some(BASE_BPS as f64),
                            write_complete_bps: channels
                                .includes_write()
                                .then_some(device_rate)
                                .flatten(),
                            read_complete_bps: channels
                                .includes_read()
                                .then_some(device_rate)
                                .flatten(),
                            ..TransferProgressRates::default()
                        },
                    );
                    if elapsed_s >= 10.0 {
                        let context = format!(
                            "unaligned {channels:?} rate={dip_rate:?} duration={}s t={elapsed_s}",
                            dip_ticks as f64 / 5.0
                        );
                        let expected = constant_remaining(TOTAL, done, BASE_BPS);
                        assert_accuracy(eta, expected, &context);
                        assert_forecast_finite_and_ordered(&estimator, &context);
                        assert_accuracy(
                            estimator.last_estimate().unwrap().p50_s,
                            expected,
                            &context,
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn brief_positive_logical_rate_dips_track_the_finite_physical_delay_not_a_permanent_collapse() {
    const DIP_BPS: u64 = 256 * 1024;
    const DIP_START_TICK: u64 = 60 * 5;
    for dip_ticks in [5_u64, 10] {
        let mut estimator = TransferEtaEstimator::default();
        // This finite service schedule loses only one or two seconds' worth of
        // throughput. Its actual finish time is known independently: nominal
        // completion plus the dip's byte deficit served at the resumed rate.
        let dip_duration_s = dip_ticks as f64 / 5.0;
        let finish_s = TOTAL as f64 / BASE_BPS as f64
            + dip_duration_s * (1.0 - DIP_BPS as f64 / BASE_BPS as f64);
        for tick in 0..=DIP_START_TICK + dip_ticks + 50 {
            let elapsed_s = tick as f64 / 5.0;
            let normal_ticks_before = tick.min(DIP_START_TICK);
            let slow_ticks = tick.saturating_sub(DIP_START_TICK).min(dip_ticks);
            let normal_ticks_after = tick.saturating_sub(DIP_START_TICK + dip_ticks);
            // Integer service integration avoids accumulating floating-point
            // rounding in the factual byte counters supplied to the estimator.
            let done =
                ((normal_ticks_before + normal_ticks_after) * BASE_BPS + slow_ticks * DIP_BPS) / 5;
            let dipping = tick > DIP_START_TICK && tick <= DIP_START_TICK + dip_ticks;
            let current_bps = if dipping { DIP_BPS } else { BASE_BPS };
            let eta = logical_tick(
                &mut estimator,
                elapsed_s,
                done,
                Some(current_bps as f64),
                None,
            );
            if elapsed_s >= 10.0 {
                let context = format!("positive logical dip={dip_duration_s}s t={elapsed_s}");
                let expected = finish_s - elapsed_s;
                assert_accuracy(eta, expected, &context);
                assert_forecast_finite_and_ordered(&estimator, &context);
                assert_accuracy(estimator.last_estimate().unwrap().p50_s, expected, &context);
            }
        }
    }
}

#[test]
fn opposite_direction_capacity_candidates_cannot_combine_their_confirmation_time() {
    let mut estimator = TransferEtaEstimator::default();
    for second in 0..=60_u64 {
        logical_tick(
            &mut estimator,
            second as f64,
            second * BASE_BPS,
            Some(BASE_BPS as f64),
            None,
        );
    }
    assert!(estimator.last_regime_change_s.is_none());
    // Each capacity observation lasts only one second, and every observation
    // reverses direction. No consistent new regime has lasted long enough to
    // justify confirming a sustained change. Call the capacity seam directly
    // so UI bucket/window alignment cannot hide this state-transition defect.
    for second in 61..=80_u64 {
        let candidate = if second % 2 == 1 {
            BASE_BPS as f64 / 16.0
        } else {
            BASE_BPS as f64 * 16.0
        };
        estimator.update_capacity(candidate, true, second as f64, 1.0);
        assert!(
            estimator.last_regime_change_s.is_none(),
            "opposite-direction samples incorrectly confirmed a regime at {second}s"
        );
    }
    // Positive control: a genuinely sustained severe slowdown must still be
    // recognized. This prevents an implementation that disables confirmation.
    for second in 81..=90_u64 {
        estimator.update_capacity(256.0 * 1024.0, true, second as f64, 1.0);
    }
    assert!(estimator.last_regime_change_s.is_some());
}

#[test]
fn ordered_single_large_file_eta_counts_inflight_bytes_before_file_completion() {
    let workload = EtaWorkload::from_file(TOTAL, MediaKind::Other, 0x4554_4101);
    let progress = EtaProgressTotals::default();
    let mut estimator = TransferEtaEstimator::default();
    let mut first_eta = None;
    let mut last_eta = None;
    // Long elapsed intervals make substantial byte progress without thousands
    // of forecast calls. Every sample still follows the same exact linear clock.
    for elapsed_s in (0..=60)
        .map(f64::from)
        .chain((120..=6000).step_by(120).map(f64::from))
    {
        let done = (elapsed_s * BASE_BPS as f64) as u64;
        let eta = logical_tick(
            &mut estimator,
            elapsed_s,
            done,
            Some(BASE_BPS as f64),
            Some(&workload),
        );
        if elapsed_s >= 10.0 {
            let expected = constant_remaining(TOTAL, done, BASE_BPS);
            let value = assert_accuracy(
                eta,
                expected,
                &format!("single in-flight file t={elapsed_s}"),
            );
            first_eta.get_or_insert(value);
            last_eta = Some(value);
        }
        // This is a real ordered plan, not a synthetic histogram. Its sole
        // operation is unfinished despite increasing logical byte progress.
        assert_eq!(
            workload
                .remaining_ordered(progress)
                .file_bins
                .iter()
                .sum::<u64>(),
            1
        );
    }
    assert!(first_eta.unwrap() - last_eta.unwrap() > 4_000.0);
    workload.mark_operation(0);
    assert_eq!(
        logical_tick(
            &mut estimator,
            6758.4,
            TOTAL,
            Some(BASE_BPS as f64),
            Some(&workload)
        ),
        Some(0.0)
    );
    assert!(estimator.last_estimate().unwrap().activity == EtaActivity::Complete);
}

#[test]
fn sustained_slowdown_and_recovery_replace_obsolete_capacity_within_ten_seconds() {
    let slow_bps = 5 * MIB;
    let mut estimator = TransferEtaEstimator::default();
    for second in 0..=180_u64 {
        let (done, current_bps, settled) = if second <= 60 {
            (second * BASE_BPS, BASE_BPS, second >= 10)
        } else if second <= 120 {
            (
                60 * BASE_BPS + (second - 60) * slow_bps,
                slow_bps,
                second >= 70,
            )
        } else {
            (
                60 * BASE_BPS + 60 * slow_bps + (second - 120) * BASE_BPS,
                BASE_BPS,
                second >= 130,
            )
        };
        let eta = logical_tick(
            &mut estimator,
            second as f64,
            done,
            Some(current_bps as f64),
            None,
        );
        if settled {
            // Each new physical regime is assumed to continue; the following
            // unannounced transition is not knowledge available to an estimator.
            assert_accuracy(
                eta,
                constant_remaining(TOTAL, done, current_bps),
                &format!("sustained step t={second}"),
            );
            assert_forecast_finite_and_ordered(&estimator, "sustained step");
        }
    }
}

#[test]
fn unfinished_ordered_file_learns_legitimately_slow_capacity_below_four_mib_per_second() {
    for slow_bps in [MIB, 256 * 1024] {
        let workload = EtaWorkload::from_file(TOTAL, MediaKind::Other, 0x4554_4102);
        let mut estimator = TransferEtaEstimator::default();
        for second in 0..=180_u64 {
            let (done, current_bps, settled) = if second <= 60 {
                (second * BASE_BPS, BASE_BPS, second >= 10)
            } else if second <= 120 {
                (
                    60 * BASE_BPS + (second - 60) * slow_bps,
                    slow_bps,
                    second >= 70,
                )
            } else {
                (
                    60 * BASE_BPS + 60 * slow_bps + (second - 120) * BASE_BPS,
                    BASE_BPS,
                    second >= 130,
                )
            };
            let eta = logical_tick(
                &mut estimator,
                second as f64,
                done,
                Some(current_bps as f64),
                Some(&workload),
            );
            if settled {
                // The independently observed service rate is now genuinely
                // slow and continuing. A multi-day ETA is correct at 256 KiB/s;
                // neither a stale fast capacity nor an arbitrary ETA cap may
                // conceal that fact. Each later step is an unannounced change.
                let expected = constant_remaining(TOTAL, done, current_bps);
                let context = format!("unfinished ordered file slow={slow_bps}B/s t={second}");
                let value = assert_accuracy(eta, expected, &context);
                assert_forecast_finite_and_ordered(&estimator, &context);
                assert_accuracy(estimator.last_estimate().unwrap().p50_s, expected, &context);
                if current_bps == slow_bps {
                    assert!(
                        value > 24.0 * 3600.0,
                        "legitimate long ETA was hidden: {context}"
                    );
                }
            }
            assert_eq!(
                workload
                    .remaining_ordered(EtaProgressTotals::default())
                    .file_bins
                    .iter()
                    .sum::<u64>(),
                1,
                "file must remain unfinished throughout the capacity changes"
            );
        }
    }
}

#[test]
fn short_stall_freezes_long_stall_is_unknown_and_resumption_recovers() {
    let mut estimator = TransferEtaEstimator::default();
    let stopped_done = 60 * BASE_BPS;
    let mut before = None;
    for second in 0..=60_u64 {
        before = logical_tick(
            &mut estimator,
            second as f64,
            second * BASE_BPS,
            Some(BASE_BPS as f64),
            None,
        );
    }
    let before = before.expect("warm ETA");
    for tick in 1..=40_u64 {
        let stalled_s = tick as f64 / 5.0;
        let eta = logical_tick(
            &mut estimator,
            60.0 + stalled_s,
            stopped_done,
            Some(0.0),
            None,
        );
        if stalled_s < 5.0 {
            assert!((eta.expect("brief stall freezes ETA") - before).abs() <= 1.0);
        } else {
            assert!(eta.is_none(), "numeric ETA during {stalled_s}s stall");
            assert!(estimator.last_estimate().unwrap().activity == EtaActivity::Stalled);
        }
    }
    for tick in 1..=50_u64 {
        let resumed_s = tick as f64 / 5.0;
        let done = stopped_done + (resumed_s * BASE_BPS as f64) as u64;
        let eta = logical_tick(
            &mut estimator,
            68.0 + resumed_s,
            done,
            Some(BASE_BPS as f64),
            None,
        );
        let expected = constant_remaining(TOTAL, done, BASE_BPS);
        let value = eta.expect("progress resumption restores numerical ETA");
        assert!(
            value.is_finite() && value > 0.0 && value <= expected * 1.5 + 1.0,
            "resume spike at {resumed_s}s: {value}"
        );
        if resumed_s >= 2.0 {
            assert_accuracy(eta, expected, &format!("stall recovery t={resumed_s}"));
        }
    }
}

#[test]
fn duplicate_samples_and_short_no_progress_intervals_do_not_jitter_displayed_eta() {
    let mut estimator = TransferEtaEstimator::default();
    let done = 60 * BASE_BPS;
    let mut eta = None;
    for second in 0..=60_u64 {
        eta = logical_tick(
            &mut estimator,
            second as f64,
            second * BASE_BPS,
            Some(BASE_BPS as f64),
            None,
        );
    }
    let expected = eta.expect("warm ETA");
    for _ in 0..32 {
        assert_eq!(
            logical_tick(&mut estimator, 60.0, done, Some(BASE_BPS as f64), None),
            Some(expected)
        );
    }
    for tick in 1..=10_u64 {
        let elapsed_s = 60.0 + tick as f64 / 5.0;
        let eta =
            logical_tick(&mut estimator, elapsed_s, done, Some(0.0), None).expect("short gap ETA");
        assert!(
            (eta - expected).abs() <= 1.0,
            "no-progress display jitter: {eta} vs {expected}"
        );
        for _ in 0..4 {
            assert_eq!(
                logical_tick(&mut estimator, elapsed_s, done, Some(0.0), None),
                Some(eta)
            );
        }
    }
}

#[test]
fn periodic_bursts_track_actual_future_completion_across_tick_cadences() {
    const BURST_BYTES: u64 = 80 * MIB;
    const PERIOD_MS: u64 = 4_000;
    // The final partial burst finishes at a burst boundary, not at remaining
    // bytes / instantaneous positive-burst rate. This is an exact future oracle.
    let finish_s = TOTAL.div_ceil(BURST_BYTES) as f64 * PERIOD_MS as f64 / 1000.0;
    let mut traces = Vec::new();
    for steps_ms in [
        &[50_u64][..],
        &[200][..],
        &[1000][..],
        &[70, 130, 300, 500][..],
    ] {
        let mut estimator = TransferEtaEstimator::default();
        let mut at_ms = 0;
        let mut previous_ms = 0;
        let mut previous_done = 0;
        let mut index = 0;
        let mut common = BTreeMap::new();
        while at_ms <= 120_000 {
            let done = (at_ms / PERIOD_MS * BURST_BYTES).min(TOTAL);
            let dt_s = (at_ms - previous_ms) as f64 / 1000.0;
            let current_rate = if dt_s > 0.0 {
                (done - previous_done) as f64 / dt_s
            } else {
                0.0
            };
            let elapsed_s = at_ms as f64 / 1000.0;
            let eta = logical_tick(&mut estimator, elapsed_s, done, Some(current_rate), None);
            if at_ms >= 32_000 {
                let context = format!("burst cadence={steps_ms:?} t={elapsed_s}");
                let value = assert_accuracy(eta, finish_s - elapsed_s, &context);
                assert_forecast_finite_and_ordered(&estimator, &context);
                if at_ms % 1000 == 0 {
                    common.insert(at_ms, value);
                }
            }
            previous_ms = at_ms;
            previous_done = done;
            at_ms += steps_ms[index % steps_ms.len()];
            index += 1;
        }
        assert_eq!(
            common.len(),
            89,
            "all shared one-second probes must be exercised"
        );
        traces.push(common);
    }
    for at_ms in traces[0].keys() {
        let minimum = traces
            .iter()
            .map(|trace| trace[at_ms])
            .min_by(f64::total_cmp)
            .unwrap();
        let maximum = traces
            .iter()
            .map(|trace| trace[at_ms])
            .max_by(f64::total_cmp)
            .unwrap();
        let expected = finish_s - *at_ms as f64 / 1000.0;
        assert!(
            maximum - minimum <= expected * RELATIVE_ERROR + 1.0,
            "tick cadence changed ETA at {at_ms}ms: {minimum}..{maximum}"
        );
    }
}

#[test]
fn missing_and_invalid_rate_hints_cannot_poison_an_observed_byte_schedule() {
    for hint in [
        None,
        Some(0.0),
        Some(-1.0),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
    ] {
        let mut estimator = TransferEtaEstimator::default();
        for second in 0..=30_u64 {
            let done = second * BASE_BPS;
            let eta = logical_tick(&mut estimator, second as f64, done, hint, None);
            if second >= 10 {
                assert_accuracy(
                    eta,
                    constant_remaining(TOTAL, done, BASE_BPS),
                    &format!("rate hint={hint:?} t={second}"),
                );
                assert_forecast_finite_and_ordered(&estimator, "invalid rate hint");
            }
        }
        assert_eq!(
            logical_tick(&mut estimator, 31.0, TOTAL + 1, hint, None),
            Some(0.0)
        );
        assert!(estimator.last_estimate().unwrap().activity == EtaActivity::Complete);
    }
    let mut empty = TransferEtaEstimator::default();
    assert_eq!(
        empty.update(None, TOTAL, None, 0.0, false, None, None),
        None
    );
    assert_eq!(empty.update(Some(0), 0, None, 0.0, false, None, None), None);
}

#[test]
fn backwards_elapsed_clock_restarts_learning_without_reusing_previous_transfer_finish() {
    let mut estimator = TransferEtaEstimator::default();
    for second in 0..=60_u64 {
        logical_tick(
            &mut estimator,
            second as f64,
            second * BASE_BPS,
            Some(BASE_BPS as f64),
            None,
        );
    }
    for second in 0..=20_u64 {
        let new_bps = 5 * MIB;
        let done = second * new_bps;
        let eta = logical_tick(
            &mut estimator,
            second as f64,
            done,
            Some(new_bps as f64),
            None,
        );
        if second >= 10 {
            assert_accuracy(
                eta,
                constant_remaining(TOTAL, done, new_bps),
                &format!("clock reset t={second}"),
            );
        }
    }
}
