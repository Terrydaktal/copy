use super::*;
use crate::domain::{EtaProgressTotals, EtaWorkload, TransferProgressRates};

#[test]
fn ordered_workload_tracks_out_of_order_completion() {
    let workload =
        EtaWorkload::from_file_sizes(&[4 * 1024, 8 * 1024, 2 * 1024 * 1024], MediaKind::Hdd, 42);
    let mut progress = EtaProgressTotals::default();
    assert_eq!(
        workload
            .remaining_ordered(progress)
            .file_bins
            .iter()
            .sum::<u64>(),
        3
    );

    workload.mark_operation(1);
    let remaining = workload.remaining_ordered(progress);
    assert_eq!(remaining.file_bins.iter().sum::<u64>(), 2);
    assert_eq!(remaining.file_bytes[0], 4 * 1024);
    assert_eq!(remaining.file_bytes[5], 2 * 1024 * 1024);

    workload.mark_operation(0);
    progress.file_bins[0] = 2;
    progress.file_bytes[0] = 12 * 1024;
    assert_eq!(
        workload
            .remaining_ordered(progress)
            .file_bins
            .iter()
            .sum::<u64>(),
        1
    );
    workload.mark_operation(2);
    assert_eq!(
        workload
            .remaining_ordered(progress)
            .file_bins
            .iter()
            .sum::<u64>(),
        0
    );
}

#[test]
fn eta_estimator_tracks_stable_throughput() {
    let mut estimator = TransferEtaEstimator::default();
    let mib = 1024.0 * 1024.0;
    let rate = 100.0 * mib;
    let total = 20 * 1024 * 1024 * 1024u64;
    let mut eta = None;

    for tick in 1..=60 {
        let elapsed = tick as f64 * 0.2;
        let done = (elapsed * rate) as u64;
        eta = estimator.update(Some(done), total, Some(rate), elapsed, false, None, None);
    }

    let eta = eta.expect("ETA should be available after warmup");
    assert!(eta > 150.0 && eta < 250.0, "unexpected stable ETA: {eta}");
}

#[test]
fn eta_estimator_uses_remaining_file_composition_after_small_file_phase() {
    let mut estimator = TransferEtaEstimator::default();
    let mib = 1024.0 * 1024.0;
    let kib = 1024u64;
    let fast_rate = 100.0 * mib;
    let mut workload = EtaWorkload::default();
    workload.file_bins[0] = 1_000;
    workload.file_bytes[0] = workload.file_bins[0] * 4 * kib;
    workload.file_bins[7] = 10;
    workload.file_bytes[7] = workload.file_bins[7] * 1024 * 1024 * 1024;
    let total = workload.file_bytes.iter().sum::<u64>();
    let mut progress = EtaProgressTotals::default();
    let mut done = 0u64;

    for tick in 1..=50 {
        let elapsed = tick as f64 * 0.2;
        done = (elapsed * fast_rate) as u64;
        let _ = estimator.update(
            Some(done),
            total,
            Some(fast_rate),
            elapsed,
            false,
            Some(workload.clone()),
            Some(progress),
        );
    }

    let mut eta = None;
    for tick in 51..=100 {
        let elapsed = tick as f64 * 0.2;
        done = done.saturating_add(4 * kib * 2);
        progress.file_bins[0] += 2;
        progress.file_bytes[0] += 4 * kib * 2;
        eta = estimator.update(
            Some(done),
            total,
            Some((4 * kib * 2) as f64 / 0.2),
            elapsed,
            false,
            Some(workload.clone()),
            Some(progress),
        );
    }

    let eta = eta.expect("ETA should remain available during small-file phase");
    assert!(
        eta > 100.0 && eta < 1_000.0,
        "unexpected composition ETA: {eta}"
    );
}

#[test]
fn eta_estimator_reacts_to_cache_to_disk_slowdown() {
    let mut estimator = TransferEtaEstimator::default();
    let mib = 1024.0 * 1024.0;
    let fast_rate = 800.0 * mib;
    let slow_rate = 9.726 * mib;
    let total = 100 * 1024 * 1024 * 1024u64;

    for tick in 1..=50 {
        let elapsed = tick as f64 * 0.2;
        let done = (elapsed * fast_rate) as u64;
        let _ = estimator.update(
            Some(done),
            total,
            Some(fast_rate),
            elapsed,
            false,
            None,
            None,
        );
    }

    let mut eta_after_slowdown = None;
    for tick in 51..=80 {
        let elapsed = tick as f64 * 0.2;
        let done = (10.0 * fast_rate + (elapsed - 10.0) * slow_rate) as u64;
        eta_after_slowdown = estimator.update(
            Some(done),
            total,
            Some(slow_rate),
            elapsed,
            false,
            None,
            None,
        );
    }

    let eta = eta_after_slowdown.expect("ETA should remain available after slowdown");
    assert!(eta > 5_000.0, "slowdown was not detected quickly: {eta}s");
}

#[test]
fn eta_estimator_freezes_short_stalls_and_reports_long_stalls() {
    let mut estimator = TransferEtaEstimator::default();
    let rate = 100.0 * 1024.0 * 1024.0;
    let total = 20 * 1024 * 1024 * 1024u64;
    let mut eta_before_stall = None;

    for tick in 1..=60 {
        let elapsed = tick as f64 * 0.2;
        let done = (elapsed * rate) as u64;
        eta_before_stall =
            estimator.update(Some(done), total, Some(rate), elapsed, false, None, None);
    }

    let eta_before_stall = eta_before_stall.expect("ETA should be available before stall");
    let done = (60.0 * 0.2 * rate) as u64;
    let mut eta_after_short_stall = None;
    for tick in 61..=68 {
        let elapsed = tick as f64 * 0.2;
        eta_after_short_stall =
            estimator.update(Some(done), total, Some(0.0), elapsed, false, None, None);
    }
    let eta_after_short_stall =
        eta_after_short_stall.expect("short stall should retain the current ETA");
    assert!(
        (eta_after_short_stall - eta_before_stall).abs() <= 1.0,
        "short stall changed ETA: before={eta_before_stall}, after={eta_after_short_stall}"
    );

    let mut long_stall_eta = Some(0.0);
    for tick in 69..=90 {
        let elapsed = tick as f64 * 0.2;
        long_stall_eta = estimator.update(Some(done), total, Some(0.0), elapsed, false, None, None);
    }
    assert!(
        long_stall_eta.is_none(),
        "long stall should report an unavailable ETA"
    );
}

#[test]
fn eta_estimator_exposes_ordered_percentiles_for_mixed_workload() {
    let mut estimator = TransferEtaEstimator::default();
    let kib = 1024u64;
    let mut workload = EtaWorkload::default();
    workload.file_bins[0] = 2_000;
    workload.file_bytes[0] = workload.file_bins[0] * 4 * kib;
    workload.file_bins[7] = 2;
    workload.file_bytes[7] = 2 * 1024 * 1024 * 1024;
    let total = workload.file_bytes.iter().sum::<u64>();
    let mut progress = EtaProgressTotals::default();
    let mut done = 0u64;

    for tick in 1..=80 {
        let elapsed = tick as f64 * 0.2;
        done = done.saturating_add(4 * 4 * kib);
        progress.file_bins[0] += 4;
        progress.file_bytes[0] += 4 * 4 * kib;
        let _ = estimator.update(
            Some(done),
            total,
            Some(16.0 * kib as f64 / 0.2),
            elapsed,
            false,
            Some(workload.clone()),
            Some(progress),
        );
    }

    let estimate = estimator.last_estimate().expect("mixed-workload estimate");
    let p10 = estimate.p10_s.expect("p10");
    let p50 = estimate.p50_s.expect("p50");
    let p90 = estimate.p90_s.expect("p90");
    assert!(p10 <= p50 && p50 <= p90);
    assert!(p90.is_finite() && p90 > 0.0);
    assert!(estimate.confidence > 0.0);
}

#[test]
fn eta_estimator_accounts_for_downstream_pipeline_backlog() {
    let mut estimator = TransferEtaEstimator::default();
    let mib = 1024.0 * 1024.0;
    let total = 10 * 1024 * 1024 * 1024u64;
    let mut estimate = None;

    for tick in 1..=50 {
        let elapsed = tick as f64 * 0.2;
        let done = (elapsed * 100.0 * mib) as u64;
        let write_complete = (elapsed * mib) as u64;
        estimate = estimator.update_with_telemetry(
            Some(done),
            total,
            Some(100.0 * mib),
            elapsed,
            false,
            None,
            None,
            EtaTelemetry {
                write_bytes: Some(done),
                write_complete: Some(write_complete),
                aligned_pipeline_counters: true,
                ..EtaTelemetry::default()
            },
            TransferProgressRates {
                write_complete_bps: Some(mib),
                ..TransferProgressRates::default()
            },
        );
    }

    assert!(estimate.expect("pipeline estimate") > 300.0);
    assert!(estimator
        .last_estimate()
        .map(|value| value.activity == EtaActivity::PipelineBound)
        .unwrap_or(false));
}
