use super::*;

pub(crate) fn run_rust_file_batch(
    devices: &fsx::storage::Devices,
    items: &[(PathBuf, u64, bool)],
    destination: &Path,
    planned_bytes: u64,
    media: MediaKind,
    replace_dest_symlink: bool,
    merge_collision_policy: MergeCollisionPolicy,
    requested_mode: TransferMode,
    verify: bool,
) -> TransferOutcome {
    crate::transfer::copy_engine::install_interrupt_handler();
    let done = Arc::new(AtomicU64::new(0));
    let eta_progress = Arc::new(AtomicEtaProgress::default());
    let mut file_sizes = Vec::new();
    let mut eta_item_indices = vec![None; items.len()];

    for (item_index, (source, _, needs_copy)) in items.iter().enumerate() {
        if !*needs_copy {
            continue;
        }
        if let Ok(meta) = fs::symlink_metadata(source) {
            let size = if meta.is_file() { meta.len() } else { 0 };
            eta_item_indices[item_index] = Some(file_sizes.len());
            file_sizes.push(size);
        }
    }
    let profile_key = items
        .first()
        .map(|(source, _, _)| transfer_profile_key(source, destination))
        .unwrap_or(0);
    let eta_workload = EtaWorkload::from_file_sizes(&file_sizes, media, profile_key);
    let eta_item_indices = Arc::new(eta_item_indices);

    let limiter =
        inflight_max_bytes_for_media(media).map(|max| Arc::new(InflightWriteLimiter::new(max)));
    let transfer_start = Instant::now();
    let collect_telemetry = planned_bytes >= 8 * 1024 * 1024 || items.len() >= 256;
    let process_window = ProcessIoWindow::from_pid(std::process::id());
    let process_start = collect_telemetry
        .then(|| process_window.current_totals())
        .flatten();
    let device_window = collect_telemetry.then(|| {
        Arc::new(DeviceIoWindow::from_local_paths(
            devices,
            destination,
            destination,
        ))
    });
    let device_start = device_window
        .as_ref()
        .map(|window| window.current_totals())
        .unwrap_or_default();

    let rates_shared = Arc::new(Mutex::new(TransferProgressRates::default()));
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let done_for_ticker = Arc::clone(&done);
    let progress_for_ticker = Arc::clone(&eta_progress);
    let rates_for_ticker = Arc::clone(&rates_shared);
    let device_for_ticker = device_window.clone();
    let eta_workload_for_ticker = eta_workload.clone();
    let ticker = collect_telemetry.then(|| {
        thread::spawn(move || {
            let mut process = ProcessIoWindow::from_pid(std::process::id());
            let _ = process.sample();
            let device = device_for_ticker.expect("telemetry enabled");
            let mut previous_device = device_start;
            let mut previous_device_at = transfer_start;
            let mut previous_done = 0u64;
            let mut previous_done_at = transfer_start;
            let mut estimator = TransferEtaEstimator::default();
            let mut smoother = TransferRateSmoother::default();

            loop {
                match stop_rx.recv_timeout(Duration::from_millis(200)) {
                    Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        let now = Instant::now();
                        let current_done = done_for_ticker.load(Ordering::Relaxed);
                        let dt = now.duration_since(previous_done_at).as_secs_f64().max(1e-6);
                        let mut rates = process.sample();
                        rates.write_all_bps =
                            Some(current_done.saturating_sub(previous_done) as f64 / dt);
                        previous_done = current_done;
                        previous_done_at = now;

                        let proc_delta = proc_io_deltas(process_start, process.last_counters);
                        let device_now = device.current_totals();
                        let device_delta = device_io_deltas(device_start, device_now);
                        let device_dt = now
                            .duration_since(previous_device_at)
                            .as_secs_f64()
                            .max(1e-6);
                        rates.read_complete_bps = counter_delta(previous_device.0, device_now.0)
                            .map(|value| value as f64 / device_dt);
                        rates.write_complete_bps = counter_delta(previous_device.1, device_now.1)
                            .map(|value| value as f64 / device_dt);
                        rates = smoother.update(rates, dt);
                        previous_device = device_now;
                        previous_device_at = now;

                        if let Ok(mut shared) = rates_for_ticker.lock() {
                            *shared = rates;
                        }
                        print_transfer_progress_bars(
                            now.duration_since(transfer_start).as_secs_f64(),
                            planned_bytes,
                            Some(current_done),
                            "Transfer",
                            rates,
                            proc_delta,
                            device_delta,
                            Some(eta_workload_for_ticker.clone()),
                            Some(progress_for_ticker.snapshot()),
                            Some(&mut estimator),
                            false,
                            false,
                        );
                    }
                }
            }
        })
    });

    let cancelled = AtomicBool::new(false);
    let copy_result: Result<(), String> = items.par_iter().enumerate().try_for_each_init(
        || (Vec::new(), VerificationBuffers::default()),
        |(buffer, verification), (item_index, (source, _, needs_copy))| {
            if cancelled.load(Ordering::Relaxed) {
                return Err("transfer cancelled after another worker failed".to_string());
            }

            let source_meta = fs::symlink_metadata(source)
                .map_err(|err| format!("read source metadata '{}': {err}", source.display()))?;
            let name = source.file_name().ok_or_else(|| {
                format!(
                    "resolve destination name for '{}': source has no filename",
                    source.display()
                )
            })?;
            let target = destination.join(name);
            let dest_is_symlink = fs::symlink_metadata(&target)
                .map(|meta| meta.file_type().is_symlink())
                .unwrap_or(false);
            let mut needs_copy = *needs_copy;
            if !needs_copy
                && merge_collision_policy.requires_content_identity_check()
                && source_meta.is_file()
                && !dest_is_symlink
                && fs::symlink_metadata(&target)
                    .map(|meta| meta.file_type().is_file())
                    .unwrap_or(false)
            {
                needs_copy = !regular_file_contents_equal(source, &target).map_err(|err| {
                    format!("compare file contents '{}': {err}", source.display())
                })?;
            }
            if !needs_copy {
                if verify && source_meta.is_file() {
                    verify_regular_file_pair_with_buffers(source, &target, verification)
                        .map_err(|err| format!("verify file '{}': {err}", source.display()))?;
                }
                return Ok(());
            }
            if source_meta.file_type().is_symlink() {
                copy_symlink(source, &target)
                    .map_err(|err| format!("copy symlink '{}': {err}", source.display()))?;
                eta_progress.mark_file(0);
                if let Some(operation_index) = eta_item_indices[item_index] {
                    eta_workload.mark_operation(operation_index);
                }
                return Ok(());
            }

            let size = source_meta.len();
            let _permit = acquire_file_write_permit(limiter.as_ref(), size, media);
            copy_file_preserve_atomic_with_progress_buffer(
                source,
                &target,
                media,
                buffer,
                !replace_dest_symlink && dest_is_symlink,
                verify.then_some(verification),
                |count| {
                    done.fetch_add(count, Ordering::Relaxed);
                },
            )
            .map_err(|err| format!("copy file '{}': {err}", source.display()))?;
            eta_progress.mark_file(size);
            if let Some(operation_index) = eta_item_indices[item_index] {
                eta_workload.mark_operation(operation_index);
            }
            Ok(())
        },
    );

    if copy_result.is_err() {
        cancelled.store(true, Ordering::Relaxed);
    }
    if let Some(ticker) = ticker {
        let _ = stop_tx.send(());
        let _ = ticker.join();
    }

    let elapsed = transfer_start.elapsed().as_secs_f64().max(1e-6);
    let final_done = done.load(Ordering::Relaxed);
    let process_end = collect_telemetry
        .then(|| process_window.current_totals())
        .flatten();
    let process_delta = proc_io_deltas(process_start, process_end);
    let device_end = device_window
        .as_ref()
        .map(|window| window.current_totals())
        .unwrap_or_default();
    let device_delta = device_io_deltas(device_start, device_end);
    let mut rates = rates_shared.lock().map(|rates| *rates).unwrap_or_default();
    rates.write_all_bps = Some(final_done as f64 / elapsed);
    print_transfer_progress_bars(
        elapsed,
        planned_bytes,
        Some(final_done),
        "Transfer",
        rates,
        process_delta,
        device_delta,
        Some(eta_workload.clone()),
        Some(eta_progress.snapshot()),
        None,
        true,
        false,
    );
    if let Err(detail) = &copy_result {
        log(
            requested_mode,
            &format!("Rust backend failure: {detail}"),
            LogLevel::Error,
        );
    }

    TransferOutcome {
        rc: i32::from(copy_result.is_err()),
        bytes_done: final_done,
        elapsed_s: elapsed,
        progress_snapshot: Some(ProgressSnapshot {
            elapsed_s: elapsed,
            planned_bytes,
            write_all_total: Some(final_done),
            phase_label: "Transfer",
            rates,
            proc_deltas: process_delta,
            device_deltas: device_delta,
            eta_workload: Some(eta_workload),
            eta_progress: Some(eta_progress.snapshot()),
        }),
    }
}
