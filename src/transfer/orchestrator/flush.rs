use super::*;

pub(super) fn flush_batch_parents(destination: &Path, moved: &[(PathBuf, PathBuf)]) -> bool {
    let mut ok = fsync_directory(destination).is_ok();
    let mut seen = HashSet::from([destination]);
    for parent in moved.iter().filter_map(|(source, _)| source.parent()) {
        if seen.insert(parent) {
            ok &= fsync_directory(parent).is_ok();
        }
    }
    ok
}

pub(crate) fn fsync_directory(path: &Path) -> io::Result<()> {
    let directory = File::open(path)?;
    directory.sync_all()
}

pub(crate) fn flush_rename_metadata(src: &Path, dst: &Path) -> io::Result<()> {
    let src_parent = src.parent().unwrap_or_else(|| Path::new("/"));
    let dst_parent = dst.parent().unwrap_or_else(|| Path::new("/"));
    let destination = fsync_directory(dst_parent);
    if src_parent == dst_parent {
        destination
    } else {
        destination.and(fsync_directory(src_parent))
    }
}

pub(crate) fn run_flush_command(target: &Path, use_sudo: bool) -> bool {
    if use_sudo {
        let cmd = vec![
            OsString::from("sync"),
            OsString::from("-f"),
            OsString::from("--"),
            target.as_os_str().to_owned(),
        ];
        return run_command_capture_os(&cmd, true)
            .map(|o| o.code == 0)
            .unwrap_or(false);
    }
    let file = match fs::File::open(target) {
        Ok(file) => file,
        Err(_) => return false,
    };
    if file.sync_all().is_err() {
        return false;
    }
    // A file's contents and its containing directory are separate durability
    // domains. Flush both without forcing the whole filesystem with syncfs.
    if file
        .metadata()
        .map(|metadata| metadata.is_file())
        .unwrap_or(false)
    {
        if let Some(parent) = target.parent() {
            return fs::File::open(parent)
                .and_then(|directory| directory.sync_all())
                .is_ok();
        }
    }
    true
}

#[derive(Clone, Copy, Default)]
pub(crate) struct FlushStats {
    pub(crate) elapsed_s: f64,
    pub(crate) flushed_bytes: Option<u64>,
    pub(crate) ok: bool,
}

fn flush_anchor(path: &Path) -> &Path {
    if path.is_dir() {
        path
    } else {
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    }
}

pub(crate) fn flush_destination_writes(
    devices: &fsx::storage::Devices,
    dst_path: &Path,
    use_sudo: bool,
    mode: TransferMode,
    progress: Option<ProgressSnapshot>,
) -> FlushStats {
    let target = flush_anchor(dst_path).to_owned();

    let flush_device_window = DeviceIoWindow::from_local_paths(devices, &target, &target);
    let flush_device_start = flush_device_window.current_totals();
    let flush_write_start = flush_device_start.1;
    let flush_start = Instant::now();
    let flush_process_window = ProcessIoWindow::from_pid(std::process::id());
    let proc_start = flush_process_window.current_totals();
    let (flush_tx, flush_rx) = mpsc::channel::<bool>();
    let target_for_flush = target.clone();
    let flush_thread = thread::spawn(move || {
        let ok = run_flush_command(&target_for_flush, use_sudo);
        let _ = flush_tx.send(ok);
    });

    let mut flush_ok = false;
    let mut last_proc_sample = proc_start;
    let mut last_device_sample = flush_device_start;
    let mut last_sample_at = flush_start;
    let mut last_progress_rates = progress.as_ref().map(|p| p.rates).unwrap_or_default();

    loop {
        match flush_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(ok) => {
                flush_ok = ok;
                break;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(snapshot) = progress.as_ref() {
                    let now = Instant::now();
                    let proc_now = flush_process_window.current_totals();
                    let proc_extra = proc_io_deltas(proc_start, proc_now);
                    let device_now = flush_device_window.current_totals();
                    let device_extra = device_io_deltas(flush_device_start, device_now);
                    if let (Some(cur), Some(prev)) = (proc_now, last_proc_sample) {
                        let dt = now.duration_since(last_sample_at).as_secs_f64().max(1e-6);
                        last_progress_rates.rchar_bps =
                            Some(cur.rchar.saturating_sub(prev.rchar) as f64 / dt);
                        last_progress_rates.wchar_bps =
                            Some(cur.wchar.saturating_sub(prev.wchar) as f64 / dt);
                        last_progress_rates.read_bytes_bps =
                            Some(cur.read_bytes.saturating_sub(prev.read_bytes) as f64 / dt);
                        last_progress_rates.write_bytes_bps =
                            Some(cur.write_bytes.saturating_sub(prev.write_bytes) as f64 / dt);
                        last_progress_rates.read_complete_bps =
                            counter_delta(last_device_sample.0, device_now.0)
                                .map(|v| v as f64 / dt);
                        last_progress_rates.write_complete_bps =
                            counter_delta(last_device_sample.1, device_now.1)
                                .map(|v| v as f64 / dt);
                        last_proc_sample = proc_now;
                        last_device_sample = device_now;
                        last_sample_at = now;
                    }
                    let merged_proc_deltas = ProcIoDeltas {
                        rchar: option_u64_saturating_add(
                            snapshot.proc_deltas.rchar,
                            proc_extra.rchar,
                        ),
                        wchar: option_u64_saturating_add(
                            snapshot.proc_deltas.wchar,
                            proc_extra.wchar,
                        ),
                        read_bytes: option_u64_saturating_add(
                            snapshot.proc_deltas.read_bytes,
                            proc_extra.read_bytes,
                        ),
                        write_bytes: option_u64_saturating_add(
                            snapshot.proc_deltas.write_bytes,
                            proc_extra.write_bytes,
                        ),
                    };
                    let merged_device_deltas = DeviceIoDeltas {
                        read_complete: option_u64_saturating_add(
                            snapshot.device_deltas.read_complete,
                            device_extra.read_complete,
                        ),
                        write_complete: option_u64_saturating_add(
                            snapshot.device_deltas.write_complete,
                            device_extra.write_complete,
                        ),
                    };
                    let mut display_rates = snapshot.rates;
                    display_rates.rchar_bps =
                        last_progress_rates.rchar_bps.or(display_rates.rchar_bps);
                    display_rates.wchar_bps =
                        last_progress_rates.wchar_bps.or(display_rates.wchar_bps);
                    display_rates.read_bytes_bps = last_progress_rates
                        .read_bytes_bps
                        .or(display_rates.read_bytes_bps);
                    display_rates.write_bytes_bps = last_progress_rates
                        .write_bytes_bps
                        .or(display_rates.write_bytes_bps);
                    display_rates.read_complete_bps = last_progress_rates
                        .read_complete_bps
                        .or(display_rates.read_complete_bps);
                    display_rates.write_complete_bps = last_progress_rates
                        .write_complete_bps
                        .or(display_rates.write_complete_bps);
                    print_transfer_progress_bars(
                        snapshot.elapsed_s + now.duration_since(flush_start).as_secs_f64(),
                        snapshot.planned_bytes,
                        snapshot.write_all_total,
                        snapshot.phase_label,
                        display_rates,
                        merged_proc_deltas,
                        merged_device_deltas,
                        snapshot.eta_workload.clone(),
                        snapshot.eta_progress,
                        None,
                        false,
                        true,
                    );
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
    }
    let _ = flush_thread.join();

    let flush_elapsed_s = flush_start.elapsed().as_secs_f64();
    let flush_device_end = flush_device_window.current_totals();
    let flush_write_end = flush_device_end.1;

    if let Some(snapshot) = progress {
        let proc_end = flush_process_window.current_totals();
        let proc_extra = proc_io_deltas(proc_start, proc_end);
        let device_extra = device_io_deltas(flush_device_start, flush_device_end);
        let merged_proc_deltas = ProcIoDeltas {
            rchar: option_u64_saturating_add(snapshot.proc_deltas.rchar, proc_extra.rchar),
            wchar: option_u64_saturating_add(snapshot.proc_deltas.wchar, proc_extra.wchar),
            read_bytes: option_u64_saturating_add(
                snapshot.proc_deltas.read_bytes,
                proc_extra.read_bytes,
            ),
            write_bytes: option_u64_saturating_add(
                snapshot.proc_deltas.write_bytes,
                proc_extra.write_bytes,
            ),
        };
        let merged_device_deltas = DeviceIoDeltas {
            read_complete: option_u64_saturating_add(
                snapshot.device_deltas.read_complete,
                device_extra.read_complete,
            ),
            write_complete: option_u64_saturating_add(
                snapshot.device_deltas.write_complete,
                device_extra.write_complete,
            ),
        };
        let mut display_rates = snapshot.rates;
        display_rates.rchar_bps = last_progress_rates.rchar_bps.or(display_rates.rchar_bps);
        display_rates.wchar_bps = last_progress_rates.wchar_bps.or(display_rates.wchar_bps);
        display_rates.read_bytes_bps = last_progress_rates
            .read_bytes_bps
            .or(display_rates.read_bytes_bps);
        display_rates.write_bytes_bps = last_progress_rates
            .write_bytes_bps
            .or(display_rates.write_bytes_bps);
        display_rates.read_complete_bps = last_progress_rates
            .read_complete_bps
            .or(display_rates.read_complete_bps);
        display_rates.write_complete_bps = last_progress_rates
            .write_complete_bps
            .or(display_rates.write_complete_bps);
        print_transfer_progress_bars(
            snapshot.elapsed_s + flush_elapsed_s,
            snapshot.planned_bytes,
            snapshot.write_all_total,
            snapshot.phase_label,
            display_rates,
            merged_proc_deltas,
            merged_device_deltas,
            snapshot.eta_workload,
            snapshot.eta_progress,
            None,
            true,
            true,
        );
    }
    let flushed_bytes = counter_delta(flush_write_start, flush_write_end);
    if flushed_bytes.is_none() && !flush_ok {
        log(
            mode,
            "Flush phase could not be measured via disk counters.",
            LogLevel::Warn,
        );
    }
    FlushStats {
        elapsed_s: flush_elapsed_s,
        flushed_bytes,
        ok: flush_ok,
    }
}
pub(crate) fn flush_source_cleanup_writes(
    devices: &fsx::storage::Devices,
    src_path: &Path,
    use_sudo: bool,
    mode: TransferMode,
) -> FlushStats {
    let target = flush_anchor(src_path);
    let device_window = DeviceIoWindow::from_local_paths(devices, target, target);
    let start_totals = device_window.current_totals();
    let start = Instant::now();
    let ok = run_flush_command(target, use_sudo);
    let elapsed_s = start.elapsed().as_secs_f64();
    let end_totals = device_window.current_totals();
    let flushed_bytes = counter_delta(start_totals.1, end_totals.1);
    if !ok {
        log(
            mode,
            "Source cleanup flush may be incomplete.",
            LogLevel::Warn,
        );
    }
    FlushStats {
        elapsed_s,
        flushed_bytes,
        ok,
    }
}
