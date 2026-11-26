//! Rsync subprocess integration and progress-stream translation.

use super::command::privileged_command_os;
use super::telemetry::{counter_delta, device_io_deltas, proc_io_deltas};
use crate::domain::{
    DeviceIoWindow, ProcessIoWindow, ProgressSnapshot, RsyncStreamEvent, TransferMode,
    TransferOutcome, TransferProgressRates,
};
use crate::output::{
    finish_progress_render_state, print_transfer_columns_header, print_transfer_progress_bars,
    TransferEtaEstimator,
};
use regex::Regex;
use std::ffi::{OsStr, OsString};
use std::io::Read;
use std::io::{self, BufRead};
use std::process::{Command, Stdio};
use std::sync::{mpsc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

/// The default collision decision, independent of sync deletion and move cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RsyncCollisionPolicy {
    MetadataDiffers,
    SourceAlways,
}

impl RsyncCollisionPolicy {
    pub(crate) fn for_mode(mode: TransferMode) -> Self {
        match mode {
            // Sync is copy mode plus destination-only cleanup, not a different
            // collision rule. Keep rsync's existing timestamp granularity.
            TransferMode::Copy => Self::MetadataDiffers,
            TransferMode::Move => Self::SourceAlways,
        }
    }
}

pub(crate) fn parse_progress2_bytes(line: &str) -> Option<u64> {
    static PROGRESS_RE: OnceLock<Regex> = OnceLock::new();
    let re = PROGRESS_RE.get_or_init(|| {
        Regex::new(r"^\s*([0-9][0-9,]*(?:\.[0-9]+)?)([kKmMgGtTpPeE]?)\s+[0-9]{1,3}%")
            .expect("progress regex is static and valid")
    });
    let caps = re.captures(line)?;
    let num_txt = caps.get(1)?.as_str().replace(',', "");
    let unit = caps
        .get(2)
        .map(|m| m.as_str().to_ascii_uppercase())
        .unwrap_or_default();
    let mut val: f64 = num_txt.parse().ok()?;
    let mult = match unit.as_str() {
        "K" => 1024f64,
        "M" => 1024f64.powi(2),
        "G" => 1024f64.powi(3),
        "T" => 1024f64.powi(4),
        "P" => 1024f64.powi(5),
        "E" => 1024f64.powi(6),
        _ => 1.0,
    };
    val *= mult;
    Some(val as u64)
}

pub(crate) fn handle_rsync_stream_line(tx: &mpsc::SyncSender<RsyncStreamEvent>, line: &str) {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Some(bytes) = parse_progress2_bytes(trimmed) {
        let _ = tx.send(RsyncStreamEvent::Progress(bytes));
    } else {
        let _ = tx.send(RsyncStreamEvent::Text(trimmed.to_string()));
    }
}

pub(crate) fn spawn_rsync_stdout_reader(
    stdout: impl Read + Send + 'static,
    tx: mpsc::SyncSender<RsyncStreamEvent>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let reader = io::BufReader::new(stdout);
        for result in reader.lines() {
            match result {
                Ok(line) => handle_rsync_stream_line(&tx, &line),
                Err(err) => {
                    let _ = tx.send(RsyncStreamEvent::Text(format!(
                        "rsync stdout read error: {err}"
                    )));
                    break;
                }
            }
        }
    })
}

pub(crate) fn spawn_rsync_stderr_reader(
    stderr: impl Read + Send + 'static,
    tx: mpsc::SyncSender<RsyncStreamEvent>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut reader = io::BufReader::new(stderr);
        let mut buf = [0u8; 8192];
        let mut pending: Vec<u8> = Vec::new();

        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(err) => {
                    let _ = tx.send(RsyncStreamEvent::Text(format!(
                        "rsync stderr read error: {err}"
                    )));
                    break;
                }
            };
            pending.extend_from_slice(&buf[..n]);

            let mut consumed = 0usize;
            for i in 0..pending.len() {
                let b = pending[i];
                if b == b'\n' || b == b'\r' {
                    if i > consumed {
                        let chunk = &pending[consumed..i];
                        let line = String::from_utf8_lossy(chunk);
                        handle_rsync_stream_line(&tx, &line);
                    }
                    consumed = i + 1;
                }
            }
            if consumed > 0 {
                pending.drain(..consumed);
            }
        }

        if !pending.is_empty() {
            let line = String::from_utf8_lossy(&pending);
            handle_rsync_stream_line(&tx, &line);
        }
    })
}

pub(crate) fn run_rsync_transfer(
    src_path: &str,
    dst_path: &str,
    planned_bytes: u64,
    use_sudo: bool,
    remove_source_during: bool,
    delete_destination_extras: bool,
    collision_policy: RsyncCollisionPolicy,
) -> TransferOutcome {
    run_rsync_transfer_os(
        OsStr::new(src_path),
        OsStr::new(dst_path),
        planned_bytes,
        use_sudo,
        remove_source_during,
        delete_destination_extras,
        collision_policy,
    )
}

fn rsync_command(
    src_path: &OsStr,
    dst_path: &OsStr,
    use_sudo: bool,
    remove_source_during: bool,
    delete_destination_extras: bool,
    collision_policy: RsyncCollisionPolicy,
) -> Vec<OsString> {
    let mut cmd: Vec<OsString> = vec![
        OsString::from("rsync"),
        OsString::from("-aH"),
        OsString::from("--partial"),
        OsString::from("--protect-args"),
    ];
    if collision_policy == RsyncCollisionPolicy::SourceAlways {
        cmd.push(OsString::from("--ignore-times"));
    }
    if delete_destination_extras {
        cmd.push(OsString::from("--delete"));
    }
    if remove_source_during {
        cmd.push(OsString::from("--remove-source-files"));
    }
    cmd.extend([
        OsString::from("--info=progress2,stats2,name0"),
        OsString::from("--"),
        src_path.to_os_string(),
        dst_path.to_os_string(),
    ]);

    privileged_command_os(&cmd, use_sudo)
}

pub(crate) fn run_rsync_transfer_os(
    src_path: &OsStr,
    dst_path: &OsStr,
    planned_bytes: u64,
    use_sudo: bool,
    remove_source_during: bool,
    delete_destination_extras: bool,
    collision_policy: RsyncCollisionPolicy,
) -> TransferOutcome {
    super::copy_engine::install_interrupt_handler();
    let full_cmd = rsync_command(
        src_path,
        dst_path,
        use_sudo,
        remove_source_during,
        delete_destination_extras,
        collision_policy,
    );

    let mut child = match Command::new(&full_cmd[0])
        .args(&full_cmd[1..])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(err) => {
            eprintln!("copy-rs: failed to start rsync: {err}");
            return TransferOutcome {
                rc: 1,
                bytes_done: 0,
                elapsed_s: 0.0,
                progress_snapshot: None,
            };
        }
    };

    let transfer_start = Instant::now();
    print_transfer_columns_header();
    let mut done_bytes: u64 = 0;
    let mut last_report = transfer_start;
    let mut last_done_bytes: u64 = 0;
    let mut last_done_at = transfer_start;
    let mut io_window = ProcessIoWindow::from_pid(child.id());
    let _ = io_window.sample();
    let io_start_counters = io_window.current_totals();
    let src_path_display = src_path.to_string_lossy();
    let dst_path_display = dst_path.to_string_lossy();
    let device_window = DeviceIoWindow::from_transfer_paths(&src_path_display, &dst_path_display);
    let device_start_totals = device_window.current_totals();
    let mut last_device_totals = device_start_totals;
    let mut last_device_at = transfer_start;
    let mut last_io_rates = TransferProgressRates::default();
    let mut eta_estimator = TransferEtaEstimator::default();

    let (event_tx, event_rx) = mpsc::sync_channel::<RsyncStreamEvent>(256);
    let stdout_handle = child
        .stdout
        .take()
        .map(|stdout| spawn_rsync_stdout_reader(stdout, event_tx.clone()));
    let stderr_handle = child
        .stderr
        .take()
        .map(|stderr| spawn_rsync_stderr_reader(stderr, event_tx.clone()));
    drop(event_tx);
    let mut progress_line_active = false;

    let rc: i32 = loop {
        if super::copy_engine::interrupted() {
            let _ = child.kill();
            let _ = child.wait();
            break 130;
        }
        match event_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(RsyncStreamEvent::Progress(bytes)) => {
                if bytes > done_bytes {
                    done_bytes = bytes;
                }
            }
            Ok(RsyncStreamEvent::Text(line)) => {
                if progress_line_active {
                    finish_progress_render_state();
                    progress_line_active = false;
                }
                println!("{}", fsx::terminal::escape_terminal_text(&line));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {}
        }

        let now = Instant::now();
        if now.duration_since(last_report) >= Duration::from_millis(200) {
            last_io_rates = io_window.sample();
            let io_delta = proc_io_deltas(io_start_counters, io_window.last_counters);
            let device_now_totals = device_window.current_totals();
            let device_delta = device_io_deltas(device_start_totals, device_now_totals);
            let dt = now.duration_since(last_done_at).as_secs_f64().max(1e-6);
            last_io_rates.write_all_bps =
                Some(done_bytes.saturating_sub(last_done_bytes) as f64 / dt);
            let dt_dev = now.duration_since(last_device_at).as_secs_f64().max(1e-6);
            last_io_rates.read_complete_bps =
                counter_delta(last_device_totals.0, device_now_totals.0).map(|v| v as f64 / dt_dev);
            last_io_rates.write_complete_bps =
                counter_delta(last_device_totals.1, device_now_totals.1).map(|v| v as f64 / dt_dev);
            last_device_totals = device_now_totals;
            last_device_at = now;
            last_done_bytes = done_bytes;
            last_done_at = now;
            print_transfer_progress_bars(
                now.duration_since(transfer_start).as_secs_f64(),
                planned_bytes,
                Some(done_bytes),
                "Transfer",
                last_io_rates,
                io_delta,
                device_delta,
                None,
                None,
                Some(&mut eta_estimator),
                false,
                false,
            );
            progress_line_active = true;
            last_report = now;
        }

        if let Ok(Some(status)) = child.try_wait() {
            while let Ok(event) = event_rx.recv_timeout(Duration::from_millis(20)) {
                match event {
                    RsyncStreamEvent::Progress(bytes) => {
                        if bytes > done_bytes {
                            done_bytes = bytes;
                        }
                    }
                    RsyncStreamEvent::Text(line) => {
                        if progress_line_active {
                            finish_progress_render_state();
                            progress_line_active = false;
                        }
                        println!("{}", fsx::terminal::escape_terminal_text(&line));
                    }
                }
            }
            break status.code().unwrap_or(1);
        }
    };

    if let Some(h) = stdout_handle {
        let _ = h.join();
    }
    if let Some(h) = stderr_handle {
        let _ = h.join();
    }

    let final_done = if planned_bytes > 0 && rc == 0 {
        planned_bytes.max(done_bytes)
    } else {
        done_bytes
    };
    let io_end_totals = io_window.current_totals();
    let io_delta = proc_io_deltas(io_start_counters, io_end_totals);
    let device_end_totals = device_window.current_totals();
    let device_delta = device_io_deltas(device_start_totals, device_end_totals);
    let total_elapsed_s = transfer_start.elapsed().as_secs_f64().max(1e-6);
    if last_io_rates.write_all_bps.is_none() {
        last_io_rates.write_all_bps = Some(final_done as f64 / total_elapsed_s);
    }
    if last_io_rates.rchar_bps.is_none() {
        last_io_rates.rchar_bps = io_delta.rchar.map(|v| v as f64 / total_elapsed_s);
    }
    if last_io_rates.wchar_bps.is_none() {
        last_io_rates.wchar_bps = io_delta.wchar.map(|v| v as f64 / total_elapsed_s);
    }
    if last_io_rates.read_bytes_bps.is_none() {
        last_io_rates.read_bytes_bps = io_delta.read_bytes.map(|v| v as f64 / total_elapsed_s);
    }
    if last_io_rates.write_bytes_bps.is_none() {
        last_io_rates.write_bytes_bps = io_delta.write_bytes.map(|v| v as f64 / total_elapsed_s);
    }
    if last_io_rates.read_complete_bps.is_none() {
        last_io_rates.read_complete_bps = device_delta
            .read_complete
            .map(|v| v as f64 / total_elapsed_s);
    }
    if last_io_rates.write_complete_bps.is_none() {
        last_io_rates.write_complete_bps = device_delta
            .write_complete
            .map(|v| v as f64 / total_elapsed_s);
    }
    print_transfer_progress_bars(
        transfer_start.elapsed().as_secs_f64(),
        planned_bytes,
        Some(final_done),
        "Transfer",
        last_io_rates,
        io_delta,
        device_delta,
        None,
        None,
        Some(&mut eta_estimator),
        true,
        false,
    );

    TransferOutcome {
        rc,
        bytes_done: final_done,
        elapsed_s: transfer_start.elapsed().as_secs_f64(),
        progress_snapshot: Some(ProgressSnapshot {
            elapsed_s: transfer_start.elapsed().as_secs_f64(),
            planned_bytes,
            write_all_total: Some(final_done),
            phase_label: "Transfer",
            rates: last_io_rates,
            proc_deltas: io_delta,
            device_deltas: device_delta,
            eta_workload: None,
            eta_progress: None,
        }),
    }
}

pub(crate) fn run_rsync_transfer_sources(
    src_paths: &[OsString],
    dst_path: &OsStr,
    planned_bytes: u64,
    use_sudo: bool,
    remove_source_during: bool,
    delete_destination_extras: bool,
    collision_policy: RsyncCollisionPolicy,
) -> TransferOutcome {
    if src_paths.len() <= 1 {
        return run_rsync_transfer_os(
            src_paths
                .first()
                .map(OsString::as_os_str)
                .unwrap_or_default(),
            dst_path,
            planned_bytes,
            use_sudo,
            remove_source_during,
            delete_destination_extras,
            collision_policy,
        );
    }

    let mut aggregate = TransferOutcome {
        rc: 0,
        bytes_done: 0,
        elapsed_s: 0.0,
        progress_snapshot: None,
    };
    for (index, source) in src_paths.iter().enumerate() {
        let transfer = run_rsync_transfer_os(
            source.as_os_str(),
            dst_path,
            if index + 1 == src_paths.len() {
                planned_bytes.saturating_sub(aggregate.bytes_done)
            } else {
                0
            },
            use_sudo,
            remove_source_during,
            delete_destination_extras && index + 1 == src_paths.len(),
            collision_policy,
        );
        aggregate.rc = transfer.rc;
        aggregate.bytes_done = aggregate.bytes_done.saturating_add(transfer.bytes_done);
        aggregate.elapsed_s += transfer.elapsed_s;
        aggregate.progress_snapshot = transfer.progress_snapshot;
        // Rsync status 24 means that files vanished during transfer. It is a
        // partial result, not a successful batch that may be committed or
        // followed by move cleanup.
        if transfer.rc != 0 {
            break;
        }
    }
    aggregate
}

#[cfg(test)]
mod tests {
    use super::*;
    use filetime::FileTime;
    use std::fs;
    use std::path::Path;
    use std::sync::mpsc;

    fn write_timed_file(path: &Path, content: &[u8], seconds: i64) {
        fs::write(path, content).unwrap();
        filetime::set_file_mtime(path, FileTime::from_unix_time(seconds, 0)).unwrap();
    }

    fn run_real_rsync(source: &Path, destination: &Path, policy: RsyncCollisionPolicy, sync: bool) {
        let mut source_arg = source.as_os_str().to_os_string();
        source_arg.push(std::path::MAIN_SEPARATOR_STR);
        let cmd = rsync_command(
            &source_arg,
            destination.as_os_str(),
            false,
            false,
            sync,
            policy,
        );
        let output = Command::new(&cmd[0])
            .args(&cmd[1..])
            .env("LC_ALL", "C")
            .output()
            .expect("selected real-rsync tests require rsync installed on PATH");
        assert!(
            output.status.success(),
            "rsync failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "requires rsync; run the real_rsync_ tests explicitly with --ignored"]
    fn real_rsync_metadata_copy_updates_older_and_newer_but_skips_equal_metadata() {
        const BASE_TIME: i64 = 1_780_000_000;
        for (source_time, destination_time, expected) in [
            (BASE_TIME - 2, BASE_TIME, b"source"),
            (BASE_TIME + 2, BASE_TIME, b"source"),
            (BASE_TIME, BASE_TIME, b"target"),
        ] {
            let fixture = tempfile::tempdir().unwrap();
            let source = fixture.path().join("source");
            let destination = fixture.path().join("destination");
            fs::create_dir(&source).unwrap();
            fs::create_dir(&destination).unwrap();
            write_timed_file(&source.join("file"), b"source", source_time);
            write_timed_file(&destination.join("file"), b"target", destination_time);
            fs::write(destination.join("destination-only"), b"retain").unwrap();

            run_real_rsync(
                &source,
                &destination,
                RsyncCollisionPolicy::for_mode(TransferMode::Copy),
                false,
            );

            assert_eq!(fs::read(destination.join("file")).unwrap(), expected);
            assert_eq!(fs::read(source.join("file")).unwrap(), b"source");
            assert_eq!(
                fs::read(destination.join("destination-only")).unwrap(),
                b"retain"
            );
        }
    }

    #[test]
    #[ignore = "requires rsync; run the real_rsync_ tests explicitly with --ignored"]
    fn real_rsync_source_always_overwrites_equal_metadata_without_source_cleanup() {
        let fixture = tempfile::tempdir().unwrap();
        let source = fixture.path().join("source");
        let destination = fixture.path().join("destination");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&destination).unwrap();
        write_timed_file(&source.join("file"), b"source", 1_780_000_000);
        write_timed_file(&destination.join("file"), b"target", 1_780_000_000);
        fs::write(destination.join("destination-only"), b"retain").unwrap();
        let source_meta = fs::metadata(source.join("file")).unwrap();
        let destination_meta = fs::metadata(destination.join("file")).unwrap();
        assert_eq!(source_meta.len(), destination_meta.len());
        assert_eq!(
            source_meta.modified().unwrap(),
            destination_meta.modified().unwrap()
        );

        run_real_rsync(
            &source,
            &destination,
            RsyncCollisionPolicy::for_mode(TransferMode::Move),
            false,
        );

        assert_eq!(fs::read(destination.join("file")).unwrap(), b"source");
        assert_eq!(fs::read(source.join("file")).unwrap(), b"source");
        assert_eq!(
            fs::read(destination.join("destination-only")).unwrap(),
            b"retain"
        );
    }

    #[test]
    #[ignore = "requires rsync; run the real_rsync_ tests explicitly with --ignored"]
    fn real_rsync_sync_uses_metadata_copy_rule_and_deletes_only_destination_extras() {
        let fixture = tempfile::tempdir().unwrap();
        let source = fixture.path().join("source");
        let destination = fixture.path().join("destination");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&destination).unwrap();
        write_timed_file(&source.join("file"), b"source", 1_780_000_000);
        write_timed_file(&destination.join("file"), b"target", 1_780_000_002);
        write_timed_file(&source.join("same"), b"same", 1_780_000_000);
        write_timed_file(&destination.join("same"), b"same", 1_780_000_000);
        fs::write(destination.join("destination-only"), b"remove").unwrap();

        run_real_rsync(
            &source,
            &destination,
            RsyncCollisionPolicy::for_mode(TransferMode::Copy),
            true,
        );

        assert_eq!(fs::read(destination.join("file")).unwrap(), b"source");
        assert_eq!(fs::read(destination.join("same")).unwrap(), b"same");
        assert!(!destination.join("destination-only").exists());
        assert_eq!(fs::read(source.join("file")).unwrap(), b"source");
        assert_eq!(fs::read(source.join("same")).unwrap(), b"same");
    }

    #[test]
    fn default_collision_policy_depends_on_copy_or_move_not_sync_cleanup() {
        assert_eq!(
            RsyncCollisionPolicy::for_mode(TransferMode::Copy),
            RsyncCollisionPolicy::MetadataDiffers
        );
        assert_eq!(
            RsyncCollisionPolicy::for_mode(TransferMode::Move),
            RsyncCollisionPolicy::SourceAlways
        );
    }

    #[test]
    fn collision_policy_and_cleanup_flags_are_independent_with_or_without_privilege() {
        for use_sudo in [false, true] {
            for remove_source in [false, true] {
                for delete_extras in [false, true] {
                    for policy in [
                        RsyncCollisionPolicy::MetadataDiffers,
                        RsyncCollisionPolicy::SourceAlways,
                    ] {
                        // Privileged commands are inspected as data only. This
                        // test never launches sudo or changes user files.
                        let cmd = rsync_command(
                            OsStr::new("source"),
                            OsStr::new("destination"),
                            use_sudo,
                            remove_source,
                            delete_extras,
                            policy,
                        );
                        let has = |option: &str| cmd.iter().any(|arg| arg == option);
                        assert!(!has("--size-only"));
                        assert!(!has("--update"));
                        assert!(!has("--checksum"));
                        assert_eq!(
                            has("--ignore-times"),
                            policy == RsyncCollisionPolicy::SourceAlways
                        );
                        assert_eq!(has("--delete"), delete_extras);
                        assert_eq!(has("--remove-source-files"), remove_source);
                        let executable_index = if use_sudo {
                            assert_eq!(cmd[0], "sudo");
                            assert_eq!(cmd[1], "--");
                            2
                        } else {
                            0
                        };
                        assert_eq!(cmd[executable_index], "rsync");
                        assert_eq!(
                            &cmd[cmd.len() - 3..],
                            ["--", "source", "destination"].map(OsString::from)
                        );
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn collision_policy_preserves_non_utf8_paths_and_operand_boundary() {
        use std::os::unix::ffi::OsStringExt;

        let source = OsString::from_vec(b"-source-\xff".to_vec());
        let destination = OsString::from_vec(b"-destination-\xfe".to_vec());
        let cmd = rsync_command(
            &source,
            &destination,
            false,
            false,
            false,
            RsyncCollisionPolicy::MetadataDiffers,
        );
        assert_eq!(cmd[cmd.len() - 3], "--");
        assert_eq!(cmd[cmd.len() - 2], source);
        assert_eq!(cmd[cmd.len() - 1], destination);
    }

    #[test]
    fn handle_rsync_stream_line_emits_progress_event() {
        let (tx, rx) = mpsc::sync_channel(8);
        handle_rsync_stream_line(&tx, "   1,024  10%   1.00MB/s    0:00:00");
        match rx.recv().expect("event") {
            RsyncStreamEvent::Progress(bytes) => assert_eq!(bytes, 1024),
            RsyncStreamEvent::Text(line) => panic!("expected progress, got text: {line}"),
        }
    }

    #[test]
    fn handle_rsync_stream_line_emits_text_event() {
        let (tx, rx) = mpsc::sync_channel(8);
        handle_rsync_stream_line(&tx, "building file list ...");
        match rx.recv().expect("event") {
            RsyncStreamEvent::Text(line) => assert_eq!(line, "building file list ..."),
            RsyncStreamEvent::Progress(bytes) => panic!("expected text, got progress: {bytes}"),
        }
    }
}
