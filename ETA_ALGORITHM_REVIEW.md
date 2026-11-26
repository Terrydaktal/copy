# ETA Estimator

The live estimator is implemented by `TransferEtaEstimator` in
`src/output/eta.rs`, with a bounded cumulative-counter window in
`src/output/eta/throughput.rs`.
It predicts the remaining logical transfer time while accounting for known file
work and sustained throughput. It cannot know future cable changes, competing
I/O, phone pauses or failures; its confidence bounds are advisory, not a promise
of the eventual finish time. A timer that only decreases would hide real
slowdowns rather than improve accuracy.

## Inputs

The progress ticker samples every 200 ms:

- logical bytes accepted by the transfer loop (`write_all_total`);
- planned logical bytes;
- process I/O counters from `/proc/<pid>/io`;
- device counters from `/proc/diskstats`;
- completed files by size bin and completed directories;
- the pre-scanned remaining file and directory workload.

The estimator aggregates byte observations into approximately one-second
statistical buckets. The 200 ms cadence remains a UI requirement and is not
treated as independent evidence at every tick.

## Regime model

Positive bucket rates are modelled in log space. The estimator maintains up to
64 online run-length hypotheses. Each hypothesis contains:

- the time since its most recent regime change;
- a running log-rate mean and variance;
- a normalized posterior probability.

The predictive likelihood is Student-t-like and supplies advisory uncertainty.
The central forecast is deterministic: newly drawn simulation noise must not
move the displayed finish time on every UI tick. A guard confirms severe changes
when a sequential byte rate falls below 12.5% of the previous capacity, or rises
above 8 times it. Moderate changes use 60% and 1.67 times with a longer
confirmation period. Severe changes require three seconds of evidence and
moderate changes four; changing direction or severity restarts confirmation.
Unconfirmed outliers do not also pull the capacity estimate towards themselves.

Positive byte observations include the time spent in intervening idle buckets.
For example, 80 MiB delivered every four seconds is a 20 MiB/s service, not an
80 MiB/s service with inexplicable repeated stalls. Time-weighted capacity
updates avoid dependence on the number of UI callbacks. A progressing file is
eligible for learning even below 4 MiB/s; otherwise an actual slow transfer could
retain a stale fast-capacity forecast indefinitely.

The whole-transfer average is not used as a permanent forecast weight. Once a
sequential-capacity change is confirmed, the remaining-byte forecast uses the
new regime instead of retaining the obsolete cache-backed rate.

## Workload model

The scan is represented by eight logarithmic regular-file size bins and a
directory count. Every completed file increments its size-bin count and byte
count atomically. Every completed directory increments the directory count.

The estimator learns object costs online from completed files, directories and
metadata operations. It retains any modeled per-segment cost beyond byte
service. The remaining producer time is approximately:

```text
remaining bytes / sequential capacity
  + remaining modeled object/metadata overhead
```

This prevents a temporary run of tiny files from redefining the large-file
device capacity. Conversely, when the transfer is dominated by tiny files, the
learned object cost prevents the current tiny-file byte rate from being applied
to all remaining large bytes.

Remaining byte service uses the actual logical byte counter, including partially
copied files. A 132 GiB file does not retain 132 GiB of byte service until its
final publication. File counts and learned object costs remain independent.

The model uses the planned workload histogram. It does not claim an exact
future operation order because the Rust backend executes regular files in
parallel; the manifest's lexical order is not a reliable execution order.

## Pipeline model

Device throughput remains visible in the progress table, but ordinary process
I/O and device-wide diskstats are **not** compatible logical-byte counters.
Compression, sparse files, reflinks, FUSE/MTP and unrelated device activity can
all break the equivalence. Production progress currently marks these counters
unaligned, so they do not set a hard forecast for all remaining logical bytes.

Only a caller explicitly supplying transfer-scoped, aligned byte counters can
enable the advisory pipeline model:

```text
write backlog = aligned submitted bytes - aligned completed bytes
read backlog  = aligned submitted bytes - aligned completed bytes
```

Drain rates use cumulative differences over a ten-second arithmetic window,
including zero intervals, not an instantaneous 200 ms denominator. Missing or
reset counters rebaseline the window. Boundary interpolation reduces callback
cadence bias; retained history is capped at 1,024 samples per stage. Producer
and drain service overlap: draining 50 MiB while producing 100 MiB leaves a
50 MiB queue, not the original 100 MiB queue.

## Display stability

The displayed ETA is derived from a predicted finish timestamp rather than
smoothing remaining seconds directly:

- stable operation uses a confidence-dependent two-to-six-second response;
- a confirmed capacity regime change uses a faster 0.75-second response for five
  seconds, without repeatedly snapping to unsmoothed samples;
- a short zero-progress interval advances the predicted finish timestamp so the
  ETA freezes instead of counting down falsely;
- after five seconds without progress the numerical ETA is suppressed as
  `unknown` by the renderer;
- resumption starts a new recent-rate window rather than extrapolating the old
  outage across every future byte;
- the displayed value is rounded only at the final presentation step.

The estimator internally keeps P10, P50, P90, confidence, and activity state.
Set `COPY_RS_ETA_DEBUG=1` to append those values to the live progress line.
Normal output retains the existing layout and shows a smoothed central forecast.
Sampling supplies surrounding advisory bounds, not random movement of that
central target. There is no arbitrary upper limit: a continuing 256 KiB/s
transfer can correctly have an ETA of several days.

## Completion semantics

The transfer ETA targets logical completion of the copy loop. Flush and cleanup
are separate phases in the command and continue to report their own counters.
The pipeline estimate can account for observed downstream drain before logical
completion, but no userspace counter can prove durable device completion until
the explicit flush operation returns.

## Known limits

- Device-completion counters remain device-wide rather than per-process.
- Extended attributes, sparse extents, hardlinks, and metadata operations are
  not currently separate workload classes.
- Remote and rsync transfers without a local manifest use the robust byte-regime
  model but cannot use file-composition costs.
- Optional profile/media priors can be loaded, but current observations must
  replace obsolete byte capacity. The pre-existing local completion/prior-saving
  lifecycle is unchanged by this stability fix.
- Learned per-file costs and future workload order are estimates; they cannot
  provide a universally exact finish time, especially across workload changes.

These limits are surfaced through the confidence value rather than hidden by a
false precision claim.

## Failure case covered

The previous failure displayed a 48-second ETA while approximately 28 GiB
remained at 9.7 MiB/s after a cache-backed phase. The current model detects the
sequential capacity collapse within the confirmation window, starts the rate
estimate at the detected transition, and no longer blends the old whole-transfer
average into the forecast.

The October 2026 GVfs/MTP regression is preserved by deterministic tests using
132 GiB and 20 MiB/s. Before this fix, a 0.2-second unaligned device dip changed
the displayed estimate from an expected 6,698 seconds to 37,389 seconds. Tests
also exposed an unfinished-file countdown plateau, burst-only capacity learning,
short positive logical-rate dips, a sub-4-MiB/s learning floor and double-counted
pipeline drainage. First failing logs are retained locally in the ignored
`target/eta-before.3CGJ59/` directory, alongside the original estimator source.

## Focused regression inventory

Owned by Copy's ETA module; run with
`cargo test -p copy-rs output::eta` and `cargo test -p copy-rs domain::eta`
(also run with `--release` and
`--no-default-features`). The physical schedules use independent arithmetic
service-time oracles, predefined 20% forecast tolerances, and no wall-clock
sleeps, user files or mutable global environment. All cases are in
`src/output/eta/regression_tests.rs` unless noted.

| Requirement | Executable case / oracle |
| --- | --- |
| ETA-DEVICE-DIP | `unaligned_device_dips_do_not_extrapolate_all_remaining_logical_bytes`: read/write/both, tiny-positive/zero/missing counters, 0.2/1/2-second dips; every displayed tick and central forecast. |
| ETA-LOGICAL-DIP | `brief_positive_logical_rate_dips_track_the_finite_physical_delay_not_a_permanent_collapse`: exact finite-delay completion for 1/2-second payload-rate dips. |
| ETA-INFLIGHT-BYTES | `ordered_single_large_file_eta_counts_inflight_bytes_before_file_completion`: known remaining bytes while the file count stays zero. |
| ETA-SUSTAINED-CHANGE | `sustained_slowdown_and_recovery_replace_obsolete_capacity_within_ten_seconds`: 20→5→20 MiB/s, bounded settling, not a frozen timer. |
| ETA-SLOW-STREAM | `unfinished_ordered_file_learns_legitimately_slow_capacity_below_four_mib_per_second`: 1 MiB/s and 256 KiB/s with a real unfinished plan; legitimate long ETA and recovery. |
| ETA-CHANGE-DIRECTION | `opposite_direction_capacity_candidates_cannot_combine_their_confirmation_time`: opposite trends cannot pool evidence; sustained-change positive control. |
| ETA-STALL-RESUME | `short_stall_freezes_long_stall_is_unknown_and_resumption_recovers`: short hold, unknown after five seconds, finite accurate recovery. |
| ETA-BURST-CADENCE | `periodic_bursts_track_actual_future_completion_across_tick_cadences`: 80 MiB every four seconds at 50/200/1,000 ms and irregular callback cadences. |
| ETA-SAMPLE-BOUNDARIES | Duplicate/unchanged samples, missing/nonfinite rate hints and backwards elapsed clocks cannot corrupt the forecast. |
| ETA-PIPELINE-OVERLAP | `aligned_pipeline_producer_and_drain_work_overlap_instead_of_double_counting`: independently derived two-second fluid-pipeline completion, not three seconds. |
| ETA-COUNTER-WINDOW | Ten tests in `src/output/eta/throughput.rs`: exact arithmetic rates, resets, missing/invalid observations, cadence interpolation, zero periods, bounded history and precision near `u64::MAX`. |
| ETA-WORK-COUNTS | `src/domain/eta/tests.rs`: file, directory and metadata categories are disjoint; the 33-file/37-metadata incident reports 33 files, not 70; out-of-order and duplicate completion events conserve counts across 256-operation segment boundaries and leave no phantom ETA work. |
| PROGRESS-FILE-TOTAL | `tests/test_copy_cli.py` progress cases: successful quick copy, merge, move, sync and directory-only transfers end at the true transferred-file count and 100%; metadata, skipped identical files and unrelated destination files do not inflate the Files total. |

The 22 October 2026 quick-copy regression displayed `33 / 70` after copying all
33 planned files: 37 directory timestamp operations also fell through into the
file count. Metadata operations now stop after updating their own category,
matching the completion path. Tests preserve the original 33-file/37-metadata
case and check that a completed workload has no remaining file, byte, directory
or metadata work. CLI cases also cover zero-byte files and zero-file directory
transfers, including real PTY redraws; CI runs them against both production and
diagnostic artifacts.

## Local verification, 16 October 2026

- 88 Copy Rust tests passed with all features and again without default features.
- 29 ETA tests passed in the optimized release test profile.
- The uninstrumented default release binary passed 89 Copy CLI tests, the
  96-case CLI matrix and the workspace's 77 release output contracts.
- Workspace Clippy passed with CI's existing explicit allowlist; formatting and
  diff checks passed. Three isolated throughput-helper mutants were rejected.
- The initial estimator failed three independent regressions: the unaligned
  device dip, unfinished-file countdown and periodic-burst schedule. Additional
  red logs preserve the logical-dip, genuinely slow-stream and pipeline-overlap
  failures before their respective corrections. No assertions were relaxed.

Release binary SHA-256:
`a728379cb74c6b9a2a19a852892ac2b4960713295b598f9f050d8a2473aa1252`.
Raw local test/build logs and the pre-fix estimator are ignored artifacts under
`target/eta-before.3CGJ59/`. The running phone transfer retained its original
process/executable inode and was neither stopped nor restarted. Therefore a
post-fix real MTP transfer has **not** been measured; the new estimator applies
to subsequent invocations. Android/device and clean-machine symbolization
checks were not rerun for this estimator-only change.
