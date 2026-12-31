# copy

Rust CLI for local filesystem transfers with preview/confirm flow.

Use `copy --move --create-destination-directory SOURCE DESTINATION` to create
DESTINATION (including missing parents) as a container and move SOURCE into it
under its original basename. Without this option, a missing destination is the
new name of the source. This option supports local transfers and rejects
`--contents-only` and `--sync`. Directory creation happens before planning, so
empty directories remain after `--preview` or cancellation. Existing files and
symlinks at the container path are rejected.

## Requirements

- Linux
- Rust toolchain (`cargo`)
- `rsync` (used for remote endpoints and privileged transfers)

Cargo fetches [fsx-core](https://github.com/Terrydaktal/fsx-core) at the
revision pinned in `Cargo.toml` and `Cargo.lock` with the `terminal`,
`scan` and `delete` features. No sibling checkout is required.
Descriptor-relative cleanup beneath a pinned directory requires Linux `openat2`.
Opening a physical publication parent on Android uses component-wise, no-follow
handles; intermediate directories need search permission only. Copy does not
link SQLite, contact a search daemon, or read a search index.

Local sync rechecks manifest entries relative to pinned directories, processes
independent files in storage-aware batches, and removes directories child-first
only when empty. Move cleanup verifies file contents or link targets before
removing sources. Recursive removal is reserved for authorized trees such as
replaced destinations and staging directories. Same-filesystem rename and the
remote transfer backend do not go through the recursive engine.

## Project Structure

```text
copy/
├── .gitignore
├── Cargo.toml, Cargo.lock # standalone package, profiles and pinned dependencies
├── APP-VERSION           # tracked version epoch for Copy's own full Git history
├── build-support/        # canonical version allocator and embedded metadata helpers
├── build.rs              # stamps application version, revision and dirty state
├── copy                  # launcher script (builds + runs Rust binary)
├── README.md
├── src/
│   ├── app/              # command dispatch and local/remote lifecycle
│   ├── domain/           # shared transfer, progress, and ETA types
│   ├── output/           # preview, summary, terminal rendering, ETA model
│   ├── plan/             # path resolution, scanning, collision policy
│   ├── transfer/         # Rust I/O, rsync, cleanup, backup, telemetry
│   ├── cli.rs             # argument parsing and help
│   └── runtime.rs         # media detection, worker and writeback limits
├── tools/build/          # release-vs-diagnostic overhead smoke test and budget
└── tests/
    ├── verify.sh, coverage.sh       # local release/diagnostic gate and coverage
    ├── test_standalone.py           # binary version, ELF metadata and Git identity
    ├── output_contract/             # black-box preview cases, generator, oracle, golden
    ├── test_cli_matrix.py, test_copy_cli.py
    ├── test_copy_journal.py, test_copy_faults.py
    └── test_remote_ssh.py, test_copy_linux_faults.sh
```

## Command

```bash
./copy [OPTIONS] [--preview] [--preview-lite] SOURCE DESTINATION
```

Use `./copy --version` (or `-V`) to print the compiled application version.
For incident reports this prints Copy's own package and Git revision (also
recorded by operation journals), not the revision of the shared library:

```bash
./copy --build-info
```

- Default mode: copy
- Move mode: `-m`, `--move`

## Flags

- `-m`, `--move`
  - Move mode (transfer then remove source data).
- `-s`, `--sudo`
  - Run privileged transfer/removal commands through `sudo`.
- `-o`, `--overwrite`
  - Replace conflicting destination target instead of merge behavior.
- `-c`, `--contents-only`
  - Merge source contents directly into destination path (no source-basename nesting).
- `-b`, `--backup`
  - Create timestamped backup when destination data would be merged/replaced.
- `--sync`
  - Make the destination tree match the source using native Rust transfer and cleanup phases for local, non-elevated operations.
  - Copy files whose type, size, or modification time differs, then delete destination-only entries after the transfer has flushed.
  - Remote and `--sudo` sync operations retain the rsync backend.
- `--verify`
  - Compare SHA-256 digests before publishing staged files and hardlinks. An explicitly followed destination symlink uses an in-place write, so verification happens after that write.
  - Local Rust backend only. Verification is opt-in because it performs a second read pass over each regular file.
- `--replace-dest-symlink`
  - Replace the destination link itself; without it, a destination symlink is followed for regular-file copies.
- `--collision POLICY`
  - Select the winner for file-vs-file conflicts inside local directory merges.
  - Copy defaults to `source:metadata-differs`: replace a colliding destination when its type, size, or modification time differs from the source.
  - Move defaults to `source:always`: transfer the explicitly supplied source before source cleanup.
  - `source:size-differs`, `source:newer`, and other conditional policies remain available explicitly.
  - Preview `Mod`/`Ident` classification is policy-independent: regular files are `Ident` only when destination type, size, and modification time match. The selected collision policy separately controls whether they are transferred.
  - Sync uses the same size/mtime quick-check principle as default copy, but rejects `--collision` so the source remains authoritative for mirroring.
- `-v`, `--verbose`, `--showall`
  - Show hierarchical preview: up to 5 changed entries per level (modified first), expand only modified folders, and abbreviate remaining new/modified/unchanged/removed counts.
- `--preview`
  - Run only the preview phase and exit (no confirmation prompt, no transfer).
- `--preview-lite`
  - Faster preview-only mode that skips exact byte scanning when destination tree is brand-new.

## Default Collision Behavior

For colliding regular files, the defaults are:

| Mode | Existing destination file | Destination-only entries | Source after success |
| --- | --- | --- | --- |
| Copy | Source replaces files whose size or modification time differs | Keep | Keep |
| Move | Source wins even when size and modification time match | Keep | Remove only after successful transfer and safe cleanup |
| Sync | Source replaces files whose size or modification time differs | Delete | Keep |

Sync is a one-way mirror, not a two-way merge and not a move. Its regular-file
comparison is not a third collision policy: it follows default Copy's metadata
rule. Sync additionally reconciles conflicting entry types and destination-only
entries. Source wins even when the destination is newer. Move's source-always
default avoids treating matching metadata alone as grounds to skip replacing a
colliding destination; separate cleanup checks still protect source deletion.

The rsync backend now selects these defaults explicitly: normal size/mtime quick
checks for Copy/Sync, and `--ignore-times` for Move. It does not implicitly enable
`--size-only`. This applies to single-source, staged overwrite and multi-source
local transfers, and supported remote copies/syncs. Remote moves remain refused.
Explicit `--collision` overrides remain limited to non-sync Rust transfers.

Exact size/mtime matches are metadata checks, not a guarantee of byte identity.
When only one timestamp has a fractional part but both are in the same second
and the file sizes match, the Rust backend compares bytes before treating the
difference as timestamp rounding. A read error never proves equality.
Explicit newer/older policies use the original timestamps. Remote rsync
retains its whole-second quick check.

Focused requirements (owner: Copy transfer backends):

| Requirement | Observable contract / automated check |
| --- | --- |
| COLLISION-COPY-METADATA | Equal-sized files with older or newer source mtimes are updated, while matching metadata and destination-only entries are preserved; real localhost SSH tests exercise both directions. |
| COLLISION-MOVE-SOURCE | Source-always selects `--ignore-times`, replaces equal-size/equal-time differing content, and leaves source removal to the existing post-transfer cleanup. |
| COLLISION-SYNC-MIRROR | Sync uses metadata comparisons, keeps sources and deletes destination-only entries only in sync mode. |
| COLLISION-ARGV-SAFETY | Typed policy reaches single, staged, batch and remote dispatch; policy selection preserves privilege, deletion, partial-transfer and end-of-options arguments. |

Coverage lives in `src/transfer/rsync.rs` and `tests/test_remote_ssh.py`. Ordinary
Rust policy tests do not require rsync. Explicitly selected `real_rsync` tests
require a local rsync binary and execute without privilege escalation; CI also
runs the remote CLI tests against production and diagnostic artifacts.

## Backend Selection

- Preview uses the same fsx metadata walker for source and destination. Small comparisons stay serial, while larger plans merge worker-local results.
- Local, non-elevated copy, move, and sync operations use the Rust backend.
- The Rust backend tunes worker count, buffering, and writeback pacing for NVMe, HDD, and other media.
- Local directory scans use the shared fsx storage detector and walk rotational disks serially, including Btrfs on LUKS. Transfer concurrency is tuned separately.
- Remote endpoints and `--sudo` force the rsync backend.
- Local operands stay as raw OS paths through argument parsing and resolution, so non-UTF-8
  filenames are preserved. Remote endpoint syntax remains UTF-8 text by definition.
- The Rust backend stages regular-file and symlink replacements. A followed destination symlink is a distinct in-place write, never a hardlink anchor. Other planned names for the same regular source inode share a single payload.
- Local pre-merge backups use an iterative physical walk of the old destination. The backup keeps hardlinks within its own tree and restores directory modes and timestamps after creating the children.
- If a destination arrives during directory replacement, Copy will not overwrite it to restore the original. Check the reported `.copy-rs-rollback-*` path before retrying. Interrupted transfers can also leave `.copy-rs-partial-*` files.
- Final regular-file creation and atomic publication use descriptor-relative, no-follow parent opens on Linux. A symlinked ancestor is rejected rather than allowing a path race to redirect the transfer; an existing final destination symlink keeps the documented follow-or-replace policy.
- Every local and remote operation, including multi-source batches, has a durable, private journal under `$XDG_STATE_HOME/copy-rs` (or `$HOME/.local/state/copy-rs`). Known failures remain available for inspection without repeated warnings. New journals hold an operation lock so concurrent commands do not label a running transfer interrupted; genuinely interrupted operations receive one concise notice per unresolved transition. See **Operation history and acknowledgement** below.
- The Rust backend handles `SIGINT` and `SIGTERM` at copy-buffer checkpoints, returns a non-zero interrupted status, and skips move cleanup when the transfer was interrupted. Rsync-backed modes also terminate and reap their child process when the wrapper receives either signal.
- Rsync uses `--partial` and `--protect-args`, but exit status 24 is treated as an incomplete transfer and never committed as a move.
- Incomplete source or destination scans fail closed before sync deletion or move cleanup.
- Local move cleanup validates source identity and destination content before deletion, then flushes the source filesystem separately.
- ETA forecasting uses the planned operation order, actual out-of-order completion markers, per-file-size-bin fixed/byte cost models, capacity-regime detection, and a stage-aware writeback forecast.
- ETA P10/P50/P90 values come from sampled model forecasts rather than fixed display offsets. Completed forecasts are atomically updated under a private lock as bounded numeric, path-free priors keyed by the source/destination device pair and media class under `$XDG_STATE_HOME/copy-rs/eta-priors.v2` (or `$HOME/.local/state/copy-rs/eta-priors.v2`). Set `COPY_RS_DISABLE_ETA_PRIORS=1` to disable loading and saving them.

## Operation history and acknowledgement

These standalone commands do not plan, start, resume or retry a transfer:

```sh
copy --history
copy --history 12345-1786542512313016209
copy --acknowledge 12345-1786542512313016209
```

Use the operation ID shown by `--history`, not a source/destination path. These
commands cannot be combined with transfer operands or options, including
`--move`, `--preview` or privilege escalation.

- `--history` lists retained journals; adding an ID inspects that operation.
  Inspection is read-only and does not mark a notice shown or acknowledged.
- `--acknowledge ID` records that an inactive operation has been reviewed. It is
  idempotent and preserves both the journal and its actual outcome. Acknowledging
  an interrupted or failed operation does **not** mark it successful or verify
  any files. The acknowledgement applies to the current journal revision, not
  permanently to its ID: a later unresolved transition can be reported again.
  Active operations and uncertain states or owners cannot be acknowledged.
- Known `failed` and `aborted` outcomes stay quiet on subsequent copy/move runs,
  including intentional cancellations. Their original error remains authoritative.
- An unresolved transfer/publication whose owner is no longer active gets one
  aggregate notice on the next normal invocation, with a pointer to `--history`.
  Durable notification markers prevent the same transition being announced by
  every subsequent invocation, including concurrent commands.
- Fresh journals record process identity and hold an exclusive operation lock.
  Legacy journals remain readable; an ambiguous live legacy PID is treated
  conservatively, not guessed to be an interrupted operation.
- Successful operations clear their own journal. A later successful operation
  never resolves an older journal merely because the paths match.
- Notification and acknowledgement metadata are separate from transfer state.
  Retained journals are no longer automatically deleted by a 128-file pruning
  pass, and this change does not delete or acknowledge existing user journals.
  All retained diagnostics remain private; command output escapes terminal
  controls, and IDs cannot select arbitrary files or traverse symlinks.

Journal files are diagnostic evidence, not a backup of transferred data. Neither
a stale journal nor a progress counter proves that files are missing or intact;
use content verification when that assurance is required.

Focused verification requirements (owner: Copy operation lifecycle):

| Requirement | Observable contract / automated check |
| --- | --- |
| JOURNAL-KNOWN-FAILURE | Historical failed/aborted journals remain byte-for-byte intact and do not repeat crash warnings. |
| JOURNAL-INTERRUPTED-ONCE | A definitely inactive unresolved transition produces one summary; subsequent/concurrent invocations stay quiet; a new unresolved transition can be reported. |
| JOURNAL-ACTIVE-OWNER | A held operation lock or conservatively live legacy owner is never reported interrupted or acknowledged. |
| JOURNAL-HISTORY-READONLY | List/inspect never create state, notices, acknowledgements, source or destination files. |
| JOURNAL-ACK-EVIDENCE | Acknowledgement is idempotent, preserves outcome/evidence and never resumes a transfer or marks it complete. |
| JOURNAL-INPUT-SAFETY | Invalid/mixed CLI arguments, traversal IDs, symlinks, oversized/malformed records and control-character labels cannot redirect writes or inject terminal controls. |
| JOURNAL-SUCCESS-INDEPENDENT | A successful later copy removes only its own journal, without resolving unrelated older operations. |

Cases live in `tests/test_copy_journal.py` and the journal module's Rust tests.
The local verification gate runs the black-box suite against both diagnostic
and production artifacts. Run just the journal suite from this repository:

```sh
COPY_RS_COPY_BIN="$PWD/target/release/copy-rs" \
  python3 -B -m unittest discover -s tests -p test_copy_journal.py -v
```

## Performance Build Settings

- The development launcher asks Cargo for the up-to-date locked release
  artifact and runs it in the caller's working directory. For normal use,
  invoke the built binary directly to avoid Cargo startup overhead.
- Release profile uses aggressive optimization (`opt-level=3`, `lto=fat`, `codegen-units=1`, stripped symbols)
  with unwinding enabled so transfer cleanup can return errors rather than aborting the process.
- No host-specific `target-cpu=native` tuning is applied by default.

## Runtime Behavior

- `SOURCE/*` is treated as contents-only mode (same as `-c` on `SOURCE/`).
- Parent/self-overlap safety is enforced.
- Local mode performs a destination free-space preflight using filesystem stats before transfer (no sudo required).
- Local Rust copy/sync opens every planned regular source before confirmation and aborts without destination writes if any file is unreadable.
- Move mode cleans empty source directories after transferred files are removed.
- Directory and file atime/mtime are preserved; hard-linked regular files are recreated as hard links when the manifest identifies them.
- HDD scheduler changes are disabled by default because they are system-wide and cannot be safely restored after interruption. Set `COPY_RS_SET_HDD_SCHEDULER=1` to opt in.
- Remote moves are refused: remote durability and post-transfer source cleanup cannot be verified safely by the local process.
- Mode line and preview output remain compatible with the previous CLI behavior.

Copy uses `fsx` for metadata, storage hints, directory traversal, counts, private locks
and descriptor-relative cleanup. Local transfers use the manifest for directory creation,
timestamps and authorized cleanup; those steps do not rediscover the tree. Transfer
manifests, collision policy, hard-link recreation, sparse/reflink copying, remote execution, and
progress/ETA behavior remain Copy-specific because they are transfer decisions rather than
filesystem facts.

## Build

Use a full Git clone (not a shallow checkout or a source-only tarball), Rust,
and Python 3.11 or later. The build uses the canonical helpers from
`version/build-support` to combine the tracked `APP-VERSION` epoch, Copy's
own commit count, and a local build counter in the ignored `.app-version/`
directory. The deployed binary does not need Git or Python to report its
version. The version shown by `--version` is also reported by `--build-info`
and embedded in the ELF `.program_metadata` section.

```bash
cargo build --locked --release
```

The executable is `target/release/copy-rs` by default. Build with
`--profile release-symbols` for an optimized unstripped artifact, or
`--profile diagnostic --features diagnostic-hooks` for fault injection.
The normal release excludes those hooks. For Android, check the standalone
dependency graph with `cargo check --locked --no-default-features --target
aarch64-linux-android`; use an Android NDK linker when building the executable.

## Test

`HELP-DECISION-TREE` (owner: Copy CLI) is covered by
`test_help_decision_tree_has_aligned_space_only_branches`: the rendered help
must use spaces rather than tabs, align nested questions and branch connectors,
and retain the copy/move collision and overwrite decisions. It runs in the
existing CLI suite against both production and diagnostic builds.

```bash
tests/verify.sh
```

This includes real localhost SSH/rsync round trips, process-level signal tests, every hard-crash
journal/publication boundary, corruption checks, and adversarial mutation between preview,
preflight, execution, and publication. The unprivileged verification gate
requires Python 3.11+, jq, objcopy, rsync and OpenSSH client/server; it uses private
fixtures. Both artifacts run the 31 preview contracts in `tests/output_contract/`,
including the generated command families, independent filesystem oracle and
reviewed text snapshot. To run just this suite on the default release binary:

```bash
python3 -B -m unittest discover -s tests/output_contract -v
```

After building both artifacts, `python3 tools/build/diagnostic-overhead.py`
checks the reviewed release-vs-diagnostic timing budget on a 32-file preview
and verifies that only the diagnostic binary contains the crash hook. This
smoke benchmark is not a transfer-throughput test.

`tests/coverage.sh` records Copy-only LCOV output and enforces the
configured line and branch floors with nightly Rust and cargo-llvm-cov.
Tests that genuinely need authority remain explicit
opt-ins: run `COPY_RS_RUN_SUDO_TEST=1` in an interactive terminal for the real `sudo` path. Run the
isolated loopback-filesystem harness as root with `COPY_RS_RUN_ROOT_FAULT_TESTS=1` for ENOSPC,
read-only, and removed-device failures. The harness only creates a temporary image and loop mount
beneath `/tmp` and validates its exact targets before cleanup.
