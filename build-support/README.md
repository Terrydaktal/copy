# Application Build Versioning

## Layout

```text
APP-VERSION                         tracked manual epoch: 0.HISTORY_GENERATION
build-support/
  app_version.py                    commit count, locked counter and frozen metadata
  app_version.rs                    Cargo build-script adapter
  app_version_runtime.rs            early, headless --version/-V handler
  AppVersion.cmake                  CMake executable integration
  stamp_bundle.cjs                   Node/Electron/web bundle build stamp
  build_go.py                        Go linker-version build entry point
  app_backend.py                     Python wheel/sdist/editable build adapter
  python_runtime.py                  template for the packaged version reader
  script_version.py                  explicit loose-script build/stamp adapter
  script_runtime.py                  bounded, hash-checked runtime-only stamp reader
  AppVersion.gradle.kts              Android variant/default versionName adapter
  AppVersionTask.gradle.kts           cached configuration preview + build reservation
  app-version.json                   optional generated-state location override
  README.md                         this build contract
.app-version/                       ignored, machine-local counter database and lock
```

These files are maintained in the `version` repository and vendored into consuming
repositories. Copies require no sibling checkout or network access. Python 3.11+
and Git are build dependencies only; built native applications do not invoke them.

## Version Fields

The executable version is `0.HISTORY_GENERATION.COMMIT_COUNT-BUILD_COUNT`:

- `0` is reserved, not an upstream rebase counter.
- `HISTORY_GENERATION` starts at zero. Change `APP-VERSION` manually only after an
  intentional whole-history reconstruction, not an amend or a small fixup pass.
- `COMMIT_COUNT` is `git rev-list --count HEAD`, including all reachable commits.
  It is the actual current count, not the anticipated next commit or remote count.
  An initialized Git branch with no commits has count zero and the explicit source
  identity `unborn`; the first commit starts its own counter at zero.
- `BUILD_COUNT` starts at zero for each full Git commit and build component. It
  advances across debug/release profiles and output directories in this checkout.
  Amendments start a new full-SHA counter even if the commit count stays unchanged.
  Dirty edits and manual epoch changes do not reset an existing commit's counter.

This is a custom display scheme, not SemVer compatibility promises. Dependency,
ABI, Python distribution and Android numeric installation versions remain separate.
Generation zero is the explicit initial baseline; no historical rewrites are guessed.

## Build Pipeline

1. The native build adapter reads the tracked `APP-VERSION` and complete Git history.
2. `app_version.py` locks `.app-version/counter.lock`, reserves the next number for
   the full commit and component, then atomically persists the incremented state.
3. It freezes that reservation into generated compiler inputs and JSON metadata.
4. The compiler embeds the version in the executable. `--version` never counts a
   build, queries Git, reads mutable source metadata or changes running applications.

Cargo invokes the adapter only when its build script is invalidated. A cached,
no-op Cargo build therefore does not consume another reservation. CMake's build
target deliberately reserves and relinks on each build invocation. Only its small
generated version object recompiles; the stable public header does not invalidate
application source files. Failed attempts
after reservation consume their number rather than risk reusing an artifact ID.
Different Cargo packages or build-system components have independent counters;
multiple executables in one Cargo package share its reservation.

Counter files must not be deleted to reset numbering. They are local to this
checkout and cannot reconstruct unknown builds on another machine. Corrupt state,
shallow histories, missing Git history and fork repositories fail explicitly rather
than silently producing misleading zeros. Preserve `.app-version/` when moving an
existing checkout; vendored fork repositories keep their separate version scheme.
Projects which require generated data under `out/` can set
`{"state_directory":"out/.app-version"}` in `build-support/app-version.json`.
That path must remain inside the checkout. Preserve that directory instead.
The display version is not an exact source identifier: an amendment can preserve
the commit count and restart its build counter without changing the manual history
generation. Keep the full source commit and native build ID when distinguishing
those builds; uniqueness is scoped to a full commit and build component.

Inspect the next build without reserving it:

```bash
python3 build-support/app_version.py --root . --component rust:. --version-only
```

Use the adapter's exact component name; packages within a workspace are independent.

For Cargo, the adapter sets compiler environment versions without rewriting
`Cargo.toml`, dependency constraints or the lockfile's package release numbers.
CMake keeps `project(VERSION ...)` separate and embeds `.program_metadata` records.
Build JSON includes the full source commit and dirty status for exact provenance.

### Cargo watched-input roles

The Cargo adapter retains standard `cargo:rerun-if-changed=PATH` instructions,
including working-tree files required to notice dirty-state changes. A watch is
not proof that the compiler consumes that file. Each helper-owned watch is followed
by a compact JSON declaration:

```text
cargo:program-metadata-input-v1={"path":"/absolute/checkout/README.md","role":"version_metadata"}
```

The exact two fields are `path` (absolute, normalized) and `role`: `build_logic`
for the enabled build script and version helpers; `configuration` for Cargo
manifests, locks and toolchain/configuration files; `version_metadata` for the
epoch, Git identity and broad dirty-state watches; or `watch` for directory
membership triggers. Repeated helper paths receive their strongest canonical
role. This annotation describes only the helper's own watch: an independent
compiler dependency or additional unannotated generator watch for the same path
must retain its stronger, independent provenance.

One `cargo:program-metadata-version-identity-v1=` declaration carries an exact
JSON object with `schema_version: 1`, canonical checkout `root`, current full
commit `head` (or `unborn`), `epoch`, integer `commit_count`, and Boolean `dirty`.
It describes frozen build identity, not a source-content snapshot or running
process. Remote tracking refs do not determine this identity.

Git watches use Git-resolved paths for `HEAD`, index, packed refs and the current
symbolic branch, including linked worktrees. The adapter does not recursively
watch the complete refs tree. For a packed or unborn branch whose loose ref is
absent, it watches the nearest existing branch-ref parent instead of a missing
file: missing standard Cargo watches would rerun unchanged builds and incorrectly
consume their next build numbers. Git directory/ref changes remain metadata,
not evidence of uncompiled source. These declarations do not change allocation,
cached-build or runtime-query behaviour.

## Other Build Systems

- Loose scripts: `python3 build-support/script_version.py --root . --entry NAME`
  for each declared entry. It reuses the same full-commit counter under component
  `script:NAME` and writes `NAME.program-metadata.json` next to the canonical script.
  The five-field schema contains `schema_version: 1`, canonical basename `product`,
  application `version`, full `source_commit` (or `unborn`), and lowercase
  `entry_sha256`. The record is an ignored generated artifact, not a cache.
  Python and shell guards recognize only exact, standalone `--version` / `-V`
  requests before application startup; Python imports and normal arguments keep
  their previous behavior. Guards read the frozen identity without Git or build
  allocation. Entry edits invalidate the digest until the next explicit build.
  Scripts are limited to 1 MiB; records to 8 KiB, with exact fields, protected
  regular-file stamps and before/after identity checks. Published symlinks resolve
  to the actual entry, so unrelated adjacent files cannot supply its version.
  The helper process runs with Python `-I -S` isolation. Nested entries keep the
  runtime reader in their own adjacent `build-support/` directory. A launcher
  wrapper's script component describes that entry, not the native program it starts.
  Existing release declarations can instead be preserved without allocating a new
  number using `--declared-version VERSION`. This accepts a bounded numeric dotted
  release and conventional suffix, while keeping the exact existing spelling.
  When the declaration comes from another file, add `--input RELATIVE_PATH` for
  every explicitly declared donor, and `--absent-input RELATIVE_PATH` to protect
  absence-based precedence. These use schema2: the same five fields plus
  `input_root_depth` and `inputs` containing exact `{path, sha256}` objects; null
  hashes mean the path must remain absent. Depth0 starts at the canonical entry's
  parent; depths1..4 select an ancestor. Paths must be unique normalized relative
  paths without `.` or `..` components. There are at most16 inputs, each at most
  1MiB, with 4MiB total. Input files and directories cannot be symlinks and must
  remain stable during inspection. `--source-commit FULL_SHA` preserves a frozen
  donor's declared commit; otherwise the producer records current Git HEAD.
  A stamp is producer-declared entry/input evidence, not a signature, complete
  import-closure identity, or evidence of a running process. Donor changes or a
  newly present preferred file invalidate it until explicitly restamped.
- Node/Electron: the normal `npm run build` variants reserve a version before
  compilation. Electron freezes it into `dist/build-info.json`; the application
  launcher's `--version` reads that artifact without starting Electron or rebuilding.
  Web builds can copy their frozen record into a generated public asset.
- Go: use `python3 build-support/build_go.py`, `make build` where provided, or
  Wordelites' `just go-build`. Deployment scripts use that same entry point. It
  injects the version with linker flags and writes adjacent build-info JSON. Raw
  `go build` has no pre-build hook and deliberately reports unversioned development
  rather than inventing a build count. `--output`, `--ldflags` and `--trimpath` are
  supported; relative output paths are relative to the invoking working directory.
- Python: the normal PEP 517 build invokes the original Hatch/setuptools backend,
  then embeds `_app_version.json` in the wheel and updates every wheel RECORD hash.
  Distribution release versions remain valid PEP 440 versions; the application
  reports the separate `0.HISTORY.COMMITS-BUILD` version. Source distributions carry
  the frozen identity and backend so their subsequent wheel build does not need Git
  or reserve a second number for the same source-build pipeline. Editable builds
  freeze a local stamp as well. Running or importing the package never invokes Git.
- Android: configuration reads the next version without reserving it and supplies
  the default and each APK variant's `versionName`. A `preBuild` dependency reserves
  and verifies that exact identity before compilation, never during IDE sync or
  `gradle help`. Configuration-cache inputs track the non-mutating query. Concurrent
  builds or source changes which invalidate the preview fail rather than stamp
  an APK with an unreserved or reused identity. Numeric
  `versionCode` and signing settings are unchanged. A working Android SDK and the
  project's original Gradle/Android plugin dependencies are still required.

Native CMake targets define `APP_VERSION_BUILD` for their version handlers. Shared
C++ files compile without generated desktop headers when reused by Android or
standalone library/test builds. No system libraries or running applications are
updated or restarted by these adapters.

## Verification

The canonical `version` checkout contains the focused regression suite:

```bash
UV_CACHE_DIR=/data/.cache/uv uv sync --dev
UV_CACHE_DIR=/data/.cache/uv uv run python -m unittest discover -s tests -p test_app_version.py -v
UV_CACHE_DIR=/data/.cache/uv uv run python -m unittest discover -s tests -p 'test_script*.py' -v
UV_CACHE_DIR=/data/.cache/uv uv run python -m unittest discover -s tests -p test_build_receipt.py -v
```

It exercises actual Cargo/CMake/Go release artifacts and Python packages, cached
builds, local dependency edits, Node stamps, full-SHA resets, zero-commit branches,
concurrent allocation, corruption refusal, generated-directory policy, and commit
counts beyond 99. Vendored consumers do not need the test-only Python dependencies.

## Artifact-Bound Build Content Receipts

`build_receipt.py` is a separate, standard-library-only normal-build wrapper. It
does not allocate application versions, execute the built application, install
anything or inspect running processes. For example:

```bash
python3 -I -S build-support/build_receipt.py --root . \
  --artifact target/release/my-app --input Cargo.toml --input Cargo.lock \
  --input build.rs --directory src --env RUSTFLAGS -- \
  cargo build --release --bin my-app
```

Repeat `--artifact` for up to 16 outputs, `--input` for explicit regular files and
`--directory` for up to 16 recursive regular-file membership scopes. Paths are
normalized, root-relative and cannot traverse symlinks. Declare actual source or
build configuration, not broad checkout metadata or build-output directories.
Version-only epochs and Git administration should remain metadata-only rather
than being declared as source-content changes. Source scopes must remain stable
before/during/after the normal build command; failed builds, concurrent edits,
new/deleted members and input replacements refuse publication.

After a successful build creates an artifact or changes its complete content,
the wrapper atomically writes private mode 0600 `ARTIFACT.program-build.json`.
An existing artifact followed by `true`, `touch`, or an identical-byte copy cannot
create its first receipt. A no-op can only retain an already valid, unchanged
receipt; it does not reset the baseline's mtimes. A deterministic rebuild that
produces identical bytes from changed inputs is conservatively refused rather
than retroactively blessed. No automatic rebuild, source change, counter reset
or destructive cleanup is performed to get around that refusal.

Schema 1 has exactly `schema_version`, `artifact_sha256`, `artifact_size`,
`input_root_depth`, `files`, `directories`, `command_sha256`, `environment` and
`scope`. Scope is always `declared-inputs`. File objects have exactly `path`,
`sha256`, `size`, `mtime_ns`; environment objects exactly `name`, `sha256` (null
means absent). The root is derived from the output's parent and depth 0..8; no
absolute checkout root is stored. Complete SHA256 output identity can associate
a copied installed artifact with its producer receipt. Compiler argv and
explicit `--env` values are represented only by SHA256, never plaintext secrets.
These are provenance declarations, not proof of current compiler/environment
equivalence; a GUI's environment must not be substituted for the build context.

Consumers compare content and regular-file membership, so unchanged touched
files are distinct from same-mtime edits, missing files and added files. Added
regular files are known only inside declared directory scopes. Empty-directory
membership is not serialized or counted, symlinks/special entries are rejected,
and file-only declarations make no claim about additions nearby. Receipt/input
identities are checked during and after inspection. Invalid present receipts
must not silently weaken to timestamp-only evidence.

The finite limits are 4 MiB JSON, 8192 files, 8192 traversed directories, 512 UTF8
bytes per relative path, 16 MiB per input, 256 MiB total input content and 2 GiB per
streamed artifact. Read-only consumers additionally enforce their total deadline.
A receipt certifies only the declared association with exact output bytes—not
every transitive dependency, generated input, toolchain, command or environment.
Uncovered compiler inputs still need the normal qualified build-system checks.

Canonical producer tests use a real C compiler and cover successful builds,
no-op retention, refused retroactive baselines, failures, concurrent and
same-timestamp edits, membership changes, path/symlink boundaries, strict schema,
multiple outputs and secret-free command/environment records. Program-metadata's
public tests independently compile C/Rust and consume the vendored producer's
records without executing those artifacts.
