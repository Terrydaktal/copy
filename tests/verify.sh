#!/usr/bin/env bash
# Local CI entry point; never requests root, uses privately generated test files.
set -euo pipefail
repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd -- "$repo_root"
unset COPY_RS_RUN_SUDO_TEST COPY_RS_RUN_ROOT_FAULT_TESTS
for cmd in cargo python3 ssh sshd ssh-keygen rsync jq objcopy; do
	command -v "$cmd" >/dev/null || {
		echo "missing test prerequisite: $cmd" >&2
		exit 1
	}
done
cargo test --locked --all-features
cargo test --locked --no-default-features
cargo test --locked --release real_rsync -- --ignored
cargo build --locked --release
cargo build --locked --profile diagnostic --features diagnostic-hooks
target=$(cargo metadata --locked --no-deps --format-version 1 | jq -er '.target_directory')
release=${target:?}/release/copy-rs
if LC_ALL=C grep -aqE 'COPY_RS_TEST_(HOOK|CRASH_AT)' "$release"; then
	echo "release binary unexpectedly contains diagnostic hooks" >&2
	exit 1
fi
for suite in test_standalone test_copy_cli test_cli_matrix test_copy_journal test_remote_ssh; do
	COPY_RS_COPY_BIN="$release" python3 -B -m unittest discover -s tests -p "$suite.py" -v
done
COPY_RS_COPY_BIN="$release" python3 -B -m unittest discover -s tests/output_contract -p test_copy_preview.py -v
COPY_RS_COPY_BIN="$target/diagnostic/copy-rs" python3 -B -m unittest discover -s tests -v
COPY_RS_RELEASE_BIN="$release" COPY_RS_DIAGNOSTIC_BIN="$target/diagnostic/copy-rs" python3 -B tools/build/diagnostic-overhead.py
