#!/usr/bin/env python3
"""Black-box Copy journal history, acknowledgement, and stale-notice contracts.

Every journal and transfer operand belongs to an isolated TemporaryDirectory.
The fixture encoder writes the historical line format directly; expected states
come from the scenario, not the application's journal parser.
"""

import fcntl
import hashlib
import os
import re
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COPY_BIN = Path(os.environ.get("COPY_RS_COPY_BIN", ROOT / "copy")).absolute()
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
DEAD_PID = 999999999  # Above Linux's supported PID range, never a live owner.


class CopyJournalIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="copy-journal-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.state = self.root / "state"
        self.journals = self.state / "copy-rs"
        self.journals.mkdir(parents=True, mode=0o700)
        self.source = self.root / "source"
        self.source.write_bytes(b"source must remain unchanged\n")
        self.destination = self.root / "destination"
        self.sequence = 0

    def run_copy(self, args, confirm="", timeout=10):
        env = os.environ.copy()
        for name in list(env):
            if name.startswith("COPY_RS_TEST_"):
                del env[name]
        env.update(
            XDG_STATE_HOME=str(self.state),
            COPY_RS_DISABLE_ETA_PRIORS="1",
            LC_ALL="C",
            TERM="dumb",
            NO_COLOR="1",
        )
        proc = subprocess.run(
            [str(COPY_BIN), *map(os.fspath, args)],
            cwd=self.root,
            input=confirm.encode("utf-8"),
            capture_output=True,
            env=env,
            timeout=timeout,
        )
        # Decode ourselves: text=True would normalize malicious carriage returns
        # before the terminal-escaping assertions could detect them.
        proc.stdout = proc.stdout.decode("utf-8", errors="replace")
        proc.stderr = proc.stderr.decode("utf-8", errors="replace")
        combined = ANSI_RE.sub("", proc.stdout + "\n" + proc.stderr)
        return proc, combined

    def normal_invocation(self):
        # Preview mode bypasses journal startup. Cancelling a real operation
        # exercises it without performing any source/destination transfer.
        proc, text = self.run_copy([self.source, self.destination], confirm="n\n")
        self.assertEqual(proc.returncode, 0, text)
        self.assertFalse(self.destination.exists(), text)
        self.assertEqual(self.source.read_bytes(), b"source must remain unchanged\n")
        return text

    def journal(self, state, version=2, result=None, sources=None, destination=None, pid=DEAD_PID):
        self.sequence += 1
        operation_id = f"{pid}-{1780000000000000000 + self.sequence}"
        path = self.journals / f"operation-{operation_id}.journal"
        lines = [
            f"version={version}",
            f"operation_id={operation_id}",
            "build_git_sha=fixture-not-a-real-build",
            "started_unix_ms=1780000000000",
            "mode=copy",
        ]
        lines.extend(f"source={source}" for source in (sources or [str(self.source)]))
        lines.extend(
            [
                f"destination={destination or self.destination}",
                "state=planned",
                f"state={state}",
            ]
        )
        if version >= 2:
            lines.extend(["transition_sequence=1", "transition_unix_ms=1780000000001"])
        if result is not None:
            lines.append(f"result={result}")
        if version >= 3:
            lines.append("lock=flock")
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        path.chmod(0o600)
        return operation_id, path

    def assert_no_old_operation_notice(self, text, operation_ids):
        for operation_id in operation_ids:
            self.assertNotIn(operation_id, text, text)
        self.assertNotRegex(text.lower(), r"incomplete operation|interrupted operation")

    def assert_aggregate_notice(self, text, expected):
        notices = re.findall(r"(?im)^copy:\s+(\d+) interrupted operation(?:\(s\)|s)?\b", text)
        self.assertEqual(notices, [str(expected)], text)
        self.assertIn("--history", text)
        self.assertIn("--acknowledge", text)
        self.assertNotIn("incomplete operation journal retained at", text)

    def state_snapshot(self):
        if not self.state.exists():
            return None
        snapshot = {}
        for path in sorted(self.state.rglob("*")):
            metadata = path.lstat()
            content = None
            if path.is_symlink():
                content = os.readlink(path)
            elif path.is_file():
                content = path.read_bytes()
            snapshot[str(path.relative_to(self.state))] = (
                metadata.st_mode,
                metadata.st_mtime_ns,
                content,
            )
        return snapshot

    def test_known_failed_journals_do_not_repeat_crash_warnings(self):
        fixtures = [
            self.journal("failed", version=version, result=result)
            for version in (1, 2)
            for result in (None, 1)
        ]
        retained = {path: path.read_bytes() for _, path in fixtures}
        for invocation in range(3):
            with self.subTest(invocation=invocation):
                self.assert_no_old_operation_notice(
                    self.normal_invocation(), [operation_id for operation_id, _ in fixtures]
                )
        for path, original in retained.items():
            self.assertEqual(path.read_bytes(), original, "quiet history must preserve failure evidence")

    def test_all_terminal_legacy_states_remain_quiet_without_erasing_the_record(self):
        fixtures = []
        for version in (1, 2):
            for state, result in (
                ("planned", None),
                ("complete", None),
                ("aborted:source-read-preflight-failed", None),
                ("aborted:cancelled", None),
                ("failed", None),
                ("failed", 1),
                ("failed", 130),
                ("failed", 143),
                ("transferring", 1),
                ("published", 1),
                ("transferring", 0),
                ("published", 0),
                ("transferring", 130),
                ("published", 143),
            ):
                fixtures.append(self.journal(state, version=version, result=result))
        originals = {path: path.read_bytes() for _, path in fixtures}
        self.assert_no_old_operation_notice(
            self.normal_invocation(), [operation_id for operation_id, _ in fixtures]
        )
        for path, original in originals.items():
            self.assertEqual(path.read_bytes(), original)

    def test_concurrent_invocations_do_not_double_notify_the_same_interruption(self):
        fixtures = [self.journal("transferring") for _ in range(3)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            outputs = list(pool.map(lambda _: self.normal_invocation(), range(2)))
        notices = [
            int(count)
            for output in outputs
            for count in re.findall(
                r"(?im)^copy:\s+(\d+) interrupted operation(?:\(s\)|s)?\b", output
            )
        ]
        self.assertEqual(sum(notices), len(fixtures), "\n".join(outputs))
        self.assert_no_old_operation_notice(self.normal_invocation(), [])

    def test_interrupted_legacy_operations_emit_one_aggregate_notice_then_stay_quiet(self):
        fixtures = [
            self.journal(state, version=version)
            for version in (1, 2)
            for state in ("transferring", "published")
        ]
        originals = {path: path.read_bytes() for _, path in fixtures}
        first = self.normal_invocation()
        self.assert_aggregate_notice(first, 4)
        # A summary must not emit four paths/individual warnings on every copy.
        for _, path in fixtures:
            self.assertNotIn(str(path), first)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])
        self.assert_no_old_operation_notice(self.normal_invocation(), [])
        for path, original in originals.items():
            self.assertEqual(path.read_bytes(), original)

    def test_new_interruption_and_new_transition_each_notify_once(self):
        _, first = self.journal("transferring")
        self.assert_aggregate_notice(self.normal_invocation(), 1)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])
        self.journal("published")
        self.assert_aggregate_notice(self.normal_invocation(), 1)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])
        with first.open("a", encoding="utf-8") as stream:
            stream.write("state=published\ntransition_sequence=2\ntransition_unix_ms=1780000000002\n")
        self.assert_aggregate_notice(self.normal_invocation(), 1)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])

    def test_history_lists_old_versions_and_is_read_only(self):
        cases = [
            ("planned", "planned", None),
            ("failed", "failed", 1),
            ("aborted:cancelled", "aborted", None),
            ("complete", "complete", None),
            ("transferring", "interrupted", None),
            ("published", "interrupted", None),
        ]
        records = [
            (self.journal(state, version=version, result=result)[0], status, state)
            for version in (1, 2)
            for state, status, result in cases
        ]
        before = self.state_snapshot()
        proc, text = self.run_copy(["--history"])
        self.assertEqual(proc.returncode, 0, text)
        self.assertRegex(text, r"(?i)\bID\s+STATUS\s+STATE\s+RESULT\b")
        for operation_id, status, state in records:
            row = next((line for line in text.splitlines() if operation_id in line), None)
            self.assertIsNotNone(row, text)
            self.assertIn(status, row, row)
            self.assertIn(state, row, row)
        self.assertEqual(self.state_snapshot(), before, "listing history must not acknowledge or mutate it")
        self.assertNotIn("Proceed", text)
        # Reading history must not consume a future normal-invocation notice.
        self.assert_aggregate_notice(self.normal_invocation(), 4)

    def test_history_of_missing_state_does_not_create_it(self):
        self.journals.rmdir()
        self.state.rmdir()
        proc, text = self.run_copy(["--history"])
        self.assertEqual(proc.returncode, 0, text)
        self.assertFalse(self.state.exists(), "read-only history created application state")
        self.assertNotIn("Proceed", text)

    def test_historical_failures_are_not_automatically_deleted_at_the_old_128_record_limit(self):
        originals = {}
        for _ in range(130):
            _, path = self.journal("failed", result=1)
            originals[path] = path.read_bytes()
        self.assert_no_old_operation_notice(self.normal_invocation(), [])
        for path, original in originals.items():
            self.assertTrue(path.exists(), "starting a copy deleted retained failure evidence")
            self.assertEqual(path.read_bytes(), original)

    def test_inspection_escapes_untrusted_fields_and_does_not_resolve_transfer_paths(self):
        source = "/nonexistent/source/line%0Abreak%1B%5B31muntrusted-source"
        destination = "/nonexistent/destination/tab%09untrusted-destination"
        operation_id, path = self.journal(
            "failed", sources=[source], destination=destination, result=1
        )
        with path.open("a", encoding="utf-8") as stream:
            stream.write("untrusted=header\x1b[31m\rFORGED-HEADER\n")
        before = self.state_snapshot()
        proc, text = self.run_copy(["--history", operation_id])
        self.assertEqual(proc.returncode, 0, text)
        self.assertIn(f"Operation: {operation_id}", text)
        self.assertIn("Status: failed", text)
        self.assertIn("untrusted-source", text)
        self.assertIn("untrusted-destination", text)
        self.assertIn("state=failed", text)
        self.assertNotIn("\x1b", proc.stdout + proc.stderr)
        self.assertNotIn("\r", proc.stdout + proc.stderr)
        self.assertNotRegex(text, r"(?m)^FORGED-HEADER$")
        self.assertEqual(self.state_snapshot(), before)
        self.assertNotIn("Proceed", text)

    def test_acknowledgement_is_idempotent_and_preserves_interrupted_and_failed_evidence(self):
        for state in ("transferring", "published", "failed"):
            with self.subTest(state=state):
                operation_id, path = self.journal(state, result=1 if state == "failed" else None)
                original = path.read_bytes()
                proc, text = self.run_copy(["--acknowledge", operation_id])
                self.assertEqual(proc.returncode, 0, text)
                self.assertIn(operation_id, text)
                self.assertNotIn("Proceed", text)
                self.assertEqual(path.read_bytes(), original)
                acknowledged = self.state_snapshot()
                proc, text = self.run_copy(["--acknowledge", operation_id])
                self.assertEqual(proc.returncode, 0, text)
                self.assertEqual(self.state_snapshot(), acknowledged, "duplicate acknowledgement rewrote state")
                self.assertEqual(path.read_bytes(), original)
                proc, text = self.run_copy(["--history", operation_id])
                self.assertEqual(proc.returncode, 0, text)
                self.assertIn("Status: acknowledged", text)
                self.assertIn(f"state={state}", text)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])

    def test_locked_v3_journal_is_active_not_interrupted_and_cannot_be_acknowledged(self):
        operation_id, path = self.journal("transferring", version=3)
        original = path.read_bytes()
        with path.open("r+") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assert_no_old_operation_notice(self.normal_invocation(), [operation_id])
            proc, text = self.run_copy(["--history", operation_id])
            self.assertEqual(proc.returncode, 0, text)
            self.assertIn("Status: active", text)
            before = self.state_snapshot()
            proc, text = self.run_copy(["--acknowledge", operation_id])
            self.assertNotEqual(proc.returncode, 0, text)
            self.assertIn("active", text.lower())
            self.assertEqual(self.state_snapshot(), before)
            self.assertEqual(path.read_bytes(), original)
        # Releasing the owner lock exposes an actual unresolved interruption.
        self.assert_aggregate_notice(self.normal_invocation(), 1)
        self.assert_no_old_operation_notice(self.normal_invocation(), [])

    def test_legacy_live_pid_without_identity_is_unknown_not_a_guessed_crash(self):
        operation_id, path = self.journal("transferring", version=2, pid=os.getpid())
        original = path.read_bytes()
        self.assert_no_old_operation_notice(self.normal_invocation(), [operation_id])
        proc, text = self.run_copy(["--history", operation_id])
        self.assertEqual(proc.returncode, 0, text)
        self.assertIn("Status: unknown", text)
        before = self.state_snapshot()
        proc, text = self.run_copy(["--acknowledge", operation_id])
        self.assertNotEqual(proc.returncode, 0, text)
        self.assertEqual(self.state_snapshot(), before)
        self.assertEqual(path.read_bytes(), original)

    def test_invalid_operation_ids_and_unknown_operations_are_refused_without_writes(self):
        self.journal("failed", result=1)
        outside = self.root / "outside.journal"
        outside.write_text("outside evidence must not change\n", encoding="utf-8")
        original = outside.read_bytes()
        before = self.state_snapshot()
        for option in ("--history", "--acknowledge"):
            for operation_id in (
                "", "..", "../outside.journal", str(outside), "1/2", "1-2\n", "1-not-a-time", "--bad-id",
                "１-２", b"1-\xff",
                f"{DEAD_PID}-999999999999999999",
            ):
                with self.subTest(option=option, operation_id=operation_id):
                    proc, text = self.run_copy([option, operation_id])
                    self.assertNotEqual(proc.returncode, 0, text)
                    self.assertNotIn("Proceed", text)
                    self.assertEqual(self.state_snapshot(), before)
                    self.assertEqual(outside.read_bytes(), original)

    def test_symlinked_journal_is_not_read_or_acknowledged(self):
        operation_id, path = self.journal("failed", result=1)
        outside = self.root / "outside-evidence"
        outside.write_bytes(path.read_bytes() + b"external-secret-marker\n")
        path.unlink()
        path.symlink_to(outside)
        original = outside.read_bytes()
        for option in ("--history", "--acknowledge"):
            with self.subTest(option=option):
                before = self.state_snapshot()
                proc, text = self.run_copy([option, operation_id])
                self.assertNotEqual(proc.returncode, 0, text)
                self.assertNotIn("external-secret-marker", text)
                self.assertTrue(path.is_symlink())
                self.assertEqual(outside.read_bytes(), original)
                self.assertEqual(self.state_snapshot(), before)

    def test_symlinked_acknowledgement_marker_cannot_redirect_a_write(self):
        operation_id, path = self.journal("transferring")
        outside = self.root / "outside-marker"
        outside.write_bytes(b"outside marker must not change\n")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        marker = self.journals / f"operation-{operation_id}.acknowledged-{digest}"
        marker.symlink_to(outside)
        original = path.read_bytes()
        proc, text = self.run_copy(["--acknowledge", operation_id])
        self.assertNotEqual(proc.returncode, 0, text)
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(outside.read_bytes(), b"outside marker must not change\n")
        self.assertTrue(marker.is_symlink())

    def test_symlinked_journal_directory_is_not_used_for_history_or_acknowledgement(self):
        self.journals.rmdir()
        outside = self.root / "outside-history"
        outside.mkdir(mode=0o700)
        sentinel = outside / "outside-sentinel"
        sentinel.write_bytes(b"outside directory must not be changed\n")
        self.journals.symlink_to(outside, target_is_directory=True)
        for args in (["--history"], ["--acknowledge", f"{DEAD_PID}-1"]):
            with self.subTest(args=args):
                proc, text = self.run_copy(args)
                self.assertNotEqual(proc.returncode, 0, text)
                self.assertEqual(list(outside.iterdir()), [sentinel])
                self.assertEqual(sentinel.read_bytes(), b"outside directory must not be changed\n")
                self.assertTrue(self.journals.is_symlink())

    def test_hardlinked_journal_is_not_used_for_diagnostics_or_acknowledgement(self):
        operation_id, path = self.journal("failed", result=1)
        outside = self.root / "outside-hardlink"
        os.link(path, outside)
        original = outside.read_bytes()
        for option in ("--history", "--acknowledge"):
            with self.subTest(option=option):
                proc, text = self.run_copy([option, operation_id])
                self.assertNotEqual(proc.returncode, 0, text)
                self.assertEqual(path.read_bytes(), original)
                self.assertEqual(outside.read_bytes(), original)

    def test_equals_argument_forms_have_the_same_read_only_and_acknowledgement_contract(self):
        operation_id, path = self.journal("failed", result=1)
        original = path.read_bytes()
        before = self.state_snapshot()
        proc, text = self.run_copy([f"--history={operation_id}"])
        self.assertEqual(proc.returncode, 0, text)
        self.assertIn(f"Operation: {operation_id}", text)
        self.assertEqual(self.state_snapshot(), before)
        proc, text = self.run_copy([f"--acknowledge={operation_id}"])
        self.assertEqual(proc.returncode, 0, text)
        self.assertEqual(path.read_bytes(), original)
        proc, text = self.run_copy([f"--history={operation_id}"])
        self.assertEqual(proc.returncode, 0, text)
        self.assertIn("Status: acknowledged", text)

    def test_history_and_acknowledgement_reject_transfer_arguments_before_side_effects(self):
        operation_id, _ = self.journal("failed", result=1)
        before = self.state_snapshot()
        cases = [
            ["--history", self.source, self.destination],
            ["--history", operation_id, self.source, self.destination],
            ["--acknowledge", operation_id, self.source, self.destination],
            ["--history", "--acknowledge", operation_id],
            ["--acknowledge", operation_id, "--history"],
            ["--acknowledge"],
            ["--history", "--history"],
            ["--history", "--build-info"],
            ["--build-info", "--history"],
            ["--acknowledge", operation_id, "--build-info"],
        ]
        for option in ("--move", "--sudo", "--overwrite", "--sync", "--verify", "--preview", "--backup"):
            cases.extend([
                ["--history", option],
                [option, "--history"],
                ["--acknowledge", operation_id, option],
            ])
        for args in cases:
            with self.subTest(args=args):
                proc, text = self.run_copy(args)
                self.assertNotEqual(proc.returncode, 0, text)
                self.assertNotIn("Proceed", text)
                self.assertNotIn("Starting copy", text)
                self.assertEqual(self.state_snapshot(), before)
                self.assertFalse(self.destination.exists())


if __name__ == "__main__":
    unittest.main()
