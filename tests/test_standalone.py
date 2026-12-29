"""COPY-STANDALONE: CLI build identity belongs to Copy, not the core checkout."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("COPY_RS_COPY_BIN", ROOT / "target/release/copy-rs")).resolve()


class StandaloneContract(unittest.TestCase):
    def test_release_version_matches_app_history_and_embedded_metadata(self):
        epoch = (ROOT / "APP-VERSION").read_text().strip()
        commits = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-list", "--count", "HEAD"], text=True, timeout=10
        ).strip()
        with tempfile.TemporaryDirectory(prefix="copy-metadata-") as directory:
            fixture = Path(directory)
            # Version reporting is compiled in: it cannot invoke git, Python, or the launcher.
            env = {**os.environ, "PATH": "/no-such-path"}
            def invoke(flag):
                return subprocess.check_output([BIN, flag], env=env, cwd=fixture, text=True, timeout=10)
            line = invoke("--version")
            self.assertEqual(line, invoke("-V"))
            self.assertRegex(line, rf"^copy-rs {re.escape(epoch)}\.{commits}-(?:0|[1-9][0-9]*)\n\Z")
            version = line.split()[1]
            self.assertEqual(json.loads(invoke("--build-info"))["version"], version)
            self.assertEqual(list(fixture.iterdir()), [])
            section = fixture / "metadata"
            # Explicit output keeps objcopy from rewriting the binary under test.
            subprocess.run(["objcopy", "--dump-section", f".program_metadata={section}",
                            BIN, fixture / "unused.elf"], check=True, timeout=30)
            self.assertEqual(section.read_bytes(), f"PROGRAM-METADATA-V1\ncopy-rs\n{version}\nnone\n".encode())

    def test_version_as_transfer_operand_is_not_a_version_request(self):
        with tempfile.TemporaryDirectory(prefix="copy-version-operand-") as directory:
            fixture = Path(directory)
            for name in ("--version", "-V"):
                (fixture / name).write_text("private fixture")
                with self.subTest(name=name):
                    result = subprocess.run([BIN, "--preview", "--", name, "new-destination"],
                                            cwd=fixture, capture_output=True, text=True, timeout=10)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("Planned transfer bytes:", result.stdout)
                    self.assertFalse((fixture / "new-destination").exists())

    def test_build_identity_from_another_working_directory(self):
        top = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--show-toplevel"],
                             capture_output=True, text=True, check=False, timeout=5)
        expected = "unknown"
        if top.returncode == 0 and Path(top.stdout.strip()).resolve() == ROOT:
            expected = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"],
                                               text=True, timeout=5).strip()
        with tempfile.TemporaryDirectory(prefix="copy-build-info-") as directory:
            run = subprocess.run([str(BIN), "--build-info"], cwd=directory,
                                 capture_output=True, text=True, check=True, timeout=120)
            info = json.loads(run.stdout)
            self.assertEqual(info["package"], "copy-rs")
            self.assertEqual(info["git_sha"], expected)
            self.assertIsInstance(info["git_dirty"], bool)
            self.assertEqual(list(Path(directory).iterdir()), [])
