"""COPY-STANDALONE: CLI build identity belongs to Copy, not the core checkout."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("COPY_RS_COPY_BIN", ROOT / "copy")).resolve()


class StandaloneContract(unittest.TestCase):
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
